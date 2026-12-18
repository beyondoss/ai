//! `/v1/files*` against the real binary (DESIGN.md "Files"; tracker rows 18-25).
//!
//! Every test does something only the REST routes can: a request to `/v1/files...`, its status, the
//! `{"error":{"code","message"}}` body, and the effect on disk read back with `std::fs`. Where the RPC
//! (`POST /exec`) can do the same job (`cat`, `stat`, `rg`, `tar`), the same test asks it too and
//! compares what each saw. One leg runs execd as root with `EXECD_RUN_AS=nobody`.
//!
//! The design fixes no body shape for stat/list/search; the shapes used here are named at the top of
//! each helper (`stat`: `{kind,size,mtime,mode,writable,etag}`; `list`: `{entries:[{name,kind,size}],
//! truncated}`; `search`: `{hits|matches:[{path,line,text,is_match}],truncated}`).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::collections::BTreeMap;
use std::io::Write as _;
use std::net::SocketAddr;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant, UNIX_EPOCH};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::http::{Answer, post, request};

// ---------------------------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------------------------

/// A server and a `work` directory under its root, so a root-relative path is `work/<name>`.
struct Fx {
    #[allow(dead_code)]
    e: Execd,
    addr: SocketAddr,
    /// execd's root (`EXECD_ROOT`); `work` is under it.
    top: PathBuf,
    work: PathBuf,
    root: bool,
    /// The root leg's root lives outside `~/.cache`, whose parents the run-as user cannot enter.
    _keep: Option<tempfile::TempDir>,
}

impl Fx {
    fn new() -> Self {
        let e = Execd::start(&[], &[]);
        let top = e.dir.path().to_path_buf();
        Self::from(e, top, false, None)
    }

    /// execd as root with `EXECD_RUN_AS=nobody`. Fails (never skips) when this host gives no root.
    fn root() -> Self {
        assert!(
            Execd::can_be_root(),
            "this test needs root or passwordless sudo"
        );
        let keep = tempfile::tempdir_in("/var/tmp").unwrap();
        std::fs::set_permissions(keep.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
        let top = keep.path().to_path_buf();
        let e = Execd::start_as_root_in(Some(&top), &[("EXECD_RUN_AS", "nobody")], &[]).expect("root execd");
        Self::from(e, top, true, Some(keep))
    }

    fn from(e: Execd, top: PathBuf, root: bool, keep: Option<tempfile::TempDir>) -> Self {
        let work = top.join("work");
        std::fs::create_dir_all(&work).unwrap();
        // Anyone may create here: under `EXECD_RUN_AS` the writer is `nobody`.
        std::fs::set_permissions(&work, std::fs::Permissions::from_mode(0o777)).unwrap();
        Self {
            addr: SocketAddr::V4(e.addr),
            e,
            top,
            work,
            root,
            _keep: keep,
        }
    }

    /// Absolute path of `work/<name>`.
    fn p(&self, name: &str) -> PathBuf {
        self.work.join(name)
    }
    /// The same path, root-relative.
    fn rel(&self, name: &str) -> String {
        format!("work/{name}")
    }
    fn abs(&self, name: &str) -> String {
        self.p(name).to_str().unwrap().to_string()
    }

    async fn call(&self, method: &str, target: &str, headers: &[(&str, &str)], body: &[u8]) -> Answer {
        let mut h = headers.to_vec();
        if body.is_empty() && method == "PUT" {
            h.push(("Content-Length", "0"));
        }
        send_tolerant(self.addr, method, target, &h, body).await
    }
    async fn get(&self, route: &str, params: &[(&str, &str)], headers: &[(&str, &str)]) -> Answer {
        self.call("GET", &target(route, params), headers, b"").await
    }
    async fn put(&self, route: &str, params: &[(&str, &str)], headers: &[(&str, &str)], body: &[u8]) -> Answer {
        self.call("PUT", &target(route, params), headers, body).await
    }
    async fn delete(&self, params: &[(&str, &str)]) -> Answer {
        self.call("DELETE", &target("/v1/files", params), &[], b"").await
    }
    /// `GET /v1/files?path=<root-relative name under work>`.
    async fn read(&self, name: &str) -> Answer {
        self.get("/v1/files", &[("path", &self.rel(name))], &[]).await
    }
    async fn write(&self, name: &str, body: &[u8]) -> Answer {
        self.put("/v1/files", &[("path", &self.rel(name))], &[], body).await
    }

    /// Run `script` under `sh -c` through the RPC: its exit code and stdout bytes.
    async fn exec(&self, script: &str) -> (i64, Vec<u8>) {
        let a = post(
            self.addr,
            &[],
            &json!({"command":"sh","args":["-c",script],"timeout_ms":60_000}),
        )
        .await;
        assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
        let v = a.json();
        let out = base64::engine::general_purpose::STANDARD
            .decode(v["stdout"].as_str().unwrap_or(""))
            .unwrap();
        let code = v["exit_code"].as_i64().unwrap();
        if code == 127 {
            let err = base64::engine::general_purpose::STANDARD.decode(v["stderr"].as_str().unwrap_or("")).unwrap();
            eprintln!("exec {script:?} -> 127: {}", String::from_utf8_lossy(&err));
        }
        (code, out)
    }
}

impl Drop for Fx {
    fn drop(&mut self) {
        if self.root {
            // Files the run-as user made are not ours to delete.
            let _ = Command::new("sudo")
                .args(["-n", "rm", "-rf"])
                .arg(&self.top)
                .status();
        }
    }
}

/// [`send`], but a server that answers before it has read the body (and closes) is not a panic.
async fn send_tolerant(addr: SocketAddr, method: &str, target: &str, headers: &[(&str, &str)], body: &[u8]) -> Answer {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let sock = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (mut rd, mut wr) = sock.into_split();
    let bytes = request(method, target, headers, body);
    let writer = tokio::spawn(async move {
        let _ = wr.write_all(&bytes).await;
        wr
    });
    let mut raw = Vec::new();
    let _ = rd.read_to_end(&mut raw).await;
    let _ = writer.await;
    support::http::parse(&raw)
}

fn enc(s: &str) -> String {
    let mut o = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~/".contains(&b) {
            o.push(b as char);
        } else {
            o.push_str(&format!("%{b:02X}"));
        }
    }
    o
}

fn target(route: &str, params: &[(&str, &str)]) -> String {
    if params.is_empty() {
        return route.to_string();
    }
    let q: Vec<String> = params
        .iter()
        .map(|(k, v)| format!("{}={}", enc(k), enc(v)))
        .collect();
    format!("{route}?{}", q.join("&"))
}

/// The standard error body on a `/v1` route: status, stable `code`, human `message`.
fn is_err(a: &Answer, status: u16, code: &str) {
    let text = String::from_utf8_lossy(&a.body).into_owned();
    assert_eq!(a.status, status, "status, body: {text}");
    let v = a.json();
    assert_eq!(v["error"]["code"], code, "error code, body: {text}");
    assert!(
        v["error"]["message"].as_str().is_some_and(|m| !m.is_empty()),
        "error message, body: {text}"
    );
    assert!(
        a.header("content-type").is_some_and(|c| c.starts_with("application/json")),
        "error content-type {:?}",
        a.header("content-type")
    );
}

/// A write answered success (the design fixes no code among 200/201/204).
fn is_written(a: &Answer) {
    assert!(
        matches!(a.status, 200 | 201 | 204),
        "write status {} body {}",
        a.status,
        String::from_utf8_lossy(&a.body)
    );
}

fn etag(a: &Answer) -> String {
    let t = a.header("etag").unwrap_or_else(|| panic!("no ETag on a {} answer", a.status));
    assert!(!t.is_empty());
    t.to_string()
}

/// Bytes of a deterministic, incompressible-looking pattern.
fn noise(n: usize, seed: u64) -> Vec<u8> {
    let mut x = seed | 1;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn set_mtime(p: &Path, secs: u64) {
    let f = std::fs::File::open(p).unwrap();
    f.set_modified(UNIX_EPOCH + Duration::from_secs(secs)).unwrap();
}

fn names(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    v.sort();
    v
}

/// Poll until `f` holds, 10 s at most.
fn until(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !f() {
        assert!(Instant::now() < deadline, "never happened: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Path as the answer names it, made relative to `base` (it may be `./x`, `base/x` or absolute).
fn norm(p: &str, base: &str) -> String {
    let p = p.trim_start_matches("./");
    match p.find(&format!("{base}/")) {
        Some(i) => p[i + base.len() + 1..].to_string(),
        None => p.to_string(),
    }
}

fn mode_is(v: &Value, want: u32) -> bool {
    // A number is the permission bits (416) or their octal digits read as decimal (640); a string is octal.
    let dec_of_octal: u64 = format!("{want:o}").parse().unwrap();
    match v {
        Value::Number(n) => n.as_u64().is_some_and(|n| n == u64::from(want) || n == dec_of_octal),
        Value::String(s) => u32::from_str_radix(s.trim_start_matches("0o"), 8).is_ok_and(|m| m == want),
        _ => false,
    }
}

fn mtime_is(v: &Value, secs: u64) -> bool {
    match v {
        Value::Number(n) => n
            .as_f64()
            .is_some_and(|f| [1.0, 1e3, 1e6, 1e9].iter().any(|k| (f - secs as f64 * k).abs() < *k)),
        Value::String(s) => {
            // RFC 3339 from the epoch seconds, computed by `date`.
            let want = Command::new("date")
                .args(["-u", "-d", &format!("@{secs}"), "+%Y-%m-%dT%H:%M:%S"])
                .output()
                .unwrap();
            s.starts_with(String::from_utf8_lossy(&want.stdout).trim())
        }
        _ => false,
    }
}

// ---------------------------------------------------------------------------------------------
// Row 18: GET /v1/files
// ---------------------------------------------------------------------------------------------

/// row: 18
#[tokio::test]
async fn get_returns_exact_bytes_and_matches_cat() {
    let fx = Fx::new();
    let bin: Vec<u8> = (0..=255u8).cycle().take(70_000).collect();
    std::fs::write(fx.p("bin"), &bin).unwrap();
    std::fs::write(fx.p("empty"), b"").unwrap();
    let a = fx.read("bin").await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert_eq!(a.header("content-type"), Some("application/octet-stream"));
    assert_eq!(a.header("accept-ranges"), Some("bytes"));
    etag(&a);
    assert_eq!(a.body, bin);
    let (code, cat) = fx.exec(&format!("cat -- {}", fx.abs("bin"))).await;
    assert_eq!((code, &cat), (0, &bin), "the RPC read the same bytes");
    let e = fx.read("empty").await;
    assert_eq!(e.status, 200);
    assert!(e.body.is_empty());
    etag(&e);
}

/// row: 18
#[tokio::test]
async fn get_has_no_32_mib_cap() {
    let fx = Fx::new();
    let big = noise(33 * 1024 * 1024 + 7, 7);
    std::fs::write(fx.p("big"), &big).unwrap();
    let a = fx.read("big").await;
    assert_eq!(a.status, 200);
    assert_eq!(a.body.len(), big.len());
    assert!(a.body == big, "bytes differ");
}

/// row: 18
#[tokio::test]
async fn get_range_serves_the_requested_bytes() {
    let fx = Fx::new();
    std::fs::write(fx.p("r"), b"0123456789").unwrap();
    let path = fx.rel("r");
    for (range, body, content_range) in [
        ("bytes=2-5", "2345", "bytes 2-5/10"),
        ("bytes=7-", "789", "bytes 7-9/10"),
        ("bytes=-3", "789", "bytes 7-9/10"),
        ("bytes=0-999", "0123456789", "bytes 0-9/10"),
    ] {
        let a = fx.get("/v1/files", &[("path", &path)], &[("Range", range)]).await;
        assert_eq!(a.status, 206, "{range}: {}", String::from_utf8_lossy(&a.body));
        assert_eq!(a.body, body.as_bytes(), "{range}");
        assert_eq!(a.header("content-range"), Some(content_range), "{range}");
    }
    // The RPC's way to the same four bytes.
    let (_, tail) = fx.exec(&format!("tail -c +3 {} | head -c 4", fx.abs("r"))).await;
    let a = fx.get("/v1/files", &[("path", &path)], &[("Range", "bytes=2-5")]).await;
    assert_eq!(a.status, 206);
    assert_eq!(a.body, tail);
}

/// row: 18
#[tokio::test]
async fn get_range_past_eof_is_416() {
    let fx = Fx::new();
    std::fs::write(fx.p("r"), b"0123456789").unwrap();
    let path = fx.rel("r");
    for range in ["bytes=10-", "bytes=50-60"] {
        let a = fx.get("/v1/files", &[("path", &path)], &[("Range", range)]).await;
        is_err(&a, 416, "range_not_satisfiable");
        assert_eq!(a.header("content-range"), Some("bytes */10"), "{range}");
    }
}

/// row: 18
#[tokio::test]
async fn get_etag_is_stable_and_changes_after_a_write() {
    let fx = Fx::new();
    std::fs::write(fx.p("e"), b"first").unwrap();
    let one = etag(&fx.read("e").await);
    assert_eq!(etag(&fx.read("e").await), one, "unchanged file, same ETag");
    std::fs::write(fx.p("e"), b"second, longer").unwrap();
    let two = etag(&fx.read("e").await);
    assert_ne!(one, two);
    // A write through the API changes it too.
    is_written(&fx.write("e", b"third!").await);
    assert_ne!(etag(&fx.read("e").await), two);
}

/// row: 18
#[tokio::test]
async fn get_takes_absolute_and_root_relative_paths() {
    let fx = Fx::new();
    std::fs::write(fx.p("p"), b"same bytes").unwrap();
    let rel = fx.get("/v1/files", &[("path", &fx.rel("p"))], &[]).await;
    let abs = fx.get("/v1/files", &[("path", &fx.abs("p"))], &[]).await;
    assert_eq!(rel.status, 200);
    assert_eq!(rel.body, b"same bytes");
    assert_eq!(abs.status, 200);
    assert_eq!(abs.body, b"same bytes");
    assert_eq!(etag(&rel), etag(&abs));
}

/// row: 18
#[tokio::test]
async fn get_follows_symlinks() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("d")).unwrap();
    std::fs::write(fx.p("d/real"), b"through the link").unwrap();
    std::os::unix::fs::symlink("d/real", fx.p("file-link")).unwrap();
    std::os::unix::fs::symlink("d", fx.p("dir-link")).unwrap();
    let a = fx.read("file-link").await;
    assert_eq!(a.status, 200);
    assert_eq!(a.body, b"through the link");
    let b = fx.read("dir-link/real").await;
    assert_eq!(b.status, 200);
    assert_eq!(b.body, b"through the link");
    std::os::unix::fs::symlink("nowhere", fx.p("dangling")).unwrap();
    is_err(&fx.read("dangling").await, 404, "not_found");
}

/// row: 18
#[tokio::test]
async fn get_errors_are_structured() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("dir")).unwrap();
    is_err(&fx.read("missing").await, 404, "not_found");
    is_err(&fx.read("dir").await, 400, "is_directory");
    is_err(&fx.read("missing/deeper").await, 404, "not_found");
    std::fs::write(fx.p("f"), b"x").unwrap();
    is_err(&fx.read("f/below").await, 400, "not_a_directory");
    // No path at all is the caller's mistake.
    let a = fx.get("/v1/files", &[], &[]).await;
    assert_eq!(a.status, 400, "{}", String::from_utf8_lossy(&a.body));
    assert!(a.json()["error"]["code"].is_string());
}

/// row: 18
#[tokio::test]
async fn get_unreadable_file_is_403() {
    let fx = Fx::new();
    assert_ne!(std::fs::metadata(&fx.work).unwrap().uid(), 0, "this test must not run as root");
    std::fs::write(fx.p("secret"), b"nope").unwrap();
    std::fs::set_permissions(fx.p("secret"), std::fs::Permissions::from_mode(0o000)).unwrap();
    is_err(&fx.read("secret").await, 403, "permission_denied");
    let (code, _) = fx.exec(&format!("cat -- {} 2>/dev/null", fx.abs("secret"))).await;
    assert_ne!(code, 0, "the RPC cannot read it either");
}

// ---------------------------------------------------------------------------------------------
// Row 19: PUT /v1/files
// ---------------------------------------------------------------------------------------------

/// row: 19
#[tokio::test]
async fn put_creates_replaces_and_makes_parents() {
    let fx = Fx::new();
    let bin = noise(100_000, 3);
    is_written(&fx.write("a/b/c/new.bin", &bin).await);
    assert_eq!(std::fs::read(fx.p("a/b/c/new.bin")).unwrap(), bin);
    let again = b"replaced";
    is_written(&fx.write("a/b/c/new.bin", again).await);
    assert_eq!(std::fs::read(fx.p("a/b/c/new.bin")).unwrap(), again);
    is_written(&fx.write("empty", b"").await);
    assert_eq!(std::fs::read(fx.p("empty")).unwrap(), b"");
    // What was written reads back, and the RPC sees it.
    assert_eq!(fx.read("a/b/c/new.bin").await.body, again);
    let (code, cat) = fx.exec(&format!("cat -- {}", fx.abs("a/b/c/new.bin"))).await;
    assert_eq!((code, cat.as_slice()), (0, &again[..]));
    // Absolute paths too.
    let a = fx.put("/v1/files", &[("path", &fx.abs("abs.txt"))], &[], b"abs").await;
    is_written(&a);
    assert_eq!(std::fs::read(fx.p("abs.txt")).unwrap(), b"abs");
}

/// row: 19
#[tokio::test]
async fn put_has_no_32_mib_cap() {
    let fx = Fx::new();
    let big = noise(33 * 1024 * 1024 + 5, 11);
    is_written(&fx.write("big", &big).await);
    assert!(std::fs::read(fx.p("big")).unwrap() == big, "bytes differ");
}

/// row: 19
#[tokio::test]
async fn put_replace_is_atomic_for_concurrent_readers() {
    let fx = Fx::new();
    const N: usize = 24 * 1024 * 1024;
    std::fs::write(fx.p("w"), vec![b'A'; N]).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicUsize::new(0));
    let path = fx.p("w");
    let reader = {
        let (stop, reads) = (stop.clone(), reads.clone());
        std::thread::spawn(move || -> Option<String> {
            while !stop.load(Ordering::SeqCst) {
                let b = std::fs::read(&path).unwrap();
                if b.len() != N {
                    return Some(format!("a reader saw {} bytes of {N}", b.len()));
                }
                let first = b[0];
                if !b.iter().all(|x| *x == first) {
                    return Some("a reader saw a mix of old and new bytes".into());
                }
                reads.fetch_add(1, Ordering::SeqCst);
            }
            None
        })
    };
    until("the reader's first read", || reads.load(Ordering::SeqCst) > 0);
    let a = fx.write("w", &vec![b'B'; N]).await;
    stop.store(true, Ordering::SeqCst);
    let torn = reader.join().unwrap();
    is_written(&a);
    assert_eq!(torn, None);
    assert!(std::fs::read(fx.p("w")).unwrap().iter().all(|x| *x == b'B'));
}

/// row: 19
#[tokio::test]
async fn put_keeps_an_existing_files_mode() {
    let fx = Fx::new();
    std::fs::write(fx.p("run.sh"), b"#!/bin/sh\n").unwrap();
    std::fs::set_permissions(fx.p("run.sh"), std::fs::Permissions::from_mode(0o755)).unwrap();
    is_written(&fx.write("run.sh", b"#!/bin/sh\necho two\n").await);
    assert_eq!(std::fs::read(fx.p("run.sh")).unwrap(), b"#!/bin/sh\necho two\n");
    assert_eq!(std::fs::metadata(fx.p("run.sh")).unwrap().mode() & 0o7777, 0o755);
    // And it still runs.
    let (code, out) = fx.exec(&fx.abs("run.sh")).await;
    assert_eq!((code, out), (0, b"two\n".to_vec()));
    std::fs::set_permissions(fx.p("run.sh"), std::fs::Permissions::from_mode(0o640)).unwrap();
    is_written(&fx.write("run.sh", b"x").await);
    assert_eq!(std::fs::metadata(fx.p("run.sh")).unwrap().mode() & 0o7777, 0o640);
}

/// row: 19
#[tokio::test]
async fn put_writes_through_a_symlink() {
    let fx = Fx::new();
    std::fs::write(fx.p("target"), b"old").unwrap();
    std::os::unix::fs::symlink("target", fx.p("link")).unwrap();
    is_written(&fx.write("link", b"through").await);
    assert!(std::fs::symlink_metadata(fx.p("link")).unwrap().file_type().is_symlink());
    assert_eq!(std::fs::read(fx.p("target")).unwrap(), b"through");
    // A link to nothing: the target is created.
    std::os::unix::fs::symlink("made-by-put", fx.p("dangling")).unwrap();
    is_written(&fx.write("dangling", b"born").await);
    assert!(std::fs::symlink_metadata(fx.p("dangling")).unwrap().file_type().is_symlink());
    assert_eq!(std::fs::read(fx.p("made-by-put")).unwrap(), b"born");
}

/// row: 19
#[tokio::test]
async fn put_if_none_match_star_creates_only() {
    let fx = Fx::new();
    let path = fx.rel("once");
    let hdr = [("If-None-Match", "*")];
    let a = fx.put("/v1/files", &[("path", &path)], &hdr, b"first").await;
    is_written(&a);
    assert_eq!(std::fs::read(fx.p("once")).unwrap(), b"first");
    let b = fx.put("/v1/files", &[("path", &path)], &hdr, b"second").await;
    is_err(&b, 412, "precondition_failed");
    assert_eq!(std::fs::read(fx.p("once")).unwrap(), b"first");
    assert_eq!(names(&fx.work), ["once"]);
}

/// row: 19
#[tokio::test]
async fn put_if_match_compares_the_etag() {
    let fx = Fx::new();
    std::fs::write(fx.p("c"), b"v1").unwrap();
    let path = fx.rel("c");
    let stale = etag(&fx.read("c").await);
    std::fs::write(fx.p("c"), b"v2 changed elsewhere").unwrap();
    let a = fx.put("/v1/files", &[("path", &path)], &[("If-Match", &stale)], b"mine").await;
    is_err(&a, 412, "precondition_failed");
    assert_eq!(std::fs::read(fx.p("c")).unwrap(), b"v2 changed elsewhere", "nothing written");
    let current = etag(&fx.read("c").await);
    let b = fx.put("/v1/files", &[("path", &path)], &[("If-Match", &current)], b"mine").await;
    is_written(&b);
    assert_eq!(std::fs::read(fx.p("c")).unwrap(), b"mine");
    // A file that does not exist matches no ETag.
    let m = fx
        .put("/v1/files", &[("path", &fx.rel("absent"))], &[("If-Match", &current)], b"x")
        .await;
    is_err(&m, 412, "precondition_failed");
    assert!(!fx.p("absent").exists());
    assert_eq!(names(&fx.work), ["c"]);
}

/// row: 19
#[tokio::test]
async fn put_leaves_no_temp_files_on_success_or_refusal() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("dir")).unwrap();
    is_written(&fx.write("f", b"one").await);
    assert_eq!(names(&fx.work), ["dir", "f"]);
    // Refused by a precondition.
    let a = fx.put("/v1/files", &[("path", &fx.rel("f"))], &[("If-None-Match", "*")], b"two").await;
    is_err(&a, 412, "precondition_failed");
    // Refused for its kind: a directory, and a parent that is a file.
    is_err(&fx.write("dir", b"x").await, 400, "is_directory");
    is_err(&fx.write("f/child", b"x").await, 400, "not_a_directory");
    assert_eq!(names(&fx.work), ["dir", "f"]);
    assert!(names(&fx.p("dir")).is_empty());
    assert_eq!(std::fs::read(fx.p("f")).unwrap(), b"one");
}

/// row: 19
#[tokio::test]
async fn put_cut_off_mid_body_changes_nothing_and_leaves_no_temp() {
    let fx = Fx::new();
    std::fs::write(fx.p("f"), b"old contents").unwrap();
    {
        let mut s = std::net::TcpStream::connect(fx.addr).unwrap();
        let head = request(
            "PUT",
            &target("/v1/files", &[("path", &fx.rel("f"))]),
            &[("Content-Length", "50000000")],
            b"",
        );
        // The server may answer early and close; the client's writes then fail, which is fine.
        let _ = s.write_all(&head);
        let _ = s.write_all(&noise(1 << 20, 5));
        let _ = s.flush();
        // Dropped here: the client hangs up with 49 MB still owed.
    }
    until("the half upload is cleaned up", || names(&fx.work) == ["f"]);
    assert_eq!(std::fs::read(fx.p("f")).unwrap(), b"old contents");
    // The path is still usable, and the failed upload left nothing behind.
    is_written(&fx.write("f", b"new").await);
    assert_eq!(std::fs::read(fx.p("f")).unwrap(), b"new");
    assert_eq!(names(&fx.work), ["f"]);
}

// ---------------------------------------------------------------------------------------------
// Row 20: DELETE /v1/files
// ---------------------------------------------------------------------------------------------

fn is_deleted(a: &Answer) {
    assert!(
        matches!(a.status, 200 | 204),
        "delete status {} body {}",
        a.status,
        String::from_utf8_lossy(&a.body)
    );
}

/// row: 20
#[tokio::test]
async fn delete_removes_a_file_and_then_it_is_404() {
    let fx = Fx::new();
    std::fs::write(fx.p("f"), b"x").unwrap();
    std::fs::write(fx.p("keep"), b"x").unwrap();
    is_deleted(&fx.delete(&[("path", &fx.rel("f"))]).await);
    assert!(!fx.p("f").exists());
    assert!(fx.p("keep").exists());
    is_err(&fx.delete(&[("path", &fx.rel("f"))]).await, 404, "not_found");
    is_err(&fx.read("f").await, 404, "not_found");
    let (code, _) = fx.exec(&format!("test -e {}", fx.abs("f"))).await;
    assert_ne!(code, 0);
}

/// row: 20
#[tokio::test]
async fn delete_removes_a_symlink_not_its_target() {
    let fx = Fx::new();
    std::fs::write(fx.p("t"), b"x").unwrap();
    std::os::unix::fs::symlink("t", fx.p("l")).unwrap();
    is_deleted(&fx.delete(&[("path", &fx.rel("l"))]).await);
    assert!(std::fs::symlink_metadata(fx.p("l")).is_err());
    assert_eq!(std::fs::read(fx.p("t")).unwrap(), b"x");
}

/// row: 20
#[tokio::test]
async fn delete_removes_an_empty_directory() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("e")).unwrap();
    is_deleted(&fx.delete(&[("path", &fx.rel("e"))]).await);
    assert!(!fx.p("e").exists());
}

/// row: 20
#[tokio::test]
async fn delete_a_non_empty_directory_needs_recursive() {
    let fx = Fx::new();
    std::fs::create_dir_all(fx.p("t/sub/deeper")).unwrap();
    std::fs::write(fx.p("t/sub/deeper/f"), b"x").unwrap();
    let a = fx.delete(&[("path", &fx.rel("t"))]).await;
    is_err(&a, 409, "directory_not_empty");
    assert!(fx.p("t/sub/deeper/f").exists(), "nothing removed");
    let b = fx.delete(&[("path", &fx.rel("t")), ("recursive", "false")]).await;
    is_err(&b, 409, "directory_not_empty");
    is_deleted(&fx.delete(&[("path", &fx.rel("t")), ("recursive", "true")]).await);
    assert!(!fx.p("t").exists());
    // `recursive=true` on a path that is not there is still 404.
    is_err(&fx.delete(&[("path", &fx.rel("t")), ("recursive", "true")]).await, 404, "not_found");
}

// ---------------------------------------------------------------------------------------------
// Row 21: GET /v1/files/stat
// ---------------------------------------------------------------------------------------------

async fn stat(fx: &Fx, name: &str) -> Answer {
    fx.get("/v1/files/stat", &[("path", &fx.rel(name))], &[]).await
}

/// row: 21
#[tokio::test]
async fn stat_describes_a_file() {
    let fx = Fx::new();
    std::fs::write(fx.p("f"), b"twelve bytes").unwrap();
    std::fs::set_permissions(fx.p("f"), std::fs::Permissions::from_mode(0o751)).unwrap();
    set_mtime(&fx.p("f"), 1_700_000_000);
    let a = stat(&fx, "f").await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert!(a.header("content-type").is_some_and(|c| c.starts_with("application/json")));
    let v = a.json();
    assert_eq!(v["kind"], "file");
    assert_eq!(v["size"], 12);
    assert!(mode_is(&v["mode"], 0o751), "mode {}", v["mode"]);
    assert!(mtime_is(&v["mtime"], 1_700_000_000), "mtime {}", v["mtime"]);
    assert_eq!(v["writable"], true);
    let tag = v["etag"].as_str().expect("etag").to_string();
    assert_eq!(etag(&fx.read("f").await), tag, "the same ETag a read carries");
    // The RPC's stat agrees on size and mode.
    let (code, out) = fx.exec(&format!("stat -c '%s %a' -- {}", fx.abs("f"))).await;
    assert_eq!((code, String::from_utf8(out).unwrap().trim()), (0, "12 751"));
}

/// row: 21
#[tokio::test]
async fn stat_names_every_kind() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("d")).unwrap();
    std::fs::write(fx.p("f"), b"x").unwrap();
    std::os::unix::fs::symlink("f", fx.p("link")).unwrap();
    std::os::unix::fs::symlink("nowhere", fx.p("dangling")).unwrap();
    assert!(Command::new("mkfifo").arg(fx.p("fifo")).status().unwrap().success());
    for (name, kind) in [
        ("f", "file"),
        ("d", "directory"),
        ("link", "symlink"),
        ("dangling", "symlink"),
        ("fifo", "other"),
    ] {
        let a = stat(&fx, name).await;
        assert_eq!(a.status, 200, "{name}: {}", String::from_utf8_lossy(&a.body));
        assert_eq!(a.json()["kind"], kind, "{name}");
    }
    assert_eq!(stat(&fx, "fifo").await.json()["size"], 0);
    assert!(mode_is(&stat(&fx, "d").await.json()["mode"], std::fs::metadata(fx.p("d")).unwrap().mode() & 0o7777));
}

/// row: 21
#[tokio::test]
async fn stat_reports_writable_for_the_caller() {
    let fx = Fx::new();
    assert_ne!(std::fs::metadata(&fx.work).unwrap().uid(), 0, "this test must not run as root");
    std::fs::write(fx.p("ro"), b"x").unwrap();
    std::fs::set_permissions(fx.p("ro"), std::fs::Permissions::from_mode(0o444)).unwrap();
    std::fs::write(fx.p("rw"), b"x").unwrap();
    assert_eq!(stat(&fx, "ro").await.json()["writable"], false);
    assert_eq!(stat(&fx, "rw").await.json()["writable"], true);
}

/// row: 21
#[tokio::test]
async fn stat_missing_is_404() {
    let fx = Fx::new();
    is_err(&stat(&fx, "missing").await, 404, "not_found");
    is_err(&stat(&fx, "missing/deeper").await, 404, "not_found");
    let a = fx.get("/v1/files/stat", &[], &[]).await;
    assert_eq!(a.status, 400);
    assert!(a.json()["error"]["code"].is_string());
}

// ---------------------------------------------------------------------------------------------
// Rows 22, 23: GET /v1/files/list
// ---------------------------------------------------------------------------------------------

fn entries(a: &Answer) -> Vec<Value> {
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()["entries"].as_array().expect("entries array").clone()
}

fn entry_names(v: &[Value], base: &str) -> Vec<String> {
    v.iter()
        .map(|e| norm(e["name"].as_str().or(e["path"].as_str()).expect("entry name"), base))
        .collect()
}

/// row: 22
#[tokio::test]
async fn list_gives_immediate_entries_with_kind_and_size() {
    let fx = Fx::new();
    let base = fx.rel("l");
    std::fs::create_dir_all(fx.p("l/sub/deep")).unwrap();
    std::fs::write(fx.p("l/b.txt"), b"12345").unwrap();
    std::fs::write(fx.p("l/a.txt"), b"").unwrap();
    std::fs::write(fx.p("l/.hidden"), b"hh").unwrap();
    std::fs::write(fx.p("l/sub/deep/inner"), b"x").unwrap();
    std::os::unix::fs::symlink("b.txt", fx.p("l/link")).unwrap();
    let a = fx.get("/v1/files/list", &[("path", &base)], &[]).await;
    let list = entries(&a);
    assert_eq!(a.json()["truncated"], false);
    let by_name: BTreeMap<String, &Value> = list
        .iter()
        .map(|e| (norm(e["name"].as_str().or(e["path"].as_str()).unwrap(), &base), e))
        .collect();
    assert_eq!(
        by_name.keys().cloned().collect::<Vec<_>>(),
        [".hidden", "a.txt", "b.txt", "link", "sub"],
        "immediate entries only, hidden included"
    );
    assert_eq!((by_name["a.txt"]["kind"].clone(), by_name["a.txt"]["size"].clone()), ("file".into(), 0.into()));
    assert_eq!((by_name["b.txt"]["kind"].clone(), by_name["b.txt"]["size"].clone()), ("file".into(), 5.into()));
    assert_eq!(by_name[".hidden"]["size"], 2);
    assert_eq!(by_name["sub"]["kind"], "directory");
    assert_eq!(by_name["link"]["kind"], "symlink");
    // The RPC's `ls -A` names the same set.
    let (_, ls) = fx.exec(&format!("ls -A -- {}", fx.abs("l"))).await;
    let mut want: Vec<String> = String::from_utf8(ls).unwrap().lines().map(String::from).collect();
    want.sort();
    assert_eq!(entry_names(&list, &base).into_iter().collect::<std::collections::BTreeSet<_>>().into_iter().collect::<Vec<_>>(), want);
}

/// row: 22
#[tokio::test]
async fn list_is_sorted_by_name() {
    let fx = Fx::new();
    let base = fx.rel("s");
    std::fs::create_dir(fx.p("s")).unwrap();
    for n in ["zeta", "alpha", "Beta", ".dot", "mid", "10", "9"] {
        std::fs::write(fx.p(&format!("s/{n}")), b"").unwrap();
    }
    let a = fx.get("/v1/files/list", &[("path", &base)], &[]).await;
    assert_eq!(
        entry_names(&entries(&a), &base),
        [".dot", "10", "9", "Beta", "alpha", "mid", "zeta"],
        "byte order of the name"
    );
}

/// row: 22
#[tokio::test]
async fn list_truncates_at_the_cap() {
    let fx = Fx::new();
    let base = fx.rel("t");
    std::fs::create_dir(fx.p("t")).unwrap();
    for i in 0..10 {
        std::fs::write(fx.p(&format!("t/f{i}")), b"").unwrap();
    }
    let a = fx.get("/v1/files/list", &[("path", &base), ("limit", "3")], &[]).await;
    let list = entries(&a);
    assert_eq!(entry_names(&list, &base), ["f0", "f1", "f2"], "the first three in order");
    assert_eq!(a.json()["truncated"], true);
    let b = fx.get("/v1/files/list", &[("path", &base), ("limit", "10")], &[]).await;
    assert_eq!(entries(&b).len(), 10);
    assert_eq!(b.json()["truncated"], false);
}

/// row: 22
#[tokio::test]
async fn list_errors() {
    let fx = Fx::new();
    std::fs::write(fx.p("f"), b"x").unwrap();
    let get = |n: &str| {
        let p = fx.rel(n);
        let fx = &fx;
        async move { fx.get("/v1/files/list", &[("path", &p)], &[]).await }
    };
    is_err(&get("missing").await, 404, "not_found");
    is_err(&get("f").await, 400, "not_a_directory");
    // A directory with no `path` lists the root.
    let a = fx.get("/v1/files/list", &[], &[]).await;
    assert!(entry_names(&entries(&a), ".").contains(&"work".to_string()));
}

fn tree(fx: &Fx) {
    for d in ["t/a/b", "t/ignored", "t/.git/hooks", "t/.hidden"] {
        std::fs::create_dir_all(fx.p(d)).unwrap();
    }
    for f in [
        "t/z.rs", "t/a/x.rs", "t/a/b/y.rs", "t/a/n.txt", "t/ignored/i.rs", "t/k.log",
        "t/.git/hooks/h.rs", "t/.hidden/h.rs",
    ] {
        std::fs::write(fx.p(f), b"x").unwrap();
    }
    std::fs::write(fx.p("t/.gitignore"), b"ignored/\n*.log\n").unwrap();
}

/// row: 23
#[tokio::test]
async fn list_glob_matches_a_tree_honouring_gitignore_and_skipping_git() {
    let fx = Fx::new();
    tree(&fx);
    let base = fx.rel("t");
    let a = fx.get("/v1/files/list", &[("path", &base), ("glob", "**/*.rs")], &[]).await;
    assert_eq!(
        entry_names(&entries(&a), &base),
        [".hidden/h.rs", "a/b/y.rs", "a/x.rs", "z.rs"],
        "recursive, sorted, no ignored/, no .git/"
    );
    assert!(entries(&a).iter().all(|e| e["kind"] == "file"));
    // A pattern with no slash matches the name at any depth.
    let b = fx.get("/v1/files/list", &[("path", &base), ("glob", "*.rs")], &[]).await;
    assert_eq!(entry_names(&entries(&b), &base), [".hidden/h.rs", "a/b/y.rs", "a/x.rs", "z.rs"]);
    let c = fx.get("/v1/files/list", &[("path", &base), ("glob", "a/**/*.txt")], &[]).await;
    assert_eq!(entry_names(&entries(&c), &base), ["a/n.txt"]);
    let d = fx.get("/v1/files/list", &[("path", &base), ("glob", "**/*.log")], &[]).await;
    assert!(entries(&d).is_empty(), "k.log is gitignored");
    // The RPC's `rg --files` names the same files.
    let (_, rg) = fx
        .exec(&format!("cd {} && rg --files --hidden --no-require-git --glob '!.git' --glob '*.rs'", fx.abs("t")))
        .await;
    let mut want: Vec<String> = String::from_utf8(rg).unwrap().lines().map(String::from).collect();
    want.sort();
    assert_eq!(entry_names(&entries(&b), &base), want);
}

/// row: 23
#[tokio::test]
async fn list_depth_limits_the_walk() {
    let fx = Fx::new();
    tree(&fx);
    let base = fx.rel("t");
    let a = fx.get("/v1/files/list", &[("path", &base), ("glob", "**/*.rs"), ("depth", "2")], &[]).await;
    assert_eq!(entry_names(&entries(&a), &base), [".hidden/h.rs", "a/x.rs", "z.rs"]);
    let b = fx.get("/v1/files/list", &[("path", &base), ("glob", "**/*.rs"), ("depth", "1")], &[]).await;
    assert_eq!(entry_names(&entries(&b), &base), ["z.rs"]);
    let c = fx.get("/v1/files/list", &[("path", &base), ("glob", "[")], &[]).await;
    is_err(&c, 400, "invalid_query");
    let d = fx.get("/v1/files/list", &[("path", &base), ("depth", "x")], &[]).await;
    assert_eq!(d.status, 400);
    assert_eq!(d.json()["error"]["code"], "invalid_query");
}

// ---------------------------------------------------------------------------------------------
// Row 24: GET /v1/files/search
// ---------------------------------------------------------------------------------------------

struct Hit {
    path: String,
    line: u64,
    text: String,
    is_match: bool,
}

fn hits(a: &Answer, base: &str) -> Vec<Hit> {
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    let v = a.json();
    let arr = v["hits"].as_array().or(v["matches"].as_array()).expect("hits array");
    arr.iter()
        .map(|h| Hit {
            path: norm(h["path"].as_str().expect("hit path"), base),
            line: h["line"].as_u64().expect("hit line"),
            text: h["text"].as_str().expect("hit text").to_string(),
            is_match: h["is_match"].as_bool().unwrap_or(true),
        })
        .collect()
}

fn corpus(fx: &Fx) {
    std::fs::create_dir_all(fx.p("s/sub")).unwrap();
    std::fs::create_dir_all(fx.p("s/ignored")).unwrap();
    std::fs::create_dir_all(fx.p("s/.git")).unwrap();
    std::fs::write(fx.p("s/c.txt"), "nothing\nfoo c\n").unwrap();
    std::fs::write(fx.p("s/a.txt"), "alpha\nbeta foo\ngamma\nFOO bar\nfoo(1) and foo\n").unwrap();
    std::fs::write(fx.p("s/sub/b.rs"), "foo\nfooo\n").unwrap();
    std::fs::write(fx.p("s/ignored/i.txt"), "foo hidden by gitignore\n").unwrap();
    std::fs::write(fx.p("s/.git/x"), "foo in git\n").unwrap();
    std::fs::write(fx.p("s/bin.dat"), b"foo\0binary\n").unwrap();
    std::fs::write(fx.p("s/.gitignore"), "ignored/\n").unwrap();
}

/// row: 24
#[tokio::test]
async fn search_is_regex_sorted_and_returns_the_matched_text() {
    let fx = Fx::new();
    corpus(&fx);
    let base = fx.rel("s");
    let a = fx.get("/v1/files/search", &[("path", &base), ("q", "fo+")], &[]).await;
    let h = hits(&a, &base);
    let got: Vec<(String, u64, String)> = h.iter().map(|h| (h.path.clone(), h.line, h.text.clone())).collect();
    let want: Vec<(String, u64, String)> = [
        ("a.txt", 2, "beta foo"),
        ("a.txt", 5, "foo(1) and foo"),
        ("c.txt", 2, "foo c"),
        ("sub/b.rs", 1, "foo"),
        ("sub/b.rs", 2, "fooo"),
    ]
    .iter()
    .map(|(p, l, t)| (p.to_string(), *l, t.to_string()))
    .collect();
    assert_eq!(got, want, "sorted by (path, line); no .git, no gitignored, no binary; lowercase only");
    assert!(h.iter().all(|h| h.is_match));
    assert_eq!(a.json()["truncated"], false);
    // A real regex: an anchor and an alternation.
    let b = fx.get("/v1/files/search", &[("path", &base), ("q", "^(alpha|gamma)$")], &[]).await;
    let got: Vec<(String, u64)> = hits(&b, &base).into_iter().map(|h| (h.path, h.line)).collect();
    assert_eq!(got, [("a.txt".to_string(), 1), ("a.txt".to_string(), 3)]);
    // The RPC's rg finds the same (path, line) pairs.
    let (_, rg) = fx
        .exec(&format!("cd {} && rg -n --no-heading --hidden --no-require-git --glob '!.git' 'fo+' | sort", fx.abs("s")))
        .await;
    let mut rgp: Vec<(String, u64)> = String::from_utf8(rg)
        .unwrap()
        .lines()
        .map(|l| {
            let mut p = l.splitn(3, ':');
            (p.next().unwrap().to_string(), p.next().unwrap().parse().unwrap())
        })
        .collect();
    rgp.sort();
    let mine: Vec<(String, u64)> = hits(&a, &base).into_iter().map(|h| (h.path, h.line)).collect();
    assert_eq!(mine, rgp);
}

/// row: 24
#[tokio::test]
async fn search_literal_ignore_case_and_glob() {
    let fx = Fx::new();
    corpus(&fx);
    let base = fx.rel("s");
    let lit = fx.get("/v1/files/search", &[("path", &base), ("q", "foo(1)"), ("literal", "true")], &[]).await;
    let got: Vec<(String, u64)> = hits(&lit, &base).into_iter().map(|h| (h.path, h.line)).collect();
    assert_eq!(got, [("a.txt".to_string(), 5)]);
    // As a regex, `foo(1)` is `foo1`: no hit.
    let re = fx.get("/v1/files/search", &[("path", &base), ("q", "foo(1)")], &[]).await;
    assert!(hits(&re, &base).is_empty());
    let ic = fx.get("/v1/files/search", &[("path", &base), ("q", "foo bar"), ("ignore_case", "true")], &[]).await;
    let h = hits(&ic, &base);
    assert_eq!(h.len(), 1);
    assert_eq!((h[0].path.as_str(), h[0].line, h[0].text.as_str()), ("a.txt", 4, "FOO bar"));
    let cs = fx.get("/v1/files/search", &[("path", &base), ("q", "foo bar")], &[]).await;
    assert!(hits(&cs, &base).is_empty(), "case-sensitive by default");
    let g = fx.get("/v1/files/search", &[("path", &base), ("q", "foo"), ("glob", "*.rs")], &[]).await;
    let got: Vec<String> = hits(&g, &base).into_iter().map(|h| h.path).collect();
    assert_eq!(got, ["sub/b.rs", "sub/b.rs"]);
    let x = fx.get("/v1/files/search", &[("path", &base), ("q", "foo"), ("glob", "!*.rs")], &[]).await;
    assert!(hits(&x, &base).iter().all(|h| !h.path.ends_with(".rs")));
    // The root may be a file.
    let f = fx.get("/v1/files/search", &[("path", &fx.rel("s/c.txt")), ("q", "foo")], &[]).await;
    assert_eq!(hits(&f, &fx.rel("s/c.txt")).len(), 1);
}

/// row: 24
#[tokio::test]
async fn search_returns_context_lines() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("s")).unwrap();
    std::fs::write(fx.p("s/f.txt"), "1\n2\n3 needle\n4\n5\n6\n7\n8 needle\n9\n").unwrap();
    let base = fx.rel("s");
    let a = fx.get("/v1/files/search", &[("path", &base), ("q", "needle"), ("before", "1"), ("after", "2")], &[]).await;
    let got: Vec<(u64, String, bool)> = hits(&a, &base).into_iter().map(|h| (h.line, h.text, h.is_match)).collect();
    let w = |l: u64, t: &str, m: bool| (l, t.to_string(), m);
    assert_eq!(
        got,
        [w(2, "2", false), w(3, "3 needle", true), w(4, "4", false), w(5, "5", false), w(7, "7", false), w(8, "8 needle", true), w(9, "9", false)]
    );
    // Without context only the matches.
    let b = fx.get("/v1/files/search", &[("path", &base), ("q", "needle")], &[]).await;
    assert_eq!(hits(&b, &base).len(), 2);
    // The RPC's `rg -B1 -A2` shows the same lines.
    let (_, rg) = fx.exec(&format!("rg -n -B1 -A2 needle {}", fx.abs("s/f.txt"))).await;
    let n = String::from_utf8(rg).unwrap().lines().filter(|l| !l.starts_with("--")).count();
    assert_eq!(n, got.len());
}

/// row: 24
#[tokio::test]
async fn search_limit_truncates() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("s")).unwrap();
    for f in ["c", "a", "b"] {
        std::fs::write(fx.p(&format!("s/{f}.txt")), "hit 1\nmiss\nhit 2\n").unwrap();
    }
    let base = fx.rel("s");
    let a = fx.get("/v1/files/search", &[("path", &base), ("q", "hit"), ("limit", "4")], &[]).await;
    let got: Vec<(String, u64)> = hits(&a, &base).into_iter().map(|h| (h.path, h.line)).collect();
    assert_eq!(got.len(), 4);
    assert_eq!(a.json()["truncated"], true);
    // Whatever it kept is sorted, and is the head of the full answer.
    let all = fx.get("/v1/files/search", &[("path", &base), ("q", "hit")], &[]).await;
    let full: Vec<(String, u64)> = hits(&all, &base).into_iter().map(|h| (h.path, h.line)).collect();
    assert_eq!(full.len(), 6);
    assert_eq!(all.json()["truncated"], false);
    assert_eq!(got, full[..4], "the first four by (path, line)");
    let exact = fx.get("/v1/files/search", &[("path", &base), ("q", "hit"), ("limit", "6")], &[]).await;
    assert_eq!(hits(&exact, &base).len(), 6);
    assert_eq!(exact.json()["truncated"], false, "a limit that is not exceeded truncates nothing");
}

/// row: 24
#[tokio::test]
async fn search_bad_requests_are_400() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("s")).unwrap();
    std::fs::write(fx.p("s/f"), "x\n").unwrap();
    let path = fx.rel("s");
    is_err(&fx.get("/v1/files/search", &[("path", &path), ("q", "(")], &[]).await, 400, "invalid_query");
    // The same text is fine as a literal.
    let ok = fx.get("/v1/files/search", &[("path", &path), ("q", "("), ("literal", "true")], &[]).await;
    assert!(hits(&ok, &path).is_empty());
    let none = fx.get("/v1/files/search", &[("path", &path)], &[]).await;
    assert_eq!(none.status, 400);
    assert_eq!(none.json()["error"]["code"], "invalid_query");
    is_err(&fx.get("/v1/files/search", &[("path", &fx.rel("missing")), ("q", "x")], &[]).await, 404, "not_found");
    is_err(&fx.get("/v1/files/search", &[("path", &path), ("q", "x"), ("glob", "[")], &[]).await, 400, "invalid_query");
}

// ---------------------------------------------------------------------------------------------
// Row 25: GET/PUT /v1/files/archive
// ---------------------------------------------------------------------------------------------

/// A 512-byte ustar member header and its padded content.
fn tar_member(name: &str, typeflag: u8, mode: u32, link: &str, content: &[u8]) -> Vec<u8> {
    let mut h = [0u8; 512];
    h[..name.len()].copy_from_slice(name.as_bytes());
    h[100..108].copy_from_slice(format!("{mode:07o}\0").as_bytes());
    h[108..116].copy_from_slice(b"0000000\0");
    h[116..124].copy_from_slice(b"0000000\0");
    h[124..136].copy_from_slice(format!("{:011o}\0", content.len()).as_bytes());
    h[136..148].copy_from_slice(b"14000000000\0");
    h[148..156].copy_from_slice(b"        ");
    h[156] = typeflag;
    h[157..157 + link.len()].copy_from_slice(link.as_bytes());
    h[257..263].copy_from_slice(b"ustar\0");
    h[263..265].copy_from_slice(b"00");
    let sum: u32 = h.iter().map(|b| u32::from(*b)).sum();
    h[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
    let mut out = h.to_vec();
    out.extend_from_slice(content);
    out.resize(out.len().div_ceil(512) * 512, 0);
    out
}

fn tar_end(mut members: Vec<u8>) -> Vec<u8> {
    members.extend_from_slice(&[0u8; 1024]);
    members
}

#[derive(Debug, PartialEq)]
enum Node {
    File { mode: u32, mtime: i64, bytes: Vec<u8> },
    Dir { mode: u32 },
    Link(PathBuf),
}

fn snapshot(root: &Path) -> BTreeMap<String, Node> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Node>) {
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            let rel = p.strip_prefix(root).unwrap().to_str().unwrap().to_string();
            let m = std::fs::symlink_metadata(&p).unwrap();
            if m.file_type().is_symlink() {
                out.insert(rel, Node::Link(std::fs::read_link(&p).unwrap()));
            } else if m.is_dir() {
                out.insert(rel, Node::Dir { mode: m.mode() & 0o7777 });
                walk(root, &p, out);
            } else {
                out.insert(rel, Node::File { mode: m.mode() & 0o7777, mtime: m.mtime(), bytes: std::fs::read(&p).unwrap() });
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn build_tree(fx: &Fx) {
    std::fs::create_dir_all(fx.p("src/deep/er/est")).unwrap();
    std::fs::create_dir_all(fx.p("src/empty")).unwrap();
    std::fs::create_dir_all(fx.p("src/bin")).unwrap();
    std::fs::write(fx.p("src/top.txt"), b"top\n").unwrap();
    std::fs::write(fx.p("src/bin/run.sh"), b"#!/bin/sh\necho hi\n").unwrap();
    std::fs::set_permissions(fx.p("src/bin/run.sh"), std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(fx.p("src/deep/er/est/leaf.bin"), noise(100_000, 9)).unwrap();
    std::fs::write(fx.p("src/ro.txt"), b"read only").unwrap();
    std::fs::set_permissions(fx.p("src/ro.txt"), std::fs::Permissions::from_mode(0o440)).unwrap();
    std::os::unix::fs::symlink("top.txt", fx.p("src/link")).unwrap();
    std::os::unix::fs::symlink("../nowhere", fx.p("src/deep/dangling")).unwrap();
    for (f, t) in [("src/top.txt", 1_600_000_000), ("src/bin/run.sh", 1_650_000_000), ("src/deep/er/est/leaf.bin", 1_500_000_123), ("src/ro.txt", 1_400_000_000)] {
        set_mtime(&fx.p(f), t);
    }
}

fn untar(bytes: &[u8], into: &Path) {
    std::fs::create_dir_all(into).unwrap();
    let mut c = Command::new("tar")
        .args(["-xpf", "-", "-C"])
        .arg(into)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    c.stdin.take().unwrap().write_all(bytes).unwrap();
    assert!(c.wait().unwrap().success(), "tar could not read the archive");
}

fn tar_of(dir: &Path) -> Vec<u8> {
    let o = Command::new("tar").arg("-cf").arg("-").arg("-C").arg(dir).arg(".").output().unwrap();
    assert!(o.status.success());
    o.stdout
}

/// row: 25
#[tokio::test]
async fn archive_get_round_trips_a_tree() {
    let fx = Fx::new();
    build_tree(&fx);
    let a = fx.get("/v1/files/archive", &[("path", &fx.rel("src"))], &[]).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body[..a.body.len().min(300)]));
    assert_eq!(a.header("content-type"), Some("application/x-tar"));
    let out = fx.top.join("extracted");
    untar(&a.body, &out);
    let (want, got) = (snapshot(&fx.p("src")), snapshot(&out));
    assert_eq!(want.len(), 11);
    assert_eq!(got, want, "bytes, modes (exec bit), mtimes, symlinks, empty dirs");
    // The RPC's own tar lists the same members.
    let (code, listing) = fx.exec(&format!("tar -cf - -C {} . | tar -tf -", fx.abs("src"))).await;
    assert_eq!(code, 0);
    let norm_names = |s: &str| -> Vec<String> {
        let mut v: Vec<String> = s
            .lines()
            .map(|l| l.trim_start_matches("./").trim_end_matches('/').to_string())
            .filter(|l| !l.is_empty() && l != ".")
            .collect();
        v.sort();
        v
    };
    let list = Command::new("tar").args(["-tf", "-"]).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
    list.stdin.as_ref().unwrap();
    let mut list = list;
    list.stdin.take().unwrap().write_all(&a.body).unwrap();
    let rest = list.wait_with_output().unwrap();
    assert_eq!(
        norm_names(&String::from_utf8(rest.stdout).unwrap()),
        norm_names(&String::from_utf8(listing).unwrap())
    );
}

/// row: 25
#[tokio::test]
async fn archive_get_streams() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("src")).unwrap();
    std::fs::write(fx.p("src/big"), noise(20 << 20, 21)).unwrap();
    let a = fx.get("/v1/files/archive", &[("path", &fx.rel("src"))], &[]).await;
    assert_eq!(a.status, 200);
    assert_eq!(a.header("transfer-encoding"), Some("chunked"), "the size is not known up front");
    assert_eq!(a.header("content-length"), None);
    let out = fx.top.join("extracted");
    untar(&a.body, &out);
    assert!(std::fs::read(out.join("big")).unwrap() == noise(20 << 20, 21));
}

/// row: 25
#[tokio::test]
async fn archive_put_unpacks_a_tree_keeping_modes_and_mtimes() {
    let fx = Fx::new();
    build_tree(&fx);
    let body = tar_of(&fx.p("src"));
    let a = fx
        .put("/v1/files/archive", &[("path", &fx.rel("dest/nested"))], &[("Content-Type", "application/x-tar")], &body)
        .await;
    is_written(&a);
    assert_eq!(snapshot(&fx.p("dest/nested")), snapshot(&fx.p("src")));
    // Unpacking again over what is there is the same result.
    let b = fx
        .put("/v1/files/archive", &[("path", &fx.rel("dest/nested"))], &[("Content-Type", "application/x-tar")], &body)
        .await;
    is_written(&b);
    assert_eq!(snapshot(&fx.p("dest/nested")), snapshot(&fx.p("src")));
    // The RPC sees the tree the same way.
    let (code, out) = fx.exec(&format!("cd {} && find . | sort", fx.abs("dest/nested"))).await;
    let (code2, want) = fx.exec(&format!("cd {} && find . | sort", fx.abs("src"))).await;
    assert_eq!((code, code2), (0, 0));
    assert_eq!(out, want);
}

/// row: 25
#[tokio::test]
async fn archive_errors() {
    let fx = Fx::new();
    is_err(&fx.get("/v1/files/archive", &[("path", &fx.rel("missing"))], &[]).await, 404, "not_found");
    // Not a tar at all.
    let a = fx.put("/v1/files/archive", &[("path", &fx.rel("dest"))], &[("Content-Type", "application/x-tar")], &noise(2000, 1)).await;
    assert_eq!(a.status, 400, "{}", String::from_utf8_lossy(&a.body));
    assert!(a.json()["error"]["code"].is_string());
    // Members that would land outside the destination are refused, and nothing escapes.
    for (label, members) in [
        ("dotdot", tar_member("../escape.txt", b'0', 0o644, "", b"out")),
        ("absolute", tar_member(&fx.abs("abs-escape.txt"), b'0', 0o644, "", b"out")),
        (
            "through a link",
            [tar_member("l", b'2', 0o777, "..", b""), tar_member("l/through.txt", b'0', 0o644, "", b"out")].concat(),
        ),
    ] {
        let r = fx
            .put("/v1/files/archive", &[("path", &fx.rel("dest"))], &[("Content-Type", "application/x-tar")], &tar_end(members))
            .await;
        assert_eq!(r.status, 400, "{label}: {}", String::from_utf8_lossy(&r.body));
        assert!(r.json()["error"]["code"].is_string(), "{label}");
        for p in ["escape.txt", "abs-escape.txt", "through.txt"] {
            assert!(!fx.p(p).exists(), "{label}: {p} escaped");
            assert!(!fx.p(&format!("dest/{p}")).exists() || label == "through a link");
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Identity: the run-as user (rows 18-25)
// ---------------------------------------------------------------------------------------------

/// row: 19, 20, 25
#[tokio::test]
async fn under_run_as_files_are_written_as_that_user() {
    let fx = Fx::root();
    let nobody = std::fs::metadata("/proc/self").map(|_| 65534u32).unwrap();
    let (code, id) = fx.exec("id -u").await;
    assert_eq!((code, String::from_utf8(id).unwrap().trim()), (0, "65534"), "commands run as nobody");
    is_written(&fx.write("made/by/put.txt", b"mine").await);
    for p in ["made", "made/by", "made/by/put.txt"] {
        assert_eq!(std::fs::metadata(fx.p(p)).unwrap().uid(), nobody, "{p} is owned by the run-as user");
    }
    // Replacing a file keeps it theirs.
    is_written(&fx.write("made/by/put.txt", b"again").await);
    assert_eq!(std::fs::metadata(fx.p("made/by/put.txt")).unwrap().uid(), nobody);
    // An unpacked archive is theirs too.
    let body = tar_end([tar_member("d/", b'5', 0o755, "", b""), tar_member("d/f", b'0', 0o644, "", b"x")].concat());
    is_written(&fx.put("/v1/files/archive", &[("path", &fx.rel("unpacked"))], &[("Content-Type", "application/x-tar")], &body).await);
    for p in ["unpacked", "unpacked/d", "unpacked/d/f"] {
        assert_eq!(std::fs::metadata(fx.p(p)).unwrap().uid(), nobody, "{p}");
    }
    // The run-as user may delete what it wrote.
    is_deleted(&fx.delete(&[("path", &fx.rel("made")), ("recursive", "true")]).await);
    assert!(!fx.p("made").exists());
}

/// row: 18, 21, 22, 24, 25
#[tokio::test]
async fn under_run_as_what_only_root_can_read_is_403() {
    let fx = Fx::root();
    // Ours (the test's) and 0600, so nobody cannot read it; root could.
    std::fs::write(fx.p("mine"), b"private").unwrap();
    std::fs::set_permissions(fx.p("mine"), std::fs::Permissions::from_mode(0o600)).unwrap();
    // Root's, in a directory only root enters.
    let sh = "umask 077; mkdir work/locked && echo secret > work/locked/f && echo s > work/rootfile";
    let st = Command::new("sudo").args(["-n", "sh", "-c", sh]).current_dir(&fx.top).status().unwrap();
    assert!(st.success());
    is_err(&fx.read("mine").await, 403, "permission_denied");
    is_err(&fx.read("rootfile").await, 403, "permission_denied");
    is_err(&fx.read("locked/f").await, 403, "permission_denied");
    let (code, _) = fx.exec(&format!("cat -- {} 2>/dev/null", fx.abs("rootfile"))).await;
    assert_ne!(code, 0, "the RPC, as nobody, cannot read it either");
    // The directory only root enters cannot be listed, searched or archived.
    is_err(&fx.get("/v1/files/list", &[("path", &fx.rel("locked"))], &[]).await, 403, "permission_denied");
    is_err(&fx.get("/v1/files/search", &[("path", &fx.rel("locked")), ("q", "secret")], &[]).await, 403, "permission_denied");
    is_err(&fx.get("/v1/files/archive", &[("path", &fx.rel("locked"))], &[]).await, 403, "permission_denied");
    // Stat needs no read right, and says the caller cannot write it.
    let s = stat(&fx, "rootfile").await;
    assert_eq!(s.status, 200, "{}", String::from_utf8_lossy(&s.body));
    assert_eq!(s.json()["writable"], false);
    assert_eq!(std::fs::read(fx.p("mine")).unwrap(), b"private");
}
