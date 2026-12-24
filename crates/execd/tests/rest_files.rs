//! `/v1/files*` against the real binary (DESIGN.md "Files"; tracker rows 18-25).
//!
//! Every test does something only the REST routes can: a request to `/v1/files...`, its exact status,
//! the `{"error":{"code","message"}}` body, and the effect on disk read back with `std::fs`. Bodies are the
//! DESIGN.md "Response shapes", member for member: the stat object (`mode` is `"0755"`, `mtime` RFC 3339 with
//! nanoseconds, `symlink` when the path is a link), `{"entries":[{"path","kind","size","symlink"?}],"truncated"}`,
//! `{"matches":[{"path","line","text","is_match"}],"truncated"}`, `PUT` `201`/`200` with the stat object,
//! `DELETE` and archive `PUT` `204`. Where the RPC (`POST /`) can do the same job (`cat`, `stat`, `rg`, `tar`),
//! the same test asks it too and compares what each saw. Two legs run execd as root with `EXECD_RUN_AS=nobody`.
//!
//! Where the design leaves a case open, one answer is asserted and named here:
//! - the stat object's and a `PUT` answer's `path` is the path as the request wrote it;
//! - a directory's `size` (stat, list) is what the filesystem says (`st_size`), as in ShellFs;
//! - a search's `path` is relative to the requested directory; when the root is a file it is the path as requested;
//! - a missing `q` and an unparsable `glob` are `400 invalid_query`; an unparsable `depth`, `limit`, `before` or
//!   `after` is `400 invalid_request` (a query that does not parse, DESIGN.md "Generic codes").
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
use support::http::{Answer, request};
use support::rest::{Rest, assert_error};

// ---------------------------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------------------------

/// A server and a `work` directory under its root, so a root-relative path is `work/<name>`.
struct Fx {
    #[allow(dead_code)]
    e: Execd,
    addr: SocketAddr,
    rest: Rest,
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
        // `/var/tmp`, not the default temp dir under `~/.cache`: the run-as user (`nobody`) cannot traverse
        // `~/.cache`, so a root under it would be unreachable to the very identity under test. An accepted
        // exception to "scratch in ~/.cache"; the directory is removed (as root) when the fixture drops.
        let keep = tempfile::tempdir_in("/var/tmp").unwrap();
        std::fs::set_permissions(keep.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
        let top = keep.path().to_path_buf();
        let e = Execd::start_as_root_in(Some(&top), &[("EXECD_RUN_AS", "nobody")], &[]);
        Self::from(e, top, true, Some(keep))
    }

    fn from(e: Execd, top: PathBuf, root: bool, keep: Option<tempfile::TempDir>) -> Self {
        let work = top.join("work");
        std::fs::create_dir_all(&work).unwrap();
        // Anyone may create here: under `EXECD_RUN_AS` the writer is `nobody`.
        std::fs::set_permissions(&work, std::fs::Permissions::from_mode(0o777)).unwrap();
        Self {
            addr: SocketAddr::V4(e.addr),
            rest: Rest::new(e.addr.into(), None),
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

    async fn call(
        &self,
        method: &str,
        target: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Answer {
        self.rest.call_big(method, target, headers, body).await
    }
    async fn get(&self, route: &str, params: &[(&str, &str)], headers: &[(&str, &str)]) -> Answer {
        self.call("GET", &target(route, params), headers, b"").await
    }
    async fn put(
        &self,
        route: &str,
        params: &[(&str, &str)],
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Answer {
        self.call("PUT", &target(route, params), headers, body)
            .await
    }
    async fn delete(&self, params: &[(&str, &str)]) -> Answer {
        self.call("DELETE", &target("/v1/files", params), &[], b"")
            .await
    }
    /// `GET /v1/files?path=<root-relative name under work>`.
    async fn read(&self, name: &str) -> Answer {
        self.get("/v1/files", &[("path", &self.rel(name))], &[])
            .await
    }
    async fn write(&self, name: &str, body: &[u8]) -> Answer {
        self.put("/v1/files", &[("path", &self.rel(name))], &[], body)
            .await
    }

    /// Run `script` under `sh -c` through the RPC: its exit code and stdout bytes.
    /// A tool the RPC's reference answer uses (`rg`): the test fails, naming it, where the host lacks it,
    /// rather than comparing against an empty reference.
    async fn need(&self, tool: &str) {
        let (code, _) = self.exec(&format!("command -v {tool}")).await;
        assert_eq!(
            code, 0,
            "this test needs `{tool}` on the host (the RPC's reference answer)"
        );
    }

    async fn exec(&self, script: &str) -> (i64, Vec<u8>) {
        let a = self
            .rest
            .rpc(&json!({"command":"sh","args":["-c",script],"timeout_ms":60_000}))
            .await;
        assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
        let v = a.json();
        let out = base64::engine::general_purpose::STANDARD
            .decode(v["stdout"].as_str().unwrap_or(""))
            .unwrap();
        let code = v["exit_code"].as_i64().unwrap();
        if code == 127 {
            let err = base64::engine::general_purpose::STANDARD
                .decode(v["stderr"].as_str().unwrap_or(""))
                .unwrap();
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

/// The standard error body on a `/v1` route: status, stable `code`, human `message`, nothing else.
fn is_err(a: &Answer, status: u16, code: &str) {
    assert_error(a, status, code);
}

/// RFC 3339 UTC with nine fractional digits, from a time since the epoch.
fn rfc3339(since_epoch: Duration) -> String {
    let secs = since_epoch.as_secs() as i64;
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:09}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        since_epoch.subsec_nanos()
    )
}

/// `mode` as the stat object writes it: four octal digits.
fn mode_text(mode: u32) -> String {
    format!("{:04o}", mode & 0o7777)
}

/// Assert `v` is exactly the stat object of `disk` as `req` named it (every member, no other), read back from the
/// disk with `std::fs`; returns its `etag`, which must be a quoted strong ETag.
fn assert_stat(v: &Value, req: &str, disk: &Path, writable: bool) -> String {
    let m = std::fs::metadata(disk).unwrap();
    let kind = if m.is_file() {
        "file"
    } else if m.is_dir() {
        "directory"
    } else {
        "other"
    };
    let mtime = rfc3339(m.modified().unwrap().duration_since(UNIX_EPOCH).unwrap());
    let mut want = json!({
        "path": req, "kind": kind, "size": m.len(), "mtime": mtime,
        "mode": mode_text(m.mode()), "writable": writable,
    });
    if let Ok(link) = std::fs::read_link(disk) {
        want["symlink"] = json!(link.to_str().unwrap());
    }
    let mut got = v.clone();
    let tag = got
        .as_object_mut()
        .and_then(|o| o.remove("etag"))
        .unwrap_or_else(|| panic!("an etag in {v}"));
    assert_eq!(got, want, "the stat object of {}", disk.display());
    let tag = tag.as_str().expect("etag is a string").to_string();
    assert!(
        tag.len() > 2
            && tag.starts_with('"')
            && tag.ends_with('"')
            && !tag[1..tag.len() - 1].contains('"'),
        "a quoted strong ETag, got {tag}"
    );
    tag
}

impl Fx {
    /// `PUT /v1/files?path=work/<name>` that must answer `201` (`created`) or `200` with the stat object of
    /// what it wrote (`ETag` header = the object's `etag`). The answer.
    async fn wrote(&self, name: &str, body: &[u8], created: bool) -> Answer {
        self.wrote_with(name, &[], body, created).await
    }

    async fn wrote_with(
        &self,
        name: &str,
        headers: &[(&str, &str)],
        body: &[u8],
        created: bool,
    ) -> Answer {
        let req = self.rel(name);
        let a = self
            .put("/v1/files", &[("path", &req)], headers, body)
            .await;
        let want = if created { 201 } else { 200 };
        assert_eq!(
            a.status,
            want,
            "PUT {name}: {}",
            String::from_utf8_lossy(&a.body)
        );
        assert!(
            a.header("content-type")
                .is_some_and(|c| c.starts_with("application/json"))
        );
        let tag = assert_stat(&a.json(), &req, &self.p(name), true);
        assert_eq!(
            a.header("etag"),
            Some(tag.as_str()),
            "the ETag header is the object's etag"
        );
        a
    }
}

/// An archive `PUT` answered `204` with no body.
fn is_unpacked(a: &Answer) {
    assert_eq!(
        a.status,
        204,
        "archive PUT: {}",
        String::from_utf8_lossy(&a.body)
    );
    assert!(a.body.is_empty(), "a 204 has no body");
}

/// The `ETag` header: a quoted strong tag.
fn etag(a: &Answer) -> String {
    let t = a
        .header("etag")
        .unwrap_or_else(|| panic!("no ETag on a {} answer", a.status));
    assert!(
        t.len() > 2 && t.starts_with('"') && t.ends_with('"'),
        "a quoted strong ETag, got {t}"
    );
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

/// Set a file's mtime to `secs` plus a fixed 123,456,789 ns, so the stat object's nanoseconds are exercised.
fn set_mtime(p: &Path, secs: u64) {
    let f = std::fs::File::open(p).unwrap();
    f.set_modified(UNIX_EPOCH + Duration::new(secs, 123_456_789))
        .unwrap();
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
    assert_eq!(a.header("content-length"), Some("70000"));
    etag(&a);
    assert_eq!(a.body, bin);
    let (code, cat) = fx.exec(&format!("cat -- {}", fx.abs("bin"))).await;
    assert_eq!((code, &cat), (0, &bin), "the RPC read the same bytes");
    let e = fx.read("empty").await;
    assert_eq!(e.status, 200);
    assert_eq!(e.header("content-length"), Some("0"));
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
        let a = fx
            .get("/v1/files", &[("path", &path)], &[("Range", range)])
            .await;
        assert_eq!(
            a.status,
            206,
            "{range}: {}",
            String::from_utf8_lossy(&a.body)
        );
        assert_eq!(a.body, body.as_bytes(), "{range}");
        assert_eq!(a.header("content-range"), Some(content_range), "{range}");
        assert_eq!(
            a.header("content-length"),
            Some(body.len().to_string().as_str()),
            "{range}"
        );
        etag(&a);
    }
    // The RPC's way to the same four bytes.
    let (_, tail) = fx
        .exec(&format!("tail -c +3 {} | head -c 4", fx.abs("r")))
        .await;
    let a = fx
        .get("/v1/files", &[("path", &path)], &[("Range", "bytes=2-5")])
        .await;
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
        let a = fx
            .get("/v1/files", &[("path", &path)], &[("Range", range)])
            .await;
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
    fx.wrote("e", b"third!", false).await;
    assert_ne!(etag(&fx.read("e").await), two);
}

/// A rewrite of the same size, inside the same second, with the mtime put back, is a different file to a strong
/// ETag: it follows the bytes, not (size, mtime). `GET If-None-Match` with the stale tag is `200`, not `304`.
/// row: 18
#[tokio::test]
async fn etag_follows_the_bytes_not_size_and_mtime() {
    let fx = Fx::new();
    std::fs::write(fx.p("s"), b"AAAAAAAA").unwrap();
    let mtime = std::fs::metadata(fx.p("s")).unwrap().modified().unwrap();
    let one = etag(&fx.read("s").await);
    std::fs::write(fx.p("s"), b"BBBBBBBB").unwrap();
    std::fs::File::open(fx.p("s"))
        .unwrap()
        .set_modified(mtime)
        .unwrap();
    let after = std::fs::metadata(fx.p("s")).unwrap();
    assert_eq!(
        (after.len(), after.modified().unwrap()),
        (8, mtime),
        "same size, same mtime to the nanosecond"
    );
    let two = etag(&fx.read("s").await);
    assert_ne!(one, two, "the bytes changed, so the ETag did");
    let put = fx
        .put(
            "/v1/files",
            &[("path", &fx.rel("s"))],
            &[("If-Match", &one)],
            b"CCCCCCCC",
        )
        .await;
    is_err(&put, 412, "precondition_failed");
    assert_eq!(
        std::fs::read(fx.p("s")).unwrap(),
        b"BBBBBBBB",
        "nothing written"
    );
    let get = fx
        .get(
            "/v1/files",
            &[("path", &fx.rel("s"))],
            &[("If-None-Match", &one)],
        )
        .await;
    assert_eq!(get.status, 200, "a stale If-None-Match is not a 304");
    assert_eq!(get.body, b"BBBBBBBB");
    let fresh = fx
        .get(
            "/v1/files",
            &[("path", &fx.rel("s"))],
            &[("If-None-Match", &two)],
        )
        .await;
    assert_eq!(fresh.status, 304, "the current tag is a 304");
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
    is_err(&fx.get("/v1/files", &[], &[]).await, 400, "missing_path");
}

/// row: 18
#[tokio::test]
async fn list_of_a_folder_that_cannot_be_entered_is_403_not_empty() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("shut")).unwrap();
    std::fs::write(fx.p("shut/f"), b"x").unwrap();
    std::fs::set_permissions(fx.p("shut"), std::fs::Permissions::from_mode(0o444)).unwrap();
    let path = fx.rel("shut");
    let a = fx
        .get("/v1/files/list", &[("path", path.as_str())], &[])
        .await;
    std::fs::set_permissions(fx.p("shut"), std::fs::Permissions::from_mode(0o755)).unwrap();
    is_err(&a, 403, "permission_denied");
}

#[tokio::test]
async fn get_unreadable_file_is_403() {
    let fx = Fx::new();
    assert_ne!(
        std::fs::metadata(&fx.work).unwrap().uid(),
        0,
        "this test must not run as root"
    );
    std::fs::write(fx.p("secret"), b"nope").unwrap();
    std::fs::set_permissions(fx.p("secret"), std::fs::Permissions::from_mode(0o000)).unwrap();
    is_err(&fx.read("secret").await, 403, "permission_denied");
    let (code, _) = fx
        .exec(&format!("cat -- {} 2>/dev/null", fx.abs("secret")))
        .await;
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
    let created = fx.wrote("a/b/c/new.bin", &bin, true).await;
    assert_eq!(std::fs::read(fx.p("a/b/c/new.bin")).unwrap(), bin);
    let again = b"replaced";
    let replaced = fx.wrote("a/b/c/new.bin", again, false).await;
    assert_ne!(etag(&created), etag(&replaced), "new bytes, new ETag");
    assert_eq!(std::fs::read(fx.p("a/b/c/new.bin")).unwrap(), again);
    fx.wrote("empty", b"", true).await;
    assert_eq!(std::fs::read(fx.p("empty")).unwrap(), b"");
    // What was written reads back, and the RPC sees it.
    assert_eq!(fx.read("a/b/c/new.bin").await.body, again);
    let (code, cat) = fx
        .exec(&format!("cat -- {}", fx.abs("a/b/c/new.bin")))
        .await;
    assert_eq!((code, cat.as_slice()), (0, &again[..]));
    // Absolute paths too.
    let a = fx
        .put("/v1/files", &[("path", &fx.abs("abs.txt"))], &[], b"abs")
        .await;
    assert_eq!(a.status, 201, "{}", String::from_utf8_lossy(&a.body));
    assert_stat(&a.json(), &fx.abs("abs.txt"), &fx.p("abs.txt"), true);
    assert_eq!(std::fs::read(fx.p("abs.txt")).unwrap(), b"abs");
}

/// `etag=false` on a read and a stat: the same bytes and the same object, and no ETag anywhere.
#[tokio::test]
async fn etag_false_answers_without_an_etag() {
    let fx = Fx::new();
    std::fs::write(fx.p("e"), b"0123456789").unwrap();
    let path = fx.rel("e");
    let q = [("path", path.as_str()), ("etag", "false")];
    for (headers, status, body) in [
        (&[][..], 200, "0123456789"),
        (&[("Range", "bytes=2-5")][..], 206, "2345"),
    ] {
        let a = fx.get("/v1/files", &q, headers).await;
        assert_eq!(a.status, status, "{}", String::from_utf8_lossy(&a.body));
        assert_eq!(a.body, body.as_bytes());
        assert_eq!(a.header("etag"), None);
    }
    // No stated size (`/proc`).
    let a = fx
        .get(
            "/v1/files",
            &[("path", "/proc/version"), ("etag", "false")],
            &[],
        )
        .await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert_eq!(a.body, std::fs::read("/proc/version").unwrap());
    assert_eq!(a.header("etag"), None);

    let plain = fx.get("/v1/files/stat", &[("path", &path)], &[]).await;
    let bare = fx.get("/v1/files/stat", &q, &[]).await;
    assert_eq!(bare.status, 200, "{}", String::from_utf8_lossy(&bare.body));
    assert_eq!(bare.header("etag"), None);
    let mut want = plain.json();
    assert!(want.as_object_mut().unwrap().remove("etag").is_some());
    assert_eq!(bare.json(), want);
    // `true` is the default.
    let a = fx
        .get("/v1/files/stat", &[("path", &path), ("etag", "true")], &[])
        .await;
    assert_eq!(a.json(), plain.json());
}

/// A condition needs the ETag the request says it does not want: refused on both routes, never ignored.
#[tokio::test]
async fn etag_false_with_a_condition_is_400() {
    let fx = Fx::new();
    std::fs::write(fx.p("e"), b"x").unwrap();
    let path = fx.rel("e");
    for route in ["/v1/files", "/v1/files/stat"] {
        for name in ["If-Match", "If-None-Match", "If-Range"] {
            let a = fx
                .get(route, &[("path", &path), ("etag", "false")], &[(name, "*")])
                .await;
            is_err(&a, 400, "invalid_request");
        }
        let a = fx.get(route, &[("path", &path), ("etag", "no")], &[]).await;
        is_err(&a, 400, "invalid_request");
    }
    let a = fx
        .put(
            "/v1/files",
            &[("path", &path), ("etag", "false")],
            &[],
            b"y",
        )
        .await;
    is_err(&a, 400, "invalid_request");
    assert_eq!(std::fs::read(fx.p("e")).unwrap(), b"x");
}

/// `If-Range` (RFC 9110 13.1.5): the range only while the file is still the one the client has, else the whole
/// file, so a resumed download never joins two versions.
#[tokio::test]
async fn if_range_gives_the_range_only_on_a_strong_match() {
    let fx = Fx::new();
    std::fs::write(fx.p("r"), b"0123456789").unwrap();
    let path = fx.rel("r");
    let q = [("path", path.as_str())];
    let tag = |a: &Answer| a.header("etag").unwrap().to_owned();
    let old = tag(&fx.get("/v1/files", &q, &[]).await);
    let ranged = [("Range", "bytes=5-"), ("If-Range", old.as_str())];
    let a = fx.get("/v1/files", &q, &ranged).await;
    assert_eq!((a.status, a.body.as_slice()), (206, &b"56789"[..]));

    std::fs::write(fx.p("r"), b"abcdefghij").unwrap();
    let new = tag(&fx.get("/v1/files", &q, &[]).await);
    let weak = format!("W/{new}");
    let date = "Wed, 21 Oct 2015 07:28:00 GMT";
    for stale in [old.as_str(), weak.as_str(), date, "*"] {
        let a = fx
            .get(
                "/v1/files",
                &q,
                &[("Range", "bytes=5-"), ("If-Range", stale)],
            )
            .await;
        assert_eq!(
            (a.status, a.body.as_slice()),
            (200, &b"abcdefghij"[..]),
            "{stale}"
        );
        assert_eq!(a.header("content-range"), None);
        assert_eq!(tag(&a), new);
    }
    // A range past the end of a file that has changed is ignored too, not `416`.
    let a = fx
        .get(
            "/v1/files",
            &q,
            &[("Range", "bytes=50-"), ("If-Range", old.as_str())],
        )
        .await;
    assert_eq!((a.status, a.body.len()), (200, 10));
}

/// row: 19
#[tokio::test]
async fn put_has_no_32_mib_cap() {
    let fx = Fx::new();
    let big = noise(33 * 1024 * 1024 + 5, 11);
    fx.wrote("big", &big, true).await;
    assert!(std::fs::read(fx.p("big")).unwrap() == big, "bytes differ");
}

/// A file write has no size limit of its own: a body past `MAX_REQUEST_BYTES` (the JSON bodies' cap, ~87 MiB)
/// is written whole, and the document promises no `413` for it. The disk is the bound (`507`).
#[tokio::test]
async fn put_has_no_size_limit_below_the_disk() {
    let fx = Fx::new();
    let size = execd::MAX_REQUEST_BYTES + 3 * 1024 * 1024;
    let big = noise(size, 12);
    fx.wrote("huge", &big, true).await;
    assert!(std::fs::read(fx.p("huge")).unwrap() == big, "bytes differ");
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
    until("the reader's first read", || {
        reads.load(Ordering::SeqCst) > 0
    });
    let a = fx.write("w", &vec![b'B'; N]).await;
    stop.store(true, Ordering::SeqCst);
    let torn = reader.join().unwrap();
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert_eq!(torn, None);
    assert!(std::fs::read(fx.p("w")).unwrap().iter().all(|x| *x == b'B'));
}

/// row: 19
#[tokio::test]
async fn put_keeps_an_existing_files_mode() {
    let fx = Fx::new();
    std::fs::write(fx.p("run.sh"), b"#!/bin/sh\n").unwrap();
    std::fs::set_permissions(fx.p("run.sh"), std::fs::Permissions::from_mode(0o755)).unwrap();
    let a = fx.wrote("run.sh", b"#!/bin/sh\necho two\n", false).await;
    assert_eq!(a.json()["mode"], "0755", "the stat object of the kept mode");
    assert_eq!(
        std::fs::read(fx.p("run.sh")).unwrap(),
        b"#!/bin/sh\necho two\n"
    );
    assert_eq!(
        std::fs::metadata(fx.p("run.sh")).unwrap().mode() & 0o7777,
        0o755
    );
    // And it still runs.
    let (code, out) = fx.exec(&fx.abs("run.sh")).await;
    assert_eq!((code, out), (0, b"two\n".to_vec()));
    std::fs::set_permissions(fx.p("run.sh"), std::fs::Permissions::from_mode(0o640)).unwrap();
    assert_eq!(fx.wrote("run.sh", b"x", false).await.json()["mode"], "0640");
    assert_eq!(
        std::fs::metadata(fx.p("run.sh")).unwrap().mode() & 0o7777,
        0o640
    );
}

/// row: 19
#[tokio::test]
async fn put_writes_through_a_symlink() {
    let fx = Fx::new();
    std::fs::write(fx.p("target"), b"old").unwrap();
    std::os::unix::fs::symlink("target", fx.p("link")).unwrap();
    let a = fx.wrote("link", b"through", false).await;
    assert_eq!(
        a.json()["symlink"],
        "target",
        "the path written is a link, and the object says so"
    );
    assert!(
        std::fs::symlink_metadata(fx.p("link"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(std::fs::read(fx.p("target")).unwrap(), b"through");
    // A link to nothing: the target is created.
    std::os::unix::fs::symlink("made-by-put", fx.p("dangling")).unwrap();
    fx.wrote("dangling", b"born", true).await;
    assert!(
        std::fs::symlink_metadata(fx.p("dangling"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(std::fs::read(fx.p("made-by-put")).unwrap(), b"born");
}

/// row: 19
#[tokio::test]
async fn put_if_none_match_star_creates_only() {
    let fx = Fx::new();
    let path = fx.rel("once");
    let hdr = [("If-None-Match", "*")];
    let a = fx.wrote_with("once", &hdr, b"first", true).await;
    drop(a);
    assert_eq!(std::fs::read(fx.p("once")).unwrap(), b"first");
    let b = fx
        .put("/v1/files", &[("path", &path)], &hdr, b"second")
        .await;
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
    let a = fx
        .put(
            "/v1/files",
            &[("path", &path)],
            &[("If-Match", &stale)],
            b"mine",
        )
        .await;
    is_err(&a, 412, "precondition_failed");
    assert_eq!(
        std::fs::read(fx.p("c")).unwrap(),
        b"v2 changed elsewhere",
        "nothing written"
    );
    let current = etag(&fx.read("c").await);
    let b = fx
        .wrote_with("c", &[("If-Match", &current)], b"mine", false)
        .await;
    assert_ne!(
        etag(&b),
        current,
        "the ETag the write answers is the new file's"
    );
    assert_eq!(std::fs::read(fx.p("c")).unwrap(), b"mine");
    // A file that does not exist matches no ETag.
    let m = fx
        .put(
            "/v1/files",
            &[("path", &fx.rel("absent"))],
            &[("If-Match", &current)],
            b"x",
        )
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
    fx.wrote("f", b"one", true).await;
    assert_eq!(names(&fx.work), ["dir", "f"]);
    // Refused by a precondition.
    let a = fx
        .put(
            "/v1/files",
            &[("path", &fx.rel("f"))],
            &[("If-None-Match", "*")],
            b"two",
        )
        .await;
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
        // A server with no such route answers and closes; the writes then fail, and the wait below fails.
        let _ = s.write_all(&head);
        let _ = s.write_all(&noise(1 << 20, 5));
        let _ = s.flush();
        // The server has begun the write once its temp is beside the target (state, not time).
        until("the upload's temp file", || names(&fx.work) != ["f"]);
        // Dropped here: the client hangs up with 49 MB still owed.
    }
    // A write to the same path is answered only after the cut-off one released it (DESIGN K4/K5: one write
    // at a time per path). Refused by its precondition, it changes nothing.
    let sync = fx
        .put(
            "/v1/files",
            &[("path", &fx.rel("f"))],
            &[("If-None-Match", "*")],
            b"sync",
        )
        .await;
    is_err(&sync, 412, "precondition_failed");
    assert_eq!(names(&fx.work), ["f"], "the half upload left no temp");
    assert_eq!(std::fs::read(fx.p("f")).unwrap(), b"old contents");
    // The path is still usable.
    fx.wrote("f", b"new", false).await;
    assert_eq!(std::fs::read(fx.p("f")).unwrap(), b"new");
    assert_eq!(names(&fx.work), ["f"]);
}

/// row: 19
#[tokio::test]
async fn put_to_what_the_run_as_user_may_not_write_is_403() {
    let fx = Fx::new();
    assert_ne!(
        std::fs::metadata(&fx.work).unwrap().uid(),
        0,
        "this test must not run as root"
    );
    // A file that is read-only for its owner (the run-as user here): a replace is refused, as ShellFs refuses it.
    std::fs::write(fx.p("ro"), b"keep me").unwrap();
    std::fs::set_permissions(fx.p("ro"), std::fs::Permissions::from_mode(0o444)).unwrap();
    is_err(&fx.write("ro", b"nope").await, 403, "permission_denied");
    assert_eq!(std::fs::read(fx.p("ro")).unwrap(), b"keep me");
    // A directory it may not create in.
    std::fs::create_dir(fx.p("locked")).unwrap();
    std::fs::set_permissions(fx.p("locked"), std::fs::Permissions::from_mode(0o555)).unwrap();
    let a = fx.write("locked/new", b"nope").await;
    let b = fx.write("locked/deeper/new", b"nope").await;
    std::fs::set_permissions(fx.p("locked"), std::fs::Permissions::from_mode(0o755)).unwrap();
    is_err(&a, 403, "permission_denied");
    is_err(&b, 403, "permission_denied");
    assert!(
        names(&fx.p("locked")).is_empty(),
        "nothing was made in the locked directory"
    );
    assert_eq!(names(&fx.work), ["locked", "ro"]);
    let (code, _) = fx
        .exec(&format!("echo x > {} 2>/dev/null", fx.abs("ro")))
        .await;
    assert_ne!(code, 0, "the RPC cannot write it either");
}

// ---------------------------------------------------------------------------------------------
// Row 20: DELETE /v1/files
// ---------------------------------------------------------------------------------------------

/// `DELETE` answered `204` with no body.
fn is_deleted(a: &Answer) {
    assert_eq!(
        a.status,
        204,
        "delete: {}",
        String::from_utf8_lossy(&a.body)
    );
    assert!(a.body.is_empty(), "a 204 has no body");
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
    is_err(
        &fx.delete(&[("path", &fx.rel("f"))]).await,
        404,
        "not_found",
    );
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
    let b = fx
        .delete(&[("path", &fx.rel("t")), ("recursive", "false")])
        .await;
    is_err(&b, 409, "directory_not_empty");
    is_deleted(
        &fx.delete(&[("path", &fx.rel("t")), ("recursive", "true")])
            .await,
    );
    assert!(!fx.p("t").exists());
    // `recursive=true` on a path that is not there is still 404.
    is_err(
        &fx.delete(&[("path", &fx.rel("t")), ("recursive", "true")])
            .await,
        404,
        "not_found",
    );
}

// ---------------------------------------------------------------------------------------------
// Row 21: GET /v1/files/stat
// ---------------------------------------------------------------------------------------------

async fn stat(fx: &Fx, name: &str) -> Answer {
    fx.get("/v1/files/stat", &[("path", &fx.rel(name))], &[])
        .await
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
    assert!(
        a.header("content-type")
            .is_some_and(|c| c.starts_with("application/json"))
    );
    let v = a.json();
    // The whole object, literally, for this file.
    let tag = v["etag"].as_str().expect("etag").to_string();
    assert_eq!(
        v,
        json!({
            "path": fx.rel("f"), "kind": "file", "size": 12,
            "mtime": "2023-11-14T22:13:20.123456789Z", "mode": "0751", "writable": true, "etag": tag,
        })
    );
    assert_stat(&v, &fx.rel("f"), &fx.p("f"), true);
    assert_eq!(
        a.header("etag"),
        Some(tag.as_str()),
        "the ETag header is the object's etag"
    );
    assert_eq!(
        etag(&fx.read("f").await),
        tag,
        "the same ETag a read carries"
    );
    // The RPC's stat agrees on size and mode.
    let (code, out) = fx
        .exec(&format!("stat -c '%s %a' -- {}", fx.abs("f")))
        .await;
    assert_eq!(
        (code, String::from_utf8(out).unwrap().trim()),
        (0, "12 751")
    );
    // The path is echoed as the request wrote it, absolute or not.
    let b = fx
        .get("/v1/files/stat", &[("path", &fx.abs("f"))], &[])
        .await;
    assert_eq!(b.json()["path"], fx.abs("f"));
}

/// row: 21
#[tokio::test]
async fn stat_names_every_kind_and_a_links_text() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("d")).unwrap();
    std::fs::write(fx.p("f"), b"x").unwrap();
    std::os::unix::fs::symlink("f", fx.p("link")).unwrap();
    std::os::unix::fs::symlink("d", fx.p("dirlink")).unwrap();
    std::os::unix::fs::symlink("nowhere", fx.p("dangling")).unwrap();
    assert!(
        Command::new("mkfifo")
            .arg(fx.p("fifo"))
            .status()
            .unwrap()
            .success()
    );
    // Paths follow symlinks: `kind` describes the target, and `symlink` is the link's own text.
    for (name, kind, link) in [
        ("f", "file", None),
        ("d", "directory", None),
        ("link", "file", Some("f")),
        ("dirlink", "directory", Some("d")),
        ("fifo", "other", None),
    ] {
        let a = stat(&fx, name).await;
        assert_eq!(
            a.status,
            200,
            "{name}: {}",
            String::from_utf8_lossy(&a.body)
        );
        let v = a.json();
        assert_eq!(v["kind"], kind, "{name}");
        assert_eq!(v.get("symlink").and_then(Value::as_str), link, "{name}");
        assert_stat(&v, &fx.rel(name), &fx.p(name), true);
    }
    assert_eq!(stat(&fx, "fifo").await.json()["size"], 0);
    // A dangling link has no target to describe.
    is_err(&stat(&fx, "dangling").await, 404, "not_found");
}

/// row: 21
#[tokio::test]
async fn stat_reports_writable_for_the_caller() {
    let fx = Fx::new();
    assert_ne!(
        std::fs::metadata(&fx.work).unwrap().uid(),
        0,
        "this test must not run as root"
    );
    std::fs::write(fx.p("ro"), b"x").unwrap();
    std::fs::set_permissions(fx.p("ro"), std::fs::Permissions::from_mode(0o444)).unwrap();
    std::fs::write(fx.p("rw"), b"x").unwrap();
    assert_stat(
        &stat(&fx, "ro").await.json(),
        &fx.rel("ro"),
        &fx.p("ro"),
        false,
    );
    assert_stat(
        &stat(&fx, "rw").await.json(),
        &fx.rel("rw"),
        &fx.p("rw"),
        true,
    );
}

/// row: 21
#[tokio::test]
async fn stat_errors() {
    let fx = Fx::new();
    is_err(&stat(&fx, "missing").await, 404, "not_found");
    is_err(&stat(&fx, "missing/deeper").await, 404, "not_found");
    std::fs::write(fx.p("f"), b"x").unwrap();
    is_err(&stat(&fx, "f/below").await, 400, "not_a_directory");
    is_err(
        &fx.get("/v1/files/stat", &[], &[]).await,
        400,
        "missing_path",
    );
}

// ---------------------------------------------------------------------------------------------
// Rows 22, 23: GET /v1/files/list
// ---------------------------------------------------------------------------------------------

/// A list answer: `200`, exactly `{"entries":[..],"truncated":bool}`, every entry exactly
/// `{"path","kind","size"}` (+ `"symlink"` for a link). The entries.
fn entries(a: &Answer) -> Vec<Value> {
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert!(
        a.header("content-type")
            .is_some_and(|c| c.starts_with("application/json"))
    );
    let v = a.json();
    let top: Vec<&str> = v
        .as_object()
        .expect("an object")
        .keys()
        .map(String::as_str)
        .collect();
    // `truncated_by` is there exactly when the answer is cut.
    let cut = v["truncated"].as_bool().expect("truncated");
    // `skipped_unreadable` is there only when something was skipped.
    let skipped = v.get("skipped_unreadable").is_some_and(|n| n != 0);
    assert_eq!(
        top.len(),
        2 + usize::from(cut) + usize::from(skipped),
        "members {top:?}"
    );
    assert_eq!(v.get("truncated_by").is_some(), cut, "{v}");
    let list = v["entries"].as_array().expect("entries array").clone();
    for e in &list {
        let mut keys: Vec<&str> = e
            .as_object()
            .expect("an entry object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        let plain = ["kind", "path", "size"];
        let link = ["kind", "path", "size", "symlink"];
        assert!(
            keys == plain || keys == link,
            "entry members {keys:?} in {e}"
        );
        assert!(
            ["file", "directory", "other"].contains(&e["kind"].as_str().unwrap()),
            "{e}"
        );
        assert!(e["size"].is_u64(), "{e}");
    }
    list
}

fn entry_names(v: &[Value]) -> Vec<String> {
    v.iter()
        .map(|e| e["path"].as_str().expect("entry path").to_string())
        .collect()
}

/// The entry for a name on disk, as the list must show it: kind and size of the target, the link's text.
fn entry_of(path: &str, disk: &Path) -> Value {
    let m = std::fs::metadata(disk).unwrap();
    let kind = if m.is_file() {
        "file"
    } else if m.is_dir() {
        "directory"
    } else {
        "other"
    };
    let mut e = json!({ "path": path, "kind": kind, "size": m.len() });
    if let Ok(link) = std::fs::read_link(disk) {
        e["symlink"] = json!(link.to_str().unwrap());
    }
    e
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
    std::os::unix::fs::symlink("sub", fx.p("l/dirlink")).unwrap();
    std::os::unix::fs::symlink("nowhere", fx.p("l/dangling")).unwrap();
    let a = fx.get("/v1/files/list", &[("path", &base)], &[]).await;
    let list = entries(&a);
    assert_eq!(a.json()["truncated"], false);
    // Immediate entries only, hidden ones included, a dangling link skipped; paths relative to the directory.
    let want: Vec<Value> = [".hidden", "a.txt", "b.txt", "dirlink", "link", "sub"]
        .iter()
        .map(|n| entry_of(n, &fx.p(&format!("l/{n}"))))
        .collect();
    assert_eq!(list, want);
    assert_eq!(
        list[0],
        json!({ "path": ".hidden", "kind": "file", "size": 2 })
    );
    assert_eq!(
        list[4],
        json!({ "path": "link", "kind": "file", "size": 5, "symlink": "b.txt" })
    );
    assert_eq!(
        list[3]["kind"], "directory",
        "a link to a directory lists as one"
    );
    // The RPC's `ls -A` names the same set (and the dangling link, which the list skips).
    let (_, ls) = fx.exec(&format!("ls -A -- {}", fx.abs("l"))).await;
    let mut ls: Vec<String> = String::from_utf8(ls)
        .unwrap()
        .lines()
        .map(String::from)
        .collect();
    ls.retain(|n| n != "dangling");
    ls.sort();
    assert_eq!(entry_names(&list), ls);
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
        entry_names(&entries(&a)),
        [".dot", "10", "9", "Beta", "alpha", "mid", "zeta"],
        "byte order of the name"
    );
}

/// row: 22
#[tokio::test]
async fn list_truncates_at_the_limit_and_defaults_to_1000() {
    let fx = Fx::new();
    let base = fx.rel("t");
    std::fs::create_dir(fx.p("t")).unwrap();
    for i in 0..1005 {
        std::fs::write(fx.p(&format!("t/f{i:04}")), b"").unwrap();
    }
    let a = fx
        .get("/v1/files/list", &[("path", &base), ("limit", "3")], &[])
        .await;
    assert_eq!(
        entry_names(&entries(&a)),
        ["f0000", "f0001", "f0002"],
        "the first three in order"
    );
    assert_eq!(a.json()["truncated"], true);
    let b = fx
        .get("/v1/files/list", &[("path", &base), ("limit", "1005")], &[])
        .await;
    assert_eq!(entries(&b).len(), 1005);
    assert_eq!(
        b.json()["truncated"],
        false,
        "a limit that is not exceeded truncates nothing"
    );
    // No limit: the default, 1000.
    let c = fx.get("/v1/files/list", &[("path", &base)], &[]).await;
    let list = entries(&c);
    assert_eq!(list.len(), 1000);
    assert_eq!(list[999]["path"], "f0999");
    assert_eq!(c.json()["truncated"], true);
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
    is_err(&get("f/below").await, 400, "not_a_directory");
    is_err(
        &fx.get("/v1/files/list", &[], &[]).await,
        400,
        "missing_path",
    );
    for bad in ["x", "-1", "1.5"] {
        let a = fx
            .get(
                "/v1/files/list",
                &[("path", &fx.rel("")), ("limit", bad)],
                &[],
            )
            .await;
        is_err(&a, 400, "invalid_request");
    }
}

fn tree(fx: &Fx) {
    for d in ["t/a/b", "t/ignored", "t/.git/hooks", "t/.hidden"] {
        std::fs::create_dir_all(fx.p(d)).unwrap();
    }
    for f in [
        "t/z.rs",
        "t/a/x.rs",
        "t/a/b/y.rs",
        "t/a/n.txt",
        "t/ignored/i.rs",
        "t/k.log",
        "t/.git/hooks/h.rs",
        "t/.hidden/h.rs",
    ] {
        std::fs::write(fx.p(f), b"x").unwrap();
    }
    std::fs::write(fx.p("t/.gitignore"), b"ignored/\n*.log\n").unwrap();
}

/// `ignore=false`: what the ignore files name is listed and searched, and `.git` with it; `true` is the
/// default.
#[tokio::test]
async fn ignore_false_lists_and_searches_everything() {
    let fx = Fx::new();
    std::fs::create_dir_all(fx.p("i/.git")).unwrap();
    std::fs::create_dir_all(fx.p("i/built")).unwrap();
    std::fs::write(fx.p("i/.gitignore"), "built/\n*.log\n").unwrap();
    for f in ["i/.git/HEAD", "i/built/out", "i/a.log", "i/a.rs"] {
        std::fs::write(fx.p(f), "needle\n").unwrap();
    }
    let base = fx.rel("i");
    let paths = |a: &Answer, key: &str| -> Vec<String> {
        assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
        a.json()[key]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["path"].as_str().unwrap().to_owned())
            .collect()
    };
    let honoured = [".gitignore", "a.rs"];
    let every = [
        ".git",
        ".git/HEAD",
        ".gitignore",
        "a.log",
        "a.rs",
        "built",
        "built/out",
    ];
    for (ignore, want) in [
        (&[][..], &honoured[..]),
        (&[("ignore", "true")][..], &honoured[..]),
        (&[("ignore", "false")][..], &every[..]),
    ] {
        let mut q = vec![("path", base.as_str()), ("depth", "3")];
        q.extend_from_slice(ignore);
        let a = fx.get("/v1/files/list", &q, &[]).await;
        assert_eq!(paths(&a, "entries"), want, "{ignore:?}");
    }
    let q = [("path", base.as_str()), ("q", "needle")];
    let a = fx.get("/v1/files/search", &q, &[]).await;
    assert_eq!(paths(&a, "matches"), ["a.rs"]);
    let q = [q[0], q[1], ("ignore", "false")];
    let a = fx.get("/v1/files/search", &q, &[]).await;
    assert_eq!(
        paths(&a, "matches"),
        [".git/HEAD", "a.log", "a.rs", "built/out"]
    );
    for route in ["/v1/files/list", "/v1/files/search"] {
        let a = fx.get(route, &[q[0], q[1], ("ignore", "no")], &[]).await;
        is_err(&a, 400, "invalid_request");
    }
}

/// row: 23
#[tokio::test]
async fn list_glob_matches_a_tree_honouring_gitignore_and_skipping_git() {
    let fx = Fx::new();
    tree(&fx);
    let base = fx.rel("t");
    let a = fx
        .get(
            "/v1/files/list",
            &[("path", &base), ("glob", "**/*.rs")],
            &[],
        )
        .await;
    assert_eq!(
        entry_names(&entries(&a)),
        [".hidden/h.rs", "a/b/y.rs", "a/x.rs", "z.rs"],
        "recursive, sorted, no ignored/, no .git/"
    );
    let want: Vec<Value> = [".hidden/h.rs", "a/b/y.rs", "a/x.rs", "z.rs"]
        .iter()
        .map(|n| entry_of(n, &fx.p(&format!("t/{n}"))))
        .collect();
    assert_eq!(entries(&a), want, "files, as `{{path,kind,size}}`");
    // A pattern with no slash matches the name at any depth.
    let b = fx
        .get("/v1/files/list", &[("path", &base), ("glob", "*.rs")], &[])
        .await;
    assert_eq!(
        entry_names(&entries(&b)),
        [".hidden/h.rs", "a/b/y.rs", "a/x.rs", "z.rs"]
    );
    let c = fx
        .get(
            "/v1/files/list",
            &[("path", &base), ("glob", "a/**/*.txt")],
            &[],
        )
        .await;
    assert_eq!(entry_names(&entries(&c)), ["a/n.txt"]);
    let d = fx
        .get(
            "/v1/files/list",
            &[("path", &base), ("glob", "**/*.log")],
            &[],
        )
        .await;
    assert!(entries(&d).is_empty(), "k.log is gitignored");
    // The RPC's `rg --files` names the same files.
    fx.need("rg").await;
    let (_, rg) = fx
        .exec(&format!(
            "cd {} && rg --files --hidden --no-require-git --glob '!.git' --glob '*.rs'",
            fx.abs("t")
        ))
        .await;
    let mut want: Vec<String> = String::from_utf8(rg)
        .unwrap()
        .lines()
        .map(String::from)
        .collect();
    want.sort();
    assert_eq!(entry_names(&entries(&b)), want);
}

/// A `.gitignore` in a directory that is not in a repo (no `.git` anywhere) is honoured by list and search.
/// row: 23
#[tokio::test]
async fn gitignore_is_honoured_without_a_git_repo() {
    let fx = Fx::new();
    std::fs::create_dir_all(fx.p("g/skip")).unwrap();
    std::fs::write(fx.p("g/.gitignore"), "skip/\n*.log\n").unwrap();
    for f in ["g/keep.txt", "g/skip/s.txt", "g/a.log"] {
        std::fs::write(fx.p(f), "needle\n").unwrap();
    }
    assert!(!fx.p("g/.git").exists());
    let base = fx.rel("g");
    let l = fx
        .get("/v1/files/list", &[("path", &base), ("glob", "**/*")], &[])
        .await;
    assert_eq!(
        entry_names(&entries(&l)),
        [".gitignore", "keep.txt"],
        "skip/ and *.log are ignored"
    );
    let s = fx
        .get("/v1/files/search", &[("path", &base), ("q", "needle")], &[])
        .await;
    let got: Vec<String> = hits(&s).into_iter().map(|h| h.path).collect();
    assert_eq!(got, ["keep.txt"]);
}

/// `limit` above 10000 or below 1 is `400 invalid_request` naming the bound, never clamped (list and search).
/// row: 22, 24
#[tokio::test]
async fn limit_outside_1_to_10000_is_400_on_list_and_search() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("l")).unwrap();
    std::fs::write(fx.p("l/f"), "x\n").unwrap();
    let path = fx.rel("l");
    for limit in ["10001", "0"] {
        let a = fx
            .get("/v1/files/list", &[("path", &path), ("limit", limit)], &[])
            .await;
        is_err(&a, 400, "invalid_request");
        let b = fx
            .get(
                "/v1/files/search",
                &[("path", &path), ("q", "x"), ("limit", limit)],
                &[],
            )
            .await;
        is_err(&b, 400, "invalid_request");
        for a in [&a, &b] {
            let msg = a.json()["error"]["message"].as_str().unwrap().to_string();
            assert!(
                msg.contains(if limit == "0" { "1" } else { "10000" }),
                "the message names the bound: {msg}"
            );
        }
    }
    // The bounds themselves are valid.
    for limit in ["1", "10000"] {
        let a = fx
            .get("/v1/files/list", &[("path", &path), ("limit", limit)], &[])
            .await;
        assert_eq!(
            a.status,
            200,
            "limit={limit}: {}",
            String::from_utf8_lossy(&a.body)
        );
        let b = fx
            .get(
                "/v1/files/search",
                &[("path", &path), ("q", "x"), ("limit", limit)],
                &[],
            )
            .await;
        assert_eq!(
            b.status,
            200,
            "limit={limit}: {}",
            String::from_utf8_lossy(&b.body)
        );
    }
}

/// row: 23
#[tokio::test]
async fn list_depth_limits_the_walk() {
    let fx = Fx::new();
    tree(&fx);
    let base = fx.rel("t");
    let a = fx
        .get(
            "/v1/files/list",
            &[("path", &base), ("glob", "**/*.rs"), ("depth", "2")],
            &[],
        )
        .await;
    assert_eq!(
        entry_names(&entries(&a)),
        [".hidden/h.rs", "a/x.rs", "z.rs"]
    );
    let b = fx
        .get(
            "/v1/files/list",
            &[("path", &base), ("glob", "**/*.rs"), ("depth", "1")],
            &[],
        )
        .await;
    assert_eq!(entry_names(&entries(&b)), ["z.rs"]);
    let c = fx
        .get("/v1/files/list", &[("path", &base), ("glob", "[")], &[])
        .await;
    is_err(&c, 400, "invalid_query");
    let d = fx
        .get("/v1/files/list", &[("path", &base), ("depth", "x")], &[])
        .await;
    is_err(&d, 400, "invalid_request");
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

/// A search answer: `200`, exactly `{"matches":[..],"truncated":bool}`, every match exactly
/// `{"path","line","text","is_match"}`. The matches.
fn hits(a: &Answer) -> Vec<Hit> {
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert!(
        a.header("content-type")
            .is_some_and(|c| c.starts_with("application/json"))
    );
    let v = a.json();
    // `truncated_by` is there exactly when the answer is cut.
    let cut = v["truncated"].as_bool().expect("truncated is a boolean");
    // `skipped_unreadable` is there only when something was skipped.
    let skipped = v.get("skipped_unreadable").is_some_and(|n| n != 0);
    assert_eq!(
        v.as_object().expect("an object").len(),
        2 + usize::from(cut) + usize::from(skipped),
        "members of {v}"
    );
    assert_eq!(v.get("truncated_by").is_some(), cut, "{v}");
    v["matches"]
        .as_array()
        .expect("matches array")
        .iter()
        .map(|h| {
            assert_eq!(h.as_object().unwrap().len(), 4, "match members in {h}");
            Hit {
                path: h["path"].as_str().expect("hit path").to_string(),
                line: h["line"].as_u64().expect("hit line"),
                text: h["text"].as_str().expect("hit text").to_string(),
                is_match: h["is_match"].as_bool().expect("is_match"),
            }
        })
        .collect()
}

fn corpus(fx: &Fx) {
    std::fs::create_dir_all(fx.p("s/sub")).unwrap();
    std::fs::create_dir_all(fx.p("s/ignored")).unwrap();
    std::fs::create_dir_all(fx.p("s/.git")).unwrap();
    std::fs::write(fx.p("s/c.txt"), "nothing\nfoo c\n").unwrap();
    std::fs::write(
        fx.p("s/a.txt"),
        "alpha\nbeta foo\ngamma\nFOO bar\nfoo(1) and foo\n",
    )
    .unwrap();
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
    let a = fx
        .get("/v1/files/search", &[("path", &base), ("q", "fo+")], &[])
        .await;
    let h = hits(&a);
    let got: Vec<(String, u64, String)> = h
        .iter()
        .map(|h| (h.path.clone(), h.line, h.text.clone()))
        .collect();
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
    assert_eq!(
        got, want,
        "sorted by (path, line); no .git, no gitignored, no binary; lowercase only"
    );
    assert!(h.iter().all(|h| h.is_match));
    assert_eq!(a.json()["truncated"], false);
    // A real regex: an anchor and an alternation.
    let b = fx
        .get(
            "/v1/files/search",
            &[("path", &base), ("q", "^(alpha|gamma)$")],
            &[],
        )
        .await;
    let got: Vec<(String, u64)> = hits(&b).into_iter().map(|h| (h.path, h.line)).collect();
    assert_eq!(got, [("a.txt".to_string(), 1), ("a.txt".to_string(), 3)]);
    // The RPC's rg finds the same (path, line) pairs.
    fx.need("rg").await;
    let (_, rg) = fx
        .exec(&format!(
            "cd {} && rg -n --no-heading --hidden --no-require-git --glob '!.git' 'fo+' | sort",
            fx.abs("s")
        ))
        .await;
    let mut rgp: Vec<(String, u64)> = String::from_utf8(rg)
        .unwrap()
        .lines()
        .map(|l| {
            let mut p = l.splitn(3, ':');
            (
                p.next().unwrap().to_string(),
                p.next().unwrap().parse().unwrap(),
            )
        })
        .collect();
    rgp.sort();
    let mine: Vec<(String, u64)> = hits(&a).into_iter().map(|h| (h.path, h.line)).collect();
    assert_eq!(mine, rgp);
}

/// row: 24
#[tokio::test]
async fn search_literal_ignore_case_and_glob() {
    let fx = Fx::new();
    corpus(&fx);
    let base = fx.rel("s");
    let lit = fx
        .get(
            "/v1/files/search",
            &[("path", &base), ("q", "foo(1)"), ("literal", "true")],
            &[],
        )
        .await;
    let got: Vec<(String, u64)> = hits(&lit).into_iter().map(|h| (h.path, h.line)).collect();
    assert_eq!(got, [("a.txt".to_string(), 5)]);
    // As a regex, `foo(1)` is `foo1`: no hit.
    let re = fx
        .get("/v1/files/search", &[("path", &base), ("q", "foo(1)")], &[])
        .await;
    assert!(hits(&re).is_empty());
    let ic = fx
        .get(
            "/v1/files/search",
            &[("path", &base), ("q", "foo bar"), ("ignore_case", "true")],
            &[],
        )
        .await;
    let h = hits(&ic);
    assert_eq!(h.len(), 1);
    assert_eq!(
        (h[0].path.as_str(), h[0].line, h[0].text.as_str()),
        ("a.txt", 4, "FOO bar")
    );
    let cs = fx
        .get(
            "/v1/files/search",
            &[("path", &base), ("q", "foo bar")],
            &[],
        )
        .await;
    assert!(hits(&cs).is_empty(), "case-sensitive by default");
    let g = fx
        .get(
            "/v1/files/search",
            &[("path", &base), ("q", "foo"), ("glob", "*.rs")],
            &[],
        )
        .await;
    let got: Vec<String> = hits(&g).into_iter().map(|h| h.path).collect();
    assert_eq!(got, ["sub/b.rs", "sub/b.rs"]);
    let x = fx
        .get(
            "/v1/files/search",
            &[("path", &base), ("q", "foo"), ("glob", "!*.rs")],
            &[],
        )
        .await;
    assert!(hits(&x).iter().all(|h| !h.path.ends_with(".rs")));
    // The root may be a file.
    let f = fx
        .get(
            "/v1/files/search",
            &[("path", &fx.rel("s/c.txt")), ("q", "foo")],
            &[],
        )
        .await;
    let h = hits(&f);
    assert_eq!(h.len(), 1);
    assert_eq!(
        h[0].path,
        fx.rel("s/c.txt"),
        "a file root: the path as requested"
    );
}

/// row: 24
#[tokio::test]
async fn search_returns_context_lines() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("s")).unwrap();
    std::fs::write(fx.p("s/f.txt"), "1\n2\n3 needle\n4\n5\n6\n7\n8 needle\n9\n").unwrap();
    let base = fx.rel("s");
    let a = fx
        .get(
            "/v1/files/search",
            &[
                ("path", &base),
                ("q", "needle"),
                ("before", "1"),
                ("after", "2"),
            ],
            &[],
        )
        .await;
    let got: Vec<(u64, String, bool)> = hits(&a)
        .into_iter()
        .map(|h| (h.line, h.text, h.is_match))
        .collect();
    let w = |l: u64, t: &str, m: bool| (l, t.to_string(), m);
    assert_eq!(
        got,
        [
            w(2, "2", false),
            w(3, "3 needle", true),
            w(4, "4", false),
            w(5, "5", false),
            w(7, "7", false),
            w(8, "8 needle", true),
            w(9, "9", false)
        ]
    );
    // Without context only the matches.
    let b = fx
        .get("/v1/files/search", &[("path", &base), ("q", "needle")], &[])
        .await;
    assert_eq!(hits(&b).len(), 2);
    // The RPC's `rg -B1 -A2` shows the same lines.
    fx.need("rg").await;
    let (_, rg) = fx
        .exec(&format!("rg -n -B1 -A2 needle {}", fx.abs("s/f.txt")))
        .await;
    let n = String::from_utf8(rg)
        .unwrap()
        .lines()
        .filter(|l| !l.starts_with("--"))
        .count();
    assert_eq!(n, got.len());
}

/// row: 24
#[tokio::test]
async fn search_says_how_much_it_could_not_read() {
    let fx = Fx::new();
    assert_ne!(
        std::fs::metadata(&fx.work).unwrap().uid(),
        0,
        "this test must not run as root"
    );
    std::fs::create_dir_all(fx.p("s/shut")).unwrap();
    std::fs::write(fx.p("s/ok.txt"), "needle\n").unwrap();
    std::fs::write(fx.p("s/secret.txt"), "needle\n").unwrap();
    std::fs::write(fx.p("s/shut/in.txt"), "needle\n").unwrap();
    let mode = |name: &str, m| {
        std::fs::set_permissions(fx.p(name), std::fs::Permissions::from_mode(m)).unwrap();
    };
    mode("s/secret.txt", 0o000);
    mode("s/shut", 0o000);
    let search = |path: String| {
        let fx = &fx;
        async move {
            fx.get("/v1/files/search", &[("path", &path), ("q", "needle")], &[])
                .await
        }
    };
    let a = search(fx.rel("s")).await;
    let root_file = search(fx.rel("s/secret.txt")).await;
    let root_dir = search(fx.rel("s/shut")).await;
    mode("s/shut", 0o755);
    let paths: Vec<String> = hits(&a).into_iter().map(|h| h.path).collect();
    assert_eq!(paths, ["ok.txt"]);
    assert_eq!(a.json()["skipped_unreadable"], 2, "one file, one folder");
    // What was asked for is not skipped: it is the error.
    is_err(&root_file, 403, "permission_denied");
    is_err(&root_dir, 403, "permission_denied");
}

/// row: 23
#[tokio::test]
async fn list_says_how_much_it_could_not_read() {
    let fx = Fx::new();
    assert_ne!(
        std::fs::metadata(&fx.work).unwrap().uid(),
        0,
        "this test must not run as root"
    );
    std::fs::create_dir_all(fx.p("l/shut")).unwrap();
    std::fs::write(fx.p("l/ok.txt"), "x").unwrap();
    std::fs::write(fx.p("l/shut/in.txt"), "x").unwrap();
    std::os::unix::fs::symlink("shut/in.txt", fx.p("l/into.txt")).unwrap();
    std::os::unix::fs::symlink("nowhere", fx.p("l/gone.txt")).unwrap();
    let mode = |m| {
        std::fs::set_permissions(fx.p("l/shut"), std::fs::Permissions::from_mode(m)).unwrap();
    };
    mode(0o000);
    let base = fx.rel("l");
    let ask = |key: &'static str, value: &'static str| {
        let (fx, base) = (&fx, &base);
        async move {
            fx.get("/v1/files/list", &[("path", base), (key, value)], &[])
                .await
        }
    };
    let deep = ask("depth", "3").await;
    let globbed = ask("glob", "*.txt").await;
    let flat = ask("depth", "1").await;
    mode(0o755);
    // The shut folder and the link into it are counted; the link to nothing is only gone.
    assert_eq!(entry_names(&entries(&deep)), ["ok.txt", "shut"]);
    assert_eq!(deep.json()["skipped_unreadable"], 2);
    assert_eq!(entry_names(&entries(&globbed)), ["ok.txt"]);
    assert_eq!(globbed.json()["skipped_unreadable"], 2);
    // Depth 1 never enters the folder: only the link is out of reach.
    assert_eq!(flat.json()["skipped_unreadable"], 1);
    let open = ask("depth", "3").await;
    assert!(open.json().get("skipped_unreadable").is_none());
}

/// row: 24
#[tokio::test]
async fn search_cuts_a_long_line_around_its_match() {
    let fx = Fx::new();
    let line = format!("{}needle{}", "é".repeat(600), "y".repeat(600));
    std::fs::write(fx.p("long.txt"), format!("{line}\r\n")).unwrap();
    let a = fx
        .get(
            "/v1/files/search",
            &[("path", &fx.rel("long.txt")), ("q", "need.e")],
            &[],
        )
        .await;
    assert_eq!(
        hits(&a)[0].text,
        format!(
            "… {}needle{} … [truncated; columns 351-850 of 1206]",
            "é".repeat(250),
            "y".repeat(244)
        )
    );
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
    let a = fx
        .get(
            "/v1/files/search",
            &[("path", &base), ("q", "hit"), ("limit", "4")],
            &[],
        )
        .await;
    let got: Vec<(String, u64)> = hits(&a).into_iter().map(|h| (h.path, h.line)).collect();
    assert_eq!(got.len(), 4);
    assert_eq!(a.json()["truncated"], true);
    // Whatever it kept is sorted, and is the head of the full answer.
    let all = fx
        .get("/v1/files/search", &[("path", &base), ("q", "hit")], &[])
        .await;
    let full: Vec<(String, u64)> = hits(&all).into_iter().map(|h| (h.path, h.line)).collect();
    assert_eq!(full.len(), 6);
    assert_eq!(all.json()["truncated"], false);
    assert_eq!(got, full[..4], "the first four by (path, line)");
    let exact = fx
        .get(
            "/v1/files/search",
            &[("path", &base), ("q", "hit"), ("limit", "6")],
            &[],
        )
        .await;
    assert_eq!(hits(&exact).len(), 6);
    assert_eq!(
        exact.json()["truncated"],
        false,
        "a limit that is not exceeded truncates nothing"
    );
}

/// row: 24
#[tokio::test]
async fn search_limit_defaults_to_100_and_a_long_line_is_clipped() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("s")).unwrap();
    let many: String = (0..150).map(|i| format!("hit {i}\n")).collect();
    std::fs::write(fx.p("s/many.txt"), many).unwrap();
    let base = fx.rel("s");
    let a = fx
        .get("/v1/files/search", &[("path", &base), ("q", "hit")], &[])
        .await;
    let h = hits(&a);
    assert_eq!(h.len(), 100, "the default limit counts matches");
    assert_eq!(h[99].line, 100);
    assert_eq!(a.json()["truncated"], true);
    // A line of 2000 characters is clipped to 500.
    std::fs::remove_file(fx.p("s/many.txt")).unwrap();
    std::fs::write(fx.p("s/long.txt"), format!("needle{}\n", "x".repeat(1994))).unwrap();
    let b = fx
        .get("/v1/files/search", &[("path", &base), ("q", "needle")], &[])
        .await;
    let h = hits(&b);
    assert_eq!(h.len(), 1);
    // `fs.rs` `clip`: the first 500 characters, then its suffix.
    let want = format!("needle{}… [truncated]", "x".repeat(494));
    assert_eq!(h[0].text, want, "500 characters and the truncation suffix");
}

/// row: 24
#[tokio::test]
async fn search_bad_requests_are_400() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("s")).unwrap();
    std::fs::write(fx.p("s/f"), "x\n").unwrap();
    let path = fx.rel("s");
    is_err(
        &fx.get("/v1/files/search", &[("path", &path), ("q", "(")], &[])
            .await,
        400,
        "invalid_query",
    );
    // The same text is fine as a literal.
    let ok = fx
        .get(
            "/v1/files/search",
            &[("path", &path), ("q", "("), ("literal", "true")],
            &[],
        )
        .await;
    assert!(hits(&ok).is_empty());
    is_err(
        &fx.get("/v1/files/search", &[("path", &path)], &[]).await,
        400,
        "invalid_query",
    );
    is_err(
        &fx.get("/v1/files/search", &[("q", "x")], &[]).await,
        400,
        "missing_path",
    );
    for (k, v) in [("limit", "x"), ("before", "-1"), ("after", "1.5")] {
        let a = fx
            .get(
                "/v1/files/search",
                &[("path", &path), ("q", "x"), (k, v)],
                &[],
            )
            .await;
        is_err(&a, 400, "invalid_request");
    }
    is_err(
        &fx.get(
            "/v1/files/search",
            &[("path", &fx.rel("missing")), ("q", "x")],
            &[],
        )
        .await,
        404,
        "not_found",
    );
    is_err(
        &fx.get(
            "/v1/files/search",
            &[("path", &path), ("q", "x"), ("glob", "[")],
            &[],
        )
        .await,
        400,
        "invalid_query",
    );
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
    File {
        mode: u32,
        mtime: i64,
        bytes: Vec<u8>,
    },
    Dir {
        mode: u32,
    },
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
                out.insert(
                    rel,
                    Node::Dir {
                        mode: m.mode() & 0o7777,
                    },
                );
                walk(root, &p, out);
            } else {
                out.insert(
                    rel,
                    Node::File {
                        mode: m.mode() & 0o7777,
                        mtime: m.mtime(),
                        bytes: std::fs::read(&p).unwrap(),
                    },
                );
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
    std::fs::set_permissions(
        fx.p("src/bin/run.sh"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    std::fs::write(fx.p("src/deep/er/est/leaf.bin"), noise(100_000, 9)).unwrap();
    std::fs::write(fx.p("src/ro.txt"), b"read only").unwrap();
    std::fs::set_permissions(fx.p("src/ro.txt"), std::fs::Permissions::from_mode(0o440)).unwrap();
    std::os::unix::fs::symlink("top.txt", fx.p("src/link")).unwrap();
    std::os::unix::fs::symlink("../nowhere", fx.p("src/deep/dangling")).unwrap();
    for (f, t) in [
        ("src/top.txt", 1_600_000_000),
        ("src/bin/run.sh", 1_650_000_000),
        ("src/deep/er/est/leaf.bin", 1_500_000_123),
        ("src/ro.txt", 1_400_000_000),
    ] {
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
    assert!(
        c.wait().unwrap().success(),
        "tar could not read the archive"
    );
}

fn tar_of(dir: &Path) -> Vec<u8> {
    let o = Command::new("tar")
        .arg("-cf")
        .arg("-")
        .arg("-C")
        .arg(dir)
        .arg(".")
        .output()
        .unwrap();
    assert!(o.status.success());
    o.stdout
}

/// row: 25
#[tokio::test]
async fn archive_get_round_trips_a_tree() {
    let fx = Fx::new();
    build_tree(&fx);
    let a = fx
        .get("/v1/files/archive", &[("path", &fx.rel("src"))], &[])
        .await;
    assert_eq!(
        a.status,
        200,
        "{}",
        String::from_utf8_lossy(&a.body[..a.body.len().min(300)])
    );
    assert_eq!(a.header("content-type"), Some("application/x-tar"));
    assert_eq!(a.header("transfer-encoding"), Some("chunked"));
    let out = fx.top.join("extracted");
    untar(&a.body, &out);
    let (want, got) = (snapshot(&fx.p("src")), snapshot(&out));
    assert_eq!(want.len(), 11);
    assert_eq!(
        got, want,
        "bytes, modes (exec bit), mtimes, symlinks, empty dirs"
    );
    // The RPC's own tar lists the same members.
    let (code, listing) = fx
        .exec(&format!("tar -cf - -C {} . | tar -tf -", fx.abs("src")))
        .await;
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
    let list = Command::new("tar")
        .args(["-tf", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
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
    let a = fx
        .get("/v1/files/archive", &[("path", &fx.rel("src"))], &[])
        .await;
    assert_eq!(a.status, 200);
    assert_eq!(
        a.header("transfer-encoding"),
        Some("chunked"),
        "the size is not known up front"
    );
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
        .put(
            "/v1/files/archive",
            &[("path", &fx.rel("dest/nested"))],
            &[("Content-Type", "application/x-tar")],
            &body,
        )
        .await;
    is_unpacked(&a);
    assert_eq!(snapshot(&fx.p("dest/nested")), snapshot(&fx.p("src")));
    // Unpacking again over what is there is the same result.
    let b = fx
        .put(
            "/v1/files/archive",
            &[("path", &fx.rel("dest/nested"))],
            &[("Content-Type", "application/x-tar")],
            &body,
        )
        .await;
    is_unpacked(&b);
    assert_eq!(snapshot(&fx.p("dest/nested")), snapshot(&fx.p("src")));
    // The RPC sees the tree the same way.
    let (code, out) = fx
        .exec(&format!("cd {} && find . | sort", fx.abs("dest/nested")))
        .await;
    let (code2, want) = fx
        .exec(&format!("cd {} && find . | sort", fx.abs("src")))
        .await;
    assert_eq!((code, code2), (0, 0));
    assert_eq!(out, want);
}

/// row: 25
#[tokio::test]
async fn archive_errors() {
    let fx = Fx::new();
    is_err(
        &fx.get("/v1/files/archive", &[("path", &fx.rel("missing"))], &[])
            .await,
        404,
        "not_found",
    );
    is_err(
        &fx.get("/v1/files/archive", &[], &[]).await,
        400,
        "missing_path",
    );
    // Not a tar at all.
    let a = fx
        .put(
            "/v1/files/archive",
            &[("path", &fx.rel("dest"))],
            &[("Content-Type", "application/x-tar")],
            &noise(2000, 1),
        )
        .await;
    is_err(&a, 400, "invalid_archive");
    assert!(!fx.p("dest").exists(), "nothing was made");
    // A tar cut between members, or before the first: without its end-of-archive blocks it is not whole.
    for cut in [tar_member("f", b'0', 0o644, "", b"new"), Vec::new()] {
        let a = fx
            .put(
                "/v1/files/archive",
                &[("path", &fx.rel("dest"))],
                &[("Content-Type", "application/x-tar")],
                &cut,
            )
            .await;
        is_err(&a, 400, "invalid_archive");
        assert!(!fx.p("dest").exists(), "nothing was made");
    }
    // Members that would land outside the destination are refused, and nothing escapes.
    for (label, members) in [
        (
            "dotdot",
            tar_member("../escape.txt", b'0', 0o644, "", b"out"),
        ),
        (
            "absolute",
            tar_member(&fx.abs("abs-escape.txt"), b'0', 0o644, "", b"out"),
        ),
        (
            "through a link",
            [
                tar_member("l", b'2', 0o777, "..", b""),
                tar_member("l/through.txt", b'0', 0o644, "", b"out"),
            ]
            .concat(),
        ),
    ] {
        let r = fx
            .put(
                "/v1/files/archive",
                &[("path", &fx.rel("dest"))],
                &[("Content-Type", "application/x-tar")],
                &tar_end(members),
            )
            .await;
        is_err(&r, 400, "invalid_archive");
        for p in ["escape.txt", "abs-escape.txt", "through.txt"] {
            assert!(!fx.p(p).exists(), "{label}: {p} escaped");
            assert!(
                !fx.p(&format!("dest/{p}")).exists(),
                "{label}: {p} landed in dest"
            );
        }
        assert!(
            !fx.p("dest").exists(),
            "{label}: the refused archive made its destination"
        );
    }
}

/// An unsafe member (`../`, absolute, through a link) in an archive for an EXISTING target is `400 invalid_archive`
/// even after valid members, and the whole work directory (target, its files, modes, and everything beside it)
/// is exactly as it was: nothing partially extracted, nothing written outside.
/// row: 25
#[tokio::test]
async fn archive_with_an_unsafe_member_into_an_existing_target_changes_nothing() {
    let fx = Fx::new();
    std::fs::create_dir_all(fx.p("dest/old/deep")).unwrap();
    std::fs::write(fx.p("dest/keep.txt"), b"previous keep").unwrap();
    std::fs::write(fx.p("dest/old/deep/b.bin"), noise(3000, 9)).unwrap();
    std::fs::set_permissions(
        fx.p("dest/keep.txt"),
        std::fs::Permissions::from_mode(0o640),
    )
    .unwrap();
    std::fs::write(fx.p("beside.txt"), b"beside").unwrap();
    let before = snapshot(&fx.work);
    for (label, bad) in [
        (
            "dotdot",
            tar_member("../escape.txt", b'0', 0o644, "", b"out"),
        ),
        (
            "absolute",
            tar_member(&fx.abs("abs-escape.txt"), b'0', 0o644, "", b"out"),
        ),
        (
            "through a link",
            [
                tar_member("l", b'2', 0o777, "..", b""),
                tar_member("l/through.txt", b'0', 0o644, "", b"out"),
            ]
            .concat(),
        ),
    ] {
        // Valid members first, one replacing `keep.txt`, so a partial extraction would show.
        let members = [
            tar_member("keep.txt", b'0', 0o600, "", b"replaced"),
            tar_member("fresh.txt", b'0', 0o644, "", b"fresh"),
            bad,
        ]
        .concat();
        let r = fx
            .put(
                "/v1/files/archive",
                &[("path", &fx.rel("dest"))],
                &[("Content-Type", "application/x-tar")],
                &tar_end(members),
            )
            .await;
        is_err(&r, 400, "invalid_archive");
        assert!(
            snapshot(&fx.work) == before,
            "{label}: the work directory changed"
        );
    }
}

/// row: 25
#[tokio::test]
async fn archive_put_merges_into_the_target_keeping_its_other_files() {
    let fx = Fx::new();
    std::fs::create_dir_all(fx.p("dest/sub")).unwrap();
    std::fs::write(fx.p("dest/keep.txt"), b"mine").unwrap();
    std::fs::write(fx.p("dest/sub/old.txt"), b"old").unwrap();
    std::fs::write(fx.p("dest/sub/replaced.txt"), b"before").unwrap();
    let before = snapshot(&fx.p("dest"));
    let body = tar_end(
        [
            tar_member("sub/", b'5', 0o755, "", b""),
            tar_member("sub/replaced.txt", b'0', 0o600, "", b"after"),
            tar_member("sub/new.txt", b'0', 0o644, "", b"new"),
            tar_member("top.txt", b'0', 0o644, "", b"top"),
        ]
        .concat(),
    );
    let a = fx
        .put(
            "/v1/files/archive",
            &[("path", &fx.rel("dest"))],
            &[("Content-Type", "application/x-tar")],
            &body,
        )
        .await;
    is_unpacked(&a);
    let after = snapshot(&fx.p("dest"));
    for kept in ["keep.txt", "sub/old.txt"] {
        assert_eq!(
            after.get(kept),
            before.get(kept),
            "{kept} is the target's own and stays as it was"
        );
    }
    assert_eq!(
        std::fs::read(fx.p("dest/sub/replaced.txt")).unwrap(),
        b"after"
    );
    assert_eq!(
        std::fs::metadata(fx.p("dest/sub/replaced.txt"))
            .unwrap()
            .mode()
            & 0o7777,
        0o600
    );
    assert_eq!(std::fs::read(fx.p("dest/sub/new.txt")).unwrap(), b"new");
    assert_eq!(std::fs::read(fx.p("dest/top.txt")).unwrap(), b"top");
    assert_eq!(after.len(), 6, "{:?}", after.keys().collect::<Vec<_>>());
    assert_eq!(names(&fx.work), ["dest"], "no staging directory is left");
    // The RPC's tar extracts over a directory the same way (bulk.rs): the same files survive.
    std::fs::create_dir_all(fx.p("viarpc/sub")).unwrap();
    std::fs::write(fx.p("viarpc/keep.txt"), b"mine").unwrap();
    untar(&body, &fx.p("viarpc"));
    assert_eq!(std::fs::read(fx.p("viarpc/keep.txt")).unwrap(), b"mine");
    assert_eq!(std::fs::read(fx.p("viarpc/top.txt")).unwrap(), b"top");
}

/// row: 25
#[tokio::test]
async fn archive_put_of_a_file_over_a_directory_is_409_and_touches_nothing() {
    let fx = Fx::new();
    std::fs::create_dir_all(fx.p("dest/clash/inside")).unwrap();
    std::fs::write(fx.p("dest/clash/inside/f"), b"precious").unwrap();
    std::fs::write(fx.p("dest/other.txt"), b"other").unwrap();
    let before = snapshot(&fx.p("dest"));
    // `fine.txt` comes first and would apply; `clash` is a file in the tar and a directory on disk.
    let body = tar_end(
        [
            tar_member("fine.txt", b'0', 0o644, "", b"fine"),
            tar_member("other.txt", b'0', 0o644, "", b"changed"),
            tar_member("clash", b'0', 0o644, "", b"i am a file"),
        ]
        .concat(),
    );
    let a = fx
        .put(
            "/v1/files/archive",
            &[("path", &fx.rel("dest"))],
            &[("Content-Type", "application/x-tar")],
            &body,
        )
        .await;
    is_err(&a, 409, "archive_conflict");
    assert_eq!(
        snapshot(&fx.p("dest")),
        before,
        "the target is exactly as it was"
    );
    assert_eq!(names(&fx.work), ["dest"], "no staging directory is left");
}

/// A tree `tar` cannot finish reading (a file its owner cannot open) must not read as a whole archive: the
/// `200` is already sent when `tar` fails, so the stream must end in a way a client's `tar -x` refuses. Three trees:
/// one where the failure comes after some members (the stream stops inside a member), one where it comes first
/// and one where what was sent ends between two members (a stream that just stopped there reads as a whole
/// archive that lost its end marker).
/// Needs a user that mode 000 locks out, so not root.
/// row: 25
#[tokio::test]
async fn archive_get_that_fails_midway_does_not_end_as_a_whole_archive() {
    for (label, readable, dirs) in [
        ("after a member", true, 0),
        ("first", false, 0),
        // Seven empty directories: the held-back tail starts at a header, so what was sent ends between members.
        ("at a header boundary", false, 7),
    ] {
        let fx = Fx::new();
        std::fs::create_dir_all(fx.p("src")).unwrap();
        for i in 0..dirs {
            std::fs::create_dir(fx.p(&format!("src/d{i}"))).unwrap();
        }
        if readable {
            std::fs::write(fx.p("src/a.txt"), b"readable").unwrap();
        }
        std::fs::write(fx.p("src/b.txt"), b"unreadable").unwrap();
        std::fs::set_permissions(fx.p("src/b.txt"), std::fs::Permissions::from_mode(0o000))
            .unwrap();
        assert!(
            std::fs::read(fx.p("src/b.txt")).is_err(),
            "this test needs a user that mode 000 locks out (not root)"
        );
        let a = fx
            .get("/v1/files/archive", &[("path", &fx.rel("src"))], &[])
            .await;
        assert_eq!(a.status, 200, "{label}");
        let mut tar = Command::new("tar")
            .args(["-tf", "-"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        tar.stdin.take().unwrap().write_all(&a.body).unwrap();
        assert!(
            !tar.wait().unwrap().success(),
            "{label}: an archive that tar could not finish reads as whole"
        );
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
    assert_eq!(
        (code, String::from_utf8(id).unwrap().trim()),
        (0, "65534"),
        "commands run as nobody"
    );
    fx.wrote("made/by/put.txt", b"mine", true).await;
    for p in ["made", "made/by", "made/by/put.txt"] {
        assert_eq!(
            std::fs::metadata(fx.p(p)).unwrap().uid(),
            nobody,
            "{p} is owned by the run-as user"
        );
    }
    // Replacing a file keeps it theirs.
    fx.wrote("made/by/put.txt", b"again", false).await;
    assert_eq!(
        std::fs::metadata(fx.p("made/by/put.txt")).unwrap().uid(),
        nobody
    );
    // An unpacked archive is theirs too.
    let body = tar_end(
        [
            tar_member("d/", b'5', 0o755, "", b""),
            tar_member("d/f", b'0', 0o644, "", b"x"),
        ]
        .concat(),
    );
    is_unpacked(
        &fx.put(
            "/v1/files/archive",
            &[("path", &fx.rel("unpacked"))],
            &[("Content-Type", "application/x-tar")],
            &body,
        )
        .await,
    );
    for p in ["unpacked", "unpacked/d", "unpacked/d/f"] {
        assert_eq!(std::fs::metadata(fx.p(p)).unwrap().uid(), nobody, "{p}");
    }
    // The run-as user may delete what it wrote.
    is_deleted(
        &fx.delete(&[("path", &fx.rel("made")), ("recursive", "true")])
            .await,
    );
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
    let sh =
        "umask 077; mkdir work/locked && echo secret > work/locked/f && echo s > work/rootfile";
    let st = Command::new("sudo")
        .args(["-n", "sh", "-c", sh])
        .current_dir(&fx.top)
        .status()
        .unwrap();
    assert!(st.success());
    is_err(&fx.read("mine").await, 403, "permission_denied");
    is_err(&fx.read("rootfile").await, 403, "permission_denied");
    is_err(&fx.read("locked/f").await, 403, "permission_denied");
    // A write it may not make: replacing root's file, creating in root's directory.
    is_err(
        &fx.write("rootfile", b"nope").await,
        403,
        "permission_denied",
    );
    is_err(
        &fx.write("locked/new", b"nope").await,
        403,
        "permission_denied",
    );
    let shown = Command::new("sudo")
        .args(["-n", "cat"])
        .arg(fx.p("rootfile"))
        .output()
        .unwrap();
    assert_eq!(shown.stdout, b"s\n", "root's file is as it was");
    let (code, _) = fx
        .exec(&format!("cat -- {} 2>/dev/null", fx.abs("rootfile")))
        .await;
    assert_ne!(code, 0, "the RPC, as nobody, cannot read it either");
    // The directory only root enters cannot be listed, searched or archived.
    is_err(
        &fx.get("/v1/files/list", &[("path", &fx.rel("locked"))], &[])
            .await,
        403,
        "permission_denied",
    );
    is_err(
        &fx.get(
            "/v1/files/search",
            &[("path", &fx.rel("locked")), ("q", "secret")],
            &[],
        )
        .await,
        403,
        "permission_denied",
    );
    is_err(
        &fx.get("/v1/files/archive", &[("path", &fx.rel("locked"))], &[])
            .await,
        403,
        "permission_denied",
    );
    // Stat needs no read right, and says the caller cannot write it.
    let s = stat(&fx, "rootfile").await;
    assert_eq!(s.status, 200, "{}", String::from_utf8_lossy(&s.body));
    assert_eq!(s.json()["writable"], false);
    assert_eq!(std::fs::read(fx.p("mine")).unwrap(), b"private");
}

// ---------------------------------------------------------------------------------------------
// What a replacement keeps
// ---------------------------------------------------------------------------------------------

fn sudo(dir: &Path, script: &str) {
    let ok = Command::new("sudo")
        .args(["-n", "sh", "-c", script])
        .current_dir(dir)
        .status()
        .unwrap();
    assert!(ok.success(), "setup failed: {script}");
}

fn xattr(p: &Path, name: &str) -> Option<Vec<u8>> {
    let mut buf = vec![0u8; 1024];
    match rustix::fs::getxattr(p, name, &mut buf[..]) {
        Ok(n) => {
            buf.truncate(n);
            Some(buf)
        }
        Err(rustix::io::Errno::NODATA) => None,
        Err(e) => panic!("getxattr {name}: {e}"),
    }
}

fn set_xattr(p: &Path, name: &str, value: &[u8]) {
    rustix::fs::setxattr(p, name, value, rustix::fs::XattrFlags::empty())
        .unwrap_or_else(|e| panic!("setxattr {name}: {e}"));
}

/// A POSIX ACL as the kernel stores it: the owner `rw`, user 65534 `rw`, the owning group nothing, the mask
/// `rw`, others nothing. The mode's group bits are then the mask's, so losing the ACL would give the group `rw`.
fn acl() -> Vec<u8> {
    let mut v = 2u32.to_le_bytes().to_vec();
    for (tag, perm, id) in [
        (0x01u16, 6u16, u32::MAX),
        (0x02, 6, 65534),
        (0x04, 0, u32::MAX),
        (0x10, 6, u32::MAX),
        (0x20, 0, u32::MAX),
    ] {
        v.extend(tag.to_le_bytes());
        v.extend(perm.to_le_bytes());
        v.extend(id.to_le_bytes());
    }
    v
}

/// row: 19
#[tokio::test]
async fn put_by_root_keeps_the_files_owner_and_group() {
    let e = Execd::start_as_root(&[], &[]);
    let rest = Rest::new(e.addr.into(), None);
    let f = e.dir.path().join("owned");
    std::fs::write(&f, "old").unwrap();
    sudo(e.dir.path(), "chown 65534:65533 owned && chmod 640 owned");
    let a = rest
        .call(
            "PUT",
            &format!("/v1/files?path={}", f.display()),
            &[],
            b"new",
        )
        .await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    let m = std::fs::metadata(&f).unwrap();
    assert_eq!((m.uid(), m.gid(), m.mode() & 0o7777), (65534, 65533, 0o640));
}

/// The run-as user may write the file but cannot give a replacement to its owner: nothing is replaced.
/// row: 19
#[tokio::test]
async fn put_that_cannot_keep_the_owner_replaces_nothing() {
    let fx = Fx::root();
    std::fs::write(fx.p("theirs"), b"keep me").unwrap();
    sudo(&fx.work, "chown 1:1 theirs && chmod 666 theirs");
    let a = fx.write("theirs", b"nope").await;
    is_err(&a, 403, "permission_denied");
    assert!(
        String::from_utf8_lossy(&a.body).contains("write it in place with a command"),
        "the refusal says what to do"
    );
    assert_eq!(std::fs::read(fx.p("theirs")).unwrap(), b"keep me");
    assert_eq!(std::fs::metadata(fx.p("theirs")).unwrap().uid(), 1);
    assert_eq!(names(&fx.work), ["theirs"]);
}

/// row: 19
#[tokio::test]
async fn put_keeps_attributes_and_the_acl_and_drops_setuid_and_setgid() {
    let fx = Fx::new();
    std::fs::write(fx.p("f"), b"old").unwrap();
    set_xattr(&fx.p("f"), "user.note", b"mine");
    set_xattr(&fx.p("f"), "system.posix_acl_access", &acl());
    let a = fx.write("f", b"new").await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert_eq!(xattr(&fx.p("f"), "user.note").unwrap(), b"mine");
    assert_eq!(xattr(&fx.p("f"), "system.posix_acl_access").unwrap(), acl());

    std::fs::write(fx.p("s"), b"old").unwrap();
    std::fs::set_permissions(fx.p("s"), std::fs::Permissions::from_mode(0o6755)).unwrap();
    assert_eq!(fx.write("s", b"new").await.status, 200);
    assert_eq!(std::fs::metadata(fx.p("s")).unwrap().mode() & 0o7777, 0o755);
}

/// A directory's default ACL gives the temporary file an ACL the replaced file never had.
/// row: 19
#[tokio::test]
async fn put_adds_no_acl_from_the_directorys_default() {
    let fx = Fx::new();
    std::fs::create_dir(fx.p("d")).unwrap();
    std::fs::write(fx.p("d/f"), b"old").unwrap();
    set_xattr(&fx.p("d"), "system.posix_acl_default", &acl());
    assert_eq!(fx.write("d/f", b"new").await.status, 200);
    assert_eq!(xattr(&fx.p("d/f"), "system.posix_acl_access"), None);
}

/// row: 19
#[tokio::test]
async fn put_replaces_only_a_regular_file() {
    use std::os::unix::fs::FileTypeExt as _;
    let fx = Fx::new();
    let fifo = fx.p("pipe");
    nix::unistd::mkfifo(&fifo, nix::sys::stat::Mode::S_IRWXU).unwrap();
    std::os::unix::fs::symlink("pipe", fx.p("to-pipe")).unwrap();
    std::os::unix::fs::symlink("/dev/null", fx.p("to-null")).unwrap();
    for name in ["pipe", "to-pipe", "to-null"] {
        is_err(&fx.write(name, b"new").await, 400, "invalid_request");
    }
    assert!(
        std::fs::symlink_metadata(&fifo)
            .unwrap()
            .file_type()
            .is_fifo()
    );
    assert_eq!(names(&fx.work), ["pipe", "to-null", "to-pipe"]);
}

// ---------------------------------------------------------------------------------------------
// Files with no stated size, FIFOs, deep trees
// ---------------------------------------------------------------------------------------------

/// row: 18
#[tokio::test]
async fn get_reads_a_file_that_states_no_size_to_its_end() {
    let fx = Fx::new();
    let want = std::fs::read("/proc/version").unwrap();
    assert_eq!(std::fs::metadata("/proc/version").unwrap().len(), 0);
    let at = [("path", "/proc/version")];
    let a = fx.get("/v1/files", &at, &[]).await;
    assert_eq!(a.status, 200);
    assert_eq!(a.body, want);
    let part = fx.get("/v1/files", &at, &[("Range", "bytes=0-4")]).await;
    assert_eq!((part.status, &part.body[..]), (206, &want[..5]));
    let tag = etag(&a);
    let again = fx.get("/v1/files", &at, &[("If-None-Match", &tag)]).await;
    assert_eq!(again.status, 304);
    // One with no end in reach is refused, not served short.
    let a = fx
        .get("/v1/files", &[("path", "/proc/self/pagemap")], &[])
        .await;
    is_err(&a, 400, "invalid_request");
}

/// An ignore file that is a FIFO, or a link to one, would hold a thread until somebody wrote to it.
/// row: 22
#[tokio::test]
async fn list_and_search_never_wait_on_a_fifo() {
    let fx = Fx::new();
    for d in ["a", "b"] {
        std::fs::create_dir(fx.p(d)).unwrap();
        std::fs::write(fx.p(&format!("{d}/plain")), b"needle\n").unwrap();
    }
    nix::unistd::mkfifo(&fx.p("a/.gitignore"), nix::sys::stat::Mode::S_IRWXU).unwrap();
    std::os::unix::fs::symlink("../a/.gitignore", fx.p("b/.ignore")).unwrap();
    let within = Duration::from_secs(20);
    for (route, q) in [
        ("/v1/files/list", None),
        ("/v1/files/search", Some(("q", "needle"))),
    ] {
        for d in ["a", "b"] {
            let dir = fx.rel(d);
            let mut params = vec![("path", dir.as_str())];
            params.extend(q);
            let a = tokio::time::timeout(within, fx.get(route, &params, &[]))
                .await
                .unwrap_or_else(|_| panic!("{route} of {d} waited on a FIFO"));
            assert_eq!(a.status, 200, "{route} {d}");
            assert!(String::from_utf8_lossy(&a.body).contains("plain"));
        }
    }
    let pipe = fx.rel("a/.gitignore");
    let a = tokio::time::timeout(
        within,
        fx.get("/v1/files/search", &[("path", &pipe), ("q", "x")], &[]),
    )
    .await
    .expect("a search of a FIFO answers");
    is_err(&a, 400, "invalid_request");
}

/// Deeper than any stack that recursed over it would hold.
/// row: 20
#[tokio::test]
async fn delete_of_a_very_deep_tree_leaves_the_server_running() {
    let fx = Fx::new();
    let ok = Command::new("sh")
        .args([
            "-c",
            r#"mkdir t && cd t && p=$(printf 'a/%.0s' $(seq 1000)); i=0
while [ $i -lt 40 ]; do mkdir -p "$p" && cd -P "$p" || exit 1; i=$((i+1)); done"#,
        ])
        .current_dir(&fx.work)
        .status()
        .unwrap();
    assert!(ok.success());
    let a = fx
        .delete(&[("path", &fx.rel("t")), ("recursive", "true")])
        .await;
    let left = fx.p("t").exists();
    if left {
        // The fixture's own removal recurses.
        let _ = Command::new("rm").arg("-rf").arg(fx.p("t")).status();
    }
    assert_eq!(a.status, 204, "{}", String::from_utf8_lossy(&a.body));
    assert!(!left);
}
