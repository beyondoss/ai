//! Probes for the parts of execd the audit did not read. Each test asserts what SHOULD hold, so a red test
//! is a reproduced defect. Not for merge. Run with `--test-threads=1` (several probes measure CPU or latency).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use support::Execd;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// ---- a bare HTTP/1.1 client, so a probe can stall or hang up where it wants ----

async fn open(e: &Execd, method: &str, path: &str, len: Option<usize>, body: &[u8]) -> TcpStream {
    let mut s = TcpStream::connect(e.addr).await.unwrap();
    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n");
    if let Some(n) = len {
        head.push_str(&format!("Content-Length: {n}\r\n"));
    }
    head.push_str("\r\n");
    s.write_all(head.as_bytes()).await.unwrap();
    s.write_all(body).await.unwrap();
    s
}

/// The status and body, or `None` if nothing whole came within `wait`.
async fn answer(s: &mut TcpStream, wait: Duration) -> Option<(u16, String)> {
    let mut raw = Vec::new();
    tokio::time::timeout(wait, s.read_to_end(&mut raw))
        .await
        .ok()?
        .ok();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status = text.split(' ').nth(1)?.parse().ok()?;
    let body = text.split_once("\r\n\r\n").map(|x| x.1.to_string()).unwrap_or_default();
    Some((status, body))
}

async fn call(e: &Execd, method: &str, path: &str, body: &[u8], wait: Duration) -> Option<(u16, String)> {
    let mut s = open(e, method, path, Some(body.len()), body).await;
    answer(&mut s, wait).await
}

const S: Duration = Duration::from_secs(1);

async fn sleep_ms(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

/// utime + stime of `pid` in clock ticks (100 a second), all threads.
fn ticks(pid: u32) -> u64 {
    let s = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let f: Vec<&str> = s.rsplit(')').next().unwrap().split_whitespace().collect();
    f[11].parse::<u64>().unwrap() + f[12].parse::<u64>().unwrap()
}

fn sh(dir: &Path, script: &str) {
    let ok = Command::new("sh").args(["-c", script]).current_dir(dir).status().unwrap();
    assert!(ok.success(), "setup failed: {script}");
}

fn alive(e: &mut Execd) -> bool {
    e.child.try_wait().unwrap().is_none()
}

// ---- tar building ----

fn header(name: &str, kind: u8, size: usize, link: &str) -> Vec<u8> {
    let mut h = [0u8; 512];
    h[..name.len()].copy_from_slice(name.as_bytes());
    h[100..108].copy_from_slice(b"0000644\0");
    h[124..136].copy_from_slice(format!("{size:011o}\0").as_bytes());
    h[148..156].copy_from_slice(b"        ");
    h[156] = kind;
    h[157..157 + link.len()].copy_from_slice(link.as_bytes());
    h[257..263].copy_from_slice(b"ustar\0");
    h[263..265].copy_from_slice(b"00");
    let sum: u32 = h.iter().map(|b| u32::from(*b)).sum();
    h[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
    h.to_vec()
}

fn member(name: &str, kind: u8, data: &[u8], link: &str) -> Vec<u8> {
    let mut m = header(name, kind, data.len(), link);
    m.extend_from_slice(data);
    m.resize(m.len().div_ceil(512) * 512, 0);
    m
}

fn tar_end(mut v: Vec<u8>) -> Vec<u8> {
    v.extend_from_slice(&[0u8; 1024]);
    v
}

// =============================================================================================
// 1. A failed archive apply leaves its journal; the next start replays it over newer data.
// =============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p01_a_failed_apply_is_not_replayed_over_newer_data_at_restart() {
    let scratch = tempfile::tempdir().unwrap();
    let p = scratch.path();
    let (fault, hold) = (p.join("fault"), p.join("hold"));
    std::fs::write(&hold, "").unwrap();
    std::fs::write(&fault, format!("archive_before_commit={}\n", hold.display())).unwrap();
    let target = p.join("D");
    sh(p, "mkdir -p D/a D/b state && echo old >D/a/f1 && echo old >D/b/f2");
    let state = p.join("state");
    let settings = [("EXECD_STATE_DIR", state.to_str().unwrap())];
    let env = [("EXECD_TEST_FAULT", fault.to_str().unwrap())];
    let e = Execd::start(&settings, &env);

    let tar = tar_end(
        [
            member("a/f1", b'0', b"STAGED-1\n", ""),
            member("b/f2", b'0', b"STAGED-2\n", ""),
        ]
        .concat(),
    );
    let url = format!("/v1/files/archive?path={}", target.display());
    let mut up = open(&e, "PUT", &url, Some(tar.len()), &tar).await;
    // Parked after its checks: the stage holds both files.
    let staged = || {
        std::fs::read_dir(p).unwrap().flatten().any(|d| {
            d.file_name().to_string_lossy().starts_with(".D.upload-") && d.path().join("b/f2").exists()
        })
    };
    let t = Instant::now();
    while !staged() {
        assert!(t.elapsed() < 10 * S, "never staged");
        sleep_ms(20).await;
    }
    sleep_ms(1500).await;
    // A command in the sandbox (no lock orders it) puts a directory where the second move lands.
    sh(&target, "rm b/f2 && mkdir b/f2");
    std::fs::remove_file(&hold).unwrap();
    let a = answer(&mut up, 20 * S).await.expect("an answer");
    println!("upload answered: {} {}", a.0, a.1);
    assert!(a.0 >= 400, "the apply was to fail");

    // The client saw a failure. It fixes the target and writes newer content.
    sh(&target, "rmdir b/f2");
    let w = call(&e, "PUT", &format!("/v1/files?path={}/b/f2", target.display()), b"NEWER\n", 10 * S)
        .await
        .unwrap();
    println!("later write answered: {}", w.0);
    assert!(w.0 < 300);
    let left: Vec<_> = std::fs::read_dir(state.join("archive")).unwrap().flatten().map(|d| d.file_name()).collect();
    println!("journals left after the failed upload: {left:?}");
    drop(e);

    let e2 = Execd::start(&settings, &[]);
    sleep_ms(2000).await;
    let now = std::fs::read_to_string(target.join("b/f2")).unwrap();
    println!("b/f2 after restart = {now:?}");
    println!("log: {}", e2.log().lines().filter(|l| l.contains("archive")).collect::<Vec<_>>().join(" | "));
    assert_eq!(now, "NEWER\n", "the restart replayed a failed upload over a newer, acknowledged write");
}

// =============================================================================================
// 2. The tar check is quadratic in a member's depth and runs on the only runtime thread.
// =============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p02_checking_an_upload_does_not_stop_the_server() {
    let e = Execd::start(&[], &[]);
    let parts: usize = std::env::var("PROBE_PARTS").ok().and_then(|v| v.parse().ok()).unwrap_or(100_000);
    let deep = format!("{}f", "a/".repeat(parts));
    let body = format!(" path={deep}\n");
    let mut len = body.len() + 1;
    while len.to_string().len() + body.len() != len {
        len = len.to_string().len() + body.len();
    }
    let rec = format!("{len}{body}");
    let tar = tar_end(
        [
            member("l", b'2', b"", "x"), // one symlink: without it the set is empty and nothing is hashed
            member("pax", b'x', rec.as_bytes(), ""),
            member("f", b'0', b"x", ""),
        ]
        .concat(),
    );
    println!("upload bytes: {}", tar.len());
    let url = format!("/v1/files/archive?path={}/t", e.dir.path().display());
    let mut up = open(&e, "PUT", &url, Some(tar.len()), &tar).await;
    sleep_ms(300).await;
    let t = Instant::now();
    let h = call(&e, "GET", "/healthz", b"", 180 * S).await;
    let took = t.elapsed();
    println!("/healthz answered {:?} after {took:?}", h.map(|x| x.0));
    let a = answer(&mut up, 180 * S).await;
    println!("upload answered {:?} at {:?}", a.map(|x| x.0), t.elapsed());
    assert!(took < 2 * S, "one upload stopped every request for {took:?}");
}

// =============================================================================================
// 3. A file write holds one of 512 blocking threads while it waits for its client's body.
// =============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p03_stalled_uploads_do_not_stall_every_other_file_operation() {
    let e = Execd::start(&[], &[]);
    let root = e.dir.path().display().to_string();
    std::fs::write(e.dir.path().join("seen"), "x").unwrap();
    let mut held = Vec::new();
    for i in 0..520 {
        held.push(open(&e, "PUT", &format!("/v1/files?path={root}/u{i}"), Some(10), b"").await);
    }
    sleep_ms(3000).await;
    let health = call(&e, "GET", "/healthz", b"", 5 * S).await.map(|x| x.0);
    let stat = call(&e, "GET", &format!("/v1/files/stat?path={root}/seen"), b"", 15 * S).await.map(|x| x.0);
    println!("with 520 uploads waiting for a body: /healthz={health:?} stat={stat:?}");
    drop(held);
    sleep_ms(2000).await;
    let after = call(&e, "GET", &format!("/v1/files/stat?path={root}/seen"), b"", 15 * S).await.map(|x| x.0);
    println!("after they hang up: stat={after:?}");
    assert_eq!(stat, Some(200), "stat of an unrelated file got no answer in 15 s");
}

// =============================================================================================
// 4. A FIFO holds a search's or a list's thread for good, long after the client left.
// =============================================================================================

/// Whether some process has `fifo` open (or is blocked opening it) for reading.
fn has_reader(fifo: &Path) -> bool {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(nix::libc::O_NONBLOCK)
        .open(fifo)
        .is_ok()
}

async fn fifo_probe(url_of: impl Fn(&Path) -> String, fifo_name: &str) {
    let e = Execd::start(&[], &[]);
    let dir = e.dir.path().join("w");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("plain"), "x").unwrap();
    let fifo = dir.join(fifo_name);
    nix::unistd::mkfifo(&fifo, nix::sys::stat::Mode::S_IRWXU).unwrap();
    let mut s = open(&e, "GET", &url_of(&dir), None, b"").await;
    let a = answer(&mut s, 2 * S).await.map(|x| x.0);
    drop(s);
    sleep_ms(3000).await;
    let held = has_reader(&fifo);
    println!("{fifo_name}: answer within 2 s = {a:?}; still opening the FIFO 3 s after the client left = {held}");
    assert!(!held, "a thread is blocked on the FIFO with no client");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p04a_a_search_of_a_fifo_ends() {
    fifo_probe(|d| format!("/v1/files/search?q=x&path={}/pipe", d.display()), "pipe").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p04b_a_search_of_a_tree_whose_gitignore_is_a_fifo_ends() {
    fifo_probe(|d| format!("/v1/files/search?q=x&path={}", d.display()), ".gitignore").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p04c_a_list_of_a_tree_whose_gitignore_is_a_fifo_ends() {
    fifo_probe(|d| format!("/v1/files/list?path={}", d.display()), ".gitignore").await;
}

// =============================================================================================
// 5, 6. A list and a stat keep working after their client left.
// =============================================================================================

/// CPU ticks execd spends from 500 ms after a client hangs up, over 3 s.
async fn ticks_after_hang_up(e: &Execd, path: &str) -> u64 {
    let s = open(e, "GET", path, None, b"").await;
    sleep_ms(200).await;
    drop(s);
    sleep_ms(500).await;
    let a = ticks(e.pid());
    sleep_ms(3000).await;
    ticks(e.pid()) - a
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p05_a_list_stops_when_its_client_leaves() {
    let e = Execd::start(&[], &[]);
    sh(e.dir.path(), "for d in $(seq 200); do mkdir -p t/$d && (cd t/$d && seq 1000 | xargs touch); done");
    let url = format!("/v1/files/list?path={}/t&glob=*.nomatch", e.dir.path().display());
    let t = Instant::now();
    let before = ticks(e.pid());
    let a = call(&e, "GET", &url, b"", 120 * S).await.map(|x| x.0);
    let whole = ticks(e.pid()) - before;
    println!("whole list: {a:?} in {:?}, {whole} ticks", t.elapsed());
    let after = ticks_after_hang_up(&e, &url).await;
    println!("ticks spent after the client left: {after}");
    assert!(after < 10, "the walk went on with nobody to answer: {after} ticks");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p06_a_stat_stops_when_its_client_leaves() {
    let e = Execd::start(&[], &[]);
    let f = e.dir.path().join("sparse");
    std::fs::File::create(&f).unwrap().set_len(64 << 30).unwrap();
    let url = format!("/v1/files/stat?path={}", f.display());
    let after = ticks_after_hang_up(&e, &url).await;
    println!("ticks spent in 3 s after the client of a 64 GiB stat left: {after}");
    assert!(after < 10, "the hash went on with nobody to answer: {after} ticks");
}

// =============================================================================================
// 7. A /proc file reads as empty.
// =============================================================================================

#[tokio::test]
async fn p07_a_read_of_a_proc_file_is_not_an_empty_success() {
    let e = Execd::start(&[], &[]);
    let a = call(&e, "GET", "/v1/files?path=/proc/version", b"", 10 * S).await.unwrap();
    println!("GET /proc/version -> {} body={:?}", a.0, a.1);
    println!("cat /proc/version = {:?}", std::fs::read_to_string("/proc/version").unwrap());
    assert!(a.0 != 200 || !a.1.is_empty(), "200 with nothing for a file that has content");
}

// =============================================================================================
// 8, 9. What a replace keeps.
// =============================================================================================

#[tokio::test]
async fn p08_a_write_keeps_the_owner_of_the_file_it_replaces() {
    use std::os::unix::fs::MetadataExt;
    let e = Execd::start_as_root(&[], &[]);
    let f = e.dir.path().join("owned");
    std::fs::write(&f, "old").unwrap();
    sh(e.dir.path(), "sudo -n chown 65534:65534 owned && sudo -n chmod 600 owned");
    let w = call(&e, "PUT", &format!("/v1/files?path={}", f.display()), b"new", 10 * S).await.unwrap();
    let m = std::fs::metadata(&f).unwrap();
    println!("PUT -> {}; owner before 65534:65534 mode 600, after {}:{} mode {:o}", w.0, m.uid(), m.gid(), m.mode() & 0o7777);
    assert_eq!((m.uid(), m.gid()), (65534, 65534), "the replace gave the file to root");
}

#[tokio::test]
async fn p09_a_write_does_not_replace_a_fifo_with_a_regular_file() {
    use std::os::unix::fs::FileTypeExt;
    let e = Execd::start(&[], &[]);
    let f = e.dir.path().join("pipe");
    nix::unistd::mkfifo(&f, nix::sys::stat::Mode::S_IRWXU).unwrap();
    let w = call(&e, "PUT", &format!("/v1/files?path={}", f.display()), b"new", 10 * S).await.unwrap();
    let still = std::fs::symlink_metadata(&f).unwrap().file_type().is_fifo();
    println!("PUT on a FIFO -> {}; still a FIFO = {still}", w.0);
    assert!(still, "the write replaced a special file");
}

// =============================================================================================
// 10. An archive upload to a long (legal) name.
// =============================================================================================

#[tokio::test]
async fn p10_an_archive_upload_to_a_long_name_works() {
    let e = Execd::start(&[], &[]);
    let name = "n".repeat(250);
    let tar = tar_end(member("f", b'0', b"x", ""));
    let url = format!("/v1/files/archive?path={}/{name}", e.dir.path().display());
    let a = call(&e, "PUT", &url, &tar, 20 * S).await.unwrap();
    println!("PUT archive to a 250-byte name -> {} {}", a.0, a.1);
    assert_eq!(a.0, 204);
}

// =============================================================================================
// 11, 12. Recursion over a tree a command made.
// =============================================================================================

#[tokio::test]
async fn p11_a_search_of_a_deep_tree_does_not_kill_the_server() {
    let mut e = Execd::start(&[], &[]);
    sh(e.dir.path(), r#"mkdir t && cd t && p=$(printf 'a/%.0s' $(seq 2000)) && mkdir -p "$p" && echo x > "${p}f""#);
    let url = format!("/v1/files/search?q=x&path={}/t", e.dir.path().display());
    let a = call(&e, "GET", &url, b"", 60 * S).await;
    sleep_ms(500).await;
    let up = alive(&mut e);
    println!("search 2000 deep -> {:?}; execd alive = {up}", a.map(|x| (x.0, x.1.len())));
    println!("log tail: {:?}", e.log().lines().rev().take(4).collect::<Vec<_>>());
    assert!(up, "one search killed execd");
}

#[tokio::test]
async fn p12_a_recursive_delete_of_a_deep_tree_does_not_kill_the_server() {
    let mut e = Execd::start(&[], &[]);
    let thousands: usize = std::env::var("PROBE_THOUSANDS").ok().and_then(|v| v.parse().ok()).unwrap_or(60);
    sh(
        e.dir.path(),
        &format!(
            r#"mkdir t && cd t && p=$(printf 'a/%.0s' $(seq 1000)); i=0; while [ $i -lt {thousands} ]; do mkdir -p "$p" && cd -P "$p" || exit 1; i=$((i+1)); done"#
        ),
    );
    let url = format!("/v1/files?recursive=true&path={}/t", e.dir.path().display());
    let a = call(&e, "DELETE", &url, b"", 120 * S).await;
    sleep_ms(500).await;
    let up = alive(&mut e);
    println!("delete {thousands}000 deep -> {a:?}; execd alive = {up}; tree left = {}", e.dir.path().join("t").exists());
    println!("log tail: {:?}", e.log().lines().rev().take(4).collect::<Vec<_>>());
    // The tree must not outlive the test.
    let _ = Command::new("rm").arg("-rf").arg(e.dir.path().join("t")).status();
    assert!(up, "one delete killed execd");
}

// =============================================================================================
// 13. The path lock's key folds `..` as text; the kernel resolves it after following links.
// =============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p13_two_spellings_of_one_file_share_its_lock() {
    let e = Execd::start(&[], &[]);
    let root = e.dir.path().display().to_string();
    sh(e.dir.path(), "mkdir -p w other/sub && ln -s ../other/sub w/link && echo old > other/f");
    let held = open(&e, "PUT", &format!("/v1/files?path={root}/other/f"), Some(10), b"").await;
    sleep_ms(500).await;
    let a = call(&e, "PUT", &format!("/v1/files?path={root}/w/link/../f"), b"through-link", 3 * S).await;
    println!(
        "while other/f is locked, PUT w/link/../f -> {:?}; other/f = {:?}",
        a.as_ref().map(|x| x.0),
        std::fs::read_to_string(e.dir.path().join("other/f")).unwrap()
    );
    drop(held);
    assert!(a.is_none(), "a second spelling of a locked file did not wait");
}

// =============================================================================================
// 14. An upload over a directory can be starved for ever by writes under it.
// =============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p14_an_upload_is_not_overtaken_by_later_writes_under_it() {
    let e = Execd::start(&[], &[]);
    let root = e.dir.path().display().to_string();
    std::fs::create_dir(e.dir.path().join("D")).unwrap();
    let mut first = open(&e, "PUT", &format!("/v1/files?path={root}/D/a"), Some(1), b"").await;
    sleep_ms(300).await;
    let tar = tar_end(member("f", b'0', b"x", ""));
    let mut up = open(&e, "PUT", &format!("/v1/files/archive?path={root}/D"), Some(tar.len()), &tar).await;
    sleep_ms(500).await;
    // A write that arrives after the upload began to wait.
    let _later = open(&e, "PUT", &format!("/v1/files?path={root}/D/b"), Some(1), b"").await;
    sleep_ms(500).await;
    first.write_all(b"x").await.unwrap();
    let f = answer(&mut first, 5 * S).await.map(|x| x.0);
    let a = answer(&mut up, 5 * S).await.map(|x| x.0);
    println!("first write -> {f:?}; upload, 5 s later, with only the later write holding -> {a:?}");
    assert_eq!(a, Some(204), "a later write overtook the waiting upload");
}

// =============================================================================================
// 15. A streamed command's descendants outside its group (documented as unfenced).
// =============================================================================================

#[tokio::test]
async fn p15_a_timed_out_stream_leaves_nothing_running() {
    let e = Execd::start(&[], &[]);
    let pidfile = e.dir.path().join("pid");
    let body = serde_json::json!({
        "command": "sh",
        "args": ["-c", format!("timeout 20 sleep 20 & echo $! > {}; wait", pidfile.display())],
        "timeout_ms": 500, "stream": true,
    })
    .to_string();
    let a = call(&e, "POST", "/v1/exec", body.as_bytes(), 15 * S).await.unwrap();
    println!("stream -> {} {}", a.0, a.1.replace("\r\n", " "));
    sleep_ms(500).await;
    let pid = std::fs::read_to_string(&pidfile).unwrap().trim().to_string();
    let alive = Path::new(&format!("/proc/{pid}/stat")).exists();
    println!("the `timeout` child {pid} still runs after the stream timed out = {alive}");
    if alive {
        let _ = Command::new("kill").arg(&pid).status();
    }
    assert!(!alive, "a streamed command's descendant outlived its deadline");
}

// =============================================================================================
// 16. A setting that does not parse.
// =============================================================================================

#[test]
fn p16_a_bad_terminals_max_refuses_the_start() {
    let out = Command::new(support::BIN)
        .env("EXECD_TERMINALS_MAX", "lots")
        .env("EXECD_LISTEN", "nonsense")
        .output()
        .unwrap();
    let log = String::from_utf8_lossy(&out.stderr).into_owned();
    println!("start with EXECD_TERMINALS_MAX=lots: {log}");
    assert!(log.contains("EXECD_TERMINALS_MAX"), "the bad value was taken silently");
}

// =============================================================================================
// 17. A terminal write whose client leaves can leave half a frame on the keeper's socket.
// =============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn p17_an_abandoned_terminal_write_does_not_corrupt_the_input() {
    let e = Execd::start(&[], &[]);
    let out = e.dir.path().join("typed");
    let ready = e.dir.path().join("ready");
    let start = serde_json::json!({
        "id": "t", "command": "sh",
        "args": ["-c", format!("stty raw -echo; touch {}; exec cat > {}", ready.display(), out.display())],
        "pty": {"cols": 80, "rows": 24},
    })
    .to_string();
    let a = call(&e, "POST", "/v1/jobs", start.as_bytes(), 10 * S).await.unwrap();
    println!("start -> {} {}", a.0, a.1);
    let t = Instant::now();
    while !ready.exists() {
        assert!(t.elapsed() < 10 * S);
        sleep_ms(20).await;
    }
    sleep_ms(200).await;
    let keeper = std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter_map(|d| d.file_name().to_str()?.parse::<i32>().ok())
        .find(|p| {
            let stat = std::fs::read_to_string(format!("/proc/{p}/stat")).unwrap_or_default();
            let ppid = stat.rsplit(')').next().and_then(|r| r.split_whitespace().nth(1).map(str::to_string));
            let cmd = std::fs::read(format!("/proc/{p}/cmdline")).unwrap_or_default();
            ppid == Some(e.pid().to_string()) && cmd.split(|&b| b == 0).any(|a| a == b"keep")
        })
        .expect("the keeper");
    let keeper = nix::unistd::Pid::from_raw(keeper);
    // A keeper that is not reading for a while (a stalled disk; here SIGSTOP).
    nix::sys::signal::kill(keeper, nix::sys::signal::Signal::SIGSTOP).unwrap();
    for (byte, n) in [(b'a', 100_000usize), (b'b', 131_072), (b'c', 1_000)] {
        let body = vec![byte; n];
        let mut s = open(&e, "POST", "/v1/jobs/t/stdin?at=0", Some(n), &body).await;
        let a = answer(&mut s, S).await.map(|x| x.0);
        println!("write of {n} x {:?} -> {a:?}; client leaves", byte as char);
        drop(s);
        sleep_ms(200).await;
    }
    nix::sys::signal::kill(keeper, nix::sys::signal::Signal::SIGCONT).unwrap();
    sleep_ms(1000).await;
    // An ordinary write afterwards, from a client that stays.
    let body = vec![b'd'; 131_072];
    let w = call(&e, "POST", "/v1/jobs/t/stdin?at=100000&timeout_ms=2000", &body, 10 * S).await;
    println!("a later write of 131072 x 'd' at 100000 -> {w:?}");
    sleep_ms(2000).await;
    let typed = std::fs::read(&out).unwrap();
    let stray: Vec<(usize, u8)> = typed
        .iter()
        .enumerate()
        .filter(|(_, b)| !matches!(b, b'a' | b'b' | b'c' | b'd'))
        .map(|(i, b)| (i, *b))
        .collect();
    println!("typed {} bytes; {} are bytes no client sent: {:?}", typed.len(), stray.len(), &stray[..stray.len().min(16)]);
    assert!(stray.is_empty(), "the keeper's frame headers were typed into the terminal");
}
