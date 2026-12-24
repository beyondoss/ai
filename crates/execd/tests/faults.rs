//! What execd does when the machine under it fails: a full disk under the jobs directory, no free
//! file descriptors, no room for another process. Each fault must give an honest error (never a
//! panic, never a hang), leave what already runs alone, and be forgotten when it clears. The
//! limits are applied to the running binary with `prlimit`, and the disk is a small tmpfs mounted
//! through `sudo -n` (a test fails on a host that cannot mount).
//!
//! The spec's rules these encode (`crates/sandbox/src/exec_endpoint.rs`): a command that cannot be
//! spawned is an ordinary result (one-shot `exit_code` 126, streaming a `stderr` frame then 126), a job that
//! cannot be started is a non-2xx answer, offsets never move (dropped output is a gap, reported in
//! `offset`), and a failure never ends a job that is running.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::http::{Answer, post, send};
use support::points::Points;
use support::rest::{Rest, assert_error};

const SCOPE: &str = "faults";

fn addr(e: &Execd) -> SocketAddr {
    SocketAddr::V4(e.addr)
}

/// One request, which must be answered in good time: a hang is a failure here.
async fn call(e: &Execd, body: Value) -> Answer {
    try_call(e, body, Duration::from_secs(15))
        .await
        .expect("execd did not answer (a hang)")
}

async fn try_call(e: &Execd, body: Value, within: Duration) -> Option<Answer> {
    tokio::time::timeout(within, post(addr(e), &[], &body))
        .await
        .ok()
}

fn sh(script: &str) -> Value {
    json!({ "command": "sh", "args": ["-c", script], "timeout_ms": 20_000 })
}

fn stream(script: &str) -> Value {
    let mut r = sh(script);
    r["stream"] = json!(true);
    r
}

fn job_op(job: Value) -> Value {
    let mut job = job;
    job["scope"] = json!(SCOPE);
    json!({ "command": "true", "job": job })
}

async fn start_job(e: &Execd, id: &str, script: &str) -> Answer {
    let mut r = sh(script);
    r["job"] = json!({ "op": "start", "scope": SCOPE, "id": id, "hold": false, "label": "f" });
    call(e, r).await
}

struct Read {
    state: String,
    from: u64,
    end: u64,
    data: Vec<u8>,
}

async fn read(e: &Execd, id: &str, offset: u64) -> Read {
    let a = call(
        e,
        job_op(json!({ "op": "read", "id": id, "offset": offset, "max": 4 << 20 })),
    )
    .await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    let v = a.json();
    Read {
        state: v["state"].as_str().unwrap().to_string(),
        from: v["offset"].as_u64().unwrap(),
        end: v["end"].as_u64().unwrap(),
        data: base64::engine::general_purpose::STANDARD
            .decode(v["data"].as_str().unwrap())
            .unwrap(),
    }
}

async fn wipe(e: &Execd) {
    call(e, job_op(json!({ "op": "wipe", "grace_ms": 100 }))).await;
}

/// The final frame of a stream.
fn final_frame(frames: &[Value]) -> &Value {
    frames.last().expect("a stream with no frames")
}

fn assert_no_panic(e: &Execd) {
    let log = e.log();
    assert!(!log.contains("panicked"), "execd panicked:\n{log}");
}

/// A command that cannot be spawned is an ordinary result, on every surface that runs one.
async fn assert_spawn_fails_cleanly(e: &Execd, why: &str, job: u16) {
    let a = call(e, sh("echo never")).await;
    assert_eq!(
        a.status,
        200,
        "one-shot ({why}): {}",
        String::from_utf8_lossy(&a.body)
    );
    let v = a.json();
    assert_eq!(v["exit_code"], 126, "one-shot ({why}): {v}");
    assert!(
        !v["stderr"].as_str().unwrap_or("").is_empty(),
        "one-shot ({why}): 126 with no reason: {v}"
    );

    let a = call(e, stream("echo never")).await;
    assert_eq!(a.status, 200, "streaming ({why})");
    let frames = a.frames();
    assert_eq!(
        final_frame(&frames)["exit_code"],
        126,
        "streaming ({why}): {frames:?}"
    );
    assert!(
        frames.iter().any(|f| f.get("stderr").is_some()),
        "streaming ({why}): no reason given: {frames:?}"
    );
    assert!(
        !frames.iter().any(|f| f.get("stdout").is_some()),
        "streaming ({why}): the command ran: {frames:?}"
    );

    let a = start_job(e, "refused", "echo never").await;
    assert_eq!(
        a.status,
        job,
        "job start ({why}): {}",
        String::from_utf8_lossy(&a.body)
    );
    assert!(!a.body.is_empty());
    // The refused start left no job behind to hold its id.
    assert_eq!(
        read(e, "refused", 0).await.state,
        "gone",
        "job start ({why})"
    );
}

async fn assert_spawns_work(e: &Execd, why: &str) {
    assert_spawns_work_with(e, why, true).await;
}

/// `jobs_start`: a job can be started too. A job's output is a file in the jobs directory, so on a
/// full disk it cannot be: the start is refused (a non-2xx answer, as the spec has it), not hung,
/// and leaves nothing in the table.
async fn assert_spawns_work_with(e: &Execd, why: &str, jobs_start: bool) {
    let a = call(e, sh("printf ok")).await;
    assert_eq!(
        a.json()["exit_code"],
        0,
        "one-shot ({why}): {}",
        String::from_utf8_lossy(&a.body)
    );
    assert_eq!(a.json()["stdout"], "b2s=", "one-shot ({why})");
    let a = call(e, stream("printf ok")).await;
    let frames = a.frames();
    assert_eq!(
        final_frame(&frames)["exit_code"],
        0,
        "streaming ({why}): {frames:?}"
    );
    let id = format!("after-{}", why.replace(' ', "-"));
    let a = start_job(e, &id, "printf ok").await;
    if jobs_start {
        assert_eq!(
            a.status,
            200,
            "job start ({why}): {}",
            String::from_utf8_lossy(&a.body)
        );
    } else {
        // A full disk is `507` with a reason, as E2B's envd answers one; the start is not a bare `500`.
        assert_eq!(a.status, 507, "job start ({why})");
        assert!(
            a.json()["error"]
                .as_str()
                .is_some_and(|e| e.contains("disk is full")),
            "job start ({why}): {}",
            String::from_utf8_lossy(&a.body)
        );
        assert_eq!(read(e, &id, 0).await.state, "gone", "job start ({why})");
    }
}

async fn livez(e: &Execd) -> u16 {
    tokio::time::timeout(
        Duration::from_secs(5),
        send(addr(e), "GET", "/livez", &[], b""),
    )
    .await
    .expect("/livez did not answer")
    .status
}

fn prlimit(pid: u32, resource: &str) -> String {
    let out = Command::new("prlimit")
        .args([
            "--pid",
            &pid.to_string(),
            resource,
            "--noheadings",
            "--raw",
            "-o",
            "SOFT",
        ])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn set_prlimit(pid: u32, resource: &str, soft: &str) {
    let ok = Command::new("prlimit")
        .args(["--pid", &pid.to_string(), &format!("{resource}={soft}:")])
        .status()
        .unwrap()
        .success();
    assert!(ok, "prlimit {resource}={soft}: failed");
}

fn open_fds(pid: u32) -> usize {
    std::fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .count()
}

async fn until<F: std::future::Future<Output = bool>>(what: &str, mut f: impl FnMut() -> F) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !f().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ---- the disk under the jobs directory is full ----

/// A small tmpfs, and a thread that keeps it full on demand.
struct SmallDisk {
    dir: tempfile::TempDir,
    stop: Arc<AtomicBool>,
    filler: Option<std::thread::JoinHandle<()>>,
}

impl SmallDisk {
    fn mount(kib: u32) -> Self {
        assert!(
            Execd::can_be_root(),
            "this test needs a tmpfs mount: root or passwordless `sudo -n`"
        );
        let dir = tempfile::tempdir().unwrap();
        let ok = Command::new("sudo")
            .args(["-n", "mount", "-t", "tmpfs", "-o"])
            .arg(format!("size={kib}k,mode=1777"))
            .arg("tmpfs")
            .arg(dir.path())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
        assert!(
            ok,
            "this test needs `sudo -n mount -t tmpfs` (CAP_SYS_ADMIN), and the mount failed"
        );
        Self {
            dir,
            stop: Arc::new(AtomicBool::new(true)),
            filler: None,
        }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    /// Keep every free byte taken until [`Self::free`].
    fn fill(&mut self) {
        use std::io::Write as _;
        self.stop.store(false, Ordering::SeqCst);
        let stop = self.stop.clone();
        let file = self.path().join("fill");
        self.filler = Some(std::thread::spawn(move || {
            let block = [0u8; 4096];
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&file)
                .unwrap();
            while !stop.load(Ordering::SeqCst) {
                while f.write_all(&block).is_ok() {}
                std::thread::sleep(Duration::from_millis(2));
            }
        }));
    }

    fn free(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.filler.take() {
            t.join().unwrap();
        }
        let _ = std::fs::remove_file(self.path().join("fill"));
    }

    /// Every file execd keeps under the mount, the filler and each job's spool files (output, journal, time index) excluded.
    fn job_files(&self) -> usize {
        fn walk(p: &Path, n: &mut usize) {
            for e in std::fs::read_dir(p).into_iter().flatten().flatten() {
                let path: PathBuf = e.path();
                if path.is_dir() {
                    walk(&path, n);
                } else if path.file_name().is_some_and(|f| {
                    f != "fill" && f != "out" && f != "err" && f != "journal" && f != "times"
                }) {
                    *n += 1;
                }
            }
        }
        let mut n = 0;
        walk(self.path(), &mut n);
        n
    }
}

impl Drop for SmallDisk {
    fn drop(&mut self) {
        self.free();
        let _ = Command::new("sudo")
            .args(["-n", "umount", "-l"])
            .arg(self.path())
            .stderr(Stdio::null())
            .status();
    }
}

/// 64 KiB of `y\n` at a time, so the byte at offset `i` is `y` for even `i` and a newline for odd.
const WRITER: &str = "while :; do yes | head -c 65536; sleep 0.1; done";

fn assert_parity(from: u64, data: &[u8]) {
    for (i, b) in data.iter().enumerate() {
        let want = if (from + i as u64).is_multiple_of(2) {
            b'y'
        } else {
            b'\n'
        };
        assert_eq!(*b, want, "offset {}: output is corrupt", from + i as u64);
    }
}

#[tokio::test]
async fn a_full_jobs_disk_costs_the_output_and_nothing_else() {
    let mut disk = SmallDisk::mount(1024);
    let jobs_dir = disk.path().to_string_lossy().into_owned();
    let e = Execd::start(&[], &[("EXECD_JOBS_DIR", &jobs_dir)]);

    // Healthy first: output is retained in full from offset 0.
    assert_eq!(
        start_job(&e, "calm", "echo calm; sleep 120").await.status,
        200
    );
    assert_eq!(start_job(&e, "w", WRITER).await.status, 200);
    until("128 KiB retained", || async {
        read(&e, "w", 0).await.end >= 128 << 10
    })
    .await;
    let r = read(&e, "w", 0).await;
    assert_eq!((r.from, r.state.as_str()), (0, "running"));
    assert_eq!(r.data.len() as u64, r.end, "healthy output is whole");
    assert_parity(0, &r.data);

    // The disk fills (and stays full). A job's output is a file on that disk, so its own writes
    // fail as any write to a full disk does (`ENOSPC`); the job itself runs on, and what execd
    // already holds reads back honestly: offsets never move backwards, bytes are the bytes.
    disk.fill();
    let last = std::cell::Cell::new((r.from, r.end));
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        let (last_from, last_end) = last.get();
        let r = read(&e, "w", 0).await;
        assert_eq!(r.state, "running", "the writer must outlive a full disk");
        assert!(
            r.from >= last_from,
            "offset moved back: {} < {last_from}",
            r.from
        );
        assert!(r.end >= last_end, "end moved back: {} < {last_end}", r.end);
        assert!(r.end >= r.from + r.data.len() as u64);
        assert_parity(r.from, &r.data);
        last.set((r.from, r.end));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Asking for the lost bytes is answered from what is held, never with an error.
    let r = read(&e, "w", 0).await;
    assert!(r.from <= r.end);

    // Everything else still works: another job, one-shot, streaming, a new job, /livez.
    let calm = read(&e, "calm", 0).await;
    assert_eq!(
        (calm.state.as_str(), calm.data.as_slice()),
        ("running", &b"calm\n"[..])
    );
    assert_spawns_work_with(&e, "full disk", false).await;
    assert_eq!(livez(&e).await, 200);

    // A refused chunk leaves nothing on the disk behind it.
    assert!(
        disk.job_files() <= 2,
        "{} files pile up on a full disk",
        disk.job_files()
    );

    // Space comes back: new output is retained again, from the first byte written after.
    disk.free();
    assert_eq!(
        start_job(&e, "later", "printf later").await.status,
        200,
        "a job starts again once there is room"
    );
    until("a job started after the disk freed to end", || async {
        read(&e, "later", 0).await.state == "ended"
    })
    .await;
    assert_eq!(read(&e, "later", 0).await.data, b"later");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let e0 = read(&e, "w", 0).await.end;
    until("192 KiB written after the disk freed", || async {
        read(&e, "w", 0).await.end >= e0 + (192 << 10)
    })
    .await;
    let r = read(&e, "w", e0).await;
    assert_eq!(
        r.from, e0,
        "output written after the disk freed was not retained"
    );
    assert!(
        r.data.len() >= 128 << 10,
        "only {} bytes came back",
        r.data.len()
    );
    assert_parity(r.from, &r.data);
    assert_eq!(r.state, "running");

    wipe(&e).await;
    assert_no_panic(&e);
}

// ---- no free file descriptors ----

#[tokio::test]
async fn running_out_of_descriptors_fails_spawns_cleanly_and_recovers() {
    let mut e = Execd::start(&[], &[]);
    let pid = e.pid();
    assert_eq!(
        start_job(&e, "keep", "echo up; sleep 120").await.status,
        200
    );
    until("the job's first line", || async {
        read(&e, "keep", 0).await.end >= 3
    })
    .await;
    // Let the requests so far finish closing before the baseline is taken.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = open_fds(pid);
    let original = prlimit(pid, "--nofile");
    set_prlimit(pid, "--nofile", &(before + 14).to_string());

    // Idle connections eat the descriptors one at a time. While one is left for the request
    // itself but not for the pipes of a spawn, the spawn must fail as a result, not a hang.
    let mut idle = Vec::new();
    let mut refused = false;
    for _ in 0..40 {
        idle.push(tokio::net::TcpStream::connect(addr(&e)).await.unwrap());
        tokio::time::sleep(Duration::from_millis(40)).await;
        let Some(a) = try_call(&e, sh("true"), Duration::from_secs(2)).await else {
            break; // the listener has no descriptor for even the request: the next phase
        };
        assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
        let v = a.json();
        if v["exit_code"] == 126 {
            let why = String::from_utf8_lossy(
                &base64::engine::general_purpose::STANDARD
                    .decode(v["stderr"].as_str().unwrap_or(""))
                    .unwrap_or_default(),
            )
            .into_owned();
            assert!(
                why.contains("Too many open files"),
                "unexpected reason: {v}"
            );
            refused = true;
            break;
        }
        assert_eq!(v["exit_code"], 0, "{v}");
    }
    assert!(refused, "no spawn ever failed for lack of descriptors");

    // In that state: spawns fail on every surface, nothing that is running is disturbed, and the
    // listener still answers.
    assert_eq!(livez(&e).await, 200);
    assert_spawn_fails_cleanly(&e, "no descriptors", 503).await;
    let keep = read(&e, "keep", 0).await;
    assert_eq!(
        (keep.state.as_str(), keep.data.as_slice()),
        ("running", &b"up\n"[..])
    );
    assert_no_panic(&e);

    // Further in, there is no descriptor even to accept a connection. That is a request that waits
    // (the kernel holds it), not a crash; closing the idle connections frees the listener.
    for _ in 0..40 {
        match tokio::net::TcpStream::connect(addr(&e)).await {
            Ok(s) => idle.push(s),
            Err(_) => break,
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(e.child.try_wait().unwrap().is_none(), "execd died");
    drop(idle);

    // Capacity recovers when the connections close, and nothing leaked.
    until("spawns to work again", || async {
        try_call(&e, sh("printf ok"), Duration::from_secs(3))
            .await
            .is_some_and(|a| a.status == 200 && a.json()["exit_code"] == 0)
    })
    .await;
    assert_spawns_work(&e, "descriptors back").await;
    assert_eq!(livez(&e).await, 200);
    set_prlimit(pid, "--nofile", &original);
    until("descriptors to be released", || async {
        open_fds(pid) <= before + 2
    })
    .await;
    assert_eq!(read(&e, "keep", 0).await.state, "running");
    wipe(&e).await;
    assert_no_panic(&e);
}

/// Out of descriptors, a new connection is answered `503` and closed, not left waiting in the
/// kernel's queue with no answer; the connections already open are unaffected, and the listener
/// serves again once descriptors are free.
#[tokio::test]
async fn a_connection_with_no_descriptor_left_is_refused_503_not_left_waiting() {
    let mut e = Execd::start(&[], &[]);
    let pid = e.pid();
    tokio::time::sleep(Duration::from_millis(300)).await;
    set_prlimit(pid, "--nofile", &(open_fds(pid) + 6).to_string());

    let mut idle = Vec::new();
    let mut refused = None;
    for _ in 0..40 {
        idle.push(tokio::net::TcpStream::connect(addr(&e)).await.unwrap());
        tokio::time::sleep(Duration::from_millis(40)).await;
        let answer = tokio::time::timeout(
            Duration::from_secs(3),
            send(addr(&e), "GET", "/livez", &[], b""),
        )
        .await
        .expect("a connection past the descriptor limit was left waiting with no answer");
        if answer.status == 503 {
            refused = Some(answer);
            break;
        }
        assert_eq!(answer.status, 200);
    }
    let refused = refused.expect("no connection was ever refused");
    assert_eq!(refused.json()["error"], "out of file descriptors");
    assert!(e.child.try_wait().unwrap().is_none(), "execd died");
    assert!(e.log().contains("refused"), "{}", e.log());

    drop(idle);
    until("the listener to serve again", || async {
        try_call(&e, sh("printf ok"), Duration::from_secs(3))
            .await
            .is_some_and(|a| a.status == 200)
    })
    .await;
}

/// A stock shell's 256 descriptors are raised to the hard limit at start, and the log says so.
#[test]
fn the_soft_descriptor_limit_is_raised_to_the_hard_limit_at_start() {
    let e = Execd::start_with_soft_nofile(256);
    let pid = e.pid();
    let hard = Command::new("prlimit")
        .args([
            "--pid",
            &pid.to_string(),
            "--nofile",
            "--noheadings",
            "--raw",
            "-o",
            "HARD",
        ])
        .output()
        .unwrap();
    let hard = String::from_utf8_lossy(&hard.stdout).trim().to_string();
    let soft = prlimit(pid, "--nofile");
    assert_eq!(soft, hard, "{}", e.log());
    assert!(e.log().contains("open file limit raised"), "{}", e.log());
}

/// Where execd's own soft descriptor limit was not raised (a host that embeds it), the keeper raises its own: the
/// programs it can hold are the hard limit's, each has the soft limit it would have had, and one too many is
/// `503`, with nothing running disturbed and room again once some have ended.
#[tokio::test]
async fn the_keeper_holds_as_many_programs_as_the_hard_limit_allows() {
    let state = tempfile::tempdir().unwrap();
    let e = Execd::start_launched_with(
        "ulimit -Sn 128; ulimit -Hn 400",
        &[
            ("EXECD_RAISE_NOFILE", "0"),
            ("EXECD_STATE_DIR", state.path().to_str().unwrap()),
        ],
    );
    assert_eq!(prlimit(e.pid(), "--nofile"), "128");
    let first =
        "ulimit -Sn; ulimit -Hn; while [ ! -e go ]; do sleep 0.05; done; echo more; exec sleep 60";
    let dir = tempfile::tempdir().unwrap();
    let first = format!("cd {}; {first}", dir.path().display());
    assert_eq!(start_job(&e, "j0", &first).await.status, 200);
    let mut held = 1;
    let refused = loop {
        let a = start_job(&e, &format!("j{held}"), "exec sleep 60").await;
        if a.status != 200 {
            break a;
        }
        held += 1;
        assert!(held < 400, "no start was ever refused");
    };
    assert!(
        held > 60,
        "only {held} programs: the soft limit's, not the hard one's"
    );
    assert_eq!(
        refused.status,
        503,
        "{}",
        String::from_utf8_lossy(&refused.body)
    );
    let rest = json!({ "command": "sleep", "args": ["60"], "id": "rest" }).to_string();
    let json = [("content-type", "application/json")];
    let refused = send(addr(&e), "POST", "/v1/jobs", &json, rest.as_bytes()).await;
    assert_eq!(refused.status, 503);
    assert_eq!(refused.json()["error"]["code"], "overloaded");
    assert_eq!(refused.header("retry-after"), Some("1"));
    assert_eq!(read(&e, &format!("j{held}"), 0).await.state, "gone");

    std::fs::write(dir.path().join("go"), "").unwrap();
    until("the first program's later line", || async {
        read(&e, "j0", 0).await.data == b"128\n400\nmore\n"
    })
    .await;

    let end = json!({ "op": "kill", "ids": ["j1"], "grace_ms": 100 });
    assert_eq!(call(&e, job_op(end)).await.status, 200);
    until("room for one more", || async {
        start_job(&e, "again", "exec sleep 60").await.status == 200
    })
    .await;
    wipe(&e).await;
    assert_no_panic(&e);
}

// ---- a slow disk under job output ----

async fn livez_within(e: &Execd, within: Duration) -> Option<u16> {
    tokio::time::timeout(within, send(addr(e), "GET", "/livez", &[], b""))
        .await
        .ok()
        .map(|a| a.status)
}

// ---- a disk that stops answering under one job's output, and everyone else ----

/// One point held, named when the test says, so another job can be made first.
struct Hold {
    points: Points,
    armed: std::sync::Mutex<&'static str>,
}

impl Hold {
    fn new() -> Self {
        Self {
            points: Points::new(),
            armed: std::sync::Mutex::new(""),
        }
    }

    fn env(&self) -> (&'static str, &str) {
        self.points.env()
    }

    fn arm(&self, point: &'static str) {
        *self.armed.lock().unwrap() = point;
        self.points.hold(point);
    }

    fn release(&self) {
        self.points.release(*self.armed.lock().unwrap());
    }
}

/// With one job's disk step held: `list`, a `read` of another job and of the held one (nothing is published
/// yet), and `/livez` are each answered promptly, while the step is still held.
async fn the_rest_is_served(e: &Execd, held_reads_empty: bool) {
    let within = Duration::from_secs(2);
    let list = try_call(e, job_op(json!({ "op": "list" })), within)
        .await
        .expect("`list` was not answered while one job's disk was stuck");
    assert_eq!(list.json()["jobs"].as_array().unwrap().len(), 2);
    let other = tokio::time::timeout(within, read(e, "other", 0))
        .await
        .expect("a `read` of another job was not answered");
    assert_eq!(other.data, b"other\n");
    if held_reads_empty {
        let held = tokio::time::timeout(within, read(e, "slow", 0))
            .await
            .expect("a `read` with nothing published was not answered");
        assert_eq!(
            (held.end, held.data.len()),
            (0, 0),
            "an end with no bytes behind it"
        );
    }
    assert_eq!(livez_within(e, within).await, Some(200));
}

async fn other_job(e: &Execd) {
    assert_eq!(start_job(e, "other", "echo other").await.status, 200);
    until("the other job ended", || async {
        read(e, "other", 0).await.state == "ended"
    })
    .await;
}

/// A stuck **log read**: a `read` of a job's output. It holds that reader alone.
#[tokio::test]
async fn a_stuck_log_read_does_not_stall_list_or_another_jobs_read() {
    let hold = Hold::new();
    let e = Execd::start(&[], &[hold.env()]);
    other_job(&e).await;
    assert_eq!(
        start_job(&e, "slow", "head -c 200000 /dev/zero")
            .await
            .status,
        200
    );
    until("the job ended", || async {
        read(&e, "slow", 199_999).await.state == "ended"
    })
    .await;
    hold.arm("log.read");
    let a = addr(&e);
    let request = job_op(json!({ "op": "read", "id": "slow", "offset": 0, "max": 100 }));
    let stuck = tokio::spawn(async move { post(a, &[], &request).await });
    // The read in question is the one held: arrivals at the point before it was held do not count.
    hold.points
        .until("the read to be held", |p| p.held("log.read") == 1)
        .await;
    // The reads after this one go through.
    hold.points.pass_new("log.read");
    the_rest_is_served(&e, false).await;
    assert!(!stuck.is_finished(), "the held read answered");
    hold.release();
    assert_eq!(stuck.await.unwrap().status, 200);
    wipe(&e).await;
}

/// A job's output is written by its keeper: a write held there stalls no list and no read of what is kept.
#[tokio::test]
async fn a_stuck_log_write_does_not_stall_list_or_another_jobs_read() {
    let hold = Hold::new();
    let e = Execd::start(&[], &[hold.env()]);
    other_job(&e).await;
    hold.arm("log.append");
    assert_eq!(
        start_job(&e, "slow", "echo started; exec sleep 30")
            .await
            .status,
        200
    );
    hold.points
        .until("the write to be held", |p| p.held("log.append") == 1)
        .await;
    the_rest_is_served(&e, true).await;
    hold.release();
    until("the job's output", || async {
        read(&e, "slow", 0).await.end >= 8
    })
    .await;
    wipe(&e).await;
}

/// Where no thread can be made for a job's output (a process limit), the runtime writes it itself: the output
/// arrives, the job can be removed, and the server answers.
#[tokio::test]
async fn with_no_thread_for_output_a_job_still_writes_ends_and_is_removed() {
    let hold = Hold::new();
    let e = Execd::start(&[], &[hold.env()]);
    hold.points.fail("output.thread", nix::libc::EAGAIN);
    other_job(&e).await;
    assert_eq!(read(&e, "other", 0).await.data, b"other\n");
    let a = call(&e, job_op(json!({ "op": "remove", "ids": ["other"] }))).await;
    assert_eq!(a.status, 200);
    assert_eq!(read(&e, "other", 0).await.state, "gone");
    assert_eq!(livez_within(&e, Duration::from_secs(2)).await, Some(200));
    assert_no_panic(&e);
}

/// `EXECD_RAISE_NOFILE=0` leaves the inherited soft limit, as before.
#[test]
fn with_raise_nofile_zero_the_soft_limit_is_left_as_inherited() {
    let e = Execd::start_launched_with("ulimit -Sn 256", &[("EXECD_RAISE_NOFILE", "0")]);
    assert_eq!(prlimit(e.pid(), "--nofile"), "256", "{}", e.log());
    assert!(
        e.log().contains("open file limit soft=256 (unchanged)"),
        "{}",
        e.log()
    );
}

/// `EXECD_SHED_WHEN_OUT_OF_FDS=0` (with the cap off too): a connection past the descriptor limit
/// waits in the kernel's queue with no answer, as before, and is served once descriptors free.
#[tokio::test]
async fn with_shedding_off_a_connection_past_the_descriptor_limit_waits_as_before() {
    let e = Execd::start(
        &[
            ("EXECD_SHED_WHEN_OUT_OF_FDS", "0"),
            ("EXECD_MAX_STREAMS", "0"),
        ],
        &[],
    );
    let pid = e.pid();
    tokio::time::sleep(Duration::from_millis(300)).await;
    set_prlimit(pid, "--nofile", &(open_fds(pid) + 6).to_string());
    let mut idle = Vec::new();
    let mut waited = false;
    for _ in 0..40 {
        idle.push(tokio::net::TcpStream::connect(addr(&e)).await.unwrap());
        tokio::time::sleep(Duration::from_millis(40)).await;
        match livez_within(&e, Duration::from_secs(2)).await {
            Some(s) => assert_eq!(s, 200),
            None => {
                waited = true;
                break;
            }
        }
    }
    assert!(waited, "no connection ever waited");
    assert!(!e.log().contains("refused"), "{}", e.log());
    drop(idle);
    assert_eq!(livez_within(&e, Duration::from_secs(10)).await, Some(200));
}

// ---- a cap on requests in flight ----

/// Open `n` streaming requests that stay open, and return each one's first status line.
async fn hold_streams(e: &Execd, n: usize) -> (Vec<tokio::net::TcpStream>, Vec<String>) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let body = serde_json::to_vec(&stream("sleep 8")).unwrap();
    let (mut socks, mut heads) = (Vec::new(), Vec::new());
    for _ in 0..n {
        let mut s = tokio::net::TcpStream::connect(addr(e)).await.unwrap();
        s.write_all(&support::http::request("POST", "/exec", &[], &body))
            .await
            .unwrap();
        let mut buf = vec![0u8; 512];
        let got = tokio::time::timeout(Duration::from_secs(5), s.read(&mut buf))
            .await
            .expect("a request over the limit was left with no answer")
            .unwrap();
        heads.push(String::from_utf8_lossy(&buf[..got]).into_owned());
        socks.push(s);
    }
    (socks, heads)
}

/// The `EXECD_MAX_STREAMS` gate (`http.rs`, `InFlight::enter_within`): the request past the cap is
/// answered `503` with a reason and `retry-after`, health still answers, and a freed slot serves.
/// Red: without the gate the fourth is served (`200`).
#[tokio::test]
async fn a_request_past_the_cap_is_answered_503_with_a_reason_and_recovers() {
    let e = Execd::start(&[("EXECD_MAX_STREAMS", "3")], &[]);
    let (mut held, heads) = hold_streams(&e, 3).await;
    assert!(
        heads.iter().all(|h| h.starts_with("HTTP/1.1 200")),
        "{heads:?}"
    );
    let over = call(&e, sh("true")).await;
    assert_eq!(over.status, 503, "{}", String::from_utf8_lossy(&over.body));
    assert_eq!(over.header("retry-after"), Some("1"));
    assert!(over.json()["error"].as_str().unwrap().contains("limit 3"));
    assert_eq!(livez(&e).await, 200, "health is not capped");
    drop(held.pop());
    until("a slot to free", || async {
        call(&e, sh("true")).await.status == 200
    })
    .await;
}

/// `EXECD_MAX_STREAMS=0` is no cap, as before the cap existed.
#[tokio::test]
async fn max_streams_zero_is_no_cap() {
    let e = Execd::start(&[("EXECD_MAX_STREAMS", "0")], &[]);
    assert!(
        e.log().contains("no cap on requests in flight"),
        "{}",
        e.log()
    );
    let (_held, heads) = hold_streams(&e, 6).await;
    assert!(
        heads.iter().all(|h| h.starts_with("HTTP/1.1 200")),
        "{heads:?}"
    );
}

/// A machine whose hard limit is 128 (soft 64): the soft limit is raised to 128 (the most there
/// is), the cap is sized from it (16 requests: `stream_limit`), and 40 concurrent streams are each
/// either served or answered `503`: none hangs, execd never runs out of descriptors, and health
/// answers throughout. Red: without the cap, 3-4 descriptors each exhaust the limit.
#[tokio::test]
async fn a_stingy_descriptor_limit_sizes_the_cap_and_every_stream_is_answered() {
    let e = Execd::start_with_nofile(64, 128);
    let log = e.log();
    assert!(
        log.contains("open file limit raised soft=64 -> 128"),
        "{log}"
    );
    assert!(log.contains("at most 16 requests in flight"), "{log}");
    let (_held, heads) = hold_streams(&e, 40).await;
    let served = heads
        .iter()
        .filter(|h| h.starts_with("HTTP/1.1 200"))
        .count();
    let refused = heads
        .iter()
        .filter(|h| h.starts_with("HTTP/1.1 503"))
        .count();
    assert_eq!((served, refused), (16, 24), "{heads:?}");
    assert!(!e.log().contains("accept failed"), "{}", e.log());
    assert!(e.log().contains("request kind=overload"));
    assert_eq!(livez(&e).await, 200);
}

// ---- no room for another process ----

#[tokio::test]
async fn a_failing_fork_fails_spawns_cleanly_and_recovers() {
    let e = Execd::start(&[], &[]);
    let pid = e.pid();
    assert_eq!(
        start_job(&e, "keep", "echo up; sleep 120").await.status,
        200
    );
    until("the job's first line", || async {
        read(&e, "keep", 0).await.end >= 3
    })
    .await;
    // Every fork by this user fails once the limit is below the processes it already has.
    let original = prlimit(pid, "--nproc");
    set_prlimit(pid, "--nproc", "1");
    let seen = prlimit(pid, "--nproc");
    assert_eq!(seen, "1", "the limit did not apply");

    assert_spawn_fails_cleanly(&e, "no processes", 500).await;
    assert_eq!(livez(&e).await, 200);
    // The job that was running before is untouched, can still be read, and can still be killed
    // (a signal is not a fork).
    let keep = read(&e, "keep", 0).await;
    assert_eq!(
        (keep.state.as_str(), keep.data.as_slice()),
        ("running", &b"up\n"[..])
    );
    let a = call(
        &e,
        job_op(json!({ "op": "kill", "ids": ["keep"], "remove": false, "grace_ms": 200 })),
    )
    .await;
    assert_eq!(a.status, 200);
    assert_eq!(a.json()["survivors"], json!([]));
    until("the killed job to end", || async {
        read(&e, "keep", 0).await.state == "ended"
    })
    .await;
    assert_no_panic(&e);

    set_prlimit(pid, "--nproc", &original);
    assert_spawns_work(&e, "forks back").await;
    assert_ne!(read(&e, "after-forks-back", 0).await.state, "gone");
    wipe(&e).await;
    assert_no_panic(&e);
}

// ---- found by the above: the supervisor of a job whose leftovers had closed their pipes ----

#[tokio::test]
async fn a_job_whose_leftover_closed_its_pipes_still_ends() {
    let e = Execd::start(&[], &[]);
    // The shell exits at once; a descendant outlives it with no pipe open.
    let script = "sleep 2 </dev/null >/dev/null 2>&1 & echo hi";
    assert_eq!(start_job(&e, "left", script).await.status, 200);
    until("the job to report its leftover", || async {
        read(&e, "left", 0).await.state != "running"
    })
    .await;
    until("the job to end once the leftover is gone", || async {
        read(&e, "left", 0).await.state == "ended"
    })
    .await;
    assert_eq!(read(&e, "left", 0).await.data, b"hi\n");
    assert_no_panic(&e);
}

/// [`send_raw_and_leave`] of an RPC.
async fn send_and_leave(e: &Execd, body: &Value, when: impl Fn() -> bool) {
    let body = serde_json::to_vec(body).unwrap();
    let mut req = format!(
        "POST /exec HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    req.extend_from_slice(&body);
    send_raw_and_leave(e, &req, when).await;
}

/// Send `req` and hang up once `when` is true, as a client that gives up does. The answer is never read.
async fn send_raw_and_leave(e: &Execd, req: &[u8], when: impl Fn() -> bool) {
    use tokio::io::AsyncWriteExt as _;
    let mut s = tokio::net::TcpStream::connect(addr(e)).await.unwrap();
    s.write_all(req).await.unwrap();
    until("the moment to hang up", || async { when() }).await;
}

/// **Every job that runs is supervised, whoever is still listening.** The client leaves after the job's process ran
/// and before its start is saved (a slow disk). The job must still end and its output still be read: with the start
/// dropped along with its client nothing ever does either, and the row says "running" for ever, which keeps a
/// sandbox awake. Red under `mut_op_in_handler`.
#[tokio::test]
async fn a_start_whose_client_leaves_after_the_spawn_is_still_supervised() {
    let t = tempfile::tempdir().unwrap();
    let (state, ran) = (t.path().join("ledger"), t.path().join("ran"));
    let points = Points::new();
    for point in ["ledger.append", "ledger.write"] {
        points.slow(point, Duration::from_millis(1500));
    }
    let e = Execd::start(
        &[("EXECD_STATE_DIR", state.to_str().unwrap())],
        &[points.env()],
    );
    let mut r = sh(&format!("echo out; touch {}", ran.display()));
    r["job"] = json!({ "op": "start", "scope": SCOPE, "id": "left", "hold": false });
    send_and_leave(&e, &r, || ran.exists()).await;
    points.clear();
    until("the job's end", || async {
        read(&e, "left", 0).await.state == "ended"
    })
    .await;
    assert_eq!(read(&e, "left", 0).await.data, b"out\n");
    assert_no_panic(&e);
}

/// **A kill that was accepted kills.** The job ignores `SIGTERM` and the client leaves during the grace: the
/// `SIGKILL` that follows must still be sent. Red under `mut_op_in_handler`.
#[tokio::test]
async fn a_kill_whose_client_leaves_during_the_grace_still_kills() {
    let e = Execd::start(&[], &[]);
    let t = tempfile::tempdir().unwrap();
    let (ready, termed) = (t.path().join("ready"), t.path().join("termed"));
    let script = format!(
        "trap 'touch {}' TERM; touch {}; while :; do sleep 0.05; done",
        termed.display(),
        ready.display()
    );
    assert_eq!(start_job(&e, "stubborn", &script).await.status, 200);
    until("the trap", || async { ready.exists() }).await;
    let kill = job_op(json!({ "op": "kill", "ids": ["stubborn"], "grace_ms": 1000 }));
    send_and_leave(&e, &kill, || termed.exists()).await;
    // A retire sees the job and the kill still under way: never fewer (it would answer idle under it).
    assert_eq!(retire_work(&e).await, 2);
    until("the job's end", || async {
        read(&e, "stubborn", 0).await.state == "ended"
    })
    .await;
    assert_no_panic(&e);
}

/// What a `retire` counts: the other requests in flight and the jobs that have not ended.
async fn retire_work(e: &Execd) -> u64 {
    let a = call(e, job_op(json!({ "op": "retire" }))).await.json();
    assert_eq!(a["idle"], false, "{a}");
    a["work"].as_u64().unwrap()
}

/// An operation is counted once while its client waits: twice would halve `max_in_flight` for jobs.
#[tokio::test]
async fn a_job_operation_with_its_client_attached_is_one_request_in_flight() {
    let e = Execd::start(&[], &[]);
    let t = tempfile::tempdir().unwrap();
    let (ready, termed) = (t.path().join("ready"), t.path().join("termed"));
    let script = format!(
        "trap 'touch {}' TERM; touch {}; while :; do sleep 0.05; done",
        termed.display(),
        ready.display()
    );
    assert_eq!(start_job(&e, "stubborn", &script).await.status, 200);
    until("the trap", || async { ready.exists() }).await;
    let kill = job_op(json!({ "op": "kill", "ids": ["stubborn"], "grace_ms": 2000 }));
    let a = addr(&e);
    let killing = tokio::spawn(async move { post(a, &[], &kill).await });
    until("the grace", || async { termed.exists() }).await;
    assert_eq!(retire_work(&e).await, 2, "the job and one kill");
    assert_eq!(killing.await.unwrap().status, 200);
}

/// The helper that does a file operation under `EXECD_RUN_AS` is counted apart from its request (RT5), so a
/// client that leaves cannot make the server idle under it. `tests/rest_inflight_job.rs` has the other two paths.
#[tokio::test]
async fn a_run_as_write_whose_client_leaves_counts_until_it_lands() {
    use tokio::io::AsyncWriteExt as _;
    let points = Points::new();
    points.hold("files.rename");
    let e = Execd::start_as_root(&[("EXECD_RUN_AS", "nobody")], &[points.env()]);
    let target = e.dir.path().join("delayed");
    let put = format!(
        "PUT /v1/files?path={} HTTP/1.1\r\nHost: x\r\nContent-Type: application/octet-stream\r\nContent-Length: 4\r\n\r\ndone",
        target.display()
    );
    let mut client = tokio::net::TcpStream::connect(addr(&e)).await.unwrap();
    client.write_all(put.as_bytes()).await.unwrap();
    points.reached("files.rename", 1).await;
    assert_eq!(
        retire_work(&e).await,
        2,
        "the request and, apart from it, its job"
    );
    drop(client);
    until("the request to go", || async { retire_work(&e).await == 1 }).await;
    assert!(!target.exists());
    points.release("files.rename");
    until("the write to land", || async { target.exists() }).await;
}

/// A held job still dies with its client, also one that leaves before the start has answered: the start runs on to
/// its end, finds nobody to stream to, and the job is ended as any abandoned held job is.
#[tokio::test]
async fn a_held_start_whose_client_leaves_before_its_answer_ends_the_job() {
    let t = tempfile::tempdir().unwrap();
    let (state, ran) = (t.path().join("ledger"), t.path().join("ran"));
    let points = Points::new();
    for point in ["ledger.append", "ledger.write"] {
        points.slow(point, Duration::from_millis(1500));
    }
    let e = Execd::start(
        &[("EXECD_STATE_DIR", state.to_str().unwrap())],
        &[points.env()],
    );
    let mut r = sh(&format!("touch {}; exec sleep 300", ran.display()));
    r["job"] = json!({ "op": "start", "scope": SCOPE, "id": "held", "hold": true });
    send_and_leave(&e, &r, || ran.exists()).await;
    points.clear();
    until("the held job's end", || async {
        read(&e, "held", 0).await.state == "ended"
    })
    .await;
    assert_no_panic(&e);
}

/// REST's `DELETE` is a stop too: the client leaves during its grace, and the job still dies and its row still goes.
/// Red under `mut_op_in_handler`.
#[tokio::test]
async fn a_rest_delete_whose_client_leaves_during_the_grace_still_deletes() {
    let e = Execd::start(&[], &[]);
    let t = tempfile::tempdir().unwrap();
    let (ready, termed) = (t.path().join("ready"), t.path().join("termed"));
    let script = format!(
        "trap 'touch {}' TERM; touch {}; while :; do sleep 0.05; done",
        termed.display(),
        ready.display()
    );
    assert_eq!(start_job(&e, "stubborn", &script).await.status, 200);
    until("the trap", || async { ready.exists() }).await;
    let req =
        format!("DELETE /v1/jobs/stubborn?scope={SCOPE}&grace_ms=1000 HTTP/1.1\r\nHost: x\r\n\r\n");
    send_raw_and_leave(&e, req.as_bytes(), || termed.exists()).await;
    until("the row to go", || async {
        read(&e, "stubborn", 0).await.state == "gone"
    })
    .await;
    assert_no_panic(&e);
}

// ---- a stop does not wait for the disk ----

/// Start the three jobs a stop is tried on, each ignoring `SIGTERM`, and give their groups.
async fn stop_victims(e: &Execd) -> Vec<i32> {
    let mut groups = Vec::new();
    for id in ["kill", "delete", "kill-remove"] {
        let a = start_job(e, id, "trap '' TERM; while :; do sleep 0.1; done").await;
        assert_eq!(a.status, 200);
        groups.push(i32::try_from(a.json()["started"].as_i64().unwrap()).unwrap());
    }
    groups
}

/// A kill, a `DELETE` and a kill with `remove`, sent and not waited for: an answer may wait for the disk, the
/// signals do not.
async fn stops_reach_their_jobs(e: &Execd, groups: &[i32]) {
    let to = addr(e);
    let kill = |id: &str, remove: bool| {
        let body = job_op(json!({ "op": "kill", "ids": [id], "grace_ms": 100, "remove": remove }));
        tokio::spawn(async move { post(to, &[], &body).await })
    };
    let delete = format!("/v1/jobs/delete?scope={SCOPE}&grace_ms=100");
    let sent = [
        kill("kill", false),
        tokio::spawn(async move { send(to, "DELETE", &delete, &[], b"").await }),
        kill("kill-remove", true),
    ];
    until("every stopped job's processes to end", || async {
        groups.iter().all(|&g| {
            nix::sys::signal::killpg(nix::unistd::Pid::from_raw(g), None)
                == Err(nix::errno::Errno::ESRCH)
        })
    })
    .await;
    drop(sent);
}

/// The ledger's disk hangs a write: a stop saves what it owes for a bounded time and signals all the same.
/// Red under `mut_stop_waits_for_ledger`.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_reaches_its_job_while_the_ledger_write_hangs() {
    let state = tempfile::tempdir().unwrap();
    let points = Points::new();
    let e = Execd::start(
        &[("EXECD_STATE_DIR", state.path().to_str().unwrap())],
        &[points.env()],
    );
    let groups = stop_victims(&e).await;
    points.hold("ledger.append");
    stops_reach_their_jobs(&e, &groups).await;
    points.release("ledger.append");
}

/// No thread can be made and the ledger's disk hangs a write: the write is not on the serving thread, so stops
/// still signal and execd still answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_hung_ledger_write_holds_nobody_when_no_thread_can_be_made() {
    let state = tempfile::tempdir().unwrap();
    let points = Points::new();
    let e = Execd::start(
        &[("EXECD_STATE_DIR", state.path().to_str().unwrap())],
        &[points.env()],
    );
    let groups = stop_victims(&e).await;
    points.fail("proc.thread", nix::libc::EAGAIN);
    points.hold("ledger.append");
    stops_reach_their_jobs(&e, &groups).await;
    assert_eq!(livez(&e).await, 200);
    points.release("ledger.append");
}

/// The ledger's writer thread cannot start: a start says it is not saved and a keyed one is refused. Nothing is
/// written on the thread that serves instead. Red under `mut_ledger_write_inline`.
#[tokio::test(flavor = "multi_thread")]
async fn without_the_ledger_writer_a_write_fails_and_says_so() {
    let state = tempfile::tempdir().unwrap();
    let points = Points::new();
    points.fail("ledger.writer", nix::libc::EAGAIN);
    let e = Execd::start(
        &[("EXECD_STATE_DIR", state.path().to_str().unwrap())],
        &[points.env()],
    );
    let a = start_job(&e, "j", "exec sleep 30").await;
    assert_eq!(a.status, 200);
    assert_eq!(a.json()["saved"], json!(false), "{}", a.json());
    let mut keyed = sh("exec sleep 30");
    keyed["job"] =
        json!({ "op": "start", "scope": SCOPE, "id": "k", "hold": false, "idempotency_key": "k" });
    assert_eq!(call(&e, keyed).await.status, 500);
    assert_eq!(livez(&e).await, 200);
    wipe(&e).await;
}

/// A `keep` the ledger does not take says so: a restart before the retry loses its callback. Red under
/// `mut_keep_hides_unsaved`.
#[tokio::test(flavor = "multi_thread")]
async fn a_keep_the_ledger_did_not_take_says_it_is_not_saved() {
    let state = tempfile::tempdir().unwrap();
    let points = Points::new();
    let e = Execd::start(
        &[("EXECD_STATE_DIR", state.path().to_str().unwrap())],
        &[points.env()],
    );
    assert_eq!(start_job(&e, "j", "exec sleep 30").await.status, 200);
    points.fail("ledger.append", 5);
    let body = json!({ "command": "true", "job": {"op":"keep","scope":SCOPE,"id":"j"} });
    let a = post(SocketAddr::V4(e.addr), &[], &body).await;
    assert_eq!(a.status, 200);
    assert_eq!(a.json(), json!({ "saved": false }));
    wipe(&e).await;
}

/// A read of kept output the disk refused ends `attach` with an error, not a gap: the bytes are still held, and an
/// `attach` from the same offset gets them all.
#[tokio::test]
async fn an_attach_whose_disk_read_is_refused_is_an_error_and_skips_nothing() {
    let points = Points::new();
    let e = Execd::start(&[], &[points.env()]);
    assert_eq!(start_job(&e, "w", "seq 1 60000").await.status, 200);
    until("the job to end", || async {
        read(&e, "w", 0).await.state == "ended"
    })
    .await;
    let want: String = (1..=60_000).map(|i| format!("{i}\n")).collect();
    let attach = json!({
        "command": "true",
        "job": { "op": "attach", "scope": SCOPE, "id": "w", "offset": 1000 },
    });
    let frames =
        |a: Answer| -> Vec<Value> { a.frames().into_iter().filter(|f| *f != json!({})).collect() };

    points.fail("log.read", nix::libc::EIO);
    let got = frames(call(&e, attach.clone()).await);
    assert_eq!(
        got[1..],
        [json!({ "error": "cannot read the output" })],
        "{got:?}"
    );

    points.pass_new("log.read");
    let got = frames(call(&e, attach).await);
    let mut data = Vec::new();
    for f in &got[1..got.len() - 1] {
        let text = f["stdout"].as_str().unwrap_or_else(|| panic!("{f}"));
        data.extend(
            base64::engine::general_purpose::STANDARD
                .decode(text)
                .unwrap(),
        );
    }
    assert!(data == want.as_bytes()[1000..], "{} bytes", data.len());
    assert_eq!(got[got.len() - 1]["exit_code"], 0, "{got:?}");
    wipe(&e).await;
}

/// Every byte before a segment the disk will not give back is served, and then the refusal: on `attach`, on `read`
/// and on `/output`. The segment is bad for real: a directory where its file was.
#[tokio::test]
async fn the_bytes_before_a_bad_segment_are_served_and_then_the_read_is_refused() {
    let jobs = tempfile::tempdir().unwrap();
    let e = Execd::start(&[("EXECD_JOBS_DIR", jobs.path().to_str().unwrap())], &[]);
    let started = start_job(&e, "w", "seq 1 60000").await;
    assert_eq!(started.status, 200);
    let mark = started.json()["mark"].as_str().unwrap().to_string();
    // By the list, which reads no output: an execd that has read the segment holds it open, and the file it
    // holds stays good whatever its name is given to.
    until("the job to end", || async {
        call(&e, job_op(json!({ "op": "list" }))).await.json()["jobs"][0]["state"] == "ended"
    })
    .await;
    let want: String = (1..=60_000).map(|i| format!("{i}\n")).collect();
    let segment = std::fs::read_dir(jobs.path())
        .unwrap()
        .flatten()
        .map(|d| d.path().join(&mark).join("log/seg.0000000000000001"))
        .find(|p| p.is_file())
        .expect("the second segment");
    // Its header says the offset its first byte has.
    let header = std::fs::read(&segment).unwrap();
    let off = u64::from_le_bytes(header[16..24].try_into().unwrap());
    let good = &want.as_bytes()[..usize::try_from(off).unwrap()];
    let aside = segment.with_extension("aside");
    std::fs::rename(&segment, &aside).unwrap();
    std::fs::create_dir(&segment).unwrap();

    let attach = json!({
        "command": "true",
        "job": { "op": "attach", "scope": SCOPE, "id": "w", "offset": 0 },
    });
    let mut data = Vec::new();
    let got = call(&e, attach).await.frames();
    for f in got.iter().filter_map(|f| f["stdout"].as_str()) {
        data.extend(base64::engine::general_purpose::STANDARD.decode(f).unwrap());
    }
    assert!(data == good, "{} bytes", data.len());
    assert!(got.iter().all(|f| f["gap"].is_null()), "{got:?}");
    assert_eq!(
        got.last(),
        Some(&json!({ "error": "cannot read the output" }))
    );

    let first = read(&e, "w", 0).await;
    assert!(first.data == good, "{} bytes", first.data.len());
    let at = good.len() as u64;
    let refused = call(
        &e,
        job_op(json!({ "op": "read", "id": "w", "offset": at, "max": 100 })),
    )
    .await;
    assert_eq!(refused.status, 500);
    assert_eq!(refused.json(), json!({ "error": "cannot read the output" }));
    let rest = Rest::new(addr(&e), None);
    let path = format!("/v1/jobs/w/output?scope={SCOPE}&offset={at}");
    assert_error(
        &rest.call("GET", &path, &[], b"").await,
        500,
        "internal_error",
    );

    std::fs::remove_dir(&segment).unwrap();
    std::fs::rename(&aside, &segment).unwrap();
    let again = read(&e, "w", at).await;
    assert_eq!(again.from, at);
    assert!(again.data == want.as_bytes()[good.len()..], "the rest");
    wipe(&e).await;
}

// ---- with no thread to be had, nothing runs on the thread that serves ----

/// A removed job's output is deleted on a disk that hangs: it waits on a spare, and execd answers. Red where the
/// removal runs on the serving thread.
#[tokio::test(flavor = "multi_thread")]
async fn a_hung_removal_of_output_holds_nobody_when_no_thread_can_be_made() {
    let points = Points::new();
    let e = Execd::start(&[], &[points.env()]);
    assert_eq!(start_job(&e, "j", "echo out").await.status, 200);
    until("the job's end", || async {
        read(&e, "j", 0).await.state == "ended"
    })
    .await;
    points.fail("proc.thread", nix::libc::EAGAIN);
    points.fail("output.thread", nix::libc::EAGAIN);
    points.hold("spool.remove");
    let to = addr(&e);
    let body = job_op(json!({ "op": "kill", "ids": ["j"], "remove": true, "grace_ms": 100 }));
    let removed = tokio::spawn(async move { post(to, &[], &body).await });
    points.reached("spool.remove", 1).await;
    assert_eq!(livez(&e).await, 200);
    assert_eq!(call(&e, job_op(json!({ "op": "list" }))).await.status, 200);
    points.release("spool.remove");
    assert_eq!(removed.await.unwrap().status, 200);
}

/// The output keeper of an earlier execd answers nothing: the end of its job waits for it on a spare, and execd
/// answers. Red where that wait is on the serving thread.
#[tokio::test(flavor = "multi_thread")]
async fn a_keeper_that_does_not_answer_holds_nobody_when_no_thread_can_be_made() {
    use nix::sys::signal::{Signal, kill};
    use nix::unistd::Pid;
    let state = tempfile::tempdir().unwrap();
    let settings = [("EXECD_STATE_DIR", state.path().to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    assert_eq!(start_job(&first, "j", "exec sleep 300").await.status, 200);
    let keeper = keeper_of(&first).await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    let points = Points::new();
    // From the start, so that no thread is left over from before to read the job's output with.
    points.fail("proc.thread", nix::libc::EAGAIN);
    let e = Execd::start(&settings, &[points.env()]);
    // Stopped before the job's end asks it, continued however the test ends.
    struct Cont(Pid);
    impl Drop for Cont {
        fn drop(&mut self) {
            let _ = kill(self.0, Signal::SIGCONT);
        }
    }
    let _cont = Cont(keeper);
    kill(keeper, Signal::SIGSTOP).unwrap();
    let to = addr(&e);
    let body = job_op(json!({ "op": "kill", "ids": ["j"], "grace_ms": 100 }));
    let stopped = tokio::spawn(async move { post(to, &[], &body).await });
    let pid = e.child.id();
    until(
        "a thread of execd to wait for the keeper's answer",
        || async {
            std::fs::read_dir(format!("/proc/{pid}/task"))
                .unwrap()
                .flatten()
                .any(|t| {
                    std::fs::read_to_string(t.path().join("wchan"))
                        .is_ok_and(|w| w.contains("skb_wait"))
                })
        },
    )
    .await;
    assert_eq!(livez(&e).await, 200);
    assert_eq!(call(&e, job_op(json!({ "op": "list" }))).await.status, 200);
    kill(keeper, Signal::SIGCONT).unwrap();
    assert_eq!(stopped.await.unwrap().status, 200);
    // Output is read on a thread of its own, and a read is refused while none can be made.
    points.release("proc.thread");
    until("the job's end", || async {
        read(&e, "j", 0).await.state == "ended"
    })
    .await;
    wipe(&e).await;
}

/// The pid of the output keeper `execd` started: the one whose errors go to its log.
async fn keeper_of(e: &Execd) -> nix::unistd::Pid {
    let log = e.dir.path().join("execd.log");
    let mut found = None;
    until("the output keeper", || {
        found = std::fs::read_dir("/proc").unwrap().flatten().find_map(|p| {
            let pid = p.file_name().to_str()?.parse::<i32>().ok()?;
            let cmd = std::fs::read(p.path().join("cmdline")).ok()?;
            (String::from_utf8_lossy(&cmd).contains("keep-pipes")
                && std::fs::read_link(p.path().join("fd/2")).is_ok_and(|to| to == log))
            .then(|| nix::unistd::Pid::from_raw(pid))
        });
        std::future::ready(found.is_some())
    })
    .await;
    found.unwrap()
}

/// A stop of execd whose jobs directory is on a disk that hangs ends by its deadline: the removal is on a spare.
/// Red where it is on the serving thread.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_of_execd_ends_though_its_cleanup_hangs_and_no_thread_can_be_made() {
    let points = Points::new();
    let mut e = Execd::start(&[], &[points.env()]);
    assert_eq!(start_job(&e, "j", "echo out").await.status, 200);
    points.fail("proc.thread", nix::libc::EAGAIN);
    points.hold("spool.remove");
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(i32::try_from(e.child.id()).unwrap()),
        nix::sys::signal::Signal::SIGTERM,
    )
    .unwrap();
    points.reached("spool.remove", 1).await;
    until("execd to exit", || {
        std::future::ready(e.child.try_wait().unwrap().is_some())
    })
    .await;
}

/// The spares are started with the server, which does not start without them: at its process limit it would have
/// only the threads that serve to run on.
#[test]
fn execd_does_not_start_without_its_spare_threads() {
    let points = Points::new();
    points.fail("spare.thread", nix::libc::EAGAIN);
    let root = tempfile::tempdir().unwrap();
    let (status, log) = Execd::run_to_exit(
        &[
            ("EXECD_LISTEN", beyond_test_support::ports::CHILD_LISTEN),
            ("EXECD_ROOT", root.path().to_str().unwrap()),
        ],
        &[points.env()],
        false,
    );
    // By itself: one that served would be killed by the harness, and have no code.
    assert!(status.code().is_some_and(|c| c != 0), "{status}: {log}");
}
