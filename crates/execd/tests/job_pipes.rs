//! A job's stdout and stderr are pipes a keeper copies into the spool (`src/pipes.rs`): nothing the
//! job does to what fd 1 and 2 name can erase its output, and it survives execd being away. Driven
//! through the real binary.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::http::post;

async fn job(addr: SocketAddr, op: Value) -> Value {
    let a = post(addr, &[], &json!({ "command": "true", "job": op })).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

async fn start(addr: SocketAddr, id: &str, script: &str) {
    let body = json!({
        "command": "sh", "args": ["-c", script],
        "job": { "op": "start", "scope": "s", "id": id, "hold": false },
    });
    let a = post(addr, &[], &body).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
}

async fn row(addr: SocketAddr, id: &str) -> Value {
    let l = job(addr, json!({"op":"list","scope":"s"})).await;
    l["jobs"]
        .as_array()
        .and_then(|a| a.iter().find(|j| j["id"] == id).cloned())
        .unwrap_or(Value::Null)
}

async fn ended(addr: SocketAddr, id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let r = row(addr, id).await;
        if r["state"] == "ended" {
            return r;
        }
        assert!(Instant::now() < deadline, "{id} never ended: {r}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Whether the job says more output existed than it holds: main's gap at the end (`lost`).
async fn lost(addr: SocketAddr, id: &str) -> bool {
    let v = job(
        addr,
        json!({"op":"read","scope":"s","id":id,"offset":0,"max":1 << 20}),
    )
    .await;
    let held = base64::engine::general_purpose::STANDARD
        .decode(v["data"].as_str().unwrap())
        .unwrap();
    v["end"].as_u64().unwrap() > v["offset"].as_u64().unwrap() + held.len() as u64
}

/// The whole output, from the start.
async fn output(addr: SocketAddr, id: &str) -> Vec<u8> {
    let mut all = Vec::new();
    loop {
        let v = job(
            addr,
            json!({"op":"read","scope":"s","id":id,"offset":all.len(),"max":1 << 20}),
        )
        .await;
        let data = base64::engine::general_purpose::STANDARD
            .decode(v["data"].as_str().unwrap())
            .unwrap();
        if data.is_empty() {
            return all;
        }
        assert_eq!(v["offset"], json!(all.len()), "a gap: {}", v["offset"]);
        all.extend_from_slice(&data);
    }
}

async fn run(addr: SocketAddr, id: &str, script: &str) -> String {
    start(addr, id, script).await;
    let r = ended(addr, id).await;
    assert!(!lost(addr, id).await, "{r}");
    String::from_utf8_lossy(&output(addr, id).await).into_owned()
}

/// The pid of the output keeper `execd` started: the one whose errors go to its log.
fn keeper_of(execd: &Execd) -> i32 {
    let log = execd.dir.path().join("execd.log");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        for e in std::fs::read_dir("/proc").unwrap().flatten() {
            let Some(pid) = e.file_name().to_str().and_then(|s| s.parse::<i32>().ok()) else {
                continue;
            };
            let cmd = std::fs::read(e.path().join("cmdline")).unwrap_or_default();
            if String::from_utf8_lossy(&cmd).contains("keep-pipes")
                && std::fs::read_link(e.path().join("fd/2")).is_ok_and(|to| to == log)
            {
                return pid;
            }
        }
        assert!(Instant::now() < deadline, "no output keeper");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn signal(pid: i32, sig: nix::sys::signal::Signal) {
    nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), sig).unwrap();
}

async fn until_file(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "{} never appeared",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn wait_for(flag: &Path) -> String {
    format!("while [ ! -e {} ]; do sleep 0.02; done", flag.display())
}

const FIVE: &str = "line1\nline2\nline3\nline4\nline5\n";

/// The defect: each of these opens what fd 1 or 2 names afresh, with truncation. As a file that kept
/// only the first line.
#[tokio::test]
async fn reopening_stdout_or_stderr_erases_nothing() {
    let execd = Execd::start(&[], &[]);
    let a = SocketAddr::V4(execd.addr);
    for (id, to) in [
        ("dev-stderr", "> /dev/stderr"),
        ("dev-stdout", "> /dev/stdout"),
        ("proc-fd-1", "> /proc/self/fd/1"),
        ("proc-fd-2", "> /proc/self/fd/2"),
        ("append", ">> /dev/stderr"),
        ("read-write", "1<> /proc/self/fd/2"),
        ("tee", "| tee /dev/stderr >/dev/null"),
    ] {
        let script = format!("for i in 1 2 3 4 5; do echo line$i {to}; sleep 0.05; done");
        assert_eq!(run(a, id, &script).await, FIVE, "{to}");
    }
    let tty = run(a, "tty", "test -t 1 || test -t 2 || echo no-tty").await;
    assert_eq!(tty, "no-tty\n");
}

/// A truncation after more than 1 MiB: everything before it and after it is there.
#[tokio::test]
async fn a_truncation_after_a_megabyte_loses_nothing() {
    let execd = Execd::start(&[], &[]);
    let a = SocketAddr::V4(execd.addr);
    let out = run(
        a,
        "big",
        "head -c 2000000 /dev/zero | tr '\\0' a; sleep 0.2; echo mid > /dev/stdout; \
         head -c 2000000 /dev/zero | tr '\\0' b",
    )
    .await;
    assert_eq!(out.len(), 4_000_004);
    assert!(out[..2_000_000].bytes().all(|b| b == b'a'));
    assert_eq!(&out[2_000_000..2_000_004], "mid\n");
    assert!(out[2_000_004..].bytes().all(|b| b == b'b'));
}

/// The command's user can reopen its own pipes (the files were `0600` and execd's: `EACCES`).
#[tokio::test]
async fn a_run_as_job_reopens_its_stderr() {
    let execd = Execd::start_as_root(&[("EXECD_RUN_AS", "65534:65534")], &[]);
    let a = SocketAddr::V4(execd.addr);
    // The sleep orders the two streams for the reader: between them the interleave is approximate.
    let out = run(
        a,
        "as",
        "id -u; echo two > /dev/stderr; sleep 0.2; echo three > /proc/self/fd/1",
    )
    .await;
    assert_eq!(out, "65534\ntwo\nthree\n");
}

/// A job that writes more than a pipe holds and ends while no execd runs: the keeper takes it all,
/// and the next execd serves it.
#[tokio::test]
async fn a_job_that_ends_while_execd_is_down_keeps_everything_it_wrote() {
    let state = tempfile::tempdir().unwrap();
    let ledger = state.path().join("ledger");
    let (go, done) = (state.path().join("go"), state.path().join("done"));
    let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    start(
        a1,
        "w",
        &format!(
            "echo before; {}; head -c 1048576 /dev/zero | tr '\\0' x; echo err > /dev/stderr; touch {}",
            wait_for(&go),
            done.display()
        ),
    )
    .await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    std::fs::write(&go, b"").unwrap();
    until_file(&done).await;

    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    let r = ended(a2, "w").await;
    assert!(!lost(a2, "w").await, "{r}");
    let out = output(a2, "w").await;
    // `err` is the other stream: where it falls among the last `x`s is not said.
    assert_eq!(out.len(), 7 + 1_048_576 + 4);
    assert!(out.starts_with(b"before\n"));
    assert!(out.windows(4).any(|w| w == b"err\n"));
    assert_eq!(out.iter().filter(|&&b| b == b'x').count(), 1_048_576);
}

/// The end is recorded only once the keeper has written the last byte: a job killed while its bytes
/// are still in the pipe (the keeper stopped) is not ended until they are in the spool.
#[tokio::test]
async fn a_kill_with_bytes_in_the_pipe_ends_after_they_are_kept() {
    let dir = tempfile::tempdir().unwrap();
    let (go, wrote) = (dir.path().join("go"), dir.path().join("wrote"));
    let execd = Execd::start(&[], &[]);
    let a = SocketAddr::V4(execd.addr);
    start(
        a,
        "k",
        &format!(
            "echo first; {}; echo in-the-pipe; echo too >&2; touch {}; exec sleep 300",
            wait_for(&go),
            wrote.display()
        ),
    )
    .await;
    let keeper = keeper_of(&execd);
    let deadline = Instant::now() + Duration::from_secs(10);
    while output(a, "k").await != b"first\n" {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    signal(keeper, nix::sys::signal::Signal::SIGSTOP);
    std::fs::write(&go, b"").unwrap();
    until_file(&wrote).await;
    let kill = tokio::spawn(async move {
        job(a, json!({"op":"kill","scope":"s","ids":["k"],"grace_ms":0})).await
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let held = row(a, "k").await;
    signal(keeper, nix::sys::signal::Signal::SIGCONT);
    assert_ne!(held["state"], "ended", "ended with bytes not yet kept");
    kill.await.unwrap();
    let r = ended(a, "k").await;
    assert!(!lost(a, "k").await, "{r}");
    assert_eq!(output(a, "k").await, b"first\nin-the-pipe\ntoo\n");
}

/// A process that left the job and holds its pipes does not keep the job running, and what it writes
/// afterwards does not kill it.
#[tokio::test]
async fn a_stray_holding_the_pipes_does_not_hold_the_job() {
    let dir = tempfile::tempdir().unwrap();
    let alive = dir.path().join("alive");
    let execd = Execd::start_unfenced(&[], &[]);
    let a = SocketAddr::V4(execd.addr);
    let script = format!(
        "setsid env -i /bin/sh -c '/bin/sleep 8; echo late; /bin/touch {}' & echo shell",
        alive.display()
    );
    let out = run(a, "stray", &script).await;
    assert_eq!(out, "shell\n");
    assert!(!alive.exists(), "the job ended only after the stray wrote");
    // Read and dropped, not `SIGPIPE`.
    until_file(&alive).await;
}

/// The keeper is no child of execd's: a child that never exits would hide the end of every job from
/// the child list.
#[tokio::test]
async fn the_keeper_is_not_execds_child() {
    let execd = Execd::start(&[], &[]);
    let status = std::fs::read_to_string(format!("/proc/{}/status", keeper_of(&execd))).unwrap();
    let parent = format!("PPid:\t{}", execd.pid());
    assert!(!status.lines().any(|l| l == parent), "{status}");
}

/// The keeper dies: the job's next write is `SIGPIPE`, and the job says its output is not whole. The
/// next job has a new keeper.
#[tokio::test]
async fn a_killed_keeper_is_said_on_the_job() {
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    let execd = Execd::start(&[], &[]);
    let a = SocketAddr::V4(execd.addr);
    start(
        a,
        "v",
        &format!("{}; echo lost; sleep 0.2; echo again", wait_for(&go)),
    )
    .await;
    signal(keeper_of(&execd), nix::sys::signal::Signal::SIGKILL);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !execd.log().contains("its keeper ended") {
        assert!(Instant::now() < deadline, "the loss was never said");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    std::fs::write(&go, b"").unwrap();
    let r = ended(a, "v").await;
    assert_eq!(r["signal"], json!(13), "{r}");
    assert!(lost(a, "v").await, "{r}");
    assert_eq!(run(a, "next", "echo ok").await, "ok\n");
}

/// The keeper dies while no execd runs: the next execd says so.
#[tokio::test]
async fn a_keeper_killed_while_execd_is_down_is_said_at_the_restart() {
    let state = tempfile::tempdir().unwrap();
    let ledger = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    start(a1, "w", "exec sleep 300").await;
    let keeper = keeper_of(&first);
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    signal(keeper, nix::sys::signal::Signal::SIGKILL);
    std::thread::sleep(Duration::from_millis(100));
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    job(
        a2,
        json!({"op":"kill","scope":"s","ids":["w"],"grace_ms":0}),
    )
    .await;
    ended(a2, "w").await;
    assert!(lost(a2, "w").await);
}

/// A tmpfs, unmounted on drop.
struct Disk(tempfile::TempDir);

impl Disk {
    fn mount(kib: u32) -> Self {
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
            "this test needs a tmpfs mount: root or passwordless `sudo -n`"
        );
        Self(dir)
    }

    fn fill(&self) -> std::path::PathBuf {
        use std::io::Write as _;
        let path = self.0.path().join("fill");
        let mut f = std::fs::File::create(&path).unwrap();
        while f.write_all(&[0u8; 4096]).is_ok() {}
        path
    }
}

impl Drop for Disk {
    fn drop(&mut self) {
        let _ = Command::new("sudo")
            .args(["-n", "umount", "-l"])
            .arg(self.0.path())
            .status();
    }
}

/// A full disk holds the job, loses nothing, and lets it go on once there is room.
#[tokio::test]
async fn a_full_disk_holds_the_job_until_there_is_room() {
    let disk = Disk::mount(8 * 1024);
    let flags = tempfile::tempdir().unwrap();
    let go = flags.path().join("go");
    let execd = Execd::start(&[("EXECD_JOBS_DIR", disk.0.path().to_str().unwrap())], &[]);
    let a = SocketAddr::V4(execd.addr);
    start(
        a,
        "f",
        &format!(
            "{}; head -c 1048576 /dev/zero | tr '\\0' y; echo end",
            wait_for(&go)
        ),
    )
    .await;
    let fill = disk.fill();
    std::fs::write(&go, b"").unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(row(a, "f").await["state"], "running");
    std::fs::remove_file(fill).unwrap();
    let r = ended(a, "f").await;
    assert_eq!(r["code"], json!(0), "{r}");
    assert!(!lost(a, "f").await, "{r}");
    let out = output(a, "f").await;
    assert_eq!(out.len(), 1_048_576 + 4);
    assert!(out.ends_with(b"yend\n"));
}

/// A job that ends while the disk takes nothing: after a bound its end is recorded, and says its
/// output is not whole.
#[tokio::test]
async fn a_job_that_ends_on_a_full_disk_says_what_is_lost() {
    let disk = Disk::mount(8 * 1024);
    let flags = tempfile::tempdir().unwrap();
    let go = flags.path().join("go");
    let execd = Execd::start(&[("EXECD_JOBS_DIR", disk.0.path().to_str().unwrap())], &[]);
    let a = SocketAddr::V4(execd.addr);
    start(a, "f", &format!("{}; echo unsaved", wait_for(&go))).await;
    let _fill = disk.fill();
    std::fs::write(&go, b"").unwrap();
    let r = ended(a, "f").await;
    assert!(lost(a, "f").await, "{r}");
    assert!(execd.log().contains("output is lost"), "{}", execd.log());
}
