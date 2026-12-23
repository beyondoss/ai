//! A job's stdout and stderr are pipes a keeper copies into the spool (`src/pipes.rs`): nothing the
//! job does to what fd 1 and 2 name can erase its output, and it survives execd being away. Driven
//! through the real binary.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;
use support::Disk;

use std::net::SocketAddr;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::http::{post, send};
use support::points::Points;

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

/// Whether the job says more output existed than can be read: main's gap at the end (`lost`).
async fn lost(addr: SocketAddr, id: &str) -> bool {
    let held = output(addr, id).await.len() as u64;
    row(addr, id).await["outputEnd"].as_u64().unwrap() > held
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

/// The keeper of an execd that runs as root: found and looked at through `sudo`.
fn sudo(script: &str) -> String {
    let out = Command::new("sudo")
        .args(["-n", "sh", "-c", script])
        .output()
        .unwrap();
    String::from_utf8(out.stdout).unwrap()
}

/// The keeper holds nothing of a job once it is over and no process holds its pipes: the job that
/// ended before its pipes read end of file, and the one whose stray held them past its end.
#[tokio::test]
async fn the_keeper_holds_nothing_of_jobs_that_are_over() {
    let execd = Execd::start_unfenced(&[], &[]);
    let a = SocketAddr::V4(execd.addr);
    run(a, "warm", "echo warm").await;
    let log = execd.dir.path().join("execd.log");
    let keeper = sudo(&format!(
        "for p in /proc/[0-9]*; do grep -qa keep-pipes $p/cmdline 2>/dev/null && \
         [ \"$(readlink $p/fd/2)\" = '{}' ] && echo ${{p#/proc/}}; done",
        log.display()
    ));
    let keeper = keeper.trim();
    assert!(!keeper.is_empty(), "no output keeper");
    let fds = || {
        sudo(&format!("ls /proc/{keeper}/fd | wc -l"))
            .trim()
            .parse::<usize>()
            .unwrap()
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = fds();
    for i in 0..300 {
        let script = if i % 6 == 0 {
            "setsid env -i /bin/sleep 2 & echo stray"
        } else {
            "echo x"
        };
        start(a, &format!("j{i}"), script).await;
    }
    for i in 0..300 {
        ended(a, &format!("j{i}")).await;
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    while fds() > before {
        assert!(
            Instant::now() < deadline,
            "the keeper holds {} descriptors, {before} before the jobs",
            fds()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// How long execd takes to answer its first request.
async fn answers(addr: SocketAddr) -> Duration {
    let t = Instant::now();
    assert_eq!(send(addr, "GET", "/livez", &[], b"").await.status, 200);
    t.elapsed()
}

/// A restart on a full disk does not wait for the disk: it answers at once, with several jobs' output
/// waiting, and they finish whole once there is room.
#[tokio::test]
async fn a_restart_on_a_full_disk_answers_at_once_and_loses_nothing() {
    let disk = Disk::mount(16 * 1024);
    let state = tempfile::tempdir().unwrap();
    let ledger = state.path().join("ledger");
    let go = state.path().join("go");
    let settings = [
        ("EXECD_JOBS_DIR", disk.0.path().to_str().unwrap()),
        ("EXECD_STATE_DIR", ledger.to_str().unwrap()),
    ];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    for i in 0..4 {
        start(
            a1,
            &format!("f{i}"),
            &format!(
                "{}; head -c 262144 /dev/zero | tr '\\0' y; echo end; exec sleep 300",
                wait_for(&go)
            ),
        )
        .await;
    }
    let fill = disk.fill();
    std::fs::write(&go, b"").unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();

    let t = Instant::now();
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    answers(a2).await;
    assert!(
        t.elapsed() < Duration::from_secs(2),
        "startup took {:?}",
        t.elapsed()
    );
    std::fs::remove_file(fill).unwrap();
    for i in 0..4 {
        let id = format!("f{i}");
        let deadline = Instant::now() + Duration::from_secs(10);
        while row(a2, &id).await["outputEnd"].as_u64().unwrap() < 262_148 {
            assert!(
                Instant::now() < deadline,
                "{id}: {}\n{}",
                row(a2, &id).await,
                second.log()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(output(a2, &id).await.ends_with(b"yend\n"), "{id}");
        assert!(!lost(a2, &id).await, "{id}");
    }
}

/// A keeper that does not run (stopped) costs a restart one bound, not one a job, and loses nothing.
#[tokio::test]
async fn a_restart_with_a_stopped_keeper_is_bounded_and_loses_nothing() {
    let state = tempfile::tempdir().unwrap();
    let ledger = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    for i in 0..6 {
        start(a1, &format!("s{i}"), "echo one; exec sleep 300").await;
    }
    let keeper = keeper_of(&first);
    tokio::time::sleep(Duration::from_millis(300)).await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    signal(keeper, nix::sys::signal::Signal::SIGSTOP);
    let t = Instant::now();
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    let answered = tokio::time::timeout(Duration::from_secs(20), answers(a2)).await;
    let took = t.elapsed();
    signal(keeper, nix::sys::signal::Signal::SIGCONT);
    assert!(
        answered.is_ok() && took < Duration::from_secs(3),
        "startup took {took:?}"
    );
    for i in 0..6 {
        let id = format!("s{i}");
        job(
            a2,
            json!({"op":"kill","scope":"s","ids":[id.as_str()],"grace_ms":0}),
        )
        .await;
        ended(a2, &id).await;
        assert_eq!(output(a2, &id).await, b"one\n", "{id}");
        assert!(!lost(a2, &id).await, "{id}");
    }
}

/// The start of a replacement keeper holds up neither the server nor another caller.
#[tokio::test]
async fn a_slow_keeper_start_does_not_stall_the_server() {
    let points = Points::new();
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    run(a, "warm", "echo warm").await;
    signal(keeper_of(&execd), nix::sys::signal::Signal::SIGKILL);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !execd.log().contains("the output keeper ended") {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    points.hold("keeper.start");
    let starts: Vec<_> = (0..3)
        .map(|i| tokio::spawn(async move { run(a, &format!("n{i}"), "echo ok").await }))
        .collect();
    points.reached("keeper.start", 1).await;
    let listed = tokio::time::timeout(Duration::from_secs(1), row(a, "warm")).await;
    points.release("keeper.start");
    assert!(listed.is_ok(), "the server stalled behind a keeper's start");
    for s in starts {
        assert_eq!(s.await.unwrap(), "ok\n");
    }
}

/// A log line nobody reads costs the keeper nothing: execd's stderr is a pipe whose reader is gone,
/// and the keeper logs (a full disk).
#[tokio::test]
async fn a_keeper_whose_log_has_no_reader_lives() {
    let disk = Disk::mount(8 * 1024);
    let flags = tempfile::tempdir().unwrap();
    let go = flags.path().join("go");
    let mut child = Command::new(support::BIN)
        .env("EXECD_LISTEN", beyond_test_support::ports::CHILD_LISTEN)
        .env("EXECD_ROOT", flags.path())
        .env("EXECD_JOBS_DIR", disk.0.path())
        .env_remove("EXECD_BEARER")
        .env_remove("EXECD_BEARER_FILE")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let _watchdog = support::Watchdog::new(&child.id().to_string(), false);
    let deadline = Instant::now() + Duration::from_secs(20);
    let a = loop {
        if let Some(a) = beyond_test_support::ports::listening_on(child.id()).first() {
            break SocketAddr::V4(*a);
        }
        assert!(Instant::now() < deadline, "execd never listened");
        std::thread::sleep(Duration::from_millis(20));
    };
    drop(child.stderr.take());
    start(
        a,
        "f",
        &format!("{}; echo one; sleep 1; echo two", wait_for(&go)),
    )
    .await;
    let fill = disk.fill();
    std::fs::write(&go, b"").unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    std::fs::remove_file(fill).unwrap();
    let r = ended(a, "f").await;
    let out = output(a, "f").await;
    child.kill().unwrap();
    child.wait().unwrap();
    assert_eq!(r["code"], json!(0), "{r}");
    assert_eq!(out, b"one\ntwo\n");
}

/// The keeper is in a session of its own: a supervisor that signals execd's process group does not
/// take every job's output with it.
#[tokio::test]
async fn a_signal_to_execds_process_group_spares_the_keeper() {
    let state = tempfile::tempdir().unwrap();
    let ledger = state.path().join("ledger");
    let go = state.path().join("go");
    let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
    let mut first = Execd::start_launched_with("exec setsid \"$0\"", &settings);
    let a1 = SocketAddr::V4(first.addr);
    start(a1, "g", &format!("echo one; {}; echo two", wait_for(&go))).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    nix::sys::signal::killpg(
        nix::unistd::Pid::from_raw(i32::try_from(first.child.id()).unwrap()),
        nix::sys::signal::Signal::SIGKILL,
    )
    .unwrap();
    first.child.wait().unwrap();
    std::fs::write(&go, b"").unwrap();
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    ended(a2, "g").await;
    assert_eq!(output(a2, "g").await, b"one\ntwo\n");
    assert!(!lost(a2, "g").await);
}

/// A keeper that cannot take a job's descriptors (its limit) fails the start: the job never runs with
/// no reader for its output.
#[tokio::test]
async fn a_keeper_at_its_descriptor_limit_fails_the_start() {
    let execd = Execd::start(&[], &[]);
    let a = SocketAddr::V4(execd.addr);
    run(a, "warm", "echo warm").await;
    let keeper = keeper_of(&execd);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let open: std::collections::BTreeSet<u64> = std::fs::read_dir(format!("/proc/{keeper}/fd"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_str().unwrap().parse().unwrap())
        .collect();
    // Two free, of the five a job needs. A runner's own descriptors, inherited, leave gaps: count what is free.
    let two_free = (0..).filter(|n| !open.contains(n)).nth(1).unwrap() + 1;
    let limit = |n: u64| {
        rustix::process::prlimit(
            rustix::process::Pid::from_raw(keeper),
            rustix::process::Resource::Nofile,
            rustix::process::Rlimit {
                current: Some(n),
                maximum: Some(1024),
            },
        )
        .unwrap();
    };
    limit(two_free);
    let body = json!({
        "command": "sh", "args": ["-c", "echo x"],
        "job": { "op": "start", "scope": "s", "id": "full", "hold": false },
    });
    let answer = post(a, &[], &body).await;
    limit(1024);
    assert_eq!(
        answer.status,
        500,
        "{}",
        String::from_utf8_lossy(&answer.body)
    );
    assert_eq!(row(a, "full").await, Value::Null);
    assert_eq!(run(a, "after", "echo ok").await, "ok\n");
}

/// The keeper died and the job ended while no execd ran: the next one tells the end only with the loss in
/// the output. Red under `mut_end_told_before_loss` (ended while the last read is held).
#[tokio::test]
async fn an_end_found_with_a_lost_keeper_is_told_only_with_the_loss() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = dir.path().join("ledger");
    let go = dir.path().join("go");
    let shell = dir.path().join("shell");
    let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    start(
        a1,
        "w",
        &format!(
            "echo $$ > {}; echo first; {}; echo again",
            shell.display(),
            wait_for(&go)
        ),
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while output(a1, "w").await != b"first\n" {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let pid: i32 = std::fs::read_to_string(&shell)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let keeper = keeper_of(&first);
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    signal(keeper, nix::sys::signal::Signal::SIGKILL);
    std::fs::write(&go, b"").unwrap();
    let group = nix::unistd::Pid::from_raw(pid);
    while nix::sys::signal::killpg(group, None).is_ok() {
        assert!(Instant::now() < deadline, "the job never ended");
        std::thread::sleep(Duration::from_millis(10));
    }
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    ended(a2, "w").await;
    assert!(lost(a2, "w").await);
}

/// The keeper's verdict on a really full disk is a name, which takes no block: where the output ended, so
/// that a reader of the log gives the kept bytes and then a gap of exactly the rest.
#[tokio::test]
async fn a_lost_end_on_a_full_disk_is_told_to_the_byte() {
    use execd::log::read::{Item, Reader};
    let disk = Disk::mount(8 * 1024);
    let flags = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let go = flags.path().join("go");
    let execd = Execd::start(
        &[
            ("EXECD_JOBS_DIR", disk.0.path().to_str().unwrap()),
            ("EXECD_STATE_DIR", state.path().to_str().unwrap()),
        ],
        &[],
    );
    let a = SocketAddr::V4(execd.addr);
    let script = format!(
        "head -c 1000 /dev/zero | tr '\\0' a; {}; head -c 30000 /dev/zero | tr '\\0' b",
        wait_for(&go)
    );
    start(a, "f", &script).await;
    // The first bytes are in the log before the disk is filled.
    let segment = || find(disk.0.path(), "seg.0000000000000000");
    let deadline = Instant::now() + Duration::from_secs(10);
    while segment().is_none_or(|p| std::fs::metadata(p).unwrap().len() < 1000) {
        assert!(Instant::now() < deadline, "nothing was written");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _fill = disk.fill();
    std::fs::write(&go, b"").unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let name = format!("lost.{:016x}", 31_000);
    let verdict = loop {
        if let Some(found) = find(disk.0.path(), &name) {
            break found;
        }
        assert!(Instant::now() < deadline, "no verdict {name}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let log_dir = verdict.parent().unwrap().join("log");
    let mut reader = Reader::new();
    let mut log = reader.open(&log_dir, || Ok(Some(31_000))).unwrap();
    let mut read = log.read(0);
    let (mut kept, mut gaps) = (Vec::new(), Vec::new());
    while let Some(item) = read.next().unwrap() {
        match item {
            Item::Data { bytes, .. } => kept.extend_from_slice(bytes),
            Item::Gap { from, to } => gaps.push((from, to)),
        }
    }
    assert_eq!((kept, gaps), (vec![b'a'; 1000], vec![(1000, 31_000)]));
}

/// The first entry named `name` under `dir`.
fn find(dir: &Path, name: &str) -> Option<std::path::PathBuf> {
    std::fs::read_dir(dir).ok()?.flatten().find_map(|e| {
        if e.file_name() == name {
            return Some(e.path());
        }
        e.file_type()
            .ok()?
            .is_dir()
            .then(|| find(&e.path(), name))?
    })
}

/// A gathered pipe is read again about 200 us later, not a millisecond: what `epoll_wait` rounds a wait up to.
/// Each record is one read, and says when. The limit is generous: the median gap of a flood of small writes is
/// some 200 us with the keeper's timer, and over 1 ms without.
#[tokio::test]
async fn a_gathered_pipe_is_read_again_within_a_fraction_of_a_millisecond() {
    use execd::log::read::{Item, Reader};
    let jobs = tempfile::tempdir().unwrap();
    let execd = Execd::start(&[("EXECD_JOBS_DIR", jobs.path().to_str().unwrap())], &[]);
    let a = SocketAddr::V4(execd.addr);
    let script = "i=0; while [ $i -lt 30000 ]; do echo a line of output; i=$((i+1)); done";
    start(a, "g", script).await;
    ended(a, "g").await;
    let log_dir = find(jobs.path(), "log").expect("a log");
    let mut reader = Reader::new();
    let mut log = reader.open(&log_dir, || Ok(None)).unwrap();
    let mut read = log.read(0);
    let mut times = Vec::new();
    while let Some(item) = read.next().unwrap() {
        if let Item::Data { time, .. } = item {
            times.push(time);
        }
    }
    let mut gaps: Vec<u64> = times.windows(2).map(|w| w[1] - w[0]).collect();
    assert!(gaps.len() > 50, "{} reads", times.len());
    gaps.sort_unstable();
    let median = gaps[gaps.len() / 2];
    assert!(median < 700, "reads {median} us apart");
}

/// The order of stdout and stderr, over 200 runs each. A write the keeper read before the program wrote to the
/// other stream keeps its place: so, with 10 ms between them (far more than the keeper takes to wake on a loaded
/// host), the order is the program's. Writes that reach both pipes between two of the keeper's reads have no
/// order it can know: the pipe written first is read first and whole. So with a few hundred microseconds or
/// nothing between, the second stdout write may join the first, ahead of the stderr one, and that is all: each
/// stream is in order, and what was written first is first.
#[tokio::test]
async fn stdout_and_stderr_keep_their_order_wherever_the_pipes_can_tell_it() {
    let execd = Execd::start(&[], &[]);
    let a = SocketAddr::V4(execd.addr);
    for (name, gap) in [
        ("apart", "sleep 0.01;"),
        ("close", "sleep 0.0003;"),
        ("none", ""),
    ] {
        let script = format!("printf AAA; {gap} printf BBB >&2; {gap} printf CCC");
        let mut joined = 0;
        for run in 0..200 {
            let id = format!("{name}{run}");
            start(a, &id, &script).await;
            ended(a, &id).await;
            let got = output(a, &id).await;
            if got == b"AAACCCBBB" && name != "apart" {
                joined += 1;
            } else {
                assert_eq!(got, b"AAABBBCCC", "{name}, run {run}");
            }
        }
        println!("{name}: {joined} of 200 runs read the two stdout writes together");
    }
}
