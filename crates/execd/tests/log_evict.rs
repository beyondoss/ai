//! A program that writes past its share: the one log's oldest segments are deleted as it goes. Here that
//! delete is refused, held, or is where a process dies, through the real binary and its output keeper.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::http::{post, send};
use support::points::Points;

/// Each half of what the program writes, in lines of 8 bytes: four segments.
const HALF: u64 = 1 << 20;
/// What the job may keep. A segment is 256 KiB, so what is kept is two segments at most.
const SHARE: &str = "65536";
const SEGMENTS: usize = 2;
const EIO: i32 = 5;

struct Dirs {
    tmp: tempfile::TempDir,
}

impl Dirs {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        for f in ["go", "end"] {
            nix::unistd::mkfifo(&tmp.path().join(f), nix::sys::stat::Mode::S_IRWXU).unwrap();
        }
        std::fs::create_dir(tmp.path().join("jobs")).unwrap();
        Self { tmp }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.tmp.path().join(name)
    }

    fn execd(&self, share: &str, points: &Points) -> Execd {
        Execd::start(
            &[
                ("EXECD_STATE_DIR", self.path("state").to_str().unwrap()),
                ("EXECD_JOBS_DIR", self.path("jobs").to_str().unwrap()),
                ("EXECD_JOBS_RUNNING_BYTES", share),
            ],
            &[points.env()],
        )
    }

    /// Half, a wait for `go`, half, `done`, a wait for `end`.
    fn script(&self) -> String {
        format!(
            "seq -f %07.0f 1 {a}; read _ < {go}; seq -f %07.0f {b} {c}; : > {done}; read _ < {end}",
            a = HALF / 8,
            b = HALF / 8 + 1,
            c = HALF / 4,
            go = self.path("go").display(),
            done = self.path("done").display(),
            end = self.path("end").display(),
        )
    }

    fn go(&self) {
        std::fs::write(self.path("go"), "\n").unwrap();
    }

    /// The segments of every job's log.
    fn segments(&self) -> Vec<String> {
        fn under(dir: &Path, in_log: bool, out: &mut Vec<String>) {
            for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                if e.file_type().is_ok_and(|t| t.is_dir()) {
                    under(&e.path(), e.file_name() == "log", out);
                } else if in_log {
                    out.push(e.file_name().to_string_lossy().into_owned());
                }
            }
        }
        let mut out = Vec::new();
        under(&self.path("jobs"), false, &mut out);
        out.sort();
        out
    }
}

impl Dirs {
    /// What the logs take on disk, to say it.
    fn bytes(&self) -> u64 {
        fn under(dir: &Path, in_log: bool) -> u64 {
            let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
            entries
                .map(|e| match e.metadata() {
                    Ok(m) if m.is_dir() => under(&e.path(), e.file_name() == "log"),
                    Ok(m) if in_log => m.len(),
                    _ => 0,
                })
                .sum()
        }
        under(&self.path("jobs"), false)
    }

    /// Wait for the log to be back in its bound.
    async fn bounded(&self) {
        let began = Instant::now();
        while self.segments().len() > SEGMENTS {
            assert!(
                began.elapsed() < Duration::from_secs(20),
                "over its bound of {SEGMENTS} segments: {} segments, {} bytes on disk",
                self.segments().len(),
                self.bytes()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        eprintln!(
            "in bound: {} segments, {} bytes",
            self.segments().len(),
            self.bytes()
        );
    }
}

async fn until(what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !ok() {
        assert!(Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn start(a: SocketAddr, id: &str, script: &str) {
    let job = json!({ "op": "start", "scope": "s", "id": id, "hold": false });
    start_as(a, script, job).await;
}

async fn start_as(a: SocketAddr, script: &str, job: Value) {
    let body = json!({ "command": "sh", "args": ["-c", script], "job": job });
    let began = Instant::now();
    let r = post(a, &[], &body).await;
    eprintln!("start answered {} after {:?}", r.status, began.elapsed());
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
}

/// What `offset=from` of the job's output answers: where it starts, and its bytes.
async fn output(a: SocketAddr, from: u64) -> (u64, Vec<u8>) {
    let path = format!("/v1/jobs/j/output?scope=s&offset={from}&max=4194304");
    let r = tokio::time::timeout(Duration::from_secs(10), send(a, "GET", &path, &[], b""))
        .await
        .expect("a read is answered");
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    let v: Value = r.json();
    let data = base64::engine::general_purpose::STANDARD
        .decode(v["data"].as_str().unwrap())
        .unwrap();
    (v["offset"].as_u64().unwrap(), data)
}

/// Read to `end`: every byte from the one gap at the start on is the program's, at its offset.
/// Where the output then starts.
async fn exact(a: SocketAddr, end: u64) -> u64 {
    let line = |at: u64| format!("{:07}\n", at / 8 + 1).into_bytes()[(at % 8) as usize];
    let (start, mut data) = output(a, 0).await;
    let mut at = start;
    loop {
        for (i, b) in data.iter().enumerate() {
            assert_eq!(*b, line(at + i as u64), "the byte at {}", at + i as u64);
        }
        at += data.len() as u64;
        if at >= end {
            break;
        }
        let (from, more) = output(a, at).await;
        assert_eq!(from, at, "a second gap");
        assert!(!more.is_empty(), "nothing at {at}, before the end {end}");
        data = more;
    }
    assert_eq!(at, end);
    start
}

async fn written(a: SocketAddr, end: u64) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let body = json!({ "command": "true", "job": { "op": "list", "scope": "s" } });
        let rows = post(a, &[], &body).await.json();
        let row = rows["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|j| j["id"] == "j")
            .unwrap()
            .clone();
        if row["outputEnd"].as_u64() >= Some(end) {
            return;
        }
        assert!(Instant::now() < deadline, "stopped at {row}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The job `j`, past its first half and waiting.
async fn started(dirs: &Dirs, points: &Points) -> (Execd, SocketAddr) {
    let e = dirs.execd(SHARE, points);
    let a = SocketAddr::V4(e.addr);
    start(a, "j", &dirs.script()).await;
    written(a, HALF).await;
    until("the first half is retired", || {
        dirs.segments().len() <= SEGMENTS
    })
    .await;
    (e, a)
}

#[tokio::test]
async fn a_refused_delete_blocks_nothing_and_is_made_once_the_disk_lets_go() {
    let (dirs, points) = (Dirs::new(), Points::new());
    let (_e, a) = started(&dirs, &points).await;
    points.fail("log.unlink", EIO);
    dirs.go();
    until("the program writes on", || dirs.path("done").exists()).await;
    written(a, 2 * HALF).await;
    assert!(dirs.segments().len() > SEGMENTS, "nothing was refused");
    exact(a, 2 * HALF).await;

    // The disk lets go while the program writes nothing.
    points.pass_new("log.unlink");
    dirs.bounded().await;
    exact(a, 2 * HALF).await;
}

#[tokio::test]
async fn deletes_that_never_work_lose_nothing_and_a_restart_counts_each_byte_once() {
    let (dirs, points) = (Dirs::new(), Points::new());
    let (mut e, a) = started(&dirs, &points).await;
    points.fail("log.unlink", EIO);
    dirs.go();
    until("the program writes on", || dirs.path("done").exists()).await;
    written(a, 2 * HALF).await;
    let from = exact(a, 2 * HALF).await;
    let kept = dirs.segments();

    // A delete that never works is asked ever more seldom, not twenty times a second.
    let before = points.count("log.unlink");
    tokio::time::sleep(Duration::from_secs(3)).await;
    let tries = points.count("log.unlink") - before;
    assert!(tries <= 8, "{tries} tries in 3 s of a quiet program");

    e.child.kill().unwrap();
    e.child.wait().unwrap();
    let e = dirs.execd(SHARE, &points);
    let a = SocketAddr::V4(e.addr);
    written(a, 2 * HALF).await;
    assert_eq!(exact(a, 2 * HALF).await, from);
    assert_eq!(dirs.segments(), kept);
    points.pass_new("log.unlink");
    dirs.bounded().await;
    exact(a, 2 * HALF).await;
}

/// A delete that hangs holds the keeper's one thread, as a write that hangs does: the program waits with it.
/// What execd answers meanwhile is right.
#[tokio::test]
async fn a_held_delete_leaves_reads_right_and_is_over_once_it_returns() {
    let (dirs, points) = (Dirs::new(), Points::new());
    let (_e, a) = started(&dirs, &points).await;
    points.hold("log.unlink");
    dirs.go();
    until("the delete is held", || points.held("log.unlink") == 1).await;
    let (start, data) = output(a, 0).await;
    exact(a, start + data.len() as u64).await;

    points.release("log.unlink");
    until("the program writes on", || dirs.path("done").exists()).await;
    written(a, 2 * HALF).await;
    dirs.bounded().await;
    exact(a, 2 * HALF).await;
}

#[tokio::test]
async fn execd_killed_at_a_delete_leaves_no_segment_behind() {
    let (dirs, points) = (Dirs::new(), Points::new());
    let (mut e, _) = started(&dirs, &points).await;
    points.hold("log.unlink");
    dirs.go();
    until("the delete is held", || points.held("log.unlink") == 1).await;
    e.child.kill().unwrap();
    e.child.wait().unwrap();
    let e = dirs.execd(SHARE, &points);
    let a = SocketAddr::V4(e.addr);
    points.release("log.unlink");
    until("the program writes on", || dirs.path("done").exists()).await;
    written(a, 2 * HALF).await;
    dirs.bounded().await;
    exact(a, 2 * HALF).await;
}

#[tokio::test]
async fn a_keeper_that_dies_at_a_delete_leaves_output_that_reads_exactly() {
    let (dirs, points) = (Dirs::new(), Points::new());
    let (mut e, a) = started(&dirs, &points).await;
    let before = points.count("log.unlink");
    points.die("log.unlink");
    dirs.go();
    points.reached("log.unlink", before + 1).await;
    points.pass_new("log.unlink");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (start, data) = output(a, 0).await;
    let end = start + data.len() as u64;
    assert!(end > HALF, "the output ends at {end}");
    exact(a, end).await;
    let kept = dirs.segments();
    assert!(kept.len() <= SEGMENTS + 1, "{kept:?}");

    e.child.kill().unwrap();
    e.child.wait().unwrap();
    let e = dirs.execd(SHARE, &points);
    let a = SocketAddr::V4(e.addr);
    exact(a, end).await;
}

/// The keeper has one thread, so a new limit that hangs holds it. The next start is refused in a bounded time,
/// however many jobs run, and never runs, and what execd answers meanwhile is right.
#[tokio::test]
async fn a_held_new_limit_leaves_reads_right_and_shrinks_once_it_returns() {
    let (dirs, points) = (Dirs::new(), Points::new());
    // Four jobs may keep all that `j` wrote; a fifth takes a segment of it.
    let e = dirs.execd("3670016", &points);
    let a = SocketAddr::V4(e.addr);
    start(a, "j", &dirs.script()).await;
    written(a, HALF).await;
    for id in ["quiet1", "quiet2", "quiet3"] {
        start(a, id, "exec sleep 300").await;
    }
    assert_eq!(exact(a, HALF).await, 0);
    let before = dirs.segments().len();

    points.hold("log.limit");
    let ran = dirs.path("ran");
    let script = format!(": > {}", ran.display());
    let body = json!({ "command": "sh", "args": ["-c", script],
        "job": { "op": "start", "scope": "s", "id": "other", "hold": false } });
    let other = tokio::spawn(async move {
        let r = post(a, &[], &body).await;
        (r.status, String::from_utf8_lossy(&r.body).into_owned())
    });
    until("the new limit is held", || points.held("log.limit") == 1).await;
    assert_eq!(exact(a, HALF).await, 0);

    // Answered while the disk still holds: refused, for the keeper cannot start it.
    let held = tokio::time::timeout(Duration::from_secs(20), other).await;
    assert_eq!(points.held("log.limit"), 1);
    let (status, why) = held.expect("the start is answered").unwrap();
    assert_ne!(status, 200, "{why}");

    points.release("log.limit");
    until("the log shrinks", || dirs.segments().len() < before).await;
    assert!(exact(a, HALF).await > 0);
    // The keeper has read the refused start by now, and a new one runs.
    start(a, "third", "exec true").await;
    assert!(!dirs.path("ran").exists(), "the refused start ran");
}

/// A terminal's log is written by a keeper of its own, which owes a refused delete the same way.
#[tokio::test]
async fn a_terminals_refused_delete_is_made_once_the_disk_lets_go() {
    let (dirs, points) = (Dirs::new(), Points::new());
    let e = dirs.execd(SHARE, &points);
    let a = SocketAddr::V4(e.addr);
    let job = json!({ "op": "start", "scope": "s", "id": "j", "hold": false, "pty": { "cols": 80, "rows": 24 } });
    // Lines end as the program wrote them.
    start_as(a, &format!("stty -onlcr; {}", dirs.script()), job).await;
    written(a, HALF).await;
    until("the first half is retired", || {
        dirs.segments().len() <= SEGMENTS
    })
    .await;

    points.fail("log.unlink", EIO);
    dirs.go();
    until("the program writes on", || dirs.path("done").exists()).await;
    written(a, 2 * HALF).await;
    assert!(dirs.segments().len() > SEGMENTS, "nothing was refused");

    points.pass_new("log.unlink");
    dirs.bounded().await;
}

/// The look at a job's spool after a restart is refused: that is not the spool being gone. It is kept, and
/// its output reads as before.
#[tokio::test]
async fn a_spool_that_cannot_be_looked_at_after_a_restart_is_kept() {
    let (dirs, points) = (Dirs::new(), Points::new());
    let (mut e, a) = started(&dirs, &points).await;
    let from = exact(a, HALF).await;
    let kept = dirs.segments();

    e.child.kill().unwrap();
    e.child.wait().unwrap();
    points.fail("spool.open", EIO);
    let e = dirs.execd(SHARE, &points);
    let a = SocketAddr::V4(e.addr);
    points.reached("spool.open", 1).await;
    written(a, HALF).await;
    assert_eq!(exact(a, HALF).await, from);
    assert_eq!(dirs.segments(), kept);
}

/// The processes whose command line has `arg` as one of its words.
fn running(arg: &str) -> usize {
    std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter(|p| {
            std::fs::read(p.path().join("cmdline"))
                .is_ok_and(|line| line.split(|&b| b == 0).any(|w| w == arg.as_bytes()))
        })
        .count()
}

/// The spawn itself hangs, as an exec from a hung disk does, past the time execd waits: the start is refused,
/// and the program that then starts is killed, for nobody owns it.
#[tokio::test]
async fn a_program_that_starts_after_its_start_was_refused_is_killed() {
    let (dirs, points) = (Dirs::new(), Points::new());
    let e = dirs.execd(SHARE, &points);
    let a = SocketAddr::V4(e.addr);
    // Long enough to outlive the test, and no other process's.
    let arg = format!("600.{}", std::process::id());

    points.hold("keeper.exec");
    let body = json!({ "command": "sleep", "args": [arg],
        "job": { "op": "start", "scope": "s", "id": "late", "hold": false } });
    let r = tokio::time::timeout(Duration::from_secs(20), post(a, &[], &body))
        .await
        .expect("the start is answered");
    assert_ne!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(points.held("keeper.exec"), 1);

    points.release("keeper.exec");
    // The keeper has one thread: once it has started another, it is done with the late one.
    start(a, "next", "exec true").await;
    until("the late program is gone", || running(&arg) == 0).await;
}
