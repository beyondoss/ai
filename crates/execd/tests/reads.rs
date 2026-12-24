//! A read of output the disk never answers (`log.read`, held): what it holds, and what goes on. The places and
//! the threads are `src/reads.rs`.
//!
//! ```sh
//! cargo test -p beyond-execd --test reads
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::Execd;
use support::http::post;
use support::points::Points;
use support::rest::{Rest, assert_error};
use tokio::io::AsyncWriteExt as _;

/// More than a ring holds in memory, so that reading it from the start reads the disk, and little enough that it
/// is one read of it.
const ONE_CHUNK: &str = "seq 1 14000";

async fn job(a: SocketAddr, name: &str, script: &str) -> Value {
    let body = json!({ "command": "sh", "args": ["-c", script],
                       "job": { "op": "start", "scope": "s", "id": name, "name": name, "hold": false } });
    let r = post(a, &[], &body).await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    Value::Null
}

async fn state(a: SocketAddr, name: &str) -> String {
    let r = post(
        a,
        &[],
        &json!({ "command": "true", "job": { "op": "list", "scope": "s" } }),
    )
    .await;
    let rows = r.json()["jobs"].as_array().cloned().unwrap_or_default();
    rows.iter()
        .find(|j| j["id"] == name)
        .and_then(|j| j["state"].as_str())
        .unwrap_or_default()
        .to_owned()
}

async fn ended(a: SocketAddr, name: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while state(a, name).await != "ended" {
        assert!(Instant::now() < deadline, "{name} did not end");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn logs(name: &str) -> String {
    // Oldest first from the start of the ring: one read of the disk, and the rest is in memory.
    format!("/v1/logs?scope=s&job={name}&limit=100")
}

async fn held(points: &Points, n: usize) {
    points
        .until("the reads to be held", |p| p.held("log.read") == n)
        .await;
}

/// Start reading `name`'s output and hold the disk read it makes; every later read of the disk goes through.
/// `n`: the disk reads to hold. A running job's reader looks at its log before it reads, so both are held.
async fn hang(
    points: &Points,
    a: SocketAddr,
    name: &'static str,
    n: usize,
) -> tokio::task::JoinHandle<()> {
    // A running job's own follower reads its log too: once it has, only this read is left to arrive.
    tokio::time::sleep(Duration::from_millis(300)).await;
    points.hold("log.read");
    let read = tokio::spawn(async move {
        let _ = Rest::new(a, None).call("GET", &logs(name), &[], b"").await;
    });
    held(points, n).await;
    points.pass_new("log.read");
    read
}

/// With one job's read hung: another job's output is read, a command runs, a running job is stopped, and the
/// signal ends execd in its time.
async fn goes_on_and_ends(signal: nix::sys::signal::Signal) -> (Execd, i32) {
    let points = Points::new();
    let mut execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    let dir = tempfile::tempdir().unwrap();
    let pid_file = dir.path().join("pid");
    job(
        a,
        "hung",
        &format!(
            "{ONE_CHUNK}; echo $$ > {}; exec sleep 300",
            pid_file.display()
        ),
    )
    .await;
    job(a, "other", ONE_CHUNK).await;
    ended(a, "other").await;
    job(a, "sleeper", "exec sleep 300").await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while !pid_file.exists() || std::fs::read_to_string(&pid_file).unwrap().is_empty() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let hung: i32 = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let read = hang(&points, a, "hung", 2).await;
    let rest = Rest::new(a, None);
    let d = rest.call("GET", &logs("other"), &[], b"").await;
    assert_eq!(d.status, 200);
    let r = post(
        a,
        &[],
        &json!({ "command": "sh", "args": ["-c", "printf ok"] }),
    )
    .await;
    assert_eq!(r.status, 200);
    let stop =
        json!({ "command": "true", "job": { "op": "kill", "scope": "s", "ids": ["sleeper"] } });
    assert_eq!(post(a, &[], &stop).await.status, 200);
    ended(a, "sleeper").await;
    assert!(!read.is_finished(), "the held read answered");
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(i32::try_from(execd.child.id()).unwrap()),
        signal,
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while execd.child.try_wait().unwrap().is_none() {
        assert!(
            Instant::now() < deadline,
            "execd did not end with a read hung"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (execd, hung)
}

fn alive(pid: i32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .is_ok_and(|s| !s.rsplit(')').next().unwrap().trim_start().starts_with('Z'))
}

#[tokio::test]
async fn a_hung_read_stalls_no_one_else_and_sigterm_ends_the_jobs() {
    let (_execd, hung) = goes_on_and_ends(nix::sys::signal::Signal::SIGTERM).await;
    assert!(!alive(hung), "the job whose read hung was not killed");
}

#[tokio::test]
async fn a_hung_read_stalls_no_one_else_and_sighup_ends_execd() {
    let (_execd, hung) = goes_on_and_ends(nix::sys::signal::Signal::SIGHUP).await;
    // Without a ledger a restart signals its jobs too (S3b); either way execd is gone.
    let _ = nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(hung),
        nix::sys::signal::Signal::SIGKILL,
    );
}

/// With every place taken a read says so and keeps its position (`mut_read_no_place_bound`), and a caller that
/// leaves while it waits never has its read begun.
#[tokio::test]
async fn a_read_with_no_place_says_so_and_one_left_is_never_begun() {
    let points = Points::new();
    // Cold: what a finished program's segment has in the page cache would be read without a place.
    points.fail("log.nowait", nix::libc::EAGAIN);
    points.set("read.places", 1);
    points.set("read.wait", 300);
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    for name in ["first", "second"] {
        job(a, name, ONE_CHUNK).await;
        ended(a, name).await;
    }
    let rest = Rest::new(a, None);
    // What one such read reads of the disk.
    // The count of a request that is not the output's first: what one finds spares the next a read.
    assert_eq!(rest.call("GET", &logs("first"), &[], b"").await.status, 200);
    let before = points.count("log.read");
    assert_eq!(rest.call("GET", &logs("first"), &[], b"").await.status, 200);
    let one = points.count("log.read") - before;
    let read = hang(&points, a, "first", 1).await;
    let before = points.count("log.read") - 1;
    let refused = rest.call("GET", &logs("second"), &[], b"").await;
    assert_error(&refused, 500, "internal_error");
    assert!(
        refused.json()["error"]["message"]
            .as_str()
            .unwrap()
            .contains("try again"),
        "{}",
        refused.json()
    );
    // One that leaves while it waits for the place.
    points.set("read.wait", 60_000);
    let mut left = tokio::net::TcpStream::connect(a).await.unwrap();
    let request = format!("GET {} HTTP/1.1\r\nHost: t\r\n\r\n", logs("second"));
    left.write_all(request.as_bytes()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(left);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        points.count("log.read"),
        before + 1,
        "a read began with no place"
    );
    points.release("log.read");
    read.await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        points.count("log.read"),
        before + one,
        "the read its caller left was begun"
    );
    let again = rest.call("GET", &logs("second"), &[], b"").await;
    assert_eq!(again.status, 200, "{}", again.json());
}

/// Every place held by a read the disk does not answer: a command runs, a running job is stopped, a further read
/// fails after its wait (`mut_read_no_place_bound`), and `SIGTERM` still ends execd.
#[tokio::test]
async fn with_every_place_hung_the_rest_goes_on() {
    let points = Points::new();
    points.set("read.places", 2);
    points.set("read.wait", 1000);
    let mut execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    for name in ["first", "second", "third"] {
        job(a, name, ONE_CHUNK).await;
        ended(a, name).await;
    }
    job(a, "sleeper", "exec sleep 300").await;
    points.hold("log.read");
    let hung = ["first", "second"].map(|name| {
        tokio::spawn(async move {
            let _ = Rest::new(a, None).call("GET", &logs(name), &[], b"").await;
        })
    });
    held(&points, 2).await;
    points.pass_new("log.read");
    let r = post(
        a,
        &[],
        &json!({ "command": "sh", "args": ["-c", "printf ok"] }),
    )
    .await;
    assert_eq!(r.status, 200);
    let stop =
        json!({ "command": "true", "job": { "op": "kill", "scope": "s", "ids": ["sleeper"] } });
    assert_eq!(post(a, &[], &stop).await.status, 200);
    ended(a, "sleeper").await;
    let asked = Instant::now();
    let refused = Rest::new(a, None)
        .call("GET", &logs("third"), &[], b"")
        .await;
    assert_error(&refused, 500, "internal_error");
    assert!(
        asked.elapsed() >= Duration::from_millis(1000),
        "refused without waiting"
    );
    assert!(
        hung.iter().all(|h| !h.is_finished()),
        "a held read answered"
    );
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(i32::try_from(execd.child.id()).unwrap()),
        nix::sys::signal::Signal::SIGTERM,
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while execd.child.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "execd did not end");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The segments execd holds open.
fn segments(pid: u32) -> usize {
    std::fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
        .filter(|to| to.to_string_lossy().contains("/seg."))
        .count()
}

async fn job_op(a: SocketAddr, job: Value) -> Value {
    let r = post(a, &[], &json!({ "command": "true", "job": job })).await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    r.json()
}

async fn rows(a: SocketAddr) -> Vec<Value> {
    let listed = job_op(a, json!({ "op": "list", "scope": "s" })).await;
    listed["jobs"].as_array().cloned().unwrap()
}

/// Read every job named twice: the second read is one that can find its segment held.
async fn read_all(a: SocketAddr, names: &[String]) {
    for _ in 0..2 {
        for id in names {
            job_op(
                a,
                json!({ "op": "read", "scope": "s", "id": id, "offset": 0, "max": 100 }),
            )
            .await;
        }
    }
}

/// Descriptors, and the disk under them, do not grow with the programs: however many are read, finished or
/// running, the segments held between them are a fixed number (`mut_log_held_unbounded` holds one for each), and
/// none once their jobs are removed.
#[tokio::test]
async fn segments_held_open_do_not_grow_with_the_programs() {
    let execd = Execd::start(&[], &[]);
    let a = SocketAddr::V4(execd.addr);
    let finished: Vec<String> = (0..1000).map(|i| format!("f{i}")).collect();
    for name in &finished {
        job(a, name, "echo done").await;
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    while rows(a).await.iter().any(|j| j["state"] != "ended") {
        assert!(Instant::now() < deadline, "the programs did not end");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    read_all(a, &finished).await;
    assert!(
        segments(execd.pid()) <= 16,
        "each finished program holds a segment"
    );
    let tail = Rest::new(a, None)
        .call("GET", "/v1/logs?scope=s&tail=200", &[], b"")
        .await;
    assert_eq!(tail.status, 200);
    assert!(
        segments(execd.pid()) <= 16,
        "a request holds past the bound"
    );

    let running: Vec<String> = (0..100).map(|i| format!("r{i}")).collect();
    for name in &running {
        job(a, name, "echo on; exec sleep 300").await;
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    while rows(a)
        .await
        .iter()
        .any(|j| j["state"] != "ended" && j["outputEnd"] != 3)
    {
        assert!(Instant::now() < deadline, "the programs said nothing");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    read_all(a, &running).await;
    let held = segments(execd.pid());
    assert!((1..=16).contains(&held), "{held} segments held");

    job_op(
        a,
        json!({ "op": "kill", "scope": "s", "ids": running, "grace_ms": 100 }),
    )
    .await;
    for name in &running {
        ended(a, name).await;
    }
    assert!(
        segments(execd.pid()) <= 16,
        "ended programs hold past the bound"
    );
    let all: Vec<String> = finished.into_iter().chain(running).collect();
    job_op(a, json!({ "op": "remove", "scope": "s", "ids": all })).await;
    assert_eq!(segments(execd.pid()), 0, "removed jobs hold segments");
}

/// Whether a segment under `dir` holds a record: more than its 40 bytes of header.
fn printed_under(dir: &std::path::Path) -> bool {
    std::fs::read_dir(dir).unwrap().flatten().any(|e| {
        if e.file_type().unwrap().is_dir() {
            return printed_under(&e.path());
        }
        e.file_name().to_string_lossy().starts_with("seg.") && e.metadata().unwrap().len() > 40
    })
}

/// `step`, which is to answer: a step that hangs is named.
async fn in_time<T>(what: &str, step: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), step)
        .await
        .unwrap_or_else(|_| panic!("hung: {what}"))
}

/// A follower's look the disk does not answer holds one of the looks' places, never a reader's last one, and no
/// request: a start whose first look hangs answers, so does the next start, and another job is read. The order is
/// made: the first job has printed before its start looks, so that the look reads its disk.
#[tokio::test]
async fn a_hung_look_leaves_readers_a_place() {
    let points = Points::new();
    points.set("read.places", 2);
    points.set("read.wait", 1000);
    let jobs = tempfile::tempdir().unwrap();
    let settings = [
        ("EXECD_JOBS_DIR", jobs.path().to_str().unwrap()),
        // A held point holds its thread.
        ("EXECD_WORKER_THREADS", "8"),
    ];
    let execd = Execd::start(&settings, &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    job(a, "done", ONE_CHUNK).await;
    ended(a, "done").await;
    let before = points.count("log.read");

    points.hold("start.spawned");
    let script = format!("{ONE_CHUNK}; exec sleep 300");
    let one = tokio::spawn({
        let script = script.clone();
        async move { job(a, "one", &script).await }
    });
    points.reached("start.spawned", 2).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    // `done`'s log has its records too: two that have them is the first job printed.
    let of_one = || {
        std::fs::read_dir(jobs.path())
            .unwrap()
            .flatten()
            .flat_map(|base| std::fs::read_dir(base.path()).unwrap().flatten())
            .filter(|spool| printed_under(&spool.path()))
            .count()
            == 2
    };
    while !of_one() {
        assert!(Instant::now() < deadline, "the first job never printed");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    points.hold("log.read");
    points.release("start.spawned");
    points.reached("log.read", before + 1).await;
    in_time("the start whose look hangs", one).await.unwrap();
    in_time("the start after it", async { job(a, "two", &script).await }).await;
    // Time for the other job's look to take a place, if looks could.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(points.count("log.read"), before + 1, "two looks were hung");
    points.pass_new("log.read");
    let read = in_time("another job's read", async {
        Rest::new(a, None)
            .call("GET", &logs("done"), &[], b"")
            .await
    })
    .await;
    assert_eq!(read.status, 200, "{}", read.json());
}

/// A follower rests after a look nobody waited for. A reader that then starts to wait ends the rest, so a line
/// written after it asked is not held back by it (`mut_log_awaited_rests`). The rest is made a minute long, so
/// that only its end by the reader brings the line in time.
#[tokio::test]
async fn a_reader_that_starts_to_wait_ends_the_followers_rest() {
    let points = Points::new();
    points.set("follow.rest", 60_000);
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    let first_go = dir.path().join("first");
    // `early` wakes the follower, which then rests.
    let script = format!(
        "while [ ! -e {} ]; do sleep 0.02; done; echo early; \
         while [ ! -e {} ]; do sleep 0.02; done; echo now; exec sleep 300",
        first_go.display(),
        go.display()
    );
    job(a, "quiet", &script).await;
    std::fs::write(&first_go, "").unwrap();
    until_end(a, "quiet", 6).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let rest = Rest::new(a, None);
    let first = rest
        .call("GET", "/v1/logs?scope=s&job=quiet", &[], b"")
        .await;
    let cursor = first.json()["cursor"].as_str().unwrap().to_owned();
    let on = format!("/v1/logs?scope=s&job=quiet&follow_ms=10000&cursor={cursor}");
    let waiting = tokio::spawn(async move { Rest::new(a, None).call("GET", &on, &[], b"").await });
    // The reader is waiting, and has looked: what is written from here is the follower's to see.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let asked = Instant::now();
    std::fs::write(&go, "").unwrap();
    let answer = waiting.await.unwrap().json();
    assert!(
        answer["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["line"] == "now"),
        "after {:?}: {answer}",
        asked.elapsed()
    );
}

/// Wait until `name`'s output, as `list` says it, ends at `end`.
async fn until_end(a: SocketAddr, name: &str, end: u64) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !rows(a)
        .await
        .iter()
        .any(|j| j["id"] == name && j["outputEnd"].as_u64() == Some(end))
    {
        assert!(
            Instant::now() < deadline,
            "{name}'s output never ended at {end}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn made(file: &std::path::Path) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !file.exists() {
        assert!(
            Instant::now() < deadline,
            "{} was never made",
            file.display()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// What a resting follower did not hear is looked at when its rest ends: a line written after an attach read the
/// job and before it began to wait is sent to it.
#[tokio::test]
async fn a_line_written_while_a_follower_rests_reaches_the_attach_that_ends_the_rest() {
    let points = Points::new();
    points.set("follow.rest", 100);
    points.hold("attach.decided");
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path().display();
    let script = format!(
        "while [ ! -e {d}/go0 ]; do sleep 0.02; done; echo z; \\
         while [ ! -e {d}/go1 ]; do sleep 0.02; done; echo a; \\
         while [ ! -e {d}/go2 ]; do sleep 0.02; done; echo b; touch {d}/done; exec sleep 300"
    );
    job(a, "two", &script).await;
    // The first line makes the log's segment, with more than one event; short rests let the follower hear the
    // last of them and wait again. The second line is one write, so nothing is left to wake it after its rest.
    std::fs::write(dir.path().join("go0"), "").unwrap();
    until_end(a, "two", 2).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    points.set("follow.rest", 60_000);
    std::fs::write(dir.path().join("go1"), "").unwrap();
    until_end(a, "two", 4).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let attach = tokio::spawn(async move {
        let body = json!({ "command": "true", "stream": true,
            "job": { "op": "attach", "scope": "s", "id": "two", "offset": 0 } })
        .to_string();
        let mut sock = tokio::net::TcpStream::connect(a).await.unwrap();
        let head = format!(
            "POST /exec HTTP/1.1\r\nhost: execd\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
            body.len()
        );
        sock.write_all((head + &body).as_bytes()).await.unwrap();
        let mut got = String::new();
        let mut buf = [0; 4096];
        // `b\n` in base64.
        while !got.contains("Ygo=") {
            let n = tokio::io::AsyncReadExt::read(&mut sock, &mut buf)
                .await
                .unwrap();
            assert!(n > 0, "the stream ended: {got}");
            got.push_str(&String::from_utf8_lossy(&buf[..n]));
        }
    });
    points.reached("attach.decided", 1).await;
    std::fs::write(dir.path().join("go2"), "").unwrap();
    made(&dir.path().join("done")).await;
    points.release("attach.decided");
    in_time("the second line", attach).await.unwrap();
}

/// A reader that waits for one job wakes no other job's follower, and a reader that asks about a job which wrote
/// many segments unheard reads only the last of them for where its output ends.
#[tokio::test]
async fn output_nobody_waits_for_is_not_read() {
    let points = Points::new();
    points.set("follow.rest", 60_000);
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go1");
    let done = dir.path().join("done");
    let bytes = 4_u64 << 20;
    let script = format!(
        "while [ ! -e {d}/go0 ]; do sleep 0.02; done; echo a; while [ ! -e {d}/go1 ]; do sleep 0.02; done; \
         yes '{line}' | head -c {bytes}; touch {d}/done; exec sleep 300",
        d = dir.path().display(),
        line = "y".repeat(99),
    );
    let start = json!({ "command": "sh", "args": ["-c", script],
        "job": { "op": "start", "scope": "s", "id": "much", "name": "much", "hold": false,
                 "retain_bytes": 16 << 20 } });
    assert_eq!(post(a, &[], &start).await.status, 200);
    job(a, "quiet", "exec sleep 300").await;
    let first = Rest::new(a, None)
        .call("GET", "/v1/logs?scope=s&job=quiet", &[], b"")
        .await;
    let cursor = first.json()["cursor"].as_str().unwrap().to_owned();
    let on = format!("/v1/logs?scope=s&job=quiet&follow_ms=20000&cursor={cursor}");
    let waiting = tokio::spawn(async move { Rest::new(a, None).call("GET", &on, &[], b"").await });
    std::fs::write(dir.path().join("go0"), "").unwrap();
    until_end(a, "much", 2).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = read_bytes(execd.pid());
    std::fs::write(&go, "").unwrap();
    made(&done).await;
    until_end(a, "much", 2 + bytes).await;
    let read = read_bytes(execd.pid()) - before;
    assert!(
        read < 1 << 20,
        "{read} bytes read of {bytes} nobody waited for"
    );
    waiting.abort();
}

/// A job that printed `kib` KiB of 100-byte lines and ended.
async fn printed(a: SocketAddr, name: &str, kib: usize) {
    let script = format!("yes '{}' | head -c {}", "y".repeat(99), kib << 10);
    job(a, name, &script).await;
    ended(a, name).await;
}

/// The most bytes of one read of a pipe.
const RECORD_MAX: usize = 64 << 10;

/// A job that printed `kib` KiB, `write` bytes at a time with a pause after each, so that each is one record, and
/// ended.
async fn printed_in(a: SocketAddr, name: &str, kib: usize, write: usize) {
    let script = format!(
        "y=$(head -c 99 /dev/zero | tr '\\0' y); l=$(for j in $(seq {}); do printf '%s\\n' $y; done); \
         i=0; while [ $i -lt {} ]; do printf '%s\\n' \"$l\"; sleep 0.003; i=$((i+1)); done",
        write / 100,
        (kib << 10) / write,
    );
    job(a, name, &script).await;
    ended(a, name).await;
}

/// Bytes execd has asked the kernel to read.
fn read_bytes(pid: u32) -> u64 {
    let io = std::fs::read_to_string(format!("/proc/{pid}/io")).unwrap();
    let line = io.lines().find(|l| l.starts_with("rchar:")).unwrap();
    line.split_whitespace().nth(1).unwrap().parse().unwrap()
}

/// A search that finds nothing goes through the output twice, back for where to begin and forward, and reads each
/// record about once each way: beyond that, only the walk from a segment's start to where each step back begins.
/// `mut_log_windows_split`: a record cut by a chunk's end is read again. `mut_log_places_lowest`: going back, a
/// segment is walked from its start for every chunk. `mut_log_held_notes_nothing`: a read on the runtime starts over
/// from the last record a thread's read kept. `mut_log_carry_dropped`: the record the buffer ended inside is asked
/// of the file again by the read that gives it.
#[tokio::test]
async fn a_search_reads_a_record_once_each_way() {
    let execd = Execd::start(&[], &[]);
    let a = SocketAddr::V4(execd.addr);
    let kib = 6 << 10;
    // How large the records are is how the pipe was read, which a busy machine changes. Two sizes: a read of a
    // pipe at its fullest, and just over half that, where the buffer holds the most that is of no record it gives.
    for (name, record) in [("full", RECORD_MAX), ("half", 33_000)] {
        printed_in(a, name, kib, record).await;
        let rest = Rest::new(a, None);
        let before = read_bytes(execd.pid());
        let search = format!("/v1/logs?scope=s&job={name}&query=absent");
        let r = rest.call("GET", &search, &[], b"").await;
        assert_eq!(r.status, 200, "{}", r.json());
        let read = (read_bytes(execd.pid()) - before) >> 10;
        assert!(
            read < (kib as u64) * 5 / 2,
            "{read} KiB read of {kib}, in records of {record}"
        );
    }
}

/// The segments below one a search has seen are written no more: going back through them it finds each by its
/// neighbour, and lists and searches for none. `mut_log_lists_each_read`: every read a thread makes lists the log
/// and opens its way to the segment.
#[tokio::test]
async fn a_search_finds_an_older_segment_without_a_listing() {
    let points = Points::new();
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    let kib = 6 << 10;
    printed(a, "big", kib).await;
    let rest = Rest::new(a, None);
    let before = points.count("log.open");
    let r = rest
        .call("GET", "/v1/logs?scope=s&query=absent", &[], b"")
        .await;
    assert_eq!(r.status, 200, "{}", r.json());
    let opened = points.count("log.open") - before;
    let segments = kib / 256;
    assert!(
        opened < segments * 8,
        "{opened} opens of {segments} segments"
    );
}

/// A read made on the runtime that the disk refuses is the caller's error, as one made on a thread is: only a read
/// the page cache does not hold goes on to a thread (`mut_log_nowait_swallowed`: it is read again, and answers 200).
#[tokio::test]
async fn a_refused_read_on_the_runtime_is_an_error() {
    let points = Points::new();
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    job(a, "live", "echo one; exec sleep 300").await;
    let rest = Rest::new(a, None);
    let get = || rest.call("GET", "/v1/jobs/live/output?scope=s", &[], b"");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !get().await.body.windows(3).any(|w| w == b"b25") {
        assert!(Instant::now() < deadline, "the job said nothing");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    points.fail("log.nowait", nix::libc::EIO);
    let r = get().await;
    assert_eq!(r.status, 500, "{}", r.json());
}

/// What a finished program printed, read again, is read from the segments the last read held: nothing is listed
/// or opened, so no thread is taken. It holds them until the job is removed.
#[tokio::test]
async fn a_finished_programs_output_read_again_lists_and_opens_nothing() {
    let points = Points::new();
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    printed(a, "big", 6 << 10).await;
    let rest = Rest::new(a, None);
    let first = rest
        .call("GET", "/v1/logs?scope=s&job=big&limit=100", &[], b"")
        .await
        .json();
    let cursor = first["cursor"].as_str().unwrap();
    for read in [
        "/v1/logs?scope=s&job=big&tail=100".to_owned(),
        format!("/v1/logs?scope=s&job=big&limit=100&cursor={cursor}"),
    ] {
        let once = rest.call("GET", &read, &[], b"").await;
        assert_eq!(once.status, 200, "{read}");
        let did = || (points.count("log.list"), points.count("log.open"));
        let before = did();
        let again = rest.call("GET", &read, &[], b"").await;
        assert_eq!(again.body, once.body, "{read}");
        assert_eq!(did(), before, "{read}: listed or opened again");
    }
    job_op(a, json!({ "op": "remove", "scope": "s", "ids": ["big"] })).await;
    assert_eq!(segments(execd.pid()), 0, "a removed job holds a segment");
}

/// The offset each segment of the logs under `dir` begins at, as its header says, ascending.
fn segment_offsets(dir: &std::path::Path) -> Vec<u64> {
    let mut offs = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            offs.extend(segment_offsets(&entry.path()));
        } else if entry.file_name().to_string_lossy().starts_with("seg.") {
            let head = std::fs::read(entry.path()).unwrap();
            offs.push(u64::from_le_bytes(head[16..24].try_into().unwrap()));
        }
    }
    offs.sort_unstable();
    offs
}

/// A window of output inside one segment, read again, takes no thread either, wherever the reads before left
/// places: a search leaves one after a segment's last record, at the very offset where the next segment begins,
/// and a read just past it begins in the next one. A window over two segments is read on a thread every time, since
/// one older segment is held, and lists the log as any such read does: the directory opened, and its entries.
#[tokio::test]
async fn a_finished_programs_window_past_a_segments_start_is_read_from_the_segment_held() {
    let points = Points::new();
    let jobs = tempfile::tempdir().unwrap();
    let settings = [("EXECD_JOBS_DIR", jobs.path().to_str().unwrap())];
    let execd = Execd::start(&settings, &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    printed(a, "big", 6 << 10).await;
    let rest = Rest::new(a, None);
    let none = "/v1/logs?scope=s&job=big&query=absent";
    assert_eq!(rest.call("GET", none, &[], b"").await.status, 200);

    let offs = segment_offsets(jobs.path());
    assert!(offs.len() > 3, "{offs:?}");
    let did = || (points.count("log.list"), points.count("log.open"));
    for &start in &offs[1..] {
        for (offset, lists) in [(start + 100, 0), (start - 100, 2)] {
            let read = format!("/v1/jobs/big/output?scope=s&offset={offset}&max=4096");
            let once = rest.call("GET", &read, &[], b"").await;
            assert_eq!(once.status, 200, "{read}");
            let before = did();
            let again = rest.call("GET", &read, &[], b"").await;
            assert_eq!(again.body, once.body, "{read}");
            let after = did();
            assert_eq!(after.0 - before.0, lists, "{read}: listed again");
            if lists == 0 {
                assert_eq!(after.1, before.1, "{read}: opened again");
            }
        }
    }
}
