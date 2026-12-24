//! P23: the one total for the output kept of running jobs, through the real binary. The decisions are
//! `execd_jobs::running` (Verus; its unit tests hold each `mut_running_*` red).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::Execd;
use support::http::{Answer, post};
use support::points::Points;

const MIB: u64 = 1 << 20;

fn addr(e: &Execd) -> SocketAddr {
    SocketAddr::V4(e.addr)
}

async fn op(a: SocketAddr, job: Value) -> Answer {
    post(a, &[], &json!({ "command": "true", "job": job })).await
}

async fn start(a: SocketAddr, id: &str, script: &str, retain: Option<u64>) -> Answer {
    let mut job = json!({ "op": "start", "scope": "s", "id": id, "hold": false });
    if let Some(r) = retain {
        job["retain_bytes"] = r.into();
    }
    post(
        a,
        &[],
        &json!({ "command": "sh", "args": ["-c", script], "job": job }),
    )
    .await
}

async fn started(a: SocketAddr, id: &str, script: &str, retain: Option<u64>) {
    let r = start(a, id, script, retain).await;
    assert_eq!(r.status, 200, "{id}: {}", String::from_utf8_lossy(&r.body));
}

/// `(outputStart, outputEnd)` of `id`.
async fn window(a: SocketAddr, id: &str) -> (u64, u64) {
    let r = op(a, json!({ "op": "list", "scope": "s" })).await;
    let jobs = r.json()["jobs"].as_array().cloned().unwrap_or_default();
    let row = jobs.into_iter().find(|j| j["id"] == id).unwrap();
    (
        row["outputStart"].as_u64().unwrap(),
        row["outputEnd"].as_u64().unwrap(),
    )
}

/// Old output goes a whole segment (256 KiB, and at most one read more) at a time: a job that may keep from
/// `want` on keeps from at most that much below it, and never from above it.
fn about(from: u64, want: u64) {
    assert!(
        from <= want && want - from <= 320 << 10,
        "keeps from {from}, not about {want}"
    );
}

/// Until `id` has output up to `end`; where it then starts.
async fn until_end(a: SocketAddr, id: &str, end: u64) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let w = window(a, id).await;
        if w.1 >= end {
            return w.0;
        }
        assert!(Instant::now() < deadline, "{id} stopped at {w:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn remove(a: SocketAddr, id: &str) {
    let r = op(
        a,
        json!({ "op": "kill", "scope": "s", "ids": [id], "grace_ms": 0, "wait_ended": true, "remove": true }),
    )
    .await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
}

/// The blocks everything under `dir` holds.
fn on_disk(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => on_disk(&e.path()),
            Ok(m) => m.blocks() * 512,
            Err(_) => 0,
        })
        .sum()
}

/// What a start asks for above the default has to fit beside what the running jobs want; the refusal says how much
/// would. A start that asks for nothing is never refused, and a job that goes gives its room back.
#[tokio::test]
async fn a_claim_that_does_not_fit_is_refused_and_says_what_would() {
    let execd = Execd::start(&[("EXECD_JOBS_RUNNING_BYTES", "33554432")], &[]);
    let a = addr(&execd);
    started(a, "a", "exec sleep 300", Some(24 * MIB)).await;
    let r = start(a, "b", "exec sleep 300", Some(16 * MIB)).await;
    assert_eq!(r.status, 409, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(
        r.json()["error"],
        "retain_bytes: the running jobs' output leaves room for at most 8388608"
    );
    started(a, "c", "exec sleep 300", None).await;
    started(a, "d", "exec sleep 300", Some(8 * MIB)).await;
    for id in ["a", "c", "d"] {
        remove(a, id).await;
    }
    started(a, "b", "exec sleep 300", Some(16 * MIB)).await;
}

/// Past the total the running jobs keep less, an idle one at once; when room comes back one keeps more again, and
/// never gets back what was dropped.
#[tokio::test]
async fn a_running_job_shrinks_to_its_share_and_grows_again() {
    let execd = Execd::start(&[("EXECD_JOBS_RUNNING_BYTES", "16777216")], &[]);
    let a = addr(&execd);
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    nix::unistd::mkfifo(&go, nix::sys::stat::Mode::S_IRWXU).unwrap();
    let script = format!(
        "head -c 8388608 /dev/zero; read _ < {}; head -c 8388608 /dev/zero; exec sleep 300",
        go.display()
    );
    started(a, "big", &script, None).await;
    assert_eq!(until_end(a, "big", 8 * MIB).await, 0);
    for id in ["x", "y", "z"] {
        started(a, id, "exec sleep 300", None).await;
    }
    // Four jobs share 16 MiB, and the start answered only once the idle one had let go.
    let (from, end) = window(a, "big").await;
    about(from, 4 * MIB);
    assert_eq!(end, 8 * MIB);
    for id in ["x", "y", "z"] {
        remove(a, id).await;
    }
    assert_eq!(window(a, "big").await, (from, end));
    tokio::task::spawn_blocking(move || std::fs::write(go, "\n").unwrap())
        .await
        .unwrap();
    about(until_end(a, "big", 16 * MIB).await, 8 * MIB);
}

/// A terminal that is still starting when others take their share keeps its own share once it has started.
#[tokio::test]
async fn a_terminal_shrinks_to_a_share_that_moved_while_it_started() {
    let points = Points::new();
    let execd = Execd::start(
        &[("EXECD_JOBS_RUNNING_BYTES", "16777216"), points.env()],
        &[],
    );
    let a = addr(&execd);
    points.hold("term.spawn");
    let big = tokio::spawn(async move {
        let job = json!({ "op": "start", "scope": "s", "id": "big", "hold": false,
            "pty": { "cols": 80, "rows": 24 } });
        let script = "head -c 8388608 /dev/zero; exec sleep 300";
        let body = json!({ "command": "sh", "args": ["-c", script], "job": job });
        post(a, &[], &body).await.status
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while points.held("term.spawn") == 0 {
        assert!(
            Instant::now() < deadline,
            "the terminal's start is not held"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    points.pass_new("term.spawn");
    for id in ["x", "y", "z"] {
        started(a, id, "exec sleep 300", None).await;
    }
    points.release("term.spawn");
    assert_eq!(big.await.unwrap(), 200);
    until_end(a, "big", 8 * MIB).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while window(a, "big").await.0 == 0 {
        assert!(
            Instant::now() < deadline,
            "the terminal keeps more than its share"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    about(window(a, "big").await.0, 4 * MIB);
}

/// A log reader whose job was shrunk between two reads is told exactly what it lost.
#[tokio::test]
async fn a_shrunk_jobs_log_says_exactly_what_was_dropped() {
    let execd = Execd::start(&[("EXECD_JOBS_RUNNING_BYTES", "16777216")], &[]);
    let a = addr(&execd);
    // 8 MiB of 64-byte lines.
    let script = "awk 'BEGIN{for(i=1;i<=131072;i++) printf \"%063d\\n\", i}'; exec sleep 300";
    let job = json!({ "op": "start", "scope": "s", "id": "svc", "name": "svc", "hold": false });
    let r = post(
        a,
        &[],
        &json!({ "command": "sh", "args": ["-c", script], "job": job }),
    )
    .await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(until_end(a, "svc", 8 * MIB).await, 0);
    let read = |more: Value| async move {
        let mut job = json!({ "op": "logs", "scope": "s", "names": ["svc"] });
        for (k, v) in more.as_object().unwrap() {
            job[k] = v.clone();
        }
        let r = op(a, job).await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        r.frames()
    };
    let first = read(json!({ "limit": 10 })).await;
    let seen = first.iter().rfind(|f| f["type"] == "line").unwrap()["offset"]
        .as_u64()
        .unwrap();
    let cursor = first.iter().find_map(|f| f["cursor"].as_str()).unwrap();
    for id in ["x", "y", "z"] {
        started(a, id, "exec sleep 300", None).await;
    }
    let next = read(json!({ "cursor": cursor, "limit": 5 })).await;
    let gap = next.iter().find(|f| f["type"] == "gap").unwrap();
    let line = next.iter().find(|f| f["type"] == "line").unwrap();
    let from = line["offset"].as_u64().unwrap();
    about(from, 4 * MIB);
    assert_eq!(gap["bytes"], from - (seen + 64));
}

/// Many jobs writing fast, 256 MiB between them: what is on disk once it is read is the total and what a running
/// job cannot avoid (ARCHITECTURE.md, "Running jobs: one total").
#[tokio::test]
async fn many_fast_writers_keep_the_total_on_disk() {
    const JOBS: u64 = 32;
    const TOTAL: u64 = 16 * MIB;
    let jobs = tempfile::tempdir().unwrap();
    let execd = Execd::start(
        &[
            ("EXECD_JOBS_RUNNING_BYTES", "16777216"),
            ("EXECD_JOBS_DIR", jobs.path().to_str().unwrap()),
        ],
        &[],
    );
    let a = addr(&execd);
    for i in 0..JOBS {
        let script = "head -c 8388608 /dev/zero; exec sleep 300";
        started(a, &format!("w{i}"), script, None).await;
    }
    let mut peak = 0;
    for i in 0..JOBS {
        until_end(a, &format!("w{i}"), 8 * MIB).await;
        peak = peak.max(on_disk(jobs.path()));
    }
    let held = on_disk(jobs.path());
    println!("disk: {held} bytes once read, {peak} at the most seen while writing");
    let bound = TOTAL + JOBS * 384 * 1024;
    assert!(held <= bound, "{held} on disk, over {bound}");
}
