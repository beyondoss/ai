//! What fails while execd tidies up or saves is said, and is put right later: a spool that cannot be
//! removed, and a ledger write that did not reach the disk. Driven through the real binary with
//! real filesystem refusals (not as root, who is refused nothing).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::Execd;
use support::http::post;

async fn job(addr: SocketAddr, op: Value) -> Value {
    let a = post(addr, &[], &json!({ "command": "true", "job": op })).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

async fn start(addr: SocketAddr, id: &str, script: &str) -> Value {
    let body = json!({
        "command": "sh", "args": ["-c", script],
        "job": { "op": "start", "scope": "s", "id": id, "hold": false },
    });
    let a = post(addr, &[], &body).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

async fn state_of(addr: SocketAddr, id: &str) -> Option<String> {
    let l = job(addr, json!({"op":"list","scope":"s"})).await;
    l["jobs"].as_array().and_then(|a| {
        a.iter()
            .find(|j| j["id"] == id)
            .map(|j| j["state"].as_str().unwrap().to_string())
    })
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The one spool named `mark` under the jobs directory.
fn spool(jobs: &Path, mark: &str) -> PathBuf {
    std::fs::read_dir(jobs)
        .unwrap()
        .flatten()
        .map(|e| e.path().join(mark))
        .find(|p| p.is_dir())
        .expect("the job's spool")
}

fn chmod(p: &Path, mode: u32) {
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[tokio::test]
async fn a_spool_that_cannot_be_removed_is_logged_with_its_mark_and_swept_at_the_next_start() {
    let state = tempfile::tempdir().unwrap();
    let jobs = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [
        ("EXECD_STATE_DIR", s.to_str().unwrap()),
        ("EXECD_JOBS_DIR", jobs.path().to_str().unwrap()),
        ("EXECD_LOG", "warn"),
    ];
    let mut first = Execd::start(&settings, &[]);
    let addr = SocketAddr::V4(first.addr);
    let mark = start(addr, "a", "echo hi").await["mark"]
        .as_str()
        .unwrap()
        .to_string();
    let deadline = Instant::now() + Duration::from_secs(10);
    while state_of(addr, "a").await.as_deref() != Some("ended") {
        assert!(Instant::now() < deadline, "the job never ended");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let dir = spool(jobs.path(), &mark);
    let held = dir.join("held");
    std::fs::create_dir(&held).unwrap();
    std::fs::write(held.join("f"), b"x").unwrap();
    chmod(&held, 0o500);

    job(addr, json!({"op":"remove","scope":"s","ids":["a"]})).await;
    let said = format!("cannot remove job output mark={mark}");
    until("the failed removal in the log", || {
        first.log().contains(&said)
    })
    .await;
    assert!(dir.is_dir(), "the spool is where a sweep finds it");

    chmod(&held, 0o700);
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    let _second = Execd::start(&settings, &[]);
    until("the next start's sweep", || !dir.exists()).await;
}

/// Red under `mut_ledger_no_retry`: the save that failed is never made again, so a restart does not
/// know the job.
#[tokio::test]
async fn a_ledger_write_that_failed_is_made_again_without_another_change() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [
        ("EXECD_STATE_DIR", s.to_str().unwrap()),
        ("EXECD_LOG", "warn"),
    ];
    let mut first = Execd::start(&settings, &[]);
    let addr = SocketAddr::V4(first.addr);
    // Neither way in works: the log cannot be opened to append (it is a directory), and the table
    // cannot be written aside (a directory that is not empty stands where the new file goes).
    let log = s.join("execd-jobs.log");
    let tmp = s.join("execd-jobs.json.tmp");
    // execd may be saving at this moment (its start's save, or the retry of a sync that found no log), which puts
    // either file back: each obstacle goes in again until it stands, the table's first, since it stops the retry.
    until("the table's obstacle", || {
        std::fs::create_dir_all(tmp.join("in-the-way")).is_ok()
    })
    .await;
    until("the log's obstacle", || {
        let _ = std::fs::remove_file(&log);
        std::fs::create_dir(&log).is_ok()
    })
    .await;

    start(addr, "unsaved", "exec sleep 300").await;
    assert!(
        first.log().contains("jobs ledger"),
        "the start answered with its row unsaved and nothing said so: {}",
        first.log()
    );

    std::fs::remove_dir(&log).unwrap();
    std::fs::remove_dir_all(&tmp).unwrap();
    until("the retried save", || {
        std::fs::read_to_string(s.join("execd-jobs.json"))
            .is_ok_and(|t| t.contains("\"id\":\"unsaved\""))
    })
    .await;

    first.child.kill().unwrap();
    first.child.wait().unwrap();
    let second = Execd::start(&settings, &[]);
    let addr = SocketAddr::V4(second.addr);
    assert_eq!(state_of(addr, "unsaved").await.as_deref(), Some("running"));
    job(
        addr,
        json!({"op":"kill","scope":"s","ids":["unsaved"],"grace_ms":200}),
    )
    .await;
}
