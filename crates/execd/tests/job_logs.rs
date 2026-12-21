//! What a job's output needs to be read as a log (ADR 0005, T1a), driven through the real binary: a job's `name`
//! and `run`, its own `retain_bytes`, the last run of a name kept until the next, and the time index in its spool
//! (written with the ring's own writes, surviving a restart of execd). The decisions are `execd_jobs::logs`
//! (Verus; `crates/execd-jobs/tests/logs.rs` holds each `mut_*` red); each test here names the feature that turns
//! it red:
//!
//! ```sh
//! cargo test -p beyond-execd --test job_logs
//! cargo test -p beyond-execd --test job_logs --features mut_name_held_admitted    # red: the second start
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::Execd;
use support::http::{Answer, post};

fn addr(e: &Execd) -> SocketAddr {
    SocketAddr::V4(e.addr)
}

async fn op(a: SocketAddr, job: Value) -> Answer {
    post(a, &[], &json!({ "command": "true", "job": job })).await
}

/// `start` of `sh -c script` as `id` with the extra members of `more` (`name`, `retain_bytes`).
async fn start_with(a: SocketAddr, id: &str, script: &str, more: Value) -> Answer {
    let mut job = json!({ "op": "start", "scope": "s", "id": id, "hold": false });
    for (k, v) in more.as_object().unwrap() {
        job[k] = v.clone();
    }
    post(
        a,
        &[],
        &json!({ "command": "sh", "args": ["-c", script], "job": job }),
    )
    .await
}

async fn list(a: SocketAddr) -> Vec<Value> {
    let r = op(a, json!({ "op": "list", "scope": "s" })).await;
    assert_eq!(r.status, 200);
    r.json()["jobs"].as_array().cloned().unwrap_or_default()
}

async fn row(a: SocketAddr, id: &str) -> Option<Value> {
    list(a).await.into_iter().find(|j| j["id"] == id)
}

async fn until_state(a: SocketAddr, id: &str, want: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if row(a, id).await.is_some_and(|j| j["state"] == want) {
            return;
        }
        assert!(Instant::now() < deadline, "{id} never became {want}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn kill(a: SocketAddr, id: &str) {
    op(
        a,
        json!({ "op": "kill", "scope": "s", "ids": [id], "grace_ms": 200 }),
    )
    .await;
    until_state(a, id, "ended").await;
}

/// LG1, LG2: a name is held by a running job (a second is `409`), a name that is not 1 to 64 characters of
/// `[0-9a-z_-]` is `400`, and a start of a name whose last run ended is the next run. Red under
/// `mut_name_held_admitted` (the second start runs), `mut_name_bad_accepted` (the bad names run) and
/// `mut_name_run_reused` (both runs are 1).
#[tokio::test]
async fn a_name_is_held_by_a_running_job_and_the_next_start_is_the_next_run() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    for bad in ["", "API", "has space", "a.b", &"x".repeat(65)] {
        let r = start_with(a, "bad", "true", json!({ "name": bad })).await;
        assert_eq!(
            r.status,
            400,
            "{bad:?}: {}",
            String::from_utf8_lossy(&r.body)
        );
    }
    assert!(row(a, "bad").await.is_none(), "a refused start left a job");
    let ok = start_with(a, "api1", "exec sleep 300", json!({ "name": "api_1-x" })).await;
    assert_eq!(ok.status, 200, "{}", String::from_utf8_lossy(&ok.body));
    let first = ok.json();
    assert_eq!(
        (first["name"].as_str(), first["run"].as_u64()),
        (Some("api_1-x"), Some(1))
    );
    // Another id, the same name, while the first runs.
    let dup = start_with(a, "api2", "exec sleep 300", json!({ "name": "api_1-x" })).await;
    assert_eq!(dup.status, 409, "{}", String::from_utf8_lossy(&dup.body));
    assert!(row(a, "api2").await.is_none(), "a refused start left a job");
    // Another scope holds the name by itself.
    let other = post(
        a,
        &[],
        &json!({ "command": "sh", "args": ["-c", "exit 0"],
                 "job": { "op": "start", "scope": "t", "id": "api1", "name": "api_1-x" } }),
    )
    .await;
    assert_eq!(
        other.status,
        200,
        "{}",
        String::from_utf8_lossy(&other.body)
    );
    assert_eq!(other.json()["run"], 1);
    // An unnamed job is not a run of anything.
    let plain = start_with(a, "plain", "exit 0", json!({})).await;
    assert!(plain.json().get("name").is_none() && plain.json().get("run").is_none());
    // The row says which run it is.
    let r = row(a, "api1").await.unwrap();
    assert_eq!(
        (r["name"].as_str(), r["run"].as_u64()),
        (Some("api_1-x"), Some(1))
    );
    assert!(row(a, "plain").await.unwrap().get("run").is_none());
    kill(a, "api1").await;
    // Its last run ended: the name is free, and the next start is run 2.
    let again = start_with(a, "api2", "exec sleep 300", json!({ "name": "api_1-x" })).await;
    assert_eq!(
        again.status,
        200,
        "{}",
        String::from_utf8_lossy(&again.body)
    );
    assert_eq!(again.json()["run"], 2);
    kill(a, "api2").await;
    let third = start_with(a, "api3", "exit 0", json!({ "name": "api_1-x" })).await;
    assert_eq!(third.json()["run"], 3);
}

/// LG1 across a restart: a ledger puts a running job's name back, so it is still held, and the run counts on.
/// Red under `mut_name_held_admitted`.
#[tokio::test]
async fn a_restart_of_execd_keeps_the_name_held_and_the_runs_counting() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = addr(&first);
    let r = start_with(a1, "w1", "exec sleep 300", json!({ "name": "web" })).await;
    assert_eq!(r.json()["run"], 1);
    // The ledger names the job once it is saved; a crash right after the answer may precede the save.
    tokio::time::sleep(Duration::from_millis(300)).await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    let second = Execd::start(&settings, &[]);
    let a2 = addr(&second);
    let r = row(a2, "w1").await.expect("the job came back");
    assert_eq!(
        (r["name"].as_str(), r["run"].as_u64()),
        (Some("web"), Some(1))
    );
    let dup = start_with(a2, "w2", "exec sleep 300", json!({ "name": "web" })).await;
    assert_eq!(dup.status, 409);
    kill(a2, "w1").await;
    let next = start_with(a2, "w2", "exec sleep 300", json!({ "name": "web" })).await;
    assert_eq!(next.json()["run"], 2);
    kill(a2, "w2").await;
}

async fn remove(a: SocketAddr, id: &str) {
    let r = op(a, json!({ "op": "remove", "scope": "s", "ids": [id] })).await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    assert!(row(a, id).await.is_none(), "{id} is still in the table");
}

/// LG2-mark: a run is never issued twice. Start "web", run it to its end, remove it, start "web" again: run 2,
/// not run 1 again. Red under `mut_mark_take_lowers` (the take drops the mark to the greatest run still held, none)
/// and `mut_name_run_reused`.
#[tokio::test]
async fn a_removed_name_continues_its_runs() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    let r = start_with(a, "w1", "exit 0", json!({ "name": "web" })).await;
    assert_eq!(r.json()["run"], 1);
    until_state(a, "w1", "ended").await;
    remove(a, "w1").await;
    let r = start_with(a, "w2", "exit 0", json!({ "name": "web" })).await;
    assert_eq!(r.json()["run"], 2, "{}", String::from_utf8_lossy(&r.body));
    until_state(a, "w2", "ended").await;
    // A name of its own, in another scope, counts on its own.
    let other = post(
        a,
        &[],
        &json!({ "command": "true",
                 "job": { "op": "start", "scope": "t", "id": "w1", "name": "web" } }),
    )
    .await;
    assert_eq!(other.json()["run"], 1);
    remove(a, "w2").await;
    let r = start_with(a, "w3", "exit 0", json!({ "name": "web" })).await;
    assert_eq!(r.json()["run"], 3);
}

/// LG2-mark through the retention: the sweep reaps run 1 when run 2 starts, and a remove of run 2 leaves the table
/// with no run of "web"; the next start is run 3. Red under `mut_mark_take_lowers`.
#[tokio::test]
async fn a_swept_name_continues_its_runs() {
    let execd = Execd::start(
        &[("EXECD_JOB_OUTPUT_MS", "1"), ("EXECD_JOB_ENTRY_MS", "1")],
        &[],
    );
    let a = addr(&execd);
    let r = start_with(a, "w1", "echo one", json!({ "name": "web" })).await;
    assert_eq!(r.json()["run"], 1);
    until_state(a, "w1", "ended").await;
    let r = start_with(a, "w2", "echo two", json!({ "name": "web" })).await;
    assert_eq!(r.json()["run"], 2);
    let deadline = Instant::now() + Duration::from_secs(20);
    while row(a, "w1").await.is_some() {
        assert!(Instant::now() < deadline, "the sweep never reaped run 1");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    until_state(a, "w2", "ended").await;
    remove(a, "w2").await;
    assert!(list(a).await.is_empty(), "the table still has a run");
    let r = start_with(a, "w3", "echo three", json!({ "name": "web" })).await;
    assert_eq!(r.json()["run"], 3);
}

/// LG2-mark across a restart: a name whose every run was removed before execd died continues at the next run in
/// the next execd, after a crash and after a stop (`SIGTERM`, which empties the ledger's rows and keeps its marks).
/// Red under `mut_mark_restart_forgets`.
#[tokio::test]
async fn a_restart_of_execd_does_not_forget_a_removed_name() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = addr(&first);
    for (id, want) in [("w1", 1), ("w2", 2)] {
        let r = start_with(a1, id, "exit 0", json!({ "name": "web" })).await;
        assert_eq!(r.json()["run"], want);
        until_state(a1, id, "ended").await;
        remove(a1, id).await;
    }
    // The ledger names the removal once it is saved; a crash right after the answer may precede the save.
    tokio::time::sleep(Duration::from_millis(300)).await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    let mut second = Execd::start(&settings, &[]);
    let a2 = addr(&second);
    assert!(list(a2).await.is_empty(), "a removed job came back");
    let r = start_with(a2, "w3", "exit 0", json!({ "name": "web" })).await;
    assert_eq!(r.json()["run"], 3, "{}", String::from_utf8_lossy(&r.body));
    until_state(a2, "w3", "ended").await;
    remove(a2, "w3").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    // A stop: every row goes, every mark stays.
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(i32::try_from(second.child.id()).unwrap()),
        nix::sys::signal::Signal::SIGTERM,
    )
    .unwrap();
    second.child.wait().unwrap();
    let third = Execd::start(&settings, &[]);
    let a3 = addr(&third);
    let r = start_with(a3, "w4", "exit 0", json!({ "name": "web" })).await;
    assert_eq!(r.json()["run"], 4, "{}", String::from_utf8_lossy(&r.body));
}

/// LG2-claim: execd dies between the spawn and any save (the fault `after_spawn`), and a named start that was never
/// saved is not issued again by the restart: the next start of the name is a later run. Red under
/// `mut_claim_skips_named` (the mark is only saved after the spawn, so the restart finds none and says run 1).
#[tokio::test]
async fn a_crash_right_after_a_named_start_does_not_reissue_its_run() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let dir = tempfile::tempdir().unwrap();
    let fault = dir.path().join("fault");
    std::fs::write(&fault, "after_spawn=exit\n").unwrap();
    let settings = [
        ("EXECD_STATE_DIR", s.to_str().unwrap()),
        ("EXECD_TEST_FAULT", fault.to_str().unwrap()),
    ];
    {
        let e = Execd::start(&settings, &[]);
        let a = addr(&e);
        let body = json!({ "command": "sh", "args": ["-c", "exit 0"],
            "job": { "op": "start", "scope": "s", "id": "w1", "hold": false, "name": "web" } });
        // The answer dies with execd.
        let _ = tokio::spawn(async move { post(a, &[], &body).await }).await;
    }
    std::fs::remove_file(&fault).unwrap();
    let second = Execd::start(&settings, &[]);
    let a2 = addr(&second);
    let r = start_with(a2, "w2", "exit 0", json!({ "name": "web" })).await;
    assert!(
        r.json()["run"].as_u64().unwrap() > 1,
        "run 1 was issued twice: {}",
        String::from_utf8_lossy(&r.body)
    );
}

/// LG2-floor: a ledger that cannot be read does not lower a name's run: every name continues from above the wall
/// clock in seconds, and the floor stays after the clean restart that follows. Red under `mut_corrupt_ledger_lowers`
/// and `mut_floor_ignored`.
#[tokio::test]
async fn a_corrupt_ledger_raises_the_floor_and_never_lowers_a_run() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = addr(&first);
    for (id, want) in [("w1", 1), ("w2", 2)] {
        let r = start_with(a1, id, "exit 0", json!({ "name": "web" })).await;
        assert_eq!(r.json()["run"], want);
        until_state(a1, id, "ended").await;
        remove(a1, id).await;
    }
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    std::fs::write(s.join("execd-jobs.json"), b"{not json").unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let mut second = Execd::start(&settings, &[]);
    let a2 = addr(&second);
    let r = start_with(a2, "w3", "exit 0", json!({ "name": "web" })).await;
    let run = r.json()["run"].as_u64().unwrap();
    assert!(run > now, "run {run} is not above the wall clock {now}");
    // A name the loss never showed counts from the same floor.
    let r = start_with(a2, "x1", "exit 0", json!({ "name": "api" })).await;
    assert!(r.json()["run"].as_u64().unwrap() > now);
    second.child.kill().unwrap();
    second.child.wait().unwrap();
    // A clean restart keeps both the marks and the floor.
    let third = Execd::start(&settings, &[]);
    let a3 = addr(&third);
    let r = start_with(a3, "w4", "exit 0", json!({ "name": "web" })).await;
    assert_eq!(r.json()["run"].as_u64().unwrap(), run + 1);
    let r = start_with(a3, "y1", "exit 0", json!({ "name": "other" })).await;
    assert!(r.json()["run"].as_u64().unwrap() > now);
}

/// LG2-floor: the floor is the clock in milliseconds, so it stays above runs issued since an earlier loss: a name
/// issues more than one run per second after the first loss, and a second loss still counts on from above them all.
/// Red under `mut_floor_uses_seconds`.
#[tokio::test]
async fn a_second_loss_never_reuses_a_run_issued_since_the_first() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = addr(&first);
    let r = start_with(a1, "w0", "exit 0", json!({ "name": "web" })).await;
    assert_eq!(r.status, 200);
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    std::fs::write(s.join("execd-jobs.json"), b"{not json").unwrap();
    let mut second = Execd::start(&settings, &[]);
    let a2 = addr(&second);
    let mut last = 0;
    for i in 0..20 {
        let id = format!("m{i}");
        let r = start_with(a2, &id, "exit 0", json!({ "name": "web" })).await;
        last = r.json()["run"].as_u64().unwrap();
        until_state(a2, &id, "ended").await;
    }
    second.child.kill().unwrap();
    second.child.wait().unwrap();
    std::fs::write(s.join("execd-jobs.json"), b"{not json").unwrap();
    let third = Execd::start(&settings, &[]);
    let a3 = addr(&third);
    let r = start_with(a3, "z", "exit 0", json!({ "name": "web" })).await;
    let run = r.json()["run"].as_u64().unwrap();
    assert!(run > last, "run {run} was already issued (last {last})");
}

/// LG3, L10: a job's own retention is from the server's (8 MiB) to the ended-jobs budget, else `400`; within it
/// the job keeps that much, where an ordinary one keeps 8 MiB. Red under `mut_retain_below_floor` and
/// `mut_retain_over_cap`.
#[tokio::test]
async fn a_job_keeps_the_retention_it_asked_for_within_the_floor_and_the_budget() {
    let execd = Execd::start(&[("EXECD_JOBS_ENDED_BYTES", "33554432")], &[]);
    let a = addr(&execd);
    let floor = 8u64 << 20;
    let cap = 32u64 << 20;
    for bad in [0, 1, floor - 1, cap + 1] {
        let r = start_with(a, "r", "true", json!({ "retain_bytes": bad })).await;
        assert_eq!(r.status, 400, "{bad}: {}", String::from_utf8_lossy(&r.body));
    }
    assert!(row(a, "r").await.is_none());
    // 12 MiB of output: the default keeps the last 8 MiB, a job that asked for 16 MiB keeps all of it.
    let script = "head -c 12582912 /dev/zero | tr '\\0' x; exit 0";
    let plain = start_with(a, "plain", script, json!({})).await;
    assert_eq!(plain.status, 200);
    let kept = start_with(a, "kept", script, json!({ "retain_bytes": 16u64 << 20 })).await;
    assert_eq!(kept.status, 200, "{}", String::from_utf8_lossy(&kept.body));
    let edge = start_with(a, "edge", "exit 0", json!({ "retain_bytes": cap })).await;
    assert_eq!(edge.status, 200);
    for id in ["plain", "kept"] {
        until_state(a, id, "ended").await;
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (p, k) = (
            row(a, "plain").await.unwrap(),
            row(a, "kept").await.unwrap(),
        );
        if p["outputEnd"] == 12_582_912 && k["outputEnd"] == 12_582_912 {
            assert!(
                p["outputStart"].as_u64().unwrap() > 0,
                "the default kept more than its retention: {p}"
            );
            assert_eq!(
                k["outputStart"], 0,
                "a job that asked for 16 MiB lost output: {k}"
            );
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the output never arrived: {p} {k}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// L10: the last run of a name keeps its output past the deadline that drops an ordinary ended job's, until the
/// next run of the name starts. Red under `mut_retention_drops_last_run` (the named job's output goes with the
/// plain one's).
#[tokio::test]
async fn the_last_run_of_a_name_is_kept_until_the_next_run() {
    let execd = Execd::start(
        &[("EXECD_JOB_OUTPUT_MS", "1"), ("EXECD_JOB_ENTRY_MS", "1")],
        &[],
    );
    let a = addr(&execd);
    let named = start_with(a, "n1", "echo run-one; exit 0", json!({ "name": "svc" })).await;
    assert_eq!(named.status, 200);
    let plain = start_with(a, "p1", "echo plain; exit 0", json!({})).await;
    assert_eq!(plain.status, 200);
    until_state(a, "n1", "ended").await;
    // Past the second the deadlines are due at: the plain job is gone (its entry is reaped), the named last
    // run is not.
    let deadline = Instant::now() + Duration::from_secs(20);
    while row(a, "p1").await.is_some() {
        assert!(Instant::now() < deadline, "the plain job was never reaped");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let n1 = row(a, "n1").await.expect("the last run's entry was reaped");
    assert!(
        n1["outputEnd"].as_u64().unwrap() > n1["outputStart"].as_u64().unwrap(),
        "the last run's output was dropped: {n1}"
    );
    // The next run: the first is an ordinary ended job now, and goes at its deadline.
    let next = start_with(a, "n2", "exec sleep 300", json!({ "name": "svc" })).await;
    assert_eq!(next.json()["run"], 2);
    let deadline = Instant::now() + Duration::from_secs(20);
    while row(a, "n1").await.is_some() {
        assert!(
            Instant::now() < deadline,
            "the run before the last was never reaped"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(row(a, "n2").await.is_some(), "the running run went");
    kill(a, "n2").await;
}

/// L10: a start of a name that fails after its admission (here: the command cannot be spawned) never started, so the
/// run before it is still the name's last and keeps its output past every deadline. Red under
/// `mut_last_demoted_unstarted` and when the run before is demoted at admission.
#[tokio::test]
async fn a_start_that_fails_leaves_the_run_before_it_the_last() {
    let execd = Execd::start(
        &[("EXECD_JOB_OUTPUT_MS", "1"), ("EXECD_JOB_ENTRY_MS", "1")],
        &[],
    );
    let a = addr(&execd);
    let first = start_with(a, "web1", "echo run-one; exit 0", json!({ "name": "web" })).await;
    assert_eq!(first.status, 200);
    until_state(a, "web1", "ended").await;
    let failed = post(
        a,
        &[],
        &json!({
            "command": "/nonexistent/beyond-no-such-binary",
            "job": { "op": "start", "scope": "s", "id": "web2", "name": "web", "hold": false },
        }),
    )
    .await;
    assert!(failed.status >= 400, "the start ran: {}", failed.status);
    assert!(
        row(a, "web2").await.is_none(),
        "the failed start left a row"
    );
    // An ordinary job that ends and is reaped wakes the sweeper after the failure: it looks at web1 then.
    let plain = start_with(a, "p1", "echo plain; exit 0", json!({})).await;
    assert_eq!(plain.status, 200);
    let deadline = Instant::now() + Duration::from_secs(20);
    while row(a, "p1").await.is_some() {
        assert!(Instant::now() < deadline, "the plain job was never reaped");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let w1 = row(a, "web1")
        .await
        .expect("the last run's entry was reaped");
    assert!(
        w1["outputEnd"].as_u64().unwrap() > w1["outputStart"].as_u64().unwrap(),
        "the last run's output was dropped by a start that never ran: {w1}"
    );
    // The failed start's run 2 was issued (its mark is durable before its spawn, and a mark never falls), so the next
    // start is run 3: a gap, never a run twice. The run before the failed one is still the last (above).
    let next = start_with(a, "web3", "exec sleep 300", json!({ "name": "web" })).await;
    assert_eq!(next.json()["run"], 3);
    kill(a, "web3").await;
}

/// The spool directory of the job whose mark is `mark`, under the jobs directory.
fn spool_of(jobs: &Path, mark: &str) -> PathBuf {
    for e in std::fs::read_dir(jobs).unwrap().flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        if name.starts_with("execd-spool-") && e.path().join(mark).is_dir() {
            return e.path().join(mark);
        }
    }
    panic!("no spool for {mark} under {jobs:?}");
}

/// The records of a job's `times` file: (ring offset, unix ns).
fn times_of(spool: &Path) -> Vec<(u64, u64)> {
    std::fs::read(spool.join("times"))
        .unwrap_or_default()
        .chunks_exact(16)
        .map(|r| {
            (
                u64::from_le_bytes(r[..8].try_into().unwrap()),
                u64::from_le_bytes(r[8..].try_into().unwrap()),
            )
        })
        .collect()
}

fn now_ns() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap()
}

fn sorted(t: &[(u64, u64)]) -> bool {
    t.windows(2).all(|w| w[0].0 < w[1].0 && w[0].1 <= w[1].1)
}

/// LG4, LG5: the tail records (offset, unix ns) for what it reads, in the job's spool, in order, and a restart
/// of execd (a crash, with the job writing through it) keeps what was there and continues it in order. The
/// decisions behind it (`mut_index_offsets_not_strict`, `mut_index_time_may_decrease`,
/// `mut_index_load_keeps_past_end`) are red in `crates/execd-jobs/tests/logs.rs` and in Verus; this is the
/// file, written and read back through the real binary.
#[tokio::test]
async fn the_time_index_is_written_with_the_output_and_survives_a_restart() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let jobs = root.path().join("jobs");
    std::fs::create_dir(&jobs).unwrap();
    let flag = root.path().join("go");
    let settings = [
        ("EXECD_STATE_DIR", state.to_str().unwrap()),
        ("EXECD_JOBS_DIR", jobs.to_str().unwrap()),
    ];
    let mut first = Execd::start(&settings, &[]);
    let a1 = addr(&first);
    // A line every 20 ms; after the flag, 60 more.
    let script = format!(
        "i=0; while [ $i -lt 25 ]; do echo before-$i; i=$((i+1)); sleep 0.02; done; \
         while [ ! -e {} ]; do sleep 0.05; done; i=0; while [ $i -lt 60 ]; do echo after-$i; i=$((i+1)); sleep 0.02; done; exec sleep 300",
        flag.display()
    );
    let t0 = now_ns();
    let r = start_with(a1, "t", &script, json!({ "name": "timed" })).await;
    let mark = r.json()["mark"].as_str().unwrap().to_string();
    // Wait for the first lines to be indexed.
    let spool = spool_of(&jobs, &mark);
    let deadline = Instant::now() + Duration::from_secs(10);
    let before = loop {
        let t = times_of(&spool);
        if t.len() >= 5 {
            break t;
        }
        assert!(Instant::now() < deadline, "no index: {t:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(sorted(&before), "{before:?}");
    assert_eq!(before[0].0, 0, "the first read starts at offset 0");
    let t1 = now_ns();
    assert!(
        before.iter().all(|e| e.1 >= t0 && e.1 <= t1),
        "a time outside the run: {before:?} not in {t0}..{t1}"
    );
    // The reads are a line apart: roughly one per 20 ms, never one per byte.
    tokio::time::sleep(Duration::from_millis(700)).await;
    let all_before = times_of(&spool);
    assert!(
        all_before.len() >= 10 && all_before.len() <= 40,
        "{}",
        all_before.len()
    );
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    std::fs::write(&flag, b"").unwrap();
    // The job writes while no execd runs.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let second = Execd::start(&settings, &[]);
    let a2 = addr(&second);
    let deadline = Instant::now() + Duration::from_secs(10);
    let after = loop {
        let t = times_of(&spool);
        let r = row(a2, "t").await;
        if t.len() > all_before.len() + 3
            && r.is_some_and(|r| r["outputEnd"].as_u64().unwrap() > 300)
        {
            break t;
        }
        assert!(
            Instant::now() < deadline,
            "no index after the restart: {t:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(sorted(&after), "{after:?}");
    // What was recorded before is still there, entry for entry.
    assert_eq!(&after[..all_before.len()], &all_before[..]);
    // And the entries are inside the output the job has.
    let end = row(a2, "t").await.unwrap()["outputEnd"].as_u64().unwrap();
    assert!(after.iter().all(|e| e.0 < end), "{after:?} past {end}");
    kill(a2, "t").await;
}
