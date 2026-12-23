//! `retire`, `commit`, `reopen` over the real server (RT1 to RT4; the decisions are
//! `execd_jobs::retire`'s, proven in Verus): an idle server shuts intake under a token, a busy one
//! answers busy and stays open, a committed token never reopens, and a lost token is refused.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use beyond_test_support::ports;
use serde_json::{Value, json};
use support::http::post;

async fn start(opts: impl FnOnce(&mut execd::Options)) -> (execd::Handle, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mut o = execd::Options::new(dir.path());
    opts(&mut o);
    let server = execd::serve(ports::tokio_listener().await, o).unwrap();
    (server, dir)
}

fn op(op: Value) -> Value {
    json!({ "command": "true", "job": op })
}

fn run() -> Value {
    json!({ "command": "true" })
}

#[tokio::test]
async fn an_idle_server_retires_refuses_exec_and_commits() {
    let (server, _dir) = start(|_| {}).await;
    let addr = server.local_addr();
    let a = post(
        addr,
        &[],
        &op(json!({ "op": "retire", "lease_ms": 60_000 })),
    )
    .await;
    assert_eq!(a.status, 200, "{}", a.json());
    assert_eq!(a.json()["idle"], json!(true));
    let token = a.json()["token"].as_u64().expect("token");

    // Intake is shut: an exec is refused and holds nothing.
    let e = post(addr, &[], &run()).await;
    assert_eq!(e.status, 503, "an exec was admitted by a retired server");
    assert_eq!(server.activity().in_flight, 0);

    // A wrong token is refused; the held one commits, twice (a retried commit).
    let c = post(
        addr,
        &[],
        &op(json!({ "op": "commit", "token": token + 1 })),
    )
    .await;
    assert_eq!(c.status, 409);
    for _ in 0..2 {
        let c = post(addr, &[], &op(json!({ "op": "commit", "token": token }))).await;
        assert_eq!(c.status, 200, "{}", c.json());
    }
    let e = post(addr, &[], &run()).await;
    assert_eq!(e.status, 503, "a committed server admitted an exec");
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[tokio::test]
async fn a_reopened_token_is_lost_and_exec_runs_again() {
    let (server, _dir) = start(|_| {}).await;
    let addr = server.local_addr();
    let a = post(addr, &[], &op(json!({ "op": "retire" }))).await;
    let token = a.json()["token"].as_u64().expect("token");
    let r = post(addr, &[], &op(json!({ "op": "reopen", "token": token }))).await;
    assert_eq!((r.status, r.json()["reopened"].clone()), (200, json!(true)));
    let e = post(addr, &[], &run()).await;
    assert_eq!(e.status, 200, "reopened intake refused an exec");
    let c = post(addr, &[], &op(json!({ "op": "commit", "token": token }))).await;
    assert_eq!(c.status, 409, "a reopened token committed");
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[tokio::test]
async fn a_lease_that_runs_out_reopens_and_loses_the_token() {
    let (server, _dir) = start(|_| {}).await;
    let addr = server.local_addr();
    let a = post(addr, &[], &op(json!({ "op": "retire", "lease_ms": 1 }))).await;
    let token = a.json()["token"].as_u64().expect("token");
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let e = post(addr, &[], &run()).await;
    assert_eq!(e.status, 200, "an expired lease kept intake shut");
    let c = post(addr, &[], &op(json!({ "op": "commit", "token": token }))).await;
    assert_eq!(c.status, 409, "an expired token committed");
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[tokio::test]
async fn a_running_job_or_foreign_work_is_busy_and_stays_open() {
    let foreign = Arc::new(AtomicUsize::new(0));
    let f = foreign.clone();
    let (server, _dir) = start(|o| {
        o.foreign_work = Some(Arc::new(move || Ok(f.load(Ordering::SeqCst))));
    })
    .await;
    let addr = server.local_addr();
    foreign.store(1, Ordering::SeqCst);
    let a = post(addr, &[], &op(json!({ "op": "retire" }))).await;
    assert_eq!(a.json()["idle"], json!(false), "foreign work read as idle");
    assert_eq!(post(addr, &[], &run()).await.status, 200);
    foreign.store(0, Ordering::SeqCst);

    let s = post(
        addr,
        &[],
        &json!({ "command": "sleep", "args": ["30"], "timeout_ms": 60_000,
                 "job": { "op": "start", "scope": "s", "id": "k", "hold": false, "label": "" } }),
    )
    .await;
    assert_eq!(s.status, 200, "{}", s.json());
    let a = post(addr, &[], &op(json!({ "op": "retire" }))).await;
    assert_eq!(
        (a.status, a.json()["idle"].clone()),
        (200, json!(false)),
        "{}",
        a.json()
    );
    assert_eq!(
        post(addr, &[], &run()).await.status,
        200,
        "busy left intake shut"
    );
    post(
        addr,
        &[],
        &op(json!({ "op": "kill", "scope": "s", "ids": ["k"], "remove": true, "grace_ms": 100 })),
    )
    .await;

    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[tokio::test]
async fn a_foreign_count_that_fails_reopens_and_is_a_500() {
    let (server, _dir) = start(|o| {
        o.foreign_work = Some(Arc::new(|| Err("no /proc".into())));
    })
    .await;
    let addr = server.local_addr();
    let a = post(addr, &[], &op(json!({ "op": "retire" }))).await;
    assert_eq!(a.status, 500);
    assert_eq!(
        post(addr, &[], &run()).await.status,
        200,
        "a failed retire left intake shut"
    );
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}
