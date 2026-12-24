//! A stale mark never acts on the replacement (M1, K2). A job id reused after a `remove` names a new
//! incarnation with a new mark; `read`, `keep`/`seen`, `kill` (with and without `remove`) and the REST
//! routes over them (`output?mark=`, `PATCH`, `stop`, `signal`, `stdin`) answer the old mark with the existing vocabulary
//! ("gone" / 404, `mismatch`, `409 mark_mismatch`) and change nothing. The mark is checked against the
//! very job, under its lock; a kill that removes takes the cells the guard let through, not the id again.
//! Red on a binary built with `mut_mark_guard_skipped`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::Execd;
use support::http::post;
use support::points::Points;
use support::rest::{Rest, assert_error};

async fn rpc(addr: SocketAddr, op: Value) -> (u16, Value) {
    let a = post(addr, &[], &json!({ "command": "true", "job": op })).await;
    (a.status, a.json())
}

async fn row(addr: SocketAddr, id: &str) -> Value {
    let (_, v) = rpc(addr, json!({"op":"list","scope":"mg"})).await;
    v["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|j| j["id"] == id)
        .cloned()
        .unwrap_or_else(|| panic!("no job {id} in {v}"))
}

#[tokio::test]
async fn a_stale_mark_never_reads_keeps_or_kills_the_replacement() {
    let execd = Execd::start(&[], &[]);
    let addr = SocketAddr::V4(execd.addr);
    let rest = Rest::new(execd.addr.into(), None);

    // The old incarnation ends and is removed; the id is reused.
    let old = post(
        addr,
        &[],
        &json!({"command":"true","job":{"op":"start","scope":"mg","id":"j"}}),
    )
    .await
    .json();
    let old_mark = old["mark"].as_str().unwrap().to_string();
    let deadline = Instant::now() + Duration::from_secs(20);
    while row(addr, "j").await["state"] != "ended" {
        assert!(Instant::now() < deadline, "the old job never ended");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let (_, r) = rpc(
        addr,
        json!({"op":"remove","scope":"mg","ids":["j"],"marks":{"j":old_mark}}),
    )
    .await;
    assert_eq!(r, json!({"running":[],"mismatch":[]}));
    let new = post(
        addr,
        &[],
        &json!({"command":"sh","args":["-c","printf replacement; exec sleep 60"],
            "job":{"op":"start","scope":"mg","id":"j"}}),
    )
    .await
    .json();
    let new_mark = new["mark"].as_str().unwrap().to_string();
    assert_ne!(old_mark, new_mark);
    let deadline = Instant::now() + Duration::from_secs(20);
    while row(addr, "j").await["outputEnd"] != 11 {
        assert!(Instant::now() < deadline, "the replacement printed nothing");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // RPC read: gone, no bytes of the replacement.
    let (_, stale) = rpc(
        addr,
        json!({"op":"read","scope":"mg","id":"j","mark":old_mark,"offset":0,"max":128}),
    )
    .await;
    assert_eq!(stale["state"], "gone", "{stale}");
    assert!(stale["data"].as_str().is_none_or(str::is_empty), "{stale}");
    let (_, fresh) = rpc(
        addr,
        json!({"op":"read","scope":"mg","id":"j","mark":new_mark,"offset":0,"max":128}),
    )
    .await;
    assert_eq!(fresh["data"], "cmVwbGFjZW1lbnQ=");

    // RPC keep: refused as no such job; the replacement is not kept.
    let (status, _) = rpc(
        addr,
        json!({"op":"keep","scope":"mg","id":"j","num":42,"kind":"task","mark":old_mark}),
    )
    .await;
    assert_eq!(status, 404);
    let (status, _) = rpc(
        addr,
        json!({"op":"seen","scope":"mg","id":"j","offset":7,"mark":old_mark}),
    )
    .await;
    assert_eq!(status, 404);
    let r = row(addr, "j").await;
    assert_eq!(r["num"], Value::Null, "{r}");
    assert_eq!(r["seen"], 0, "{r}");

    // RPC kill, with and without remove: reported, nothing stopped or taken.
    for remove in [false, true] {
        let (_, k) = rpc(
            addr,
            json!({"op":"kill","scope":"mg","ids":["j"],"marks":{"j":old_mark},
                "remove":remove,"grace_ms":50}),
        )
        .await;
        assert_eq!(
            k,
            json!({"survivors":[],"mismatch":["j"]}),
            "remove={remove}"
        );
        assert_eq!(row(addr, "j").await["state"], "running");
    }

    // REST: the same, in REST's words.
    let a = rest
        .call(
            "GET",
            &format!("/v1/jobs/j/output?scope=mg&mark={old_mark}"),
            &[],
            b"",
        )
        .await;
    assert_error(&a, 404, "job_not_found");
    let a = rest
        .json(
            "PATCH",
            "/v1/jobs/j?scope=mg",
            &json!({"kept":true,"mark":old_mark}),
        )
        .await;
    assert_error(&a, 409, "mark_mismatch");
    let a = rest
        .json(
            "POST",
            "/v1/jobs/j/stop?scope=mg",
            &json!({"mark":old_mark,"grace_ms":50}),
        )
        .await;
    assert_error(&a, 409, "mark_mismatch");
    let r = row(addr, "j").await;
    assert_eq!(r["state"], "running", "{r}");
    assert_eq!(r["num"], Value::Null, "{r}");

    // The current mark reaches the job: every guard lets its own incarnation through.
    let a = rest
        .json(
            "PATCH",
            "/v1/jobs/j?scope=mg",
            &json!({"kept":true,"num":42,"mark":new_mark}),
        )
        .await;
    assert_eq!(a.status, 200, "{:?}", String::from_utf8_lossy(&a.body));
    assert_eq!(row(addr, "j").await["num"], 42);
    let a = rest
        .json(
            "POST",
            "/v1/jobs/j/stop?scope=mg",
            &json!({"mark":new_mark,"grace_ms":50}),
        )
        .await;
    assert_eq!(a.status, 200, "{:?}", String::from_utf8_lossy(&a.body));
    assert_eq!(row(addr, "j").await["state"], "ended");
}

/// `signal`, `stdin` and a resize name their job by `mark` too: another incarnation's mark is
/// `409 mark_mismatch`, and the replacement keeps its size, its stdin and its life.
#[tokio::test]
async fn a_stale_mark_never_resizes_writes_to_or_signals_the_replacement() {
    let execd = Execd::start(&[], &[]);
    let addr = SocketAddr::V4(execd.addr);
    let rest = Rest::new(execd.addr.into(), None);

    let old_mark = start_sleeper(addr).await;
    let gone = format!("/v1/jobs/j?scope=mg&mark={old_mark}&grace_ms=50");
    assert_eq!(rest.call("DELETE", &gone, &[], b"").await.status, 204);
    let new = post(
        addr,
        &[],
        &json!({"command":"cat","job":{"op":"start","scope":"mg","id":"j",
            "pty":{"cols":80,"rows":24}}}),
    )
    .await
    .json();
    let new_mark = new["mark"].as_str().unwrap().to_string();
    assert_ne!(old_mark, new_mark);

    let patch = |mark: &str| json!({"pty":{"cols":11,"rows":7},"mark":mark});
    let a = rest
        .json("PATCH", "/v1/jobs/j?scope=mg", &patch(&old_mark))
        .await;
    assert_error(&a, 409, "mark_mismatch");
    assert_eq!(row(addr, "j").await["pty"]["cols"], 80);
    let stdin = |mark: &str| format!("/v1/jobs/j/stdin?scope=mg&at=0&mark={mark}");
    let a = rest
        .call("POST", &stdin(&old_mark), &[], b"INJECTED\n")
        .await;
    assert_error(&a, 409, "mark_mismatch");
    let signal = |mark: &str| json!({"signal":"SIGKILL","mark":mark});
    let a = rest
        .json("POST", "/v1/jobs/j/signal?scope=mg", &signal(&old_mark))
        .await;
    assert_error(&a, 409, "mark_mismatch");
    let r = row(addr, "j").await;
    assert_eq!(r["state"], "running", "{r}");
    assert_eq!(r["outputEnd"], 0, "{r}");

    // Its own mark reaches it.
    let a = rest
        .json("PATCH", "/v1/jobs/j?scope=mg", &patch(&new_mark))
        .await;
    assert_eq!(a.status, 200, "{:?}", String::from_utf8_lossy(&a.body));
    assert_eq!(row(addr, "j").await["pty"]["cols"], 11);
    let a = rest.call("POST", &stdin(&new_mark), &[], b"hi\n").await;
    assert_eq!(a.status, 200, "{:?}", String::from_utf8_lossy(&a.body));
    assert_eq!(a.json()["written"], 3);
    let a = rest
        .json("POST", "/v1/jobs/j/signal?scope=mg", &signal(&new_mark))
        .await;
    assert_eq!(a.status, 204, "{:?}", String::from_utf8_lossy(&a.body));
}

// ------------------------------------------------------------------ the answer is the guarded job's

/// A server that holds every request at `point`.
fn parked(point: &str) -> (Execd, Points) {
    let points = Points::new();
    points.hold(point);
    let execd = Execd::start(&[], &[points.env()]);
    (execd, points)
}

async fn start_sleeper(addr: SocketAddr) -> String {
    post(
        addr,
        &[],
        &json!({"command":"sleep","args":["60"],"job":{"op":"start","scope":"mg","id":"j"}}),
    )
    .await
    .json()["mark"]
        .as_str()
        .unwrap()
        .to_string()
}

/// With the request parked after its effect, the old incarnation is removed and a replacement starts
/// under the id; returns the replacement's mark.
async fn replace_while_parked(
    rest: &Rest,
    addr: SocketAddr,
    (points, point): (&Points, &str),
    old_mark: &str,
) -> String {
    points.reached(point, 1).await;
    // The removal and the replacement pass the point the request is held at.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let a = rest
            .call(
                "DELETE",
                &format!("/v1/jobs/j?scope=mg&mark={old_mark}&grace_ms=50"),
                &[],
                b"",
            )
            .await;
        if a.status == 204 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the old job was not removed: {}",
            a.status
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let new_mark = start_sleeper(addr).await;
    assert_ne!(old_mark, new_mark);
    points.release(point);
    new_mark
}

/// A `PATCH` whose mark was current answers the row of the job it patched, even when the job is removed
/// and a replacement starts before the answer is made (the row is built under the patch's lock).
#[tokio::test]
async fn a_patch_answers_the_job_it_patched_not_a_replacement() {
    let (execd, hold) = parked("patch.answer");
    let addr = SocketAddr::V4(execd.addr);
    let rest = Rest::new(execd.addr.into(), None);
    let old_mark = start_sleeper(addr).await;
    let patching = {
        let (rest, m) = (rest.clone(), old_mark.clone());
        tokio::spawn(async move {
            rest.json(
                "PATCH",
                "/v1/jobs/j?scope=mg",
                &json!({"kept":true,"num":7,"mark":m}),
            )
            .await
        })
    };
    let new_mark = replace_while_parked(&rest, addr, (&hold, "patch.answer"), &old_mark).await;
    let a = patching.await.unwrap();
    assert_eq!(a.status, 200, "{:?}", String::from_utf8_lossy(&a.body));
    let v = a.json();
    assert_eq!(v["mark"], old_mark, "the answer is the patched job's: {v}");
    assert_ne!(v["mark"], new_mark);
    assert_eq!(v["num"], 7, "{v}");
}

/// A successful `stop` answers once its own job has ended, even when that job is removed and a replacement
/// runs before the wait: the wait is on the stopped job, not on the id (the replacement never ends in time).
#[tokio::test]
async fn a_stop_waits_for_the_job_it_stopped_not_a_replacement() {
    let (execd, hold) = parked("stop.answer");
    let addr = SocketAddr::V4(execd.addr);
    let rest = Rest::new(execd.addr.into(), None);
    let old_mark = start_sleeper(addr).await;
    let stopping = {
        let (rest, m) = (rest.clone(), old_mark.clone());
        tokio::spawn(async move {
            rest.json(
                "POST",
                "/v1/jobs/j/stop?scope=mg",
                &json!({"mark":m,"grace_ms":50}),
            )
            .await
        })
    };
    replace_while_parked(&rest, addr, (&hold, "stop.answer"), &old_mark).await;
    let a = tokio::time::timeout(Duration::from_secs(10), stopping)
        .await
        .expect("the stop waited on the replacement")
        .unwrap();
    assert_eq!(a.status, 200, "{:?}", String::from_utf8_lossy(&a.body));
    assert_eq!(a.json()["survivors"], json!([]));
    assert_eq!(row(addr, "j").await["state"], "running");
}
