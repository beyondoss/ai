//! Time across a sleep. A machine that slept wakes with its wall clock set forward and its monotonic
//! clock where it was, so anything that ages is judged by the wall clock too. This **steps the
//! machine's clock** (`sudo -n date -s`), so it runs only when asked, in a disposable VM:
//! `cargo test -p beyond-execd --test wallclock -- --ignored`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::process::Command;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use support::Execd;
use support::http::{Answer, post};

async fn op(e: &Execd, op: Value) -> Answer {
    post(
        SocketAddr::V4(e.addr),
        &[],
        &json!({ "command": "true", "job": op }),
    )
    .await
}

/// Set the wall clock `by` seconds from where it is.
fn step(by: i64) {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let to = i64::try_from(now.as_secs()).unwrap() + by;
    let done = Command::new("sudo")
        .args(["-n", "date", "-s", &format!("@{to}")])
        .status()
        .unwrap();
    assert!(done.success(), "cannot set the clock");
}

#[tokio::test]
#[ignore = "steps the machine's clock: run it in a disposable VM"]
async fn a_wall_clock_that_jumped_ages_output_and_the_retirement_lease() {
    // Retention: output kept 10 minutes is gone once the wall says an hour has passed.
    let e = Execd::start(&[("EXECD_JOB_OUTPUT_MS", "600000")], &[]);
    let start = json!({
        "command": "echo", "args": ["hello"],
        "job": { "op": "start", "scope": "s", "id": "j", "hold": false },
    });
    assert_eq!(post(SocketAddr::V4(e.addr), &[], &start).await.status, 200);
    let read = json!({"op":"read","scope":"s","id":"j","offset":0,"max":100});
    let deadline = Instant::now() + Duration::from_secs(10);
    while op(&e, read.clone()).await.json()["state"] != "ended" {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Long enough for the sweeper to have armed its wait.
    tokio::time::sleep(Duration::from_millis(300)).await;
    step(3600);
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut dropped = false;
    while !dropped && Instant::now() < deadline {
        dropped = op(&e, read.clone()).await.json()["offset"] == 6;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    step(-3600);
    assert!(dropped, "output outlived its time");

    // The lease: a retire never committed, then a sleep, does not leave the server shut.
    let idle = op(&e, json!({"op":"retire","lease_ms":600_000}))
        .await
        .json();
    assert_eq!(idle["idle"], true, "{idle}");
    assert_eq!(op(&e, read.clone()).await.status, 503);
    step(3600);
    let after = op(&e, read.clone()).await.status;
    step(-3600);
    assert_eq!(after, 200, "still retiring after its lease");
}
