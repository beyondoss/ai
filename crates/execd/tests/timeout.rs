//! A one-shot request enforces `timeout_ms`: at the deadline the whole group is killed and the request answered
//! `200` with `exit_code` 124 and stderr ending in `command exceeded its timeout`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::time::{Duration, Instant};

use base64::Engine as _;
use beyond_test_support::ports;
use serde_json::json;
use support::http::post;

async fn start() -> (execd::Handle, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let server = execd::serve(
        ports::tokio_listener().await,
        execd::Options::new(dir.path()),
    )
    .unwrap();
    (server, dir)
}

#[tokio::test]
async fn a_hung_command_is_killed_with_its_group_and_answered_124() {
    let (server, dir) = start().await;
    let marker = dir.path().join("grandchild");
    // The deadline runs from the spawn, not from the command's first output: the command has to be
    // started, and to have printed both lines, before it. On a machine whose cores are all busy that
    // takes the better part of a second, so the deadline is long next to it (a deadline of 500 ms
    // answered an empty stdout whenever `sh` had not run its two `echo`s by then).
    let script = format!(
        "echo partial; echo oops >&2; (sleep 4; touch '{}') & sleep 60",
        marker.display()
    );
    let t0 = Instant::now();
    let a = post(
        server.local_addr(),
        &[],
        &json!({ "command": "sh", "args": ["-c", script], "timeout_ms": 3000 }),
    )
    .await;
    let took = t0.elapsed();
    assert_eq!(a.status, 200);
    assert!(took < Duration::from_secs(10), "{took:?}");
    let body = a.json();
    assert_eq!(body["exit_code"], 124);
    assert_eq!(body["timed_out"], true);
    let b = |v: &serde_json::Value| {
        String::from_utf8(
            base64::engine::general_purpose::STANDARD
                .decode(v.as_str().unwrap())
                .unwrap(),
        )
        .unwrap()
    };
    assert_eq!(b(&body["stdout"]), "partial\n");
    let stderr = b(&body["stderr"]);
    assert!(
        stderr.starts_with("oops\n") && stderr.ends_with("command exceeded its timeout"),
        "{stderr:?}"
    );
    // The backgrounded grandchild died with the group: its marker never appears.
    tokio::time::sleep(Duration::from_millis(4500)).await;
    assert!(!marker.exists(), "the grandchild outlived the timeout");
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

/// The order the test above must not depend on, forced: output the command has not produced by the
/// deadline is not in the answer, so a deadline shorter than the command's start is an empty stdout.
#[tokio::test]
async fn output_not_printed_by_the_deadline_is_not_in_the_answer() {
    let (server, _dir) = start().await;
    let a = post(
        server.local_addr(),
        &[],
        &json!({ "command": "sh", "args": ["-c", "sleep 30; echo late"], "timeout_ms": 300 }),
    )
    .await;
    assert_eq!(a.status, 200);
    let body = a.json();
    assert_eq!(body["exit_code"], 124);
    assert_eq!(body["stdout"], "");
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[tokio::test]
async fn a_command_that_finishes_in_time_is_unaffected_and_no_timeout_means_no_deadline() {
    let (server, _dir) = start().await;
    let addr = server.local_addr();
    let a = post(
        addr,
        &[],
        &json!({ "command": "sh", "args": ["-c", "echo hi; exit 3"], "timeout_ms": 5000 }),
    )
    .await;
    assert_eq!(
        a.json(),
        json!({ "exit_code": 3, "stdout": "aGkK", "stderr": "" })
    );
    // No `timeout_ms`: it runs as long as it takes.
    let a = post(
        addr,
        &[],
        &json!({ "command": "sh", "args": ["-c", "sleep 1; echo done"] }),
    )
    .await;
    assert_eq!(a.json()["stdout"], "ZG9uZQo=");
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

/// 124 is also a status a program can exit with by itself, so only `timed_out` says the limit ended it.
#[tokio::test]
async fn a_command_that_exits_124_itself_is_not_reported_as_timed_out() {
    let (server, _dir) = start().await;
    let a = post(
        server.local_addr(),
        &[],
        &json!({ "command": "sh", "args": ["-c", "exit 124"], "timeout_ms": 30000 }),
    )
    .await;
    assert_eq!(a.status, 200);
    let body = a.json();
    assert_eq!(body["exit_code"], 124);
    assert_eq!(body.get("timed_out"), None);
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}
