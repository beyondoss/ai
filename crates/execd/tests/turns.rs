//! A keeper reads a loud pipe several times in a row (`execd_jobs::turn`), and never past the program's other
//! stream: a line on stderr, written while stdout floods, is kept before the stdout written after it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::Execd;
use support::http::post;
use support::points::Points;
use support::rest::Rest;

#[tokio::test]
async fn a_turn_does_not_carry_stdout_past_stderr() {
    let points = Points::new();
    // The held write below does not end its turn.
    points.set("keeper.turn", 1);
    let execd = Execd::start(&[], &[points.env()]);
    let a = execd.addr.into();
    let dir = tempfile::tempdir().unwrap();
    // One write each, of a whole pipe.
    for name in ["a", "b", "c"] {
        let mut chunk = name.repeat(65535);
        chunk.push('\n');
        std::fs::write(dir.path().join(name), chunk).unwrap();
    }
    let marker = dir.path().join("marker");
    let script = format!(
        "cd {} && dd if=a bs=65536 status=none && sleep 0.3 && dd if=b bs=65536 status=none && echo E >&2 \
         && touch marker && dd if=c bs=65536 status=none",
        dir.path().display()
    );
    // The first record's write is held, so that the program is ahead of its keeper.
    points.hold("log.append");
    let start = json!({ "command": "sh", "args": ["-c", script],
        "job": { "op": "start", "scope": "s", "id": "j", "hold": false } });
    assert_eq!(post(a, &[], &start).await.status, 200);
    points.reached("log.append", 1).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while !marker.exists() {
        assert!(
            Instant::now() < deadline,
            "the program did not get to its stderr"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    points.release("log.append");
    let rest = Rest::new(a, None);
    let deadline = Instant::now() + Duration::from_secs(10);
    let lines = loop {
        let v: Value = rest
            .call("GET", "/v1/logs?scope=s&job=j&limit=100", &[], b"")
            .await
            .json();
        let lines: String = v["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["type"] == "line")
            .map(|e| e["line"].as_str().unwrap().chars().next().unwrap())
            .collect();
        if lines.len() == 4 {
            break lines;
        }
        assert!(Instant::now() < deadline, "not every line came: {lines}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(lines, "aEbc");
}
