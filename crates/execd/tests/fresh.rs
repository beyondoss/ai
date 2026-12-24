//! A follower with nobody waiting looks at its job's log once in a rest (P4 still holds): every answer that says
//! where the output ends looks for itself first. A line that is in the log when a read is asked for is in its
//! answer.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::path::Path;
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::http::post;
use support::rest::Rest;

/// Whether a segment under `dir` holds `line`.
fn in_log(dir: &Path, line: &[u8]) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().any(|e| {
        let path = e.path();
        if path.is_dir() {
            in_log(&path, line)
        } else {
            e.file_name().to_string_lossy().starts_with("seg.")
                && std::fs::read(&path).is_ok_and(|b| b.windows(line.len()).any(|w| w == line))
        }
    })
}

#[tokio::test]
async fn a_read_made_after_a_line_is_in_the_log_is_never_short() {
    let jobs = tempfile::tempdir().unwrap();
    let execd = Execd::start(&[("EXECD_JOBS_DIR", jobs.path().to_str().unwrap())], &[]);
    let a = execd.addr.into();
    let start = json!({ "command": "cat", "args": [],
        "job": { "op": "start", "scope": "s", "id": "j", "stdin_open": true, "hold": false } });
    let r = post(a, &[], &start).await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    let rest = Rest::new(a, None);
    let mut at = 0u64;
    for i in 0..1000u32 {
        let line = format!("line {i:05}\n");
        let data = base64::engine::general_purpose::STANDARD.encode(&line);
        let w = json!({ "command": "true", "job": { "op": "write", "scope": "s", "id": "j", "at": at, "data": data } });
        let r = post(a, &[], &w).await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        let end = at + line.len() as u64;
        let deadline = Instant::now() + Duration::from_secs(10);
        while !in_log(jobs.path(), line.as_bytes()) {
            assert!(Instant::now() < deadline, "line {i} never reached the log");
            std::thread::sleep(Duration::from_micros(100));
        }
        // One way of asking a time, so that none is helped by another's look.
        match i % 5 {
            0 => {
                let path = format!("/v1/jobs/j/output?scope=s&offset={at}");
                let v: Value = rest.call("GET", &path, &[], b"").await.json();
                assert_eq!(v["end"].as_u64(), Some(end), "line {i}: output {v}");
            }
            1 => {
                let l = json!({ "command": "true", "job": { "op": "list", "scope": "s" } });
                let v = post(a, &[], &l).await.json();
                assert_eq!(
                    v["jobs"][0]["outputEnd"].as_u64(),
                    Some(end),
                    "line {i}: list {v}"
                );
            }
            2 => {
                let v: Value = rest
                    .call("GET", "/v1/jobs/j?scope=s", &[], b"")
                    .await
                    .json();
                assert_eq!(v["outputEnd"].as_u64(), Some(end), "line {i}: get {v}");
            }
            3 => {
                let body = json!({ "seen": 0 });
                let v: Value = rest.json("PATCH", "/v1/jobs/j?scope=s", &body).await.json();
                assert_eq!(v["outputEnd"].as_u64(), Some(end), "line {i}: patch {v}");
            }
            _ => {
                let v: Value = rest
                    .call("GET", "/v1/logs?scope=s&job=j&tail=1", &[], b"")
                    .await
                    .json();
                let last = v["entries"]
                    .as_array()
                    .and_then(|e| e.iter().rfind(|e| e["type"] == "line"));
                assert_eq!(
                    last.and_then(|e| e["line"].as_str()),
                    Some(line.trim_end()),
                    "line {i}: tail {v}"
                );
            }
        }
        at = end;
    }
}
