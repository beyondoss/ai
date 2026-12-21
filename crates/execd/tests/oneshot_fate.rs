//! A one-shot command is one-shot: when its answer is sent, everything it started is stopped (in its
//! group, or gone from it by `setsid`), and the answer names each in `background`. A command that
//! left nothing running has no such field.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::time::Duration;

use beyond_test_support::ports;
use serde_json::{Value, json};
use support::http::post;

async fn run(script: &str) -> Value {
    let dir = tempfile::tempdir().unwrap();
    let server = execd::serve(
        ports::tokio_listener().await,
        execd::Options::new(dir.path()),
    )
    .unwrap();
    let a = post(
        server.local_addr(),
        &[],
        &json!({ "command": "sh", "args": ["-c", script], "timeout_ms": 30000 }),
    )
    .await;
    assert_eq!(a.status, 200);
    let body = a.json();
    server.shutdown().await;
    body
}

/// The live (non-zombie) processes whose command line holds `needle`.
fn alive(needle: &str) -> Vec<u32> {
    let me = std::process::id();
    std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter_map(|e| e.file_name().to_str()?.parse::<u32>().ok())
        .filter(|&p| p != me)
        .filter(|&p| {
            let cmd = std::fs::read(format!("/proc/{p}/cmdline")).unwrap_or_default();
            let stat = std::fs::read_to_string(format!("/proc/{p}/stat")).unwrap_or_default();
            let zombie = stat
                .rsplit_once(')')
                .is_some_and(|(_, r)| r.trim_start().starts_with('Z'));
            !zombie && String::from_utf8_lossy(&cmd).contains(needle)
        })
        .collect()
}

async fn check(tag: &str, bg: &str) {
    // The server is a shell loop whose argv0 is `sh`; its command line carries `tag`.
    let loop_ =
        format!("i=0; while [ $i -lt 2000 ]; do echo {tag}$i; i=$((i+1)); sleep 0.05; done");
    let body = run(&format!("{bg}sh -c '{loop_}' & echo launched")).await;
    let named = body["background"]
        .as_array()
        .unwrap_or_else(|| panic!("no `background` in {body}"));
    assert!(!named.is_empty(), "{body}");
    for n in named {
        assert!(n["pid"].as_u64().unwrap() > 0, "{body}");
        assert!(!n["argv0"].as_str().unwrap().is_empty(), "{body}");
    }
    assert!(named.iter().any(|n| n["argv0"] == "sh"), "{body}");
    // It is gone when the answer arrives; allow the reaper a moment, not a second.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        alive(tag).is_empty(),
        "the server is still running: {:?}",
        alive(tag)
    );
}

#[tokio::test]
async fn a_backgrounded_server_is_stopped_and_named() {
    check("fateplain", "").await;
}

#[tokio::test]
async fn a_setsid_server_is_stopped_and_named() {
    check("fatesetsid", "setsid ").await;
}

#[tokio::test]
async fn a_command_that_leaves_nothing_has_no_background_field() {
    let body = run("echo hi").await;
    assert_eq!(body["exit_code"], 0);
    assert!(body.get("background").is_none(), "{body}");
}
