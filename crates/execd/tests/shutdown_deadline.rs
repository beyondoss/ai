//! A host gives its shutdown a deadline (`Handle::shutdown(by)`): on a disk too slow to save anything, with
//! `by` near or already past, every job ends, the call returns, and the next execd lists none as running.
//! The host is this test binary run again, so that the fault director's variable is its own.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::io::{BufReader, Write as _};
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::Execd;
use support::http::post;
use support::points::Points;

const HOST: &str = "EXECD_TEST_HOST_STATE";
/// How far from the call the host's deadline is, in milliseconds; negative: already past.
const BY_MS: &str = "EXECD_TEST_HOST_BY_MS";
const TEST: &str = "a_shutdown_with_a_short_deadline_returns_by_it_and_leaves_no_job_running";

/// Serve until a line arrives on stdin, then shut down and say how long that took.
async fn host(state: String) {
    let root = tempfile::tempdir().unwrap();
    let mut o = execd::Options::new(root.path());
    o.state_dir = Some(state.into());
    o.helper_exe = Some(env!("CARGO_BIN_EXE_execd").into());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    println!("\nADDR {}", listener.local_addr().unwrap());
    let server = execd::serve(listener, o).unwrap();
    tokio::task::spawn_blocking(|| std::io::stdin().read_line(&mut String::new()))
        .await
        .unwrap()
        .unwrap();
    let ms: i64 = std::env::var(BY_MS).unwrap().parse().unwrap();
    let asked = Instant::now();
    let off = Duration::from_millis(ms.unsigned_abs());
    let by = if ms < 0 { asked - off } else { asked + off };
    server.shutdown(by).await;
    println!("\nTOOK {}", asked.elapsed().as_millis());
    // Not through the runtime's drop, which waits for whatever the slow disk still holds.
    std::process::exit(0);
}

fn said(out: &mut impl std::io::BufRead, what: &str) -> String {
    let mut line = String::new();
    loop {
        line.clear();
        assert!(
            out.read_line(&mut line).unwrap() > 0,
            "the host ended before {what}"
        );
        if let Some(rest) = line.trim().strip_prefix(what) {
            return rest.trim().to_string();
        }
    }
}

fn running(cmd: &str) -> usize {
    std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter(|e| {
            let line = std::fs::read(e.path().join("cmdline")).unwrap_or_default();
            let words: Vec<_> = line.split(|&b| b == 0).filter(|w| !w.is_empty()).collect();
            words.join(&b' ') == cmd.as_bytes()
        })
        .count()
}

async fn job(addr: SocketAddr, op: Value) -> Value {
    let a = post(addr, &[], &json!({ "command": "true", "job": op })).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

#[tokio::test]
async fn a_shutdown_with_a_short_deadline_returns_by_it_and_leaves_no_job_running() {
    if let Ok(state) = std::env::var(HOST) {
        return host(state).await;
    }
    for (by_ms, sleep) in [(300, "sleep 1234.0625"), (-1000, "sleep 1234.03125")] {
        let state = tempfile::tempdir().unwrap();
        let ledger = state.path().join("ledger");
        let points = Points::new();
        let (key, value) = points.env();
        let mut host = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--nocapture"])
            .env(HOST, &ledger)
            .env(BY_MS, by_ms.to_string())
            .env(key, value)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut out = BufReader::new(host.stdout.take().unwrap());
        let addr: SocketAddr = said(&mut out, "ADDR").parse().unwrap();
        for i in 0..8 {
            let body = json!({
                "command": "sh", "args": ["-c", format!("echo 1; exec {sleep}")],
                "job": { "op": "start", "scope": "s", "id": format!("j{i}"), "hold": false },
            });
            assert_eq!(post(addr, &[], &body).await.status, 200);
        }
        points.slow("fsync", Duration::from_secs(20));
        writeln!(host.stdin.take().unwrap(), "stop").unwrap();
        let took: u64 = said(&mut out, "TOOK").parse().unwrap();
        assert!(
            took < 1500,
            "by {by_ms} ms away: the shutdown took {took} ms"
        );
        assert!(host.wait().unwrap().success());
        let deadline = Instant::now() + Duration::from_secs(5);
        while running(sleep) > 0 {
            assert!(
                Instant::now() < deadline,
                "by {by_ms}: a job outlived the shutdown"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let second = Execd::start(&[("EXECD_STATE_DIR", ledger.to_str().unwrap())], &[]);
        let listed = job(
            SocketAddr::V4(second.addr),
            json!({"op":"list","scope":"s"}),
        )
        .await;
        let rows = listed["jobs"].as_array().unwrap();
        assert_eq!(rows.len(), 8, "{listed}");
        assert!(rows.iter().all(|j| j["state"] != "running"), "{listed}");
    }
}
