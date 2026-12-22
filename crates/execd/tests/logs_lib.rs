//! `Handle::logs`: the `logs` op read in-process, with no HTTP (a host embedding execd reads a sandbox's logs
//! this way). It is the op's own reader, so the op's tests (`job_logs_op.rs`) hold the merge, the filters and the
//! cursor; these hold what the library call adds: the frames arrive over the receiver, a cursor resumes with no gap
//! and no duplicate, the gap says its bytes, a follow follows, and a query execd refuses is a `LogsError`.
//!
//! ```sh
//! cargo test -p beyond-execd --test logs_lib
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::time::{Duration, Instant};

use beyond_test_support::ports;
use execd::LogsQuery;
use serde_json::{Value, json};
use support::http::post;
use support::rest::Rest;
use tokio::sync::mpsc::Receiver;

async fn start() -> (execd::Handle, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let server = execd::serve(
        ports::tokio_listener().await,
        execd::Options::new(dir.path()),
    )
    .unwrap();
    (server, dir)
}

async fn job(server: &execd::Handle, name: &str, script: &str) {
    let r = post(
        server.local_addr(),
        &[],
        &json!({ "command": "sh", "args": ["-c", script],
                 "job": { "op": "start", "scope": "s", "id": name, "name": name, "hold": false } }),
    )
    .await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
}

async fn ended(server: &execd::Handle) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while server.activity().jobs_alive != 0 {
        assert!(Instant::now() < deadline, "the job did not end");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn query() -> LogsQuery {
    LogsQuery {
        scope: Some("s".into()),
        ..LogsQuery::default()
    }
}

/// What a read gave: its frames, and the last cursor.
#[derive(Default)]
struct Got {
    frames: Vec<Value>,
    cursor: Option<String>,
}

impl Got {
    fn take(&mut self, batch: &[u8]) {
        for l in batch.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
            let f: Value = serde_json::from_slice(l).unwrap();
            if let Some(c) = f.get("cursor").and_then(Value::as_str) {
                self.cursor = Some(c.to_string());
            }
            self.frames.push(f);
        }
    }
    fn lines(&self) -> Vec<&Value> {
        self.frames.iter().filter(|f| f["type"] == "line").collect()
    }
    fn events(&self, kind: &str) -> Vec<&Value> {
        self.frames.iter().filter(|f| f["type"] == kind).collect()
    }
}

/// A non-follow read, to its end.
async fn drain(mut rx: Receiver<bytes::Bytes>) -> Got {
    let mut got = Got::default();
    while let Some(b) = rx.recv().await {
        got.take(&b);
    }
    got
}

fn numbers(lines: &[&Value]) -> Vec<u64> {
    lines
        .iter()
        .map(|l| {
            l["line"]
                .as_str()
                .unwrap()
                .trim_start_matches("n")
                .parse()
                .unwrap()
        })
        .collect()
}

/// A cursor from one read resumes the next: every line once, `started` and `exited` once, no gap, and each
/// line carries its job's name, run and offset.
#[tokio::test]
async fn a_cursor_resumes_with_no_gap_and_no_duplicate() {
    let (server, _dir) = start().await;
    job(
        &server,
        "web",
        "i=1; while [ $i -le 300 ]; do echo n$i; i=$((i+1)); done",
    )
    .await;
    ended(&server).await;
    let first = drain(
        server
            .logs(LogsQuery {
                limit: Some(100),
                ..query()
            })
            .unwrap(),
    )
    .await;
    assert_eq!(numbers(&first.lines()), (1..=100).collect::<Vec<_>>());
    let l = first.lines()[0];
    assert_eq!(
        (l["job"].as_str(), l["run"].as_u64(), l["offset"].as_u64()),
        (Some("web"), Some(1), Some(0))
    );
    assert_eq!(
        first.lines()[1]["offset"],
        3,
        "n1 and its newline are three bytes"
    );
    let rest = drain(
        server
            .logs(LogsQuery {
                cursor: first.cursor.clone(),
                ..query()
            })
            .unwrap(),
    )
    .await;
    assert_eq!(numbers(&rest.lines()), (101..=300).collect::<Vec<_>>());
    assert!(rest.events("gap").is_empty() && first.events("gap").is_empty());
    assert_eq!(
        first.events("started").len() + rest.events("started").len(),
        1
    );
    assert_eq!(
        first.events("exited").len() + rest.events("exited").len(),
        1
    );
    // Resumed again from the end: nothing.
    let none = drain(
        server
            .logs(LogsQuery {
                cursor: rest.cursor,
                ..query()
            })
            .unwrap(),
    )
    .await;
    assert!(none.lines().is_empty() && none.events("exited").is_empty());
    server.shutdown().await;
}

/// A flood past the ring: one `gap` whose `bytes` is the distance to the first line kept.
#[tokio::test]
async fn an_evicted_range_is_one_gap_with_its_bytes() {
    let (server, _dir) = start().await;
    // `flood#NNNNNNN`, 85 x and the newline: 99 bytes a line; 15 MB is past the 8 MiB floor.
    job(
        &server,
        "flood",
        "awk 'BEGIN{p=sprintf(\"%85s\",\"\");gsub(/ /,\"x\",p);for(i=1;i<=150000;i++)printf \"flood#%07d%s\\n\",i,p}'",
    )
    .await;
    ended(&server).await;
    let got = drain(server.logs(query()).unwrap()).await;
    let gaps = got.events("gap");
    assert_eq!(gaps.len(), 1, "{:?}", got.events("gap"));
    let at: Vec<u64> = got
        .lines()
        .iter()
        .map(|l| l["line"].as_str().unwrap()[6..13].parse().unwrap())
        .collect();
    // The kept lines are every line from there to the end, once.
    assert!(at[0] > 1);
    assert_eq!(gaps[0]["bytes"].as_u64(), Some((at[0] - 1) * 99));
    assert_eq!(at, (at[0]..=150_000).collect::<Vec<_>>());
    server.shutdown().await;
}

/// A follow gets the lines of a running job as they are written, then its `exited`, and ends when the receiver does.
#[tokio::test]
async fn a_follow_follows_a_running_job() {
    let (server, _dir) = start().await;
    job(&server, "tick", "echo a; sleep 1; echo b; sleep 1; echo c").await;
    let mut rx = server
        .logs(LogsQuery {
            follow: true,
            ..query()
        })
        .unwrap();
    let mut got = Got::default();
    let deadline = Instant::now() + Duration::from_secs(30);
    while got.events("exited").is_empty() {
        let b = tokio::time::timeout_at(deadline.into(), rx.recv())
            .await
            .expect("the follow went quiet before the job's exit")
            .expect("a follow ended on its own");
        got.take(&b);
    }
    let lines: Vec<_> = got
        .lines()
        .iter()
        .map(|l| l["line"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(lines, ["a", "b", "c"]);
    assert_eq!(got.events("started").len(), 1);
    drop(rx);
    server.shutdown().await;
}

/// A query execd refuses is an error before any frame: a cursor it never gave, a stream it does not know.
#[tokio::test]
async fn a_refused_query_is_an_error() {
    let (server, _dir) = start().await;
    let e = server
        .logs(LogsQuery {
            cursor: Some("not-a-cursor".into()),
            ..query()
        })
        .unwrap_err();
    assert_eq!(e.status, 400);
    let e = server
        .logs(LogsQuery {
            stream: Some("both-ish".into()),
            ..query()
        })
        .unwrap_err();
    assert_eq!(e.status, 400);
    let c = drain(server.logs(query()).unwrap()).await.cursor;
    let e = server
        .logs(LogsQuery {
            cursor: c,
            stream: Some("stderr".into()),
            ..query()
        })
        .unwrap_err();
    assert_eq!((e.status, e.code), (400, Some("cursor_query_mismatch")));
    server.shutdown().await;
}

/// The library's entries carry the job's mark, so the same id started again (unnamed, both run 0) is told apart;
/// REST's carry none.
#[tokio::test]
async fn an_id_started_again_has_another_mark() {
    let (server, _dir) = start().await;
    let mut marks = Vec::new();
    for _ in 0..2 {
        let r = post(
            server.local_addr(),
            &[],
            &json!({ "command": "echo", "args": ["hi"],
                     "job": { "op": "start", "scope": "s", "id": "again", "hold": false } }),
        )
        .await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        ended(&server).await;
        let got = drain(server.logs(query()).unwrap()).await;
        let entries: Vec<&Value> = got
            .frames
            .iter()
            .filter(|f| f.get("type").is_some())
            .collect();
        assert_eq!(entries.len(), 3, "{entries:?}");
        assert_eq!(
            (
                got.lines()[0]["job"].as_str(),
                got.lines()[0]["run"].as_u64()
            ),
            (Some("again"), Some(0))
        );
        let mark = entries[0]["mark"].as_str().expect("a mark").to_string();
        assert!(
            entries.iter().all(|e| e["mark"] == mark.as_str()),
            "{entries:?}"
        );
        let rest = Rest::new(server.local_addr(), None);
        let doc = rest.call("GET", "/v1/logs?scope=s", &[], b"").await.json();
        let shown = doc["entries"].as_array().unwrap();
        assert_eq!(shown.len(), 3);
        assert!(shown.iter().all(|e| e.get("mark").is_none()), "{doc}");
        marks.push(mark);
        let r = post(
            server.local_addr(),
            &[],
            &json!({ "command": "true", "job": { "op": "remove", "scope": "s", "ids": ["again"] } }),
        )
        .await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    }
    assert_ne!(marks[0], marks[1]);
    server.shutdown().await;
}
