//! The stdin fence: a writer that takes a job's stdin over is given a number nobody else has and an exact
//! `written`, and nothing an older writer still has on its way lands afterwards.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::rest::Rest;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

const T: Duration = Duration::from_secs(20);

fn rest(e: &Execd) -> Rest {
    Rest::new(e.addr.into(), None)
}

async fn start(r: &Rest, script: &str, extra: Value) {
    let mut body = json!({ "id": "j", "command": "sh", "args": ["-c", script] });
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    let a = r.json("POST", "/v1/jobs", &body).await;
    assert_eq!(a.status, 201, "{}", String::from_utf8_lossy(&a.body));
}

/// One write: the status and the document.
async fn write(r: &Rest, query: &str, body: &[u8]) -> (u16, Value) {
    let a = r
        .call(
            "POST",
            &format!("/v1/jobs/j/stdin?{query}"),
            &[("Content-Type", "application/octet-stream")],
            body,
        )
        .await;
    (a.status, a.json())
}

async fn refused_stale(r: &Rest, query: &str, body: &[u8], written: u64) {
    let (status, doc) = write(r, query, body).await;
    assert_eq!(
        (status, &doc["error"]["code"]),
        (409, &json!("stale_writer")),
        "{query}: {doc}"
    );
    assert_eq!(doc["error"]["written"], json!(written), "{query}: {doc}");
    assert_eq!(doc["error"]["fence"], Value::Null, "{query}: {doc}");
}

async fn take(r: &Rest, written: u64, fence: u64) {
    assert_eq!(
        write(r, "take=true", b"").await,
        (200, json!({ "written": written, "fence": fence }))
    );
}

/// A write of four bytes whose second half has not reached execd yet, as one held on its way has not.
struct Held(tokio::net::TcpStream);

impl Held {
    async fn send(e: &Execd, query: &str) -> Self {
        let mut s = tokio::net::TcpStream::connect(e.addr).await.unwrap();
        s.write_all(
            format!("POST /v1/jobs/j/stdin?{query} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 4\r\n\r\nol")
                .as_bytes(),
        )
        .await
        .unwrap();
        Self(s)
    }

    async fn arrives_stale(mut self) {
        self.0.write_all(b"d!").await.unwrap();
        let mut answer = String::new();
        self.0.read_to_string(&mut answer).await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 409"), "{answer}");
        assert!(answer.contains("\"stale_writer\""), "{answer}");
    }
}

async fn output(r: &Rest) -> Vec<u8> {
    let a = r
        .call("GET", "/v1/jobs/j/output?offset=0&max=1048576", &[], b"")
        .await;
    let data = a.json()["data"].as_str().unwrap().to_owned();
    base64::engine::general_purpose::STANDARD
        .decode(data)
        .unwrap()
}

async fn until_output(r: &Rest, done: impl Fn(&[u8]) -> bool) -> Vec<u8> {
    let by = Instant::now() + T;
    loop {
        let out = output(r).await;
        if done(&out) {
            return out;
        }
        assert!(Instant::now() < by, "output: {} bytes", out.len());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The fault: a write is held on its way, the client takes the stream and writes on from there, and only then
/// does the old write arrive.
#[tokio::test]
async fn a_write_held_on_its_way_cannot_land_after_the_takeover() {
    let e = Execd::start(&[], &[]);
    let r = rest(&e);
    start(&r, "cat", json!({ "stdin_open": true })).await;

    let old = Held::send(&e, "at=0").await;
    take(&r, 0, 1).await;
    old.arrives_stale().await;
    assert_eq!(
        write(&r, "at=0&fence=1&eof=true", b"newer").await,
        (200, json!({ "written": 5, "closed": true }))
    );
    assert_eq!(until_output(&r, |o| o.len() >= 5).await, b"newer");
}

/// Two writers that both took the stream: each was given its own number, so the first one's held write is
/// refused whether it arrives before or after the second one has written.
#[tokio::test]
async fn a_second_takers_stream_holds_nothing_of_the_firsts() {
    for held_arrives_first in [true, false] {
        let e = Execd::start(&[], &[]);
        let r = rest(&e);
        start(&r, "cat", json!({ "stdin_open": true })).await;

        take(&r, 0, 1).await;
        let first = Held::send(&e, "at=0&fence=1").await;
        take(&r, 0, 2).await;
        let second = write(&r, "at=0&fence=2", b"newer");
        let want = (200, json!({ "written": 5 }));
        if held_arrives_first {
            first.arrives_stale().await;
            assert_eq!(second.await, want);
        } else {
            assert_eq!(second.await, want);
            first.arrives_stale().await;
        }
        assert_eq!(until_output(&r, |o| o.len() >= 5).await, b"newer");
    }
}

#[tokio::test]
async fn only_the_number_of_the_last_take_writes() {
    let e = Execd::start(&[], &[]);
    let r = rest(&e);
    start(&r, "cat", json!({ "stdin_open": true })).await;
    // A number never given is refused, and raises nothing.
    refused_stale(&r, "at=0&fence=1", b"x", 0).await;
    assert_eq!(
        write(&r, "at=0", b"a").await,
        (200, json!({ "written": 1 }))
    );
    take(&r, 1, 1).await;
    take(&r, 1, 2).await;
    for query in ["at=1&fence=1", "at=1", "at=1&fence=7", "fence=1", ""] {
        refused_stale(&r, query, b"x", 1).await;
    }
    assert_eq!(
        write(&r, "at=1&fence=2", b"b").await,
        (200, json!({ "written": 2 }))
    );
    assert_eq!(
        write(&r, "fence=2", b"").await,
        (200, json!({ "written": 2 }))
    );
    let (status, gap) = write(&r, "at=9&fence=2&timeout_ms=10", b"x").await;
    assert_eq!(
        (status, &gap["error"]["code"], &gap["error"]["fence"]),
        (409, &json!("gap"), &Value::Null),
        "{gap}"
    );
    assert_eq!(until_output(&r, |o| o.len() >= 2).await, b"ab");

    assert_eq!(write(&r, "at=2&fence=2&eof=true", b"").await.0, 200);
    assert_eq!(
        write(&r, "take=true", b"").await,
        (200, json!({ "written": 2, "closed": true, "fence": 3 }))
    );
}

#[tokio::test]
async fn a_take_goes_alone() {
    let e = Execd::start(&[], &[]);
    let r = rest(&e);
    start(&r, "cat", json!({ "stdin_open": true })).await;
    for (query, body) in [
        ("take=true&at=0", &b""[..]),
        ("take=true&eof=false", b""),
        ("take=true&fence=1", b""),
        ("take=true", b"x"),
    ] {
        let (status, doc) = write(&r, query, body).await;
        assert_eq!(
            (status, &doc["error"]["code"]),
            (400, &json!("invalid_request")),
            "{query}: {doc}"
        );
    }
    // None of them took the stream.
    take(&r, 0, 1).await;
}

/// The older write is in the middle of a full pipe, and another waits for its place: both end at the take,
/// and the taker's `written` is where the stream stays.
#[tokio::test]
async fn a_write_waiting_for_room_ends_and_says_how_far_it_got() {
    let e = Execd::start(&[], &[]);
    let r = rest(&e);
    let go = e.dir.path().join("go");
    start(
        &r,
        "while [ ! -f go ]; do sleep 0.02; done; cat",
        json!({ "stdin_open": true, "cwd": e.dir.path().to_str().unwrap() }),
    )
    .await;
    let old = vec![b'o'; 128 * 1024];
    let (blocked, gap) = (old.clone(), rest(&e));
    let first = tokio::spawn({
        let r = rest(&e);
        async move { write(&r, "at=0", &blocked).await }
    });
    let second = tokio::spawn(async move { write(&gap, "at=1000000", b"x").await });
    // Time to fill the pipe. Nothing can be asked meanwhile: a write with no fence waits behind these.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (status, taken) = tokio::time::timeout(T, write(&r, "take=true", b""))
        .await
        .expect("the take waits for no older write");
    assert_eq!(status, 200, "{taken}");
    let written = taken["written"].as_u64().unwrap();
    assert!(written < old.len() as u64, "{taken}");
    for older in [first.await.unwrap(), second.await.unwrap()] {
        assert_eq!(older.0, 409, "{}", older.1);
        assert_eq!(older.1["error"]["code"], "stale_writer", "{}", older.1);
        assert_eq!(older.1["error"]["written"], json!(written), "{}", older.1);
    }
    std::fs::write(go, "").unwrap();
    let (status, a) = write(&r, &format!("at={written}&fence=1&eof=true"), b"new").await;
    assert_eq!(status, 200, "{a}");
    let mut want = old[..usize::try_from(written).unwrap()].to_vec();
    want.extend_from_slice(b"new");
    assert_eq!(until_output(&r, |o| o.len() >= want.len()).await, want);
}

/// A terminal's keeper types what it was handed: the take answers only once the program has it all, and then
/// counts it.
#[tokio::test]
async fn a_terminal_takeover_counts_what_the_keeper_was_handed() {
    let jobs = tempfile::tempdir().unwrap();
    let e = Execd::start(&[("EXECD_JOBS_DIR", jobs.path().to_str().unwrap())], &[]);
    let r = rest(&e);
    let go = e.dir.path().join("go");
    const OLD: usize = 128 * 1024;
    start(
        &r,
        &format!(
            "stty raw -echo; echo ready; while [ ! -f go ]; do sleep 0.02; done; head -c {} | tr o O | wc -c; sleep 60",
            OLD + 3
        ),
        json!({ "pty": { "cols": 80, "rows": 24 }, "cwd": e.dir.path().to_str().unwrap() }),
    )
    .await;
    until_output(&r, |o| o.windows(5).any(|w| w == b"ready")).await;
    let first = tokio::spawn({
        let r = rest(&e);
        async move { write(&r, "at=0", &[b'o'; OLD]).await }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (status, a) = tokio::time::timeout(T, write(&r, "take=true&timeout_ms=500", b""))
        .await
        .expect("the take's wait is bounded");
    assert_eq!(
        (status, &a["error"]["code"]),
        (503, &json!("terminal_stalled")),
        "{a}"
    );
    let (status, old) = first.await.unwrap();
    assert_eq!(
        (status, &old["error"]["code"]),
        (409, &json!("stale_writer")),
        "{old}"
    );
    assert!(
        old["error"]["written"].as_u64().unwrap() < OLD as u64,
        "{old}"
    );
    std::fs::write(go, "").unwrap();
    take(&r, OLD as u64, 2).await;
    assert_eq!(
        write(&r, &format!("at={OLD}&fence=2"), b"new").await,
        (200, json!({ "written": OLD + 3 }))
    );
    let want = format!("{}", OLD + 3);
    until_output(&r, |o| String::from_utf8_lossy(o).contains(&want)).await;
}

/// The keeper holds the fence as it holds `written`: a restart of execd forgets neither.
#[tokio::test]
async fn a_terminals_fence_survives_a_restart() {
    let state = tempfile::tempdir().unwrap();
    let ledger = state.path().join("ledger");
    let jobs = tempfile::tempdir().unwrap();
    let settings = [
        ("EXECD_STATE_DIR", ledger.to_str().unwrap()),
        ("EXECD_JOBS_DIR", jobs.path().to_str().unwrap()),
    ];
    let mut first = Execd::start(&settings, &[]);
    let r = rest(&first);
    start(
        &r,
        "cat >/dev/null",
        json!({ "pty": { "cols": 80, "rows": 24 } }),
    )
    .await;
    take(&r, 0, 1).await;
    take(&r, 0, 2).await;
    assert_eq!(
        write(&r, "at=0&fence=2", b"a\n").await,
        (200, json!({ "written": 2 }))
    );
    first.child.kill().unwrap();
    first.child.wait().unwrap();

    let second = Execd::start(&settings, &[]);
    let r = rest(&second);
    refused_stale(&r, "at=2&fence=1", b"x", 2).await;
    refused_stale(&r, "at=2", b"x", 2).await;
    assert_eq!(
        write(&r, "at=2&fence=2", b"b\n").await,
        (200, json!({ "written": 4 }))
    );
    take(&r, 4, 3).await;
    let a = r.call("DELETE", "/v1/jobs/j", &[], b"").await;
    assert!(a.status < 300, "{}", a.status);
}
