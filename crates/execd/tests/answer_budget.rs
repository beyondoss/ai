//! What answers gathered whole before they are sent hold, all together (`src/rest/held.rs`): a logs document and a
//! range of a job's output.
//!
//! ```sh
//! cargo test -p beyond-execd --test answer_budget
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::json;
use support::Execd;
use support::http::post;
use support::points::Points;
use support::rest::Rest;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpSocket, TcpStream};

/// A job that has printed `kib` KiB of 100-byte lines and ended.
async fn printed(a: SocketAddr, name: &str, kib: usize) {
    let script = format!("yes '{}' | head -c {}", "y".repeat(99), kib << 10);
    started(a, name, &script).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let body = json!({ "command": "true", "job": { "op": "list", "scope": "s" } });
        let rows = post(a, &[], &body).await.json();
        let row = rows["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|j| j["id"] == name)
            .cloned();
        if row.is_some_and(|j| j["state"] == "ended") {
            return;
        }
        assert!(Instant::now() < deadline, "{name} did not end");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn started(a: SocketAddr, name: &str, script: &str) {
    let body = json!({ "command": "sh", "args": ["-c", script],
                       "job": { "op": "start", "scope": "s", "id": name, "name": name, "hold": false } });
    let r = post(a, &[], &body).await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
}

/// A request sent by a client that reads nothing until it is asked to, its receive buffer small.
async fn unread(a: SocketAddr, path: &str) -> TcpStream {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let mut s = socket.connect(a).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n");
    s.write_all(request.as_bytes()).await.unwrap();
    s
}

/// The answer's status and how much came, all of it, at most `piece` bytes each `pause`.
async fn read_out(mut s: TcpStream, piece: usize, pause: Duration) -> (u16, usize) {
    let mut got = Vec::new();
    let mut buf = vec![0; piece];
    loop {
        let n = s.read(&mut buf).await.unwrap_or(0);
        if n == 0 {
            break;
        }
        got.extend_from_slice(&buf[..n]);
        tokio::time::sleep(pause).await;
    }
    let status = std::str::from_utf8(got.get(9..12).unwrap_or(b"0"))
        .unwrap()
        .parse()
        .unwrap_or(0);
    let head = got
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map_or(got.len(), |at| at + 4);
    let said: usize = String::from_utf8_lossy(&got[..head])
        .lines()
        .find_map(|l| {
            l.to_ascii_lowercase()
                .strip_prefix("content-length: ")?
                .parse()
                .ok()
        })
        .unwrap_or(0);
    let body = got.len() - head;
    // Short of what was said: cut.
    (if body == said { status } else { 0 }, body)
}

fn kib(pid: u32, field: &str) -> u64 {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let line = status.lines().find(|l| l.starts_with(field)).unwrap();
    line.split_whitespace().nth(1).unwrap().parse().unwrap()
}

/// 64 tails of 1 MiB at once, none read until all are asked: every one is answered or told it is busy, and execd
/// grows by little more than the budget (`mut_answers_unbudgeted`: by all of them).
#[tokio::test]
async fn sixty_four_answers_at_once_hold_no_more_than_the_budget() {
    let execd = Execd::start(&[], &[]);
    let a = SocketAddr::V4(execd.addr);
    for i in 0..4 {
        printed(a, &format!("p{i}"), 2048).await;
    }
    let one = Rest::new(a, None)
        .call("GET", "/v1/logs?scope=s&tail=10000", &[], b"")
        .await;
    assert_eq!(one.status, 200);
    std::fs::write(format!("/proc/{}/clear_refs", execd.pid()), "5").unwrap();
    let before = kib(execd.pid(), "VmRSS:");
    let mut asked = Vec::new();
    for _ in 0..64 {
        asked.push(unread(a, "/v1/logs?scope=s&tail=10000").await);
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let all: Vec<_> = asked
        .into_iter()
        .map(|s| tokio::spawn(read_out(s, 64 << 10, Duration::ZERO)))
        .collect();
    let mut answered = 0;
    for one in all {
        let (status, _) = one.await.unwrap();
        assert!(status == 200 || status == 503, "status {status}");
        answered += u32::from(status == 200);
    }
    let grew = kib(execd.pid(), "VmHWM:").saturating_sub(before);
    eprintln!("answered {answered}, grew {grew} KiB from {before}");
    assert!(answered >= 8, "answered {answered}");
    assert!(grew < 18 << 10, "grew {grew} KiB");
}

/// Eight clients that take nothing, each holding all there is to hold: an honest one that asks again when told to
/// gets its answer, because theirs are taken back (`mut_answers_never_cut`: never).
#[tokio::test]
async fn clients_that_take_nothing_do_not_lock_others_out() {
    let points = Points::new();
    points.set("answers.budget", 2048);
    points.set("body.idle", 1000);
    points.set("logs.wait", 1000);
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    printed(a, "big", 6 << 10).await;
    let mut stalled = Vec::new();
    for _ in 0..8 {
        stalled.push(unread(a, "/v1/jobs/big/output?scope=s&max=4194304").await);
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let rest = Rest::new(a, None);
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        let r = rest.call("GET", "/v1/logs?scope=s&tail=10", &[], b"").await;
        if r.status == 200 {
            break;
        }
        assert_eq!(r.status, 503, "{}", r.json());
        assert_eq!(r.json()["error"]["code"], "search_busy", "{}", r.json());
        assert!(Instant::now() < deadline, "still locked out");
    }
    drop(stalled);
}

/// A client that takes its answer slowly, but takes it, gets all of it.
#[tokio::test]
async fn a_slow_client_that_reads_is_not_cut() {
    let points = Points::new();
    points.set("body.idle", 1000);
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    printed(a, "big", 1024).await;
    let s = unread(a, "/v1/jobs/big/output?scope=s&max=1048576").await;
    let (status, got) = read_out(s, 16 << 10, Duration::from_millis(30)).await;
    assert_eq!(status, 200);
    assert!(got > 1 << 20, "{got}");
}

/// A client that hangs up while its answer is being read gives back what it held.
#[tokio::test]
async fn a_client_that_hangs_up_gives_its_room_back() {
    let points = Points::new();
    points.set("answers.budget", 2048);
    points.set("logs.wait", 3000);
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    printed(a, "p", 64).await;
    points.hold("logs.chunk");
    let gone = unread(a, "/v1/logs?scope=s&query=absent").await;
    points
        .until("the search to be held", |p| p.held("logs.chunk") == 1)
        .await;
    drop(gone);
    points.release("logs.chunk");
    let r = Rest::new(a, None)
        .call("GET", "/v1/logs?scope=s&tail=10", &[], b"")
        .await;
    assert_eq!(r.status, 200, "{}", r.json());
}

/// A long poll waiting for a line holds nothing.
#[tokio::test]
async fn a_reader_waiting_for_a_line_holds_no_room() {
    let points = Points::new();
    points.set("answers.budget", 2048);
    points.set("logs.wait", 1000);
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    started(a, "quiet", "exec sleep 300").await;
    let waiting = unread(a, "/v1/logs?scope=s&follow_ms=30000").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let r = Rest::new(a, None)
        .call("GET", "/v1/logs?scope=s&tail=10", &[], b"")
        .await;
    assert_eq!(r.status, 200, "{}", r.json());
    drop(waiting);
}

/// The same over HTTP/2, where the connection is not closed under the other streams: a stream whose client gives it
/// no window holds none of the budget once it is given up.
#[tokio::test]
async fn streams_that_take_nothing_over_http2_do_not_lock_others_out() {
    use hyper_util::rt::{TokioExecutor, TokioIo};
    let points = Points::new();
    points.set("answers.budget", 2048);
    points.set("body.idle", 1000);
    points.set("logs.wait", 1000);
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    printed(a, "big", 6 << 10).await;
    let mut stalled = Vec::new();
    for _ in 0..8 {
        let sock = TcpStream::connect(a).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
            .initial_stream_window_size(1024)
            .handshake(TokioIo::new(sock))
            .await
            .unwrap();
        tokio::spawn(conn);
        let req = hyper::Request::get("http://execd/v1/jobs/big/output?scope=s&max=4194304")
            .body(http_body_util::Empty::<bytes::Bytes>::new())
            .unwrap();
        // Asked and never read.
        let answer = tokio::spawn(async move {
            let got = sender.send_request(req).await;
            (sender, got)
        });
        stalled.push(answer);
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let rest = Rest::new(a, None);
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        let r = rest.call("GET", "/v1/logs?scope=s&tail=10", &[], b"").await;
        if r.status == 200 {
            break;
        }
        assert_eq!(r.status, 503, "{}", r.json());
        assert!(Instant::now() < deadline, "still locked out");
    }
    drop(stalled);
}

/// A long poll that ends with nothing sends its empty document however full the budget is: it holds none of it.
#[tokio::test]
async fn a_quiet_poll_ends_with_its_document_while_the_budget_is_full() {
    let points = Points::new();
    points.set("answers.budget", 2048);
    points.set("logs.wait", 1000);
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    printed(a, "big", 6 << 10).await;
    started(a, "quiet", "exec sleep 300").await;
    let rest = Rest::new(a, None);
    let first = rest
        .call("GET", "/v1/logs?scope=s&job=quiet", &[], b"")
        .await;
    assert_eq!(first.status, 200, "{}", first.json());
    let cursor = first.json()["cursor"].as_str().unwrap().to_owned();
    let path = format!("/v1/logs?scope=s&job=quiet&cursor={cursor}&follow_ms=5000");
    let poll = tokio::spawn(async move { Rest::new(a, None).call("GET", &path, &[], b"").await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let full = unread(a, "/v1/jobs/big/output?scope=s&max=4194304").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let told = rest.call("GET", "/v1/logs?scope=s&tail=10", &[], b"").await;
    assert_eq!(told.status, 503, "the budget is not full");
    let r = poll.await.unwrap();
    assert_eq!(r.status, 200, "{}", r.json());
    assert_eq!(r.json()["entries"], json!([]));
    assert!(r.json()["cursor"].is_string(), "{}", r.json());
    drop(full);
}

/// A count makes nothing of its answer while it reads, so it takes its room when it has counted: with the largest
/// chart there is running, a page is given at once, and the chart after it.
#[tokio::test]
async fn a_count_that_is_reading_holds_no_room() {
    let points = Points::new();
    // Room for one document: a count that took its own before reading would leave a page none.
    points.set("answers.budget", 2048);
    points.set("logs.wait", 30_000);
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    printed(a, "big", 1 << 10).await;
    // The most room a chart can ask for, more than the whole budget here.
    let chart = json!({
        "start": "2000-01-01T00:00:00Z", "end": "2100-01-01T00:00:00Z", "granularity": 2_592_000,
        "calculations": [{ "op": "p99", "field": "f".repeat(128) }],
        "breakdowns": ["a".repeat(128), "b".repeat(128), "c".repeat(128), "d".repeat(128)],
    })
    .to_string();
    points.hold("logs.chunk");
    let counting = tokio::spawn(async move {
        let kind = [("content-type", "application/json")];
        Rest::new(a, None)
            .call(
                "POST",
                "/v1/logs/aggregations?scope=s",
                &kind,
                chart.as_bytes(),
            )
            .await
    });
    points.reached("logs.chunk", 1).await;
    let began = Instant::now();
    let page = Rest::new(a, None)
        .call("GET", "/v1/logs?scope=s&tail=10", &[], b"")
        .await;
    assert_eq!(page.status, 200, "{}", page.json());
    assert!(began.elapsed() < Duration::from_secs(10), "it waited");
    points.release("logs.chunk");
    let counted = counting.await.unwrap();
    assert_eq!(counted.status, 200, "{}", counted.json());
}

/// One count runs at a time, so one whose caller has left must stop: the next is not kept waiting for what
/// nobody will read.
#[tokio::test]
async fn a_count_whose_caller_left_lets_the_next_one_in() {
    let points = Points::new();
    points.set("logs.wait", 60_000);
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    for i in 0..4 {
        printed(a, &format!("big{i}"), 8 << 10).await;
    }
    let chart = json!({
        "start": "2000-01-01T00:00:00Z", "end": "2100-01-01T00:00:00Z", "granularity": 2_592_000,
        "calculations": [{ "op": "p99", "field": "f" }, { "op": "count_distinct", "field": "g" }],
        "breakdowns": ["a", "b"],
    })
    .to_string();
    let count = |scope: &'static str| {
        let chart = chart.clone();
        async move {
            let began = Instant::now();
            let kind = [("content-type", "application/json")];
            let path = format!("/v1/logs/aggregations?scope={scope}");
            let r = Rest::new(a, None)
                .call("POST", &path, &kind, chart.as_bytes())
                .await;
            assert_eq!(r.status, 200, "{}", r.json());
            began.elapsed()
        }
    };
    let whole = count("s").await;
    let chunks = points.count("logs.chunk");
    let mut caller = TcpStream::connect(a).await.unwrap();
    let request = format!(
        "POST /v1/logs/aggregations?scope=s HTTP/1.1\r\nHost: t\r\ncontent-type: application/json\r\n\
         content-length: {}\r\n\r\n{chart}",
        chart.len()
    );
    caller.write_all(request.as_bytes()).await.unwrap();
    points.reached("logs.chunk", chunks + chunks / 4).await;
    drop(caller);
    // A scope with nothing in it: all this one can wait for is the count before it.
    let next = count("empty").await;
    eprintln!("a whole count took {whole:?}; after one left, the next was answered in {next:?}");
    assert!(
        whole > Duration::from_secs(1),
        "too little to count: {whole:?}"
    );
    assert!(next < Duration::from_millis(500), "it waited {next:?}");
}

/// The two counting routes take room as a search does: told they are busy while the budget is full, and giving it
/// back, so that one after another is answered in a budget that holds one (`mut_answers_unbudgeted`: never told).
#[tokio::test]
async fn a_count_is_told_it_is_busy_while_the_budget_is_full() {
    let points = Points::new();
    points.set("answers.budget", 2048);
    points.set("logs.wait", 1000);
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    printed(a, "big", 6 << 10).await;
    let rest = Rest::new(a, None);
    let chart = json!({ "start": "2000-01-01T00:00:00Z", "end": "2100-01-01T00:00:00Z",
                        "granularity": 31536000 })
    .to_string();
    let counts = || async {
        let fields = rest.call("GET", "/v1/logs/fields?scope=s", &[], b"").await;
        let kind = [("content-type", "application/json")];
        let chart = rest
            .call(
                "POST",
                "/v1/logs/aggregations?scope=s",
                &kind,
                chart.as_bytes(),
            )
            .await;
        [fields, chart]
    };
    let full = unread(a, "/v1/jobs/big/output?scope=s&max=4194304").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    for told in counts().await {
        assert_eq!(told.status, 503, "{}", told.json());
        assert_eq!(
            told.json()["error"]["code"],
            "search_busy",
            "{}",
            told.json()
        );
    }
    drop(full);
    for _ in 0..3 {
        for r in counts().await {
            assert_eq!(r.status, 200, "{}", r.json());
        }
    }
}
