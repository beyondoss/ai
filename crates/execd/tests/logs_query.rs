//! `QUERY /v1/logs` and `/v1/logs/fields` (RFC 10008): `GET`'s parameters in a JSON body, for the cursor that no
//! longer fits a request head. Against the real binary.
//!
//! ```sh
//! cargo test -p beyond-execd --test logs_query
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::{Value, json};
use support::Execd;
use support::http::{post, request};
use support::rest::{Rest, assert_error};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

/// The most a `QUERY` body may be (`rest/logs.rs` `QUERY_MAX_BYTES`).
const MAX_BODY: usize = 1 << 20;
/// execd's request head buffer (`http.rs` `HTTP_BUF`).
const HEAD: usize = 16 * 1024;
const JSON: (&str, &str) = ("Content-Type", "application/json");

fn rig(settings: &[(&str, &str)]) -> (Execd, Rest, SocketAddr) {
    let execd = Execd::start(settings, &[]);
    let a = SocketAddr::V4(execd.addr);
    (execd, Rest::new(a, None), a)
}

async fn start(a: SocketAddr, name: &str, script: &str) {
    let r = post(
        a,
        &[],
        &json!({ "command": "sh", "args": ["-c", script],
                 "job": { "op": "start", "scope": "s", "id": name, "name": name, "hold": false } }),
    )
    .await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
}

async fn query(rest: &Rest, path: &str, body: &Value) -> (u16, Value) {
    let r = rest.json("QUERY", path, body).await;
    (r.status, r.json())
}

async fn get(rest: &Rest, path: &str) -> (u16, Value) {
    let r = rest.call("GET", path, &[], b"").await;
    (r.status, r.json())
}

/// One request over HTTP/2 without TLS: the status, `accept-query` and the body.
async fn h2(
    a: SocketAddr,
    method: &str,
    path: &str,
    content_type: Option<&str>,
    body: Vec<u8>,
) -> (u16, Option<String>, Value) {
    let sock = TcpStream::connect(a).await.unwrap();
    let (mut sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(sock))
            .await
            .unwrap();
    let conn = tokio::spawn(conn);
    let mut req = hyper::Request::builder()
        .method(method)
        .uri(format!("http://execd{path}"));
    if let Some(ct) = content_type {
        req = req.header("content-type", ct);
    }
    let req = req.body(Full::new(Bytes::from(body))).unwrap();
    let got = tokio::time::timeout(Duration::from_secs(30), sender.send_request(req))
        .await
        .expect("an h2 head within 30 s")
        .unwrap();
    let (parts, body) = got.into_parts();
    let bytes = body.collect().await.unwrap().to_bytes();
    conn.abort();
    let accept = parts
        .headers
        .get("accept-query")
        .map(|v| v.to_str().unwrap().to_owned());
    let doc = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (parts.status.as_u16(), accept, doc)
}

/// The status a `GET` of a path longer than the head buffer is answered with. Only the buffer's worth is sent: execd
/// has read all of it when it answers, so its close is no reset that loses the answer.
async fn too_long_a_get(a: SocketAddr, path: &str) -> String {
    let bytes = request("GET", path, &[], b"");
    assert!(bytes.len() > HEAD, "{} bytes fit the head", bytes.len());
    let mut sock = TcpStream::connect(a).await.unwrap();
    sock.write_all(&bytes[..HEAD]).await.unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), sock.read_to_end(&mut raw))
        .await
        .expect("an answer within 30 s")
        .unwrap();
    String::from_utf8_lossy(&raw)
        .lines()
        .next()
        .unwrap_or_default()
        .to_owned()
}

/// Read by `QUERY` to the end: how often each job's line came, and the cursor of the first page.
async fn every_page(rest: &Rest, limit: usize) -> (BTreeMap<String, u32>, String) {
    let mut seen = BTreeMap::new();
    let mut body = json!({ "scope": "s", "limit": limit });
    let mut first = None;
    loop {
        let (status, doc) = query(rest, "/v1/logs", &body).await;
        assert_eq!(status, 200, "{doc}");
        let entries = doc["entries"].as_array().unwrap();
        if entries.is_empty() && doc["more"] == false {
            return (seen, first.unwrap());
        }
        for e in entries.iter().filter(|e| e["type"] == "line") {
            *seen
                .entry(e["job"].as_str().unwrap().to_owned())
                .or_insert(0) += 1;
        }
        body["cursor"] = doc["cursor"].clone();
        first.get_or_insert_with(|| doc["cursor"].as_str().unwrap().to_owned());
    }
}

/// With more running programs than a cursor in a request head can name, `GET`'s second page is `431` and `QUERY`
/// reads every line exactly once; the same for the fields, and over HTTP/2.
#[tokio::test]
async fn a_cursor_too_long_for_get_reads_every_line_once_by_query() {
    let (_execd, rest, a) = rig(&[]);
    let mut running = 0;
    for total in [1000, 2000] {
        while running < total {
            let mut some = tokio::task::JoinSet::new();
            for i in running..(running + 50) {
                some.spawn(
                    async move { start(a, &format!("p{i}"), "echo up; exec sleep 600").await },
                );
            }
            while let Some(done) = some.join_next().await {
                done.unwrap();
            }
            running += 50;
        }
        // Started is not yet printed.
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let (_, doc) = query(&rest, "/v1/logs", &json!({ "scope": "s", "limit": 10000 })).await;
            let lines = doc["entries"].as_array().unwrap();
            if lines.iter().filter(|e| e["type"] == "line").count() == total {
                break;
            }
            assert!(Instant::now() < deadline, "not every program printed");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let (seen, cursor) = every_page(&rest, 300).await;
        assert_eq!(seen.len(), total);
        assert!(seen.values().all(|n| *n == 1), "a line came twice");
        let each = cursor.len() / total;
        eprintln!(
            "{total} programs: a cursor of {} bytes, {each} each",
            cursor.len()
        );
        assert!(each < 64 && cursor.len() > HEAD);

        for route in ["/v1/logs", "/v1/logs/fields"] {
            let limit = if route == "/v1/logs" {
                "&limit=300"
            } else {
                ""
            };
            let status =
                too_long_a_get(a, &format!("{route}?scope=s{limit}&cursor={cursor}")).await;
            assert!(status.starts_with("HTTP/1.1 431 "), "{route}: {status}");
        }
        let body = json!({ "scope": "s", "cursor": cursor });
        let (status, doc) = query(&rest, "/v1/logs/fields", &body).await;
        assert_eq!(status, 200, "{doc}");
        let body = json!({ "scope": "s", "limit": 300, "cursor": cursor }).to_string();
        let (status, _, doc) = h2(
            a,
            "QUERY",
            "/v1/logs",
            Some("application/json"),
            body.into(),
        )
        .await;
        assert_eq!(status, 200, "{doc}");
        assert!(!doc["entries"].as_array().unwrap().is_empty());
    }
}

/// The same request by `GET` and by `QUERY` has the same answer, a refusal included, and a cursor or a `before`
/// from one is read by the other.
#[tokio::test]
async fn get_and_query_answer_alike() {
    let (_execd, rest, a) = rig(&[]);
    start(
        a,
        "web",
        r#"i=1; while [ $i -le 8 ]; do echo "web $i"; echo "{\"level\":\"warn\",\"n\":$i}" >&2; i=$((i+1)); done"#,
    )
    .await;
    start(a, "api", "echo api one; echo api two").await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (_, doc) = get(&rest, "/v1/logs?scope=s&limit=100").await;
        let entries = doc["entries"].as_array().unwrap();
        if entries.iter().filter(|e| e["type"] == "exited").count() == 2 {
            break;
        }
        assert!(Instant::now() < deadline, "the jobs did not end");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let (_, page) = get(&rest, "/v1/logs?scope=s&limit=3").await;
    let cursor = page["cursor"].as_str().unwrap().to_owned();
    let (_, tail) = get(&rest, "/v1/logs?scope=s&tail=3").await;
    let before = tail["before"].as_str().unwrap().to_owned();
    // A cursor from QUERY is the one GET gives, and GET reads on from it.
    let (_, theirs) = query(&rest, "/v1/logs", &json!({ "scope": "s", "limit": 3 })).await;
    assert_eq!(theirs, page);

    let s = || json!({ "scope": "s" });
    let with = |more: Value| {
        let mut body = s();
        for (k, v) in more.as_object().unwrap() {
            body[k] = v.clone();
        }
        body
    };
    let rows: Vec<(String, Value, u16)> = vec![
        ("".into(), s(), 200),
        ("&limit=3".into(), with(json!({ "limit": 3 })), 200),
        (
            format!("&limit=3&cursor={cursor}"),
            with(json!({ "limit": 3, "cursor": cursor })),
            200,
        ),
        (
            format!("&before={before}"),
            with(json!({ "before": before })),
            200,
        ),
        (
            "&tail=2&job=web&job=api".into(),
            with(json!({ "tail": 2, "job": ["web", "api"] })),
            200,
        ),
        (
            "&run=1&job=web&stream=stderr".into(),
            with(json!({ "run": 1, "job": ["web"], "stream": "stderr" })),
            200,
        ),
        (
            "&query=web+3".into(),
            with(json!({ "query": "web 3" })),
            200,
        ),
        (
            "&query=level%3Awarn&context=1".into(),
            with(json!({ "query": "level:warn", "context": 1 })),
            200,
        ),
        // A relative time would resolve apart in the two answers' cursors.
        (
            "&since=2000-01-01T00:00:00Z&until=2099-01-01T00:00:00Z".into(),
            with(json!({ "since": "2000-01-01T00:00:00Z", "until": "2099-01-01T00:00:00Z" })),
            200,
        ),
        (
            "&follow=false&follow_ms=10&all_scopes=false".into(),
            with(json!({ "follow": false, "follow_ms": 10, "all_scopes": false })),
            200,
        ),
        // Refusals.
        ("&limit=0".into(), with(json!({ "limit": 0 })), 400),
        ("&limit=10001".into(), with(json!({ "limit": 10001 })), 400),
        ("&tail=10001".into(), with(json!({ "tail": 10001 })), 400),
        (
            "&follow_ms=60001".into(),
            with(json!({ "follow_ms": 60001 })),
            400,
        ),
        (
            "&follow=true&follow_ms=1".into(),
            with(json!({ "follow": true, "follow_ms": 1 })),
            400,
        ),
        (
            "&before=x&follow_ms=1".into(),
            with(json!({ "before": "x", "follow_ms": 1 })),
            400,
        ),
        (
            "&stream=other".into(),
            with(json!({ "stream": "other" })),
            400,
        ),
        ("&context=1".into(), with(json!({ "context": 1 })), 200),
        (
            "&query=%2F%28%2F".into(),
            with(json!({ "query": "/(/" })),
            400,
        ),
        (
            "&cursor=%21%21".into(),
            with(json!({ "cursor": "!!" })),
            400,
        ),
        (
            format!("&job=web&cursor={cursor}"),
            with(json!({ "job": ["web"], "cursor": cursor })),
            400,
        ),
        (
            format!("&tail=1&cursor={cursor}"),
            with(json!({ "tail": 1, "cursor": cursor })),
            400,
        ),
        ("&since=nope".into(), with(json!({ "since": "nope" })), 400),
        (
            "&all_scopes=true".into(),
            with(json!({ "all_scopes": true })),
            400,
        ),
    ];
    for (q, body, status) in &rows {
        let by_get = get(&rest, &format!("/v1/logs?scope=s{q}")).await;
        let by_query = query(&rest, "/v1/logs", body).await;
        assert_eq!(by_get.0, *status, "GET {q}: {}", by_get.1);
        assert_eq!(by_query, by_get, "{body}");
    }
    // Without `scope`, which the server grants to nobody here.
    let by_query = query(&rest, "/v1/logs", &json!({ "all_scopes": true })).await;
    assert_eq!(by_query, get(&rest, "/v1/logs?all_scopes=true").await);
    assert_eq!(by_query.0, 403);
    // `null` is absent.
    let by_query = query(
        &rest,
        "/v1/logs",
        &with(json!({ "limit": null, "cursor": null })),
    )
    .await;
    assert_eq!(by_query, get(&rest, "/v1/logs?scope=s").await);

    for (q, body) in [
        ("", s()),
        (
            "&job=web&query=level%3Awarn",
            with(json!({ "job": ["web"], "query": "level:warn" })),
        ),
        ("&run=x", with(json!({ "run": "x" }))),
    ] {
        let by_get = get(&rest, &format!("/v1/logs/fields?scope=s{q}")).await;
        let by_query = query(&rest, "/v1/logs/fields", &body).await;
        assert_eq!(by_query.0, by_get.0, "{body}");
        assert_eq!(by_query.1["fields"], by_get.1["fields"], "{body}");
        assert_eq!(
            by_query.1["error"]["code"], by_get.1["error"]["code"],
            "{body}"
        );
    }

    // What only a body can get wrong. An unknown member is `unknown_field`, as in every body here.
    for (path, body, code) in [
        ("/v1/logs", r#"{"nope":1}"#, "unknown_field"),
        ("/v1/logs/fields", r#"{"limit":1}"#, "unknown_field"),
        ("/v1/logs", r#"{"limit":"5"}"#, "invalid_request"),
        ("/v1/logs", r#"{"limit":-1}"#, "invalid_request"),
        ("/v1/logs", r#"{"job":"web"}"#, "invalid_request"),
        (
            "/v1/logs",
            r#"{"scope":"a","scope":"b"}"#,
            "invalid_request",
        ),
        ("/v1/logs", "{", "invalid_request"),
        ("/v1/logs", "", "invalid_request"),
        ("/v1/logs?scope=s", "{}", "invalid_request"),
    ] {
        let r = rest.call("QUERY", path, &[JSON], body.as_bytes()).await;
        assert_error(&r, 400, code);
    }
    let r = rest.call("POST", "/v1/logs", &[], b"").await;
    assert_error(&r, 405, "method_not_allowed");
    assert_eq!(r.header("allow"), Some("GET, QUERY"));
}

/// A body of one byte over the bound is `413`, a body that is not said to be JSON is refused, over both versions.
#[tokio::test]
async fn a_body_has_a_bound_and_a_content_type() {
    let (_execd, rest, a) = rig(&[]);
    let padded = |len: usize| {
        let mut body = br#"{"scope":"s"}"#.to_vec();
        body.resize(len, b' ');
        body
    };
    for route in ["/v1/logs", "/v1/logs/fields"] {
        let r = rest.call("QUERY", route, &[JSON], &padded(MAX_BODY)).await;
        assert_eq!(r.status, 200);
        let r = rest
            .call_big("QUERY", route, &[JSON], &padded(MAX_BODY + 1))
            .await;
        assert_error(&r, 413, "too_large");
        for (len, status) in [(MAX_BODY, 200), (MAX_BODY + 1, 413)] {
            let (got, _, doc) = h2(a, "QUERY", route, Some("application/json"), padded(len)).await;
            assert_eq!(got, status, "{doc}");
        }
    }

    // No declared length: the bound holds on what arrives.
    let mut sock = TcpStream::connect(a).await.unwrap();
    let head = "QUERY /v1/logs HTTP/1.1\r\nHost: execd\r\nConnection: close\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n";
    sock.write_all(head.as_bytes()).await.unwrap();
    let body = padded(MAX_BODY + 1);
    sock.write_all(format!("{:x}\r\n", body.len()).as_bytes())
        .await
        .unwrap();
    // The answer may come, and the connection close, before all of it is written.
    let (mut rd, mut wr) = sock.into_split();
    let writer = tokio::spawn(async move {
        let _ = wr.write_all(&body).await;
        let _ = wr.write_all(b"\r\n0\r\n\r\n").await;
        wr
    });
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), rd.read_to_end(&mut raw))
        .await
        .expect("an answer within 30 s")
        .ok();
    let _ = writer.await;
    assert!(
        raw.starts_with(b"HTTP/1.1 413 "),
        "{}",
        String::from_utf8_lossy(&raw)
    );

    let r = rest.call("QUERY", "/v1/logs", &[], b"{}").await;
    assert_error(&r, 400, "invalid_request");
    let r = rest
        .call(
            "QUERY",
            "/v1/logs",
            &[("Content-Type", "text/plain")],
            b"{}",
        )
        .await;
    assert_error(&r, 415, "unsupported_media_type");
    assert_eq!(r.header("accept-query"), Some("application/json"));
    let r = rest
        .call(
            "QUERY",
            "/v1/logs",
            &[("Content-Type", "Application/JSON; charset=utf-8")],
            b"{}",
        )
        .await;
    assert_eq!(r.status, 200);
    let (status, _, doc) = h2(a, "QUERY", "/v1/logs", None, b"{}".to_vec()).await;
    assert_eq!(status, 400, "{doc}");
    let (status, accept, _) = h2(a, "QUERY", "/v1/logs", Some("text/plain"), b"{}".to_vec()).await;
    assert_eq!((status, accept.as_deref()), (415, Some("application/json")));
}

/// A client that leaves part way through its body gives back its place.
#[tokio::test]
async fn a_client_that_leaves_mid_body_holds_nothing() {
    let (_execd, rest, a) = rig(&[("EXECD_MAX_STREAMS", "1")]);
    let answers = async |want: u16| {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let r = support::http::send(a, "QUERY", "/v1/logs", &[JSON], b"{}").await;
            if r.status == want {
                return;
            }
            assert!(Instant::now() < deadline, "never {want}, last {}", r.status);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let mut sock = TcpStream::connect(a).await.unwrap();
    let head = "QUERY /v1/logs HTTP/1.1\r\nHost: execd\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{\"sc";
    sock.write_all(head.as_bytes()).await.unwrap();
    answers(503).await;
    drop(sock);
    answers(200).await;
    let (status, _) = query(&rest, "/v1/logs", &json!({})).await;
    assert_eq!(status, 200);
}

/// `QUERY` is a read wherever `GET` is one: the bearer is asked the same, the probes answer it without one, and a
/// long poll and a follow are the ones `GET` has.
#[tokio::test]
async fn a_query_is_a_read() {
    let (_execd, _, a) = rig(&[("EXECD_BEARER", "secret")]);
    let anon = Rest::new(a, None);
    let r = anon.json("QUERY", "/v1/logs", &json!({})).await;
    assert_error(&r, 401, "unauthorized");
    for path in ["/livez", "/healthz"] {
        let r = anon.call("QUERY", path, &[], b"").await;
        assert_eq!(r.status, 200, "{path}");
    }

    let (_execd, rest, a) = rig(&[]);
    start(a, "web", "echo one; exec sleep 600").await;
    let mut follow = rest
        .open(
            "QUERY",
            "/v1/logs",
            &[JSON],
            br#"{"scope":"s","follow":true}"#,
        )
        .await;
    assert_eq!(follow.status, 200);
    loop {
        let frame = follow
            .next(Duration::from_secs(10))
            .await
            .expect("the line, then more");
        if frame["line"] == "one" {
            break;
        }
    }
    let (status, doc) = query(&rest, "/v1/logs", &json!({ "scope": "s", "limit": 10 })).await;
    assert_eq!(status, 200);
    let body = json!({ "scope": "s", "cursor": doc["cursor"], "follow_ms": 50 });
    let (status, waited) = query(&rest, "/v1/logs", &body).await;
    assert_eq!((status, waited["entries"].clone()), (200, json!([])));
}
