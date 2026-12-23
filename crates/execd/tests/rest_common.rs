//! What every `/v1` route shares (rows 26-32): the OpenAPI document, health, auth, the error shape,
//! the heartbeat header, HTTP/1.1 and h2c, and the RPC that must not change. Against the real binary.
//!
//! Error codes the design leaves open are fixed here, so the design can name them: `unauthorized`
//! (`401`), `not_found` (an unknown `/v1` path), `method_not_allowed` (`405` + `Allow`),
//! `invalid_request` (a body, query or header that does not parse), `overloaded` (`503` while
//! `EXECD_MAX_STREAMS` is full). The others are the design's own.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::{Value, json};
use support::Execd;
use support::http::Answer;
use support::rest::{Rest, assert_error};

const BEARER: &str = "rest-common-bearer-Pw7";

struct Fix {
    execd: Execd,
    rest: Rest,
}

/// Start a server with a bearer. Every test first asks `/v1/exec` for something only the REST route
/// does (a typo'd field is `400 unknown_field`), since the RPC answers any POST path today.
async fn start_with(settings: &[(&str, &str)]) -> Fix {
    let execd = Execd::start(settings, &[("EXECD_BEARER", BEARER)]);
    let rest = Rest::new(execd.addr.into(), Some(BEARER));
    let a = rest
        .json(
            "POST",
            "/v1/exec",
            &json!({ "command": "true", "no_such_field": 1 }),
        )
        .await;
    assert_error(&a, 400, "unknown_field");
    Fix { execd, rest }
}

async fn start() -> Fix {
    start_with(&[]).await
}

fn sh(script: &str) -> Value {
    json!({ "command": "sh", "args": ["-c", script] })
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn gone(pid: i32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(_) => true,
        Ok(s) => s
            .rsplit(')')
            .next()
            .is_some_and(|r| r.trim_start().starts_with('Z')),
    }
}

async fn read_pid(path: &Path) -> i32 {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(p) = std::fs::read_to_string(path)
            .ok()
            .and_then(|t| t.trim().parse().ok())
        {
            return p;
        }
        assert!(Instant::now() < deadline, "no pid in {}", path.display());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_gone(pid: i32, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !gone(pid) {
        assert!(
            Instant::now() < deadline,
            "{what}: process {pid} still runs"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Every route in DESIGN.md: method, path template, and a concrete request for it.
const ROUTES: &[(&str, &str)] = &[
    ("POST", "/v1/exec"),
    ("POST", "/v1/jobs"),
    ("GET", "/v1/jobs"),
    ("DELETE", "/v1/jobs"),
    ("GET", "/v1/jobs/{id}"),
    ("PATCH", "/v1/jobs/{id}"),
    ("DELETE", "/v1/jobs/{id}"),
    ("GET", "/v1/jobs/{id}/output"),
    ("POST", "/v1/jobs/{id}/stdin"),
    ("POST", "/v1/jobs/{id}/signal"),
    ("POST", "/v1/jobs/{id}/stop"),
    ("GET", "/v1/logs"),
    ("GET", "/v1/logs/fields"),
    ("POST", "/v1/logs/aggregations"),
    ("GET", "/v1/files"),
    ("PUT", "/v1/files"),
    ("DELETE", "/v1/files"),
    ("GET", "/v1/files/stat"),
    ("GET", "/v1/files/list"),
    ("GET", "/v1/files/search"),
    ("GET", "/v1/files/archive"),
    ("PUT", "/v1/files/archive"),
];

// ------------------------------------------------------------------- row 26: /openapi.json

fn collect_refs(v: &Value, out: &mut Vec<String>) {
    match v {
        Value::Object(o) => {
            for (k, x) in o {
                if k == "$ref" {
                    out.push(x.as_str().unwrap().to_string());
                } else {
                    collect_refs(x, out);
                }
            }
        }
        Value::Array(a) => a.iter().for_each(|x| collect_refs(x, out)),
        _ => {}
    }
}

/// row: 26
#[tokio::test]
async fn openapi_json_lists_every_route_in_the_design() {
    let f = start().await;
    let a = f.rest.call("GET", "/openapi.json", &[], b"").await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert!(
        a.header("content-type")
            .unwrap()
            .starts_with("application/json")
    );
    let doc = a.json();
    assert!(
        doc["openapi"].as_str().is_some_and(|v| v.starts_with("3.")),
        "an OpenAPI 3.x version: {}",
        doc["openapi"]
    );
    assert!(doc["info"]["title"].as_str().is_some_and(|t| !t.is_empty()));
    assert!(
        doc["info"]["version"]
            .as_str()
            .is_some_and(|t| !t.is_empty())
    );
    let paths = doc["paths"].as_object().expect("paths");

    // Exactly the design's /v1 routes: every one there, no other.
    let mut documented = BTreeSet::new();
    for (path, item) in paths.iter().filter(|(p, _)| p.starts_with("/v1/")) {
        for (m, op) in item.as_object().unwrap() {
            if ["get", "put", "post", "delete", "patch", "head"].contains(&m.as_str()) {
                assert!(
                    op["responses"].as_object().is_some_and(|r| !r.is_empty()),
                    "{m} {path} lists its responses"
                );
                documented.insert((m.to_uppercase(), path.clone()));
            }
        }
    }
    let wanted: BTreeSet<(String, String)> = ROUTES
        .iter()
        .map(|(m, p)| (m.to_string(), p.to_string()))
        .collect();
    assert_eq!(documented, wanted, "the /v1 routes the document lists");

    // It also describes the RPC (design: "describes `/v1` and the RPC").
    assert!(paths["/"]["post"].is_object(), "the RPC, POST /");

    // Every `$ref` resolves inside the document.
    let mut refs = Vec::new();
    collect_refs(&doc, &mut refs);
    for r in refs {
        let ptr = r
            .strip_prefix('#')
            .unwrap_or_else(|| panic!("a local ref: {r}"));
        assert!(doc.pointer(ptr).is_some(), "{r} does not resolve");
    }

    // The document is behind the same bearer.
    for headers in [vec![], vec![("Authorization", "Bearer nope")]] {
        let a = Rest::new(f.execd.addr.into(), None)
            .call("GET", "/openapi.json", &headers, b"")
            .await;
        assert_error(&a, 401, "unauthorized");
    }
}

// ------------------------------------------------------------------- row 27: health

/// row: 27
#[tokio::test]
async fn livez_and_healthz_are_unchanged_and_have_no_v1_copy() {
    let f = start().await;
    let addr: SocketAddr = f.execd.addr.into();
    for path in ["/livez", "/healthz"] {
        for method in ["GET", "HEAD"] {
            // No bearer, a bearer set on the server: still answered.
            let a = Rest::new(addr, None).call(method, path, &[], b"").await;
            assert_eq!(a.status, 200, "{method} {path}");
            assert!(
                a.header("content-type")
                    .unwrap()
                    .starts_with("application/json")
            );
            if method == "GET" {
                assert_eq!(a.json(), json!({ "ok": true }), "{path}");
            }
        }
        // A POST to either is an authenticated exec, as ever.
        let a = Rest::new(addr, None)
            .call("POST", path, &[], sh("true").to_string().as_bytes())
            .await;
        assert_eq!(a.status, 401, "POST {path} needs the bearer");
        assert_eq!(
            a.json(),
            json!({ "error": "unauthorized" }),
            "the RPC's shape"
        );
        let a = f.rest.rpc(&sh("true")).await; // sanity: the RPC works with the bearer
        assert_eq!(a.status, 200);
        let a = f
            .rest
            .call("POST", path, &[], sh("echo x").to_string().as_bytes())
            .await;
        assert_eq!(a.status, 200, "POST {path} execs");
    }
    // `/v1` has no copy of them: the bearer is checked, then the path is unknown.
    for path in ["/v1/livez", "/v1/healthz"] {
        let a = Rest::new(addr, None).call("GET", path, &[], b"").await;
        assert_error(&a, 401, "unauthorized");
        let a = f.rest.call("GET", path, &[], b"").await;
        assert_error(&a, 404, "not_found");
    }
}

// ------------------------------------------------------------------- row 28: auth

/// A request to each route, with a body that would do something if it were let in.
fn effect_request(dir: &Path, method: &str, path: &str) -> (String, Vec<u8>) {
    let d = dir.display();
    let p = path.replace("{id}", "keepme");
    let (q, body): (String, Vec<u8>) = match (method, path) {
        ("POST", "/v1/exec") => (
            String::new(),
            sh(&format!("touch {d}/exec-ran")).to_string().into_bytes(),
        ),
        ("POST", "/v1/jobs") => (
            String::new(),
            json!({ "id": "intruder", "command": "sleep", "args": ["300"] })
                .to_string()
                .into_bytes(),
        ),
        ("DELETE", "/v1/jobs") => ("?scope=".into(), vec![]),
        ("PATCH", _) => (String::new(), br#"{"kept":true}"#.to_vec()),
        ("GET", "/v1/jobs/{id}/output") => ("?follow=true".into(), vec![]),
        ("POST", "/v1/jobs/{id}/stdin") => ("?eof=true".into(), b"x".to_vec()),
        ("POST", "/v1/jobs/{id}/signal") => (String::new(), br#"{"signal":"SIGKILL"}"#.to_vec()),
        ("POST", "/v1/jobs/{id}/stop") => (String::new(), br#"{"grace_ms":0}"#.to_vec()),
        ("PUT", "/v1/files") => (format!("?path={d}/put-ran"), b"intruder".to_vec()),
        ("DELETE", "/v1/files") => (format!("?path={d}/precious&recursive=true"), vec![]),
        ("GET", "/v1/files/search") => (format!("?path={d}&q=precious"), vec![]),
        ("PUT", "/v1/files/archive") => (format!("?path={d}/untarred"), vec![0u8; 1024]),
        (_, p) if p.starts_with("/v1/files") => (format!("?path={d}/precious"), vec![]),
        _ => (String::new(), vec![]),
    };
    (format!("{p}{q}"), body)
}

/// row: 28
#[tokio::test]
async fn every_v1_route_without_or_with_a_wrong_bearer_is_401_and_has_no_effect() {
    let f = start().await;
    let dir = f.execd.dir.path().to_path_buf();
    std::fs::write(dir.join("precious"), "keep me").unwrap();
    // A job the unauthenticated calls would stop, signal, delete or wipe.
    // Held, so `kept` starts false and an unauthenticated `PATCH {"kept":true}` would show. The stream stays open for
    // the whole test: a held job lives as long as its connection.
    let held = json!({
        "command": "sleep", "args": ["300"],
        "job": { "op": "start", "id": "keepme", "hold": true }
    });
    let mut _hold = f
        .rest
        .open(
            "POST",
            "/",
            &[("Content-Type", "application/json")],
            held.to_string().as_bytes(),
        )
        .await;
    let first = _hold
        .next(Duration::from_secs(10))
        .await
        .expect("held start answers");
    assert!(first["started"].is_u64(), "a started frame: {first:?}");
    let before = f
        .rest
        .rpc(&json!({ "command": "true", "job": { "op": "list" } }))
        .await
        .json()["jobs"]
        .clone();
    assert_eq!(
        before[0]["kept"], false,
        "a held job starts unvouched: {before:?}"
    );

    let addr: SocketAddr = f.execd.addr.into();
    let tok = format!("Bearer {BEARER}");
    let basic = format!("Basic {BEARER}");
    let lower = format!("bearer {BEARER}");
    let variants: Vec<(&str, Vec<(&str, &str)>)> = vec![
        ("no Authorization", vec![]),
        ("wrong token", vec![("Authorization", "Bearer wrong-token")]),
        ("empty token", vec![("Authorization", "Bearer ")]),
        ("another scheme", vec![("Authorization", basic.as_str())]),
        ("lowercase scheme", vec![("Authorization", lower.as_str())]),
        (
            "two Authorization headers",
            vec![
                ("Authorization", tok.as_str()),
                ("Authorization", "Bearer x"),
            ],
        ),
    ];
    for (method, path) in ROUTES {
        let (target, body) = effect_request(&dir, method, path);
        for (name, headers) in &variants {
            let a = Rest::new(addr, None)
                .call(method, &target, headers, &body)
                .await;
            assert_eq!(a.status, 401, "{method} {path} with {name}");
            assert_error(&a, 401, "unauthorized");
        }
    }
    // An unknown /v1 path is also refused before it is looked up.
    let a = Rest::new(addr, None)
        .call("GET", "/v1/no-such-route", &[], b"")
        .await;
    assert_error(&a, 401, "unauthorized");

    // Nothing happened.
    assert!(
        !dir.join("exec-ran").exists(),
        "an unauthenticated exec ran"
    );
    assert!(
        !dir.join("put-ran").exists(),
        "an unauthenticated write landed"
    );
    assert!(
        !dir.join("untarred").exists(),
        "an unauthenticated archive landed"
    );
    assert_eq!(
        std::fs::read_to_string(dir.join("precious")).unwrap(),
        "keep me"
    );
    let a = f
        .rest
        .rpc(&json!({ "command": "true", "job": { "op": "list" } }))
        .await;
    let jobs = a.json()["jobs"].as_array().unwrap().clone();
    assert_eq!(jobs.len(), 1, "a job was started: {jobs:?}");
    assert_eq!(jobs[0]["id"], "keepme");
    assert_eq!(
        jobs[0]["state"], "running",
        "the job was signalled or stopped"
    );
    assert_eq!(jobs[0]["kept"], false, "the job was patched");
    assert_eq!(
        Value::Array(jobs.clone()),
        before,
        "an unauthenticated call changed the job's row"
    );

    // The same job answers the right bearer: the 401s were about the bearer.
    let a = f.rest.call("GET", "/v1/jobs/keepme", &[], b"").await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
}

// ------------------------------------------------------------------- row 29: error shape

/// row: 29
#[tokio::test]
async fn errors_from_every_area_have_the_one_shape() {
    let f = start().await;
    let dir = f.execd.dir.path().to_path_buf();
    std::fs::write(dir.join("a-file"), "hello").unwrap();
    std::fs::create_dir(dir.join("a-dir")).unwrap();
    std::fs::write(dir.join("a-dir/inner"), "x").unwrap();
    let d = dir.display();

    // exec
    let a = f
        .rest
        .json(
            "POST",
            "/v1/exec",
            &json!({ "command": "true", "bogus": 1 }),
        )
        .await;
    assert_error(&a, 400, "unknown_field");
    assert!(
        a.json()["error"]["message"]
            .as_str()
            .unwrap()
            .contains("bogus")
    );
    let a = f
        .rest
        .json("POST", "/v1/exec", &json!({ "args": [] }))
        .await;
    assert_error(&a, 400, "invalid_request");
    let a = f
        .rest
        .json(
            "POST",
            "/v1/exec",
            &json!({ "command": "true", "env": { "EXECD_X": "1" } }),
        )
        .await;
    assert_error(&a, 400, "invalid_request");

    // jobs
    let a = f.rest.call("GET", "/v1/jobs/nope", &[], b"").await;
    assert_error(&a, 404, "job_not_found");
    let a = f.rest.call("GET", "/v1/jobs/nope/output", &[], b"").await;
    assert_error(&a, 404, "job_not_found");
    let a = f
        .rest
        .json(
            "POST",
            "/v1/jobs/nope/signal",
            &json!({ "signal": "SIGTERM" }),
        )
        .await;
    assert_error(&a, 404, "job_not_found");
    let a = f.rest.json("POST", "/v1/jobs/nope/stop", &json!({})).await;
    assert_error(&a, 404, "job_not_found");
    let a = f
        .rest
        .json("PATCH", "/v1/jobs/nope", &json!({ "seen": 1 }))
        .await;
    assert_error(&a, 404, "job_not_found");
    let a = f.rest.call("POST", "/v1/jobs/nope/stdin", &[], b"x").await;
    assert_error(&a, 404, "job_not_found");
    let a = f
        .rest
        .json(
            "POST",
            "/v1/jobs",
            &json!({ "id": "j1", "command": "true", "typo": 1 }),
        )
        .await;
    assert_error(&a, 400, "unknown_field");
    let a = f
        .rest
        .json(
            "POST",
            "/v1/jobs",
            &json!({ "id": "Bad Id", "command": "true" }),
        )
        .await;
    // DESIGN.md "Job error codes": a bad id and a wipe with no scope have codes of their own.
    assert_error(&a, 400, "invalid_job_id");
    let a = f.rest.call("DELETE", "/v1/jobs", &[], b"").await; // no scope: refused, not a wipe
    assert_error(&a, 400, "missing_scope");
    // A PATCH body is validated before the job is looked up: an invalid body on a missing job is a 400.
    let a = f
        .rest
        .json("PATCH", "/v1/jobs/nope", &json!({ "kept": false }))
        .await;
    assert_error(&a, 400, "invalid_request");

    // files
    let a = f
        .rest
        .call("GET", &format!("/v1/files?path={d}/missing"), &[], b"")
        .await;
    assert_error(&a, 404, "not_found");
    let a = f
        .rest
        .call("GET", &format!("/v1/files/stat?path={d}/missing"), &[], b"")
        .await;
    assert_error(&a, 404, "not_found");
    let a = f
        .rest
        .call("GET", &format!("/v1/files?path={d}/a-dir"), &[], b"")
        .await;
    assert_error(&a, 400, "is_directory");
    let a = f
        .rest
        .call("GET", &format!("/v1/files/list?path={d}/a-file"), &[], b"")
        .await;
    assert_error(&a, 400, "not_a_directory");
    let a = f.rest.call("GET", "/v1/files", &[], b"").await;
    assert_error(&a, 400, "missing_path"); // DESIGN.md "File statuses"
    let a = f
        .rest
        .call("GET", &format!("/v1/files/search?path={d}&q=%28"), &[], b"")
        .await;
    assert_error(&a, 400, "invalid_query");
    let a = f
        .rest
        .call("DELETE", &format!("/v1/files?path={d}/a-dir"), &[], b"")
        .await;
    assert_error(&a, 409, "directory_not_empty");
    let a = f
        .rest
        .call(
            "PUT",
            &format!("/v1/files?path={d}/a-file"),
            &[("If-None-Match", "*")],
            b"new",
        )
        .await;
    assert_error(&a, 412, "precondition_failed");
    let a = f
        .rest
        .call(
            "GET",
            &format!("/v1/files?path={d}/a-file"),
            &[("Range", "bytes=100-200")],
            b"",
        )
        .await;
    assert_error(&a, 416, "range_not_satisfiable");
    assert_eq!(
        std::fs::read_to_string(dir.join("a-file")).unwrap(),
        "hello"
    );

    // the route itself
    let a = f.rest.call("GET", "/v1/no-such-route", &[], b"").await;
    assert_error(&a, 404, "not_found");
    let a = f.rest.call("GET", "/v1/exec", &[], b"").await;
    assert_error(&a, 405, "method_not_allowed");
    assert_eq!(
        a.header("allow"),
        Some("POST"),
        "the one method /v1/exec takes"
    );
}

// ------------------------------------------------------------------- row 30: heartbeats

/// The heartbeat frames of a stream whose command is silent for `secs` seconds, asking `interval`.
async fn beats(addr: SocketAddr, path: &str, interval: Option<&str>, secs: &str) -> usize {
    let rest = Rest::new(addr, Some(BEARER));
    let headers: Vec<(&str, &str)> = interval
        .map(|v| vec![("Keepalive-Ping-Interval", v)])
        .unwrap_or_default();
    let mut body = sh(&format!("sleep {secs}"));
    body["stream"] = json!(true);
    let mut s = rest
        .open("POST", path, &headers, body.to_string().as_bytes())
        .await;
    assert_eq!(s.status, 200);
    let mut n = 0;
    while let Some(f) = s.next(Duration::from_secs(30)).await {
        if f.as_object().is_some_and(|o| o.is_empty()) {
            n += 1;
        }
    }
    n
}

/// row: 30
#[tokio::test]
async fn keepalive_ping_interval_sets_the_exec_streams_beat() {
    let f = start().await;
    let addr: SocketAddr = f.execd.addr.into();
    // 1 s: beats at 1 s and 2 s of a 2.5 s silence; 2 s: one; 240 s: none. The RPC does the same.
    for path in ["/v1/exec", "/"] {
        assert_eq!(beats(addr, path, Some("1"), "2.5").await, 2, "{path} at 1");
        assert_eq!(beats(addr, path, Some("2"), "2.5").await, 1, "{path} at 2");
        assert_eq!(
            beats(addr, path, Some("240"), "2.5").await,
            0,
            "{path} at 240"
        );
    }
}

/// row: 30
#[tokio::test]
async fn an_invalid_keepalive_ping_interval_is_the_default_of_five_seconds() {
    let f = start().await;
    let addr: SocketAddr = f.execd.addr.into();
    // Silent for 5.5 s: the default sends one beat, a 1 s interval would send five.
    let bad = [
        "0",
        "-1",
        "abc",
        "1.5",
        "",
        "241",
        "99999999999999999999",
        "1 2",
    ];
    let mut tasks = tokio::task::JoinSet::new();
    for v in bad {
        tasks.spawn(async move { (v, beats(addr, "/v1/exec", Some(v), "5.5").await) });
    }
    tasks.spawn(async move { ("absent", beats(addr, "/v1/exec", None, "5.5").await) });
    while let Some(r) = tasks.join_next().await {
        let (v, n) = r.unwrap();
        assert_eq!(n, 1, "{v:?}: the server's own beat is 5 s");
    }
}

// ------------------------------------------------------------------- row 31: HTTP/1.1 and h2c

async fn h2_call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, hyper::HeaderMap, Vec<u8>) {
    let (send, resp, _conn) = h2_open(addr, method, path, headers, body).await;
    let (parts, body) = resp.into_parts();
    let bytes = tokio::time::timeout(Duration::from_secs(60), body.collect())
        .await
        .expect("an h2 body within 60 s")
        .unwrap()
        .to_bytes();
    drop(send);
    (parts.status.as_u16(), parts.headers, bytes.to_vec())
}

/// An h2c request, answered as far as its head; the connection task is returned to hang up with.
async fn h2_open(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (
    hyper::client::conn::http2::SendRequest<Full<Bytes>>,
    hyper::Response<hyper::body::Incoming>,
    tokio::task::JoinHandle<()>,
) {
    let mut b = hyper::Request::builder()
        .method(method)
        .uri(format!("http://{addr}{path}"));
    for (n, v) in headers {
        b = b.header(*n, *v);
    }
    let req = b.body(Full::new(Bytes::from(body.to_vec()))).unwrap();
    let sock = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (mut send, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(sock))
            .await
            .unwrap();
    let conn = tokio::spawn(async move {
        let _ = conn.await;
    });
    let resp = tokio::time::timeout(Duration::from_secs(30), send.send_request(req))
        .await
        .expect("an h2 head within 30 s")
        .unwrap();
    (send, resp, conn)
}

fn ndjson(bytes: &[u8]) -> Vec<Value> {
    String::from_utf8_lossy(bytes)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// The same call over HTTP/1.1 and h2c prior knowledge: the same status, `Content-Type` and body.
async fn same_both_ways(
    f: &Fix,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
    status: u16,
) -> Vec<u8> {
    let h1: Answer = f.rest.call(method, path, headers, body).await;
    let mut h2_headers = vec![("Authorization", format!("Bearer {BEARER}"))];
    h2_headers.extend(headers.iter().map(|(n, v)| (*n, v.to_string())));
    let refs: Vec<(&str, &str)> = h2_headers.iter().map(|(n, v)| (*n, v.as_str())).collect();
    let (s2, hd2, b2) = h2_call(f.execd.addr.into(), method, path, &refs, body).await;
    assert_eq!(
        h1.status,
        status,
        "h1 {method} {path}: {}",
        String::from_utf8_lossy(&h1.body)
    );
    assert_eq!(
        s2,
        status,
        "h2 {method} {path}: {}",
        String::from_utf8_lossy(&b2)
    );
    assert_eq!(
        h1.header("content-type"),
        hd2.get("content-type").map(|v| v.to_str().unwrap()),
        "{method} {path}: Content-Type"
    );
    let (j1, j2): (Value, Value) = (
        serde_json::from_slice(&h1.body).unwrap(),
        serde_json::from_slice(&b2).unwrap(),
    );
    assert_eq!(j1, j2, "{method} {path}: the bodies differ");
    b2
}

/// row: 31
#[tokio::test]
async fn the_same_rest_call_answers_alike_over_http1_and_h2c() {
    let f = start().await;
    let json_h = [("Content-Type", "application/json")];
    // A one-shot, with bytes that are not UTF-8.
    let body = sh(r"printf '\377\000x'; echo err >&2; exit 4").to_string();
    let b = same_both_ways(&f, "POST", "/v1/exec", &json_h, body.as_bytes(), 200).await;
    let v: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(v["exit_code"], 4);
    assert_eq!(v["stdout"], b64(b"\xff\x00x"));
    // Errors: the same shape.
    let bad = json!({ "command": "true", "typo": 1 }).to_string();
    let b = same_both_ways(&f, "POST", "/v1/exec", &json_h, bad.as_bytes(), 400).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["error"]["code"],
        "unknown_field"
    );
    same_both_ways(&f, "GET", "/v1/jobs/nope", &[], b"", 404).await;
    same_both_ways(&f, "GET", "/openapi.json", &[], b"", 200).await;
    // Unauthenticated over h2: 401 in the one error shape.
    let (s, _, b) = h2_call(
        f.execd.addr.into(),
        "POST",
        "/v1/exec",
        &json_h,
        body.as_bytes(),
    )
    .await;
    assert_eq!(s, 401);
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["error"]["code"],
        "unauthorized"
    );
    // The RPC too: the stream over h2c has the h1 frames.
    let mut sbody = sh("echo one; echo two >&2; exit 5");
    sbody["stream"] = json!(true);
    let sbody = sbody.to_string();
    let auth = format!("Bearer {BEARER}");
    let hdrs = [("Authorization", auth.as_str())];
    let (s, hd, b) = h2_call(
        f.execd.addr.into(),
        "POST",
        "/v1/exec",
        &hdrs,
        sbody.as_bytes(),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(hd.get("content-type").unwrap(), "application/x-ndjson");
    let frames = ndjson(&b);
    assert_eq!(frames.last().unwrap(), &json!({ "exit_code": 5 }));
    let out: Vec<u8> = frames
        .iter()
        .filter_map(|f| f.get("stdout"))
        .flat_map(|v| {
            base64::engine::general_purpose::STANDARD
                .decode(v.as_str().unwrap())
                .unwrap()
        })
        .collect();
    assert_eq!(out, b"one\n");
}

/// row: 31
#[tokio::test]
async fn an_h2c_stream_beats_and_hanging_up_kills_the_group() {
    let f = start().await;
    let addr: SocketAddr = f.execd.addr.into();
    let auth = format!("Bearer {BEARER}");
    // Heartbeats at the requested interval, over h2c.
    let mut body = sh("sleep 2.5");
    body["stream"] = json!(true);
    let (s, _, b) = h2_call(
        addr,
        "POST",
        "/v1/exec",
        &[("Authorization", &auth), ("Keepalive-Ping-Interval", "1")],
        body.to_string().as_bytes(),
    )
    .await;
    assert_eq!(s, 200);
    let beats = ndjson(&b)
        .iter()
        .filter(|f| f.as_object().unwrap().is_empty())
        .count();
    assert_eq!(beats, 2);

    // Hang up mid-stream: reset the connection, and the command's group dies.
    let pidfile = f.execd.dir.path().join("h2-pid");
    let mut body = sh(&format!(
        "sleep 300 & echo $! > {}; echo ready; wait",
        pidfile.display()
    ));
    body["stream"] = json!(true);
    let (send, resp, conn) = h2_open(
        addr,
        "POST",
        "/v1/exec",
        &[("Authorization", &auth)],
        body.to_string().as_bytes(),
    )
    .await;
    assert_eq!(resp.status(), 200);
    let mut incoming = resp.into_body();
    let frame = tokio::time::timeout(Duration::from_secs(10), incoming.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let data = frame.into_data().expect("a data frame");
    let first: Value = serde_json::from_slice(data.strip_suffix(b"\n").unwrap_or(&data))
        .expect("one NDJSON frame");
    assert_eq!(
        first,
        json!({ "stdout": base64::engine::general_purpose::STANDARD.encode("ready\n") }),
        "the first frame is exactly the command's first output"
    );
    let pid = read_pid(&pidfile).await;
    assert!(!gone(pid));
    drop(incoming);
    drop(send);
    conn.abort();
    wait_gone(pid, "h2 hang-up").await;
}

// ------------------------------------------------------------------- row 32: the RPC is unchanged

/// row: 32
#[tokio::test]
async fn the_rpc_is_unchanged_and_v1_exec_is_rest() {
    let f = start().await;
    let marker = f.execd.dir.path().join("v1-ran");
    // POST / and POST /exec (and any other path outside /v1/) exec, with the RPC's shapes.
    for path in ["/", "/exec", "/anything/at/all", "/v1exec"] {
        let a = f
            .rest
            .call("POST", path, &[], sh("echo hi").to_string().as_bytes())
            .await;
        assert_eq!(a.status, 200, "{path}");
        assert_eq!(
            a.json(),
            json!({ "exit_code": 0, "stdout": b64(b"hi\n"), "stderr": "" }),
            "{path}"
        );
        // The RPC's own errors stay sentences.
        let a = f.rest.call("POST", path, &[], b"{").await;
        assert_eq!(a.status, 400, "{path}");
        assert!(a.json()["error"].is_string(), "{path}: {:?}", a.json());
        // The job ops are still on it, `job` and all.
        let a = f
            .rest
            .call(
                "POST",
                path,
                &[],
                json!({ "command": "true", "job": { "op": "list" } })
                    .to_string()
                    .as_bytes(),
            )
            .await;
        assert_eq!(a.json(), json!({ "jobs": [] }), "{path}");
    }
    // The RPC's streams and job ops are not REST's: a held `start` is a stream on `/`.
    let a = f.rest.call("GET", "/", &[], b"").await;
    assert_eq!(a.status, 405);
    assert_eq!(a.json(), json!({ "error": "POST an exec request" }));

    // POST /v1/exec is REST: an RPC-only body is refused by field, and nothing runs.
    let mut body = sh(&format!("touch {}", marker.display()));
    body["job"] = json!({ "op": "list" });
    let a = f.rest.json("POST", "/v1/exec", &body).await;
    assert_error(&a, 400, "unknown_field");
    assert!(
        a.json()["error"]["message"]
            .as_str()
            .unwrap()
            .contains("job")
    );
    assert!(!marker.exists());
    // ... and so is any other POST under /v1/ that is not a route: it is never an exec.
    let a = f
        .rest
        .json(
            "POST",
            "/v1/not-a-route",
            &sh(&format!("touch {}", marker.display())),
        )
        .await;
    assert_error(&a, 404, "not_found");
    assert!(!marker.exists());
}

/// row: 32
#[tokio::test]
async fn a_full_server_answers_v1_503_with_retry_after() {
    let f = start_with(&[("EXECD_MAX_STREAMS", "1")]).await;
    // Hold the one slot with a stream.
    let mut body = sh("echo held; sleep 300");
    body["stream"] = json!(true);
    let mut held = f
        .rest
        .open("POST", "/v1/exec", &[], body.to_string().as_bytes())
        .await;
    assert_eq!(held.status, 200);
    held.next(Duration::from_secs(10)).await.unwrap();

    // Full: every /v1 request is a 503 in the error shape, with Retry-After, before its work.
    let marker = f.execd.dir.path().join("full-ran");
    let a = f
        .rest
        .json(
            "POST",
            "/v1/exec",
            &sh(&format!("touch {}", marker.display())),
        )
        .await;
    assert_error(&a, 503, "overloaded");
    assert_eq!(a.header("retry-after"), Some("1"));
    let a = f.rest.call("GET", "/v1/jobs", &[], b"").await;
    assert_error(&a, 503, "overloaded");
    assert_eq!(a.header("retry-after"), Some("1"));
    assert!(!marker.exists());
    // The RPC says the same in its own shape.
    let a = f.rest.rpc(&sh("true")).await;
    assert_eq!(a.status, 503);
    assert_eq!(a.header("retry-after"), Some("1"));
    assert!(a.json()["error"].is_string());

    // The slot comes back when the stream's client leaves, and the same request is served.
    drop(held);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let a = f.rest.json("POST", "/v1/exec", &sh("echo again")).await;
        if a.status == 200 {
            assert_eq!(a.json()["stdout"], b64(b"again\n"));
            break;
        }
        assert_error(&a, 503, "overloaded");
        assert!(Instant::now() < deadline, "the slot never came back");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
