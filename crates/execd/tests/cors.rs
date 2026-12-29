//! `Options::allow_origins` through the server over HTTP: what a page on a listed origin, and on any other, is told.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use beyond_test_support::ports;
use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::json;
use support::Execd;
use support::http::{Answer, send};

const PAGE: &str = "https://app.example.com";
const KEY: (&str, &str) = ("Authorization", "Bearer k");
const CLAIMED: &str = "/_embed/x";

fn options(origins: &[&str], root: &std::path::Path) -> execd::Options {
    let mut o = execd::Options::new(root);
    o.allow_origins = origins.iter().map(|s| (*s).to_string()).collect();
    // A terminal's keeper is the `execd` binary: this test binary is not one.
    o.helper_exe = Some(support::BIN.into());
    o
}

fn one<'a>(a: &'a Answer, name: &str) -> Option<&'a str> {
    let mut all = a
        .headers
        .iter()
        .filter(|(n, _)| n.eq_ignore_ascii_case(name));
    let first = all.next().map(|(_, v)| v.as_str());
    assert!(all.next().is_none() || name == "vary", "two {name}");
    first
}

fn silent(a: &Answer) -> bool {
    !a.headers.iter().any(|(n, _)| {
        n.to_ascii_lowercase().starts_with("access-control-") || n.eq_ignore_ascii_case("vary")
    })
}

async fn preflight(
    addr: SocketAddr,
    origin: &str,
    path: &str,
    method: &str,
    asked: &str,
) -> Answer {
    let headers = [
        ("Origin", origin),
        ("Access-Control-Request-Method", method),
        ("Access-Control-Request-Headers", asked),
    ];
    send(addr, "OPTIONS", path, &headers, b"").await
}

#[tokio::test]
async fn a_listed_origin_can_call_and_any_other_sees_execd_as_it_was() {
    let dir = tempfile::tempdir().unwrap();

    // A start is refused for an entry that is not an origin as a browser sends it, for `*` beside others and for
    // `*` with no authentication.
    for (list, bearer, insecure) in [
        (&[PAGE, ""][..], true, false),
        (&["https://app.example.com/"], true, false),
        (&["https://app.example.com:443"], true, false),
        (&["https://App.example.com"], true, false),
        (&["app.example.com"], true, false),
        (&["null"], true, false),
        (&["*", PAGE], true, false),
        (&["*"], false, false),
        (&["*"], false, true),
    ] {
        let mut o = options(list, dir.path());
        o.bearer = bearer.then(|| "k".to_string());
        o.insecure_no_auth = insecure;
        let e = execd::serve(ports::tokio_listener().await, o)
            .err()
            .unwrap_or_else(|| panic!("served {list:?}"));
        assert_eq!(e.kind(), std::io::ErrorKind::InvalidInput, "{e}");
    }

    // An authorizer and a route hook whose claimed answer has CORS habits of its own.
    let calls = Arc::new(AtomicUsize::new(0));
    let mut o = options(
        &[PAGE, "http://[::1]:3000", "tauri://localhost"],
        dir.path(),
    );
    let n = calls.clone();
    o.authorizer = Some(Arc::new(move |h: &execd::HeaderMap| {
        n.fetch_add(1, Ordering::SeqCst);
        h.get("authorization").is_some_and(|v| v == "Bearer k")
    }));
    let n = calls.clone();
    o.route_hook = Some(Arc::new(move |req: execd::HttpRequest| {
        if req.uri().path() != CLAIMED {
            return execd::Route::Declined(req);
        }
        n.fetch_add(1, Ordering::SeqCst);
        execd::Route::Claimed(Box::pin(async {
            let body = Full::new(Bytes::from_static(b"claimed"));
            hyper::Response::builder()
                .header("access-control-allow-credentials", "true")
                .header("vary", "accept-encoding")
                .body(body.map_err(|e| match e {}).boxed())
                .unwrap()
        }))
    }));
    let server = execd::serve(ports::tokio_listener().await, o).unwrap();
    let addr = server.local_addr();

    // A preflight is answered before the authorizer and the hook, and runs nothing, whatever its body says.
    for (path, method) in [
        ("/", "POST"),
        ("/v1/files?path=a", "PUT"),
        (CLAIMED, "POST"),
    ] {
        let a = preflight(addr, PAGE, path, method, "authorization, x-a").await;
        assert_eq!(a.status, 204, "{path}");
        assert_eq!(one(&a, "access-control-allow-origin"), Some(PAGE));
        assert_eq!(one(&a, "access-control-allow-methods"), Some(method));
        assert_eq!(
            one(&a, "access-control-allow-headers"),
            Some("authorization, x-a")
        );
        assert_eq!(one(&a, "access-control-max-age"), Some("600"));
        assert_eq!(one(&a, "vary"), Some("origin"));
        assert_eq!(one(&a, "access-control-allow-credentials"), None);
    }
    let body = json!({"command":"touch","args":["ran"]}).to_string();
    let asks = [("Origin", PAGE), ("Access-Control-Request-Method", "POST")];
    let a = send(addr, "OPTIONS", "/", &asks, body.as_bytes()).await;
    assert_eq!(a.status, 204);
    assert!(!dir.path().join("ran").exists());
    assert_eq!(calls.load(Ordering::SeqCst), 0, "authorizer or hook ran");
    // Past the size limit nothing is allowed.
    let a = preflight(addr, PAGE, "/", &"M".repeat(32), &"a".repeat(1024)).await;
    assert!(!silent(&a));
    for (method, asked) in [("POST", "a".repeat(1025)), (&*"M".repeat(33), "a".into())] {
        let a = preflight(addr, PAGE, "/", method, &asked).await;
        assert_eq!(a.status, 204);
        assert!(silent(&a), "{:?}", a.headers);
    }

    // Every answer to a listed origin can be read: one-shot, stream, terminal, REST, refusals, the claimed one.
    let run = json!({"command":"true","timeout_ms":5000}).to_string();
    let stream = json!({"command":"true","stream":true,"timeout_ms":5000}).to_string();
    let terminal = json!({"command":"true","job":{
        "op":"start","scope":"s","id":"t","hold":true,"pty":{"cols":80,"rows":24}}})
    .to_string();
    for (method, path, body, keyed, status) in [
        ("POST", "/", run.as_str(), true, 200),
        ("POST", "/", &stream, true, 200),
        ("POST", "/", &terminal, true, 200),
        ("POST", "/", &run, false, 401),
        ("GET", "/v1/logs", "", true, 200),
        ("GET", "/v1/nope", "", true, 404),
        ("GET", "/v1/jobs", "", false, 401),
        ("GET", "/livez", "", false, 200),
        ("POST", CLAIMED, "", true, 200),
        ("POST", CLAIMED, "", false, 401),
    ] {
        let mut headers = vec![("Origin", PAGE)];
        headers.extend(keyed.then_some(KEY));
        let a = send(addr, method, path, &headers, body.as_bytes()).await;
        let what = format!("{method} {path} keyed={keyed}");
        assert_eq!(a.status, status, "{what}");
        assert_eq!(one(&a, "access-control-allow-origin"), Some(PAGE), "{what}");
        assert_eq!(
            one(&a, "access-control-expose-headers"),
            Some("*"),
            "{what}"
        );
        assert!(
            a.headers
                .iter()
                .any(|(n, v)| n.eq_ignore_ascii_case("vary") && v == "origin")
        );
        assert_eq!(one(&a, "access-control-allow-credentials"), None, "{what}");
    }

    // Over h2c too.
    let sock = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (mut h2, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(sock))
            .await
            .unwrap();
    tokio::spawn(conn);
    let url = format!("http://{addr}/");
    for (method, status) in [("OPTIONS", 204), ("POST", 401)] {
        let req = hyper::Request::builder()
            .method(method)
            .uri(&url)
            .header("origin", PAGE)
            .header("access-control-request-method", "POST")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = h2.send_request(req).await.unwrap();
        assert_eq!(resp.status(), status);
        assert_eq!(resp.headers()["access-control-allow-origin"], PAGE);
        resp.into_body().collect().await.unwrap();
    }

    // Another origin, none, or two: nothing is added, and its preflight is refused as any unkeyed request is.
    for origin in ["https://evil.example.com", "http://app.example.com", "null"] {
        let a = preflight(addr, origin, "/v1/exec", "POST", "a").await;
        assert_eq!(a.status, 401, "{origin}");
        assert!(silent(&a), "{:?}", a.headers);
    }
    for headers in [vec![], vec![("Origin", PAGE), ("Origin", PAGE)]] {
        assert!(silent(&send(addr, "GET", "/livez", &headers, b"").await));
    }
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;

    // `*`, through the binary's `EXECD_ALLOW_ORIGINS`: named as `*`, with no `Vary`, and a bad list stops the start.
    let execd = Execd::start(&[("EXECD_ALLOW_ORIGINS", "*")], &[("EXECD_BEARER", "k")]);
    let addr = SocketAddr::V4(execd.addr);
    for a in [
        preflight(addr, PAGE, "/", "POST", "a").await,
        send(addr, "POST", "/", &[("Origin", PAGE)], b"{}").await,
    ] {
        assert_eq!(one(&a, "access-control-allow-origin"), Some("*"));
        assert_eq!(one(&a, "vary"), None);
    }
    // A comma separated list, spaces and all.
    let execd = Execd::start(
        &[(
            "EXECD_ALLOW_ORIGINS",
            &*format!("https://a.example, {PAGE}"),
        )],
        &[],
    );
    let a = preflight(SocketAddr::V4(execd.addr), PAGE, "/", "POST", "a").await;
    assert_eq!(one(&a, "access-control-allow-origin"), Some(PAGE));
    let (status, log) = Execd::run_to_exit(
        &[
            ("EXECD_LISTEN", ports::CHILD_LISTEN),
            (
                "EXECD_ALLOW_ORIGINS",
                "https://a.example, https://b.example/",
            ),
        ],
        &[],
        false,
    );
    assert_eq!(status.code(), Some(1), "{log}");
    assert!(log.contains("EXECD_ALLOW_ORIGINS"), "{log}");
}
