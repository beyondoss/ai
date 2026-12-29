//! `Options::allow_origins`: a listed origin's preflight is answered before anything, its answers can be read, an
//! unlisted one sees execd as it was.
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
const OTHER: &str = "https://evil.example.com";
const KEY: (&str, &str) = ("Authorization", "Bearer k");
const CLAIMED: &str = "/_embed/x";

struct Server {
    addr: SocketAddr,
    handle: execd::Handle,
    dir: tempfile::TempDir,
    /// Calls of the authorizer and of the route hook.
    calls: Arc<AtomicUsize>,
}

/// execd with an authorizer and a route hook that claims [`CLAIMED`] and answers as an embedder with its own
/// CORS habits would.
async fn start(origins: &[&str], opts: impl FnOnce(&mut execd::Options)) -> Server {
    let dir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut o = execd::Options::new(dir.path());
    // A terminal's keeper is the `execd` binary: this test binary is not one.
    o.helper_exe = Some(support::BIN.into());
    o.allow_origins = origins.iter().map(|s| (*s).to_string()).collect();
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
            hyper::Response::builder()
                .header("access-control-allow-credentials", "true")
                .header("vary", "accept-encoding")
                .body(
                    Full::new(Bytes::from_static(b"claimed"))
                        .map_err(|e| match e {})
                        .boxed(),
                )
                .unwrap()
        }))
    }));
    opts(&mut o);
    let handle = execd::serve(ports::tokio_listener().await, o).unwrap();
    Server {
        addr: handle.local_addr(),
        handle,
        dir,
        calls,
    }
}

fn all<'a>(a: &'a Answer, name: &str) -> Vec<&'a str> {
    a.headers
        .iter()
        .filter(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
        .collect()
}

fn cors_headers(a: &Answer) -> Vec<&str> {
    a.headers
        .iter()
        .map(|(n, _)| n.as_str())
        .filter(|n| {
            let n = n.to_ascii_lowercase();
            n.starts_with("access-control-") || n == "vary"
        })
        .collect()
}

fn assert_readable(a: &Answer, what: &str) {
    assert_eq!(all(a, "access-control-allow-origin"), [PAGE], "{what}");
    assert_eq!(all(a, "access-control-expose-headers"), ["*"], "{what}");
    assert!(all(a, "vary").contains(&"origin"), "{what}");
    assert!(
        all(a, "access-control-allow-credentials").is_empty(),
        "{what}"
    );
}

async fn preflight(
    addr: SocketAddr,
    origin: &str,
    path: &str,
    method: &str,
    asked: &str,
) -> Answer {
    send(
        addr,
        "OPTIONS",
        path,
        &[
            ("Origin", origin),
            ("Access-Control-Request-Method", method),
            ("Access-Control-Request-Headers", asked),
        ],
        b"",
    )
    .await
}

#[tokio::test]
async fn a_listed_origins_preflight_is_answered_before_authentication_and_runs_nothing() {
    let s = start(&[PAGE], |_| {}).await;
    for (path, method) in [
        ("/", "POST"),
        ("/exec", "POST"),
        ("/v1/exec", "POST"),
        ("/v1/files?path=a", "PUT"),
        ("/v1/logs", "GET"),
        ("/v1/jobs/x", "PATCH"),
        ("/v1/jobs/x", "DELETE"),
        (CLAIMED, "POST"),
    ] {
        let asked = "authorization, content-type, x-anything";
        let a = preflight(s.addr, PAGE, path, method, asked).await;
        assert_eq!(a.status, 204, "{method} {path}");
        assert_eq!(all(&a, "access-control-allow-origin"), [PAGE], "{path}");
        assert_eq!(all(&a, "access-control-allow-methods"), [method], "{path}");
        assert_eq!(all(&a, "access-control-allow-headers"), [asked], "{path}");
        assert_eq!(all(&a, "access-control-max-age"), ["600"], "{path}");
        assert_eq!(all(&a, "vary"), ["origin"], "{path}");
        assert!(all(&a, "access-control-allow-credentials").is_empty());
    }
    // A body that would run if the request were read as an exec.
    let body = json!({"command":"touch","args":["ran"]}).to_string();
    let a = send(
        s.addr,
        "OPTIONS",
        "/",
        &[("Origin", PAGE), ("Access-Control-Request-Method", "POST")],
        body.as_bytes(),
    )
    .await;
    assert_eq!(a.status, 204);
    assert!(all(&a, "access-control-allow-headers").is_empty());
    assert!(!s.dir.path().join("ran").exists());
    assert_eq!(s.calls.load(Ordering::SeqCst), 0, "authorizer or hook ran");
    assert_eq!(s.handle.activity().in_flight, 0);
}

#[tokio::test]
async fn a_preflight_past_the_size_limit_is_allowed_nothing() {
    let s = start(&[PAGE], |_| {}).await;
    let fits = "a".repeat(1024);
    let a = preflight(s.addr, PAGE, "/", &"M".repeat(32), &fits).await;
    assert_eq!(all(&a, "access-control-allow-headers"), [fits.as_str()]);
    for (method, asked) in [
        ("POST".to_string(), "a".repeat(1025)),
        ("M".repeat(33), "a".to_string()),
    ] {
        let a = preflight(s.addr, PAGE, "/", &method, &asked).await;
        assert_eq!(a.status, 204);
        assert!(cors_headers(&a).is_empty(), "{:?}", a.headers);
    }
}

#[tokio::test]
async fn every_answer_to_a_listed_origin_can_be_read() {
    let s = start(&[PAGE, "http://localhost:3000"], |_| {}).await;
    std::fs::write(s.dir.path().join("f"), "x").unwrap();
    let file = format!("/v1/files?path={}", s.dir.path().join("f").display());
    let run = json!({"command":"true","timeout_ms":5000});
    let stream = json!({"command":"true","stream":true,"timeout_ms":5000});
    let terminal = json!({"command":"true","job":{
        "op":"start","scope":"s","id":"t","hold":true,"pty":{"cols":80,"rows":24}}});
    let jobs = json!({"command":"true","job":{"op":"list","scope":"s"}});
    let rest = json!({"command":"true"});
    let cases: [(&str, &str, Option<&serde_json::Value>, bool, u16); 16] = [
        ("POST", "/", Some(&run), true, 200),
        ("POST", "/", Some(&stream), true, 200),
        ("POST", "/", Some(&terminal), true, 200),
        ("POST", "/", Some(&jobs), true, 200),
        ("POST", "/", Some(&run), false, 401),
        ("GET", "/exec", None, true, 405),
        ("POST", "/v1/exec", Some(&rest), true, 200),
        ("GET", "/v1/jobs", None, true, 200),
        ("GET", "/v1/logs", None, true, 200),
        ("GET", &file, None, true, 200),
        ("GET", "/v1/nope", None, true, 404),
        ("GET", "/v1/jobs", None, false, 401),
        ("GET", "/openapi.json", None, true, 200),
        ("GET", "/livez", None, false, 200),
        ("POST", CLAIMED, None, true, 200),
        ("POST", CLAIMED, None, false, 401),
    ];
    for (method, path, body, keyed, status) in cases {
        let mut headers = vec![("Origin", PAGE)];
        if keyed {
            headers.push(KEY);
        }
        let body = body.map(|b| b.to_string()).unwrap_or_default();
        let a = send(s.addr, method, path, &headers, body.as_bytes()).await;
        let what = format!("{method} {path} {body} keyed={keyed}");
        assert_eq!(a.status, status, "{what}");
        assert_readable(&a, &what);
    }
    // The second entry is named as itself.
    let a = send(
        s.addr,
        "GET",
        "/livez",
        &[("Origin", "http://localhost:3000")],
        b"",
    )
    .await;
    assert_eq!(
        all(&a, "access-control-allow-origin"),
        ["http://localhost:3000"]
    );
    // The embedder's own `Vary` stays.
    let a = send(s.addr, "GET", CLAIMED, &[("Origin", PAGE), KEY], b"").await;
    assert_eq!(all(&a, "vary"), ["accept-encoding", "origin"]);
}

#[tokio::test]
async fn a_refusal_for_load_can_be_read() {
    let s = start(&[PAGE], |o| o.max_in_flight = Some(0)).await;
    for (method, path) in [("POST", "/"), ("GET", "/v1/jobs")] {
        let a = send(s.addr, method, path, &[("Origin", PAGE), KEY], b"").await;
        assert_eq!(a.status, 503, "{path}");
        assert_readable(&a, path);
    }
}

#[tokio::test]
async fn http2_is_answered_the_same() {
    let s = start(&[PAGE], |_| {}).await;
    let sock = tokio::net::TcpStream::connect(s.addr).await.unwrap();
    let (mut h2, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(sock))
            .await
            .unwrap();
    tokio::spawn(conn);
    let url = format!("http://{}/", s.addr);
    let req = hyper::Request::options(&url)
        .header("origin", PAGE)
        .header("access-control-request-method", "POST")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = h2.send_request(req).await.unwrap();
    assert_eq!(resp.status(), 204);
    assert_eq!(resp.headers()["access-control-allow-origin"], PAGE);
    assert_eq!(resp.headers()["access-control-allow-methods"], "POST");
    for (keyed, status) in [(true, 200), (false, 401)] {
        let mut req = hyper::Request::post(&url).header("origin", PAGE);
        if keyed {
            req = req.header("authorization", "Bearer k");
        }
        let body = json!({"command":"true","stream":true,"timeout_ms":5000}).to_string();
        let resp = h2
            .send_request(req.body(Full::new(Bytes::from(body))).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), status);
        assert_eq!(resp.headers()["access-control-allow-origin"], PAGE);
        assert_eq!(resp.headers()["access-control-expose-headers"], "*");
        resp.into_body().collect().await.unwrap();
    }
}

#[tokio::test]
async fn an_unlisted_origin_sees_execd_as_it_was() {
    let s = start(&[PAGE], |_| {}).await;
    // The listed one, so this test is not satisfied by a server that does nothing.
    assert_eq!(
        preflight(s.addr, PAGE, "/v1/exec", "POST", "a")
            .await
            .status,
        204
    );
    for origin in [
        OTHER,
        "https://app.example.com:8443",
        "http://app.example.com",
        "null",
    ] {
        // With a route hook set, a refused request of any method is a `401`.
        for path in ["/", "/v1/exec"] {
            let a = preflight(s.addr, origin, path, "POST", "a").await;
            assert_eq!(a.status, 401, "{origin} {path}");
            assert!(cors_headers(&a).is_empty(), "{:?}", a.headers);
        }
        let a = send(s.addr, "GET", "/livez", &[("Origin", origin)], b"").await;
        assert!(cors_headers(&a).is_empty(), "{:?}", a.headers);
    }
    // No origin, or two of them.
    for headers in [vec![], vec![("Origin", PAGE), ("Origin", OTHER)]] {
        let a = send(s.addr, "GET", "/livez", &headers, b"").await;
        assert!(cors_headers(&a).is_empty(), "{:?}", a.headers);
    }
    // An `OPTIONS` that is no preflight is refused as before, and can be read.
    let a = send(s.addr, "OPTIONS", "/", &[("Origin", PAGE)], b"").await;
    assert_eq!(a.status, 401);
    assert_readable(&a, "OPTIONS with no requested method");
}

#[tokio::test]
async fn star_names_star_and_does_not_vary() {
    let s = start(&["*"], |_| {}).await;
    let a = preflight(s.addr, OTHER, "/", "POST", "a").await;
    assert_eq!(a.status, 204);
    assert_eq!(all(&a, "access-control-allow-origin"), ["*"]);
    assert!(all(&a, "vary").is_empty());
    let a = send(s.addr, "POST", "/", &[("Origin", OTHER)], b"{}").await;
    assert_eq!(a.status, 401);
    assert_eq!(all(&a, "access-control-allow-origin"), ["*"]);
    assert_eq!(all(&a, "access-control-expose-headers"), ["*"]);
    assert!(all(&a, "vary").is_empty());
}

#[tokio::test]
async fn serve_refuses_a_list_it_cannot_honour() {
    let refused = |origins: &[&str], bearer: Option<&str>, insecure: bool| {
        let mut o = execd::Options::new("/tmp");
        o.allow_origins = origins.iter().map(|s| (*s).to_string()).collect();
        o.bearer = bearer.map(str::to_string);
        o.insecure_no_auth = insecure;
        async move {
            match execd::serve(ports::tokio_listener().await, o) {
                Ok(_) => panic!("served"),
                Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::InvalidInput, "{e}"),
            }
        }
    };
    // A malformed entry.
    refused(&["https://app.example.com/"], Some("k"), false).await;
    refused(&[PAGE, ""], Some("k"), false).await;
    // `*` with others.
    refused(&["*", PAGE], Some("k"), false).await;
    refused(&[PAGE, "*"], Some("k"), false).await;
    // `*` with no authentication, on loopback and when asked to be insecure.
    refused(&["*"], None, false).await;
    refused(&["*"], None, true).await;
}

/// The binary reads `EXECD_ALLOW_ORIGINS`, and refuses to start on a list `serve` refuses.
#[tokio::test]
async fn the_binary_reads_its_origins_from_the_environment() {
    let execd = Execd::start(
        &[(
            "EXECD_ALLOW_ORIGINS",
            "https://a.example, https://app.example.com",
        )],
        &[],
    );
    let addr = SocketAddr::V4(execd.addr);
    let a = preflight(addr, PAGE, "/", "POST", "content-type").await;
    assert_eq!(a.status, 204);
    assert_eq!(all(&a, "access-control-allow-origin"), [PAGE]);
    for list in ["*", "https://app.example.com/", "*,https://app.example.com"] {
        let (status, log) = Execd::run_to_exit(
            &[
                ("EXECD_LISTEN", ports::CHILD_LISTEN),
                ("EXECD_ALLOW_ORIGINS", list),
            ],
            &[],
            false,
        );
        assert_eq!(status.code(), Some(1), "{list}: {log}");
        assert!(log.contains("EXECD_ALLOW_ORIGINS"), "{list}: {log}");
    }
}
