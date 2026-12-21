//! `Access::LogsOnly`, the level of a node-held reader token (ADR 0005, L4 and L8), over real HTTP against a real
//! execd. The authorizer maps the `x-level` header to a level: `full`, `logs` or (anything else) `Deny`.
//!
//! - `LogsOnly` reads logs, its own scope's and every scope's (`all_scopes`, with no `log_grant` set), and runs
//!   nothing else: no exec, no job op but `logs`, no `/v1/` route but `GET /v1/logs`, no path the route hook may
//!   claim. The refusal is
//!   `403`, and nothing ran (a marker file is never made, the hook is never called);
//! - `Full` is unchanged: everything runs, and `all_scopes` still needs the embedder's `log_grant`;
//! - `Deny` is `401` everywhere, the health path excepted.
//!
//! ```sh
//! cargo test -p beyond-execd --test logs_only
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use beyond_test_support::ports;
use http_body_util::{BodyExt as _, Full};
use serde_json::{Value, json};
use support::http::{post, send};

const FULL: [(&str, &str); 1] = [("x-level", "full")];
const LOGS: [(&str, &str); 1] = [("x-level", "logs")];
const DENY: [(&str, &str); 1] = [("x-level", "nope")];
const CLAIMED: &str = "/_embed/hook";

struct Rig {
    server: execd::Handle,
    dir: tempfile::TempDir,
    hooked: Arc<AtomicUsize>,
}

async fn rig(log_grant: bool) -> Rig {
    let dir = tempfile::tempdir().unwrap();
    let mut o = execd::Options::new(dir.path());
    o.authorizer = Some(Arc::new(|h: &execd::HeaderMap| {
        match h.get("x-level").and_then(|v| v.to_str().ok()) {
            Some("full") => execd::Access::Full,
            Some("logs") => execd::Access::LogsOnly,
            _ => execd::Access::Deny,
        }
    }));
    if log_grant {
        o.log_grant = Some(Arc::new(|h| h.contains_key("x-logs-all")));
    }
    let hooked = Arc::new(AtomicUsize::new(0));
    let seen = hooked.clone();
    o.route_hook = Some(Arc::new(move |req: execd::HttpRequest| {
        if req.uri().path() != CLAIMED {
            return execd::Route::Declined(req);
        }
        seen.fetch_add(1, Ordering::SeqCst);
        execd::Route::Claimed(Box::pin(async {
            hyper::Response::new(
                Full::new(bytes::Bytes::from_static(b"hooked"))
                    .map_err(|never| match never {})
                    .boxed(),
            )
        }))
    }));
    let server = execd::serve(ports::tokio_listener().await, o).unwrap();
    Rig {
        server,
        dir,
        hooked,
    }
}

impl Rig {
    async fn rpc(&self, headers: &[(&str, &str)], body: Value) -> support::http::Answer {
        post(self.server.local_addr(), headers, &body).await
    }

    async fn rpc_at(
        &self,
        path: &str,
        headers: &[(&str, &str)],
        body: Value,
    ) -> support::http::Answer {
        send(
            self.server.local_addr(),
            "POST",
            path,
            headers,
            body.to_string().as_bytes(),
        )
        .await
    }

    async fn path(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
    ) -> support::http::Answer {
        send(self.server.local_addr(), method, path, headers, b"").await
    }

    /// Two ended jobs in two scopes, started by a `Full` request.
    async fn two_scopes(&self) {
        for (scope, name, line) in [("a", "web", "from-a"), ("b", "cache", "from-b")] {
            let r = self
                .rpc(
                    &FULL,
                    json!({ "command": "sh", "args": ["-c", format!("echo {line}")],
                            "job": { "op": "start", "scope": scope, "id": name, "name": name, "hold": false } }),
                )
                .await;
            assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        }
        let deadline = Instant::now() + Duration::from_secs(15);
        while self.server.activity().jobs_alive != 0 {
            assert!(Instant::now() < deadline, "the jobs did not end");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn marker(&self) -> std::path::PathBuf {
        self.dir.path().join("ran")
    }
}

fn lines(a: &support::http::Answer) -> Vec<String> {
    let mut v: Vec<String> = a
        .frames()
        .iter()
        .filter_map(|f| f.get("line").and_then(Value::as_str).map(str::to_owned))
        .collect();
    v.sort();
    v
}

fn logs_op(extra: Value) -> Value {
    let mut job = json!({ "op": "logs", "scope": "a" });
    job.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    json!({ "command": "true", "job": job })
}

/// Liveness: a `LogsOnly` token reads its own scope, and every scope with `all_scopes`, with no `log_grant` set.
#[tokio::test]
async fn a_logs_only_token_reads_logs_of_every_scope() {
    let rig = rig(false).await;
    rig.two_scopes().await;
    let own = rig.rpc(&LOGS, logs_op(json!({}))).await;
    assert_eq!(own.status, 200, "{}", String::from_utf8_lossy(&own.body));
    assert_eq!(lines(&own), ["from-a"]);
    let all = rig.rpc(&LOGS, logs_op(json!({ "all_scopes": true }))).await;
    assert_eq!(all.status, 200, "{}", String::from_utf8_lossy(&all.body));
    assert_eq!(lines(&all), ["from-a", "from-b"]);
    rig.server.shutdown().await;
}

/// Safety: whatever else a `LogsOnly` token sends is `403` and runs nothing, over the RPC, the REST routes and the
/// route hook.
#[tokio::test]
async fn a_logs_only_token_runs_nothing_but_logs() {
    let rig = rig(false).await;
    rig.two_scopes().await;
    let touch = format!("touch {}", rig.marker().display());
    let ran = || rig.marker().exists();

    // The exec request, one-shot and streamed; a job's start.
    for body in [
        json!({ "command": "sh", "args": ["-c", touch] }),
        json!({ "command": "sh", "args": ["-c", touch], "stream": true }),
        json!({ "command": "sh", "args": ["-c", touch],
                "job": { "op": "start", "scope": "z", "id": "x", "name": "x", "hold": false } }),
        // `job` is not an object, or has no op, or an op that is not `logs` by one letter: exec, as the server reads it.
        json!({ "command": "sh", "args": ["-c", touch], "job": true }),
        json!({ "command": "sh", "args": ["-c", touch], "job": {} }),
        json!({ "command": "sh", "args": ["-c", touch], "job": { "op": "Logs" } }),
        json!({ "command": "sh", "args": ["-c", touch], "job": { "op": "logs " } }),
    ] {
        let r = rig.rpc(&LOGS, body.clone()).await;
        assert_eq!(
            r.status,
            403,
            "{body}: {}",
            String::from_utf8_lossy(&r.body)
        );
        assert_eq!(r.json(), json!({ "error": "forbidden" }));
    }
    // Every other job op, on a real job and not.
    for op in [
        "start", "attach", "write", "signal", "wipe", "commit", "reopen", "list", "status", "stop",
        "bogus",
    ] {
        let r = rig
            .rpc(
                &LOGS,
                json!({ "command": "true",
                        "job": { "op": op, "scope": "a", "id": "web", "all_scopes": true } }),
            )
            .await;
        assert_eq!(
            r.status,
            403,
            "op {op}: {}",
            String::from_utf8_lossy(&r.body)
        );
    }
    assert!(!ran(), "a refused request ran its command");
    // The jobs the refused requests aimed at are untouched: the logs still read.
    let again = rig.rpc(&LOGS, logs_op(json!({ "all_scopes": true }))).await;
    assert_eq!(lines(&again), ["from-a", "from-b"]);

    // Every `/v1/` route, files and archives and the OpenAPI document among them.
    for (method, path) in [
        ("POST", "/v1/exec"),
        ("GET", "/v1/jobs"),
        ("POST", "/v1/jobs"),
        ("DELETE", "/v1/jobs"),
        ("GET", "/v1/jobs/web"),
        ("GET", "/v1/jobs/web/output"),
        ("POST", "/v1/jobs/web/signal"),
        ("POST", "/v1/jobs/web/stdin"),
        ("GET", "/v1/files?path=/etc/hostname"),
        ("PUT", "/v1/files?path=/tmp/x"),
        ("GET", "/v1/files/list?path=/"),
        ("GET", "/v1/files/search?path=/&pattern=a"),
        ("GET", "/v1/files/archive?path=/"),
        ("GET", "/openapi.json"),
        ("GET", "/v1/nonesuch"),
        ("POST", "/v1/logs"),
    ] {
        let r = rig.path(method, path, &LOGS).await;
        assert_eq!(r.status, 403, "{method} {path}");
        assert_eq!(
            r.json()["error"]["code"],
            "forbidden",
            "{method} {path}: {}",
            String::from_utf8_lossy(&r.body)
        );
    }
    // A path the route hook claims: the hook never sees a `LogsOnly` request, which is refused as any other.
    let r = rig
        .rpc_at(
            CLAIMED,
            &LOGS,
            json!({ "command": "sh", "args": ["-c", touch] }),
        )
        .await;
    assert_eq!(r.status, 403);
    assert!(!ran(), "a refused request ran its command");
    assert_eq!(rig.hooked.load(Ordering::SeqCst), 0, "the hook ran");
    // `Full` reaches it.
    let r = rig.path("POST", CLAIMED, &FULL).await;
    assert_eq!((r.status, &r.body[..]), (200, &b"hooked"[..]));
    assert_eq!(rig.hooked.load(Ordering::SeqCst), 1);
    rig.server.shutdown().await;
}

/// Liveness: `GET /v1/logs` is the one REST route a `LogsOnly` token reaches, and it reads the scope it names and
/// no other. `Full` reaches it too; `Deny` is `401`.
#[tokio::test]
async fn a_logs_only_token_reads_logs_over_rest() {
    let rig = rig(false).await;
    rig.two_scopes().await;
    let text = |a: &support::http::Answer| -> Vec<String> {
        assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
        a.json()["lines"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| l["line"].as_str().unwrap().to_owned())
            .collect()
    };
    for level in [&LOGS, &FULL] {
        assert_eq!(
            text(&rig.path("GET", "/v1/logs?scope=a", level).await),
            ["from-a"]
        );
        assert_eq!(
            text(&rig.path("GET", "/v1/logs?scope=b", level).await),
            ["from-b"]
        );
        assert!(text(&rig.path("GET", "/v1/logs?scope=c", level).await).is_empty());
    }
    let denied = rig.path("GET", "/v1/logs?scope=a", &DENY).await;
    assert_eq!(denied.status, 401);
    // Only the read: the same path with another method is refused to a reader.
    for method in ["POST", "PUT", "DELETE", "PATCH"] {
        let r = rig.path(method, "/v1/logs?scope=a", &LOGS).await;
        assert_eq!(r.status, 403, "{method}");
    }
    rig.server.shutdown().await;
}

/// Safety, over the whole route list: every `(method, path)` the OpenAPI document names, but `GET /v1/logs`, is
/// `403` to a `LogsOnly` token and `401` to a `Deny`. A route added to the document is in
/// this table without anyone editing the test.
#[tokio::test]
async fn a_logs_only_token_reaches_exactly_one_documented_route() {
    let rig = rig(false).await;
    let doc: Value = serde_json::from_str(include_str!("../src/rest/openapi.json")).unwrap();
    let mut routes = Vec::new();
    for (path, item) in doc["paths"].as_object().unwrap() {
        if !(path.starts_with("/v1/") || path == "/openapi.json") {
            continue;
        }
        for m in ["get", "put", "post", "delete", "patch"] {
            if item.get(m).is_some() {
                routes.push((m.to_uppercase(), path.replace("{id}", "web")));
            }
        }
    }
    assert!(routes.len() >= 20, "{routes:?}");
    assert!(routes.contains(&("GET".to_string(), "/v1/logs".to_string())));
    for (method, path) in &routes {
        let r = rig.path(method, path, &LOGS).await;
        if (method.as_str(), path.as_str()) == ("GET", "/v1/logs") {
            assert_eq!(
                r.status,
                200,
                "{method} {path}: {}",
                String::from_utf8_lossy(&r.body)
            );
        } else {
            assert_eq!(r.status, 403, "{method} {path}");
            assert_eq!(r.json()["error"]["code"], "forbidden", "{method} {path}");
        }
        assert_eq!(
            rig.path(method, path, &DENY).await.status,
            401,
            "{method} {path}"
        );
    }
    assert!(!rig.marker().exists());
    rig.server.shutdown().await;
}

/// `Full` is as it was: it runs everything, and `all_scopes` needs the embedder's `log_grant`.
#[tokio::test]
async fn full_is_unchanged() {
    let rig = rig(true).await;
    rig.two_scopes().await;
    let r = rig
        .rpc(
            &FULL,
            json!({ "command": "sh", "args": ["-c", format!("touch {}", rig.marker().display())] }),
        )
        .await;
    assert_eq!(r.status, 200);
    assert!(rig.marker().exists());
    for (method, path) in [("GET", "/v1/jobs"), ("GET", "/openapi.json")] {
        assert_eq!(rig.path(method, path, &FULL).await.status, 200, "{path}");
    }
    let own = rig.rpc(&FULL, logs_op(json!({}))).await;
    assert_eq!(lines(&own), ["from-a"]);
    let refused = rig.rpc(&FULL, logs_op(json!({ "all_scopes": true }))).await;
    assert_eq!(refused.status, 403, "not granted: refused, never narrowed");
    let granted = rig
        .rpc(
            &[("x-level", "full"), ("x-logs-all", "1")],
            logs_op(json!({ "all_scopes": true })),
        )
        .await;
    assert_eq!(lines(&granted), ["from-a", "from-b"]);
    rig.server.shutdown().await;
}

/// `Deny` is `401` on every surface and nothing runs; the health path needs no credentials.
#[tokio::test]
async fn a_denied_request_runs_nothing() {
    let rig = rig(true).await;
    let touch = format!("touch {}", rig.marker().display());
    for headers in [&DENY[..], &[][..]] {
        let r = rig
            .rpc(headers, json!({ "command": "sh", "args": ["-c", touch] }))
            .await;
        assert_eq!(r.status, 401);
        assert_eq!(r.json(), json!({ "error": "unauthorized" }));
        let r = rig.rpc(headers, logs_op(json!({}))).await;
        assert_eq!(r.status, 401);
        for (method, path) in [("GET", "/v1/jobs"), ("GET", "/openapi.json")] {
            let r = rig.path(method, path, headers).await;
            assert_eq!(r.status, 401, "{path}");
            assert_eq!(r.json()["error"]["code"], "unauthorized");
        }
        let r = rig.path("POST", CLAIMED, headers).await;
        assert_eq!(r.status, 401);
    }
    assert!(!rig.marker().exists(), "a denied request ran its command");
    assert_eq!(rig.hooked.load(Ordering::SeqCst), 0, "the hook ran");
    assert_eq!(rig.path("GET", "/livez", &[]).await.status, 200);
    rig.server.shutdown().await;
}
