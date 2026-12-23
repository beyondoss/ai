//! The `logs` op's two places where the endpoint is not just a server of its own scope's lines (ADR 0005, L4 and
//! L5), driven in-process through `execd::serve`:
//!
//! - the embedder's [`execd::Options::log_grant`] is the one exception to "an operation sees only the jobs of its own
//!   scope": granted, `all_scopes` reads every scope's named jobs; not granted, it is `403`; with no hook it is
//!   always `403` and every request sees its own scope;
//! - a request that only follows logs is not activity: attached for longer than the connection's idle timeout it
//!   leaves [`execd::Handle::activity`] idle, and the stream still delivers the next line.
//!
//! ```sh
//! cargo test -p beyond-execd --test logs_scope
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use beyond_test_support::ports;
use serde_json::{Value, json};
use support::http::post;
use support::rest::{Rest, assert_error};
use support::stream::Stream;

async fn start(opts: impl FnOnce(&mut execd::Options)) -> (execd::Handle, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mut o = execd::Options::new(dir.path());
    opts(&mut o);
    let server = execd::serve(ports::tokio_listener().await, o).unwrap();
    (server, dir)
}

async fn job_start(server: &execd::Handle, scope: &str, name: &str, script: &str) {
    let r = post(
        server.local_addr(),
        &[],
        &json!({ "command": "sh", "args": ["-c", script],
                 "job": { "op": "start", "scope": scope, "id": name, "name": name, "hold": false } }),
    )
    .await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
}

async fn until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The scope's job lines, as `(scope?, name, line)`.
async fn read(
    server: &execd::Handle,
    headers: &[(&str, &str)],
    job: Value,
) -> (u16, Vec<(Option<String>, String, String)>) {
    let mut job = job;
    job["op"] = json!("logs");
    let r = post(
        server.local_addr(),
        headers,
        &json!({ "command": "true", "job": job }),
    )
    .await;
    if r.status != 200 {
        return (r.status, vec![]);
    }
    let lines = r
        .frames()
        .into_iter()
        .filter(|f| f["type"] == "line")
        .map(|f| {
            (
                f.get("scope").and_then(Value::as_str).map(str::to_string),
                f["job"].as_str().unwrap().to_string(),
                f["line"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    (200, lines)
}

async fn two_scopes(server: &execd::Handle) {
    job_start(server, "a", "web", "echo from-a").await;
    job_start(server, "b", "cache", "echo from-b").await;
    until("both jobs to end", || server.activity().jobs_alive == 0).await;
}

/// L4: with no hook, a request sees its own scope and `all_scopes` is a refusal, whatever it sends.
#[tokio::test]
async fn without_a_grant_a_request_sees_only_its_own_scope() {
    let (server, _dir) = start(|_| {}).await;
    two_scopes(&server).await;
    let (st, own) = read(&server, &[], json!({ "scope": "a" })).await;
    assert_eq!(st, 200);
    assert_eq!(own, vec![(None, "web".into(), "from-a".into())]);
    let (st, _) = read(
        &server,
        &[("x-logs-all", "yes")],
        json!({ "scope": "a", "all_scopes": true }),
    )
    .await;
    assert_eq!(st, 403, "all_scopes without a hook is refused");
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

/// L4: the hook decides, per request, from its headers: granted, `all_scopes` reads both scopes (each line says
/// whose it is); not granted, `403`; granted but not asked for, still the own scope only.
#[tokio::test]
async fn the_embedders_grant_is_the_one_way_to_read_another_scope() {
    let (server, _dir) = start(|o| {
        o.log_grant = Some(Arc::new(|h| h.get("x-logs-all").is_some()));
    })
    .await;
    two_scopes(&server).await;
    let grant = [("x-logs-all", "yes")];
    let (st, mut all) = read(&server, &grant, json!({ "scope": "a", "all_scopes": true })).await;
    assert_eq!(st, 200);
    all.sort();
    assert_eq!(
        all,
        vec![
            (Some("a".into()), "web".into(), "from-a".into()),
            (Some("b".into()), "cache".into(), "from-b".into()),
        ]
    );
    let (st, _) = read(&server, &[], json!({ "scope": "a", "all_scopes": true })).await;
    assert_eq!(st, 403, "not granted: refused, never narrowed");
    let (st, own) = read(&server, &grant, json!({ "scope": "a" })).await;
    assert_eq!(
        (st, own),
        (200, vec![(None, "web".into(), "from-a".into())])
    );
    // The grant widens scope and nothing else: the other filters still apply.
    let (_, only) = read(
        &server,
        &grant,
        json!({ "scope": "a", "all_scopes": true, "names": ["cache"] }),
    )
    .await;
    assert_eq!(
        only,
        vec![(Some("b".into()), "cache".into(), "from-b".into())]
    );
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

async fn get(rest: &Rest, headers: &[(&str, &str)], query: &str) -> Value {
    let r = rest
        .call("GET", &format!("/v1/logs?{query}"), headers, b"")
        .await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    r.json()
}

/// A line as `(scope?, text)`.
type Scoped = (Option<String>, String);

/// The lines of a document, and the scope every other entry says.
fn scoped(doc: &Value) -> (Vec<Scoped>, Vec<Option<String>>) {
    let text = |v: &Value| v.as_str().map(str::to_string);
    let (lines, events): (Vec<&Value>, Vec<&Value>) = doc["entries"]
        .as_array()
        .unwrap()
        .iter()
        .partition(|e| e["type"] == "line");
    let mut lines: Vec<_> = lines
        .iter()
        .map(|l| (text(&l["scope"]), text(&l["line"]).unwrap()))
        .collect();
    lines.sort();
    (lines, events.iter().map(|e| text(&e["scope"])).collect())
}

/// L4, P9: `GET /v1/logs` reads another scope only with `all_scopes=true` and the embedder's grant; without the
/// parameter a second scope's lines never appear, granted or not, in a tail as in a read.
#[tokio::test]
async fn rest_reads_another_scope_only_with_the_grant() {
    let (server, _dir) = start(|o| {
        o.log_grant = Some(Arc::new(|h| h.get("x-logs-all").is_some()));
    })
    .await;
    two_scopes(&server).await;
    let rest = Rest::new(server.local_addr(), None);
    let grant: [(&str, &str); 1] = [("x-logs-all", "yes")];
    let own = vec![(None, "from-a".to_string())];
    for headers in [&grant[..], &[]] {
        for query in ["scope=a", "scope=a&tail=10", "scope=a&all_scopes=false"] {
            let (lines, events) = scoped(&get(&rest, headers, query).await);
            assert_eq!(lines, own, "{query}");
            assert!(events.iter().all(Option::is_none), "{query}: {events:?}");
        }
    }
    for query in ["all_scopes=true", "all_scopes=true&tail=10"] {
        let r = rest
            .call("GET", &format!("/v1/logs?{query}"), &[], b"")
            .await;
        assert_error(&r, 403, "forbidden");
        let (lines, events) = scoped(&get(&rest, &grant, query).await);
        assert_eq!(
            lines,
            vec![
                (Some("a".into()), "from-a".to_string()),
                (Some("b".into()), "from-b".to_string()),
            ],
            "{query}"
        );
        assert_eq!(events.len(), 4, "{events:?}");
        assert!(events.iter().all(Option::is_some), "{events:?}");
    }
    for query in ["all_scopes=true&scope=a", "all_scopes=yes"] {
        let r = rest
            .call("GET", &format!("/v1/logs?{query}"), &grant, b"")
            .await;
        assert_error(&r, 400, "invalid_request");
    }
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

/// L5: a follower attached for longer than the connection's idle timeout leaves the server idle (it is not in
/// flight, no job is alive), the connection is not closed under it, and the next line still reaches it.
#[tokio::test]
async fn a_follower_is_not_activity_and_still_gets_the_next_line() {
    let idle = Duration::from_millis(300);
    let (server, _dir) = start(|o| o.idle_timeout = Some(idle)).await;
    let addr = server.local_addr();
    job_start(&server, "s", "one", "echo first").await;
    until("the job to end", || {
        server.activity() == execd::Activity::default()
    })
    .await;
    let mut f = Stream::open(
        addr,
        &[],
        &json!({ "command": "true", "job": { "op": "logs", "scope": "s", "follow": true } }),
    )
    .await;
    assert_eq!(f.status, 200);
    let head = f
        .frames_until(Duration::from_secs(10), |fr| {
            fr.iter().any(|x| x.get("cursor").is_some())
        })
        .await;
    assert!(head.iter().any(|x| x["line"] == "first"), "{head:?}");
    // Several idle timeouts later: nothing is in flight, the server is idle.
    tokio::time::sleep(idle * 5).await;
    assert_eq!(
        server.activity(),
        execd::Activity::default(),
        "a follower that has caught up counts as activity"
    );
    // And the stream is alive: a line written now arrives.
    job_start(&server, "s", "two", "echo second").await;
    let more = f
        .frames_until(Duration::from_secs(10), |fr| {
            fr.iter().any(|x| x["line"] == "second")
        })
        .await;
    assert!(more.iter().any(|x| x["line"] == "second"), "{more:?}");
    // Leaving it ends it; the count never went up for it again.
    drop(f);
    until("idle", || server.activity() == execd::Activity::default()).await;
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

/// L5 over REST: a `follow=true` that has caught up gives its count back too.
#[tokio::test]
async fn a_rest_follower_is_not_activity() {
    let (server, _dir) = start(|o| o.idle_timeout = Some(Duration::from_millis(300))).await;
    job_start(&server, "s", "one", "echo first").await;
    until("the job to end", || {
        server.activity() == execd::Activity::default()
    })
    .await;
    let rest = Rest::new(server.local_addr(), None);
    let mut f = rest
        .open("GET", "/v1/logs?scope=s&follow=true", &[], b"")
        .await;
    assert_eq!(f.status, 200);
    while !f
        .next(Duration::from_secs(10))
        .await
        .expect("open")
        .get("cursor")
        .is_some_and(Value::is_string)
    {}
    until("idle with the follower attached", || {
        server.activity() == execd::Activity::default()
    })
    .await;
    drop(f);
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}
