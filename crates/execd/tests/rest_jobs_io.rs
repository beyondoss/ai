//! Job I/O over REST (`/v1/jobs/{id}/...`) against the real binary: reading and following output (rows 7, 8),
//! stdin (9), terminals (10), signals (11), `kept` (12), `seen` (13), notify callbacks (17), and the
//! correctness rows K1 and K3. Each case that REST shares with the RPC is also run through the RPC
//! (`POST /`) on the same server and compared.
//!
//! Every server here is started through [`start`], which first asks `GET /v1/jobs` for the empty
//! list, something only the REST route answers (any other `GET` is `405` today).
//!
//! The shapes asserted are DESIGN.md "Job response shapes", exactly:
//! - an error that carries a number (`gap`, `stdin_closed`, `terminal_hung_up`: `written`) holds it
//!   inside the `error` object, next to `code` and `message`;
//! - `PATCH` answers `200` with the job's row (the document `GET /v1/jobs/{id}` returns), which carries
//!   `notify` as `{"url"}` or `null`, never the token;
//! - `PATCH {kept:false}` and any other invalid value are `400 invalid_request`;
//! - `POST .../signal` answers `204` with no body;
//! - `429 too_many_writes` carries `Retry-After: 1`;
//! - resize of an ended terminal is `409 job_ended`.
//!
//! "No callback is owed or comes" is proved by state: the row's `notify` is `null`, and on an embedded
//! server (`execd::serve`) `Handle::activity().callbacks_owed` is `0` once the job ended, next to the
//! receiver's exact count. No test relies on the order in which two jobs end.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::http::Answer;
use support::rest::{Rest, Stream, assert_error, assert_error_with};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

const BEARER: &str = "rest-jobs-io-bearer-Zt4";
const T: Duration = Duration::from_secs(30);
const MIB: usize = 1024 * 1024;

struct Fix {
    /// The binary, or `None` on an embedded server ([`start_embedded`]).
    execd: Option<Execd>,
    /// An embedded `execd::serve`, whose [`execd::Handle::activity`] a test can read.
    embedded: Option<(execd::Handle, tempfile::TempDir)>,
    rest: Rest,
}

impl Fix {
    fn addr(&self) -> std::net::SocketAddr {
        match (&self.execd, &self.embedded) {
            (Some(e), _) => e.addr.into(),
            (None, Some((h, _))) => h.local_addr(),
            _ => unreachable!(),
        }
    }

    /// Callbacks the embedded server still owes (an attempt not yet settled, abandoned or removed).
    fn owed(&self) -> usize {
        self.embedded
            .as_ref()
            .expect("an embedded server")
            .0
            .activity()
            .callbacks_owed
    }
}

async fn probe(rest: &Rest) {
    // Only the REST route answers a GET on /v1/jobs.
    let a = rest.call("GET", "/v1/jobs", &[], b"").await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert_eq!(a.json(), json!({ "jobs": [] }));
}

async fn start() -> Fix {
    let execd = Execd::start(&[], &[("EXECD_BEARER", BEARER)]);
    let rest = Rest::new(execd.addr.into(), Some(BEARER));
    probe(&rest).await;
    Fix {
        execd: Some(execd),
        embedded: None,
        rest,
    }
}

/// An in-process server, for the tests that must see `callbacks_owed`.
async fn start_embedded() -> Fix {
    let dir = tempfile::tempdir().unwrap();
    let server = execd::serve(
        beyond_test_support::ports::tokio_listener().await,
        execd::Options::new(dir.path()),
    )
    .unwrap();
    let rest = Rest::new(server.local_addr(), None);
    probe(&rest).await;
    Fix {
        execd: None,
        embedded: Some((server, dir)),
        rest,
    }
}

macro_rules! until {
    ($what:expr, $cond:expr) => {{
        let deadline = Instant::now() + T;
        loop {
            if $cond {
                break;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {}", $what);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }};
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn unb64(v: &Value) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(
            v.as_str()
                .unwrap_or_else(|| panic!("a base64 string, got {v}")),
        )
        .unwrap()
}

fn text(a: &Answer) -> String {
    String::from_utf8_lossy(&a.body).into_owned()
}

/// `/v1/jobs/{id}{tail}?{query...}`.
fn u(id: &str, tail: &str, query: &[&str]) -> String {
    let q = if query.is_empty() {
        String::new()
    } else {
        format!("?{}", query.join("&"))
    };
    format!("/v1/jobs/{id}{tail}{q}")
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Via {
    Rest,
    Rpc,
}

/// Start an unheld job running `sh -c script`. `extra` holds `stdin_open`, `pty`, `scope`.
async fn start_job(f: &Fix, via: Via, id: &str, script: &str, extra: Value) -> Value {
    let scope = extra["scope"].as_str().unwrap_or("").to_string();
    match via {
        Via::Rest => {
            let mut body = json!({ "id": id, "command": "sh", "args": ["-c", script] });
            for (k, v) in extra.as_object().unwrap() {
                if k != "scope" {
                    body[k] = v.clone();
                }
            }
            let q = if scope.is_empty() {
                String::new()
            } else {
                format!("?scope={scope}")
            };
            let a = f.rest.json("POST", &format!("/v1/jobs{q}"), &body).await;
            assert_eq!(a.status, 201, "start {id}: {}", text(&a));
            assert!(
                a.header("content-type")
                    .unwrap_or("")
                    .starts_with("application/json")
            );
            let v = a.json();
            assert!(v["started"].as_u64().is_some(), "{v}");
            assert!(v["mark"].as_str().is_some_and(|m| !m.is_empty()), "{v}");
            v
        }
        Via::Rpc => {
            let mut job = json!({ "op": "start", "scope": scope, "id": id, "hold": false });
            for (k, v) in extra.as_object().unwrap() {
                job[k] = v.clone();
            }
            let a = f
                .rest
                .rpc(&json!({ "command": "sh", "args": ["-c", script], "job": job }))
                .await;
            assert_eq!(a.status, 200, "rpc start {id}: {}", text(&a));
            a.json()
        }
    }
}

/// A job op over the RPC.
async fn rpc_job(f: &Fix, job: Value) -> Answer {
    f.rest.rpc(&json!({ "command": "true", "job": job })).await
}

async fn rpc_job_timeout(f: &Fix, job: Value, timeout_ms: u64) -> Answer {
    f.rest
        .rpc(&json!({ "command": "true", "timeout_ms": timeout_ms, "job": job }))
        .await
}

/// `GET /v1/jobs/{id}`: the job's row.
async fn row(f: &Fix, id: &str, scope: &str) -> Value {
    let q: Vec<String> = if scope.is_empty() {
        vec![]
    } else {
        vec![format!("scope={scope}")]
    };
    let q: Vec<&str> = q.iter().map(String::as_str).collect();
    let a = f.rest.call("GET", &u(id, "", &q), &[], b"").await;
    assert_eq!(a.status, 200, "row {id}: {}", text(&a));
    a.json()
}

async fn wait_ended(f: &Fix, id: &str) -> Value {
    wait_ended_in(f, id, "").await
}

async fn wait_ended_in(f: &Fix, id: &str, scope: &str) -> Value {
    let deadline = Instant::now() + T;
    loop {
        let r = row(f, id, scope).await;
        if r["state"] == "ended" {
            return r;
        }
        assert!(Instant::now() < deadline, "{id} never ended: {r}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// `GET .../output` and its `200` document.
async fn output(f: &Fix, id: &str, query: &[&str]) -> Value {
    let a = f.rest.call("GET", &u(id, "/output", query), &[], b"").await;
    assert_eq!(a.status, 200, "output {id}: {}", text(&a));
    let ct = a.header("content-type").unwrap_or("");
    assert!(ct.starts_with("application/json"), "{ct}");
    a.json()
}

async fn rpc_read(f: &Fix, id: &str, offset: u64, max: Option<u64>) -> Value {
    let mut job = json!({ "op": "read", "scope": "", "id": id, "offset": offset });
    if let Some(m) = max {
        job["max"] = json!(m);
    }
    let a = rpc_job(f, job).await;
    assert_eq!(a.status, 200, "{}", text(&a));
    a.json()
}

/// Everything the job has written so far, as one read.
async fn all_output(f: &Fix, id: &str) -> Vec<u8> {
    unb64(&output(f, id, &["offset=0", "max=1048576"]).await["data"])
}

macro_rules! output_has {
    ($f:expr, $id:expr, $needle:expr) => {{
        let needle: &[u8] = $needle;
        until!(
            format!("{} to print {:?}", $id, String::from_utf8_lossy(needle)),
            all_output($f, $id)
                .await
                .windows(needle.len())
                .any(|w| w == needle)
        );
    }};
}

fn alive(pgid: u64) -> bool {
    Path::new(&format!("/proc/{pgid}")).exists()
}

async fn stdin(f: &Fix, id: &str, query: &[&str], body: &[u8]) -> Answer {
    f.rest
        .call(
            "POST",
            &u(id, "/stdin", query),
            &[("Content-Type", "application/octet-stream")],
            body,
        )
        .await
}

async fn rpc_write(f: &Fix, id: &str, at: u64, data: &[u8], eof: bool, timeout_ms: u64) -> Answer {
    rpc_job_timeout(
        f,
        json!({ "op": "write", "scope": "", "id": id, "at": at, "data": b64(data), "eof": eof }),
        timeout_ms,
    )
    .await
}

async fn patch(f: &Fix, id: &str, query: &[&str], body: &Value) -> Answer {
    f.rest.json("PATCH", &u(id, "", query), body).await
}

/// A final frame without its `ended` epoch second, which it must carry.
fn without_ended(mut fr: Value) -> Value {
    let ended = fr.as_object_mut().and_then(|o| o.remove("ended"));
    assert!(
        ended.is_some_and(|t| t.as_u64().is_some_and(|t| t > 0)),
        "no end time in {fr}"
    );
    fr
}

fn follow_headers() -> [(&'static str, &'static str); 1] {
    [("Keepalive-Ping-Interval", "1")]
}

async fn follow(f: &Fix, id: &str, query: &[&str]) -> Stream {
    let mut q = vec!["follow=true"];
    q.extend_from_slice(query);
    let s = f
        .rest
        .open("GET", &u(id, "/output", &q), &follow_headers(), b"")
        .await;
    assert_eq!(s.status, 200);
    assert!(
        s.header("content-type")
            .unwrap_or("")
            .starts_with("application/x-ndjson"),
        "{:?}",
        s.headers
    );
    s
}

async fn rpc_attach(f: &Fix, id: &str, extra: Value) -> Stream {
    let mut job = json!({ "op": "attach", "scope": "", "id": id });
    for (k, v) in extra.as_object().unwrap() {
        job[k] = v.clone();
    }
    let body = json!({ "command": "true", "stream": true, "job": job }).to_string();
    let s = f
        .rest
        .open(
            "POST",
            "/",
            &[("Content-Type", "application/json"), follow_headers()[0]],
            body.as_bytes(),
        )
        .await;
    assert_eq!(s.status, 200);
    s
}

/// A callback receiver on loopback that records every hit and answers `200`, unless [`Receiver::script`] says
/// otherwise for that path.
#[derive(Clone)]
struct Receiver {
    base: String,
    hits: Arc<Mutex<Vec<Hit>>>,
    /// Per path, the statuses to answer the next hits with, in order; once empty, `200`.
    script: Arc<Mutex<std::collections::HashMap<String, std::collections::VecDeque<u16>>>>,
}

#[derive(Clone, Debug)]
struct Hit {
    method: String,
    path: String,
    auth: Option<String>,
    content_type: Option<String>,
    body: Value,
}

impl Receiver {
    async fn new() -> Self {
        let listener = beyond_test_support::ports::tokio_listener().await;
        let base = format!("http://{}", listener.local_addr().unwrap());
        let hits: Arc<Mutex<Vec<Hit>>> = Arc::default();
        let sink = hits.clone();
        let script: Arc<Mutex<std::collections::HashMap<String, std::collections::VecDeque<u16>>>> =
            Arc::default();
        let scripted = script.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let sink = sink.clone();
                let scripted = scripted.clone();
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 4096];
                    let (head, body) = loop {
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let Some(i) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
                            continue;
                        };
                        let head = String::from_utf8_lossy(&raw[..i]).into_owned();
                        let len: usize = head
                            .lines()
                            .find_map(|l| {
                                l.to_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().parse().unwrap())
                            })
                            .unwrap_or(0);
                        if raw.len() >= i + 4 + len {
                            break (head, raw[i + 4..i + 4 + len].to_vec());
                        }
                    };
                    let mut lines = head.lines();
                    let mut first = lines.next().unwrap().split(' ');
                    let (method, path) = (
                        first.next().unwrap().to_string(),
                        first.next().unwrap().to_string(),
                    );
                    let header = |name: &str| {
                        head.lines().find_map(|l| {
                            let (n, v) = l.split_once(':')?;
                            n.eq_ignore_ascii_case(name).then(|| v.trim().to_string())
                        })
                    };
                    let status = scripted
                        .lock()
                        .unwrap()
                        .get_mut(&path)
                        .and_then(std::collections::VecDeque::pop_front)
                        .unwrap_or(200);
                    sink.lock().unwrap().push(Hit {
                        method,
                        path,
                        auth: header("authorization"),
                        content_type: header("content-type"),
                        body: serde_json::from_slice(&body).unwrap_or(Value::Null),
                    });
                    let _ = sock
                        .write_all(
                            format!("HTTP/1.1 {status} Scripted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                .as_bytes(),
                        )
                        .await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        Self { base, hits, script }
    }

    /// The next hits at `path` are answered with these statuses, in order.
    fn script(&self, path: &str, statuses: &[u16]) {
        self.script
            .lock()
            .unwrap()
            .insert(path.to_string(), statuses.iter().copied().collect());
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    fn at(&self, path: &str) -> Vec<Hit> {
        self.hits
            .lock()
            .unwrap()
            .iter()
            .filter(|h| h.path == path)
            .cloned()
            .collect()
    }

    fn total(&self) -> usize {
        self.hits.lock().unwrap().len()
    }
}

// ---- row 7: GET output ---------------------------------------------------------------------

/// row: 7
#[tokio::test]
async fn output_is_exact_with_stderr_ranges_state_and_code() {
    let f = start().await;
    start_job(
        &f,
        Via::Rest,
        "o1",
        "printf aaa; sleep 0.1; printf bbb >&2; sleep 0.1; printf ccc; exit 3",
        json!({}),
    )
    .await;
    wait_ended(&f, "o1").await;
    let whole = output(&f, "o1", &["offset=0", "max=1048576"]).await;
    assert_eq!(
        whole,
        json!({ "code": 3, "data": b64(b"aaabbbccc"), "end": 9, "offset": 0,
                "state": "ended", "stderr_ranges": [[3, 3]] })
    );
    let mid = output(&f, "o1", &["offset=3", "max=3"]).await;
    assert_eq!(
        mid,
        json!({ "code": 3, "data": b64(b"bbb"), "end": 9, "offset": 3,
                "state": "ended", "stderr_ranges": [[3, 3]] })
    );
    let tail = output(&f, "o1", &["offset=6", "max=3"]).await;
    assert_eq!(
        tail,
        json!({ "code": 3, "data": b64(b"ccc"), "end": 9, "offset": 6, "state": "ended" })
    );
    let status = output(&f, "o1", &["max=0"]).await;
    assert_eq!(status["data"], json!(""));
    assert_eq!(status["end"], json!(9));
    // The RPC reads the same document.
    assert_eq!(rpc_read(&f, "o1", 0, Some(1 << 20)).await, whole);
    assert_eq!(rpc_read(&f, "o1", 3, Some(3)).await, mid);
    assert_eq!(rpc_read(&f, "o1", 6, Some(3)).await, tail);
    // A job killed by a signal says so.
    start_job(&f, Via::Rest, "o2", "kill -9 $$", json!({})).await;
    let r = wait_ended(&f, "o2").await;
    assert_eq!(
        (r["code"].as_i64(), r["signal"].as_i64()),
        (Some(137), Some(9))
    );
    let o = output(&f, "o2", &["max=10"]).await;
    assert_eq!(
        (
            o["state"].as_str(),
            o["code"].as_i64(),
            o["signal"].as_i64()
        ),
        (Some("ended"), Some(137), Some(9))
    );
    assert_eq!(rpc_read(&f, "o2", 0, Some(10)).await, o);
    // Bad numbers are named.
    for q in ["offset=-1", "offset=x", "max=-1", "max=1.5"] {
        let a = f
            .rest
            .call("GET", &u("o1", "/output", &[q]), &[], b"")
            .await;
        assert_error(&a, 400, "invalid_request");
    }
}

/// row: 7
#[tokio::test]
async fn output_max_defaults_to_128_kib_where_the_rpc_returns_none() {
    let f = start().await;
    start_job(
        &f,
        Via::Rest,
        "d1",
        "head -c 204800 /dev/zero | tr '\\0' x",
        json!({}),
    )
    .await;
    wait_ended(&f, "d1").await;
    let d = output(&f, "d1", &[]).await;
    assert_eq!(unb64(&d["data"]).len(), 131072);
    assert_eq!(
        (d["offset"].as_u64(), d["end"].as_u64()),
        (Some(0), Some(204800))
    );
    let all = output(&f, "d1", &["max=1048576"]).await;
    assert_eq!(unb64(&all["data"]), vec![b'x'; 204800]);
    // The RPC's default is no bytes at all; REST differs on purpose.
    let r = rpc_read(&f, "d1", 0, None).await;
    assert_eq!(r["data"], json!(""));
    assert_eq!(r["end"], json!(204800));
}

/// row: 7
#[tokio::test]
async fn a_job_writing_over_8_mib_shows_retention_in_the_offset() {
    let f = start().await;
    let total = 9 * MIB;
    start_job(
        &f,
        Via::Rest,
        "big",
        &format!("head -c {total} /dev/zero | tr '\\0' x"),
        json!({}),
    )
    .await;
    wait_ended(&f, "big").await;
    let o = output(&f, "big", &["offset=0", "max=1"]).await;
    assert_eq!(o["end"].as_u64(), Some(total as u64));
    let kept_from = o["offset"].as_u64().unwrap();
    assert!(kept_from > 0, "offset 0 was not clamped: {o}");
    assert!(
        total as u64 - kept_from <= 8 * MIB as u64,
        "more than 8 MiB retained: {o}"
    );
    assert_eq!(unb64(&o["data"]), b"x");
    // The same window through the RPC.
    assert_eq!(rpc_read(&f, "big", 0, Some(1)).await, o);
    // An offset inside the window is not moved.
    let end = total as u64;
    let near = output(&f, "big", &[&format!("offset={}", end - 10), "max=100"]).await;
    assert_eq!(near["offset"].as_u64(), Some(end - 10));
    assert_eq!(unb64(&near["data"]), vec![b'x'; 10]);
}

/// row: 7
#[tokio::test]
async fn a_missing_job_is_404_where_the_rpc_says_gone() {
    let f = start().await;
    let a = f
        .rest
        .call("GET", &u("nope", "/output", &["max=1"]), &[], b"")
        .await;
    assert_error(&a, 404, "job_not_found");
    let a = f.rest.call("GET", &u("nope", "", &[]), &[], b"").await;
    assert_error(&a, 404, "job_not_found");
    let r = rpc_read(&f, "nope", 0, Some(1)).await;
    assert_eq!(
        r,
        json!({ "data": "", "end": 0, "offset": 0, "state": "gone" })
    );
    // A job lives in its scope: absent from the default one, present in its own.
    start_job(
        &f,
        Via::Rest,
        "scoped",
        "printf hi",
        json!({ "scope": "sc7" }),
    )
    .await;
    let a = f
        .rest
        .call("GET", &u("scoped", "/output", &[]), &[], b"")
        .await;
    assert_error(&a, 404, "job_not_found");
    let a = f
        .rest
        .call("GET", &u("scoped", "/output", &["scope=sc7"]), &[], b"")
        .await;
    assert_eq!(a.status, 200, "{}", text(&a));
}

// ---- row 8: follow --------------------------------------------------------------------------

/// The frames a follow of this script must produce, as the RPC and REST each see them.
/// `read l` makes the job wait for stdin, so the test paces it with writes, not time.
const FOLLOWED: &str = "printf one; read l; printf two >&2; exit 4";

async fn run_followed(f: &Fix, via: Via, id: &str) -> Vec<Value> {
    let mark = start_job(f, via, id, FOLLOWED, json!({ "stdin_open": true })).await["mark"].clone();
    let mut s = match via {
        Via::Rest => follow(f, id, &["offset=0"]).await,
        Via::Rpc => rpc_attach(f, id, json!({ "offset": 0 })).await,
    };
    let mut frames = Vec::new();
    // attached, then the first stdout, then (after the write) stderr and the final frame.
    let attached = s.next(T).await.unwrap();
    assert_eq!(attached, json!({ "attached": { "mark": mark, "from": 0 } }));
    frames.push(attached);
    let one = s.next(T).await.unwrap();
    assert_eq!(one, json!({ "stdout": b64(b"one") }));
    frames.push(one);
    let w = match via {
        Via::Rest => stdin(f, id, &["at=0"], b"go\n").await,
        Via::Rpc => rpc_write(f, id, 0, b"go\n", false, 10_000).await,
    };
    assert_eq!(w.json(), json!({ "written": 3 }), "{}", text(&w));
    while let Some(fr) = s.next(T).await {
        if fr != json!({}) {
            frames.push(fr);
        }
    }
    let last = frames.pop().unwrap();
    frames.push(without_ended(last));
    frames
}

/// row: 8
#[tokio::test]
async fn follow_streams_attached_output_and_the_final_frame_as_the_rpc_does() {
    let f = start().await;
    let rest = run_followed(&f, Via::Rest, "f1").await;
    let rpc = run_followed(&f, Via::Rpc, "f2").await;
    // The marks differ per job; everything else is the same frames.
    let strip = |mut v: Vec<Value>| {
        v[0]["attached"]["mark"] = json!("m");
        v
    };
    assert_eq!(strip(rest.clone()), strip(rpc));
    assert_eq!(
        &rest[2..],
        &[json!({ "stderr": b64(b"two") }), json!({ "exit_code": 4 })]
    );
}

/// row: 8
#[tokio::test]
async fn follow_reports_gap_when_the_offset_was_evicted() {
    let f = start().await;
    let total = (9 * MIB) as u64;
    start_job(
        &f,
        Via::Rest,
        "g1",
        &format!("head -c {total} /dev/zero | tr '\\0' x; read l; exit 0"),
        json!({ "stdin_open": true }),
    )
    .await;
    until!(
        "9 MiB written",
        output(&f, "g1", &["max=1"]).await["end"] == json!(total)
    );
    for via in [Via::Rest, Via::Rpc] {
        let mut s = match via {
            Via::Rest => follow(&f, "g1", &["offset=0"]).await,
            Via::Rpc => rpc_attach(&f, "g1", json!({ "offset": 0 })).await,
        };
        let a = s.next(T).await.unwrap();
        assert!(a["attached"]["mark"].is_string(), "{a}");
        let gap = s.next(T).await.unwrap();
        let n = gap["gap"]
            .as_u64()
            .unwrap_or_else(|| panic!("a gap frame, got {gap}"));
        assert!(n > 0 && n < total, "{gap}");
        let mut sent = 0u64;
        while n + sent < total {
            let fr = s.next(T).await.unwrap();
            assert!(fr["stdout"].is_string(), "{fr}");
            sent += unb64(&fr["stdout"]).len() as u64;
        }
        assert_eq!(n + sent, total, "gap plus data is exactly the output");
    }
    assert_eq!(
        stdin(&f, "g1", &["at=0", "eof=true"], b"\n").await.status,
        200
    );
    wait_ended(&f, "g1").await;
}

/// row: 8
#[tokio::test]
async fn follow_reports_shell_exit_before_the_group_empties() {
    let f = start().await;
    for (via, id) in [(Via::Rest, "s1"), (Via::Rpc, "s2")] {
        start_job(&f, via, id, "(sleep 1) & exit 7", json!({})).await;
        let mut s = match via {
            Via::Rest => follow(&f, id, &[]).await,
            Via::Rpc => rpc_attach(&f, id, json!({})).await,
        };
        let mut frames: Vec<Value> = Vec::new();
        while let Some(fr) = s.next(T).await {
            if fr != json!({}) {
                frames.push(fr);
            }
        }
        let last = frames.pop().unwrap();
        assert_eq!(frames.len(), 2, "{frames:?}");
        assert!(frames[0]["attached"].is_object());
        assert_eq!(frames[1], json!({ "shell_exit": 7 }));
        assert_eq!(without_ended(last), json!({ "exit_code": 7 }));
    }
}

/// row: 8
#[tokio::test]
async fn follow_without_output_waits_for_the_end_only() {
    let f = start().await;
    for (via, id) in [(Via::Rest, "q1"), (Via::Rpc, "q2")] {
        let mark = start_job(
            &f,
            via,
            id,
            "read l; printf x; exit 2",
            json!({ "stdin_open": true }),
        )
        .await["mark"]
            .clone();
        let mut s = match via {
            Via::Rest => follow(&f, id, &["output=false"]).await,
            Via::Rpc => rpc_attach(&f, id, json!({ "output": false })).await,
        };
        assert_eq!(
            s.next(T).await.unwrap(),
            json!({ "attached": { "mark": mark, "from": 0 } })
        );
        match via {
            Via::Rest => stdin(&f, id, &["at=0"], b"\n").await,
            Via::Rpc => rpc_write(&f, id, 0, b"\n", false, 10_000).await,
        };
        let mut rest: Vec<Value> = s
            .rest()
            .await
            .into_iter()
            .filter(|v| *v != json!({}))
            .collect();
        assert_eq!(rest.len(), 1, "no output frames: {rest:?}");
        assert_eq!(
            without_ended(rest.pop().unwrap()),
            json!({ "exit_code": 2 })
        );
    }
}

/// row: 8
#[tokio::test]
async fn follow_with_a_wrong_mark_or_no_job_is_404() {
    let f = start().await;
    start_job(&f, Via::Rest, "m1", "sleep 30", json!({})).await;
    for q in [vec!["follow=true", "mark=not-the-mark"]] {
        let a = f.rest.call("GET", &u("m1", "/output", &q), &[], b"").await;
        assert_error(&a, 404, "job_not_found");
    }
    let a = f
        .rest
        .call("GET", &u("nobody", "/output", &["follow=true"]), &[], b"")
        .await;
    assert_error(&a, 404, "job_not_found");
    // The RPC says the same with its own shape.
    let a = rpc_job(
        &f,
        json!({ "op": "attach", "scope": "", "id": "m1", "mark": "not-the-mark" }),
    )
    .await;
    assert_eq!(a.status, 404, "{}", text(&a));
    assert_eq!(a.json(), json!({ "error": "no such job" }));
    // The right mark attaches.
    let mark = row(&f, "m1", "").await["mark"]
        .as_str()
        .unwrap()
        .to_string();
    let s = follow(&f, "m1", &[&format!("mark={mark}")]).await;
    drop(s);
}

/// row: 8
#[tokio::test]
async fn hanging_up_a_follow_never_kills_the_job() {
    let f = start().await;
    for (via, id) in [(Via::Rest, "h1"), (Via::Rpc, "h2")] {
        let pgid = start_job(
            &f,
            via,
            id,
            "printf up; read l; printf done; exit 0",
            json!({ "stdin_open": true }),
        )
        .await["started"]
            .as_u64()
            .unwrap();
        let mut s = match via {
            Via::Rest => follow(&f, id, &[]).await,
            Via::Rpc => rpc_attach(&f, id, json!({})).await,
        };
        s.next(T).await.unwrap(); // attached
        assert_eq!(s.next(T).await.unwrap(), json!({ "stdout": b64(b"up") }));
        drop(s);
        // Hold the line a moment by asking the server something that goes through its connection handling.
        assert_eq!(row(&f, id, "").await["state"], "running");
        assert!(alive(pgid), "{id} died when its follower left");
        let w = match via {
            Via::Rest => stdin(&f, id, &["at=0"], b"\n").await,
            Via::Rpc => rpc_write(&f, id, 0, b"\n", false, 10_000).await,
        };
        assert_eq!(w.status, 200, "{}", text(&w));
        let r = wait_ended(&f, id).await;
        assert_eq!(r["code"], json!(0));
        assert_eq!(all_output(&f, id).await, b"updone");
    }
}

/// row: 8
#[tokio::test]
async fn follow_heartbeats_follow_keepalive_ping_interval() {
    let f = start().await;
    for (via, id) in [(Via::Rest, "b1"), (Via::Rpc, "b2")] {
        start_job(&f, via, id, "read l", json!({ "stdin_open": true })).await;
        let mut s = match via {
            Via::Rest => follow(&f, id, &[]).await,
            Via::Rpc => rpc_attach(&f, id, json!({})).await,
        };
        assert!(s.next(T).await.unwrap()["attached"].is_object());
        // Interval 1 s: a beat is an empty object within a few seconds, and again.
        let t = Instant::now();
        assert_eq!(s.next(Duration::from_secs(4)).await.unwrap(), json!({}));
        assert_eq!(s.next(Duration::from_secs(4)).await.unwrap(), json!({}));
        assert!(t.elapsed() < Duration::from_secs(5), "{:?}", t.elapsed());
    }
}

/// `started` is the job's process group: the shell the job runs is its group's leader, and `/proc` says so.
/// row: 3
#[tokio::test]
async fn started_is_the_jobs_process_group() {
    let f = start().await;
    for (via, id) in [(Via::Rest, "pg1"), (Via::Rpc, "pg2")] {
        let s = start_job(
            &f,
            via,
            id,
            "echo $$; read l",
            json!({ "stdin_open": true }),
        )
        .await;
        let pgid = s["started"].as_u64().unwrap();
        until!(
            "the job to print its pid",
            all_output(&f, id).await.ends_with(b"\n")
        );
        let pid: u64 = String::from_utf8(all_output(&f, id).await)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(
            pgid,
            pid,
            "{via_name}: started is the leader's pid",
            via_name = if via == Via::Rest { "REST" } else { "RPC" }
        );
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
        let after_comm = stat.rsplit_once(')').unwrap().1;
        let pgrp: u64 = after_comm
            .split_whitespace()
            .nth(2)
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(
            pgrp, pgid,
            "/proc says the process is in the group `started` names"
        );
        assert_eq!(put(&f, via, id, 0, b"\n", false).await.0, 200);
        wait_ended(&f, id).await;
    }
}

// ---- row 9: stdin ---------------------------------------------------------------------------

/// One write, REST or RPC: `(status, document)`.
async fn put(f: &Fix, via: Via, id: &str, at: u64, data: &[u8], eof: bool) -> (u16, Value) {
    let a = match via {
        Via::Rest => {
            let at = format!("at={at}");
            let mut q = vec![at.as_str()];
            if eof {
                q.push("eof=true");
            }
            stdin(f, id, &q, data).await
        }
        Via::Rpc => rpc_write(f, id, at, data, eof, 10_000).await,
    };
    (a.status, a.json())
}

/// Parity: the loop below runs every write through REST (`w1`) and the RPC (`w2`) and compares the answers.
/// row: 9
#[tokio::test]
async fn stdin_is_positional_idempotent_and_reaches_the_job() {
    let f = start().await;
    let mut results: Vec<Vec<(u16, Value)>> = Vec::new();
    for (via, id) in [(Via::Rest, "w1"), (Via::Rpc, "w2")] {
        start_job(&f, via, id, "cat", json!({ "stdin_open": true })).await;
        let mut r = Vec::new();
        r.push(put(&f, via, id, 0, b"hello", false).await);
        r.push(put(&f, via, id, 0, b"hello", false).await); // a resend
        r.push(put(&f, via, id, 5, b" world", false).await);
        r.push(put(&f, via, id, 0, b"hello", false).await); // an old resend
        r.push(put(&f, via, id, 11, b"", true).await);
        let ended = wait_ended(&f, id).await;
        assert_eq!(ended["code"], json!(0));
        assert_eq!(all_output(&f, id).await, b"hello world", "{id} echoed once");
        results.push(r);
    }
    assert_eq!(results[0], results[1], "REST and RPC answer alike");
    let r = &results[0];
    assert_eq!(r[0], (200, json!({ "written": 5 })));
    assert_eq!(r[1], (200, json!({ "written": 5 })));
    assert_eq!(r[2], (200, json!({ "written": 11 })));
    assert_eq!(r[4], (200, json!({ "written": 11, "closed": true })));
    // The answer is JSON.
    let a = stdin(&f, "w1", &["at=11", "eof=true"], b"").await;
    assert!(
        a.header("content-type")
            .unwrap_or("")
            .starts_with("application/json")
    );
}

/// row: 9
#[tokio::test]
async fn stdin_ahead_of_the_written_bytes_is_409_gap_after_the_wait() {
    let f = start().await;
    start_job(&f, Via::Rest, "gp", "cat", json!({ "stdin_open": true })).await;
    let a = stdin(&f, "gp", &["at=50", "timeout_ms=100"], b"later").await;
    assert_error_with(&a, 409, "gap", &[("written", json!(0))]);
    // Nothing was taken: the job still starts at 0.
    assert_eq!(
        put(&f, Via::Rest, "gp", 0, b"ok", false).await,
        (200, json!({ "written": 2 }))
    );
    start_job(&f, Via::Rpc, "gq", "cat", json!({ "stdin_open": true })).await;
    let r = rpc_write(&f, "gq", 50, b"later", false, 100).await;
    assert_eq!(
        (r.status, r.json()),
        (409, json!({ "error": "gap", "written": 0 }))
    );
}

/// row: 9
#[tokio::test]
async fn stdin_refusals_closed_no_stdin_missing_and_eof() {
    let f = start().await;
    start_job(&f, Via::Rest, "nos", "sleep 30", json!({})).await;
    let a = stdin(&f, "nos", &["at=0"], b"x").await;
    assert_error(&a, 409, "no_stdin");
    let a = stdin(&f, "nobody", &["at=0"], b"x").await;
    assert_error(&a, 404, "job_not_found");
    let a = f
        .rest
        .call("POST", &u("nos", "/stdin", &["at=zero"]), &[], b"x")
        .await;
    assert_error(&a, 400, "invalid_request");
    let a = f
        .rest
        .call("POST", &u("nos", "/stdin", &["eof=maybe"]), &[], b"")
        .await;
    assert_error(&a, 400, "invalid_request");
    // The RPC's twins.
    let r = rpc_write(&f, "nos", 0, b"x", false, 5000).await;
    assert_eq!(
        (r.status, r.json()),
        (409, json!({ "error": "the job has no stdin" }))
    );
    let r = rpc_write(&f, "nobody", 0, b"x", false, 5000).await;
    assert_eq!(r.status, 404);

    // eof closes; a later write is 409 stdin_closed; a repeated eof is still 200 closed.
    start_job(
        &f,
        Via::Rest,
        "cl",
        "sleep 30",
        json!({ "stdin_open": true }),
    )
    .await;
    assert_eq!(
        put(&f, Via::Rest, "cl", 0, b"ab", true).await,
        (200, json!({ "written": 2, "closed": true }))
    );
    let a = stdin(&f, "cl", &["at=2"], b"x").await;
    assert_error_with(&a, 409, "stdin_closed", &[("written", json!(2))]);
    assert_eq!(
        put(&f, Via::Rest, "cl", 2, b"", true).await,
        (200, json!({ "written": 2, "closed": true }))
    );
    start_job(
        &f,
        Via::Rpc,
        "cr",
        "sleep 30",
        json!({ "stdin_open": true }),
    )
    .await;
    assert_eq!(
        put(&f, Via::Rpc, "cr", 0, b"ab", true).await,
        (200, json!({ "written": 2, "closed": true }))
    );
    let (st, v) = put(&f, Via::Rpc, "cr", 2, b"x", false).await;
    assert_eq!(
        (st, v["error"].as_str(), v["written"].as_u64()),
        (409, Some("stdin is closed"), Some(2))
    );
}

/// row: 9
#[tokio::test]
async fn stdin_over_128_kib_is_413_and_exactly_128_kib_is_taken() {
    let f = start().await;
    start_job(
        &f,
        Via::Rest,
        "big",
        "cat >/dev/null",
        json!({ "stdin_open": true }),
    )
    .await;
    let a = stdin(&f, "big", &["at=0"], &vec![b'x'; 131073]).await;
    assert_error(&a, 413, "too_large");
    let a = stdin(&f, "big", &["at=0"], &vec![b'x'; 131072]).await;
    assert_eq!(
        (a.status, a.json()),
        (200, json!({ "written": 131072 })),
        "{}",
        text(&a)
    );
    let r = rpc_write(&f, "big", 131072, &vec![b'x'; 131073], false, 5000).await;
    assert_eq!(
        (r.status, r.json()),
        (413, json!({ "error": "write too large" }))
    );
}

/// row: 9
#[tokio::test]
async fn stdin_timeout_ms_returns_a_short_write() {
    let f = start().await;
    for (via, id) in [(Via::Rest, "t1"), (Via::Rpc, "t2")] {
        // The job never reads: the pipe fills and the write waits out its time.
        start_job(&f, via, id, "sleep 60", json!({ "stdin_open": true })).await;
        let data = vec![b'x'; 131072];
        let a = match via {
            Via::Rest => stdin(&f, id, &["at=0", "timeout_ms=300"], &data).await,
            Via::Rpc => rpc_write(&f, id, 0, &data, false, 300).await,
        };
        assert_eq!(a.status, 200, "{}", text(&a));
        let w = a.json()["written"].as_u64().unwrap();
        assert!(w > 0 && w < 131072, "a short write, got {w}");
        // What was taken is what the next write continues from.
        let again = match via {
            Via::Rest => stdin(&f, id, &["at=0", "timeout_ms=300"], &data).await,
            Via::Rpc => rpc_write(&f, id, 0, &data, false, 300).await,
        };
        assert_eq!(again.json()["written"].as_u64(), Some(w), "no more room");
    }
}

/// row: 9
#[tokio::test]
async fn the_17th_waiting_write_is_429() {
    let f = start().await;
    for (via, id) in [(Via::Rest, "x1"), (Via::Rpc, "x2")] {
        start_job(&f, via, id, "sleep 120", json!({ "stdin_open": true })).await;
        // 16 writes wait for bytes that never come (they are ahead of the written position).
        let spawn_waiter = |i: u64| {
            let addr = f.addr();
            let id = id.to_string();
            tokio::spawn(async move {
                let rest = Rest::new(addr, Some(BEARER));
                let at = 1000 + i;
                match via {
                    Via::Rest => {
                        rest.call(
                            "POST",
                            &u(&id, "/stdin", &[&format!("at={at}"), "timeout_ms=60000"]),
                            &[],
                            b"z",
                        )
                        .await
                    }
                    Via::Rpc => {
                        rest.rpc(&json!({ "command": "true", "timeout_ms": 60000, "job":
                            { "op": "write", "scope": "", "id": id, "at": at, "data": b64(b"z") } }))
                            .await
                    }
                }
            })
        };
        let mut waiters: Vec<_> = (0..16u64).map(&spawn_waiter).collect();
        // Probe with a write that waits 1 ms: until all 16 are queued it is a gap, then it is refused.
        // The probe holds a waiting slot itself for that millisecond, so a waiter that arrives while it
        // does is the one refused (the first probe is even sent before the waiters are in). A refused
        // waiter answers at once: it is sent again, and no probe is sent until it has had time to arrive.
        let deadline = Instant::now() + T;
        let mut respawned = 0;
        let refused = 'probing: loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            for (i, w) in waiters.iter_mut().enumerate() {
                if w.is_finished() {
                    respawned += 1;
                    let a = std::mem::replace(w, spawn_waiter(i as u64)).await.unwrap();
                    assert_eq!(
                        a.status,
                        429,
                        "a waiter answers only when refused: {}",
                        text(&a)
                    );
                    continue 'probing;
                }
            }
            let a = match via {
                Via::Rest => stdin(&f, id, &["at=999999", "timeout_ms=1"], b"p").await,
                Via::Rpc => rpc_write(&f, id, 999_999, b"p", false, 1).await,
            };
            if a.status == 429 {
                break a;
            }
            assert_eq!(a.status, 409, "a probe is a gap or refused: {}", text(&a));
            assert!(
                Instant::now() < deadline,
                "the 17th write was never refused ({}, {respawned} waiters refused and sent again): last probe {}",
                if via == Via::Rest { "REST" } else { "RPC" },
                text(&a)
            );
        };
        match via {
            Via::Rest => {
                assert_error(&refused, 429, "too_many_writes");
                assert_eq!(
                    refused.header("retry-after"),
                    Some("1"),
                    "{:?}",
                    refused.headers
                );
            }
            Via::Rpc => assert_eq!(
                refused.json(),
                json!({ "error": "too many writes waiting on this job" })
            ),
        }
        for w in waiters {
            w.abort();
        }
    }
}

// ---- row 10: terminals ----------------------------------------------------------------------

/// row: 10
#[tokio::test]
async fn a_terminal_merges_its_streams_and_knows_its_size() {
    let f = start().await;
    let mut outs = Vec::new();
    let mut starts = Vec::new();
    for (via, id) in [(Via::Rest, "p1"), (Via::Rpc, "p2")] {
        let s = start_job(
            &f,
            via,
            id,
            "printf out; printf err >&2; stty size",
            json!({ "pty": { "cols": 100, "rows": 30 } }),
        )
        .await;
        assert_eq!(s["pty"], json!({ "cols": 100, "rows": 30 }), "{s}");
        assert_eq!(s["stdin"], json!(true), "{s}");
        starts.push(s);
        wait_ended(&f, id).await;
        let o = output(&f, id, &["max=1000"]).await;
        assert!(o.get("stderr_ranges").is_none(), "one stream: {o}");
        assert_eq!(o["pty"]["cols"], json!(100));
        assert_eq!(o["pty"]["rows"], json!(30));
        outs.push(unb64(&o["data"]));
    }
    assert_eq!(outs[0], b"outerr30 100\r\n");
    assert_eq!(outs[0], outs[1]);
    assert_eq!(starts[0]["fenced"], starts[1]["fenced"]);
    // Input to a terminal is typed, not piped: the tty echoes it, and `stty size` reports `rows cols`.
    let mut typed = Vec::new();
    for (via, id) in [(Via::Rest, "p3"), (Via::Rpc, "p4")] {
        start_job(
            &f,
            via,
            id,
            "read l; stty size; exit 3",
            json!({ "pty": { "cols": 90, "rows": 20 } }),
        )
        .await;
        let (status, doc) = put(&f, via, id, 0, b"go\n", false).await;
        assert_eq!((status, doc), (200, json!({ "written": 3 })), "{id}");
        assert_eq!(wait_ended(&f, id).await["code"], json!(3), "{id}");
        typed.push(all_output(&f, id).await);
    }
    assert_eq!(
        typed[0], b"go\r\n20 90\r\n",
        "the echo of the typed line, then the size"
    );
    assert_eq!(typed[0], typed[1], "REST and RPC typed the same bytes");
}

/// row: 10
#[tokio::test]
async fn resizing_a_terminal_reaches_the_program() {
    let f = start().await;
    for (via, id) in [(Via::Rest, "r1"), (Via::Rpc, "r2")] {
        start_job(
            &f,
            via,
            id,
            "trap 'stty size' WINCH; echo ready; while :; do sleep 0.05; done",
            json!({ "pty": { "cols": 80, "rows": 24 } }),
        )
        .await;
        output_has!(&f, id, b"ready");
        match via {
            Via::Rest => {
                let a = patch(&f, id, &[], &json!({ "pty": { "cols": 120, "rows": 40 } })).await;
                assert_eq!(a.status, 200, "{}", text(&a));
                let r = a.json();
                assert_eq!(r["id"], json!(id));
                assert_eq!(r["pty"], json!({ "cols": 120, "rows": 40, "open": true }));
            }
            Via::Rpc => {
                let a = rpc_job(
                    &f,
                    json!({ "op": "resize", "scope": "", "id": id, "cols": 120, "rows": 40 }),
                )
                .await;
                assert_eq!(a.json(), json!({ "cols": 120, "rows": 40 }));
            }
        }
        output_has!(&f, id, b"40 120");
        // The limits themselves are taken.
        let a = match via {
            Via::Rest => patch(&f, id, &[], &json!({ "pty": { "cols": 1024, "rows": 1 } })).await,
            Via::Rpc => {
                rpc_job(
                    &f,
                    json!({ "op": "resize", "scope": "", "id": id, "cols": 1024, "rows": 1 }),
                )
                .await
            }
        };
        assert_eq!(a.status, 200, "{}", text(&a));
        output_has!(&f, id, b"1 1024");
    }
}

/// row: 10
#[tokio::test]
async fn resize_refusals() {
    let f = start().await;
    start_job(
        &f,
        Via::Rest,
        "rt",
        "echo ready; sleep 60",
        json!({ "pty": { "cols": 80, "rows": 24 } }),
    )
    .await;
    start_job(&f, Via::Rest, "plain", "sleep 60", json!({})).await;
    let bad = [
        json!({ "cols": 0, "rows": 24 }),
        json!({ "cols": 1025, "rows": 24 }),
        json!({ "cols": 80, "rows": 0 }),
        json!({ "cols": 80 }),
        json!({ "cols": "80", "rows": 24 }),
        json!({ "cols": 80.5, "rows": 24 }),
        json!({ "cols": -1, "rows": 24 }),
    ];
    for pty in bad {
        let a = patch(&f, "rt", &[], &json!({ "pty": pty })).await;
        assert_error(&a, 400, "invalid_pty");
    }
    // The refusals changed nothing: a size inside the bounds is taken.
    let a = patch(&f, "rt", &[], &json!({ "pty": { "cols": 81, "rows": 25 } })).await;
    assert_eq!(a.status, 200, "{}", text(&a));
    assert_eq!(
        row(&f, "rt", "").await["pty"],
        json!({ "cols": 81, "rows": 25, "open": true })
    );
    // No terminal; unknown job; ended terminal.
    let a = patch(
        &f,
        "plain",
        &[],
        &json!({ "pty": { "cols": 80, "rows": 24 } }),
    )
    .await;
    assert_error(&a, 409, "no_terminal");
    let a = patch(
        &f,
        "nobody",
        &[],
        &json!({ "pty": { "cols": 80, "rows": 24 } }),
    )
    .await;
    assert_error(&a, 404, "job_not_found");
    let r = f
        .rest
        .json(
            "POST",
            &u("rt", "/signal", &[]),
            &json!({ "signal": "SIGKILL" }),
        )
        .await;
    assert_eq!(r.status, 204, "{}", text(&r));
    wait_ended(&f, "rt").await;
    let a = patch(&f, "rt", &[], &json!({ "pty": { "cols": 80, "rows": 24 } })).await;
    assert_error(&a, 409, "job_ended");
    // Parity: the RPC's refusals.
    let r = rpc_job(
        &f,
        json!({ "op": "resize", "scope": "", "id": "plain", "cols": 80, "rows": 24 }),
    )
    .await;
    assert_eq!(
        (r.status, r.json()),
        (409, json!({ "error": "the job has no terminal" }))
    );
    let r = rpc_job(
        &f,
        json!({ "op": "resize", "scope": "", "id": "plain", "cols": 0, "rows": 24 }),
    )
    .await;
    assert_eq!(r.status, 400);
}

/// row: 10
#[tokio::test]
async fn eof_on_a_terminal_is_400() {
    let f = start().await;
    start_job(
        &f,
        Via::Rest,
        "te",
        "sleep 60",
        json!({ "pty": { "cols": 80, "rows": 24 } }),
    )
    .await;
    let a = stdin(&f, "te", &["at=0", "eof=true"], b"").await;
    assert_error(&a, 400, "terminal_has_no_eof");
    let r = rpc_write(&f, "te", 0, b"", true, 5000).await;
    assert_eq!(r.status, 400);
    assert_eq!(
        r.json(),
        json!({ "error": "a terminal has no end of input: write 0x04 (Ctrl-D)" })
    );
    // Ctrl-D is how a terminal ends its input, and it is just a byte.
    start_job(
        &f,
        Via::Rest,
        "td",
        "cat; echo eof",
        json!({ "pty": { "cols": 80, "rows": 24 } }),
    )
    .await;
    let a = stdin(&f, "td", &["at=0"], &[0x04]).await;
    assert_eq!(a.status, 200, "{}", text(&a));
    assert_eq!(wait_ended(&f, "td").await["code"], json!(0));
    assert!(String::from_utf8_lossy(&all_output(&f, "td").await).contains("eof"));
}

// ---- row 11: signals ------------------------------------------------------------------------

/// Prints one line per signal and nothing else. It waits in `read` on a fifo it holds open itself, never
/// on a child: a signal goes to the whole group, and a `sleep` it kills is reaped by `sh`, which prints
/// "Hangup" or "Terminated" for it into the job's output.
const TRAPS: &str = "for s in HUP INT QUIT USR1 USR2 TERM; do trap \"echo $s\" $s; done; \
                     f=${TMPDIR:-/tmp}/traps$$; mkfifo $f; exec 3<>$f; rm $f; echo ready; \
                     while :; do read x <&3; done";

async fn send_signal(f: &Fix, via: Via, id: &str, sig: &str) -> Answer {
    match via {
        Via::Rest => {
            f.rest
                .json("POST", &u(id, "/signal", &[]), &json!({ "signal": sig }))
                .await
        }
        Via::Rpc => {
            rpc_job(
                f,
                json!({ "op": "signal", "scope": "", "ids": [id], "signal": sig }),
            )
            .await
        }
    }
}

/// A delivered signal: REST `204` with no body; the RPC's `200 {"sent":[id]}`.
fn assert_delivered(a: &Answer, via: Via, id: &str) {
    match via {
        Via::Rest => {
            assert_eq!(a.status, 204, "{}", text(a));
            assert!(a.body.is_empty(), "a 204 has no body: {}", text(a));
        }
        Via::Rpc => assert_eq!((a.status, a.json()), (200, json!({ "sent": [id] }))),
    }
}

/// row: 11
#[tokio::test]
async fn every_supported_signal_is_delivered() {
    let f = start().await;
    for (via, id) in [(Via::Rest, "sg1"), (Via::Rpc, "sg2")] {
        start_job(&f, via, id, TRAPS, json!({})).await;
        output_has!(&f, id, b"ready");
        let mut want = b"ready\n".to_vec();
        for name in ["HUP", "INT", "QUIT", "USR1", "USR2", "TERM"] {
            let a = send_signal(&f, via, id, &format!("SIG{name}")).await;
            assert_delivered(&a, via, id);
            want.extend_from_slice(format!("{name}\n").as_bytes());
            output_has!(&f, id, want.as_slice());
            assert_eq!(all_output(&f, id).await, want, "one line per signal");
        }
        let a = send_signal(&f, via, id, "SIGKILL").await;
        assert_delivered(&a, via, id);
        let r = wait_ended(&f, id).await;
        assert_eq!(
            (r["code"].as_i64(), r["signal"].as_i64()),
            (Some(137), Some(9))
        );
    }
}

/// A terminal job ended by a signal says what a pipe job does: `128 + n` and the signal `n`. The job's
/// cgroup holds the terminal's keeper too, and a signal to "every process of the job" used to reach it:
/// the keeper died with the signal and the job ended with the lost code (`-1`) and no `signal`.
///
/// row: 10, 11
#[tokio::test]
async fn a_terminal_ended_by_a_signal_says_128_plus_it_and_the_signal() {
    let f = start().await;
    let mut n = 0;
    for (via, signal, code, num) in [
        (Via::Rest, "SIGINT", 130, 2),
        (Via::Rpc, "SIGINT", 130, 2),
        (Via::Rest, "SIGTERM", 143, 15),
        (Via::Rpc, "SIGHUP", 129, 1),
    ] {
        n += 1;
        let id = format!("ts{n}");
        let pty = json!({ "pty": { "cols": 80, "rows": 24 } });
        start_job(&f, via, &id, "echo up; sleep 100; sleep 100", pty).await;
        output_has!(&f, &id, b"up");
        let a = send_signal(&f, via, &id, signal).await;
        assert_delivered(&a, via, &id);
        let r = wait_ended(&f, &id).await;
        assert_eq!(
            (r["code"].as_i64(), r["signal"].as_i64()),
            (Some(code), Some(num)),
            "{id} {signal}: {r}"
        );
        if via == Via::Rest {
            // The same answer from the RPC's read of it.
            let p = rpc_read(&f, &id, 0, None).await;
            assert_eq!(
                (p["code"].as_i64(), p["signal"].as_i64()),
                (Some(code), Some(num))
            );
        }
    }
}

/// row: 11
#[tokio::test]
async fn unsupported_ended_and_unknown_signal_requests() {
    let f = start().await;
    start_job(&f, Via::Rest, "u1", TRAPS, json!({})).await;
    output_has!(&f, "u1", b"ready");
    for sig in ["SIGSTOP", "SIGCONT", "SIGFOO", "HUP", "9", "", "sighup"] {
        let a = send_signal(&f, Via::Rest, "u1", sig).await;
        assert_error(&a, 400, "unsupported_signal");
        let r = send_signal(&f, Via::Rpc, "u1", sig).await;
        assert_eq!(
            (r.status, r.json()),
            (400, json!({ "error": "unsupported signal" })),
            "{sig:?}"
        );
    }
    // Nothing was delivered by the refusals, and the job is running.
    assert_eq!(all_output(&f, "u1").await, b"ready\n");
    assert_eq!(row(&f, "u1", "").await["state"], "running");
    let a = f
        .rest
        .json("POST", &u("u1", "/signal", &[]), &json!({ "other": 1 }))
        .await;
    assert_error(&a, 400, "unknown_field");
    // Ended: 409 job_ended, where the RPC drops the id from `sent`.
    assert_delivered(
        &send_signal(&f, Via::Rest, "u1", "SIGKILL").await,
        Via::Rest,
        "u1",
    );
    wait_ended(&f, "u1").await;
    let a = send_signal(&f, Via::Rest, "u1", "SIGTERM").await;
    assert_error(&a, 409, "job_ended");
    let r = send_signal(&f, Via::Rpc, "u1", "SIGTERM").await;
    assert_eq!((r.status, r.json()), (200, json!({ "sent": [] })));
    // Unknown: 404, where the RPC says nothing.
    let a = send_signal(&f, Via::Rest, "nobody", "SIGTERM").await;
    assert_error(&a, 404, "job_not_found");
    let r = send_signal(&f, Via::Rpc, "nobody", "SIGTERM").await;
    assert_eq!((r.status, r.json()), (200, json!({ "sent": [] })));
}

/// A start held between its claim and its spawn: the row exists, its process does not. A signal is
/// `409 job_starting` + `Retry-After: 1` (not `404`: the row answers `GET`), the RPC's answer is
/// unchanged (`200 {"sent":[]}`), and once the start is released the job runs and takes the signal.
///
/// row: 11
#[tokio::test]
async fn a_signal_before_the_process_exists_is_409_job_starting() {
    let tmp = tempfile::tempdir().unwrap();
    let hold = tmp.path().join("hold");
    std::fs::write(&hold, "").unwrap();
    let fault = tmp.path().join("fault");
    std::fs::write(&fault, format!("start_before_spawn={}\n", hold.display())).unwrap();
    let execd = Execd::start(
        &[],
        &[
            ("EXECD_BEARER", BEARER),
            ("EXECD_TEST_FAULT", fault.to_str().unwrap()),
        ],
    );
    let rest = Rest::new(execd.addr.into(), Some(BEARER));
    probe(&rest).await;
    let f = Fix {
        execd: Some(execd),
        embedded: None,
        rest: rest.clone(),
    };
    let starting = tokio::spawn(async move {
        rest.json(
            "POST",
            "/v1/jobs",
            &json!({ "id": "st", "command": "sh", "args": ["-c", "sleep 60"] }),
        )
        .await
    });
    // The row is visible while the start is held: 200, never 404.
    let deadline = Instant::now() + T;
    loop {
        let a = f.rest.call("GET", &u("st", "", &[]), &[], b"").await;
        if a.status == 200 {
            break;
        }
        assert_eq!(a.status, 404, "{}", text(&a));
        assert!(Instant::now() < deadline, "the row never appeared");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let a = send_signal(&f, Via::Rest, "st", "SIGTERM").await;
    assert_error(&a, 409, "job_starting");
    assert_eq!(a.header("retry-after"), Some("1"));
    assert_eq!(
        f.rest.call("GET", &u("st", "", &[]), &[], b"").await.status,
        200,
        "the row answers while the signal is refused"
    );
    let r = send_signal(&f, Via::Rpc, "st", "SIGTERM").await;
    assert_eq!((r.status, r.json()), (200, json!({ "sent": [] })));
    // Release the start: the job runs, and now takes the signal.
    std::fs::remove_file(&hold).unwrap();
    let started = starting.await.unwrap();
    assert_eq!(started.status, 201, "{}", text(&started));
    assert_eq!(row(&f, "st", "").await["state"], "running");
    assert_delivered(
        &send_signal(&f, Via::Rest, "st", "SIGKILL").await,
        Via::Rest,
        "st",
    );
    wait_ended(&f, "st").await;
}

// ---- row 12: kept ---------------------------------------------------------------------------

async fn held(f: &Fix, via: Via, id: &str, script: &str) -> (Stream, u64) {
    let mut s = match via {
        Via::Rest => {
            let body = json!({ "id": id, "command": "sh", "args": ["-c", script],
                               "hold": true, "stdin_open": true });
            f.rest
                .open(
                    "POST",
                    "/v1/jobs",
                    &[("Content-Type", "application/json")],
                    body.to_string().as_bytes(),
                )
                .await
        }
        Via::Rpc => {
            let body = json!({ "command": "sh", "args": ["-c", script], "job":
                { "op": "start", "scope": "", "id": id, "hold": true, "stdin_open": true } });
            f.rest
                .open(
                    "POST",
                    "/",
                    &[("Content-Type", "application/json")],
                    body.to_string().as_bytes(),
                )
                .await
        }
    };
    assert_eq!(s.status, if via == Via::Rest { 201 } else { 200 });
    let first = s.next(T).await.unwrap();
    let pgid = first["started"]
        .as_u64()
        .unwrap_or_else(|| panic!("{first}"));
    (s, pgid)
}

/// row: 12
#[tokio::test]
async fn a_kept_job_survives_its_held_stream_and_an_unkept_one_does_not() {
    let f = start().await;
    for (via, kept, plain) in [(Via::Rest, "k1", "k2"), (Via::Rpc, "k3", "k4")] {
        let (sk, pk) = held(&f, via, kept, "read l; printf alive; exit 0").await;
        let (sp, pp) = held(&f, via, plain, "read l; printf alive; exit 0").await;
        match via {
            Via::Rest => {
                let a = patch(
                    &f,
                    kept,
                    &[],
                    &json!({ "kept": true, "num": 3, "kind": "background" }),
                )
                .await;
                assert_eq!(a.status, 200, "{}", text(&a));
                let r = a.json();
                assert_eq!(
                    (
                        r["id"].as_str(),
                        r["kept"].as_bool(),
                        r["num"].as_u64(),
                        r["kind"].as_str()
                    ),
                    (Some(kept), Some(true), Some(3), Some("background"))
                );
                // The answer is the job's row: what `GET` shows, with `notify: null`.
                assert_eq!(r["notify"], Value::Null, "{r}");
                assert_eq!(r, row(&f, kept, "").await);
                assert_eq!(row(&f, plain, "").await["kept"], json!(false));
            }
            Via::Rpc => {
                let a = rpc_job(&f, json!({ "op": "keep", "scope": "", "id": kept })).await;
                assert_eq!((a.status, a.json()), (200, json!({})));
            }
        }
        drop(sk);
        drop(sp);
        // The unkept job is killed by its hang-up; the kept one is left alone.
        until!(
            "the unkept job to be killed",
            row(&f, plain, "").await["state"] == "ended"
        );
        let r = row(&f, plain, "").await;
        assert_eq!(r["signal"], json!(9), "{r}");
        assert!(!alive(pp));
        let r = row(&f, kept, "").await;
        assert_eq!(
            (r["state"].as_str(), r["kept"].as_bool()),
            (Some("running"), Some(true)),
            "{r}"
        );
        assert!(alive(pk), "a kept job died with its stream");
        let w = put(&f, via, kept, 0, b"\n", false).await;
        assert_eq!(w, (200, json!({ "written": 1 })));
        assert_eq!(wait_ended(&f, kept).await["code"], json!(0));
        assert_eq!(all_output(&f, kept).await, b"alive");
    }
}

/// row: 12
#[tokio::test]
async fn kept_false_is_400_and_keeping_is_one_way() {
    let f = start().await;
    start_job(&f, Via::Rest, "kf", "sleep 60", json!({})).await;
    let a = patch(&f, "kf", &[], &json!({ "kept": true })).await;
    assert_eq!(a.status, 200, "{}", text(&a));
    let a = patch(&f, "kf", &[], &json!({ "kept": false })).await;
    assert_error(&a, 400, "invalid_request");
    assert_eq!(row(&f, "kf", "").await["kept"], json!(true));
    let a = patch(&f, "kf", &[], &json!({ "kept": "yes" })).await;
    assert_error(&a, 400, "invalid_request");
    let a = patch(&f, "kf", &[], &json!({ "keep": true })).await;
    assert_error(&a, 400, "unknown_field");
    let a = patch(&f, "nobody", &[], &json!({ "kept": true })).await;
    assert_error(&a, 404, "job_not_found");
    // An ended job can still be marked, as with the RPC's `keep`.
    start_job(&f, Via::Rest, "ke", "exit 0", json!({})).await;
    wait_ended(&f, "ke").await;
    let a = patch(&f, "ke", &[], &json!({ "kept": true, "num": 1 })).await;
    assert_eq!(a.status, 200, "{}", text(&a));
    assert_eq!(a.json()["num"], json!(1));
    // The RPC's `keep` is the same one-way mark (it has no way to un-keep, so `kept:false` has no RPC peer), and
    // it too marks an ended job.
    start_job(&f, Via::Rpc, "ke2", "exit 0", json!({})).await;
    wait_ended(&f, "ke2").await;
    let r = rpc_job(
        &f,
        json!({ "op": "keep", "scope": "", "id": "ke2", "num": 1 }),
    )
    .await;
    assert_eq!((r.status, r.json()), (200, json!({})));
    let r = row(&f, "ke2", "").await;
    assert_eq!(
        (r["kept"].clone(), r["num"].clone()),
        (json!(true), json!(1)),
        "{r}"
    );
}

// ---- row 13: seen ---------------------------------------------------------------------------

/// row: 13
#[tokio::test]
async fn seen_shows_in_get_and_list_and_can_move_back() {
    let f = start().await;
    start_job(&f, Via::Rest, "sn", "sleep 60", json!({})).await;
    assert_eq!(row(&f, "sn", "").await["seen"], json!(0));
    for v in [5u64, 2, 0] {
        let a = patch(&f, "sn", &[], &json!({ "seen": v })).await;
        assert_eq!(a.status, 200, "{}", text(&a));
        assert_eq!(a.json()["seen"], json!(v));
        assert_eq!(row(&f, "sn", "").await["seen"], json!(v));
        let l = f.rest.call("GET", "/v1/jobs", &[], b"").await.json();
        let found = l["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|j| j["id"] == "sn")
            .unwrap();
        assert_eq!(found["seen"], json!(v), "{l}");
    }
    // The RPC sees the same value in its list, and sets one the REST list shows.
    let a = rpc_job(
        &f,
        json!({ "op": "seen", "scope": "", "id": "sn", "offset": 9 }),
    )
    .await;
    assert_eq!((a.status, a.json()), (200, json!({})));
    assert_eq!(row(&f, "sn", "").await["seen"], json!(9));
    let l = rpc_job(&f, json!({ "op": "list", "scope": "" }))
        .await
        .json();
    assert_eq!(l["jobs"][0]["seen"], json!(9));
    let a = patch(&f, "sn", &[], &json!({ "seen": -1 })).await;
    assert_error(&a, 400, "invalid_request");
    let a = patch(&f, "nobody", &[], &json!({ "seen": 1 })).await;
    assert_error(&a, 404, "job_not_found");
}

/// row: 13
#[tokio::test]
async fn setting_seen_keeps_an_existing_notify_where_the_rpc_keep_drops_it() {
    let f = start_embedded().await;
    let rx = Receiver::new().await;
    // REST: notify set, then seen only; the row still shows it and the job's end still calls back.
    start_job(&f, Via::Rest, "ns", "read l", json!({ "stdin_open": true })).await;
    let a = patch(
        &f,
        "ns",
        &[],
        &json!({ "notify": { "url": rx.url("/ns"), "token": "tok-ns" } }),
    )
    .await;
    assert_eq!(a.status, 200, "{}", text(&a));
    assert_eq!(
        a.json()["notify"],
        json!({ "url": rx.url("/ns") }),
        "{}",
        text(&a)
    );
    until!("the proof of reach", rx.at("/ns").len() == 1);
    let a = patch(&f, "ns", &[], &json!({ "seen": 4 })).await;
    assert_eq!(a.status, 200);
    assert_eq!(
        a.json()["notify"],
        json!({ "url": rx.url("/ns") }),
        "seen left it: {}",
        text(&a)
    );
    let a = patch(&f, "ns", &[], &json!({ "kept": true, "num": 1 })).await;
    assert_eq!(a.status, 200);
    assert_eq!(
        a.json()["notify"],
        json!({ "url": rx.url("/ns") }),
        "kept left it: {}",
        text(&a)
    );
    assert_eq!(stdin(&f, "ns", &["at=0"], b"\n").await.status, 200);
    until!("the end callback after seen", rx.at("/ns").len() == 2);
    wait_ended(&f, "ns").await;
    until!("the end callback settled", f.owed() == 0);
    assert_eq!(
        rx.at("/ns").len(),
        2,
        "the proof of reach and the end, no more"
    );

    // RPC: a keep without notify removes it (the row says so), and its `seen` op leaves it alone.
    start_job(&f, Via::Rpc, "nk", "read l", json!({ "stdin_open": true })).await;
    let keep = json!({ "op": "keep", "scope": "", "id": "nk", "notify":
        { "url": rx.url("/nk"), "token": "tok-nk" } });
    assert_eq!(rpc_job(&f, keep).await.status, 200);
    until!("the proof of reach", rx.at("/nk").len() == 1);
    assert_eq!(
        row(&f, "nk", "").await["notify"],
        json!({ "url": rx.url("/nk") })
    );
    let a = rpc_job(
        &f,
        json!({ "op": "seen", "scope": "", "id": "nk", "offset": 3 }),
    )
    .await;
    assert_eq!(a.status, 200);
    assert_eq!(
        row(&f, "nk", "").await["notify"],
        json!({ "url": rx.url("/nk") }),
        "the RPC seen left it"
    );
    let a = rpc_job(
        &f,
        json!({ "op": "keep", "scope": "", "id": "nk", "num": 1 }),
    )
    .await;
    assert_eq!(a.status, 200);
    assert_eq!(
        row(&f, "nk", "").await["notify"],
        Value::Null,
        "the RPC keep without notify removed it"
    );
    assert_eq!(put(&f, Via::Rpc, "nk", 0, b"\n", false).await.0, 200);
    wait_ended(&f, "nk").await;
    // The ended job owes nothing, and the receiver saw only the proof of reach.
    assert_eq!(f.owed(), 0, "a callback is still owed after the job ended");
    assert_eq!(
        rx.at("/nk").len(),
        1,
        "the RPC keep without notify removed it"
    );
}

// ---- row 17: notify -------------------------------------------------------------------------

/// row: 17
#[tokio::test]
async fn a_notify_callback_arrives_with_the_token_and_the_job_ended_body() {
    let f = start_embedded().await;
    let rx = Receiver::new().await;
    start_job(
        &f,
        Via::Rest,
        "cb",
        "read l",
        json!({ "stdin_open": true, "scope": "s17" }),
    )
    .await;
    let a = patch(
        &f,
        "cb",
        &["scope=s17"],
        &json!({ "notify": { "url": rx.url("/cb"), "token": "tok-SECRET.1~+/=" } }),
    )
    .await;
    assert_eq!(a.status, 200, "{}", text(&a));
    assert_eq!(
        a.json()["notify"],
        json!({ "url": rx.url("/cb") }),
        "{}",
        text(&a)
    );
    assert!(!text(&a).contains("tok-SECRET"), "{}", text(&a));
    // The first attempt follows the PATCH (proof of reach); the end is the second.
    until!("the first callback", rx.at("/cb").len() == 1);
    let w = f
        .rest
        .call(
            "POST",
            &u("cb", "/stdin", &["scope=s17", "at=0"]),
            &[],
            b"\n",
        )
        .await;
    assert_eq!(w.status, 200, "{}", text(&w));
    until!("the callback at the job's end", rx.at("/cb").len() == 2);
    wait_ended_in(&f, "cb", "s17").await;
    until!("nothing is owed", f.owed() == 0);
    assert_eq!(
        rx.at("/cb").len(),
        2,
        "the proof of reach and the end, no more"
    );
    for h in rx.at("/cb") {
        assert_eq!(h.method, "POST");
        assert_eq!(h.auth.as_deref(), Some("Bearer tok-SECRET.1~+/="));
        assert!(
            h.content_type
                .as_deref()
                .unwrap_or("")
                .starts_with("application/json")
        );
        assert_eq!(
            h.body,
            json!({ "type": "job_ended", "scope": "s17", "id": "cb" })
        );
    }
    // RPC parity: the same wire from a notify set by `keep`.
    start_job(&f, Via::Rpc, "cr", "read l", json!({ "stdin_open": true })).await;
    let keep = json!({ "op": "keep", "scope": "", "id": "cr", "notify":
        { "url": rx.url("/cr"), "token": "tok-SECRET.1~+/=" } });
    assert_eq!(rpc_job(&f, keep).await.status, 200);
    until!("the first callback", rx.at("/cr").len() == 1);
    assert_eq!(put(&f, Via::Rpc, "cr", 0, b"\n", false).await.0, 200);
    until!("the end callback", rx.at("/cr").len() == 2);
    wait_ended(&f, "cr").await;
    until!("nothing is owed", f.owed() == 0);
    assert_eq!(
        rx.at("/cr").len(),
        2,
        "the proof of reach and the end, no more"
    );
    let h = &rx.at("/cr")[1];
    assert_eq!(h.auth.as_deref(), Some("Bearer tok-SECRET.1~+/="));
    assert_eq!(
        h.body,
        json!({ "type": "job_ended", "scope": "", "id": "cr" })
    );
}

/// row: 17
#[tokio::test]
async fn notify_null_removes_it() {
    let f = start_embedded().await;
    let rx = Receiver::new().await;
    start_job(&f, Via::Rest, "nr", "read l", json!({ "stdin_open": true })).await;
    let a = patch(
        &f,
        "nr",
        &[],
        &json!({ "notify": { "url": rx.url("/nr"), "token": "t1" } }),
    )
    .await;
    assert_eq!(a.status, 200);
    assert_eq!(a.json()["notify"], json!({ "url": rx.url("/nr") }));
    until!("the first callback", rx.at("/nr").len() == 1);
    let a = patch(&f, "nr", &[], &json!({ "notify": null })).await;
    assert_eq!(a.status, 200, "{}", text(&a));
    assert_eq!(a.json()["notify"], Value::Null, "{}", text(&a));
    assert_eq!(row(&f, "nr", "").await["notify"], Value::Null);
    assert_eq!(stdin(&f, "nr", &["at=0"], b"\n").await.status, 200);
    wait_ended(&f, "nr").await;
    // By state: nothing is owed after the end, and the receiver saw only the proof of reach.
    assert_eq!(f.owed(), 0, "a removed notify still owes a callback");
    assert_eq!(
        rx.at("/nr").len(),
        1,
        "a removed notify called back at the end"
    );
    assert_eq!(rx.total(), 1);
    // The RPC removes a notify by a `keep` without one: the same outcome, by state.
    start_job(&f, Via::Rpc, "nr2", "read l", json!({ "stdin_open": true })).await;
    let keep = json!({ "op": "keep", "scope": "", "id": "nr2", "notify": { "url": rx.url("/nr2"), "token": "t2" } });
    assert_eq!(rpc_job(&f, keep).await.status, 200);
    until!("the first callback", rx.at("/nr2").len() == 1);
    let a = rpc_job(&f, json!({ "op": "keep", "scope": "", "id": "nr2" })).await;
    assert_eq!(a.status, 200);
    assert_eq!(row(&f, "nr2", "").await["notify"], Value::Null);
    assert_eq!(put(&f, Via::Rpc, "nr2", 0, b"\n", false).await.0, 200);
    wait_ended(&f, "nr2").await;
    assert_eq!(f.owed(), 0, "a removed notify still owes a callback (RPC)");
    assert_eq!(
        rx.at("/nr2").len(),
        1,
        "a removed notify called back at the end (RPC)"
    );
    assert_eq!(rx.total(), 2);
}

/// row: 17
#[tokio::test]
async fn refused_notify_is_400_and_records_nothing() {
    let f = start_embedded().await;
    let rx = Receiver::new().await;
    start_job(&f, Via::Rest, "rf", "read l", json!({ "stdin_open": true })).await;
    let good = patch(
        &f,
        "rf",
        &[],
        &json!({ "notify": { "url": rx.url("/good"), "token": "tok-good" } }),
    )
    .await;
    assert_eq!(good.status, 200, "{}", text(&good));
    assert_eq!(good.json()["notify"], json!({ "url": rx.url("/good") }));
    until!("the proof of reach", rx.at("/good").len() == 1);
    let long_path = format!("https://example.com/{}", "a".repeat(2048));
    let bad: Vec<Value> = vec![
        json!("a string"),
        json!({ "token": "t" }),
        json!({ "url": rx.url("/bad") }),
        json!({ "url": 5, "token": "t" }),
        json!({ "url": rx.url("/bad"), "token": 5 }),
        json!({ "url": "ftp://example.com/x", "token": "t" }),
        json!({ "url": "http://example.com/x", "token": "t" }),
        json!({ "url": "https://user:pw@example.com/x", "token": "t" }),
        json!({ "url": "https://example.com/x#frag", "token": "t" }),
        json!({ "url": "https:///x", "token": "t" }),
        json!({ "url": "/relative", "token": "t" }),
        json!({ "url": "", "token": "t" }),
        json!({ "url": "https://exa mple.com/x", "token": "t" }),
        json!({ "url": long_path, "token": "t" }),
        json!({ "url": rx.url("/bad"), "token": "" }),
        json!({ "url": rx.url("/bad"), "token": "has space" }),
        json!({ "url": rx.url("/bad"), "token": "a".repeat(513) }),
        json!({ "url": rx.url("/bad"), "token": "bad=mid=dle" }),
    ];
    for n in bad {
        let a = patch(&f, "rf", &[], &json!({ "notify": n })).await;
        assert_error(&a, 400, "invalid_notify");
        // The RPC refuses the same value with the same rule.
        let r = rpc_job(
            &f,
            json!({ "op": "keep", "scope": "", "id": "rf", "notify": n }),
        )
        .await;
        assert_eq!(r.status, 400, "rpc {n}: {}", text(&r));
    }
    // The refusals changed nothing: the row still names the earlier notify, and only that one.
    assert_eq!(
        row(&f, "rf", "").await["notify"],
        json!({ "url": rx.url("/good") })
    );
    // The job's end still calls the good one, nothing is owed after it, and the refused URL saw nothing.
    assert_eq!(stdin(&f, "rf", &["at=0"], b"\n").await.status, 200);
    until!(
        "the end callback to the earlier notify",
        rx.at("/good").len() == 2
    );
    wait_ended(&f, "rf").await;
    until!("the end callback settled", f.owed() == 0);
    assert!(rx.at("/bad").is_empty(), "a refused notify was recorded");
    assert_eq!(rx.at("/good")[1].auth.as_deref(), Some("Bearer tok-good"));
    assert_eq!(rx.total(), 2);
}

/// row: 17
#[tokio::test]
async fn the_list_shows_each_jobs_notify_url_and_null_for_a_job_with_none() {
    let f = start_embedded().await;
    let rx = Receiver::new().await;
    start_job(
        &f,
        Via::Rest,
        "ln1",
        "read l",
        json!({ "stdin_open": true }),
    )
    .await;
    start_job(
        &f,
        Via::Rest,
        "ln2",
        "read l",
        json!({ "stdin_open": true }),
    )
    .await;
    let a = patch(
        &f,
        "ln1",
        &[],
        &json!({ "notify": { "url": rx.url("/ln1"), "token": "tok-ln" } }),
    )
    .await;
    assert_eq!(a.status, 200, "{}", text(&a));
    let l = f.rest.call("GET", "/v1/jobs", &[], b"").await;
    assert_eq!(l.status, 200, "{}", text(&l));
    assert!(!text(&l).contains("tok-ln"), "the list shows the token");
    let v = l.json();
    let rows = v["jobs"].as_array().unwrap();
    let of = |id: &str| rows.iter().find(|r| r["id"] == id).unwrap()["notify"].clone();
    assert_eq!(of("ln1"), json!({ "url": rx.url("/ln1") }));
    assert_eq!(of("ln2"), Value::Null);
}

/// row: 17
#[tokio::test]
async fn the_notify_token_is_never_shown_or_logged() {
    let f = start().await;
    let rx = Receiver::new().await;
    let token = "tok-NEVER-SHOWN-9f3";
    start_job(&f, Via::Rest, "tk", "read l", json!({ "stdin_open": true })).await;
    let a = patch(
        &f,
        "tk",
        &[],
        &json!({ "notify": { "url": rx.url("/tk"), "token": token } }),
    )
    .await;
    assert_eq!(a.status, 200, "{}", text(&a));
    assert!(
        !text(&a).contains(token),
        "the PATCH answer shows the token"
    );
    assert_eq!(
        a.json()["notify"],
        json!({ "url": rx.url("/tk") }),
        "{}",
        text(&a)
    );
    until!("the callback", rx.at("/tk").len() == 1);
    // A refused notify's error does not echo its token either.
    let a = patch(
        &f,
        "tk",
        &[],
        &json!({ "notify": { "url": "ftp://x/", "token": token } }),
    )
    .await;
    assert_error(&a, 400, "invalid_notify");
    assert!(!text(&a).contains(token));
    let one = f.rest.call("GET", &u("tk", "", &[]), &[], b"").await;
    let list = f.rest.call("GET", "/v1/jobs", &[], b"").await;
    let out = f.rest.call("GET", &u("tk", "/output", &[]), &[], b"").await;
    let rpc_list = rpc_job(&f, json!({ "op": "list", "scope": "" })).await;
    for a in [one, list, out, rpc_list] {
        assert!(!text(&a).contains(token), "{}", text(&a));
    }
    assert_eq!(stdin(&f, "tk", &["at=0"], b"\n").await.status, 200);
    until!("the end callback", rx.at("/tk").len() == 2);
    wait_ended(&f, "tk").await;
    assert!(
        !f.execd.as_ref().unwrap().log().contains(token),
        "the token is in execd's log"
    );
}

/// The notify retry table (exec-notify's `notify-retry.json`): a `5xx` answer is retried after `d(1)·(1-u/2)` of
/// at most one second, and a `2xx` ends the count; a `404` stops at once, with no retry. The same through a
/// notify set by REST `PATCH` and one set by the RPC's `keep`, on one server. "Done" is by state: once the
/// receiver has the count and `callbacks_owed` is `0`, the count is exact.
/// row: 17
#[tokio::test]
async fn a_5xx_callback_is_retried_and_a_404_is_not() {
    let f = start_embedded().await;
    let rx = Receiver::new().await;
    for (via, id, path) in [(Via::Rest, "rt1", "/rt-rest"), (Via::Rpc, "rt2", "/rt-rpc")] {
        rx.script(path, &[503]);
        start_job(&f, via, id, "read l", json!({ "stdin_open": true })).await;
        let notify = json!({ "url": rx.url(path), "token": "tok-rt" });
        match via {
            Via::Rest => assert_eq!(
                patch(&f, id, &[], &json!({ "notify": notify }))
                    .await
                    .status,
                200
            ),
            Via::Rpc => {
                let keep = json!({ "op": "keep", "scope": "", "id": id, "notify": notify });
                assert_eq!(rpc_job(&f, keep).await.status, 200);
            }
        }
        // The 503, then the retry the table schedules within a second, answered 200.
        until!("the retry after a 503", rx.at(path).len() == 2);
        until!("the count to settle", f.owed() == 0);
        assert_eq!(
            rx.at(path).len(),
            2,
            "a 200 ends the count: no third attempt"
        );
        for h in rx.at(path) {
            assert_eq!(h.auth.as_deref(), Some("Bearer tok-rt"));
            assert_eq!(
                h.body,
                json!({ "type": "job_ended", "scope": "", "id": id })
            );
        }
        // The job's end is a new count: one attempt, answered 200.
        assert_eq!(put(&f, via, id, 0, b"\n", false).await.0, 200);
        wait_ended(&f, id).await;
        until!("the end callback", rx.at(path).len() == 3);
        until!("the count to settle", f.owed() == 0);
        assert_eq!(rx.at(path).len(), 3, "{id}: the 503, its retry, the end");
    }
    for (via, id, path) in [
        (Via::Rest, "rt3", "/rt-404-rest"),
        (Via::Rpc, "rt4", "/rt-404-rpc"),
    ] {
        rx.script(path, &[404]);
        start_job(&f, via, id, "read l", json!({ "stdin_open": true })).await;
        let notify = json!({ "url": rx.url(path), "token": "tok-rt" });
        match via {
            Via::Rest => assert_eq!(
                patch(&f, id, &[], &json!({ "notify": notify }))
                    .await
                    .status,
                200
            ),
            Via::Rpc => {
                let keep = json!({ "op": "keep", "scope": "", "id": id, "notify": notify });
                assert_eq!(rpc_job(&f, keep).await.status, 200);
            }
        }
        until!("the 404", rx.at(path).len() == 1);
        until!("a 404 settles the count", f.owed() == 0);
        assert_eq!(rx.at(path).len(), 1, "{id}: a 404 is not retried");
        assert_eq!(put(&f, via, id, 0, b"\n", false).await.0, 200);
        wait_ended(&f, id).await;
        until!("the end callback", rx.at(path).len() == 2);
        until!("the count to settle", f.owed() == 0);
        assert_eq!(
            rx.at(path).len(),
            2,
            "{id}: the 404, then the end's own attempt"
        );
    }
}

// ---- K1, K3 ---------------------------------------------------------------------------------

/// A `PATCH {seen}` after a `PATCH {notify}` leaves the row's notify alone (absent field = unchanged), and the
/// same two in the other order end with the notify too. Each round awaits the first answer before the second is
/// sent, so the order is the one named: even rounds `seen` then `notify`, odd rounds `notify` then `seen`.
/// row: K1
#[tokio::test]
async fn seen_after_notify_keeps_the_notify_in_either_order() {
    let f = start_embedded().await;
    let rx = Receiver::new().await;
    start_job(
        &f,
        Via::Rest,
        "k1s",
        "read l",
        json!({ "stdin_open": true }),
    )
    .await;
    let rounds = 20;
    for r in 0..rounds {
        let path = format!("/s{r}");
        let nb = json!({ "notify": { "url": rx.url(&path), "token": "tok-k1" } });
        let sb = json!({ "seen": r });
        let (first, second) = if r % 2 == 0 { (&sb, &nb) } else { (&nb, &sb) };
        let a = patch(&f, "k1s", &[], first).await;
        assert_eq!(a.status, 200, "round {r}: {}", text(&a));
        let b = patch(&f, "k1s", &[], second).await;
        assert_eq!(b.status, 200, "round {r}: {}", text(&b));
        let want = json!({ "url": rx.url(&path) });
        assert_eq!(
            b.json()["notify"],
            want,
            "round {r}: the second answer's row"
        );
        assert_eq!(
            row(&f, "k1s", "").await["notify"],
            want,
            "round {r}: the row after both"
        );
        assert_eq!(row(&f, "k1s", "").await["seen"], json!(r), "round {r}");
    }
    let last = format!("/s{}", rounds - 1);
    assert_eq!(stdin(&f, "k1s", &["at=0"], b"\n").await.status, 200);
    wait_ended(&f, "k1s").await;
    until!(
        "the end callback at the last notify",
        rx.at(&last).len() == 2
    );
    until!("nothing is owed", f.owed() == 0);
    assert_eq!(
        rx.at(&last).len(),
        2,
        "the proof of reach and the end, no more"
    );
}

/// row: K1
#[tokio::test]
async fn concurrent_notify_and_seen_patches_never_lose_the_notify() {
    let f = start_embedded().await;
    let rx = Receiver::new().await;
    start_job(&f, Via::Rest, "k1", "read l", json!({ "stdin_open": true })).await;
    let rounds = 30;
    for r in 0..rounds {
        let nb = json!({ "notify": { "url": rx.url(&format!("/r{r}")), "token": "tok-k1" } });
        let s0 = json!({ "seen": r * 3 });
        let s1 = json!({ "seen": r * 3 + 1 });
        let s2 = json!({ "seen": r * 3 + 2 });
        // `join!` polls its futures in order, so the order they are written in is the order the requests start:
        // alternate which comes first so `seen` is sometimes sent ahead of `notify`, sometimes behind.
        let answers = if r % 2 == 0 {
            let (a, b, c, d) = tokio::join!(
                patch(&f, "k1", &[], &nb),
                patch(&f, "k1", &[], &s0),
                patch(&f, "k1", &[], &s1),
                patch(&f, "k1", &[], &s2)
            );
            [a, b, c, d]
        } else {
            let (b, c, d, a) = tokio::join!(
                patch(&f, "k1", &[], &s0),
                patch(&f, "k1", &[], &s1),
                patch(&f, "k1", &[], &s2),
                patch(&f, "k1", &[], &nb)
            );
            [a, b, c, d]
        };
        for x in &answers {
            assert_eq!(x.status, 200, "round {r}: {}", text(x));
        }
        // Whatever the interleaving, the row names a notify: no `seen` cleared it.
        assert_ne!(
            row(&f, "k1", "").await["notify"],
            Value::Null,
            "round {r}: a seen PATCH cleared the notify"
        );
    }
    // The last notify-carrying PATCH set /r{last}; no seen-only PATCH can have cleared it.
    let last = format!("/r{}", rounds - 1);
    until!(
        "the proof of reach at the last url",
        rx.at(&last).len() == 1
    );
    assert_eq!(stdin(&f, "k1", &["at=0"], b"\n").await.status, 200);
    until!(
        "the end callback at the last notify's url",
        rx.at(&last).len() == 2
    );
    wait_ended(&f, "k1").await;
    until!("nothing is owed", f.owed() == 0);
    assert_eq!(
        rx.at(&last).len(),
        2,
        "the proof of reach and the end, no more"
    );
    for r in 0..rounds - 1 {
        assert!(
            rx.at(&format!("/r{r}")).len() <= 1,
            "the end called an earlier notify /r{r}"
        );
    }
    let row = row(&f, "k1", "").await;
    assert_eq!(row["notify"], json!({ "url": rx.url(&last) }), "{row}");
    assert!(!row.to_string().contains("tok-k1"), "{row}");
}

/// row: K3
#[tokio::test]
async fn a_signal_racing_the_jobs_exit_is_delivered_or_ended_never_404() {
    let f = start().await;
    let (mut delivered, mut ended_seen) = (0, 0);
    for i in 0..40 {
        let id = format!("race{i}");
        start_job(
            &f,
            Via::Rest,
            &id,
            "read l; exit 0",
            json!({ "stdin_open": true }),
        )
        .await;
        let (w, s) = tokio::join!(
            stdin(&f, &id, &["at=0"], b"\n"),
            send_signal(&f, Via::Rest, &id, "SIGTERM")
        );
        // The job exists afterwards, and now a signal is deterministically refused as ended.
        let r = wait_ended(&f, &id).await;
        let killed = r["signal"] == json!(15) && r["code"] == json!(143);
        let exited = r["code"] == json!(0) && r.get("signal").is_none();
        assert!(
            killed || exited,
            "round {i}: ended neither killed by TERM nor by its own exit: {r}"
        );
        // A job that read its line landed the write. A TERM that won killed the job before the line
        // arrived, and a write to a job that is over is `409 stdin_closed` with nothing written.
        if exited {
            assert_eq!(
                w.status,
                200,
                "round {i}: the job read the line: {}",
                text(&w)
            );
        } else if w.status == 409 {
            assert_error_with(&w, 409, "stdin_closed", &[("written", json!(0))]);
        } else {
            assert_eq!(w.status, 200, "round {i}: {}", text(&w));
        }
        match s.status {
            // Delivered to a live process: it was killed, or it had already decided to exit.
            204 => {
                assert!(s.body.is_empty(), "a 204 has no body: {}", text(&s));
                delivered += 1;
            }
            // Refused as ended: the signal reached nothing, so the job cannot have been killed by it.
            409 => {
                assert_error(&s, 409, "job_ended");
                assert!(
                    exited,
                    "round {i}: 409 job_ended, yet the job was killed by the signal: {r}"
                );
                ended_seen += 1;
            }
            other => panic!(
                "round {i}: signal racing the exit answered {other}: {}",
                text(&s)
            ),
        }
        let a = send_signal(&f, Via::Rest, &id, "SIGTERM").await;
        assert_error(&a, 409, "job_ended");
    }
    assert_eq!(delivered + ended_seen, 40);
    eprintln!("signals that lost the race: {ended_seen} of 40");
}

// ---- a terminal's keeper that is not reading ----

/// The pid of the keeper of the only terminal `execd` runs.
fn keeper_of(execd: u32) -> nix::unistd::Pid {
    let pid = std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter_map(|d| d.file_name().to_str()?.parse::<i32>().ok())
        .find(|p| {
            let stat = std::fs::read_to_string(format!("/proc/{p}/stat")).unwrap_or_default();
            let ppid = stat
                .rsplit(')')
                .next()
                .and_then(|r| r.split_whitespace().nth(1));
            let cmd = std::fs::read(format!("/proc/{p}/cmdline")).unwrap_or_default();
            ppid == Some(execd.to_string().as_str()) && cmd.split(|&b| b == 0).any(|a| a == b"keep")
        })
        .expect("the keeper");
    nix::unistd::Pid::from_raw(pid)
}

/// Writes whose clients leave while the keeper is stopped (a stalled disk, here `SIGSTOP`) never leave half a frame
/// on its socket: nothing is typed that no client sent and the terminal lives. A client that stays is told the
/// keeper is not reading.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_terminal_write_whose_client_leaves_never_corrupts_the_input() {
    use nix::sys::signal::{Signal, kill};
    let f = start().await;
    let execd = f.execd.as_ref().unwrap();
    let (out, ready) = (
        execd.dir.path().join("typed"),
        execd.dir.path().join("ready"),
    );
    let script = format!(
        "stty raw -echo; touch {}; exec cat > {}",
        ready.display(),
        out.display()
    );
    start_job(
        &f,
        Via::Rest,
        "t",
        &script,
        json!({ "pty": { "cols": 80, "rows": 24 } }),
    )
    .await;
    let deadline = Instant::now() + T;
    while !ready.exists() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let keeper = keeper_of(execd.child.id());
    kill(keeper, Signal::SIGSTOP).unwrap();
    for (byte, n) in [(b'a', 100_000usize), (b'b', 128 * 1024), (b'c', 1_000)] {
        let body = vec![byte; n];
        let left =
            tokio::time::timeout(Duration::from_secs(1), stdin(&f, "t", &["at=0"], &body)).await;
        assert!(left.is_err(), "a stopped keeper answered a write");
    }
    // A client that stays is answered, not held for as long as the keeper is stopped.
    let stayed = tokio::time::timeout(T, stdin(&f, "t", &["at=0"], b"c")).await;
    kill(keeper, Signal::SIGCONT).unwrap();
    let body = vec![b'd'; 128 * 1024];
    let a = stdin(&f, "t", &["at=100000", "timeout_ms=10000"], &body).await;
    assert_eq!(a.status, 200, "{}", text(&a));
    let want = 100_000 + body.len();
    let deadline = Instant::now() + T;
    while std::fs::metadata(&out).unwrap().len() < want as u64 {
        assert!(Instant::now() < deadline, "the input never all arrived");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let typed = std::fs::read(&out).unwrap();
    let stray = typed
        .iter()
        .filter(|b| !matches!(b, b'a' | b'b' | b'c' | b'd'))
        .count();
    assert_eq!((typed.len(), stray), (want, 0), "framing was typed");
    let a = stayed.expect("a write to a stopped keeper was held");
    assert_error_with(&a, 503, "terminal_stalled", &[("written", json!(0))]);
    assert_eq!(a.header("Retry-After"), Some("1"));
}
