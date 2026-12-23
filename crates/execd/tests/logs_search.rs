//! Search in the logs (`query`, `context`, the time budget of an answer), through `GET /v1/logs` on the real
//! binary. The decisions are `execd_jobs::logs` (LG22 to LG25); what a query means is `crates/logs-query`.
//! `logs.budget` (ms) is the time an answer reads: `0` ends every answer as early as one may.
//!
//! ```sh
//! cargo test -p beyond-execd --test logs_search
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::Execd;
use support::http::post;
use support::points::Points;
use support::rest::{Rest, assert_error, assert_error_with};

struct Fx {
    execd: Execd,
    rest: Rest,
    addr: SocketAddr,
    points: Points,
}

fn rig() -> Fx {
    let points = Points::new();
    points.set("logs.budget", 600_000);
    let execd = Execd::start(&[], &[points.env()]);
    let addr = SocketAddr::V4(execd.addr);
    Fx {
        rest: Rest::new(addr, None),
        execd,
        addr,
        points,
    }
}

impl Fx {
    async fn start(&self, name: &str, script: &str) {
        let r = post(
            self.addr,
            &[],
            &json!({ "command": "sh", "args": ["-c", script],
                     "job": { "op": "start", "scope": "s", "id": format!("log-{name}"), "name": name, "hold": false } }),
        )
        .await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    }

    async fn ended(&self, names: &[&str]) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let r = post(
                self.addr,
                &[],
                &json!({ "command": "true", "job": { "op": "list", "scope": "s" } }),
            )
            .await;
            let rows = r.json()["jobs"].as_array().cloned().unwrap_or_default();
            if names.iter().all(|n| {
                rows.iter()
                    .any(|j| j["id"] == format!("log-{n}") && j["state"] == "ended")
            }) {
                return;
            }
            assert!(Instant::now() < deadline, "{names:?} did not end");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn get(&self, params: &[(&str, &str)]) -> Value {
        let r = self.rest.call("GET", &url(params), &[], b"").await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        r.json()
    }

    /// Every entry of `params`, read on from each answer's cursor until `more` is false, and how many answers
    /// that took. `budget`: the time each may read.
    async fn all(&self, params: &[(&str, &str)], budget: u64) -> (Vec<Value>, usize) {
        self.points.set("logs.budget", budget);
        let (mut all, mut cursor, mut answers) = (Vec::new(), String::new(), 0);
        loop {
            let mut p = params.to_vec();
            if !cursor.is_empty() {
                p.push(("cursor", &cursor));
            }
            let d = self.get(&p).await;
            answers += 1;
            all.extend(entries(&d));
            if d["more"] != true {
                break;
            }
            let next = d["cursor"].as_str().unwrap().to_owned();
            assert_ne!(next, cursor, "an answer that got nowhere");
            cursor = next;
            assert!(answers < 20_000, "reading on does not end");
        }
        self.points.set("logs.budget", 600_000);
        (all, answers)
    }
}

fn url(params: &[(&str, &str)]) -> String {
    let encode = |v: &str| -> String {
        v.bytes()
            .map(|b| {
                if b.is_ascii_alphanumeric() {
                    char::from(b).to_string()
                } else {
                    format!("%{b:02X}")
                }
            })
            .collect()
    };
    let q: Vec<String> = std::iter::once("scope=s".to_owned())
        .chain(params.iter().map(|(k, v)| format!("{k}={}", encode(v))))
        .collect();
    format!("/v1/logs?{}", q.join("&"))
}

fn entries(d: &Value) -> Vec<Value> {
    d["entries"].as_array().unwrap().clone()
}

fn lines(entries: &[Value]) -> Vec<&Value> {
    entries.iter().filter(|e| e["type"] == "line").collect()
}

fn texts(entries: &[Value]) -> Vec<String> {
    lines(entries)
        .iter()
        .map(|l| l["line"].as_str().unwrap().to_owned())
        .collect()
}

/// The lines of each `(job, stream)`, in the order given.
fn by_stream(entries: &[Value]) -> BTreeMap<(String, String), Vec<(String, bool)>> {
    let mut m: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for l in lines(entries) {
        m.entry((l["job"].to_string(), l["stream"].to_string()))
            .or_default()
            .push((l["line"].as_str().unwrap().to_owned(), l["match"] == true));
    }
    m
}

/// `n` JSON lines: every 7th an error with status 503, every 11th a warning, every 5th on stderr.
fn json_lines(name: &str, n: u64) -> String {
    format!(
        r#"awk 'BEGIN{{for(i=1;i<={n};i++){{l="info";s=200;if(i%11==0)l="warn";if(i%7==0){{l="error";s=503}};
 line=sprintf("{{\"level\":\"%s\",\"status\":%d,\"msg\":\"{name}-%d\",\"pad\":\"%0100d\"}}",l,s,i,0);
 if(i%5==0){{print line > "/dev/stderr";fflush("/dev/stderr")}}else{{print line;fflush()}}}}}}'"#
    )
}

/// A query filters lines only, with the rules' meaning; a JSON line says its level and message.
#[tokio::test]
async fn a_query_filters_lines_and_leaves_the_events() {
    let fx = rig();
    fx.start("api", &json_lines("api", 100)).await;
    fx.start("web", "echo 'plain ERROR boom'; echo quiet; exit 3")
        .await;
    fx.ended(&["api", "web"]).await;
    let d = fx.get(&[("query", "level:>=warn status:>=500")]).await;
    let got = entries(&d);
    assert_eq!(lines(&got).len(), 14, "{d}");
    for l in lines(&got) {
        assert_eq!(l["level"], "error");
        assert!(l["message"].as_str().unwrap().starts_with("api-"));
        assert!(l.get("match").is_none());
    }
    let kinds = |k: &str| got.iter().filter(|e| e["type"] == k).count();
    assert_eq!((kinds("started"), kinds("exited")), (2, 2), "{d}");
    let plain = fx.get(&[("query", "error boom")]).await;
    let got = entries(&plain);
    assert_eq!(texts(&got), ["plain ERROR boom"]);
    assert!(lines(&got)[0].get("level").is_none());
    // A form's `+` is a space.
    let r = fx
        .rest
        .call("GET", "/v1/logs?scope=s&query=error+boom", &[], b"")
        .await;
    assert_eq!(texts(&entries(&r.json())), ["plain ERROR boom"]);
}

#[tokio::test]
async fn a_query_that_is_wrong_is_refused_where_it_is_wrong() {
    let fx = rig();
    fx.start("web", "echo a; echo b").await;
    fx.ended(&["web"]).await;
    let r = fx
        .rest
        .call("GET", &url(&[("query", "name:[1 TO 2")]), &[], b"")
        .await;
    assert_error_with(&r, 400, "invalid_query", &[("at", json!(12))]);
    assert!(
        r.json()["error"].to_string().contains("at character "),
        "{}",
        r.json()
    );
    // Refused with no position to name: too long.
    let long = "a".repeat(600);
    for (p, code) in [
        (("context", "51"), "invalid_request"),
        (("contains", "a"), "invalid_request"),
        (("query", long.as_str()), "invalid_query"),
    ] {
        let r = fx.rest.call("GET", &url(&[p]), &[], b"").await;
        assert_error(&r, 400, code);
    }
    // The op's old filters are refused, never ignored: ignored, they would give every line.
    for job in [
        json!({ "op": "logs", "scope": "s", "match": "a" }),
        json!({ "op": "logs", "scope": "s", "where": { "a": "b" } }),
    ] {
        let r = post(fx.addr, &[], &json!({ "command": "true", "job": job })).await;
        assert_eq!(r.status, 400, "{}", String::from_utf8_lossy(&r.body));
    }
    let cursor = fx.get(&[("query", "a"), ("limit", "1")]).await["cursor"]
        .as_str()
        .unwrap()
        .to_owned();
    for other in [
        vec![("query", "b")],
        vec![],
        vec![("query", "a"), ("context", "1")],
    ] {
        let mut p = other;
        p.push(("cursor", &cursor));
        let r = fx.rest.call("GET", &url(&p), &[], b"").await;
        assert_error(&r, 400, "cursor_query_mismatch");
    }
}

/// LG22, LG23: an answer out of time says `more` and gives a cursor past the one it was given; reading on ends,
/// and every answer together gives what one read with no limit on time gives. More runs than a cursor keeps hints
/// for, some overlapping.
#[tokio::test]
async fn reading_on_past_the_time_budget_gives_the_full_result() {
    let fx = rig();
    fx.start("api", &json_lines("api", 6000)).await;
    fx.start("db", &json_lines("db", 6000)).await;
    // Stdout alone.
    fx.start(
        "solo",
        &json_lines("solo", 4000).replace("if(i%5==0)", "if(0)"),
    )
    .await;
    fx.ended(&["api", "db", "solo"]).await;
    let small: Vec<String> = (0..20).map(|i| format!("j{i}")).collect();
    for n in &small {
        fx.start(n, &json_lines(n, 40)).await;
    }
    fx.ended(&small.iter().map(String::as_str).collect::<Vec<_>>())
        .await;
    for query in [
        "level:error",
        "\"no such text\"",
        "status:>=500 db-7",
        "job:solo level:error",
    ] {
        let p = [("query", query), ("limit", "10000")];
        let (full, one) = fx.all(&p, 600_000).await;
        assert_eq!(one, 1, "{query}");
        let (paged, answers) = fx.all(&p, 0).await;
        assert!(answers > 5, "{query}: {answers} answers");
        // Every entry once, and each run's stream in its own order. A line of one stream that execd read in two
        // pieces with the other stream's output between them comes when it ends (GUIDE.md), so where it sits
        // among the other stream's lines depends on where a read began.
        assert_eq!(once(&paged), once(&full), "{query}");
        assert_eq!(by_stream(&paged), by_stream(&full), "{query}");
        if query.starts_with("job:solo") {
            assert_eq!(paged, full, "one stream has one order");
        }
    }
}

/// The entries in an order of their own, to compare what was given whatever order it came in.
fn once(entries: &[Value]) -> Vec<String> {
    let mut all: Vec<String> = entries.iter().map(Value::to_string).collect();
    all.sort_unstable();
    all
}

/// A long poll of a search gets past a backlog with no match in it: it never gives back the cursor it was sent
/// while there is more.
#[tokio::test]
async fn a_long_poll_of_a_search_gets_past_the_backlog() {
    let fx = rig();
    fx.start("api", &format!("{}; echo needle", json_lines("api", 8000)))
        .await;
    fx.ended(&["api"]).await;
    // `limit`: oldest first. With neither it is the newest 100 matches, which go back with `before`.
    let p = [("query", "needle"), ("limit", "10000"), ("follow_ms", "1")];
    let (all, answers) = fx.all(&p, 0).await;
    assert_eq!(texts(&all), ["needle"]);
    assert!(answers > 3, "{answers}");
}

/// `n` lines, those divisible by 37 or 41 a match, every 5th on stderr.
fn sparse(name: &str) -> String {
    format!(
        r#"awk 'BEGIN{{for(i=1;i<=600;i++){{line=sprintf("{name}-%d %0400d",i,0); if(i%37==0||i%41==0)line=line " ERR";
 if(i%5==0){{print line > "/dev/stderr";fflush("/dev/stderr")}}else{{print line;fflush()}}}}}}'"#
    )
}

/// What `context: n` must give of `all`: of each run's stream, the lines within `n` of one of `matches`.
fn near(
    all: &[Value],
    matches: &[String],
    n: usize,
) -> BTreeMap<(String, String), Vec<(String, bool)>> {
    let mut want = BTreeMap::new();
    for (k, v) in by_stream(all) {
        let hit: Vec<usize> = (0..v.len())
            .filter(|&i| matches.contains(&v[i].0))
            .collect();
        let got: Vec<(String, bool)> = (0..v.len())
            .filter(|&i| hit.iter().any(|&j| i.abs_diff(j) <= n))
            .map(|i| (v[i].0.clone(), v[i].0.ends_with("ERR")))
            .collect();
        if !got.is_empty() {
            want.insert(k, got);
        }
    }
    want
}

/// LG24: the lines around each match, of its own run and stream, windows merged, each once, however the answer
/// is cut: by nothing, by `limit`, by time.
#[tokio::test]
async fn context_gives_each_line_near_a_match_once_however_the_read_is_cut() {
    let fx = rig();
    fx.start("web", &sparse("web")).await;
    fx.start("db", &sparse("db")).await;
    fx.ended(&["web", "db"]).await;
    let (all, _) = fx.all(&[("limit", "10000")], 600_000).await;
    let matches: Vec<String> = texts(&all)
        .into_iter()
        .filter(|t| t.ends_with("ERR"))
        .collect();
    for n in [1usize, 3, 50] {
        let context = n.to_string();
        let want = near(&all, &matches, n);
        for (limit, budget) in [
            ("10000", 600_000),
            ("1", 600_000),
            ("7", 600_000),
            ("10000", 0),
            ("5", 0),
        ] {
            let (got, _) = fx
                .all(
                    &[("query", "ERR"), ("context", &context), ("limit", limit)],
                    budget,
                )
                .await;
            assert_eq!(
                by_stream(&got),
                want,
                "context {n}, limit {limit}, budget {budget}"
            );
        }
    }
}

/// A tail with context is the newest matches and the lines around them.
#[tokio::test]
async fn a_tail_counts_matches_and_brings_their_context() {
    let fx = rig();
    fx.start("web", &sparse("web")).await;
    fx.ended(&["web"]).await;
    fx.start("db", &sparse("db")).await;
    fx.ended(&["db"]).await;
    let (all, _) = fx.all(&[("limit", "10000")], 600_000).await;
    let matches: Vec<String> = texts(&all)
        .into_iter()
        .filter(|t| t.ends_with("ERR"))
        .collect();
    for (tail, n) in [(1usize, 2usize), (4, 3), (30, 5), (1000, 2)] {
        let d = fx
            .get(&[
                ("query", "ERR"),
                ("context", &n.to_string()),
                ("tail", &tail.to_string()),
            ])
            .await;
        let newest = &matches[matches.len().saturating_sub(tail)..];
        assert_eq!(
            by_stream(&entries(&d)),
            near(&all, newest, n),
            "tail {tail} context {n}"
        );
    }
}

/// The cursor of a tail of a running job: what comes next brings the lines before its match, none of them twice.
#[tokio::test]
async fn a_tails_cursor_keeps_the_context_of_what_comes_next() {
    let fx = rig();
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    let script = format!(
        "echo m-ERR; for i in 1 2 3 4 5; do echo x$i; done; echo n-ERR; for i in 1 2 3 4 5; do echo y$i; done; \
         while [ ! -e {} ]; do sleep 0.02; done; echo p-ERR",
        go.display()
    );
    fx.start("web", &script).await;
    let p = [("query", "ERR"), ("context", "2"), ("tail", "1")];
    let deadline = Instant::now() + Duration::from_secs(30);
    let first = loop {
        let d = fx.get(&p).await;
        if texts(&entries(&d)).last().is_some_and(|l| l == "y2") {
            break d;
        }
        assert!(Instant::now() < deadline, "{d}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(texts(&entries(&first)), ["x4", "x5", "n-ERR", "y1", "y2"]);
    std::fs::write(&go, "").unwrap();
    fx.ended(&["web"]).await;
    let cursor = first["cursor"].as_str().unwrap();
    let next = fx
        .get(&[("query", "ERR"), ("context", "2"), ("cursor", cursor)])
        .await;
    assert_eq!(texts(&entries(&next)), ["y4", "y5", "p-ERR"], "{next}");
}

/// LG25: the lines held before a match are bounded in bytes, and a window the bound shortened says so.
#[tokio::test]
async fn context_says_when_its_bytes_cut_a_window() {
    let fx = rig();
    fx.start(
        "web",
        "y=$(head -c 60000 /dev/zero | tr '\\0' y); for i in 1 2 3 4 5 6 7 8; do echo \"$i $y\"; done; echo ERR; \
         echo a; echo ERR",
    )
    .await;
    fx.ended(&["web"]).await;
    let d = fx.get(&[("query", "ERR"), ("context", "8")]).await;
    let got = entries(&d);
    let lines = lines(&got);
    assert_eq!(lines.len(), 4 + 3, "{}", texts(&got).len());
    let cut: Vec<bool> = lines.iter().map(|l| l["context_cut"] == true).collect();
    assert_eq!(cut, [false, false, false, false, true, false, false]);
}

/// A tail out of time answers what it found, `more` and `before`, and never a line with a hole after it.
#[tokio::test]
async fn a_tail_out_of_time_says_where_it_got_to() {
    let fx = rig();
    fx.start(
        "api",
        // The last line comes well after the flood: the two pipes are read in no order between them.
        &format!(
            "echo needle; {}; sleep 0.2; echo needle",
            json_lines("api", 8000)
        ),
    )
    .await;
    fx.ended(&["api"]).await;
    fx.points.set("logs.budget", 0);
    let d = fx.get(&[("query", "needle"), ("tail", "5")]).await;
    assert_eq!(d["more"], true, "{d}");
    assert!(d["before"].is_string(), "{d}");
    assert_eq!(
        texts(&entries(&d)),
        ["needle"],
        "only the newest was reached"
    );
    let next = fx
        .get(&[
            ("query", "needle"),
            ("cursor", d["cursor"].as_str().unwrap()),
        ])
        .await;
    assert!(texts(&entries(&next)).is_empty(), "{next}");
    drop(fx.execd);
}

/// A job that wrote more and ended after an answer read it to where it then ended is not left out of that
/// answer's cursor, though the answer gave later entries of others: the next answer gives the rest.
#[tokio::test]
async fn a_job_that_ends_behind_an_answers_mark_is_read_to_its_end() {
    let fx = rig();
    let gates = tempfile::tempdir().unwrap();
    let gate = |name: &str| gates.path().join(name);
    let wait = |name: &str| {
        format!(
            "while [ ! -e {} ]; do sleep 0.01; done",
            gate(name).display()
        )
    };
    fx.start(
        "a",
        &format!("echo needle a1; {}; echo needle a2", wait("a")),
    )
    .await;
    let params = [("query", "needle"), ("limit", "100")];
    let deadline = Instant::now() + Duration::from_secs(60);
    while texts(&entries(&fx.get(&params).await)) != ["needle a1"] {
        assert!(Instant::now() < deadline, "a1 was not written");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    fx.start("b", &format!("{}; echo needle b1", wait("b")))
        .await;

    let before = fx.points.count("logs.chunk");
    fx.points.hold("logs.chunk");
    let rest = Rest::new(fx.addr, None);
    let path = url(&params);
    let first = tokio::spawn(async move { rest.call("GET", &path, &[], b"").await.json() });
    // `a` is read to where it is, found to have no more for now, and `b` is about to be read.
    for read in 1..3 {
        fx.points.reached("logs.chunk", before + read).await;
        fx.points.step("logs.chunk");
    }
    fx.points.reached("logs.chunk", before + 3).await;
    std::fs::write(gate("a"), "").unwrap();
    fx.ended(&["a"]).await;
    std::fs::write(gate("b"), "").unwrap();
    fx.ended(&["b"]).await;
    fx.points.release("logs.chunk");
    let first: Value = first.await.unwrap();

    let cursor = first["cursor"].as_str().unwrap().to_owned();
    let next = fx
        .get(&[("query", "needle"), ("limit", "100"), ("cursor", &cursor)])
        .await;
    let mut all = entries(&first);
    all.extend(entries(&next));
    assert_eq!(
        texts(&all),
        ["needle a1", "needle b1", "needle a2"],
        "{first} then {next}"
    );
    let ended = all.iter().filter(|e| e["type"] == "exited").count();
    assert_eq!(ended, 2, "{first} then {next}");
}

/// Send `GET path` and keep the connection: dropping it is the caller leaving.
async fn leave_later(addr: SocketAddr, path: &str) -> tokio::net::TcpStream {
    use tokio::io::AsyncWriteExt as _;
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: t\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    s
}

/// Searches run one at a time: while one reads, another does not, and is told plainly when it cannot be served.
/// Reads that are not searches, and the health check, do not wait.
#[tokio::test]
async fn a_second_search_waits_its_turn_and_is_told_when_it_cannot_be_served() {
    let fx = rig();
    fx.start("web", "echo needle").await;
    fx.ended(&["web"]).await;
    fx.points.hold("logs.chunk");
    let rest = Rest::new(fx.addr, None);
    let first = tokio::spawn(async move {
        rest.call("GET", &url(&[("query", "needle")]), &[], b"")
            .await
            .json()
    });
    fx.points.reached("logs.chunk", 1).await;
    fx.points.set("logs.wait", 100);
    let r = fx
        .rest
        .call("GET", &url(&[("query", "needle")]), &[], b"")
        .await;
    assert_error(&r, 503, "search_busy");
    assert_eq!(fx.points.count("logs.chunk"), 1, "it read without the turn");
    assert_eq!(texts(&entries(&fx.get(&[]).await)), ["needle"]);
    assert_eq!(fx.rest.call("GET", "/healthz", &[], b"").await.status, 200);
    // One that waits long enough is served when the first ends.
    fx.points.set("logs.wait", 60_000);
    let rest = Rest::new(fx.addr, None);
    let second = tokio::spawn(async move {
        rest.call("GET", &url(&[("query", "needle")]), &[], b"")
            .await
            .json()
    });
    fx.points.release("logs.chunk");
    for d in [first.await.unwrap(), second.await.unwrap()] {
        assert_eq!(texts(&entries(&d)), ["needle"], "{d}");
    }
}

/// A search stops when its caller leaves, having written nothing: the next one gets the turn.
#[tokio::test]
async fn a_search_stops_when_its_caller_leaves() {
    let fx = rig();
    fx.start("web", "echo needle").await;
    fx.ended(&["web"]).await;
    fx.points.hold("logs.chunk");
    let caller = leave_later(fx.addr, &url(&[("query", "needle")])).await;
    fx.points.reached("logs.chunk", 1).await;
    // The first stays held where it is: nothing but its caller leaving can free the turn.
    fx.points.pass_new("logs.chunk");
    drop(caller);
    fx.points.set("logs.wait", 20_000);
    assert_eq!(
        texts(&entries(&fx.get(&[("query", "needle")]).await)),
        ["needle"]
    );
}

impl Fx {
    /// Every entry of the newest matches of `params` and of each page before them, and the pages: each page is
    /// read to its end where it was cut short.
    async fn back(&self, params: &[(&str, &str)], budget: u64) -> Vec<Vec<Value>> {
        self.points.set("logs.budget", budget);
        let (mut pages, mut before) = (Vec::new(), None::<String>);
        loop {
            let mut p = params.to_vec();
            if let Some(b) = &before {
                p.push(("before", b));
            }
            let d = self.get(&p).await;
            pages.push(entries(&d));
            assert!(pages.len() < 20_000, "going back does not end");
            let next = d["before"].as_str().map(str::to_owned);
            if next.is_none() {
                break;
            }
            assert_ne!(next, before, "a page that got nowhere");
            before = next;
        }
        self.points.set("logs.budget", 600_000);
        pages
    }
}

/// What tells one line from another.
fn ids(entries: &[Value]) -> Vec<String> {
    let mut ids: Vec<String> = lines(entries)
        .iter()
        .map(|l| format!("{} {} {}", l["job"], l["stream"], l["offset"]))
        .collect();
    ids.sort_unstable();
    ids
}

/// A search scrolls back with `before`, out of time or not: every match once, and none skipped.
#[tokio::test]
async fn a_search_goes_back_to_every_match_once() {
    let fx = rig();
    fx.start("web", &sparse("web")).await;
    fx.start("db", &sparse("db")).await;
    fx.ended(&["web", "db"]).await;
    let (all, _) = fx
        .all(&[("query", "ERR"), ("limit", "10000")], 600_000)
        .await;
    for (tail, budget) in [("1", 600_000), ("7", 600_000), ("7", 0), ("10000", 0)] {
        let pages = fx.back(&[("query", "ERR"), ("tail", tail)], budget).await;
        let got: Vec<Value> = pages.concat();
        assert_eq!(ids(&got), ids(&all), "tail {tail}, budget {budget}");
    }
}

/// LG33, `mut_page_drops_context`: a page back with context is exactly the lines within 8 of its own matches,
/// those that lie in a newer page too. So a line comes in two pages only when a match of each reaches it.
#[tokio::test]
async fn pages_back_give_each_match_all_its_context() {
    let fx = rig();
    fx.start("web", &sparse("web")).await;
    fx.start("db", &sparse("db")).await;
    fx.ended(&["web", "db"]).await;
    let (all, _) = fx.all(&[("limit", "10000")], 600_000).await;
    let matches: Vec<String> = texts(&all)
        .into_iter()
        .filter(|t| t.ends_with("ERR"))
        .collect();
    let lines_of = |v: BTreeMap<(String, String), Vec<(String, bool)>>| {
        v.into_iter()
            .map(|(k, v)| (k, v.into_iter().map(|l| l.0).collect::<Vec<_>>()))
            .collect::<BTreeMap<_, _>>()
    };
    for tail in [1usize, 3, 50] {
        let n = tail.to_string();
        let pages = fx
            .back(&[("query", "ERR"), ("context", "8"), ("tail", &n)], 600_000)
            .await;
        // Newest first: each page's matches are the next `tail` older ones.
        let newest_first: Vec<&[String]> = matches.rchunks(tail).collect();
        assert_eq!(pages.len(), newest_first.len(), "tail {tail}");
        for (page, own) in pages.iter().zip(newest_first) {
            assert_eq!(
                lines_of(by_stream(page)),
                lines_of(near(&all, own, 8)),
                "tail {tail}"
            );
        }
    }
}

/// A range holds for a search and its context: no line outside it, going back through it too.
#[tokio::test]
async fn a_search_in_a_range_stays_in_it() {
    let fx = rig();
    fx.start(
        "web",
        "echo a-ERR; sleep 0.3; echo b; echo c-ERR; echo d; sleep 0.3; echo e-ERR",
    )
    .await;
    fx.ended(&["web"]).await;
    let (all, _) = fx.all(&[("limit", "100")], 600_000).await;
    let t = |line: &str| {
        lines(&all).iter().find(|l| l["line"] == line).unwrap()["t"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let (since, until) = (t("b"), t("e-ERR"));
    let p = [
        ("query", "ERR"),
        ("context", "5"),
        ("since", since.as_str()),
        ("until", until.as_str()),
    ];
    for extra in [("limit", "100"), ("tail", "1")] {
        let mut p = p.to_vec();
        p.push(extra);
        let got = fx.get(&p).await;
        assert_eq!(texts(&entries(&got)), ["b", "c-ERR", "d"], "{got}");
    }
}

/// P11 with `context`: however many finished runs are part read, the cursor stays under 2,048 characters, and
/// what is read on from it is still every line near a match, once.
#[tokio::test]
async fn a_cursor_with_context_stays_small_over_many_finished_runs() {
    let fx = rig();
    let names: Vec<String> = (0..24).map(|i| format!("{i:060}")).collect();
    let script = "for i in $(seq 1 60); do if [ $((i%7)) = 0 ]; then echo \"$i ERR\"; else echo $i; fi; \
                  sleep 0.01; done";
    for n in &names {
        fx.start(n, script).await;
    }
    fx.ended(&names.iter().map(String::as_str).collect::<Vec<_>>())
        .await;
    let p = [("query", "ERR"), ("context", "3")];
    let (full, _) = fx.all(&[p[0], p[1], ("limit", "10000")], 600_000).await;
    let (mut got, mut cursor) = (Vec::new(), String::new());
    loop {
        let mut q = vec![p[0], p[1], ("limit", "97")];
        if !cursor.is_empty() {
            q.push(("cursor", &cursor));
        }
        let d = fx.get(&q).await;
        got.extend(entries(&d));
        let next = d["cursor"].as_str().unwrap().to_owned();
        assert!(next.len() < 2048, "{} characters", next.len());
        if d["more"] != true {
            break;
        }
        cursor = next;
    }
    assert_eq!(once(&got), once(&full));
}

/// A search ends its answer at its budget once its cursor is later, however much it has not read, so a search
/// that waits is served then and not after the whole of the first. (That one which cannot end yet lets others
/// read between its reads is a unit test, `jobs::logs::tests`.)
#[tokio::test]
async fn a_search_over_a_big_run_ends_its_answer_at_its_budget() {
    let fx = rig();
    // 8 MB, a match every hundred lines.
    fx.start(
        "big",
        "awk 'BEGIN{for(i=0;i<80000;i++) printf \"%s %092d\\n\", (i%100==1)?\"needle\":\"hay   \", i}'",
    )
    .await;
    fx.ended(&["big"]).await;
    fx.points.set("logs.budget", 0);
    let d = fx.get(&[("query", "needle"), ("limit", "10000")]).await;
    assert_eq!(d["more"], true, "{d}");
    assert!(lines(&entries(&d)).len() < 100, "it read the whole of it");
    let next = fx
        .get(&[
            ("query", "needle"),
            ("limit", "10000"),
            ("cursor", d["cursor"].as_str().unwrap()),
        ])
        .await;
    assert_ne!(next["cursor"], d["cursor"]);
}

/// A JSON line of about 100 KB: `status` and `word` lie past the first 64 KiB, `needle-across` across it.
fn long_json() -> &'static str {
    "pad() { head -c $1 /dev/zero | tr '\\0' x; }; \
     printf '{\"level\":\"error\",\"a\":\"%sneedle-across%s\",\"word\":\"past\",\"status\":503,\"msg\":\"boom\"}\\n' \
       \"$(pad 65510)\" \"$(pad 35000)\"; echo '{\"level\":\"info\",\"status\":200}'"
}

fn joined(entries: &[Value]) -> String {
    texts(entries).concat()
}

/// A line over 64 KiB matches or not as a whole, and every part of it is given or none: a field, a word across
/// the boundary, `NOT`, and its level and message.
#[tokio::test]
async fn a_long_line_is_searched_whole() {
    let fx = rig();
    fx.start("api", long_json()).await;
    fx.ended(&["api"]).await;
    let whole = entries(&fx.get(&[("limit", "1000")]).await);
    let line = texts(&whole)[..2].concat();
    assert!(
        line.len() > 100_000 && line.contains("needle-across"),
        "{}",
        line.len()
    );
    for q in [
        "status:>=500",
        "needle-across",
        "word:past",
        "level:error boom",
        "NOT status:200",
    ] {
        let d = fx.get(&[("query", q)]).await;
        let got = entries(&d);
        assert_eq!(joined(&got), line, "{q}");
        let got = lines(&got);
        assert_eq!(got[0]["level"], "error", "{q}");
        assert_eq!(got[1]["level"], "error", "{q}");
        assert_eq!(got[0]["message"], "boom", "{q}");
    }
    for q in ["NOT status:>=500", "NOT needle-across"] {
        let d = fx.get(&[("query", q)]).await;
        assert_eq!(
            texts(&entries(&d)),
            [r#"{"level":"info","status":200}"#],
            "{q}"
        );
    }
}

/// A character across the 64 KiB boundary comes back as it was written.
#[tokio::test]
async fn a_long_line_keeps_its_characters() {
    let fx = rig();
    fx.start(
        "web",
        "c=$(printf '\\342\\202\\254'); s=$c$c$c$c$c$c$c$c$c$c; s=$s$s$s$s$s$s$s$s$s$s; \
         i=0; while [ $i -lt 300 ]; do printf %s \"$s\"; i=$((i+1)); done; echo",
    )
    .await;
    fx.ended(&["web"]).await;
    let d = fx.get(&[("limit", "1000")]).await;
    assert_eq!(joined(&entries(&d)), "\u{20ac}".repeat(30_000));
}

/// A tail, the pages before it, `context` and a resume from inside a long line give what a full read does.
#[tokio::test]
async fn a_long_lines_parts_come_the_same_however_the_read_is_cut() {
    let fx = rig();
    let script = format!("echo before; {}; echo after", long_json());
    fx.start("api", &script).await;
    fx.ended(&["api"]).await;
    for p in [
        vec![("query", "status:>=500")],
        vec![("query", "status:>=500"), ("context", "1")],
        vec![("query", "NOT needle-across"), ("context", "1")],
        vec![],
    ] {
        let mut full = p.clone();
        full.push(("limit", "1000"));
        let (full, _) = fx.all(&full, 600_000).await;
        let mut cut = p.clone();
        cut.push(("limit", "1"));
        for budget in [600_000, 0] {
            let (got, _) = fx.all(&cut, budget).await;
            assert_eq!(once(&got), once(&full), "{p:?} limit 1, budget {budget}");
        }
        for tail in ["1", "2", "3"] {
            let mut p = p.clone();
            p.push(("tail", tail));
            let mut got = ids(&fx.back(&p, 600_000).await.concat());
            got.dedup();
            assert_eq!(got, ids(&full), "{p:?}");
        }
    }
}

/// A search gives no part of a long line that may still grow, and all of it once it has ended.
#[tokio::test]
async fn a_search_waits_for_a_long_line_to_end() {
    let fx = rig();
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    let script = format!(
        "head -c 100000 /dev/zero | tr '\\0' x; echo aside >&2; while [ ! -e {} ]; do sleep 0.02; done; \
         echo ' needle'",
        go.display()
    );
    fx.start("web", &script).await;
    let p = [("query", "needle OR aside")];
    let deadline = Instant::now() + Duration::from_secs(30);
    let first = loop {
        let d = fx.get(&p).await;
        if texts(&entries(&d)) == ["aside"] {
            break d;
        }
        assert!(lines(&entries(&d)).is_empty(), "{d}");
        assert!(Instant::now() < deadline, "{d}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    std::fs::write(&go, "").unwrap();
    fx.ended(&["web"]).await;
    let cursor = first["cursor"].as_str().unwrap();
    let next = fx.get(&[p[0], ("cursor", cursor)]).await;
    let got = joined(&entries(&next));
    assert_eq!(got.len(), 100_007);
    assert!(got.ends_with("x needle"));
}

/// What one answer says it left out.
fn left_out(d: &Value) -> u64 {
    d.get("skipped_long_lines").map_or(0, |n| {
        let n = n.as_u64().unwrap();
        assert!(n > 0, "absent when none: {d}");
        n
    })
}

/// A line over 1 MiB is not searched: a search leaves it out and says how many it left out, each once however the
/// read is cut: one answer, a line at a time, a budget that is always spent, a tail and the pages before it, with
/// context, and followed. A read with no query gives every line.
#[tokio::test]
async fn a_search_counts_each_line_too_long_to_search_once() {
    let fx = rig();
    let huge = |n: u32| format!("head -c {n} /dev/zero | tr '\\0' x; echo");
    fx.start(
        "a",
        &format!(
            "echo needle-1; {}; echo hay; echo needle-2; {}; echo needle-3; echo hay",
            huge(1_100_000),
            huge(1_200_000)
        ),
    )
    .await;
    fx.ended(&["a"]).await;
    // A run with nothing to find: its long line is left out all the same.
    fx.start("b", &format!("{}; echo hay", huge(1_100_000)))
        .await;
    fx.ended(&["b"]).await;
    const NEEDLES: [&str; 3] = ["needle-1", "needle-2", "needle-3"];
    let found = |all: &[Value]| {
        let mut texts = texts(all);
        texts.retain(|t| t.starts_with("needle"));
        texts.sort_unstable();
        texts
    };
    let small = |all: &[Value]| assert!(texts(all).iter().all(|t| t.len() < 100));

    let one = fx.get(&[("query", "needle")]).await;
    assert_eq!(left_out(&one), 3, "{one}");
    assert_eq!(found(&entries(&one)), NEEDLES);
    small(&entries(&one));

    // Read on from each cursor until there is no more.
    for (params, budget) in [
        (vec![("query", "needle"), ("limit", "1")], 600_000),
        (vec![("query", "needle"), ("limit", "10000")], 0),
        (
            vec![("query", "needle"), ("context", "2"), ("limit", "1")],
            600_000,
        ),
    ] {
        fx.points.set("logs.budget", budget);
        let (mut got, mut cursor, mut left) = (Vec::new(), String::new(), 0);
        for answer in 0.. {
            assert!(answer < 1000, "reading on does not end: {params:?}");
            let mut p = params.clone();
            if !cursor.is_empty() {
                p.push(("cursor", &cursor));
            }
            let d = fx.get(&p).await;
            left += left_out(&d);
            got.extend(entries(&d));
            if d["more"] != true {
                break;
            }
            cursor = d["cursor"].as_str().unwrap().to_owned();
        }
        fx.points.set("logs.budget", 600_000);
        assert_eq!(left, 3, "{params:?}");
        assert_eq!(found(&got), NEEDLES, "{params:?}");
        small(&got);
    }

    // The newest matches, then the pages before them.
    for tail in ["1", "2", "3", "10"] {
        let mut d = fx.get(&[("query", "needle"), ("tail", tail)]).await;
        let (mut got, mut left) = (entries(&d), left_out(&d));
        while let Some(before) = d["before"].as_str().map(str::to_owned) {
            d = fx
                .get(&[("query", "needle"), ("tail", tail), ("before", &before)])
                .await;
            got.extend(entries(&d));
            left += left_out(&d);
        }
        assert_eq!(left, 3, "tail {tail}");
        assert_eq!(found(&got), NEEDLES, "tail {tail}");
        small(&got);
    }

    // A follow says it on its cursor frames.
    let mut stream = fx
        .rest
        .open(
            "GET",
            &url(&[("query", "needle"), ("follow", "true")]),
            &[],
            b"",
        )
        .await;
    let (mut left, mut lines) = (0, 0);
    while left < 3 || lines < 3 {
        let frame = stream
            .next(Duration::from_secs(30))
            .await
            .expect("the follow says what it left out");
        if frame.get("cursor").is_some() {
            left += left_out(&frame);
        } else if frame["type"] == "line" {
            lines += 1;
        }
    }
    assert_eq!(left, 3);

    let (all, _) = fx.all(&[("limit", "10000")], 600_000).await;
    let x: usize = texts(&all)
        .iter()
        .filter(|t| t.starts_with('x'))
        .map(String::len)
        .sum();
    assert_eq!(x, 3_400_000);
    let plain = fx.get(&[("limit", "10000")]).await;
    assert!(plain.get("skipped_long_lines").is_none());
}

/// Pieces of 4 KiB, as many reads of many runs at once make them, give what whole pieces give: lines cut between
/// reads, a lapped ring, context and a search among them.
#[tokio::test]
async fn small_pieces_give_the_same_entries() {
    let fx = rig();
    for n in 0..2 {
        fx.start(
            &format!("w{n}"),
            "awk 'BEGIN{for(i=0;i<90000;i++) printf \"%s %093d\\n\", (i%1000==1)?\"needle\":\"hay   \", i}'",
        )
        .await;
    }
    fx.ended(&["w0", "w1"]).await;
    for params in [
        vec![("limit", "10000")],
        vec![("query", "needle"), ("context", "3"), ("limit", "10000")],
        vec![("tail", "500")],
    ] {
        let (whole, _) = fx.all(&params, 600_000).await;
        fx.points.set("logs.pool", 0);
        let (small, _) = fx.all(&params, 600_000).await;
        fx.points.set("logs.pool", 4 << 20);
        assert_eq!(once(&small), once(&whole), "{params:?}");
        assert!(!whole.is_empty());
    }
}

/// Pages back over answers cut at their bytes (1 MiB), and between the parts of a long line: together they are
/// every entry once, and each stops at its cap, control bytes written as six among them.
#[tokio::test]
async fn pages_back_cut_by_bytes_and_inside_a_long_line_miss_nothing() {
    let fx = rig();
    // 40 lines of 60 000 bytes, a line of four parts among them, and ten of control bytes.
    fx.start(
        "web",
        "y=$(head -c 60000 /dev/zero | tr '\\0' y); i=1; while [ $i -le 20 ]; do echo \"$i $y\"; i=$((i+1)); done; \
         head -c 200000 /dev/zero | tr '\\0' z; echo; \
         i=1; while [ $i -le 10 ]; do head -c 30000 /dev/zero | tr '\\0' '\\001'; echo; i=$((i+1)); done; \
         i=21; while [ $i -le 40 ]; do echo \"$i $y\"; i=$((i+1)); done",
    )
    .await;
    fx.ended(&["web"]).await;
    let (all, _) = fx.all(&[("limit", "10000")], 600_000).await;
    assert_eq!(lines(&all).len(), 54);
    for tail in ["1", "10000"] {
        let mut pages: Vec<Vec<Value>> = Vec::new();
        let mut before = String::new();
        loop {
            let mut params = vec![("tail", tail)];
            if !before.is_empty() {
                params.push(("before", &before));
            }
            let r = fx.rest.call("GET", &url(&params), &[], b"").await;
            assert_eq!(r.status, 200);
            assert!(r.body.len() < (1 << 20) + 4096, "{} bytes", r.body.len());
            let d = r.json();
            pages.push(entries(&d));
            let Some(b) = d["before"].as_str() else {
                break;
            };
            before = b.to_owned();
            assert!(pages.len() < 200, "paging back does not end");
        }
        assert!(pages.len() > 1, "nothing was cut");
        let paged: Vec<Value> = pages.into_iter().rev().flatten().collect();
        assert_eq!(once(&paged), once(&all), "tail {tail}");
    }
}

/// Context does not reach across a line that was left out: the matches just before and just after it bring the
/// lines on their own side of it, however the read is cut, and it is counted once.
#[tokio::test]
async fn context_stops_at_a_line_left_out() {
    let fx = rig();
    let huge = "head -c 1100000 /dev/zero | tr '\\0' x; echo";
    fx.start(
        "a",
        &format!("for i in 1 2 3 4 5; do echo p$i; done; echo match-1; {huge}; echo match-2; for i in 1 2 3 4 5; do echo s$i; done"),
    )
    .await;
    fx.ended(&["a"]).await;
    // After a match, nothing past the line left out.
    fx.start(
        "b",
        &format!("echo q1; echo q2; echo q3; echo match-3; echo r1; {huge}; echo r2; echo r3"),
    )
    .await;
    fx.ended(&["b"]).await;
    let want = [
        "match-1", "match-2", "match-3", "p3", "p4", "p5", "q1", "q2", "q3", "r1", "s1", "s2", "s3",
    ];
    let sorted = |all: &[Value]| {
        let mut t = texts(all);
        t.sort_unstable();
        t
    };
    let params = [("query", "match"), ("context", "3")];

    let one = fx.get(&params).await;
    assert_eq!(sorted(&entries(&one)), want);
    assert_eq!(left_out(&one), 2);

    for (limit, budget) in [("1", 600_000), ("10000", 0)] {
        fx.points.set("logs.budget", budget);
        let (mut got, mut cursor, mut left) = (Vec::new(), String::new(), 0);
        for answer in 0.. {
            assert!(answer < 1000, "reading on does not end");
            let mut p = params.to_vec();
            p.push(("limit", limit));
            if !cursor.is_empty() {
                p.push(("cursor", &cursor));
            }
            let d = fx.get(&p).await;
            left += left_out(&d);
            got.extend(entries(&d));
            if d["more"] != true {
                break;
            }
            cursor = d["cursor"].as_str().unwrap().to_owned();
        }
        fx.points.set("logs.budget", 600_000);
        assert_eq!(sorted(&got), want, "limit {limit}, budget {budget}");
        assert_eq!(left, 2, "limit {limit}, budget {budget}");
    }

    // Pages back may give a line of context on both sides of their edge, and none that a read forward does not.
    for tail in ["1", "2", "3"] {
        let (mut got, mut left, mut before) = (Vec::new(), 0, String::new());
        for page in 0.. {
            assert!(page < 100, "paging back does not end");
            let mut p = params.to_vec();
            p.push(("tail", tail));
            if !before.is_empty() {
                p.push(("before", &before));
            }
            let d = fx.get(&p).await;
            left += left_out(&d);
            got.extend(entries(&d));
            let Some(b) = d["before"].as_str() else {
                break;
            };
            before = b.to_owned();
        }
        let mut texts = sorted(&got);
        texts.dedup();
        assert_eq!(texts, want, "tail {tail}");
        assert_eq!(left, 2, "tail {tail}");
    }
}

/// The threads of `pid` kept for reads.
fn read_threads(pid: u32) -> usize {
    std::fs::read_dir(format!("/proc/{pid}/task"))
        .unwrap()
        .flatten()
        .filter(|t| {
            std::fs::read_to_string(t.path().join("comm")).is_ok_and(|n| n.trim() == "execd-read")
        })
        .count()
}

/// Output on disk is read on a thread that stays for the next piece: one made for each waits its turn on a busy
/// CPU every time.
#[tokio::test]
async fn a_search_reads_on_a_thread_that_stays() {
    let fx = rig();
    fx.start("api", &json_lines("api", 20_000)).await;
    fx.ended(&["api"]).await;
    let found = fx.get(&[("query", "no-such-text")]).await;
    assert_eq!(
        entries(&found)
            .iter()
            .filter(|e| e["type"] == "line")
            .count(),
        0
    );
    let kept = read_threads(fx.execd.pid());
    assert!(kept >= 1, "no thread stayed after the reads");
}

/// Where no thread can be made, a read goes to one that is kept; with none it fails, to be tried again. It is
/// never made on the runtime, which a disk that hangs would hang.
#[tokio::test]
async fn with_no_thread_for_a_read_it_takes_a_kept_one_or_says_try_again() {
    let fx = rig();
    fx.start("api", &json_lines("api", 20_000)).await;
    fx.ended(&["api"]).await;
    let params = [("query", "level:error"), ("limit", "10000")];
    // The job's own output was read on a kept thread: it goes after its idle time.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while read_threads(fx.execd.pid()) > 0 {
        assert!(std::time::Instant::now() < deadline, "a reader stayed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    fx.points.fail("proc.thread", 11);
    let r = fx.rest.call("GET", &url(&params), &[], b"").await;
    assert_error(&r, 500, "internal_error");
    assert!(
        fx.points.count("proc.thread") > 0,
        "the point was not reached"
    );
    fx.points.clear();
    let (with, _) = fx.all(&params, 600_000).await;
    assert!(!with.is_empty());
    // The thread that read is kept: no other is needed.
    fx.points.fail("proc.thread", 11);
    let (kept, _) = fx.all(&params, 600_000).await;
    assert_eq!(with, kept);
}
