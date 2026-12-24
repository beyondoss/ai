//! `GET /v1/logs`: the RPC's `logs` op as one JSON document (`src/rest/logs.rs`), against the real binary. The
//! reader is the RPC's, so these tests pin what the route adds: the document, `cursor` resume across documents, the
//! gap's bytes, `follow_ms`, the bounds, and a scope's own jobs only.
//!
//! ```sh
//! cargo test -p beyond-execd --test rest_logs
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::Execd;
use support::contract::is_a;
use support::http::post;
use support::points::Points;
use support::rest::{Rest, assert_error, assert_error_with};

/// What a cursor at byte 1,000 has lost when the last 8 MiB begin at byte 351,000 or so: no more than to the line
/// after that, and at least a segment less. A segment is finished once it is 256 KiB long, so it holds up to 256 KiB
/// and one record of 64 KiB.
const LOST_BY_700K: std::ops::RangeInclusive<u64> = 22_000..=350_200;

async fn start_in(a: SocketAddr, scope: &str, name: &str, script: &str) {
    let r = post(
        a,
        &[],
        &json!({ "command": "sh", "args": ["-c", script],
                 "job": { "op": "start", "scope": scope, "id": format!("log-{name}"), "name": name, "hold": false } }),
    )
    .await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
}

async fn ended(a: SocketAddr, scope: &str, names: &[&str]) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let r = post(
            a,
            &[],
            &json!({ "command": "true", "job": { "op": "list", "scope": scope } }),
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
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn counted(name: &str, n: u64, stderr: bool) -> String {
    let to = if stderr { " >&2" } else { "" };
    format!("i=1; while [ $i -le {n} ]; do echo \"{name}#$i\"{to}; i=$((i+1)); done")
}

fn numbers(lines: &[Value], name: &str) -> Vec<u64> {
    lines
        .iter()
        .filter(|l| l["job"] == name.trim_end_matches('#'))
        .map(|l| {
            let t = l["line"].as_str().unwrap();
            let from = name.trim_end_matches('#').len() + 1;
            t[from..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse()
                .unwrap()
        })
        .collect()
}

fn rig() -> (Execd, Rest, SocketAddr) {
    let execd = Execd::start(&[], &[]);
    let a = SocketAddr::V4(execd.addr);
    (execd, Rest::new(a, None), a)
}

/// The entries of one type in a document.
fn of(doc: &Value, kind: &str) -> Vec<Value> {
    doc["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == kind)
        .cloned()
        .collect()
}

fn lines_of(doc: &Value) -> Vec<Value> {
    of(doc, "line")
}

fn empty(doc: &Value) -> bool {
    doc["entries"].as_array().unwrap().is_empty()
}

async fn get(rest: &Rest, query: &str) -> Value {
    let r = rest
        .call("GET", &format!("/v1/logs?{query}"), &[], b"")
        .await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    r.json()
}

/// Read in documents of `limit` lines until one is empty: every line once, in order, and the cursor of a
/// document is where the next begins (no gap, no duplicate).
#[tokio::test]
async fn resume_by_cursor_gives_every_line_once() {
    let (_execd, rest, a) = rig();
    const N: u64 = 2000;
    start_in(a, "s", "web", &counted("web", N, false)).await;
    start_in(a, "s", "db", &counted("db", N, true)).await;
    ended(a, "s", &["web", "db"]).await;
    let (mut all, mut events): (Vec<Value>, Vec<Value>) = (Vec::new(), Vec::new());
    let mut cursor = String::new();
    let mut pages = 0;
    loop {
        let q = if cursor.is_empty() {
            "scope=s&limit=211".to_string()
        } else {
            format!("scope=s&limit=211&cursor={cursor}")
        };
        let doc = get(&rest, &q).await;
        let lines = lines_of(&doc);
        events.extend(doc["entries"].as_array().unwrap().iter().cloned());
        cursor = doc["cursor"].as_str().unwrap().to_owned();
        if lines.is_empty() {
            assert_eq!(doc["more"], false);
            break;
        }
        assert_eq!(
            doc["more"],
            lines.len() == 211,
            "more is the limit being reached"
        );
        all.extend(lines.iter().cloned());
        pages += 1;
        assert!(pages < 100);
    }
    let want: Vec<u64> = (1..=N).collect();
    assert_eq!(numbers(&all, "web"), want);
    assert_eq!(numbers(&all, "db"), want);
    // Each run starts once and exits once, across all the documents.
    for kind in ["started", "exited"] {
        let n = events.iter().filter(|e| e["type"] == kind).count();
        assert_eq!(n, 2, "{kind}: {events:?}");
    }
    // The cursor of the last document is stable: the same read again is empty.
    let again = get(&rest, &format!("scope=s&cursor={cursor}")).await;
    assert!(empty(&again), "{again}");
}

/// An evicted range is one `gap` with the exact byte count, first in its document, and told once across documents.
#[tokio::test]
async fn an_evicted_range_is_one_gap_with_its_bytes() {
    let (_execd, rest, a) = rig();
    // `flood#NNNNNNN`, 85 x and the newline: 99 bytes a line; 15 MB is past the 8 MiB floor.
    const LINE: u64 = 99;
    const TOTAL: u64 = 150_000;
    let script = format!(
        "awk 'BEGIN{{p=sprintf(\"%85s\",\"\");gsub(/ /,\"x\",p);for(i=1;i<={TOTAL};i++)printf \"flood#%07d%s\\n\",i,p}}'"
    );
    start_in(a, "s", "flood", &script).await;
    ended(a, "s", &["flood"]).await;
    let doc = get(&rest, "scope=s&job=flood&limit=500").await;
    let gaps = of(&doc, "gap");
    assert_eq!(gaps.len(), 1, "{gaps:?}");
    let first = numbers(&lines_of(&doc), "flood#");
    assert_eq!(first.len(), 500);
    assert_eq!(
        gaps[0]["bytes"],
        (first[0] - 1) * LINE,
        "the gap is the bytes before the first line given"
    );
    assert_eq!(lines_of(&doc)[0]["offset"], (first[0] - 1) * LINE);
    assert_eq!(doc["more"], true);
    // The next document continues at the next line and says no second gap.
    let next = get(
        &rest,
        &format!(
            "scope=s&job=flood&limit=500&cursor={}",
            doc["cursor"].as_str().unwrap()
        ),
    )
    .await;
    assert!(of(&next, "gap").is_empty());
    assert_eq!(numbers(&lines_of(&next), "flood#")[0], first[0] + 500);
}

/// `name`, `run`, `stream` and `query` select; a scope reads only its own jobs.
#[tokio::test]
async fn filters_and_scope_isolate_exactly() {
    let (_execd, rest, a) = rig();
    start_in(a, "s", "web", "echo out-1; echo err-1 >&2; echo out-2").await;
    start_in(a, "t", "cache", &counted("cache", 50, false)).await;
    ended(a, "s", &["web"]).await;
    ended(a, "t", &["cache"]).await;
    let lines = |d: &Value| -> Vec<String> {
        lines_of(d)
            .iter()
            .map(|l| l["line"].as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(lines(&get(&rest, "scope=s&stream=stderr").await), ["err-1"]);
    assert_eq!(
        lines(&get(&rest, "scope=s&query=out").await),
        ["out-1", "out-2"]
    );
    assert_eq!(
        lines(&get(&rest, "scope=s&job=web&run=1&stream=stdout").await),
        ["out-1", "out-2"]
    );
    assert!(lines(&get(&rest, "scope=s&job=web&run=2").await).is_empty());
    // Another scope reads nothing of this one's, by name, by default scope or by a cursor of its own.
    for q in ["scope=t&job=web", "job=web", "scope=u"] {
        let d = get(&rest, q).await;
        assert!(empty(&d), "{q}: {d}");
    }
    let mine = get(&rest, "scope=t").await;
    assert_eq!(lines_of(&mine).len(), 50);
    // P1: a cursor belongs to its query. Other filters are refused; how much is asked for may differ, and so
    // may the order of the jobs.
    let cursor = get(&rest, "scope=s&job=web&job=cache&limit=1").await["cursor"]
        .as_str()
        .unwrap()
        .to_owned();
    for q in [
        "scope=t&job=web&job=cache",
        "scope=s&job=web",
        "scope=s&job=web&job=cache&stream=stdout",
        "scope=s&job=web&job=cache&run=1",
        "scope=s&job=web&job=cache&query=o",
    ] {
        let r = rest
            .call("GET", &format!("/v1/logs?{q}&cursor={cursor}"), &[], b"")
            .await;
        assert_error(&r, 400, "cursor_query_mismatch");
    }
    let next = get(
        &rest,
        &format!("scope=s&job=cache&job=web&stream=both&limit=10&cursor={cursor}"),
    )
    .await;
    assert_eq!(lines_of(&next).len(), 2, "{next}");
}

/// P10: a long poll far behind answers what the same read without `follow_ms` does, `more` included, never just
/// its first batch with `more: false`.
#[tokio::test]
async fn follow_ms_far_behind_answers_as_a_read_without_it() {
    let (_execd, rest, a) = rig();
    start_in(a, "s", "api", &counted("api", 5000, false)).await;
    ended(a, "s", &["api"]).await;
    let cursor = get(&rest, "scope=s&limit=1").await["cursor"]
        .as_str()
        .unwrap()
        .to_owned();
    let q = format!("scope=s&cursor={cursor}");
    let plain = get(&rest, &q).await;
    let polled = get(&rest, &format!("{q}&follow_ms=5000")).await;
    assert_eq!(plain["more"], true);
    assert_eq!(lines_of(&polled).len(), lines_of(&plain).len());
    assert_eq!(polled, plain);
}

/// `follow_ms` is a long poll: it answers with the first line, and with nothing it waits and gives the cursor back.
#[tokio::test]
async fn follow_ms_waits_for_the_next_line() {
    let (_execd, rest, a) = rig();
    start_in(a, "s", "slow", "echo first; sleep 1; echo second; sleep 30").await;
    // A long poll may answer with an event alone (`started`): read on from its cursor until a line comes.
    let next_line = |mut cursor: String| {
        let rest = rest.clone();
        async move {
            for _ in 0..20 {
                let q = format!("scope=s&follow_ms=10000&cursor={cursor}");
                let doc = get(&rest, &q).await;
                cursor = doc["cursor"].as_str().unwrap().to_owned();
                if !lines_of(&doc).is_empty() {
                    return doc;
                }
            }
            panic!("no line in twenty polls")
        }
    };
    let first = get(&rest, "scope=s&follow_ms=10000").await;
    let first = if lines_of(&first).is_empty() {
        next_line(first["cursor"].as_str().unwrap().to_owned()).await
    } else {
        first
    };
    assert_eq!(lines_of(&first)[0]["line"], "first");
    let t = Instant::now();
    let second = next_line(first["cursor"].as_str().unwrap().to_owned()).await;
    assert_eq!(lines_of(&second)[0]["line"], "second", "{second}");
    assert!(
        t.elapsed() < Duration::from_secs(9),
        "answered when the line came, not at the deadline"
    );
    // Nothing more: the wait runs out and the cursor comes back as it was given.
    let c2 = second["cursor"].as_str().unwrap().to_owned();
    let t = Instant::now();
    let idle = get(&rest, &format!("scope=s&follow_ms=300&cursor={c2}")).await;
    assert!(empty(&idle), "{idle}");
    assert_eq!(idle["cursor"], c2.as_str());
    assert!(t.elapsed() >= Duration::from_millis(250));
    let _ = post(
        a,
        &[],
        &json!({ "command": "true", "job": { "op": "kill", "scope": "s", "ids": ["log-slow"], "remove": true } }),
    )
    .await;
}

#[tokio::test]
async fn a_bad_query_is_a_400_and_a_bad_cursor_is_refused() {
    let (_execd, rest, _a) = rig();
    for q in [
        "limit=0",
        "limit=10001",
        "limit=x",
        "follow_ms=60001",
        "run=x",
        "stream=both2",
        "nope=1",
        "scope=a&scope=b",
        "cursor=!!",
    ] {
        let r = rest.call("GET", &format!("/v1/logs?{q}"), &[], b"").await;
        assert_error(&r, 400, "invalid_request");
    }
    let r = rest.call("POST", "/v1/logs", &[], b"").await;
    assert_eq!(r.status, 405);
    assert_eq!(r.header("allow"), Some("GET, QUERY"));
}

/// `tail=N`: the newest N lines in one document with `more` false, and a cursor after them; a long poll on an
/// empty tail waits for the first line; `cursor` and `limit` are refused.
#[tokio::test]
async fn tail_is_the_newest_lines_and_a_cursor_after_them() {
    let (_execd, rest, a) = rig();
    start_in(a, "s", "web", &counted("web", 2000, false)).await;
    ended(a, "s", &["web"]).await;
    let doc = get(&rest, "scope=s&tail=5").await;
    let lines = lines_of(&doc);
    assert_eq!(numbers(&lines, "web"), [1996, 1997, 1998, 1999, 2000]);
    assert_eq!(doc["more"], false);
    // P9: the end of the run is in the tail; its start is older than the oldest line.
    assert_eq!(
        (of(&doc, "exited").len(), of(&doc, "started").len()),
        (1, 0)
    );
    let cursor = doc["cursor"].as_str().unwrap();
    let next = get(&rest, &format!("scope=s&cursor={cursor}")).await;
    assert!(empty(&next), "{next}");
    // More than the default `limit`, whole.
    let many = get(&rest, "scope=s&tail=1500").await;
    assert_eq!(lines_of(&many).len(), 1500);
    assert_eq!(many["more"], false);
    // Nothing to tail yet: the long poll waits, and answers the first line.
    let script = "sleep 0.5; echo late#1; exec sleep 30";
    let (got, ()) = tokio::join!(get(&rest, "scope=later&tail=5&follow_ms=20000"), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        start_in(a, "later", "late", script).await;
    });
    assert!(got["cursor"].is_string(), "{got}");
    assert!(!empty(&got), "{got}");
    for bad in [
        format!("scope=s&tail=5&cursor={cursor}"),
        "scope=s&tail=5&limit=5".into(),
        "scope=s&tail=0".into(),
        "scope=s&tail=10001".into(),
    ] {
        let r = rest.call("GET", &format!("/v1/logs?{bad}"), &[], b"").await;
        assert_error(&r, 400, "invalid_request");
    }
}

/// P10: a tail's byte bound drops its oldest lines, never its newest, and says so: `more`, and `before` for where
/// it begins. The document's own cap never cuts a tail.
#[tokio::test]
async fn a_tail_past_the_byte_cap_keeps_the_newest_lines_and_says_so() {
    let (_execd, rest, a) = rig();
    let script = "y=$(head -c 60000 /dev/zero | tr '\\0' y); i=1; while [ $i -le 100 ]; do echo \"web#$i $y\"; i=$((i+1)); done";
    start_in(a, "s", "web", script).await;
    ended(a, "s", &["web"]).await;
    let doc = get(&rest, "scope=s&tail=100").await;
    let got = numbers(&lines_of(&doc), "web#");
    // 60 000 bytes and a few of number: 17 fit in 1 MiB.
    assert_eq!(got, (84..=100).collect::<Vec<_>>());
    assert_eq!(doc["more"], true);
    assert!(doc["before"].is_string(), "{}", doc["cursor"]);
    let r = rest
        .call("GET", "/v1/logs?scope=s&before=x", &[], b"")
        .await;
    assert_error(&r, 400, "invalid_request");
    // A follow of a tail cut by its bytes says so on its first cursor frame.
    let mut stream = rest
        .open("GET", "/v1/logs?scope=s&follow=true&tail=100", &[], b"")
        .await;
    loop {
        let frame = stream.next(Duration::from_secs(20)).await.expect("open");
        if frame["cursor"].is_string() {
            assert_eq!(frame["more"], true, "{frame}");
            assert!(frame["before"].is_string(), "{frame}");
            break;
        }
    }
}

/// With no parameters the answer is the newest 100 lines; `before` pages back to the start while the program
/// prints, giving every line once and then `null`.
#[tokio::test]
async fn p5_paging_back_from_the_newest_while_a_program_prints() {
    let (_execd, rest, a) = rig();
    let script = "i=1; while [ $i -le 600 ]; do echo \"web#$i\"; i=$((i+1)); done; i=601; \
                  while [ $i -le 900 ]; do echo \"web#$i\"; i=$((i+1)); sleep 0.01; done; exec sleep 60";
    start_in(a, "s", "web", script).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    let first = loop {
        let doc = get(&rest, "scope=s").await;
        let lines = numbers(&lines_of(&doc), "web#");
        if lines.last().is_some_and(|&n| n >= 600) {
            break doc;
        }
        assert!(Instant::now() < deadline, "{doc}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let mut got = numbers(&lines_of(&first), "web");
    assert_eq!(got.len(), 100);
    let mut started = of(&first, "started").len();
    let mut before = first["before"].clone();
    while let Some(b) = before.as_str() {
        let doc = get(&rest, &format!("scope=s&before={b}")).await;
        assert!(doc["cursor"].is_null(), "{doc}");
        started += of(&doc, "started").len();
        got.splice(0..0, numbers(&lines_of(&doc), "web#"));
        before = doc["before"].clone();
    }
    let newest = *got.last().unwrap();
    assert_eq!(got, (1..=newest).collect::<Vec<_>>());
    assert_eq!(started, 1);
    // Another query's `before` is refused, and so are the parameters it does not take.
    let b = first["before"].as_str().unwrap();
    let r = rest
        .call("GET", &format!("/v1/logs?scope=t&before={b}"), &[], b"")
        .await;
    assert_error(&r, 400, "cursor_query_mismatch");
    let c = first["cursor"].as_str().unwrap();
    for bad in [
        format!("before={b}&cursor={c}"),
        format!("before={b}&limit=5"),
        format!("before={b}&follow=true"),
        "follow=true&follow_ms=5".into(),
        "since=1m&until=2m".into(),
        "since=yesterday".into(),
    ] {
        let r = rest
            .call("GET", &format!("/v1/logs?scope=s&{bad}"), &[], b"")
            .await;
        assert_error(&r, 400, "invalid_request");
    }
}

/// `since` and `until` over HTTP: the two sides of a line's own time share nothing and miss nothing, and a
/// relative range is carried by the cursor.
#[tokio::test]
async fn p6_two_ranges_that_meet_share_no_line_and_miss_none() {
    let (_execd, rest, a) = rig();
    let script = "i=1; while [ $i -le 60 ]; do echo \"web#$i\"; i=$((i+1)); sleep 0.005; done";
    start_in(a, "s", "web", script).await;
    ended(a, "s", &["web"]).await;
    let all = get(&rest, "scope=s&limit=1000").await;
    let at = lines_of(&all)[30]["t"].as_str().unwrap().to_owned();
    let early = numbers(
        &lines_of(&get(&rest, &format!("scope=s&until={at}")).await),
        "web#",
    );
    let late = numbers(
        &lines_of(&get(&rest, &format!("scope=s&since={at}")).await),
        "web#",
    );
    assert_eq!(late.first(), Some(&31), "`since` is included");
    assert_eq!([early, late].concat(), (1..=60).collect::<Vec<_>>());
    let page = get(&rest, "scope=s&since=1h&limit=7").await;
    let next = get(
        &rest,
        &format!(
            "scope=s&since=1h&limit=7&cursor={}",
            page["cursor"].as_str().unwrap()
        ),
    )
    .await;
    assert_eq!(
        numbers(&lines_of(&next), "web#"),
        (8..=14).collect::<Vec<_>>()
    );
}

/// `follow=true` is NDJSON: a tail, its cursor frame, then what comes, with heartbeats, resumable from any cursor
/// frame.
#[tokio::test]
async fn follow_streams_entries_cursors_and_heartbeats() {
    let (_execd, rest, a) = rig();
    let script = "echo web#1; sleep 1; echo web#2; sleep 2; echo web#3; exec sleep 60";
    start_in(a, "s", "web", script).await;
    let beat = [("keepalive-ping-interval", "1")];
    let mut got = Vec::new();
    let mut cursor = String::new();
    let mut beats = 0;
    for stop_at in [1, 3] {
        let q = if cursor.is_empty() {
            "/v1/logs?scope=s&follow=true".to_string()
        } else {
            format!("/v1/logs?scope=s&follow=true&cursor={cursor}")
        };
        let mut stream = rest.open("GET", &q, &beat, b"").await;
        assert_eq!(stream.status, 200);
        assert_eq!(stream.header("content-type"), Some("application/x-ndjson"));
        let mut pending = Vec::new();
        while got.len() < stop_at {
            let frame = stream.next(Duration::from_secs(20)).await.expect("open");
            if let Some(c) = frame["cursor"].as_str() {
                cursor = c.to_string();
                got.append(&mut pending);
            } else if frame["type"] == "line" {
                pending.push(frame);
            } else if frame.as_object().is_some_and(serde_json::Map::is_empty) {
                beats += 1;
            }
        }
    }
    assert_eq!(numbers(&got, "web#"), [1, 2, 3]);
    assert!(beats > 0, "no heartbeat in two quiet seconds");
    // A reconnect may send its first request again with the cursor: the cursor wins.
    let q = format!("/v1/logs?scope=s&follow=true&tail=5&since=1h&cursor={cursor}");
    let mut stream = rest.open("GET", &q, &beat, b"").await;
    assert_eq!(stream.status, 200);
    let first = stream.next(Duration::from_secs(20)).await.expect("open");
    assert!(first["cursor"].is_string(), "nothing given again: {first}");
}

/// A read the disk refused ends the answer with an error and loses nothing: the cursor still reads what it did
/// before, and no gap is told for bytes that are still there.
#[tokio::test]
async fn a_read_the_disk_refused_is_an_error_and_the_cursor_stays() {
    let points = Points::new();
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    let rest = Rest::new(a, None);
    start_in(a, "s", "web", &counted("web", 20_000, false)).await;
    ended(a, "s", &["web"]).await;
    let first = get(&rest, "scope=s&since=1h&limit=100").await;
    assert_eq!(
        numbers(&lines_of(&first), "web"),
        (1..=100).collect::<Vec<_>>()
    );
    let cursor = first["cursor"].as_str().unwrap();
    let next = format!("scope=s&limit=100&cursor={cursor}");

    points.fail("log.nowait", nix::libc::EAGAIN);
    points.fail("log.read", nix::libc::EIO);
    let on = format!("/v1/logs?{next}");
    assert_error(
        &rest.call("GET", &on, &[], b"").await,
        500,
        "internal_error",
    );
    // Every way of reading says so, the newest lines and a time range too.
    for q in [
        "scope=s&tail=5&query=absent",
        "scope=s&since=1h",
        "scope=s&query=web&since=1h",
    ] {
        let r = rest.call("GET", &format!("/v1/logs?{q}"), &[], b"").await;
        assert_error(&r, 500, "internal_error");
    }
    // The op's stream ends on the error, with no entry and no cursor past what could not be read.
    let job = json!({ "op": "logs", "scope": "s", "cursor": cursor });
    let r = post(a, &[], &json!({ "command": "true", "job": job })).await;
    let frames: Vec<Value> = r
        .body
        .split(|&b| b == b'\n')
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_slice(l).unwrap())
        .collect();
    assert_eq!(frames.len(), 1, "{frames:?}");
    assert_eq!(frames[0]["code"], "read_failed", "{frames:?}");

    points.pass_new("log.read");
    let again = get(&rest, &next).await;
    assert!(of(&again, "gap").is_empty(), "{again}");
    assert_eq!(
        numbers(&lines_of(&again), "web"),
        (101..=200).collect::<Vec<_>>()
    );
}

/// A query that is refused is `invalid_query`, with `at` (from 0, in characters of the query as sent) where the
/// place is certain: on a read, a follow's open and the op. A bad parameter that is not the query stays
/// `invalid_request`.
#[tokio::test]
async fn a_refused_query_says_it_is_the_query_and_where() {
    let (_execd, rest, a) = rig();
    let long = "a".repeat(513);
    let cases = [
        ("status%3A%3E%3D", "status:>=", Some(9)),
        ("%C3%A9%20status%3A%3E%3D", "\u{e9} status:>=", Some(11)),
        ("a%20AND", "a AND", None),
        (long.as_str(), long.as_str(), None),
    ];
    for (sent, query, at) in cases {
        for path in [
            format!("/v1/logs?query={sent}"),
            format!("/v1/logs?follow=true&query={sent}"),
        ] {
            let r = rest.call("GET", &path, &[], b"").await;
            match at {
                Some(at) => assert_error_with(&r, 400, "invalid_query", &[("at", json!(at))]),
                None => assert_error(&r, 400, "invalid_query"),
            }
        }
        let job = json!({ "op": "logs", "scope": "", "query": query });
        let r = post(a, &[], &json!({ "command": "true", "job": job })).await;
        let body = r.json();
        assert_eq!(
            (r.status, body["code"].as_str(), body["at"].as_u64()),
            (400, Some("invalid_query"), at),
            "{body}"
        );
        assert!(body["error"].is_string(), "{body}");
    }
    let r = rest.call("GET", "/v1/logs?limit=0", &[], b"").await;
    assert_error(&r, 400, "invalid_request");
}

/// Wait until the job has written `end` bytes.
async fn written(a: SocketAddr, name: &str, end: u64) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let r = post(
            a,
            &[],
            &json!({ "command": "true", "job": { "op": "list", "scope": "s" } }),
        )
        .await;
        let rows = r.json()["jobs"].as_array().cloned().unwrap_or_default();
        if rows
            .iter()
            .any(|j| j["id"] == format!("log-{name}") && j["outputEnd"] == end)
        {
            return;
        }
        assert!(Instant::now() < deadline, "{name} did not reach {end}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The entries and the cursor of one answer of `route`, from `cursor`, of at most `limit` lines.
async fn answer_of(rest: &Rest, route: &str, cursor: &str, limit: u32) -> (Vec<Value>, String) {
    let q = format!("scope=s&limit={limit}&cursor={cursor}{route}");
    if route != "&follow=true" {
        let d = get(rest, &q).await;
        let next = d["cursor"].as_str().unwrap().to_owned();
        return (d["entries"].as_array().unwrap().clone(), next);
    }
    let r = rest.call("GET", &format!("/v1/logs?{q}"), &[], b"").await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    let (mut entries, mut next) = (Vec::new(), cursor.to_owned());
    for line in r.body.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
        let f: Value = serde_json::from_slice(line).unwrap();
        if let Some(c) = f["cursor"].as_str() {
            next = c.to_owned();
        } else if f.get("type").is_some() {
            entries.push(f);
        }
    }
    (entries, next)
}

/// P1, P3: a reader held while the ring laps is told what it lost, by its exact size, before the line that
/// follows the loss, even when its answer ends between the two: a cursor never passes a gap it has not given.
/// Another run's lines, older than what survived, fill that answer.
#[tokio::test]
async fn a_cursor_never_passes_a_gap_it_has_not_given() {
    for route in ["", "&follow_ms=5000", "&follow=true"] {
        let (_execd, rest, a) = rig();
        let dir = tempfile::tempdir().unwrap();
        let go = dir.path().join("go");
        // Lines of 100 bytes: 10, then (when told) 90,000 more, past the 8 MiB kept.
        let lap = format!(
            "awk 'BEGIN{{for(i=1;i<=10;i++)printf \"%099d\\n\",i}}'; while [ ! -e {} ]; do sleep 0.02; done; \
             awk 'BEGIN{{for(i=11;i<=90010;i++)printf \"%099d\\n\",i}}'; sleep 600",
            go.display()
        );
        start_in(a, "s", "lap", &lap).await;
        written(a, "lap", 1000).await;
        let cursor = get(&rest, "scope=s").await["cursor"]
            .as_str()
            .unwrap()
            .to_owned();
        start_in(a, "s", "other", &counted("other", 200, false)).await;
        ended(a, "s", &["other"]).await;
        std::fs::write(&go, "").unwrap();
        written(a, "lap", 9_001_000).await;

        let (mut cursor, mut end, mut gaps, mut others) = (cursor, 1000, 0, Vec::new());
        let mut lost = None;
        for answer in 0.. {
            // The first answers are by `route` and end among `other`'s lines; the rest reads on to the end.
            let (entries, next) = if answer < 3 {
                answer_of(&rest, route, &cursor, 50).await
            } else {
                answer_of(&rest, "", &cursor, 10_000).await
            };
            cursor = next;
            for e in &entries {
                if e["job"] == "other" {
                    others.extend((e["type"] == "line").then(|| e.clone()));
                } else if e["type"] == "gap" {
                    assert_eq!(lost.replace(e["bytes"].as_u64().unwrap()), None);
                    gaps += 1;
                } else if e["type"] == "line" {
                    let at = e["offset"].as_u64().unwrap();
                    assert_eq!(
                        at,
                        end + lost.take().unwrap_or(0),
                        "{route}: after byte {end}, with no gap for what is between"
                    );
                    end = at + 100;
                }
            }
            if end == 9_001_000 {
                break;
            }
            assert!(!entries.is_empty(), "{route}: stopped at byte {end}");
        }
        assert_eq!(gaps, 1, "{route}");
        assert_eq!(numbers(&others, "other"), (1..=200).collect::<Vec<_>>());
        let _ = post(
            a,
            &[],
            &json!({ "command": "true", "job": { "op": "kill", "scope": "s", "ids": ["log-lap"], "remove": true } }),
        )
        .await;
    }
}

/// P3, LG38: the first line after a loss by offset is not always the first to end: a stderr line begins, a whole
/// stdout line is written, the stderr line ends. The gap comes before both.
#[tokio::test]
async fn a_gap_comes_before_every_line_after_its_loss() {
    let (_execd, rest, a) = rig();
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    // 1,000 bytes; then filler to byte 701,000; then 22 bytes of three writes; then enough more that the last
    // 8 MiB begin 350,000 bytes before those writes. The log drops whole segments, so the loss ends somewhere
    // in the filler below that.
    let script = format!(
        "awk 'BEGIN{{for(i=1;i<=10;i++)printf \"%099d\\n\",i}}'; while [ ! -e {} ]; do sleep 0.02; done; \
         awk 'BEGIN{{for(i=1;i<=7000;i++)printf \"%099d\\n\",i}}'; sleep 0.5; \
         printf 'err-part' >&2; sleep 0.5; echo out-line; sleep 0.5; echo ' end' >&2; sleep 0.5; \
         awk 'BEGIN{{for(i=1;i<=80385;i++)printf \"%099d\\n\",i; printf \"%085d\\n\",0}}'; sleep 600",
        go.display()
    );
    start_in(a, "s", "lap", &script).await;
    written(a, "lap", 1000).await;
    let cursor = get(&rest, "scope=s").await["cursor"]
        .as_str()
        .unwrap()
        .to_owned();
    std::fs::write(&go, "").unwrap();
    written(a, "lap", 8_739_608).await;
    let d = get(&rest, &format!("scope=s&limit=10000&cursor={cursor}")).await;
    let got = d["entries"].as_array().unwrap();
    assert_eq!(got[0]["type"], "gap", "{}", got[0]);
    let lost = got[0]["bytes"].as_u64().unwrap();
    assert!(LOST_BY_700K.contains(&lost), "{lost}");
    assert_eq!(got[1]["offset"].as_u64(), Some(1000 + lost), "{}", got[1]);
    assert!(got[1..].iter().all(|e| e["type"] == "line"), "one gap");
    // The stderr line begins before the stdout one and ends after it: both are given, after the gap.
    for at in [701_000, 701_008] {
        assert!(got.iter().any(|e| e["offset"] == at), "no line at {at}");
    }
    kill_job(a, "lap").await;
}

async fn kill_job(a: SocketAddr, name: &str) {
    let _ = post(
        a,
        &[],
        &json!({ "command": "true", "job": { "op": "kill", "scope": "s", "ids": [format!("log-{name}")], "remove": true } }),
    )
    .await;
}

/// What happens while a cursor is held at a gap it has not given.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Meanwhile {
    Deleted,
    Ends,
    Restarts,
    /// The read asks for stderr, and the run's next lines are stdout's.
    OtherStream,
    /// The read's query takes none of the run's next lines.
    Query,
}

/// P1, P3: whatever happens to a run while a cursor is held at a gap it has not given, each read gets further,
/// the gap comes once with its size (none for a deleted run), and no line comes twice.
#[tokio::test]
async fn a_held_cursor_gets_past_its_gap_whatever_happens_meanwhile() {
    use Meanwhile::{Deleted, Ends, OtherStream, Query, Restarts};
    for case in [Deleted, Ends, Restarts, OtherStream, Query] {
        let state = tempfile::tempdir().unwrap();
        let ledger = state.path().join("ledger");
        let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
        let mut execd = Execd::start(&settings, &[]);
        let mut a = SocketAddr::V4(execd.addr);
        let mut rest = Rest::new(a, None);
        let go = state.path().join("go");
        let filter = match case {
            OtherStream => "&stream=stderr",
            Query => "&query=keep",
            _ => "",
        };
        let to = if case == OtherStream { " >&2" } else { "" };
        // 10 lines of 100 bytes; told to, 9,000,000 bytes of stdout, and one more line.
        // The last line comes well after the flood: the two pipes are read in no order between them.
        let last = if case == OtherStream {
            "sleep 1; echo last >&2"
        } else {
            "sleep 1; echo last"
        };
        let script = format!(
            "awk 'BEGIN{{for(i=1;i<=10;i++)printf \"keep %094d\\n\",i}}'{to}; while [ ! -e {} ]; do sleep 0.02; done; \
             awk 'BEGIN{{for(i=11;i<=90010;i++)printf \"%099d\\n\",i}}'; {last}; exec sleep 600",
            go.display()
        );
        start_in(a, "s", "lap", &script).await;
        written(a, "lap", 1000).await;
        let first = get(&rest, &format!("scope=s{filter}")).await;
        let mut cursor = first["cursor"].as_str().unwrap().to_owned();
        let other = format!("awk 'BEGIN{{for(i=1;i<=200;i++)printf \"keep other#%d\\n\",i}}'{to}");
        start_in(a, "s", "other", &other).await;
        ended(a, "s", &["other"]).await;
        std::fs::write(&go, "").unwrap();
        written(a, "lap", 9_001_005).await;
        // Ends among `other`'s lines, with the gap read and not given.
        let held = get(&rest, &format!("scope=s&limit=50&cursor={cursor}{filter}")).await;
        assert_eq!(of(&held, "gap"), Vec::<Value>::new(), "{case:?}");
        cursor = held["cursor"].as_str().unwrap().to_owned();
        match case {
            Deleted => kill_job(a, "lap").await,
            Ends => {
                let _ = post(
                    a,
                    &[],
                    &json!({ "command": "true", "job": { "op": "kill", "scope": "s", "ids": ["log-lap"] } }),
                )
                .await;
                ended(a, "s", &["lap"]).await;
            }
            Restarts => {
                tokio::time::sleep(Duration::from_millis(500)).await;
                execd.child.kill().unwrap();
                execd.child.wait().unwrap();
                execd = Execd::start(&settings, &[]);
                a = SocketAddr::V4(execd.addr);
                rest = Rest::new(a, None);
                written(a, "lap", 9_001_005).await;
            }
            OtherStream | Query => {}
        }
        let mut entries: Vec<Value> = held["entries"].as_array().unwrap().clone();
        for read in 0.. {
            assert!(read < 100, "{case:?}: reading on does not end");
            let d = get(
                &rest,
                &format!("scope=s&limit=10000&cursor={cursor}{filter}"),
            )
            .await;
            entries.extend(d["entries"].as_array().unwrap().clone());
            let next = d["cursor"].as_str().unwrap().to_owned();
            if d["more"] != true {
                break;
            }
            assert_ne!(next, cursor, "{case:?}: a read that got nowhere");
            cursor = next;
        }
        let gaps: Vec<&Value> = entries
            .iter()
            .filter(|e| e["type"] == "gap" && e["job"] == "lap")
            .collect();
        assert_eq!(gaps.len(), 1, "{case:?}: {gaps:?}");
        let mut seen = std::collections::HashSet::new();
        for e in entries.iter().filter(|e| e["type"] == "line") {
            assert!(
                seen.insert((e["job"].to_string(), e["offset"].as_u64())),
                "{case:?}: a line twice: {e}"
            );
        }
        let other_lines = entries
            .iter()
            .filter(|e| e["job"] == "other" && e["type"] == "line")
            .count();
        assert_eq!(other_lines, 200, "{case:?}");
        let lap: Vec<u64> = entries
            .iter()
            .filter(|e| e["job"] == "lap" && e["type"] == "line")
            .map(|e| e["offset"].as_u64().unwrap())
            .collect();
        let bytes = gaps[0]["bytes"].as_u64();
        match case {
            Deleted => {
                assert_eq!((bytes, lap.len()), (None, 0), "{case:?}");
            }
            // The first stderr line past the loss is the last written.
            OtherStream => assert_eq!((bytes, lap), (Some(9_000_000), vec![9_001_000])),
            // Nothing the query takes is left: the gap still ends at the first line held.
            Query => {
                // The last 8 MiB begin at byte 612,397: the loss ends at a segment's start, less than a segment (up to
                // 256 KiB and a 64 KiB record, as the reads of the pipe fell) below that.
                let lost = bytes.expect("a count");
                assert!((283_000..=611_500).contains(&lost), "{lost}");
                assert_eq!(lap, Vec::<u64>::new());
            }
            Ends | Restarts => {
                assert_eq!(lap.first().copied(), bytes.map(|b| 1000 + b), "{case:?}");
                assert_eq!(lap.last(), Some(&9_001_000), "{case:?}");
                assert!(lap.windows(2).all(|w| w[1] == w[0] + 100), "{case:?}");
            }
        }
        if case != Deleted {
            kill_job(a, "lap").await;
        }
        drop(execd);
    }
}

/// P1, P3: a line a search leaves out is a line passed: a loss that ends at one is one gap of its size, and one
/// left out with nothing lost before it says no gap.
#[tokio::test]
async fn a_line_left_out_is_passed_and_makes_no_gap() {
    let (_execd, rest, a) = rig();
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    // 1,000 bytes; then, after filler to byte 701,000, a line too long to search, plain lines, another such line
    // and one the query takes, so that the last 8 MiB begin 350,000 bytes before the first long line. The log
    // drops whole segments, so the loss ends somewhere in the filler below that.
    let script = format!(
        "awk 'BEGIN{{for(i=1;i<=10;i++)printf \"keep %094d\\n\",i}}'; while [ ! -e {} ]; do sleep 0.02; done; \
         awk 'BEGIN{{for(i=1;i<=7000;i++)printf \"%099d\\n\",i}}'; \
         long() {{ head -c 1200000 /dev/zero | tr '\\0' x; echo; }}; long; \
         awk 'BEGIN{{for(i=1;i<=56386;i++)printf \"%099d\\n\",i; printf \"%096d\\n\",0}}'; long; echo keep-end; \
         sleep 600",
        go.display()
    );
    start_in(a, "s", "lap", &script).await;
    written(a, "lap", 1000).await;
    let first = get(&rest, "scope=s&query=keep").await;
    let mut cursor = first["cursor"].as_str().unwrap().to_owned();
    std::fs::write(&go, "").unwrap();
    written(a, "lap", 8_739_708).await;
    let (mut entries, mut skipped) = (Vec::new(), 0);
    for read in 0.. {
        assert!(read < 100, "reading on does not end");
        let d = get(
            &rest,
            &format!("scope=s&query=keep&limit=1&cursor={cursor}"),
        )
        .await;
        entries.extend(d["entries"].as_array().unwrap().clone());
        skipped += d["skipped_long_lines"].as_u64().unwrap_or(0);
        cursor = d["cursor"].as_str().unwrap().to_owned();
        if d["more"] != true {
            break;
        }
    }
    let got: Vec<(&str, u64)> = entries
        .iter()
        .map(|e| {
            let at = if e["type"] == "gap" {
                "bytes"
            } else {
                "offset"
            };
            (e["type"].as_str().unwrap(), e[at].as_u64().unwrap())
        })
        .collect();
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(got[0].0, "gap", "{got:?}");
    assert!(LOST_BY_700K.contains(&got[0].1), "{got:?}");
    assert_eq!(got[1], ("line", 8_739_699));
    assert_eq!(skipped, 2);
    kill_job(a, "lap").await;
}

/// The bytes a process has read, by any call.
fn bytes_read(pid: u32) -> u64 {
    let io = std::fs::read_to_string(format!("/proc/{pid}/io")).unwrap();
    let line = io.lines().find_map(|l| l.strip_prefix("rchar: ")).unwrap();
    line.parse().unwrap()
}

/// LG39: a follower behind a silent stream that is skipping the rest of a cut line does not read it all again
/// with every request.
#[tokio::test]
async fn a_lagging_follower_reads_a_cut_lines_rest_once() {
    let (execd, rest, a) = rig();
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    // stderr writes half a line and no more; stdout then laps the ring.
    let script = format!(
        "printf 'keep' >&2; sleep 0.5; echo first; while [ ! -e {} ]; do sleep 0.02; done; \
         awk 'BEGIN{{for(i=1;i<=90000;i++)printf \"%099d\\n\",i}}'; sleep 600",
        go.display()
    );
    start_in(a, "s", "lap", &script).await;
    written(a, "lap", 10).await;
    let mut cursor = get(&rest, "scope=s").await["cursor"]
        .as_str()
        .unwrap()
        .to_owned();
    std::fs::write(&go, "").unwrap();
    written(a, "lap", 9_000_010).await;
    // Let execd's own read of the job's output finish.
    tokio::time::sleep(Duration::from_millis(500)).await;
    // Some 6 MiB into what is held.
    for _ in 0..6 {
        let d = get(&rest, &format!("scope=s&limit=10000&cursor={cursor}")).await;
        cursor = d["cursor"].as_str().unwrap().to_owned();
    }
    let before = bytes_read(execd.child.id());
    for _ in 0..20 {
        let d = get(&rest, &format!("scope=s&limit=100&cursor={cursor}")).await;
        assert_eq!(d["more"], true);
        cursor = d["cursor"].as_str().unwrap().to_owned();
    }
    // 20 answers of 10 KB of output each: a chunk or two a request, not the megabytes behind it.
    let read = bytes_read(execd.child.id()) - before;
    assert!(read < 20 * 512 * 1024, "{read} bytes read");
    kill_job(a, "lap").await;
}

/// LG11, LG39: the rest of a cut line that a reader has met stays a rest after it resumes, with the stream
/// silent: what is written of it later is not given as a line.
#[tokio::test]
async fn the_rest_of_a_cut_line_is_not_given_after_a_resume() {
    let (_execd, rest, a) = rig();
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    let more = dir.path().join("more");
    let script = format!(
        "printf 'head ' >&2; sleep 0.5; echo first; while [ ! -e {} ]; do sleep 0.02; done; \
         awk 'BEGIN{{for(i=1;i<=90000;i++)printf \"%099d\\n\",i}}'; sleep 0.5; printf 'middle ' >&2; sleep 0.5; \
         awk 'BEGIN{{for(i=1;i<=2000;i++)printf \"%099d\\n\",i}}'; while [ ! -e {} ]; do sleep 0.02; done; \
         echo tail >&2; echo whole >&2; sleep 600",
        go.display(),
        more.display()
    );
    start_in(a, "s", "lap", &script).await;
    written(a, "lap", 11).await;
    let mut cursor = get(&rest, "scope=s").await["cursor"]
        .as_str()
        .unwrap()
        .to_owned();
    std::fs::write(&go, "").unwrap();
    written(a, "lap", 9_200_018).await;
    let mut stderr = Vec::new();
    let mut read_on = |d: &Value| {
        for l in lines_of(d) {
            if l["stream"] == "stderr" {
                stderr.push(l["line"].as_str().unwrap().to_owned());
            }
        }
        d["cursor"].as_str().unwrap().to_owned()
    };
    loop {
        let d = get(&rest, &format!("scope=s&limit=700&cursor={cursor}")).await;
        cursor = read_on(&d);
        if d["more"] != true {
            break;
        }
    }
    // Caught up and resumed once more: nothing of the rest is met here.
    cursor = read_on(&get(&rest, &format!("scope=s&cursor={cursor}")).await);
    std::fs::write(&more, "").unwrap();
    written(a, "lap", 9_200_029).await;
    read_on(&get(&rest, &format!("scope=s&cursor={cursor}")).await);
    assert_eq!(stderr, ["whole"]);
    kill_job(a, "lap").await;
}

/// `real` is a `name` as the document has it, and the document is exact about it: each member it has is typed, so
/// no other shape passes in its place, no member it does not list is allowed, and each of `always` is required.
fn exact(name: &str, real: &Value, always: &[&str]) {
    assert!(is_a(name, real), "not a {name}: {real}");
    for member in real.as_object().unwrap().keys() {
        let mut wrong = real.clone();
        wrong[member] = json!([{}]);
        assert!(
            !is_a(name, &wrong),
            "{name} takes anything as `{member}`: {real}"
        );
    }
    let mut more = real.clone();
    more["unlisted"] = json!(1);
    assert!(
        !is_a(name, &more),
        "{name} takes a member it does not list: {real}"
    );
    for member in always {
        let mut less = real.clone();
        assert!(
            less.as_object_mut().unwrap().remove(*member).is_some(),
            "no `{member}`: {real}"
        );
        // With nothing left it is the heartbeat, which is a frame.
        if less != json!({}) {
            assert!(!is_a(name, &less), "{name} does without `{member}`: {real}");
        }
    }
}

/// What an entry of each type always has.
fn always(entry: &Value) -> &'static [&'static str] {
    match entry["type"].as_str().unwrap() {
        "line" => &["type", "t", "job", "run", "stream", "offset", "line"],
        "exited" => &["type", "t", "job", "run", "code"],
        "started" | "gap" => &["type", "t", "job", "run"],
        other => panic!("an entry of an unknown type: {other}"),
    }
}

/// The frames of a follow up to the first that `last` takes.
async fn frames(rest: &Rest, query: &str, last: impl Fn(&Value) -> bool) -> Vec<Value> {
    let beat = [("keepalive-ping-interval", "1")];
    let mut stream = rest
        .open("GET", &format!("/v1/logs?follow=true&{query}"), &beat, b"")
        .await;
    assert_eq!(stream.status, 200);
    let mut got = Vec::new();
    loop {
        let frame = stream.next(Duration::from_secs(30)).await.expect("open");
        let done = last(&frame);
        got.push(frame);
        if done {
            return got;
        }
    }
}

/// Every type of entry and every kind of frame, as execd writes them, against `LogEntry` and `LogsFrame`.
#[tokio::test]
async fn every_entry_and_frame_is_as_the_document_says() {
    let points = Points::new();
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    let rest = Rest::new(a, None);
    // A JSON line with a level and a message, a line over 64 KiB (given in parts) and one over 1 MiB (a search
    // leaves it out), an exit code and a signal.
    let script = r#"echo before; echo '{"level":"warn","msg":"hi"}'; echo after >&2;
        head -c 70000 /dev/zero | tr '\0' x; echo; head -c 2000000 /dev/zero | tr '\0' y; echo; exit 3"#;
    start_in(a, "s", "web", script).await;
    start_in(a, "s", "shot", "kill -TERM $$").await;
    // More than is kept: a gap.
    let flood = "awk 'BEGIN{p=sprintf(\"%85s\",\"\");for(i=1;i<=150000;i++)print i p}'";
    start_in(a, "s", "flood", flood).await;
    ended(a, "s", &["web", "shot", "flood"]).await;

    let mut entries = Vec::new();
    for q in [
        "scope=s&job=web&job=shot&since=1h",
        // Alone too: beside the long lines of `web`, its end can fall past the first answer.
        "scope=s&job=shot&since=1h",
        "scope=s&job=web&since=1h&query=level%3Awarn&context=1",
        "scope=s&job=flood&limit=5",
    ] {
        let doc = get(&rest, q).await;
        entries.extend(doc["entries"].as_array().unwrap().clone());
    }
    for kind in ["line", "started", "exited", "gap"] {
        assert!(entries.iter().any(|e| e["type"] == kind), "no {kind} entry");
    }
    for member in ["level", "message", "match", "partial", "signal", "bytes"] {
        assert!(
            entries.iter().any(|e| !e[member].is_null()),
            "no entry with {member}"
        );
    }
    for e in &entries {
        exact("LogEntry", e, always(e));
        exact("LogsFrame", e, always(e));
    }

    // A tail's first cursor frame says `before`; a heartbeat comes when there is nothing to say; a range that is
    // over says `end`; a search says what it left out.
    let mut got = frames(&rest, "scope=s&job=web&tail=3", |f| *f == json!({})).await;
    got.extend(
        frames(&rest, "scope=s&job=web&since=1h&until=0s", |f| {
            f["end"] == true
        })
        .await,
    );
    got.extend(
        frames(
            &rest,
            "scope=s&job=web&since=1h&until=0s&query=before",
            |f| f["end"] == true,
        )
        .await,
    );
    points.fail("log.nowait", nix::libc::EAGAIN);
    points.fail("log.read", nix::libc::EIO);
    got.extend(frames(&rest, "scope=s&job=web&since=1h", |f| !f["error"].is_null()).await);
    for member in ["before", "end", "skipped_long_lines", "code"] {
        assert!(
            got.iter().any(|f| f.get(member).is_some()),
            "no frame with {member}"
        );
    }
    for f in &got {
        if !f["type"].is_null() {
            exact("LogsFrame", f, always(f));
        } else if !f["cursor"].is_null() {
            exact("LogsFrame", f, &["cursor"]);
        } else if !f["error"].is_null() {
            exact("LogsFrame", f, &["error"]);
        } else {
            exact("LogsFrame", f, &[]);
        }
    }
}

/// A job whose log cannot be looked at when it ends still has every line once the disk answers again: a tail,
/// the pages back from it and a read from the start. Its newest line was written while every look failed, so the
/// time it is told apart from another job's by is one no look took in.
#[tokio::test]
async fn lines_written_while_the_log_could_not_be_read_are_in_every_read_after() {
    let points = Points::new();
    let execd = Execd::start(&[], &[points.env()]);
    let a = SocketAddr::V4(execd.addr);
    let rest = Rest::new(a, None);
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    let script = format!(
        "echo a-old; while [ ! -e {} ]; do sleep 0.01; done; echo a-late",
        go.display()
    );
    start_in(a, "s", "a", &script).await;
    let old = get(&rest, "scope=s&tail=1&follow_ms=20000").await;
    assert_eq!(texts(&old), ["a-old"]);
    // Two lines: a tail of one looks for one more, to say whether there is anything older.
    start_in(a, "s", "b", "echo b-1; echo b-2").await;
    ended(a, "s", &["b"]).await;

    for point in ["log.open", "log.nowait"] {
        points.fail(point, nix::libc::EIO);
    }
    std::fs::write(&go, "").unwrap();
    ended(a, "s", &["a"]).await;
    // The end's looks go on for a while, then give up.
    let looks = || points.count("log.open") + points.count("log.nowait");
    let (mut seen, mut since) = (looks(), Instant::now());
    while since.elapsed() < Duration::from_secs(3) {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if looks() != seen {
            (seen, since) = (looks(), Instant::now());
        }
    }
    points.clear();

    let newest = get(&rest, "scope=s&tail=1").await;
    assert_eq!(texts(&newest), ["a-late"], "{newest}");
    let mut doc = newest;
    for line in ["b-2", "b-1", "a-old"] {
        let before = doc["before"].as_str().expect("older lines");
        doc = get(&rest, &format!("scope=s&tail=1&before={before}")).await;
        assert_eq!(texts(&doc), [line], "{doc}");
    }
    assert_eq!(
        texts(&get(&rest, "scope=s&tail=2").await),
        ["b-2", "a-late"]
    );
    assert_eq!(
        texts(&get(&rest, "scope=s").await),
        ["a-old", "b-1", "b-2", "a-late"]
    );
}

/// The text of a document's lines.
fn texts(doc: &Value) -> Vec<String> {
    lines_of(doc)
        .iter()
        .map(|l| l["line"].as_str().unwrap().to_string())
        .collect()
}

/// The lines and gaps of a document, as `(job, line or lost bytes)`, in its order.
fn told(doc: &Value) -> Vec<(String, String)> {
    doc["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| {
            let what = match e["type"].as_str() {
                Some("line") => e["line"].as_str().unwrap().to_owned(),
                Some("gap") => format!("gap {}", e["bytes"]),
                _ => return None,
            };
            Some((e["job"].as_str().unwrap().to_owned(), what))
        })
        .collect()
}

/// What a read from the start tells, document after document.
async fn read_on(rest: &Rest) -> Vec<(String, String)> {
    let mut doc = get(rest, "scope=s&limit=10000").await;
    let mut all = told(&doc);
    loop {
        let cursor = doc["cursor"].as_str().unwrap().to_owned();
        doc = get(rest, &format!("scope=s&limit=10000&cursor={cursor}")).await;
        if empty(&doc) {
            return all;
        }
        all.extend(told(&doc));
    }
}

/// Every page back from `tail=n` holds at most `n` lines, and together they tell what a read from the start
/// tells: each line and each gap once, in its order.
async fn pages_back_tell_it_all(rest: &Rest, sizes: &[usize]) {
    let full = read_on(rest).await;
    assert!(
        full.iter().any(|(_, what)| what.starts_with("gap ")),
        "no loss: {full:?}"
    );
    for &n in sizes {
        let mut doc = get(rest, &format!("scope=s&tail={n}")).await;
        let mut pages = Vec::new();
        loop {
            assert!(lines_of(&doc).len() <= n, "tail={n}: {doc}");
            pages.push(told(&doc));
            let Some(before) = doc["before"].as_str() else {
                break;
            };
            assert!(pages.len() <= full.len() + 2, "tail={n}: no end");
            doc = get(rest, &format!("scope=s&tail={n}&before={before}")).await;
        }
        pages.reverse();
        assert_eq!(pages.concat(), full, "tail={n}");
    }
}

/// Wait until the file is there, in a job's script.
fn until(go: &std::path::Path) -> String {
    format!("while [ ! -e {} ]; do sleep 0.02; done", go.display())
}

/// Have the job do what `go` lets it, with its log refusing the bytes: they are lost.
async fn lose_at(points: &Points, go: &std::path::Path) {
    let tried = points.count("log.append");
    points.fail("log.append", nix::libc::ENOSPC);
    std::fs::write(go, "").unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while points.count("log.append") == tried {
        assert!(Instant::now() < deadline, "nothing was appended");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A loss at the end of a run is told by the pages back as by a read from the start, when another run's newer
/// lines fill the newest page and when the run's own lines do.
#[tokio::test]
async fn a_loss_at_a_runs_end_is_told_by_the_pages_back() {
    for other in [0, 10] {
        let points = Points::new();
        let execd = Execd::start(&[], &[points.env()]);
        let a = SocketAddr::V4(execd.addr);
        let rest = Rest::new(a, None);
        let dir = tempfile::tempdir().unwrap();
        let go = dir.path().join("go");
        let head = counted("lost", 20, false);
        let script = format!("{head}; {}; echo 0123456789abcde", until(&go));
        start_in(a, "s", "lost", &script).await;
        written(a, "lost", 151).await;
        if other > 0 {
            start_in(a, "s", "other", &counted("other", other, false)).await;
            ended(a, "s", &["other"]).await;
        }
        lose_at(&points, &go).await;
        ended(a, "s", &["lost"]).await;
        points.clear();
        pages_back_tell_it_all(&rest, &[1, 3, 7, 19, 20, 21, 100]).await;
    }
}

/// A loss in the middle of a run, a segment of its log gone: the lines before it are still reached by the pages
/// back, and its gap is on one of them, wherever a page ends among the lines that follow it. The loss far from
/// the run's end, and near it.
#[tokio::test]
async fn a_loss_in_a_runs_middle_is_told_once_by_the_pages_back() {
    for near_end in [false, true] {
        let jobs = tempfile::tempdir().unwrap();
        let execd = Execd::start(&[("EXECD_JOBS_DIR", jobs.path().to_str().unwrap())], &[]);
        let a = SocketAddr::V4(execd.addr);
        let rest = Rest::new(a, None);
        // 100 bytes a line, several segments of them.
        let write = "awk 'BEGIN{for(i=1;i<=9000;i++)printf \"%099d\\n\",i}'";
        start_in(a, "s", "lost", write).await;
        ended(a, "s", &["lost"]).await;
        let mut segments: Vec<std::path::PathBuf> = std::fs::read_dir(jobs.path())
            .unwrap()
            .flatten()
            .flat_map(|d| std::fs::read_dir(d.path()).unwrap().flatten())
            .flat_map(|d| {
                std::fs::read_dir(d.path().join("log"))
                    .into_iter()
                    .flatten()
            })
            .map(|f| f.unwrap().path())
            .filter(|p| p.file_name().unwrap().to_str().unwrap().starts_with("seg."))
            .collect();
        segments.sort();
        // The last that holds more than a few lines: what follows the one before it is more than one line.
        let last = segments
            .iter()
            .rposition(|p| p.metadata().unwrap().len() > 1024)
            .expect("segments");
        assert!(last >= 2, "{segments:?}");
        std::fs::remove_file(&segments[if near_end { last - 1 } else { 1 }]).unwrap();
        let full = read_on(&rest).await;
        let at = full.iter().position(|(_, what)| what.starts_with("gap "));
        let after = full.len() - 1 - at.expect("a loss");
        assert!(after > 1, "{after} lines after the loss");
        pages_back_tell_it_all(&rest, &[after - 1, after, after + 1, 1000]).await;
    }
}

/// LG44: a page back over far more running programs than a read holds output of (`LOADED_MAX`), each with an
/// unfinished line, is answered, and the pages down to the first give every finished line once.
/// `mut_read_ties_unbroken`: the first page is never answered.
#[tokio::test]
async fn a_page_back_over_many_running_programs_is_answered() {
    const N: usize = 240;
    let (_execd, rest, a) = rig();
    let names: Vec<String> = (0..N).map(|i| format!("p{i:03}")).collect();
    for name in &names {
        start_in(a, "s", name, "echo a; echo b; printf c; exec sleep 600").await;
    }
    // Every program has written its three pieces, the last of them no line yet.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let r = post(
            a,
            &[],
            &json!({ "command": "true", "job": { "op": "list", "scope": "s" } }),
        )
        .await;
        let rows = r.json()["jobs"].as_array().cloned().unwrap_or_default();
        if rows.iter().filter(|j| j["outputEnd"] == 5).count() == N {
            break;
        }
        assert!(Instant::now() < deadline, "the programs did not write");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut doc = get(&rest, "scope=s&tail=1").await;
    let mut lines = lines_of(&doc);
    let mut pages = 0;
    while let Some(before) = doc["before"].as_str() {
        let query = format!("scope=s&before={before}");
        doc = tokio::time::timeout(Duration::from_secs(30), get(&rest, &query))
            .await
            .expect("a page back is answered");
        lines.extend(lines_of(&doc));
        pages += 1;
        assert!(pages < 20, "the pages do not end");
    }
    let mut got: Vec<(String, String)> = lines
        .iter()
        .map(|l| {
            let of = |k: &str| l[k].as_str().unwrap().to_owned();
            (of("job"), of("line"))
        })
        .collect();
    got.sort();
    let want: Vec<(String, String)> = names
        .iter()
        .flat_map(|n| ["a", "b"].map(|l| (n.clone(), l.to_owned())))
        .collect();
    assert_eq!(got, want);
    for name in &names {
        post(
            a,
            &[],
            &json!({ "command": "true", "job": { "op": "kill", "scope": "s", "ids": [format!("log-{name}")] } }),
        )
        .await;
    }
}
