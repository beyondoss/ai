//! The `logs` op (ADR 0005, T1b; LOG1 to LOG5, LOG7, LOG8, LOG9 as far as one execd shows them), through the real
//! binary: a merge of named jobs by time, filters, a cursor that resumes exactly once, a gap when the ring evicted,
//! the `exited` event, long lines in parts, and a scope's own jobs only. The decisions are `execd_jobs::logs`
//! (`cursor_resume`, `merge_lt`; Verus), called by the reader under `src/jobs/logs`. Without the op every test here fails at its
//! first request (`unknown job op "logs"`, 400):
//!
//! ```sh
//! cargo test -p beyond-execd --test job_logs_op
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::Execd;
use support::http::post;
use support::stream::Stream;

fn addr(e: &Execd) -> SocketAddr {
    SocketAddr::V4(e.addr)
}

async fn op(a: SocketAddr, job: Value) -> support::http::Answer {
    post(a, &[], &json!({ "command": "true", "job": job })).await
}

/// Start `script` as the named job `name` (id `log-<name>`) of scope `scope`; its process group.
async fn start_in(a: SocketAddr, scope: &str, name: &str, script: &str) -> i64 {
    let r = post(
        a,
        &[],
        &json!({ "command": "sh", "args": ["-c", script],
                 "job": { "op": "start", "scope": scope, "id": format!("log-{name}"), "name": name, "hold": false } }),
    )
    .await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    r.json()["started"].as_i64().unwrap()
}

async fn start(a: SocketAddr, name: &str, script: &str) -> i64 {
    start_in(a, "s", name, script).await
}

async fn ended(a: SocketAddr, scope: &str, names: &[&str]) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let r = op(a, json!({ "op": "list", "scope": scope })).await;
        let rows = r.json()["jobs"].as_array().cloned().unwrap_or_default();
        let done = names.iter().all(|n| {
            rows.iter()
                .any(|j| j["id"] == format!("log-{n}") && j["state"] == "ended")
        });
        if done {
            return;
        }
        assert!(Instant::now() < deadline, "{names:?} did not end");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// What one answer carried.
struct Got {
    status: u16,
    lines: Vec<Value>,
    events: Vec<Value>,
    cursor: Option<String>,
    body: String,
}

fn sort_frames(frames: Vec<Value>) -> (Vec<Value>, Vec<Value>, Option<String>) {
    let (mut lines, mut events, mut cursor) = (Vec::new(), Vec::new(), None);
    for f in frames {
        if f.get("cursor").is_some() {
            cursor = f["cursor"].as_str().map(str::to_string);
        } else if f["type"] == "line" {
            lines.push(f);
        } else if f.get("type").is_some() {
            events.push(f);
        } else {
            panic!("a frame that is neither an entry nor a cursor: {f}");
        }
    }
    (lines, events, cursor)
}

async fn logs_with(a: SocketAddr, headers: &[(&str, &str)], mut job: Value) -> Got {
    job["op"] = json!("logs");
    let r = post(a, headers, &json!({ "command": "true", "job": job })).await;
    let body = String::from_utf8_lossy(&r.body).to_string();
    if r.status != 200 {
        return Got {
            status: r.status,
            lines: vec![],
            events: vec![],
            cursor: None,
            body,
        };
    }
    let (lines, events, cursor) = sort_frames(r.frames());
    Got {
        status: 200,
        lines,
        events,
        cursor,
        body,
    }
}

async fn logs(a: SocketAddr, job: Value) -> Got {
    let g = logs_with(a, &[], job).await;
    assert_eq!(g.status, 200, "{}", g.body);
    g
}

/// The numbers of `name`'s lines (`<name>#<n>`) in the order they came.
fn numbers(lines: &[Value], name: &str) -> Vec<u64> {
    lines
        .iter()
        .filter(|l| l["job"] == name)
        .map(|l| {
            let t = l["line"].as_str().unwrap();
            let rest = t
                .find(&format!("{name}#"))
                .map(|i| &t[i + name.len() + 1..])
                .unwrap_or_else(|| panic!("a line of {name} that is not numbered: {t:?}"));
            rest.chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse()
                .unwrap()
        })
        .collect()
}

fn exactly(label: &str, got: &[u64], from: u64, to: u64) {
    let want: Vec<u64> = (from..=to).collect();
    if got != want.as_slice() {
        let at = got
            .iter()
            .zip(&want)
            .position(|(g, w)| g != w)
            .unwrap_or(got.len().min(want.len()));
        panic!(
            "{label}: {} lines, want {}; first difference at position {at}: got {:?}, want {:?}",
            got.len(),
            want.len(),
            got.get(at),
            want.get(at)
        );
    }
}

fn counted(name: &str, n: u64, stderr: bool) -> String {
    let to = if stderr { " >&2" } else { "" };
    format!("i=1; while [ $i -le {n} ]; do echo \"{name}#$i\"{to}; i=$((i+1)); done")
}

fn kinds(events: &[Value], kind: &str) -> Vec<Value> {
    events
        .iter()
        .filter(|e| e["type"] == kind)
        .cloned()
        .collect()
}

/// LOG1: four servers (one on stderr), every line once and in order per server, the lines in time order, each
/// run's `started` and `exited` once and no gap; the answer ends with a cursor frame.
#[tokio::test]
async fn four_jobs_merge_exactly_once_in_time_order() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    const N: u64 = 3000;
    let names = ["web", "worker", "db", "api"];
    for n in names {
        start(a, n, &counted(n, N, n == "db")).await;
    }
    ended(a, "s", &names).await;
    let g = logs(a, json!({ "scope": "s" })).await;
    for n in names {
        exactly(n, &numbers(&g.lines, n), 1, N);
    }
    assert_eq!(g.lines.len() as u64, 4 * N);
    // P2: one list in time order (fixed-width RFC 3339, so text order is time order).
    let times: Vec<String> = g
        .body
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter_map(|f| f["t"].as_str().map(str::to_string))
        .collect();
    assert_eq!(times.len() as u64, 4 * N + 8);
    assert!(
        times.windows(2).all(|w| w[0] <= w[1]),
        "the entries are not in time order"
    );
    for l in &g.lines {
        assert_eq!(
            l["stream"],
            if l["job"] == "db" { "stderr" } else { "stdout" }
        );
        assert_eq!(l["run"], 1);
    }
    assert_eq!(kinds(&g.events, "started").len(), 4, "{:?}", g.events);
    let exits = kinds(&g.events, "exited");
    assert_eq!(exits.len(), 4, "{:?}", g.events);
    assert!(exits.iter().all(|e| e["code"] == 0));
    assert!(kinds(&g.events, "gap").is_empty());
    assert!(g.cursor.is_some(), "the answer ends with a cursor frame");
}

/// LOG2: `names` answers exactly those jobs' lines, `stream` exactly one stream's.
#[tokio::test]
async fn names_and_streams_isolate_exactly() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    for (n, err) in [("web", false), ("api", false), ("db", true)] {
        start(a, n, &counted(n, 500, err)).await;
    }
    ended(a, "s", &["web", "api", "db"]).await;
    let only = logs(a, json!({ "scope": "s", "names": ["api"] })).await;
    exactly("api", &numbers(&only.lines, "api"), 1, 500);
    assert_eq!(only.lines.len(), 500);
    let two = logs(a, json!({ "scope": "s", "names": ["api", "db"] })).await;
    assert_eq!(two.lines.len(), 1000);
    let se = logs(a, json!({ "scope": "s", "stream": "stderr" })).await;
    assert!(
        se.lines
            .iter()
            .all(|l| l["job"] == "db" && l["stream"] == "stderr")
    );
    exactly("db", &numbers(&se.lines, "db"), 1, 500);
    let so = logs(a, json!({ "scope": "s", "stream": "stdout" })).await;
    assert_eq!(so.lines.len(), 1000);
    let bad = logs_with(a, &[], json!({ "scope": "s", "stream": "both-ish" })).await;
    assert_eq!(bad.status, 400);
}

/// LOG3: a `field:value` of `query` matches that field of a JSON line and nothing else (not a line that only says the
/// word, not a line that is not JSON); a word is found in the text, ANSI escapes ignored and returned.
#[tokio::test]
async fn a_query_matches_fields_and_words_past_escapes() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    let script = r#"i=1; while [ $i -le 600 ]; do
 if [ $((i % 97)) -eq 0 ]; then l=error; else l=info; fi
 m="api#$i"; if [ $l = info ] && [ $((i % 53)) -eq 0 ]; then m="api#$i error"; fi
 printf '{"level":"%s","msg":"%s"}\n' "$l" "$m"
 i=$((i+1)); done
echo "level=error api#601 not json"
echo '{"level":{"nested":"error"},"msg":"api#602"}'
printf 'api#603 \033[31mboom\033[0m\n'
printf 'api#604 bo\033[1mom\n'"#;
    start(a, "api", script).await;
    ended(a, "s", &["api"]).await;
    let wh = logs(a, json!({ "scope": "s", "query": "level:error" })).await;
    let want: Vec<u64> = (1..=600).filter(|i| i % 97 == 0).collect();
    assert_eq!(numbers(&wh.lines, "api"), want);
    assert!(
        wh.lines
            .iter()
            .all(|l| l["line"].as_str().unwrap().contains(r#""level":"error""#))
    );
    let sub = logs(a, json!({ "scope": "s", "query": "error" })).await;
    let mut want: Vec<u64> = (1..=600).filter(|i| i % 97 == 0 || i % 53 == 0).collect();
    want.extend([601, 602]);
    assert_eq!(numbers(&sub.lines, "api"), want);
    let esc = logs(a, json!({ "scope": "s", "query": "boom" })).await;
    assert_eq!(numbers(&esc.lines, "api"), vec![603, 604]);
    let raw = esc.lines[0]["line"].as_str().unwrap();
    assert!(
        raw.contains('\u{1b}'),
        "the line keeps its escapes: {raw:?}"
    );
    // Both together: the field and the text.
    let both = logs(a, json!({ "scope": "s", "query": "level:info error" })).await;
    let want: Vec<u64> = (1..=600).filter(|i| i % 53 == 0 && i % 97 != 0).collect();
    assert_eq!(numbers(&both.lines, "api"), want);
}

/// LOG4 (resume): a query cut by `limit` and resumed by its cursor, again and again, gives every line once; a
/// cursor of a finished query reads nothing more.
#[tokio::test]
async fn a_cursor_resumes_with_no_duplicate_and_no_line_missing() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    const N: u64 = 2000;
    for n in ["web", "db"] {
        start(a, n, &counted(n, N, n == "db")).await;
    }
    ended(a, "s", &["web", "db"]).await;
    let mut all: Vec<Value> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut rounds = 0;
    loop {
        let mut q = json!({ "scope": "s", "limit": 211 });
        if let Some(c) = &cursor {
            q["cursor"] = json!(c);
        }
        let g = logs(a, q).await;
        cursor = g.cursor.clone();
        if g.lines.is_empty() {
            break;
        }
        all.extend(g.lines);
        rounds += 1;
        assert!(rounds < 100);
    }
    exactly("web", &numbers(&all, "web"), 1, N);
    exactly("db", &numbers(&all, "db"), 1, N);
    // The same cursor again: still nothing.
    let again = logs(a, json!({ "scope": "s", "cursor": cursor.unwrap() })).await;
    assert!(
        again.lines.is_empty() && again.events.is_empty(),
        "{:?}",
        again.events
    );
    // A cursor that is not one this endpoint gave is 400.
    let junk = logs_with(a, &[], json!({ "scope": "s", "cursor": "!!" })).await;
    assert_eq!(junk.status, 400);
}

/// LG2-mark (L7): a cursor taken during run 1 of a name, read after run 1 was removed and the name started again,
/// never takes a line of the new run for an old one. The new run is run 2 (never 1 again), so its first line is
/// `(web, 2, stdout, 0)`, not the `(web, 1, stdout, 0)` the cursor was past; the read says the run started and
/// gives every line of it. Red under `mut_mark_take_lowers` and `mut_name_run_reused` (the new run is run 1, and
/// a consumer that keeps `(scope, name, run, stream, offset)` drops its lines).
#[tokio::test]
async fn a_cursor_of_a_removed_run_never_continues_into_the_next() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    start(a, "web", &counted("web", 50, false)).await;
    ended(a, "s", &["web"]).await;
    let old = logs(a, json!({ "scope": "s" })).await;
    exactly("old", &numbers(&old.lines, "web"), 1, 50);
    assert!(old.lines.iter().all(|l| l["run"] == 1));
    let cursor = old.cursor.clone().unwrap();
    let r = op(
        a,
        json!({ "op": "remove", "scope": "s", "ids": ["log-web"] }),
    )
    .await;
    assert_eq!(r.status, 200);
    start(a, "web", &counted("web", 60, false)).await;
    ended(a, "s", &["web"]).await;
    let new = logs(a, json!({ "scope": "s", "cursor": cursor })).await;
    assert!(
        new.lines.iter().all(|l| l["run"] == 2),
        "a line of the new run carries an old run number: {:?}",
        new.lines.first()
    );
    exactly("new", &numbers(&new.lines, "web"), 1, 60);
    assert_eq!(kinds(&new.events, "started").len(), 1, "{:?}", new.events);
}

/// LOG4 (follow): a follower cut at random points and resumed by the last cursor frame it saw sees every line
/// once, new lines as they are written (no polling: the follow is woken by the write).
#[tokio::test]
async fn a_follower_cut_and_resumed_sees_every_line_once() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    const N: u64 = 3000;
    start(
        a,
        "web",
        &format!(
            "i=1; while [ $i -le {N} ]; do echo \"web#$i\"; if [ $((i % 100)) -eq 0 ]; then sleep 0.02; fi; i=$((i+1)); done; sleep 0.3"
        ),
    )
    .await;
    let mut seen: Vec<Value> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut cuts = 0;
    let deadline = Instant::now() + Duration::from_secs(60);
    while numbers(&seen, "web").len() < N as usize {
        assert!(Instant::now() < deadline, "the follower never saw it all");
        let mut q = json!({ "op": "logs", "scope": "s", "follow": true });
        if let Some(c) = &cursor {
            q["cursor"] = json!(c);
        }
        let mut s = Stream::open(a, &[], &json!({ "command": "true", "job": q })).await;
        assert_eq!(s.status, 200);
        // Read until this many lines, then drop the connection: what came after its last cursor frame is not counted.
        let want = (250 + (cuts * 37) % 400).min(N as usize - seen.len());
        let frames = s
            .frames_until(Duration::from_secs(10), |f| {
                f.iter().filter(|x| x["type"] == "line").count() >= want
            })
            .await;
        drop(s);
        let (lines, _, cur) = sort_frames_committed(frames);
        if let Some(c) = cur {
            seen.extend(lines);
            cursor = Some(c);
        }
        cuts += 1;
    }
    exactly("web", &numbers(&seen, "web"), 1, N);
    assert!(cuts > 2, "the follower was cut {cuts} times");
}

/// The lines and events up to the last cursor frame, and that frame.
fn sort_frames_committed(frames: Vec<Value>) -> (Vec<Value>, Vec<Value>, Option<String>) {
    let Some(last) = frames.iter().rposition(|f| f.get("cursor").is_some()) else {
        return (vec![], vec![], None);
    };
    sort_frames(frames[..=last].to_vec())
}

/// LOG5: execd crashed mid-write and restarted: the job's lines before and after are one sequence, resumed by the
/// cursor from before the crash, with no gap and no duplicate.
#[tokio::test]
async fn a_restart_mid_write_loses_and_repeats_nothing() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let flag = state.path().join("go");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = addr(&first);
    let script = format!(
        "i=1; while [ $i -le 400 ]; do echo \"web#$i\"; i=$((i+1)); done; while [ ! -e {} ]; do sleep 0.05; done; while [ $i -le 1200 ]; do echo \"web#$i\"; i=$((i+1)); done; exec sleep 300",
        flag.display()
    );
    start(a1, "web", &script).await;
    // Read what is there (400 lines, a cursor), then crash execd.
    let deadline = Instant::now() + Duration::from_secs(20);
    let before = loop {
        let g = logs(a1, json!({ "scope": "s" })).await;
        if g.lines.len() == 400 {
            break g;
        }
        assert!(Instant::now() < deadline, "{} lines", g.lines.len());
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    // Give the ledger its save of the job, then crash.
    tokio::time::sleep(Duration::from_millis(400)).await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    std::fs::write(&flag, b"").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    let second = Execd::start(&settings, &[]);
    let a2 = addr(&second);
    let mut all = before.lines.clone();
    let mut cursor = before.cursor.clone();
    let deadline = Instant::now() + Duration::from_secs(30);
    while numbers(&all, "web").len() < 1200 {
        assert!(Instant::now() < deadline, "{} lines", all.len());
        let mut q = json!({ "scope": "s" });
        q["cursor"] = json!(cursor.clone().unwrap());
        let g = logs_with(a2, &[], {
            q["op"] = json!("logs");
            q
        })
        .await;
        if g.status != 200 {
            let row = op(a2, json!({ "op": "list", "scope": "s" })).await;
            let rd = op(
                a2,
                json!({ "op": "read", "scope": "s", "id": "log-web", "offset": 0, "max": 16 }),
            )
            .await;
            panic!(
                "{} [cursor {:?}] [list {}] [read {}] [execd: {}]",
                g.body,
                cursor,
                String::from_utf8_lossy(&row.body),
                String::from_utf8_lossy(&rd.body)
                    .chars()
                    .take(400)
                    .collect::<String>(),
                second.log()
            );
        }
        assert!(kinds(&g.events, "gap").is_empty(), "a gap: {:?}", g.events);
        assert!(
            kinds(&g.events, "started").is_empty(),
            "the same run is not started again: {:?}",
            g.events
        );
        all.extend(g.lines);
        cursor = g.cursor;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    exactly("web", &numbers(&all, "web"), 1, 1200);
    // The job lived through the restart (it is running now), and one run is told started once, in the first execd only.
    op(
        a2,
        json!({ "op": "kill", "scope": "s", "ids": ["log-web"], "grace_ms": 200 }),
    )
    .await;
}

/// LOG7: a flood past the ring: one `gap` event whose `bytes` is exactly the distance to the first line kept
/// (which is that line's offset), then the surviving suffix, each line once.
#[tokio::test]
async fn an_evicted_range_is_one_gap_with_the_exact_byte_count() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    // `flood#NNNNNNN`, 85 x and the newline: 13 + 85 + 1 bytes.
    const LINE: u64 = 99;
    const TOTAL: u64 = 150_000; // 15 MB: past the 8 MiB floor
    let script = format!(
        "awk 'BEGIN{{p=sprintf(\"%85s\",\"\");gsub(/ /,\"x\",p);for(i=1;i<={TOTAL};i++)printf \"flood#%07d%s\\n\",i,p}}'"
    );
    start(a, "flood", &script).await;
    ended(a, "s", &["flood"]).await;
    let g = logs(a, json!({ "scope": "s", "names": ["flood"] })).await;
    let gaps = kinds(&g.events, "gap");
    let got = numbers(&g.lines, "flood");
    let first = got[0];
    assert_eq!(
        gaps.len(),
        1,
        "{:?}: the first line kept is #{first}",
        g.events
    );
    assert_eq!(gaps[0]["bytes"], (first - 1) * LINE);
    assert_eq!(g.lines[0]["offset"], (first - 1) * LINE);
    exactly("flood", &got, first, TOTAL);
    // The gap comes before the line it precedes.
    let pos = g.body.find(r#""type":"gap""#).unwrap();
    assert!(pos < g.body.find(r#""type":"line""#).unwrap());
    // Resumed from the answer's cursor, nothing is repeated and no gap is said again.
    let again = logs(
        a,
        json!({ "scope": "s", "names": ["flood"], "cursor": g.cursor.unwrap() }),
    )
    .await;
    assert!(again.lines.is_empty() && kinds(&again.events, "gap").is_empty());
}

/// A ring edge on a line start: every line is 64 bytes, so a chunk (64 KiB) ends on a newline and the line at
/// the ring's first byte is whole. It is served, and the gap is exactly the evicted bytes, no more.
#[tokio::test]
async fn a_line_at_the_ring_edge_is_served_and_the_gap_counts_only_what_was_evicted() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    const TOTAL: u64 = 200_000; // 12.8 MB: past the 8 MiB floor
    let script = format!(
        "awk 'BEGIN{{p=sprintf(\"%50s\",\"\");gsub(/ /,\"x\",p);for(i=1;i<={TOTAL};i++)printf \"flood#%07d%s\\n\",i,p}}'"
    );
    start(a, "flood", &script).await;
    ended(a, "s", &["flood"]).await;
    let g = logs(a, json!({ "scope": "s", "names": ["flood"] })).await;
    let gaps = kinds(&g.events, "gap");
    assert_eq!(gaps.len(), 1, "{:?}", g.events);
    let first = gaps[0]["bytes"].as_u64().unwrap();
    assert_eq!(
        first % 65_536,
        0,
        "the first line served is at the ring's edge"
    );
    exactly("flood", &numbers(&g.lines, "flood"), first / 64 + 1, TOTAL);
}

/// LOG5 at the ring's edge: every line is 64 bytes, so the chunk before the ring's base ended on a newline and the
/// line at the base is whole. After execd restarts the ring is read from disk, and it decides exactly as it did live
/// (`chunks.ends`): the line at the base is served and the gap is exactly the evicted bytes, not a line more.
#[tokio::test]
async fn a_line_at_the_ring_edge_is_served_after_a_restart_too() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = addr(&first);
    const TOTAL: u64 = 200_000; // 12.8 MB: past the 8 MiB floor
    let script = format!(
        "awk 'BEGIN{{p=sprintf(\"%50s\",\"\");gsub(/ /,\"x\",p);for(i=1;i<={TOTAL};i++)printf \"flood#%07d%s\\n\",i,p}}'; exec sleep 300"
    );
    start(a1, "flood", &script).await;
    let check = |g: &Got, when: &str| {
        let gaps = kinds(&g.events, "gap");
        assert_eq!(gaps.len(), 1, "{when}: {:?}", g.events);
        let first = gaps[0]["bytes"].as_u64().unwrap();
        assert_eq!(
            first % 65_536,
            0,
            "{when}: the first line served is at the ring's edge"
        );
        exactly("flood", &numbers(&g.lines, "flood"), first / 64 + 1, TOTAL);
        first
    };
    // The writer is done once its last line is in the ring: a read that starts before it could keep up with it
    // (no gap) or fall behind it (gaps of what it evicted meanwhile); one that starts after sees a still ring.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // The newest line, not a search for it: a search stops at its time budget, on a slow machine before it is there.
        let g = logs(a1, json!({ "scope": "s", "names": ["flood"], "tail": 1 })).await;
        if numbers(&g.lines, "flood").last() == Some(&TOTAL) {
            break;
        }
        assert!(Instant::now() < deadline, "the flood never finished");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let live = logs(a1, json!({ "scope": "s", "names": ["flood"] })).await;
    let edge = check(&live, "before the restart");
    // Give the ledger its save of the job, then crash.
    tokio::time::sleep(Duration::from_millis(400)).await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    let second = Execd::start(&settings, &[]);
    let a2 = addr(&second);
    let g = logs(a2, json!({ "scope": "s", "names": ["flood"] })).await;
    assert_eq!(g.status, 200, "{} [execd: {}]", g.body, second.log());
    assert_eq!(
        check(&g, "after the restart"),
        edge,
        "[execd: {}]",
        second.log()
    );
    op(
        a2,
        json!({ "op": "kill", "scope": "s", "ids": ["log-flood"], "grace_ms": 200 }),
    )
    .await;
}

/// A gap is told once however the read is cut: stdout's lines are given (the gap told) while stderr is still
/// skipping the fragment of a line cut at the ring's edge, and a cursor taken there resumes without the gap.
#[tokio::test]
async fn a_gap_is_told_once_across_resumes() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    const TOTAL: u64 = 150_000;
    // An unfinished line on stderr that the ring then evicts, ended at the very end: its tail is the fragment.
    let script = format!(
        "head -c 100000 /dev/zero | tr '\\0' e >&2; awk 'BEGIN{{p=sprintf(\"%85s\",\"\");gsub(/ /,\"x\",p);for(i=1;i<={TOTAL};i++)printf \"flood#%07d%s\\n\",i,p}}'; echo tail >&2"
    );
    start(a, "flood", &script).await;
    ended(a, "s", &["flood"]).await;
    let (mut cursor, mut gaps, mut got) = (None::<String>, 0, Vec::new());
    for _ in 0..200 {
        let mut q = json!({ "scope": "s", "names": ["flood"], "limit": 5000 });
        if let Some(c) = &cursor {
            q["cursor"] = json!(c);
        }
        let g = logs(a, q).await;
        gaps += kinds(&g.events, "gap").len();
        assert!(
            g.lines.iter().all(|l| l["stream"] == "stdout"),
            "the stderr fragment was served"
        );
        if g.lines.is_empty() {
            break;
        }
        got.extend(numbers(&g.lines, "flood"));
        cursor = g.cursor;
    }
    assert_eq!(gaps, 1, "the gap was told {gaps} times");
    let first = got[0];
    assert!(first > 1, "the ring evicted lines");
    exactly("flood", &got, first, TOTAL);
}

/// LOG8: a job killed with `SIGKILL`: `exited` once, code 137 and signal 9, after its last line; a resume does not
/// say it again.
#[tokio::test]
async fn a_killed_job_is_one_exited_event_with_its_last_lines() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    let pgid = start(
        a,
        "crash",
        "i=1; while [ $i -le 200 ]; do echo \"crash#$i\"; i=$((i+1)); done; exec sleep 3600",
    )
    .await;
    // Running: its lines are there, and no `exited`.
    let deadline = Instant::now() + Duration::from_secs(20);
    let live = loop {
        let g = logs(a, json!({ "scope": "s" })).await;
        if g.lines.len() == 200 {
            break g;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(kinds(&live.events, "exited").is_empty());
    nix::sys::signal::killpg(
        nix::unistd::Pid::from_raw(i32::try_from(pgid).unwrap()),
        nix::sys::signal::Signal::SIGKILL,
    )
    .unwrap();
    ended(a, "s", &["crash"]).await;
    let g = logs(
        a,
        json!({ "scope": "s", "cursor": live.cursor.clone().unwrap() }),
    )
    .await;
    let exits = kinds(&g.events, "exited");
    assert_eq!(exits.len(), 1, "{:?}", g.events);
    assert_eq!(
        (exits[0]["code"].clone(), exits[0]["signal"].clone()),
        (json!(137), json!(9))
    );
    assert!(g.lines.is_empty(), "nothing after the 200 the cursor had");
    let all = logs(a, json!({ "scope": "s" })).await;
    exactly("crash", &numbers(&all.lines, "crash"), 1, 200);
    let after = logs(a, json!({ "scope": "s", "cursor": g.cursor.unwrap() })).await;
    assert!(
        after.events.is_empty() && after.lines.is_empty(),
        "{:?}",
        after.events
    );
}

/// L10: a line over 64 KiB is parts of at most 64 KiB, each at its own offset, every part but the last `partial`,
/// and the parts together are the line.
#[tokio::test]
async fn a_long_line_is_parts_and_never_cut() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    start(
        a,
        "big",
        "echo before; head -c 200000 /dev/zero | tr '\\0' x; echo; echo after",
    )
    .await;
    ended(a, "s", &["big"]).await;
    let g = logs(a, json!({ "scope": "s" })).await;
    let texts: Vec<&str> = g
        .lines
        .iter()
        .map(|l| l["line"].as_str().unwrap())
        .collect();
    assert_eq!(texts[0], "before");
    assert_eq!(*texts.last().unwrap(), "after");
    let parts: Vec<&Value> = g.lines[1..g.lines.len() - 1].iter().collect();
    assert_eq!(
        parts.len(),
        4,
        "200000 bytes are 3 parts of 65536 and one of 3392"
    );
    let mut offset = "before\n".len() as u64;
    for (i, p) in parts.iter().enumerate() {
        let last = i == parts.len() - 1;
        assert_eq!(p["offset"], offset);
        assert_eq!(p.get("partial").is_some(), !last, "part {i}: {p}");
        if !last {
            assert_eq!(p["partial"], true);
        }
        let len = p["line"].as_str().unwrap().len();
        assert_eq!(len, if last { 3392 } else { 65536 });
        offset += len as u64;
    }
    assert!(g.lines[0].get("partial").is_none());
}

/// LOG9 (execd's part): a request sees its own scope, and a name that is another scope's job answers nothing;
/// `all_scopes` is refused where the embedder gave no grant.
#[tokio::test]
async fn a_scope_sees_only_its_own_jobs() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    start_in(a, "s", "web", &counted("web", 200, false)).await;
    start_in(a, "t", "cache", &counted("cache", 200, false)).await;
    ended(a, "s", &["web"]).await;
    ended(a, "t", &["cache"]).await;
    let mine = logs(a, json!({ "scope": "s" })).await;
    assert!(mine.lines.iter().all(|l| l["job"] == "web"));
    exactly("web", &numbers(&mine.lines, "web"), 1, 200);
    let theirs = logs(a, json!({ "scope": "t" })).await;
    assert!(theirs.lines.iter().all(|l| l["job"] == "cache"));
    let cross = logs(a, json!({ "scope": "s", "names": ["cache"] })).await;
    assert!(cross.lines.is_empty() && cross.events.is_empty());
    // A cursor of another scope's query is refused, with its own code.
    let c = logs(a, json!({ "scope": "t" })).await.cursor.unwrap();
    let foreign = logs_with(a, &[], json!({ "scope": "s", "cursor": c })).await;
    assert_eq!(foreign.status, 400, "{}", foreign.body);
    assert!(
        foreign.body.contains("cursor_query_mismatch"),
        "{}",
        foreign.body
    );
    // No grant: all_scopes is a refusal, never a narrowing.
    let all = logs_with(a, &[], json!({ "scope": "s", "all_scopes": true })).await;
    assert_eq!(all.status, 403, "{}", all.body);
}

/// What a cursor's text says.
fn cursor_doc(cursor: &str) -> Value {
    use base64::Engine as _;
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .unwrap();
    serde_json::from_slice(&raw).unwrap()
}

/// P11: a finished run that was read costs the cursor nothing, and a running one one entry.
#[tokio::test]
async fn p11_a_cursor_names_only_the_runs_still_open() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    for i in 0..20 {
        let n = format!("done{i}");
        start(a, &n, "echo x").await;
        ended(a, "s", &[&n]).await;
    }
    let g = logs(a, json!({ "scope": "s" })).await;
    assert_eq!(g.lines.len(), 20);
    let doc = cursor_doc(g.cursor.as_deref().unwrap());
    assert_eq!(doc["v"], 4);
    assert_eq!(doc["o"], json!([]), "{doc}");
    start(a, "live", "echo y; exec sleep 60").await;
    let deadline = Instant::now() + Duration::from_secs(20);
    let g = loop {
        let g = logs(a, json!({ "scope": "s" })).await;
        if g.lines.len() == 21 {
            break g;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let doc = cursor_doc(g.cursor.as_deref().unwrap());
    assert_eq!(doc["o"].as_array().unwrap().len(), 1, "{doc}");
}

/// Each entry of an answer as `(type, run, code)`.
fn shape(body: &str) -> Vec<(String, u64, Option<i64>)> {
    body.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|f| f.get("type").is_some())
        .map(|f| {
            (
                f["type"].as_str().unwrap().to_string(),
                f["run"].as_u64().unwrap(),
                f["code"].as_i64(),
            )
        })
        .collect()
}

/// P2, P9: a program that crashes and restarts five times is one list in the order it happened, each exit with its
/// code after that run's last line and before the next run's start, in a read and in a tail.
#[tokio::test]
async fn p9_crashes_and_restarts_show_in_place() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    let mut want = Vec::new();
    for run in 1..=5u64 {
        let script = format!("echo a; echo b >&2; exit {run}");
        let r = post(
            a,
            &[],
            &json!({ "command": "sh", "args": ["-c", script],
                     "job": { "op": "start", "scope": "s", "id": format!("app{run}"), "name": "app", "hold": false } }),
        )
        .await;
        assert_eq!(r.status, 200);
        let deadline = Instant::now() + Duration::from_secs(20);
        while !shape(&logs(a, json!({ "scope": "s" })).await.body).contains(&(
            "exited".into(),
            run,
            Some(run as i64),
        )) {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        want.extend([
            ("started".to_string(), run, None),
            ("line".to_string(), run, None),
            ("line".to_string(), run, None),
            ("exited".to_string(), run, Some(run as i64)),
        ]);
    }
    let all = logs(a, json!({ "scope": "s" })).await;
    assert_eq!(shape(&all.body), want, "{}", all.body);
    let tail = logs(a, json!({ "scope": "s", "tail": 3 })).await;
    // The newest three lines begin with run 4's last.
    assert_eq!(shape(&tail.body), want[14..], "{}", tail.body);
}

/// P9, P12: a job that failed without a word is in a tail, and one with no name is listed and selected by its id.
#[tokio::test]
async fn p12_silent_and_unnamed_jobs_are_listed() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    start(a, "web", "echo hello").await;
    ended(a, "s", &["web"]).await;
    start(a, "mute", "exit 3").await;
    ended(a, "s", &["mute"]).await;
    let r = post(
        a,
        &[],
        &json!({ "command": "sh", "args": ["-c", "echo nameless"],
                 "job": { "op": "start", "scope": "s", "id": "log-anon", "hold": false } }),
    )
    .await;
    assert_eq!(r.status, 200);
    ended(a, "s", &["anon"]).await;
    let t = logs(a, json!({ "scope": "s", "tail": 1 })).await;
    assert_eq!(t.lines.len(), 1);
    assert_eq!(t.lines[0]["job"], "log-anon", "{}", t.body);
    assert_eq!(t.lines[0]["run"], 0);
    let only = logs(a, json!({ "scope": "s", "names": ["log-anon"] })).await;
    assert_eq!(only.lines.len(), 1, "{}", only.body);
    // With no line that matches, the tail is everything kept: the silent failure among it.
    let none = logs(
        a,
        json!({ "scope": "s", "tail": 5, "query": "\"no such text\"" }),
    )
    .await;
    let mute = kinds(&none.events, "exited")
        .into_iter()
        .find(|e| e["job"] == "mute")
        .unwrap_or_else(|| panic!("{}", none.body));
    assert_eq!(mute["code"], 3);
}

// ---- `tail` (LG12) ----

/// `got` is exactly the newest `n` of `full`, the same lines in the same order.
fn newest(full: &[Value], got: &[Value], n: usize) {
    let want = &full[full.len().saturating_sub(n)..];
    assert_eq!(got.len(), want.len(), "tail {n}");
    assert!(
        got == want,
        "tail {n} is not the newest {n} lines of the merge"
    );
}

/// The entry frames of an answer, in order.
fn entries(body: &str) -> Vec<Value> {
    body.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|f| f.get("type").is_some())
        .collect()
}

/// P4, P9: `tail: n` is every entry of the read from the oldest of the newest `n` lines on, and everything when
/// there are no more than `n` lines; the cursor continues after it.
#[tokio::test]
async fn p4_tail_is_the_newest_n_of_the_list() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    start(a, "early", &counted("early", 3, false)).await;
    ended(a, "s", &["early"]).await;
    for (n, err) in [("web", false), ("db", true)] {
        start(a, n, &counted(n, 400, err)).await;
    }
    ended(a, "s", &["web", "db"]).await;
    let full = logs(a, json!({ "scope": "s" })).await;
    assert_eq!(full.lines.len(), 803);
    let all = entries(&full.body);
    for n in [1usize, 7, 500, 803, 10_000] {
        let t = logs(a, json!({ "scope": "s", "tail": n })).await;
        newest(&full.lines, &t.lines, n);
        let from = if n >= full.lines.len() {
            0
        } else {
            let oldest = &full.lines[full.lines.len() - n];
            all.iter().position(|e| e == oldest).unwrap()
        };
        assert_eq!(entries(&t.body), all[from..], "tail {n}");
        let next = logs(a, json!({ "scope": "s", "cursor": t.cursor.unwrap() })).await;
        assert!(
            next.lines.is_empty() && next.events.is_empty(),
            "{}",
            next.body
        );
    }
}

/// The filters are applied first: `tail` counts the lines that pass them.
#[tokio::test]
async fn tail_counts_the_lines_that_pass_the_filters() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    for (n, err) in [("web", false), ("db", true)] {
        start(a, n, &counted(n, 3000, err)).await;
    }
    ended(a, "s", &["web", "db"]).await;
    for q in [
        json!({ "scope": "s", "query": "7" }),
        json!({ "scope": "s", "stream": "stderr" }),
        json!({ "scope": "s", "names": ["web"], "query": "#29" }),
    ] {
        let full = logs(a, q.clone()).await;
        let mut t = q.clone();
        t["tail"] = json!(5);
        let got = logs(a, t).await;
        newest(&full.lines, &got.lines, 5);
    }
}

/// A running job: the tail is its complete lines, and the cursor gives exactly what came after, the line that was
/// unterminated included, once.
#[tokio::test]
async fn tail_then_the_cursor_gives_exactly_what_came_after() {
    let dir = tempfile::tempdir().unwrap();
    let flag = dir.path().join("go");
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    let script = format!(
        "{}; printf 'web#51 ha'; while [ ! -e {} ]; do sleep 0.02; done; echo lf; i=52; while [ $i -le 80 ]; do echo \"web#$i\"; i=$((i+1)); done",
        counted("web", 50, false),
        flag.display()
    );
    start(a, "web", &script).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    let t = loop {
        let t = logs(a, json!({ "scope": "s", "tail": 5 })).await;
        if t.lines.last().is_some_and(|l| l["line"] == "web#50") {
            break t;
        }
        assert!(Instant::now() < deadline, "{}", t.body);
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    exactly("web", &numbers(&t.lines, "web"), 46, 50);
    assert!(kinds(&t.events, "exited").is_empty());
    std::fs::write(&flag, b"").unwrap();
    ended(a, "s", &["web"]).await;
    let next = logs(a, json!({ "scope": "s", "cursor": t.cursor.unwrap() })).await;
    exactly("web", &numbers(&next.lines, "web"), 51, 80);
    assert_eq!(next.lines[0]["line"], "web#51 half");
    assert!(kinds(&next.events, "started").is_empty());
    assert_eq!(kinds(&next.events, "exited").len(), 1);
}

/// With `follow`, the tail is followed by the lines as they are written, each once.
#[tokio::test]
async fn tail_with_follow_goes_on_live() {
    let dir = tempfile::tempdir().unwrap();
    let flag = dir.path().join("go");
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    let script = format!(
        "{}; while [ ! -e {} ]; do sleep 0.02; done; i=31; while [ $i -le 60 ]; do echo \"web#$i\"; i=$((i+1)); done; exec sleep 60",
        counted("web", 30, false),
        flag.display()
    );
    start(a, "web", &script).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while logs(a, json!({ "scope": "s" })).await.lines.len() < 30 {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let q = json!({ "op": "logs", "scope": "s", "tail": 3, "follow": true });
    let mut s = Stream::open(a, &[], &json!({ "command": "true", "job": q })).await;
    assert_eq!(s.status, 200);
    let first = s
        .frames_until(Duration::from_secs(10), |f| {
            f.iter().any(|x| x.get("cursor").is_some())
        })
        .await;
    let (lines, _, _) = sort_frames(first);
    exactly("web", &numbers(&lines, "web"), 28, 30);
    std::fs::write(&flag, b"").unwrap();
    let live = s
        .frames_until(Duration::from_secs(10), |f| {
            f.iter().any(|x| x["line"] == "web#60")
        })
        .await;
    let lines: Vec<Value> = live.into_iter().filter(|f| f["type"] == "line").collect();
    exactly("web", &numbers(&lines, "web"), 31, 60);
}

/// A part of a long line counts as one line.
#[tokio::test]
async fn tail_counts_the_parts_of_a_long_line() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    let script = "echo a; awk 'BEGIN{s=sprintf(\"%1000s\",\"\");gsub(/ /,\"y\",s);for(i=0;i<150;i++)printf \"%s\",s;print \"\"}'; echo b";
    start(a, "web", script).await;
    ended(a, "s", &["web"]).await;
    let full = logs(a, json!({ "scope": "s" })).await;
    assert_eq!(full.lines.len(), 5);
    let t = logs(a, json!({ "scope": "s", "tail": 3 })).await;
    newest(&full.lines, &t.lines, 3);
    assert_eq!(t.lines[0]["partial"], true);
}

/// A job that never stops writing does not keep a tail reading: it ends where the job was when it was asked.
#[tokio::test]
async fn tail_of_a_job_that_never_stops_writing_ends() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    start(a, "web", "exec yes web#1").await;
    for _ in 0..5 {
        let t = tokio::time::timeout(
            Duration::from_secs(30),
            logs(a, json!({ "scope": "s", "tail": 100 })),
        )
        .await
        .expect("the tail did not end");
        assert!(t.lines.len() <= 100);
        assert!(t.cursor.is_some());
    }
}

/// An evicted range inside the tail is one `gap`, as in a read from the start; one older than every line of the
/// tail is not said. The tail reaches it exactly when no older line is left for a page before it to carry it: it
/// asks for at least the lines held after it.
#[tokio::test]
async fn tail_says_a_gap_only_when_it_reaches_it() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    start(a, "old", &counted("old", 2, false)).await;
    ended(a, "s", &["old"]).await;
    // 15 MB, past the 8 MiB floor: 4000-byte lines, every fiftieth a short one the tail asks for.
    let script = "awk 'BEGIN{p=\"x\";while(length(p)<4000)p=p p;p=substr(p,1,4000);for(i=1;i<=3750;i++){print p;if(i%50==0)print \"keep#\" i}}'";
    start(a, "flood", script).await;
    ended(a, "s", &["flood"]).await;
    let q = json!({ "scope": "s", "names": ["flood"], "query": "keep#" });
    let one = logs(a, q.clone()).await;
    let held = one.lines.len();
    assert!(held > 20 && held < 75, "{held}");
    let lost = kinds(&one.events, "gap")[0]["bytes"].clone();
    for (n, told) in [
        (1, false),
        (held - 1, false),
        (held, true),
        (held + 1, true),
    ] {
        let mut t = q.clone();
        t["tail"] = json!(n);
        let t = logs(a, t).await;
        newest(&one.lines, &t.lines, n);
        let gaps = kinds(&t.events, "gap");
        assert_eq!(gaps.len(), usize::from(told), "tail {n} of {held}");
        assert!(gaps.iter().all(|g| g["bytes"] == lost), "{gaps:?}");
    }
    // Two jobs: the lines lost are newer than `old`'s, so a tail that reaches `old` reaches them.
    let q = json!({ "scope": "s", "query": "#" });
    let full = logs(a, q.clone()).await;
    let mut t = q.clone();
    t["tail"] = json!(held + 2);
    let t = logs(a, t).await;
    newest(&full.lines, &t.lines, held + 2);
    assert_eq!(kinds(&t.events, "gap").len(), 1);
    // Where it was: after `old`'s lines and before the first line of `flood` held.
    let gap = t.body.find(r#""type":"gap""#).unwrap();
    assert!(t.body.find(r#""line":"old#2""#).unwrap() < gap);
    assert!(gap < t.body.find(r#""line":"keep#"#).unwrap());
    let next = logs(
        a,
        json!({ "scope": "s", "query": "#", "cursor": t.cursor.unwrap() }),
    )
    .await;
    assert!(
        next.lines.is_empty() && next.events.is_empty(),
        "{}",
        next.body
    );
}

/// The text of a tail is bounded: of long lines, the newest that fit in 4 MiB, and a cursor after them.
#[tokio::test]
async fn tail_of_long_lines_is_bounded_in_bytes() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    let script = "y=$(head -c 60000 /dev/zero | tr '\\0' y); i=1; while [ $i -le 100 ]; do echo \"web#$i $y\"; i=$((i+1)); done";
    start(a, "web", script).await;
    ended(a, "s", &["web"]).await;
    let t = logs(a, json!({ "scope": "s", "tail": 100 })).await;
    // 60 000 bytes and a few of number: 69 fit in 4 MiB.
    exactly("web", &numbers(&t.lines, "web"), 32, 100);
    assert!(kinds(&t.events, "gap").is_empty(), "{:?}", t.events);
}

#[tokio::test]
async fn tail_refuses_a_cursor_a_limit_and_a_count_out_of_bounds() {
    let execd = Execd::start(&[], &[]);
    let a = addr(&execd);
    start(a, "web", "echo web#1").await;
    ended(a, "s", &["web"]).await;
    let cursor = logs(a, json!({ "scope": "s" })).await.cursor.unwrap();
    for q in [
        json!({ "scope": "s", "tail": 5, "cursor": cursor }),
        json!({ "scope": "s", "tail": 5, "limit": 5 }),
        json!({ "scope": "s", "tail": 0 }),
        json!({ "scope": "s", "tail": 10_001 }),
    ] {
        let g = logs_with(a, &[], q.clone()).await;
        assert_eq!(g.status, 400, "{q}: {}", g.body);
        assert!(g.body.contains("tail"), "{}", g.body);
    }
}
