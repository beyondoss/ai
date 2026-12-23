//! `GET /v1/logs/fields` and `POST /v1/logs/aggregations` on the real binary. Every count is checked against the
//! lines `GET /v1/logs` gives for the same filters. When an answer is whole is `execd_jobs::logs::insight_step`;
//! what is counted is `crates/logs-query`. `logs.budget` (ms) is a search's time budget, and an answer reads ten.
//!
//! ```sh
//! cargo test -p beyond-execd --test logs_insight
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

const WINDOW: (&str, &str) = ("2000-01-01T00:00:00Z", "2100-01-01T00:00:00Z");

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
    async fn run(&self, name: &str, script: &str) {
        let r = post(
            self.addr,
            &[],
            &json!({ "command": "sh", "args": ["-c", script],
                     "job": { "op": "start", "scope": "s", "id": format!("log-{name}"), "name": name, "hold": false } }),
        )
        .await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let r = post(
                self.addr,
                &[],
                &json!({ "command": "true", "job": { "op": "list", "scope": "s" } }),
            )
            .await;
            let rows = r.json()["jobs"].as_array().cloned().unwrap_or_default();
            if rows
                .iter()
                .any(|j| j["id"] == format!("log-{name}") && j["state"] == "ended")
            {
                return;
            }
            assert!(Instant::now() < deadline, "{name} did not end");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn get(&self, path: &str) -> Value {
        let r = self.rest.call("GET", path, &[], b"").await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        r.json()
    }

    /// The lines `GET /v1/logs` gives for `filters` (a query string), read from the start to the end.
    async fn lines(&self, filters: &str) -> Vec<Value> {
        let (mut lines, mut at) = (Vec::new(), String::new());
        loop {
            let d = self
                .get(&format!("/v1/logs?scope=s&limit=10000&{filters}{at}"))
                .await;
            let entries = d["entries"].as_array().unwrap();
            lines.extend(entries.iter().filter(|e| e["type"] == "line").cloned());
            if d["more"] != true {
                return lines;
            }
            at = format!("&cursor={}", d["cursor"].as_str().unwrap());
        }
    }

    async fn chart(&self, mut body: Value) -> Value {
        for (k, v) in [("start", WINDOW.0), ("end", WINDOW.1)] {
            if body.get(k).is_none() {
                body[k] = json!(v);
            }
        }
        // The widest window the buckets allow.
        if body.get("granularity").is_none() {
            body["granularity"] = json!(2_592_000);
        }
        let r = self
            .rest
            .call(
                "POST",
                "/v1/logs/aggregations?scope=s",
                &[],
                body.to_string().as_bytes(),
            )
            .await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        r.json()
    }
}

/// 300 lines on stdout: level `error` every 7th, `status` 500 every 5th, `duration_ms` 1 to 300; and 9 plain.
fn web() -> String {
    "awk 'BEGIN{for(i=1;i<=300;i++){printf \"{\\\"level\\\":\\\"%s\\\",\\\"status\\\":%d,\\\"path\\\":\\\"/p%d\\\",\\\"duration_ms\\\":%d}\\n\",\
     (i%7?\"info\":\"error\"),(i%5?200:500),i%3,i}}'; for i in 1 2 3 4 5 6 7 8 9; do echo plain $i; done"
        .to_owned()
}

/// Each group's total for the breakdown `field`.
fn totals(chart: &Value, field: &str) -> BTreeMap<String, u64> {
    chart["series"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            (
                s["group"][field].as_str().unwrap().to_owned(),
                s["total"].as_u64().unwrap(),
            )
        })
        .collect()
}

/// How many of `lines` print each value of the JSON member `field`, `""` for none.
fn printed(lines: &[Value], field: &str) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    for l in lines {
        let doc: Value = serde_json::from_str(l["line"].as_str().unwrap()).unwrap_or(Value::Null);
        let value = match &doc[field] {
            Value::Null => String::new(),
            Value::String(s) => s.clone(),
            v => v.to_string(),
        };
        *out.entry(value).or_insert(0) += 1;
    }
    out
}

/// P15: a chart's counts are the lines the same query returns, by level, under a query and by time.
#[tokio::test]
async fn a_charts_counts_are_the_lines_of_the_same_query() {
    let fx = rig();
    fx.run("web", &web()).await;
    fx.run("api", "echo '{\"level\":\"warn\"}'; echo out >&2")
        .await;

    let all = fx.lines("").await;
    assert_eq!(all.len(), 311);
    let d = fx.chart(json!({ "breakdowns": ["level"] })).await;
    assert_eq!(totals(&d, "level"), printed(&all, "level"), "{d}");
    assert_eq!(d["reaches_from"], Value::Null, "{d}");
    assert!(d.get("more").is_none(), "{d}");
    assert_eq!(d["period_start"], WINDOW.0);
    assert_eq!(d["period_end"], WINDOW.1);
    assert_eq!(d["granularity"], 2_592_000);

    for (query, escaped) in [
        ("status:>=500", "status%3A%3E%3D500"),
        ("job:api stream:stderr", "job%3Aapi%20stream%3Astderr"),
        ("plain", "plain"),
        ("level:fatal", "level%3Afatal"),
    ] {
        let want = fx.lines(&format!("query={escaped}")).await.len() as u64;
        let d = fx.chart(json!({ "query": query })).await;
        assert_eq!(d["series"][0]["total"], want, "{query}: {d}");
    }

    // A window from a line's own time to another's: the first included, the last not.
    let (from, to) = (
        all[50]["t"].as_str().unwrap(),
        all[250]["t"].as_str().unwrap(),
    );
    if from != to {
        let want = fx.lines(&format!("since={from}&until={to}")).await.len() as u64;
        let d = fx
            .chart(json!({ "start": from, "end": to, "granularity": 60 }))
            .await;
        assert_eq!(d["series"][0]["total"], want, "{d}");
    }
    drop(fx.execd);
}

/// A chart's end part way into a millisecond keeps the lines of that millisecond before it: a line's time is
/// finer than the aggregator counts in.
#[tokio::test]
async fn a_charts_end_part_way_into_a_millisecond_keeps_its_lines() {
    let fx = rig();
    fx.run("web", "echo one").await;
    let lines = fx.lines("").await;
    // A nanosecond after the line.
    let t = lines[0]["t"].as_str().unwrap().strip_suffix('Z').unwrap();
    let (second, fraction) = t.split_once('.').unwrap_or((t, ""));
    let nanos: u32 = format!("{fraction:0<9}").parse().unwrap();
    let end = format!("{second}.{:09}Z", nanos + 1);
    assert_eq!(fx.lines(&format!("until={end}")).await.len(), 1);
    let d = fx.chart(json!({ "end": end })).await;
    assert_eq!(d["series"][0]["total"], 1, "{d}");
    drop(fx.execd);
}

/// Percentiles of a field by another, within the 1% the rules give them.
#[tokio::test]
async fn percentiles_by_path_are_of_the_lines_behind_them() {
    let fx = rig();
    fx.run("web", &web()).await;
    let calc =
        json!([{ "op": "p95", "field": "duration_ms" }, { "op": "max", "field": "duration_ms" }]);
    let d = fx
        .chart(json!({ "calculations": calc, "breakdowns": ["path"], "query": "path:*" }))
        .await;
    let mut seen = 0;
    for s in d["series"].as_array().unwrap() {
        let path = s["group"]["path"].as_str().unwrap();
        let mut of: Vec<u64> = fx
            .lines(&format!("query=path%3A%22{}%22", path.replace('/', "%2F")))
            .await
            .iter()
            .map(|l| {
                let doc: Value = serde_json::from_str(l["line"].as_str().unwrap()).unwrap();
                doc["duration_ms"].as_u64().unwrap()
            })
            .collect();
        of.sort_unstable();
        let got: f64 = s["values"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_f64)
            .fold(0.0, f64::max);
        if s["calculation"]["op"] == "p95" {
            let want = of[(0.95 * (of.len() - 1) as f64) as usize] as f64;
            assert!(
                (got - want).abs() <= want * 0.0101,
                "{path}: {got} for {want}"
            );
            assert!(s.get("total").is_none(), "{s}");
        } else {
            assert_eq!(got, *of.last().unwrap() as f64, "{path}");
        }
        seen += 1;
    }
    assert_eq!(seen, 6, "{d}");
    drop(fx.execd);
}

/// The fields, their types and commonest values, are those of the lines the same filters give.
#[tokio::test]
async fn fields_are_those_of_the_lines_behind_them() {
    let fx = rig();
    fx.run("web", &web()).await;
    fx.run("api", "echo '{\"only\":\"api\",\"ok\":true}'").await;

    let d = fx.get("/v1/logs/fields?scope=s&job=web").await;
    assert_eq!(d.as_object().unwrap().len(), 3, "{d}");
    assert_eq!(d["capped"], false);
    assert_eq!(d["reaches_from"], Value::Null);
    let fields = d["fields"].as_array().unwrap();
    let names: Vec<&str> = fields.iter().map(|f| f["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["duration_ms", "level", "path", "status"]);
    let lines = fx.lines("job=web").await;
    for f in fields {
        let name = f["name"].as_str().unwrap();
        let mut want = printed(&lines, name);
        want.remove("");
        assert_eq!(f["count"], want.values().sum::<u64>(), "{f}");
        for v in f["values"].as_array().unwrap() {
            // duration_ms has more values than are counted.
            if f["capped"] == false {
                assert_eq!(v["count"], want[v["value"].as_str().unwrap()], "{f}");
            }
        }
        assert_eq!(f["capped"], name == "duration_ms", "{f}");
    }
    assert_eq!(fields[0]["type"], "number");
    assert_eq!(fields[2]["type"], "string");

    let d = fx.get("/v1/logs/fields?scope=s&query=only:api").await;
    assert_eq!(
        d["fields"],
        json!([
            { "name": "ok", "type": "boolean", "count": 1, "capped": false,
              "values": [{ "value": "true", "count": 1 }] },
            { "name": "only", "type": "string", "count": 1, "capped": false,
              "values": [{ "value": "api", "count": 1 }] },
        ])
    );
    let d = fx
        .get("/v1/logs/fields?scope=s&until=2000-01-01T00:00:00Z")
        .await;
    assert_eq!(d["fields"], json!([]), "{d}");
    drop(fx.execd);
}

/// P10: a chart and a list of fields that ran out of time say so, say how far they got and give a cursor; the
/// rest, counted from it, adds up to the whole.
#[tokio::test]
async fn an_answer_out_of_time_says_so_and_its_rest_adds_up() {
    let fx = rig();
    fx.run(
        "web",
        "awk 'BEGIN{for(i=1;i<=20000;i++) printf \"{\\\"n\\\":%d,\\\"pad\\\":\\\"%080d\\\"}\\n\",i,0}'",
    )
    .await;
    fx.points.set("logs.budget", 0);

    let body = json!({ "granularity": 2_592_000 });
    let (mut total, mut answers, mut cursor) = (0, 0, None::<String>);
    loop {
        let mut b = body.clone();
        if let Some(c) = &cursor {
            b["cursor"] = json!(c);
        }
        let d = fx.chart(b).await;
        total += d["series"][0]["total"].as_u64().unwrap();
        answers += 1;
        if d["more"] != true {
            break;
        }
        // An answer may have read without reaching a line: then there is no time to name.
        assert_eq!(
            d["counted_until"].is_string(),
            d["series"][0]["total"] != 0,
            "{d}"
        );
        let next = d["cursor"].as_str().unwrap().to_owned();
        assert_ne!(Some(&next), cursor.as_ref(), "an answer that got nowhere");
        cursor = Some(next);
        assert!(answers < 1000, "reading on does not end");
    }
    assert_eq!(total, 20000);
    assert!(answers > 1, "the budget cut nothing");

    // The cursor goes with its window and its query.
    let cursor = cursor.unwrap();
    for other in [
        json!({ "start": "2001-01-01T00:00:00Z" }),
        json!({ "query": "n:1" }),
    ] {
        let mut b = json!({ "start": WINDOW.0, "end": WINDOW.1, "granularity": 2_592_000, "cursor": cursor });
        for (k, v) in other.as_object().unwrap() {
            b[k] = v.clone();
        }
        let r = fx
            .rest
            .call(
                "POST",
                "/v1/logs/aggregations?scope=s",
                &[],
                b.to_string().as_bytes(),
            )
            .await;
        assert_error(&r, 400, "cursor_query_mismatch");
    }

    let (mut counted, mut answers, mut at) = (0, 0, String::new());
    loop {
        let d = fx.get(&format!("/v1/logs/fields?scope=s{at}")).await;
        counted += d["fields"][0]["count"].as_u64().unwrap_or(0);
        answers += 1;
        if d["more"] != true {
            break;
        }
        at = format!("&cursor={}", d["cursor"].as_str().unwrap());
        assert!(answers < 1000, "reading on does not end");
    }
    assert_eq!(counted, 20000);
    assert!(answers > 1, "the budget cut nothing");

    // A turn that runs out while the answer still has time is followed by another: the answer is whole. The
    // read is held where it is until its first turn's time is up.
    fx.points.set("logs.budget", 1_000);
    fx.points.hold("logs.chunk");
    let rest = Rest::new(fx.addr, None);
    let asked = json!({ "start": WINDOW.0, "end": WINDOW.1, "granularity": 2_592_000 }).to_string();
    let answer = tokio::spawn(async move {
        rest.call(
            "POST",
            "/v1/logs/aggregations?scope=s",
            &[],
            asked.as_bytes(),
        )
        .await
        .json()
    });
    let first = fx.points.count("logs.chunk") + 1;
    fx.points.reached("logs.chunk", first).await;
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    fx.points.release("logs.chunk");
    let d = answer.await.unwrap();
    assert_eq!(d["series"][0]["total"], 20000, "{d}");
    assert!(d.get("more").is_none(), "{d}");
    drop(fx.execd);
}

/// How far back an answer reaches, once older output has been dropped.
#[tokio::test]
async fn dropped_output_is_said_as_where_the_answer_reaches_from() {
    let fx = rig();
    // Some 15 MB: more than the 8 MB a program keeps.
    fx.run(
        "web",
        "awk 'BEGIN{for(i=1;i<=150000;i++) printf \"{\\\"n\\\":%d,\\\"pad\\\":\\\"%080d\\\"}\\n\",i,0}'",
    )
    .await;
    let d = fx.get("/v1/logs?scope=s&limit=1").await;
    let gap = d["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "gap")
        .expect("nothing was dropped")["t"]
        .clone();
    let d = fx.chart(json!({})).await;
    assert_eq!(d["reaches_from"], gap, "{d}");
    let counted = d["series"][0]["total"].as_u64().unwrap();
    assert!(counted > 0 && counted < 150_000, "{d}");
    let d = fx.get("/v1/logs/fields?scope=s").await;
    assert_eq!(d["reaches_from"], gap, "{d}");
    drop(fx.execd);
}

/// An insight reads in a search's turn: it waits for it, is told when it cannot be served, and lets go of it
/// when its caller leaves.
#[tokio::test]
async fn an_insight_takes_a_searchs_turn_and_leaves_it_with_its_caller() {
    use tokio::io::AsyncWriteExt as _;
    let fx = rig();
    fx.run("web", "echo needle").await;
    fx.points.hold("logs.chunk");
    let mut caller = tokio::net::TcpStream::connect(fx.addr).await.unwrap();
    caller
        .write_all(b"GET /v1/logs/fields?scope=s HTTP/1.1\r\nHost: t\r\n\r\n")
        .await
        .unwrap();
    fx.points.reached("logs.chunk", 1).await;
    fx.points.pass_new("logs.chunk");
    fx.points.set("logs.wait", 100);
    let body = json!({ "start": WINDOW.0, "end": WINDOW.1, "granularity": 2_592_000 }).to_string();
    let r = fx
        .rest
        .call(
            "POST",
            "/v1/logs/aggregations?scope=s",
            &[],
            body.as_bytes(),
        )
        .await;
    assert_error(&r, 503, "search_busy");
    drop(caller);
    fx.points.set("logs.wait", 20_000);
    let d = fx.chart(json!({})).await;
    assert_eq!(d["series"][0]["total"], 1, "{d}");
    drop(fx.execd);
}

#[tokio::test]
async fn what_cannot_be_answered_is_refused() {
    let fx = rig();
    let post = async |query: &str, body: Value| {
        fx.rest
            .call(
                "POST",
                &format!("/v1/logs/aggregations?{query}"),
                &[],
                body.to_string().as_bytes(),
            )
            .await
    };
    let ok = json!({ "start": "2026-12-22T00:00:00Z", "end": "2026-12-22T01:00:00Z" });
    let with = |k: &str, v: Value| {
        let mut b = ok.clone();
        b[k] = v;
        b
    };
    let r = post("", with("sandbox_id", json!("x"))).await;
    assert_error(&r, 400, "unknown_field");
    for bad in [
        with("start", json!("10m")),
        with("end", ok["start"].clone()),
        with("granularity", json!(90)),
        with("calculations", json!([{ "op": "median" }])),
        with("calculations", json!([{ "op": "sum" }])),
    ] {
        let r = post("scope=s", bad).await;
        assert_error(&r, 400, "invalid_request");
    }
    // A query that is not one says so, and where.
    let r = post("scope=s", with("query", json!("status:>="))).await;
    assert_error_with(&r, 400, "invalid_query", &[("at", json!(9))]);
    let r = fx
        .rest
        .call("GET", "/v1/logs/fields?query=status%3A%3E%3D", &[], b"")
        .await;
    assert_error_with(&r, 400, "invalid_query", &[("at", json!(9))]);
    let r = post("all_scopes=true", ok.clone()).await;
    assert_error(&r, 403, "forbidden");
    let r = fx
        .rest
        .call("GET", "/v1/logs/fields?all_scopes=true", &[], b"")
        .await;
    assert_error(&r, 403, "forbidden");
    let r = fx
        .rest
        .call("GET", "/v1/logs/fields?limit=1", &[], b"")
        .await;
    assert_error(&r, 400, "invalid_request");
    drop(fx.execd);
}

/// A query leaves out a line over 1 MiB, and a chart and a list of fields say how many, as the lines' read does: a
/// count never looks whole when it is not. With no query the line is counted, once.
#[tokio::test]
async fn a_count_says_the_lines_too_long_to_search() {
    let fx = rig();
    fx.run(
        "web",
        "echo '{\"level\":\"info\"}'; head -c 1100000 /dev/zero | tr '\\0' x; echo; echo '{\"level\":\"warn\"}'",
    )
    .await;
    let logs = fx.get("/v1/logs?scope=s&query=level:*&limit=10000").await;
    assert_eq!(logs["skipped_long_lines"], 1, "{}", logs["more"]);
    let chart = fx.chart(json!({ "query": "level:*" })).await;
    assert_eq!(chart["series"][0]["total"], 2, "{chart}");
    assert_eq!(chart["skipped_long_lines"], 1, "{chart}");
    let fields = fx.get("/v1/logs/fields?scope=s&query=level:*").await;
    assert_eq!(fields["fields"][0]["count"], 2, "{fields}");
    assert_eq!(fields["skipped_long_lines"], 1, "{fields}");

    let chart = fx.chart(json!({})).await;
    assert_eq!(chart["series"][0]["total"], 3, "{chart}");
    assert!(chart.get("skipped_long_lines").is_none(), "{chart}");
    let fields = fx.get("/v1/logs/fields?scope=s").await;
    assert!(fields.get("skipped_long_lines").is_none(), "{fields}");
    drop(fx.execd);
}

/// A line over 64 KiB comes in parts and is one line to a count, however the read is cut into answers. Its fields
/// are not read, and the answers that wanted them say so.
#[tokio::test]
async fn a_line_in_parts_is_counted_once() {
    let fx = rig();
    fx.run(
        "web",
        "printf '{\"level\":\"warn\",\"x\":\"'; head -c 200000 /dev/zero | tr '\\0' x; echo '\"}'; echo 123456789",
    )
    .await;
    let total = |d: &Value| {
        d["series"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["total"].as_u64().unwrap())
            .sum::<u64>()
    };
    let d = fx.chart(json!({})).await;
    assert_eq!(total(&d), 2, "{d}");
    assert!(d.get("unread_long_lines").is_none(), "{d}");
    let d = fx.chart(json!({ "breakdowns": ["level"] })).await;
    assert_eq!(
        totals(&d, "level"),
        BTreeMap::from([(String::new(), 1), ("warn".to_owned(), 1)]),
        "{d}"
    );
    assert!(d.get("unread_long_lines").is_none(), "{d}");
    for wants in [
        json!({ "breakdowns": ["x"] }),
        json!({ "calculations": [{ "op": "count_distinct", "field": "message" }] }),
    ] {
        let d = fx.chart(wants).await;
        assert_eq!(d["unread_long_lines"], 1, "{d}");
    }
    let d = fx.get("/v1/logs/fields?scope=s").await;
    assert_eq!(d["unread_long_lines"], 1, "{d}");

    // Answers that end inside the line.
    fx.points.set("logs.budget", 0);
    fx.points.set("logs.pool", 1);
    let (mut lines, mut unread, mut answers, mut cursor) = (0, 0, 0, None::<Value>);
    loop {
        let mut body = json!({ "breakdowns": ["x"] });
        if let Some(c) = cursor {
            body["cursor"] = c;
        }
        let d = fx.chart(body).await;
        lines += total(&d);
        unread += d["unread_long_lines"].as_u64().unwrap_or(0);
        answers += 1;
        if d["more"] != true {
            break;
        }
        assert!(answers < 1000, "{d}");
        cursor = Some(d["cursor"].clone());
    }
    assert!(answers > 2, "{answers} answers: the line was not cut");
    assert_eq!((lines, unread), (2, 1), "over {answers} answers");
    drop(fx.execd);
}

/// A read with nothing to count, or nothing it can, still ends with its cursor: it is whole, never a 500.
#[tokio::test]
async fn a_count_of_nothing_is_whole() {
    let fx = rig();
    let whole = async |what: &str, filters: &str| {
        let d = fx.get(&format!("/v1/logs/fields?scope=s{filters}")).await;
        assert!(d.get("more").is_none(), "{what}: {d}");
        let query = filters.strip_prefix("&query=").unwrap_or_default();
        let d = fx.chart(json!({ "query": query })).await;
        assert!(d.get("more").is_none(), "{what}: {d}");
    };
    whole("no programs", "").await;
    fx.run("quiet", "true").await;
    whole("a program that printed nothing", "").await;
    fx.run("blank", "echo; echo").await;
    whole("empty lines", "").await;
    whole("nothing matches", "&query=nothing").await;
    fx.run("long", "head -c 1100000 /dev/zero | tr '\\0' x; echo")
        .await;
    whole("only a line left out", "&query=xyz").await;
    drop(fx.execd);
}
