//! RULES.md as cases. `cases.json` is data so that log history can run the same ones.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use logs_query::{Meta, parse, parse_time, summarize};
use serde_json::Value;

fn table() -> Value {
    serde_json::from_str(include_str!("cases.json")).unwrap()
}

#[test]
fn every_case() {
    let mut wrong = Vec::new();
    for case in table()["cases"].as_array().unwrap() {
        let (query, line) = (
            case["query"].as_str().unwrap(),
            case["line"].as_str().unwrap(),
        );
        let m = &case["meta"];
        let meta = Meta {
            job: m["job"].as_str().unwrap_or("job"),
            run: m["run"].as_u64().unwrap_or(1),
            stream: m["stream"].as_str().unwrap_or("stdout"),
            time_ms: m["t"].as_str().map_or(0, |t| parse_time(t).unwrap().0),
        };
        let q = match parse(query) {
            Ok(q) => q,
            Err(e) => {
                wrong.push(format!("{case}: refused: {e}"));
                continue;
            }
        };
        let want = case["matches"].as_bool().unwrap();
        if q.matches(line.as_bytes(), &meta) != want {
            wrong.push(case.to_string());
        }
        if q.matches_without_prefilter(line.as_bytes(), &meta) != want {
            wrong.push(format!("without the prefilter: {case}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn every_refusal() {
    let mut wrong = Vec::new();
    for case in table()["errors"].as_array().unwrap() {
        let query = case["query"].as_str().unwrap();
        let got = parse(query).err().map(|e| e.to_string());
        if got.as_deref() != case["error"].as_str() {
            wrong.push(format!("{case}: got {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn invalid_utf8_matches_around_it() {
    let q = parse("ok /\u{fffd} ok/").unwrap();
    assert!(q.matches(b"\xff ok\n", &Meta::default()));
}

#[test]
fn what_an_entry_shows() {
    let s = summarize(br#"{"severity":"Warning","msg":"low disk"}"#);
    assert_eq!(s.level.as_deref(), Some("warn"));
    assert_eq!(s.message.as_deref(), Some("low disk"));
    assert_eq!(summarize(b"ERROR boom"), Default::default());
}
