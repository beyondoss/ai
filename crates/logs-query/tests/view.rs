//! The view loses nothing: an evaluator that sees only `Query::view` and public helpers answers
//! every query in `cases.json`, over every line there, as `matches` does.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::cmp::Ordering;

use logs_query::{
    End, Field, Level, Meta, Node, Number, Piece, Predicate, Value, parse, parse_time, summarize,
};
use serde_json::Value as Json;

/// One value of a line.
enum Got {
    Text(String),
    Number(String),
    Time(i64),
    Other(String),
    Null,
    Object,
}

fn strip_colour(s: &str) -> String {
    let colour = regex::Regex::new("\x1b(\\[[0-?]*[@-~]?|\\][^\x07\x1b]*(\x07|\x1b\\\\)|[@-_])?");
    colour.unwrap().replace_all(s, "").into_owned()
}

fn leaf(v: &Json) -> Got {
    match v {
        Json::String(s) => Got::Text(strip_colour(s)),
        Json::Number(n) => Got::Number(n.to_string()),
        Json::Bool(b) => Got::Other(b.to_string()),
        Json::Null => Got::Null,
        _ => Got::Object,
    }
}

/// Every value `name` reaches: a dot is a dot or a step, an array is its elements.
fn reach(v: &Json, name: Option<&str>, out: &mut Vec<Got>) {
    match (v, name) {
        (Json::Array(a), _) => a.iter().for_each(|e| reach(e, name, out)),
        (v, None) => out.push(leaf(v)),
        (Json::Object(m), Some(name)) => {
            for (key, v) in m {
                if key == name {
                    reach(v, None, out);
                } else if let Some(rest) = name
                    .strip_prefix(key.as_str())
                    .and_then(|r| r.strip_prefix('.'))
                {
                    reach(v, Some(rest), out);
                }
            }
        }
        _ => {}
    }
}

fn values(field: &Field, raw: &str, meta: &Meta<'_>) -> Vec<Got> {
    let text = strip_colour(raw.strip_suffix('\r').unwrap_or(raw));
    let json: Option<Json> = serde_json::from_str(&text).ok().filter(Json::is_object);
    let summary = summarize(raw.as_bytes());
    match field {
        Field::Line => vec![Got::Text(text)],
        Field::Job => vec![Got::Text(meta.job.to_owned())],
        Field::Stream => vec![Got::Text(meta.stream.to_owned())],
        Field::Run => vec![Got::Number(meta.run.to_string())],
        Field::Timestamp => vec![Got::Time(meta.time_ms)],
        Field::Level => summary.level.map(Got::Text).into_iter().collect(),
        Field::Message if json.is_none() => vec![Got::Text(text)],
        Field::Message => summary.message.map(Got::Text).into_iter().collect(),
        Field::Named(name) => {
            let mut out = Vec::new();
            if let Some(json) = &json {
                reach(json, Some(name), &mut out);
            }
            out
        }
        other => panic!("a field this test does not know: {other:?}"),
    }
}

fn same(a: char, b: char) -> bool {
    a == b || a.to_lowercase().eq(b.to_lowercase()) || a.to_uppercase().eq(b.to_uppercase())
}

fn glob(p: &[Piece], s: &[char], whole: bool) -> bool {
    match p.first() {
        None => !whole || s.is_empty(),
        Some(Piece::AnyRun) => (0..=s.len()).any(|i| glob(&p[1..], &s[i..], whole)),
        Some(Piece::AnyOne) => !s.is_empty() && glob(&p[1..], &s[1..], whole),
        Some(Piece::Literal(l)) => {
            let n = l.chars().count();
            s.len() >= n
                && l.chars().zip(s).all(|(a, b)| same(a, *b))
                && glob(&p[1..], &s[n..], whole)
        }
        Some(other) => panic!("a piece this test does not know: {other:?}"),
    }
}

fn printed(got: &Got) -> Option<String> {
    match got {
        Got::Text(s) | Got::Number(s) | Got::Other(s) => Some(s.clone()),
        Got::Null => Some("null".to_owned()),
        Got::Time(t) => Some(t.to_string()),
        Got::Object => None,
    }
}

/// A JSON number, printed or as a string.
fn number(got: &Got) -> Option<f64> {
    match got {
        Got::Text(s) | Got::Number(s) if s.trim() == s => {
            serde_json::from_str::<serde_json::Number>(s).ok()?.as_f64()
        }
        _ => None,
    }
}

fn float(n: Number) -> f64 {
    match n {
        Number::Int(i) => i as f64,
        Number::Float(f) => f,
        other => panic!("a number this test does not know: {other:?}"),
    }
}

/// Exactly when both are whole, so that large ids stay apart.
fn order(got: &Got, want: Number) -> Option<Ordering> {
    let value = number(got)?;
    if let (Number::Int(want), Got::Text(s) | Got::Number(s)) = (want, got)
        && let Ok(whole) = s.parse::<i128>()
    {
        return Some(whole.cmp(&want));
    }
    value.partial_cmp(&float(want))
}

/// How a value stands to an end, if they are of one kind.
fn against(got: &Got, value: &Value) -> Option<Ordering> {
    match value {
        Value::Number(n) => order(got, *n),
        Value::Time { from_ms, to_ms, .. } => {
            let t = match got {
                Got::Time(t) => *t,
                Got::Text(s) => parse_time(s)?.0,
                _ => return None,
            };
            Some(if t < *from_ms {
                Ordering::Less
            } else if t >= *to_ms {
                Ordering::Greater
            } else {
                Ordering::Equal
            })
        }
        Value::Text(want) => match got {
            Got::Text(s) => Some(s.chars().flat_map(char::to_lowercase).cmp(want.chars())),
            _ => None,
        },
        Value::Level(want) => match got {
            Got::Text(s) => Some(Level::parse(s)?.cmp(want)),
            _ => None,
        },
        other => panic!("a value this test does not know: {other:?}"),
    }
}

fn inside(got: &Got, end: &Option<End>, side: Ordering) -> bool {
    end.as_ref().is_none_or(|e| {
        against(got, &e.value).is_some_and(|o| o == side || (e.inclusive && o == Ordering::Equal))
    })
}

fn words_of(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric() && c != '_')
        .filter(|w| !w.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Edits between two words, a swap of neighbours counting one.
fn edits(a: &str, b: &str) -> usize {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    let mut d = vec![vec![0; b.len() + 1]; a.len() + 1];
    for i in 0..=a.len() {
        for j in 0..=b.len() {
            d[i][j] = if i == 0 || j == 0 {
                i + j
            } else {
                let change = usize::from(!same(a[i - 1], b[j - 1]));
                let mut best = (d[i - 1][j] + 1)
                    .min(d[i][j - 1] + 1)
                    .min(d[i - 1][j - 1] + change);
                if i > 1 && j > 1 && same(a[i - 1], b[j - 2]) && same(a[i - 2], b[j - 1]) {
                    best = best.min(d[i - 2][j - 2] + 1);
                }
                best
            };
        }
    }
    d[a.len()][b.len()]
}

/// Every way of giving the phrase's words their own places.
fn near(text: &[String], phrase: &[String], slop: i64, chosen: &mut Vec<usize>) -> bool {
    let Some(wanted) = phrase.get(chosen.len()) else {
        let q = chosen.iter().enumerate().map(|(i, p)| *p as i64 - i as i64);
        return q.clone().max().unwrap_or(0) - q.min().unwrap_or(0) <= slop;
    };
    (0..text.len()).any(|p| {
        let word = &text[p];
        let equal = word.chars().count() == wanted.chars().count()
            && word.chars().zip(wanted.chars()).all(|(a, b)| same(a, b));
        if !equal || chosen.contains(&p) {
            return false;
        }
        chosen.push(p);
        let found = near(text, phrase, slop, chosen);
        chosen.pop();
        found
    })
}

fn holds(predicate: &Predicate, got: &Got) -> bool {
    match predicate {
        Predicate::Exists => !matches!(got, Got::Null),
        Predicate::Text {
            pieces,
            whole,
            number: want,
            ..
        } => {
            if let Some(want) = want
                && number(got).is_some()
            {
                return order(got, *want) == Some(Ordering::Equal);
            }
            printed(got).is_some_and(|s| {
                let s: Vec<char> = s.chars().collect();
                if *whole {
                    glob(pieces, &s, true)
                } else {
                    (0..=s.len()).any(|i| glob(pieces, &s[i..], false))
                }
            })
        }
        Predicate::Pattern { source, .. } => {
            printed(got).is_some_and(|s| regex::Regex::new(source).unwrap().is_match(&s))
        }
        Predicate::Fuzzy { word, distance, .. } => printed(got).is_some_and(|s| {
            words_of(&s)
                .iter()
                .any(|w| edits(word, w) <= usize::from(*distance))
        }),
        Predicate::Near { words, slop, .. } => printed(got)
            .is_some_and(|s| near(&words_of(&s), words, i64::from(*slop), &mut Vec::new())),
        Predicate::Range { low, high, .. } => {
            inside(got, low, Ordering::Greater) && inside(got, high, Ordering::Less)
        }
        other => panic!("a predicate this test does not know: {other:?}"),
    }
}

fn judge(node: &Node, raw: &str, meta: &Meta<'_>) -> bool {
    match node {
        Node::All => true,
        Node::Not(n) => !judge(n, raw, meta),
        Node::And(all) => all.iter().all(|n| judge(n, raw, meta)),
        Node::Or(any) => any.iter().any(|n| judge(n, raw, meta)),
        Node::Term(t) => values(&t.field, raw, meta)
            .iter()
            .any(|got| holds(&t.predicate, got)),
        other => panic!("a node this test does not know: {other:?}"),
    }
}

/// Every query over its own line and a sixteenth of the others, a different sixteenth for its neighbours: all pairs
/// take two minutes.
#[test]
fn every_case_query_over_the_case_lines() {
    let table: Json = serde_json::from_str(include_str!("cases.json")).unwrap();
    let cases = table["cases"].as_array().unwrap();
    let mut wrong = Vec::new();
    for (q, asked) in cases.iter().enumerate() {
        let query = parse(asked["query"].as_str().unwrap()).unwrap();
        let view = query.view();
        for (l, case) in cases.iter().enumerate() {
            if l != q && (l + q) % 16 != 0 {
                continue;
            }
            let line = case["line"].as_str().unwrap();
            let m = &case["meta"];
            let meta = Meta {
                job: m["job"].as_str().unwrap_or("job"),
                run: m["run"].as_u64().unwrap_or(1),
                stream: m["stream"].as_str().unwrap_or("stdout"),
                time_ms: m["t"].as_str().map_or(0, |t| parse_time(t).unwrap().0),
            };
            if judge(&view, line, &meta) != query.matches(line.as_bytes(), &meta) {
                wrong.push(format!("{} on {line:?}: {view:?}", asked["query"]));
            }
        }
    }
    wrong.truncate(20);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

fn predicate(query: &str) -> Predicate {
    match parse(query).unwrap().view() {
        Node::Term(t) => t.predicate,
        other => panic!("{query}: {other:?}"),
    }
}

#[test]
fn what_a_translator_reads() {
    let Predicate::Text {
        pieces,
        whole: true,
        number: None,
        ..
    } = predicate(r"a.b:x\*y*?")
    else {
        panic!("not a whole text")
    };
    assert_eq!(
        pieces,
        [
            Piece::Literal("x*y".to_owned()),
            Piece::AnyRun,
            Piece::AnyOne
        ]
    );
    assert!(matches!(
        predicate("status:500"),
        Predicate::Text {
            number: Some(Number::Int(500)),
            ..
        }
    ));
    for (query, want) in [
        ("/a(?i)b/", true),
        ("/(?sm-u)a/", false),
        ("/(?-i)a/", false),
        (r"/\(?i\)/", false),
        ("/(?:x)(?si:a)/", true),
    ] {
        let Predicate::Pattern { ignore_case, .. } = predicate(query) else {
            panic!("{query}")
        };
        assert_eq!(ignore_case, want, "{query}");
    }
    let Predicate::Range {
        low: Some(low),
        high: Some(high),
        ..
    } = predicate("d:[1 TO 2}")
    else {
        panic!("not a range")
    };
    assert!(low.inclusive && !high.inclusive);
    assert_eq!(low.value, Value::Number(Number::Int(1)));
}
