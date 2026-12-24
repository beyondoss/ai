//! P7 and P14. A second evaluator, written from RULES.md and sharing nothing with the crate, judges
//! random queries over random lines; the prefilter must change nothing; hostile queries must come
//! back. Seeds are fixed, and a failure prints the query and the line.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use logs_query::{MAX_QUERY_BYTES, Meta, parse, summarize};
use serde_json::{Map, Value};

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
    fn chance(&mut self, one_in: usize) -> bool {
        self.below(one_in) == 0
    }
    fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        of[self.below(of.len())]
    }
}

// Few letters, so that queries often hit; the ones whose case is odd; and what needs escaping.
const LETTERS: &[char] = &[
    'a', 'a', 'b', 'b', 'A', 'e', 'r', 'é', 'É', 'σ', 'Σ', 'ς', 'k', '\u{212a}', 's', 'ſ', '0',
    '5', '.', '-', '/', '"', '\\', ' ',
];
const KEYS: &[&str] = &[
    "a", "b", "a.b", "status", "level", "severity", "msg", "message", "user", "log", "fields",
];
const PATHS: &[&str] = &[
    "a", "b", "a.b", "status", "severity", "msg", "user.a", "a.b.a",
];
const PATTERNS: &[&str] = &[
    "a+b", "(?i)ab", "^a", "5$", "a.b", "[0-9]{2}", "é|σ", "ab[0-9]*", "er{2}", "ba|bb", "a-.",
    "b[ae]a", "ab|",
];
const LEVELS: &[(&str, usize)] = &[
    ("trace", 1),
    ("DBG", 2),
    ("info", 3),
    ("Warning", 4),
    ("wrn", 4),
    ("ERR", 5),
    ("severe", 5),
    ("crit", 6),
    ("fatal", 6),
];
const RANKS: &[&str] = &["trace", "debug", "info", "warn", "error", "fatal"];

fn word(r: &mut Rng, max: usize) -> String {
    (0..1 + r.below(max)).map(|_| r.pick(LETTERS)).collect()
}

// ---- lines ----

struct Line {
    raw: Vec<u8>,
    /// The text the rules match: no colour codes.
    text: String,
    /// The object the rules see, decoded and without colour codes.
    json: Option<Map<String, Value>>,
}

const COLOUR: &str = "\x1b[31m";

fn scalar(r: &mut Rng) -> Value {
    match r.below(8) {
        0 => Value::from(r.pick(&[5, 40, 500, 503, -1])),
        1 => Value::from(r.pick(&[1.5, 500.0])),
        2 => Value::from(r.pick(&["500", "5", "007", "40", "true", "null", "5e2"])),
        3 => Value::Bool(r.chance(2)),
        4 => Value::Null,
        5 => Value::from(r.pick(LEVELS).0),
        _ => Value::from(word(r, 5)),
    }
}

fn value(r: &mut Rng, depth: usize) -> Value {
    match r.below(10) {
        0 if depth < 2 => Value::Array((0..r.below(3)).map(|_| value(r, depth + 1)).collect()),
        1 if depth < 2 => Value::Object(object(r, depth + 1)),
        _ => scalar(r),
    }
}

fn object(r: &mut Rng, depth: usize) -> Map<String, Value> {
    (0..r.below(5))
        .map(|_| ((r.pick(KEYS)).to_owned(), value(r, depth)))
        .collect()
}

/// A string as JSON may spell it: any character as `\u`, and colour codes inside.
fn spell(r: &mut Rng, s: &str, out: &mut String, colour: bool) {
    out.push('"');
    for c in s.chars() {
        if colour && r.chance(20) {
            out.push_str("\\u001b[31m");
        }
        if r.chance(12) {
            let mut units = [0; 2];
            for u in c.encode_utf16(&mut units) {
                out.push_str(&format!("\\u{u:04x}"));
            }
        } else if c == '"' || c == '\\' {
            out.push('\\');
            out.push(c);
        } else if c == '/' && r.chance(4) {
            out.push_str("\\/");
        } else {
            out.push(c);
        }
    }
    out.push('"');
}

fn write(r: &mut Rng, v: &Value, out: &mut String) {
    match v {
        Value::String(s) => spell(r, s, out, true),
        Value::Array(a) => {
            out.push('[');
            for (i, e) in a.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write(r, e, out);
            }
            out.push(']');
        }
        Value::Object(m) => {
            out.push('{');
            for (i, (k, e)) in m.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                spell(r, k, out, false);
                out.push(':');
                write(r, e, out);
            }
            out.push('}');
        }
        other => out.push_str(&other.to_string()),
    }
}

fn line(r: &mut Rng) -> Line {
    let (text, json) = if r.chance(3) {
        let mut t: Vec<String> = (0..r.below(4)).map(|_| word(r, 6)).collect();
        if r.chance(5) {
            t.push((r.pick(&["ERROR", "{\"a\":5", "status 500"])).to_owned());
        }
        (t.join(" "), None)
    } else {
        let map = object(r, 0);
        let mut t = String::new();
        write(r, &Value::Object(map.clone()), &mut t);
        (t, Some(map))
    };
    let mut raw = String::new();
    for c in text.chars() {
        if r.chance(25) {
            raw.push_str(COLOUR);
        }
        raw.push(c);
    }
    Line {
        raw: raw.into_bytes(),
        text,
        json,
    }
}

// ---- queries ----

#[derive(Clone, Copy)]
enum Piece {
    Char(char),
    Star,
    One,
}

enum Atom {
    Word(Vec<Piece>),
    Phrase(String),
    Pattern(&'static str),
    Value(String, Vec<Piece>),
    Exists(String),
    Cmp(String, &'static str, f64),
    Level(&'static str, usize),
    Meta(&'static str, String),
    /// On the line, or on a field.
    Fuzzy(Option<String>, String, u8),
    Near(Option<String>, Vec<String>, u32),
}

/// A word as `~` knows one.
fn plain(r: &mut Rng, max: usize) -> String {
    let w: String = word(r, max)
        .chars()
        .filter(|c| c.is_alphanumeric())
        .collect();
    if w.is_empty() { "ab".to_owned() } else { w }
}

fn place(r: &mut Rng) -> Option<String> {
    match r.below(4) {
        0 => Some("message".to_owned()),
        1 => Some((r.pick(PATHS)).to_owned()),
        _ => None,
    }
}

enum Query {
    Atom(Atom),
    Not(Box<Query>),
    And(Vec<Query>),
    Or(Vec<Query>),
}

fn pieces(r: &mut Rng) -> Vec<Piece> {
    // No backslash: unquoted, the library reads `\\*` and `\*` as one. Phrases carry it.
    let mut p: Vec<Piece> = word(r, 4)
        .chars()
        .map(|c| Piece::Char(if c == '\\' { 'b' } else { c }))
        .collect();
    if r.chance(5) {
        let at = r.below(p.len() + 1);
        p.insert(at, if r.chance(2) { Piece::Star } else { Piece::One });
    }
    p
}

fn atom(r: &mut Rng) -> Atom {
    let path = (r.pick(PATHS)).to_owned();
    match r.below(16) {
        0 | 1 => Atom::Word(pieces(r)),
        2 => Atom::Phrase(word(r, 4)),
        3 => Atom::Pattern(r.pick(PATTERNS)),
        4 | 5 => {
            let v = if r.chance(2) {
                r.pick(&["500", "5", "007", "true", "null", "5.0", "40"])
                    .chars()
                    .map(Piece::Char)
                    .collect()
            } else {
                pieces(r)
            };
            Atom::Value(path, v)
        }
        6 => Atom::Value("message".to_owned(), pieces(r)),
        7 => Atom::Exists(path),
        8 => Atom::Cmp(
            path,
            r.pick(&[">", ">=", "<", "<="]),
            r.pick(&[5.0, 40.0, 500.0]),
        ),
        9 | 10 => Atom::Level(r.pick(&["", ">", ">=", "<", "<="]), 1 + r.below(6)),
        12 | 13 => Atom::Fuzzy(place(r), plain(r, 4), r.below(3) as u8),
        14 | 15 => {
            let words = (0..1 + r.below(3)).map(|_| plain(r, 2)).collect();
            Atom::Near(place(r), words, 1 + r.below(3) as u32)
        }
        _ => {
            let field = r.pick(&["job", "stream", "run"]);
            let value = r.pick(&["a", "b", "stdout", "STDERR", "1", "2"]);
            Atom::Meta(field, value.to_owned())
        }
    }
}

fn query(r: &mut Rng, depth: usize) -> Query {
    let many = |r: &mut Rng| (0..2 + r.below(2)).map(|_| query(r, depth + 1)).collect();
    match r.below(if depth < 3 { 8 } else { 4 }) {
        4 => Query::Not(Box::new(query(r, depth + 1))),
        5 | 6 => Query::And(many(r)),
        7 => Query::Or(many(r)),
        _ => Query::Atom(atom(r)),
    }
}

fn escaped(p: &[Piece]) -> String {
    let mut out = String::new();
    for piece in p {
        match piece {
            Piece::Star => out.push('*'),
            Piece::One => out.push('?'),
            Piece::Char(c) => {
                if !c.is_alphanumeric() {
                    out.push('\\');
                }
                out.push(*c);
            }
        }
    }
    out
}

/// A side of `AND`.
fn operand(r: &mut Rng, q: &Query) -> String {
    match q {
        Query::Or(_) | Query::And(_) => format!("({})", render(r, q)),
        _ => render(r, q),
    }
}

fn render(r: &mut Rng, q: &Query) -> String {
    match q {
        Query::Atom(a) => match a {
            Atom::Word(p) => escaped(p),
            Atom::Phrase(s) => format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\"")),
            Atom::Pattern(p) => format!("/{p}/"),
            Atom::Value(f, p) => format!("{f}:{}", escaped(p)),
            Atom::Exists(f) if r.chance(2) => format!("_exists_:{f}"),
            Atom::Exists(f) => format!("{f}:*"),
            Atom::Fuzzy(f, w, d) => {
                let f = f.as_ref().map_or(String::new(), |f| format!("{f}:"));
                match d {
                    2 if r.chance(2) => format!("{f}{w}~"),
                    d => format!("{f}{w}~{d}"),
                }
            }
            Atom::Near(f, words, slop) => {
                let f = f.as_ref().map_or(String::new(), |f| format!("{f}:"));
                format!("{f}\"{}\"~{slop}", words.join(" "))
            }
            Atom::Cmp(f, op, n) => match (*op, r.chance(2)) {
                (">=", true) => format!("{f}:[{n} TO *]"),
                (">", true) => format!("{f}:{{{n} TO *]"),
                ("<=", true) => format!("{f}:[* TO {n}]"),
                ("<", true) => format!("{f}:[* TO {n}}}"),
                _ => format!("{f}:{op}{n}"),
            },
            Atom::Level(op, rank) => format!("level:{op}{}", RANKS[rank - 1]),
            Atom::Meta(f, v) => format!("{f}:{v}"),
        },
        Query::Not(q) => {
            let not = if r.chance(2) { "-" } else { "NOT " };
            match **q {
                Query::Atom(Atom::Word(ref p))
                    if matches!(p.first(), Some(Piece::Char(c)) if c.is_alphanumeric())
                        && r.chance(2) =>
                {
                    format!("!{}", escaped(p))
                }
                Query::Atom(_) => format!("{not}{}", render(r, q)),
                _ => format!("{not}({})", render(r, q)),
            }
        }
        Query::And(all) => {
            let join = if r.chance(2) { " " } else { " AND " };
            let parts: Vec<String> = all.iter().map(|q| operand(r, q)).collect();
            // `&&` between two parts; the library's list keeps only one of a repeated `&&`.
            let join = if parts.len() == 2 && r.chance(2) {
                " && "
            } else {
                join
            };
            parts.join(join)
        }
        // An `And` spelled with `AND` under an `Or` needs no brackets: that is the precedence
        // being checked. Spelled with a space it does: beside `OR` that is refused.
        Query::Or(any) => {
            let parts: Vec<String> = any
                .iter()
                .map(|q| match q {
                    Query::And(all) if r.chance(2) => {
                        let parts: Vec<String> = all.iter().map(|q| operand(r, q)).collect();
                        parts.join(" AND ")
                    }
                    // Bracketed, so that its own `||` stands between two parts.
                    Query::And(_) | Query::Or(_) => format!("({})", render(r, q)),
                    _ => render(r, q),
                })
                .collect();
            // `||` says enough only between two parts.
            let two = any.len() == 2 && !any.iter().any(|q| matches!(q, Query::Or(_)));
            parts.join(if two && r.chance(2) { " || " } else { " OR " })
        }
    }
}

// ---- the second evaluator ----

fn same(a: char, b: char) -> bool {
    a == b || a.to_lowercase().eq(b.to_lowercase()) || a.to_uppercase().eq(b.to_uppercase())
}

fn glob_at(p: &[Piece], s: &[char], whole: bool) -> bool {
    match p.first() {
        None => !whole || s.is_empty(),
        Some(Piece::Star) => (0..=s.len()).any(|i| glob_at(&p[1..], &s[i..], whole)),
        Some(Piece::One) => !s.is_empty() && glob_at(&p[1..], &s[1..], whole),
        Some(Piece::Char(c)) => {
            s.first().is_some_and(|x| same(*x, *c)) && glob_at(&p[1..], &s[1..], whole)
        }
    }
}

fn glob(p: &[Piece], s: &str, whole: bool) -> bool {
    let s: Vec<char> = s.chars().collect();
    if whole {
        glob_at(p, &s, true)
    } else {
        (0..=s.len()).any(|i| glob_at(p, &s[i..], false))
    }
}

fn number(s: &str) -> Option<f64> {
    if s.trim() != s {
        return None;
    }
    serde_json::from_str::<serde_json::Number>(s).ok()?.as_f64()
}

fn printed(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Object(_) | Value::Array(_) => None,
        other => Some(other.to_string()),
    }
}

/// Every value the name reaches: a dot is a dot or a step, an array is its elements.
fn reach<'a>(v: &'a Value, name: Option<&str>, out: &mut Vec<&'a Value>) {
    match (v, name) {
        (Value::Array(a), _) => a.iter().for_each(|e| reach(e, name, out)),
        (v, None) => out.push(v),
        (Value::Object(m), Some(name)) => {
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

/// `level`: its rank and the word it reads as.
fn level(map: &Map<String, Value>) -> Option<(Option<usize>, String)> {
    let direct = |key: &str| map.get(key);
    let nested = map.get("log").and_then(|l| l.get("level"));
    [direct("level"), direct("severity"), nested]
        .into_iter()
        .flatten()
        .find_map(|v| {
            let text = match v {
                Value::String(s) => s.clone(),
                Value::Number(n) if n.is_i64() || n.is_u64() => n.to_string(),
                _ => return None,
            };
            let text = match text.rsplit_once(['+', '-']) {
                Some((head, n)) if !n.is_empty() && n.bytes().all(|c| c.is_ascii_digit()) => {
                    head.to_owned()
                }
                _ => text,
            };
            let number = text
                .parse::<usize>()
                .ok()
                .filter(|n| text.len() == 2 && (10..70).contains(n));
            let rank = number.map(|n| n / 10).or_else(|| {
                LEVELS
                    .iter()
                    .map(|(n, rank)| (*n, *rank))
                    .chain(RANKS.iter().enumerate().map(|(i, n)| (*n, i + 1)))
                    .find(|(n, _)| n.eq_ignore_ascii_case(&text))
                    .map(|(_, rank)| rank)
            });
            Some((rank, rank.map_or(text, |r| RANKS[r - 1].to_owned())))
        })
}

fn message(line: &Line) -> Option<String> {
    let Some(map) = &line.json else {
        return Some(line.text.clone());
    };
    let nested = map.get("fields").and_then(|f| f.get("message"));
    [map.get("message"), map.get("msg"), nested]
        .into_iter()
        .flatten()
        .find_map(|v| v.as_str().map(str::to_owned))
}

fn compare(a: f64, op: &str, b: f64) -> bool {
    match op {
        ">" => a > b,
        ">=" => a >= b,
        "<" => a < b,
        "<=" => a <= b,
        _ => a == b,
    }
}

fn value_is(p: &[Piece], v: &str) -> bool {
    let plain: Option<String> = p
        .iter()
        .map(|p| match p {
            Piece::Char(c) => Some(*c),
            _ => None,
        })
        .collect();
    match (plain.as_deref().and_then(number), number(v)) {
        (Some(want), Some(got)) => want == got,
        _ => glob(p, v, true),
    }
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

fn judge(q: &Query, line: &Line, meta: &Meta<'_>) -> bool {
    match q {
        Query::Not(q) => !judge(q, line, meta),
        Query::And(all) => all.iter().all(|q| judge(q, line, meta)),
        Query::Or(any) => any.iter().any(|q| judge(q, line, meta)),
        Query::Atom(a) => judge_atom(a, line, meta),
    }
}

fn judge_atom(a: &Atom, line: &Line, meta: &Meta<'_>) -> bool {
    let found = |path: &str| -> Vec<&Value> {
        let mut out = Vec::new();
        if let Some(map) = &line.json {
            for (key, v) in map {
                if key == path {
                    reach(v, None, &mut out);
                } else if let Some(rest) = path
                    .strip_prefix(key.as_str())
                    .and_then(|r| r.strip_prefix('.'))
                {
                    reach(v, Some(rest), &mut out);
                }
            }
        }
        out
    };
    let chars = |s: &str| s.chars().map(Piece::Char).collect::<Vec<_>>();
    let values = |field: &Option<String>| -> Vec<String> {
        match field.as_deref() {
            None => vec![line.text.clone()],
            Some("message") => message(line).into_iter().collect(),
            Some(path) => found(path).iter().filter_map(|v| printed(v)).collect(),
        }
    };
    match a {
        Atom::Word(p) => p.iter().all(|p| matches!(p, Piece::Star)) || glob(p, &line.text, false),
        Atom::Phrase(s) => glob(&chars(s), &line.text, false),
        Atom::Pattern(p) => regex::Regex::new(p).unwrap().is_match(&line.text),
        Atom::Value(f, p) if f == "message" => message(line).is_some_and(|m| glob(p, &m, false)),
        Atom::Value(f, p) => found(f)
            .iter()
            .any(|v| printed(v).is_some_and(|v| value_is(p, &v))),
        Atom::Exists(f) => found(f).iter().any(|v| !v.is_null()),
        Atom::Cmp(f, op, n) => found(f).iter().any(|v| {
            let got = match v {
                Value::Number(x) => x.as_f64(),
                Value::String(s) => number(s),
                _ => None,
            };
            got.is_some_and(|g| compare(g, op, *n))
        }),
        Atom::Level(op, want) => line
            .json
            .as_ref()
            .and_then(level)
            .is_some_and(|(rank, _)| rank.is_some_and(|r| compare(r as f64, op, *want as f64))),
        Atom::Fuzzy(f, w, d) => values(f)
            .iter()
            .any(|v| words_of(v).iter().any(|x| edits(w, x) <= usize::from(*d))),
        Atom::Near(f, words, slop) => values(f)
            .iter()
            .any(|v| near(&words_of(v), words, i64::from(*slop), &mut Vec::new())),
        Atom::Meta("job", v) => same_word(meta.job, v),
        Atom::Meta("stream", v) => same_word(meta.stream, v),
        Atom::Meta(_, v) => number(v) == Some(meta.run as f64),
    }
}

fn same_word(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

#[test]
fn random_queries_agree_with_the_rules() {
    let mut r = Rng(0x9e37_79b9_7f4a_7c15);
    let (mut yes, mut no) = (0u32, 0u32);
    for _ in 0..6000 {
        let q = query(&mut r, 0);
        let text = render(&mut r, &q);
        if text.len() > MAX_QUERY_BYTES {
            continue;
        }
        let parsed = match parse(&text) {
            Ok(p) => p,
            // Two spellings of one part are one part to the library: `-a && NOT a`.
            Err(e) if e.message.starts_with("expected a term after `") => continue,
            Err(e) => panic!("{text:?}: {e}"),
        };
        for _ in 0..40 {
            let line = line(&mut r);
            let meta = Meta {
                job: r.pick(&["a", "B"]),
                run: 1 + r.below(2) as u64,
                stream: r.pick(&["stdout", "stderr"]),
                time_ms: 0,
            };
            let want = judge(&q, &line, &meta);
            let shown = || String::from_utf8_lossy(&line.raw).into_owned();
            // `find` is the same answer, and what it read of the line is what `summarize` reads.
            let found = parsed.find(&line.raw, &meta);
            assert_eq!(
                found.is_some(),
                want,
                "find, query {text:?} line {:?}",
                shown()
            );
            if let Some(Some(said)) = found {
                assert_eq!(
                    said,
                    summarize(&line.raw),
                    "query {text:?} line {:?}",
                    shown()
                );
            }
            assert_eq!(
                parsed.matches_without_prefilter(&line.raw, &meta),
                want,
                "query {text:?} line {:?}",
                shown()
            );
            assert_eq!(
                parsed.matches(&line.raw, &meta),
                want,
                "the prefilter changed the answer: query {text:?} line {:?}",
                shown()
            );
            if want {
                yes += 1;
            } else {
                no += 1;
            }
        }
    }
    // A generator that only ever says no would prove little.
    assert!(yes > 20_000 && no > 20_000, "yes {yes} no {no}");
}

const SYNTAX: &[&str] = &[
    "a",
    "é",
    " ",
    " ",
    "\"",
    "\\",
    "/",
    "(",
    ")",
    "[",
    "]",
    "{",
    "}",
    ":",
    "-",
    "*",
    "?",
    ">",
    "<",
    "=",
    "AND",
    "OR",
    "NOT",
    "TO",
    "level",
    "timestamp",
    "run",
    "status",
    "1",
    "2026-12-22",
    "T03:02",
    "\u{0}",
    "\u{1b}",
    "\u{1f600}",
    "|",
    "||",
    "&&",
    "!",
    "~",
    "_exists_",
    "+",
    "{9999}",
    "\\w",
    "^",
    "$",
    ".",
];

/// Parse and, if taken, match, on the smallest stack a search runs on: execd's threads have 2 MiB.
/// A debug build's frames are about five times larger, so its thread is given that much more.
fn survives(queries: Vec<String>) {
    let stack = if cfg!(debug_assertions) { 10 } else { 2 };
    std::thread::Builder::new()
        .stack_size(stack << 20)
        .spawn(move || {
            let deep = format!("{}1{}", "{\"a\":".repeat(126), "}".repeat(126));
            let lines: [&[u8]; 4] = [
                b"",
                b"a 1 \xff\x1b[",
                deep.as_bytes(),
                br#"{"status":[[1]],"level":"x"}"#,
            ];
            for q in queries {
                match parse(&q) {
                    Ok(parsed) => lines.iter().for_each(|l| {
                        parsed.matches(l, &Meta::default());
                    }),
                    Err(e) => assert!(
                        e.at.is_none_or(|at| at >= 1 && at <= q.chars().count() + 1),
                        "{q:?}: {e}"
                    ),
                }
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn random_hostile_queries_come_back() {
    let mut r = Rng(42);
    let queries = (0..3_000)
        .map(|_| (0..r.below(24)).map(|_| r.pick(SYNTAX)).collect())
        .collect();
    survives(queries);
}

/// Nesting is what the library recurses on: these, at the length limit, both as the strict parser
/// takes them and as the lenient one is asked about them.
#[test]
fn built_hostile_queries_come_back() {
    let mut queries = Vec::new();
    for (open, close) in [
        ("(", ")"),
        ("a:(", ")"),
        ("(a ", ")"),
        ("-(", ")"),
        ("+(", ")"),
        ("NOT (", ")"),
        ("(a OR ", ")"),
        ("a AND (", ")"),
        ("(\"", "\")"),
        ("(/", "/)"),
        ("NOT ", ""),
        ("-", ""),
        ("[", "]"),
        ("a:[", "]"),
        ("a:IN [", "]"),
        ("\"", ""),
        ("\\", ""),
        ("a ", ""),
        ("a OR ", ""),
    ] {
        let opened = |n: usize| open.repeat(n);
        let n = MAX_QUERY_BYTES / open.len();
        queries.push(opened(n));
        queries.push(opened((MAX_QUERY_BYTES - 1) / open.len()) + "a");
        let n = (MAX_QUERY_BYTES - 1) / (open.len() + close.len()).max(1);
        queries.push(opened(n) + "a" + &close.repeat(n));
    }
    queries.push(format!("/{}a{}/", "(".repeat(250), ")".repeat(250)));
    queries.push("/\\w{1000}{1000}/".to_owned());
    queries.push(format!("/a{}/", "{100}".repeat(50)));
    queries.push("a".repeat(MAX_QUERY_BYTES));
    queries.push("a".repeat(MAX_QUERY_BYTES + 1));
    queries.push("/\\w{30}/ ".repeat(56));
    survives(queries);
}

/// What a match skips (the text prefilter, the members nothing asks for) changes no answer: the same lines as
/// reading every line whole, over lines broken, repeated and padded the ways a JSON line can be.
/// In four parts, each its own seed, so they run side by side.
#[test]
fn skipping_answers_as_reading_everything_1() {
    skipping_answers_as_reading_everything(0x5eed_0016);
}

#[test]
fn skipping_answers_as_reading_everything_2() {
    skipping_answers_as_reading_everything(0x5eed_0017);
}

#[test]
fn skipping_answers_as_reading_everything_3() {
    skipping_answers_as_reading_everything(0x5eed_0018);
}

#[test]
fn skipping_answers_as_reading_everything_4() {
    skipping_answers_as_reading_everything(0x5eed_0019);
}

fn skipping_answers_as_reading_everything(seed: u64) {
    const EXTRA: &[&str] = &[
        r#""a":1"#,
        r#""status":502"#,
        r#""status":"ERR""#,
        r#""a":{"b":"ab5"}"#,
        r#""a.b":"abba""#,
        r#""user":[{"a":"ab"},{"a":2}]"#,
        r#""msg":"abba""#,
        r#""msg":"\u0061bba""#,
        r#""level":40"#,
        r#""log":{"level":"warn"}"#,
        r#""zz":1e400"#,
        r#""zz":123456789012345678901234567890"#,
        r#""zz":"\ud800""#,
        r#""zz":-0.0"#,
        r#""zz":01"#,
    ];
    let mut r = Rng(seed);
    let mut matched = 0;
    for case in 0..15_000 {
        let mut text = String::from_utf8(line(&mut r).raw).unwrap();
        if r.chance(2) && text.starts_with('{') && text.len() > 2 && text.ends_with('}') {
            for _ in 0..1 + r.below(3) {
                let extra = r.pick(EXTRA);
                if r.chance(2) {
                    text.insert_str(1, &format!("{extra},"));
                } else {
                    text.insert_str(text.len() - 1, &format!(",{extra}"));
                }
            }
        }
        let mut raw = text.into_bytes();
        if r.chance(8) && !raw.is_empty() {
            let at = r.below(raw.len());
            match r.below(3) {
                0 => raw.truncate(at),
                1 => raw[at] = r.pick(b"{}[]\",:\\x\xff\x1b"),
                _ => drop(raw.remove(at)),
            }
        }
        let q = query(&mut r, 0);
        let rendered = render(&mut r, &q);
        let Ok(parsed) = parse(&rendered) else {
            continue;
        };
        let meta = Meta {
            job: "a",
            run: 1,
            stream: "stdout",
            time_ms: 0,
        };
        let whole = parsed.matches_without_prefilter(&raw, &meta);
        matched += u32::from(whole);
        assert_eq!(
            parsed.matches(&raw, &meta),
            whole,
            "case {case}: `{rendered}` on {}",
            String::from_utf8_lossy(&raw)
        );
        // What a match says of the line is what summarizing it says.
        if let Some(Some(summary)) = parsed.find(&raw, &meta) {
            assert_eq!(summary, summarize(&raw), "case {case}: `{rendered}`");
        }
    }
    assert!(matched > 1_250, "{matched} matches");
}
