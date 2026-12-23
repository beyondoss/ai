//! A line as the rules see it: cleaned text, the facts about it, and its JSON if it is an object.

use std::borrow::Cow;
use std::fmt;

use memchr::memchr;
use serde::Deserialize;
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};

use crate::level::{LEVEL_KEYS, Level, MESSAGE_KEYS};

/// The facts about a line that are not in its text.
#[derive(Clone, Copy, Debug, Default)]
pub struct Meta<'a> {
    /// The program's name, or its id when it has none.
    pub job: &'a str,
    pub run: u64,
    /// `stdout` or `stderr`.
    pub stream: &'a str,
    /// Milliseconds since the Unix epoch.
    pub time_ms: i64,
}

/// What an entry shows beside its raw line.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Summary {
    /// A level's name, or the line's own word for it.
    pub level: Option<String>,
    pub message: Option<String>,
}

/// The `level` and `message` of a line. A plain line has neither to show: its text is the message.
pub fn summarize(line: &[u8]) -> Summary {
    let text = clean(line);
    named(&text).as_ref().map(Summary::of).unwrap_or_default()
}

impl Summary {
    pub(crate) fn of(map: &Map<String, Value>) -> Summary {
        Summary {
            level: level_of(map).map(Cow::into_owned),
            message: message_of(map).map(Cow::into_owned),
        }
    }
}

/// The text a line is matched as: no line ending, no colour codes, valid UTF-8.
pub(crate) fn clean(line: &[u8]) -> Cow<'_, str> {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    match strip_colour(line) {
        Cow::Borrowed(b) => String::from_utf8_lossy(b),
        Cow::Owned(b) => Cow::Owned(String::from_utf8_lossy(&b).into_owned()),
    }
}

/// `b` without its terminal escape sequences.
fn strip_colour(b: &[u8]) -> Cow<'_, [u8]> {
    if cfg!(feature = "mut_colour_kept") {
        return Cow::Borrowed(b);
    }
    let Some(first) = memchr(0x1b, b) else {
        return Cow::Borrowed(b);
    };
    let mut out = Vec::with_capacity(b.len());
    out.extend_from_slice(&b[..first]);
    let mut i = first;
    // Where the next OSC end was found, so that many unended ones are not each searched to the end.
    let mut no_osc_end = false;
    while i < b.len() {
        if b[i] != 0x1b {
            out.push(b[i]);
            i += 1;
            continue;
        }
        i += match b.get(i + 1) {
            Some(b'[') => {
                let params = b[i + 2..]
                    .iter()
                    .take_while(|c| (0x20..0x40).contains(*c))
                    .count();
                let end = i + 2 + params;
                end - i + usize::from(b.get(end).is_some_and(|c| (0x40..0x7f).contains(c)))
            }
            Some(b']') if !no_osc_end => {
                let end = b[i + 2..].iter().position(|c| matches!(c, 0x07 | 0x1b));
                match end.map(|n| (n, b[i + 2 + n], b.get(i + 3 + n))) {
                    Some((n, 0x07, _)) => n + 3,
                    Some((n, _, Some(b'\\'))) => n + 4,
                    Some(_) => 2,
                    None => {
                        no_osc_end = true;
                        2
                    }
                }
            }
            Some(0x40..=0x5f) => 2,
            _ => 1,
        };
    }
    Cow::Owned(out)
}

/// Whether the text could be a JSON object; if not, it is not parsed at all.
pub(crate) fn looks_like_object(text: &str) -> bool {
    let t = text.trim_ascii();
    t.starts_with('{') && t.ends_with('}')
}

pub(crate) fn object(text: &str) -> Option<Map<String, Value>> {
    if !looks_like_object(text) {
        return None;
    }
    serde_json::from_str(text).ok()
}

/// [`object`] with only what a [`Summary`] can be taken from: the line is read whole, so it is an object exactly
/// when `object` says so, and nothing else of it is kept. Every entry a read gives is summarized, so this is what
/// a plain read pays for a JSON line.
fn named(text: &str) -> Option<Map<String, Value>> {
    if !looks_like_object(text) {
        return None;
    }
    let mut json = serde_json::Deserializer::from_str(text);
    let read = Keep::Top.deserialize(&mut json).ok()?;
    json.end().ok()?;
    match read {
        Value::Object(map) => Some(map),
        _ => None,
    }
}

/// What of a value is kept.
#[derive(Clone, Copy)]
enum Keep<'k> {
    /// The line's object: its members that [`LEVEL_KEYS`] and [`MESSAGE_KEYS`] name, or begin.
    Top,
    /// A member they name or begin: a string or a number as it is, and of an object the members that finish a
    /// name `member.` begins.
    Member(&'k str),
    /// The same, one object down: only a string or a number.
    Scalar,
    /// Read, and dropped.
    Nothing,
}

impl Keep<'_> {
    fn keys() -> impl Iterator<Item = &'static str> {
        LEVEL_KEYS.into_iter().chain(MESSAGE_KEYS)
    }

    /// What to keep of the member `key` of an object kept this way; `None`: nothing.
    fn member<'a>(self, key: &'a str) -> Option<Keep<'a>>
    where
        Self: 'a,
    {
        let under = |name: &str| {
            name.strip_prefix(key)
                .and_then(|n| n.strip_prefix('.'))
                .is_some()
        };
        match self {
            Keep::Top => Self::keys()
                .any(|k| k == key || under(k))
                .then_some(Keep::Member(key)),
            Keep::Member(of) => Self::keys()
                .any(|k| k.strip_prefix(of).and_then(|n| n.strip_prefix('.')) == Some(key))
                .then_some(Keep::Scalar),
            Keep::Scalar | Keep::Nothing => None,
        }
    }

    fn scalar(self, v: impl Into<Value>) -> Value {
        match self {
            Keep::Member(_) | Keep::Scalar => v.into(),
            Keep::Top | Keep::Nothing => Value::Null,
        }
    }
}

impl<'de> DeserializeSeed<'de> for Keep<'_> {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Keep<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_bool<E>(self, _: bool) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(self.scalar(v))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(self.scalar(v))
    }

    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(self.scalar(v))
    }

    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(match self {
            Keep::Member(_) | Keep::Scalar => Value::String(v.to_owned()),
            Keep::Top | Keep::Nothing => Value::Null,
        })
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        while seq.next_element_seed(Keep::Nothing)?.is_some() {}
        Ok(Value::Null)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut kept = Map::new();
        while let Some(Text(key)) = map.next_key()? {
            match self.member(&key) {
                Some(keep) => {
                    let v = map.next_value_seed(keep)?;
                    // A repeated key's last value wins, as in `object`.
                    kept.insert(key.into_owned(), v);
                }
                None => {
                    map.next_value_seed(Keep::Nothing)?;
                }
            }
        }
        Ok(match self {
            Keep::Top | Keep::Member(_) => Value::Object(kept),
            Keep::Scalar | Keep::Nothing => Value::Null,
        })
    }
}

/// A key, borrowed where the line spells it without escapes.
#[derive(Deserialize)]
struct Text<'a>(#[serde(borrow)] Cow<'a, str>);

/// A decoded string as it is matched.
pub(crate) fn decoded(s: &str) -> Cow<'_, str> {
    match strip_colour(s.as_bytes()) {
        Cow::Borrowed(_) => Cow::Borrowed(s),
        Cow::Owned(b) => Cow::Owned(String::from_utf8_lossy(&b).into_owned()),
    }
}

/// Whether `f` holds for any value named `name`, a dot being a literal dot or a step down, and an
/// array standing for each of its elements.
pub(crate) fn any_at<'v>(
    map: &'v Map<String, Value>,
    name: &str,
    f: &mut dyn FnMut(&'v Value) -> bool,
) -> bool {
    if map.get(name).is_some_and(|v| any_element(v, f)) {
        return true;
    }
    name.match_indices('.').any(|(i, _)| {
        map.get(&name[..i])
            .is_some_and(|v| any_below(v, &name[i + 1..], f))
    })
}

fn any_below<'v>(v: &'v Value, rest: &str, f: &mut dyn FnMut(&'v Value) -> bool) -> bool {
    match v {
        Value::Object(m) => any_at(m, rest, f),
        Value::Array(a) => a.iter().any(|e| any_below(e, rest, f)),
        _ => false,
    }
}

fn any_element<'v>(v: &'v Value, f: &mut dyn FnMut(&'v Value) -> bool) -> bool {
    match v {
        Value::Array(a) => a.iter().any(|e| any_element(e, f)),
        v => f(v),
    }
}

/// What `pick` takes from the first of `keys` it takes anything from. Arrays are not looked into:
/// a list of levels is not a level.
fn first_of<'v, T>(
    map: &'v Map<String, Value>,
    keys: &[&str],
    pick: impl Fn(&'v Value) -> Option<T>,
) -> Option<T> {
    keys.iter().find_map(|key| {
        map.get(*key).and_then(&pick).or_else(|| {
            key.match_indices('.').find_map(|(i, _)| {
                map.get(&key[..i])?
                    .as_object()?
                    .get(&key[i + 1..])
                    .and_then(&pick)
            })
        })
    })
}

pub(crate) fn level_of(map: &Map<String, Value>) -> Option<Cow<'_, str>> {
    first_of(map, &LEVEL_KEYS, |v| match v {
        Value::String(s) => Some(Level::text(decoded(s))),
        Value::Number(n) if n.is_i64() || n.is_u64() => {
            Some(Level::text(Cow::Owned(n.to_string())))
        }
        _ => None,
    })
}

pub(crate) fn message_of(map: &Map<String, Value>) -> Option<Cow<'_, str>> {
    first_of(map, &MESSAGE_KEYS, |v| v.as_str().map(decoded))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `summarize` keeps less than it reads; it says what reading the whole object says, and nothing of a line
    /// that is not one.
    #[test]
    fn a_summary_is_that_of_the_whole_object() {
        let deep = format!(
            r#"{{"level":"info","a":{}{}}}"#,
            "[".repeat(200),
            "]".repeat(200)
        );
        let mut lines: Vec<String> = [
            r#"{"level":"info","msg":"a"}"#,
            r#"{"l\u0065vel":"warn","message":"a\nb","x":{"level":"no"}}"#,
            r#"{"log":{"level":40,"other":1},"fields":{"message":"in"}}"#,
            r#"{"log.level":"error","fields.message":"dotted"}"#,
            r#"{"level":"info","level":{"a":1},"msg":"x","msg":[1]}"#,
            r#"{"log":{"level":"a"},"log":2,"fields":{"message":"b"},"fields":{}}"#,
            r#"{"level":1.5,"severity":true,"lvl":-3,"message":7,"msg":null,"event":"e"}"#,
            r#"{"msg":"\u001b[31mred"}"#,
            r#"{"level":"info","x":"\ud800"}"#,
            r#"{"level":"info","x":1e400}"#,
            r#"{"level":"info",}"#,
            r#"{"level":"info"} {"a":1}"#,
            r#"{"level":"info""#,
            "plain",
        ]
        .map(str::to_owned)
        .to_vec();
        lines.push(deep);
        // Every pair of the keys and shapes, so that order and repetition are covered.
        let keys = [
            "level",
            "log",
            "log.level",
            "fields",
            "message",
            "severity",
            "zz",
        ];
        let values = [
            r#""s""#,
            "3",
            "[1,{}]",
            r#"{"level":"n","message":"m"}"#,
            "null",
        ];
        for a in keys {
            for b in keys {
                for v in values {
                    for w in values {
                        lines.push(format!(r#"{{"{a}":{v},"{b}":{w}}}"#));
                    }
                }
            }
        }
        for line in lines {
            let text = clean(line.as_bytes());
            let whole = object(&text).as_ref().map(Summary::of).unwrap_or_default();
            assert_eq!(summarize(line.as_bytes()), whole, "{line}");
        }
    }
}
