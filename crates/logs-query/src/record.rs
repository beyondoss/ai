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
    with_summary(line, |level, message| Summary {
        level: level.map(str::to_owned),
        message: message.map(str::to_owned),
    })
}

/// [`summarize`] for a caller that only looks: `level` and `message` borrowed, and nothing allocated for a JSON
/// line that spells them without escapes. Every entry a read gives is summarized, so this is what a plain read
/// pays for a JSON line.
pub fn with_summary<R>(line: &[u8], look: impl FnOnce(Option<&str>, Option<&str>) -> R) -> R {
    let text = clean(line);
    let found = Found::of(&text);
    let level = found
        .as_ref()
        .and_then(|f| f.first(0, &LEVEL_KEYS, level_word));
    let message = found
        .as_ref()
        .and_then(|f| f.first(LEVEL_KEYS.len(), &MESSAGE_KEYS, message_word));
    look(level.as_deref(), message.as_deref())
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
        Cow::Borrowed(b) => text_of(b),
        Cow::Owned(b) => Cow::Owned(text_of(&b).into_owned()),
    }
}

/// `b` as text, what is not UTF-8 replaced. Nearly every line is, and std checks that several times faster than
/// the lossy read does.
fn text_of(b: &[u8]) -> Cow<'_, str> {
    match std::str::from_utf8(b) {
        Ok(text) => Cow::Borrowed(text),
        Err(_) => String::from_utf8_lossy(b),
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

/// [`object`] with only the members a lookup of one of `names` can reach: a key that is a name, or what a name
/// has before one of its dots. The line is read whole, so it is an object exactly when [`object`] says so.
pub(crate) fn named(text: &str, names: &[String]) -> Option<Map<String, Value>> {
    if !looks_like_object(text) {
        return None;
    }
    let mut json = serde_json::Deserializer::from_str(text);
    let kept = json.deserialize_map(Named(names)).ok()?;
    json.end().ok()?;
    Some(kept)
}

/// Whether a lookup of one of `names` can reach the member `key`.
pub(crate) fn reached(key: &str, names: &[String]) -> bool {
    names.iter().any(|name| {
        name.strip_prefix(key).is_some_and(|rest| {
            rest.is_empty() || rest.starts_with('.') && !cfg!(feature = "mut_named_forgets_dotted")
        })
    })
}

struct Named<'n>(&'n [String]);

impl<'de> Visitor<'de> for Named<'_> {
    type Value = Map<String, Value>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut kept = Map::new();
        while let Some(Text(key)) = map.next_key()? {
            if reached(&key, self.0) {
                // A repeated key's last value wins, as in `object`.
                if !(cfg!(feature = "mut_named_keeps_first") && kept.contains_key(&*key)) {
                    let value = map.next_value()?;
                    kept.insert(key.into_owned(), value);
                    continue;
                }
            }
            map.next_value_seed(Skip)?;
        }
        Ok(kept)
    }
}

/// A value a `level` or a `message` can be taken from.
enum Picked<'a> {
    Text(Cow<'a, str>),
    Int(i128),
    Other,
}

const SLOTS: usize = LEVEL_KEYS.len() + MESSAGE_KEYS.len();

/// The key of a slot: [`LEVEL_KEYS`], then [`MESSAGE_KEYS`].
fn key_of(slot: usize) -> &'static str {
    match LEVEL_KEYS.get(slot) {
        Some(key) => key,
        None => MESSAGE_KEYS[slot - LEVEL_KEYS.len()],
    }
}

/// What a line's object holds under each key: as written, and one object down for a dotted key.
struct Found<'a> {
    direct: [Option<Picked<'a>>; SLOTS],
    nested: [Option<Picked<'a>>; SLOTS],
}

impl<'de> Found<'de> {
    /// The line is read whole, so it is an object exactly when [`object`] says so, and nothing else of it is kept.
    fn of(text: &'de str) -> Option<Self> {
        if !looks_like_object(text) {
            return None;
        }
        let mut found = Found {
            direct: [const { None }; SLOTS],
            nested: [const { None }; SLOTS],
        };
        let mut json = serde_json::Deserializer::from_str(text);
        json.deserialize_map(Top(&mut found)).ok()?;
        json.end().ok()?;
        Some(found)
    }

    /// What `pick` takes from the first of `keys`, whose slots begin at `from`, it takes anything from.
    fn first<'s>(
        &'s self,
        from: usize,
        keys: &[&str],
        pick: fn(&'s Picked<'de>) -> Option<Cow<'s, str>>,
    ) -> Option<Cow<'s, str>> {
        (from..from + keys.len()).find_map(|slot| {
            self.direct[slot]
                .as_ref()
                .and_then(pick)
                .or_else(|| self.nested[slot].as_ref().and_then(pick))
        })
    }
}

fn level_word<'s>(v: &'s Picked<'_>) -> Option<Cow<'s, str>> {
    match v {
        Picked::Text(s) => Some(Level::text(decoded(s))),
        Picked::Int(n) => Some(Level::text(Cow::Owned(n.to_string()))),
        Picked::Other => None,
    }
}

fn message_word<'s>(v: &'s Picked<'_>) -> Option<Cow<'s, str>> {
    match v {
        Picked::Text(s) => Some(decoded(s)),
        _ => None,
    }
}

/// The line's object.
struct Top<'f, 'de>(&'f mut Found<'de>);

impl<'de> Visitor<'de> for Top<'_, 'de> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while let Some(Text(key)) = map.next_key()? {
            let under = |slot: &usize| {
                key_of(*slot)
                    .strip_prefix(&*key)
                    .is_some_and(|rest| rest.starts_with('.'))
            };
            let named = (0..SLOTS).find(|&slot| key_of(slot) == key);
            let begins = (0..SLOTS).any(|slot| under(&slot));
            if named.is_none() && !begins {
                map.next_value_seed(Skip)?;
                continue;
            }
            // A repeated key's last value wins, as in `object`: and with it what was under the one before.
            for slot in (0..SLOTS).filter(under) {
                self.0.nested[slot] = None;
            }
            let value = map.next_value_seed(Member {
                under: begins.then_some((&*key, &mut self.0.nested)),
            })?;
            if let Some(slot) = named {
                self.0.direct[slot] = Some(value);
            }
        }
        Ok(())
    }
}

/// A member a key names or begins. `under`: its name and where the members of it that finish a key go.
struct Member<'f, 'k, 'de> {
    under: Option<(&'k str, &'f mut [Option<Picked<'de>>; SLOTS])>,
}

impl<'de> DeserializeSeed<'de> for Member<'_, '_, 'de> {
    type Value = Picked<'de>;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Picked<'de>, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Member<'_, '_, 'de> {
    type Value = Picked<'de>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_bool<E>(self, _: bool) -> Result<Picked<'de>, E> {
        Ok(Picked::Other)
    }

    fn visit_i64<E>(self, v: i64) -> Result<Picked<'de>, E> {
        Ok(Picked::Int(v.into()))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Picked<'de>, E> {
        Ok(Picked::Int(v.into()))
    }

    fn visit_f64<E>(self, _: f64) -> Result<Picked<'de>, E> {
        Ok(Picked::Other)
    }

    fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Picked<'de>, E> {
        Ok(Picked::Text(Cow::Borrowed(v)))
    }

    fn visit_str<E>(self, v: &str) -> Result<Picked<'de>, E> {
        Ok(Picked::Text(Cow::Owned(v.to_owned())))
    }

    fn visit_unit<E>(self) -> Result<Picked<'de>, E> {
        Ok(Picked::Other)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Picked<'de>, A::Error> {
        Skip.visit_seq(seq)?;
        Ok(Picked::Other)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Picked<'de>, A::Error> {
        let Some((name, nested)) = self.under else {
            Skip.visit_map(map)?;
            return Ok(Picked::Other);
        };
        while let Some(Text(key)) = map.next_key()? {
            let slot = (0..SLOTS).find(|&slot| {
                key_of(slot)
                    .strip_prefix(name)
                    .and_then(|rest| rest.strip_prefix('.'))
                    == Some(&*key)
            });
            match slot {
                Some(slot) => {
                    nested[slot] = Some(map.next_value_seed(Member { under: None })?);
                }
                None => map.next_value_seed(Skip)?,
            }
        }
        Ok(Picked::Other)
    }
}

/// A value read and dropped. Read as `object` reads it, not skipped: the same lines are refused.
#[derive(Clone, Copy)]
pub(crate) struct Skip;

impl<'de> DeserializeSeed<'de> for Skip {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Skip {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while seq.next_element_seed(Skip)?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while map.next_key_seed(Skip)?.is_some() {
            map.next_value_seed(Skip)?;
        }
        Ok(())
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
