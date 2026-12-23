//! Which fields lines have, their types and commonest values (`GET /v1/logs/fields`).
//!
//! Bounded: [`MAX_FIELDS`] names, [`MAX_VALUES`] distinct values each, none over [`VALUE_BYTES`].

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;

use serde_json::{Map, Value};

use crate::eval::Scalar;
use crate::level::{LEVEL_KEYS, Level};
use crate::record::{Meta, any_at, clean, decoded, level_of, message_of, named};
use crate::tree::{Item, Node, Read, Tree};

pub const MAX_FIELDS: usize = 200;
pub const MAX_VALUES: usize = 100;
pub const VALUE_BYTES: usize = 128;
/// How many of a field's values are answered.
pub const TOP: usize = 10;
/// Keys a line's JSON cannot be searched under: these names mean something else.
const TAKEN: [&str; 6] = ["job", "run", "stream", "timestamp", "level", "message"];

/// Cut `s` to at most `max` bytes; whether it was cut.
pub(crate) fn truncate(s: &mut String, max: usize) -> bool {
    if s.len() <= max {
        return false;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s.truncate(end);
    true
}

/// A line's values by name, for counting.
pub(crate) struct Doc<'a> {
    text: Cow<'a, str>,
    meta: Meta<'a>,
    map: Option<Map<String, Value>>,
    /// The line's text was not read; its `level`, when known.
    unread: Option<Option<&'a str>>,
}

impl<'a> Doc<'a> {
    /// `names`: the fields that will be asked of it, with the keys a `level` and a `message` are taken from.
    pub(crate) fn new(line: &'a [u8], meta: &Meta<'a>, names: &[String]) -> Doc<'a> {
        let text = clean(line);
        let map = named(&text, names);
        Doc {
            text,
            meta: *meta,
            map,
            unread: None,
        }
    }

    /// A line known by its facts and `level` only: it has no `message` or other field.
    pub(crate) fn unread(meta: &Meta<'a>, level: Option<&'a str>) -> Doc<'a> {
        Doc {
            text: Cow::Borrowed(""),
            meta: *meta,
            map: None,
            unread: Some(level),
        }
    }

    fn scalar<T>(&self, name: &str, pick: impl Fn(&Scalar<'_>) -> Option<T>) -> Option<T> {
        let text = |s: &str| pick(&Scalar::Text(Cow::Borrowed(s)));
        match name {
            "job" => text(self.meta.job),
            "stream" => text(self.meta.stream),
            "run" => pick(&Scalar::Run(self.meta.run)),
            "timestamp" => pick(&Scalar::Time(self.meta.time_ms)),
            "level" => match self.unread {
                Some(level) => text(level?),
                None => text(&level_of(self.map.as_ref()?)?),
            },
            "message" if self.unread.is_some() => None,
            "message" => match &self.map {
                Some(map) => text(&message_of(map)?),
                None => text(&self.text),
            },
            _ => {
                let mut found = None;
                // The first value that is one: not inside an array, not null, not an object.
                let map = self.map.as_ref()?;
                any_at(map, name, &mut |v| {
                    if !matches!(v, Value::Null) {
                        found = pick(&Scalar::of(v));
                    }
                    found.is_some()
                });
                found
            }
        }
    }

    pub(crate) fn value(&self, name: &str) -> Option<String> {
        self.scalar(name, |s| s.text().map(Cow::into_owned))
    }

    pub(crate) fn number(&self, name: &str) -> Option<f64> {
        self.scalar(name, |s| s.number().map(|n| n.as_f64()))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldType {
    String,
    Number,
    Boolean,
    /// Seen with more than one of the above.
    Mixed,
}

impl FieldType {
    pub fn name(self) -> &'static str {
        match self {
            FieldType::String => "string",
            FieldType::Number => "number",
            FieldType::Boolean => "boolean",
            FieldType::Mixed => "mixed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldInfo {
    /// As a query writes it: nested keys joined by dots.
    pub name: String,
    pub kind: FieldType,
    /// Values seen: a line with an array counts each element.
    pub count: u64,
    /// The commonest, most first.
    pub values: Vec<(String, u64)>,
    /// Not every value was counted: there were too many, or one too long.
    pub capped: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fields {
    /// By name.
    pub fields: Vec<FieldInfo>,
    /// Some field names were left out.
    pub capped: bool,
}

struct Seen {
    kind: FieldType,
    count: u64,
    values: HashMap<String, u64>,
    capped: bool,
}

#[derive(Default)]
pub struct FieldCatalog {
    fields: BTreeMap<String, Seen>,
    capped: bool,
    /// The line being counted, its field's name and its number as text: used again for the next line.
    tree: Tree,
    path: String,
    number: String,
}

/// The `level` of an object, as [`level_of`](crate::record::level_of) takes it from the map.
fn level<'a>(line: Read<'a>, object: &[Node]) -> Option<Cow<'a, str>> {
    let word = |item| match item {
        Item::Text(span) => Some(Level::text(decoded(line.str(span)))),
        Item::Unsigned(n) => Some(Level::text(Cow::Owned(n.to_string()))),
        Item::Signed(n) => Some(Level::text(Cow::Owned(n.to_string()))),
        _ => None,
    };
    LEVEL_KEYS.iter().find_map(|key| {
        line.member(object, key).and_then(word).or_else(|| {
            key.match_indices('.').find_map(|(i, _)| {
                let Item::Object(from, to) = line.member(object, &key[..i])? else {
                    return None;
                };
                line.member(line.nodes(from, to), &key[i + 1..])
                    .and_then(word)
            })
        })
    })
}

impl FieldCatalog {
    pub fn add(&mut self, line: &[u8]) {
        let text = clean(line);
        // Taken out while the line is counted: what is read from it is borrowed while `self` is written.
        let mut tree = std::mem::take(&mut self.tree);
        let mut path = std::mem::take(&mut self.path);
        if let Some((read, object)) = tree.read(&text) {
            if let Some(level) = level(read, object) {
                self.note("level", FieldType::String, &level);
            }
            path.clear();
            self.walk(&mut path, read, object);
        }
        tree.give_back();
        if path.capacity() > VALUE_BYTES * 16 {
            path = String::new();
        }
        self.tree = tree;
        self.path = path;
    }

    /// The bytes held for reading lines, for the test that a long line's are given back.
    #[doc(hidden)]
    pub fn line_buffers(&self) -> usize {
        self.tree.held() + self.path.capacity() + self.number.capacity()
    }

    fn walk(&mut self, path: &mut String, line: Read<'_>, object: &[Node]) {
        for member in object {
            let len = path.len();
            if len > 0 {
                path.push('.');
            }
            path.push_str(line.str(member.key));
            self.value(path, line, member.item);
            path.truncate(len);
        }
    }

    fn value(&mut self, path: &mut String, line: Read<'_>, item: Item) {
        let number = match item {
            Item::Null => return,
            Item::Array(from, to) => {
                return line
                    .elements(from, to)
                    .iter()
                    .for_each(|&e| self.value(path, line, e));
            }
            Item::Object(from, to) => return self.walk(path, line, line.nodes(from, to)),
            Item::Text(_) | Item::Bool(_) => None,
            // Written as `serde_json` writes it: that is the text a query matches.
            Item::Unsigned(n) => Some(serde_json::Number::from(n)),
            Item::Signed(n) => Some(serde_json::Number::from(n)),
            Item::Float(n) => serde_json::Number::from_f64(n),
        };
        if TAKEN.contains(&path.as_str()) {
            return;
        }
        match (item, number) {
            (Item::Text(span), _) => {
                self.note(path, FieldType::String, &decoded(line.str(span)));
            }
            (Item::Bool(b), _) => {
                self.note(path, FieldType::Boolean, if b { "true" } else { "false" });
            }
            (_, Some(n)) => {
                let mut text = std::mem::take(&mut self.number);
                text.clear();
                let _ = write!(text, "{n}");
                self.note(path, FieldType::Number, &text);
                self.number = text;
            }
            _ => {}
        }
    }

    fn note(&mut self, name: &str, kind: FieldType, value: &str) {
        // Looked up first, added only if new: a name is nearly always there already.
        if !self.fields.contains_key(name) {
            if self.fields.len() >= MAX_FIELDS || name.len() > VALUE_BYTES {
                self.capped = true;
                return;
            }
            let seen = Seen {
                kind,
                count: 0,
                values: HashMap::new(),
                capped: false,
            };
            self.fields.insert(name.to_owned(), seen);
        }
        let Some(seen) = self.fields.get_mut(name) else {
            return;
        };
        seen.count += 1;
        if seen.kind != kind {
            seen.kind = FieldType::Mixed;
        }
        if let Some(n) = seen.values.get_mut(value) {
            *n += 1;
        } else if seen.values.len() < MAX_VALUES && value.len() <= VALUE_BYTES {
            seen.values.insert(value.to_owned(), 1);
        } else {
            seen.capped = true;
        }
    }

    pub fn finish(self) -> Fields {
        let fields = self
            .fields
            .into_iter()
            .map(|(name, seen)| {
                let mut values: Vec<_> = seen.values.into_iter().collect();
                values.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                values.truncate(TOP);
                FieldInfo {
                    name,
                    kind: seen.kind,
                    count: seen.count,
                    values,
                    capped: seen.capped,
                }
            })
            .collect();
        Fields {
            fields,
            capped: self.capped,
        }
    }
}
