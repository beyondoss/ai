//! Which fields lines have, their types and commonest values (`GET /v1/logs/fields`).
//!
//! Bounded: [`MAX_FIELDS`] names, [`MAX_VALUES`] distinct values each, none over [`VALUE_BYTES`].

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::hash::{BuildHasherDefault, Hasher};

use crate::eval::Scalar;
use crate::level::{LEVEL_KEYS, Level, MESSAGE_KEYS};
use crate::record::{Meta, clean, decoded};
use crate::tree::{Item, Node, Read, Tree};

pub const MAX_FIELDS: usize = 200;
pub const MAX_VALUES: usize = 100;
pub const VALUE_BYTES: usize = 128;
/// How many of a field's values are answered.
pub const TOP: usize = 10;
/// Keys a line's JSON cannot be searched under: these names mean something else.
const TAKEN: [&str; 6] = ["job", "run", "stream", "timestamp", "level", "message"];

/// A line a chart counts: its facts, and what of its object was read, borrowed from the line and from `Tree`.
pub(crate) struct Doc<'a> {
    text: &'a str,
    meta: Meta<'a>,
    json: Option<(Read<'a>, &'a [Node])>,
    /// A line too long to read: the level known of it, and nothing else of its text.
    unread: Option<Option<&'a str>>,
}

impl<'a> Doc<'a> {
    /// `text` is the cleaned line. `names`: the members of its object to read; `None` to read none.
    pub(crate) fn new(
        text: &'a str,
        meta: &Meta<'a>,
        tree: &'a mut Tree,
        names: Option<&[String]>,
    ) -> Doc<'a> {
        let json = names.and_then(|names| tree.read_only(text, Some(names)));
        Doc {
            text,
            meta: *meta,
            json,
            unread: None,
        }
    }

    pub(crate) fn unread(meta: &Meta<'a>, level: Option<&'a str>) -> Doc<'a> {
        Doc {
            text: "",
            meta: *meta,
            json: None,
            unread: Some(level),
        }
    }

    /// What `pick` takes from the first value named `name` that it takes anything from.
    fn scalar<T>(&self, name: &str, mut pick: impl FnMut(&Scalar<'_>) -> Option<T>) -> Option<T> {
        let mut text = |s: &str| pick(&Scalar::Text(Cow::Borrowed(s)));
        match name {
            "job" => text(self.meta.job),
            "stream" => text(self.meta.stream),
            "run" => pick(&Scalar::Run(self.meta.run)),
            "timestamp" => pick(&Scalar::Time(self.meta.time_ms)),
            "level" => match self.unread {
                Some(level) => text(level?),
                None => {
                    let (line, object) = self.json?;
                    text(&level(line, object)?)
                }
            },
            "message" if self.unread.is_some() => None,
            "message" => match self.json {
                Some((line, object)) => text(&message(line, object)?),
                None => text(self.text),
            },
            _ => {
                let (line, object) = self.json?;
                let mut found = None;
                // The first value that is one: not inside an array, not null, not an object.
                any_at(line, object, name, &mut |item| {
                    let number = match item {
                        Item::Text(span) => {
                            found = pick(&Scalar::Text(decoded(line.str(span))));
                            None
                        }
                        Item::Bool(b) => {
                            found = pick(&Scalar::Bool(b));
                            None
                        }
                        Item::Unsigned(n) => Some(serde_json::Number::from(n)),
                        Item::Signed(n) => Some(serde_json::Number::from(n)),
                        Item::Float(n) => serde_json::Number::from_f64(n),
                        Item::Null | Item::Array(..) | Item::Object(..) => None,
                    };
                    if let Some(n) = number {
                        found = pick(&Scalar::Number(&n));
                    }
                    found.is_some()
                });
                found
            }
        }
    }

    /// Give `look` the text of the value named `name`. Nothing is allocated: a string is lent from the line, and
    /// a number is written into `number`.
    pub(crate) fn value<R>(
        &self,
        name: &str,
        number: &mut String,
        look: impl FnOnce(&str) -> R,
    ) -> Option<R> {
        let mut look = Some(look);
        self.scalar(name, |scalar| {
            number.clear();
            let text = match scalar {
                Scalar::Text(s) => s.as_ref(),
                Scalar::Number(n) => {
                    let _ = write!(number, "{n}");
                    number.as_str()
                }
                Scalar::Run(n) => {
                    let _ = write!(number, "{n}");
                    number.as_str()
                }
                Scalar::Time(t) => {
                    let _ = write!(number, "{t}");
                    number.as_str()
                }
                Scalar::Bool(true) => "true",
                Scalar::Bool(false) => "false",
                Scalar::Null => "null",
                Scalar::Object => return None,
            };
            look.take().map(|look| look(text))
        })
    }

    pub(crate) fn number(&self, name: &str) -> Option<f64> {
        self.scalar(name, |s| s.number().map(|n| n.as_f64()))
    }
}

/// [`any_at`](crate::record::any_at) over a line read into a [`Tree`].
fn any_at(line: Read<'_>, object: &[Node], name: &str, f: &mut dyn FnMut(Item) -> bool) -> bool {
    if line
        .member(object, name)
        .is_some_and(|v| any_element(line, v, f))
    {
        return true;
    }
    name.match_indices('.').any(|(i, _)| {
        line.member(object, &name[..i])
            .is_some_and(|v| any_below(line, v, &name[i + 1..], f))
    })
}

fn any_below(line: Read<'_>, v: Item, rest: &str, f: &mut dyn FnMut(Item) -> bool) -> bool {
    match v {
        Item::Object(from, to) => any_at(line, line.nodes(from, to), rest, f),
        Item::Array(from, to) => line
            .elements(from, to)
            .iter()
            .any(|&e| any_below(line, e, rest, f)),
        _ => false,
    }
}

fn any_element(line: Read<'_>, v: Item, f: &mut dyn FnMut(Item) -> bool) -> bool {
    match v {
        Item::Array(from, to) => line
            .elements(from, to)
            .iter()
            .any(|&e| any_element(line, e, f)),
        v => f(v),
    }
}

/// [`message_of`](crate::record::message_of) over a line read into a [`Tree`].
fn message<'a>(line: Read<'a>, object: &[Node]) -> Option<Cow<'a, str>> {
    MESSAGE_KEYS.iter().find_map(|key| {
        first_under(line, object, key, |item| match item {
            Item::Text(span) => Some(decoded(line.str(span))),
            _ => None,
        })
    })
}

/// What `pick` takes from the member `key`, or else from one object down where `key` is dotted.
fn first_under<'a>(
    line: Read<'a>,
    object: &[Node],
    key: &str,
    pick: impl Fn(Item) -> Option<Cow<'a, str>>,
) -> Option<Cow<'a, str>> {
    line.member(object, key).and_then(&pick).or_else(|| {
        key.match_indices('.').find_map(|(i, _)| {
            let Item::Object(from, to) = line.member(object, &key[..i])? else {
                return None;
            };
            line.member(line.nodes(from, to), &key[i + 1..])
                .and_then(&pick)
        })
    })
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
    values: Table<u64>,
    capped: bool,
}

/// A table by a short string or a few. The hash is cheap and not keyed: a table holds at most [`MAX_VALUES`],
/// [`MAX_FIELDS`] or a chart's [`MAX_GROUPS`](crate::MAX_GROUPS) entries, so strings made to collide cost at most that many comparisons.
pub(crate) type Table<V, K = String> = HashMap<K, V, BuildHasherDefault<Quick>>;

/// A multiply and a rotate for each eight bytes.
#[derive(Default)]
pub(crate) struct Quick(u64);

impl Quick {
    fn mix(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(0x517c_c1b7_2722_0a95);
    }
}

impl Hasher for Quick {
    fn write(&mut self, bytes: &[u8]) {
        let (words, rest) = bytes.as_chunks::<8>();
        for word in words {
            self.mix(u64::from_le_bytes(*word));
        }
        if !rest.is_empty() {
            let word = rest.iter().rev().fold(0, |w, &b| w << 8 | u64::from(b));
            self.mix(word);
        }
    }

    fn write_u8(&mut self, byte: u8) {
        self.mix(byte.into());
    }

    fn finish(&self) -> u64 {
        // The high bits are the well mixed ones, and a table takes its place from the low ones.
        self.0.rotate_left(26)
    }
}

#[derive(Default)]
pub struct FieldCatalog {
    /// Each field's name and what is held of it, as first seen.
    fields: Vec<(String, Seen)>,
    /// Where in `fields` a name is.
    places: Table<usize>,
    /// The place after the last one counted: lines of a shape name their fields in one order.
    next: usize,
    capped: bool,
    /// The line being counted, its field's name and its number as text: used again for the next line.
    tree: Tree,
    path: String,
    number: String,
}

/// The `level` of an object, as [`level_of`](crate::record::level_of) takes it from the map.
/// [`level_of`](crate::record::level_of) over a line read into a [`Tree`].
fn level<'a>(line: Read<'a>, object: &[Node]) -> Option<Cow<'a, str>> {
    let word = |item| match item {
        Item::Text(span) => Some(Level::text(decoded(line.str(span)))),
        Item::Unsigned(n) => Some(Level::text(Cow::Owned(n.to_string()))),
        Item::Signed(n) => Some(Level::text(Cow::Owned(n.to_string()))),
        _ => None,
    };
    LEVEL_KEYS
        .iter()
        .find_map(|key| first_under(line, object, key, word))
}

impl FieldCatalog {
    pub fn add(&mut self, line: &[u8]) {
        let text = clean(line);
        // Taken out while the line is counted: what is read from it is borrowed while `self` is written.
        let mut tree = std::mem::take(&mut self.tree);
        let mut path = std::mem::take(&mut self.path);
        self.next = 0;
        if let Some((read, object)) = tree.read(&text) {
            if let Some(level) = level(read, object) {
                self.note("level", FieldType::String, &level);
            }
            path.clear();
            for member in object {
                let name = read.str(member.key);
                self.value(&mut path, Some(name), read, member.item);
            }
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
            self.value(path, None, line, member.item);
            path.truncate(len);
        }
    }

    /// `own`: the name of a member of the line's own object, which is lent from the line; one further down is named
    /// by `path`.
    fn value(&mut self, path: &mut String, own: Option<&str>, line: Read<'_>, item: Item) {
        let number = match item {
            Item::Null => return,
            Item::Array(from, to) => {
                return line
                    .elements(from, to)
                    .iter()
                    .for_each(|&e| self.value(path, own, line, e));
            }
            Item::Object(from, to) => {
                let len = path.len();
                path.push_str(own.unwrap_or_default());
                self.walk(path, line, line.nodes(from, to));
                path.truncate(len);
                return;
            }
            Item::Text(_) | Item::Bool(_) => None,
            // Written as `serde_json` writes it: that is the text a query matches.
            Item::Unsigned(n) => Some(serde_json::Number::from(n)),
            Item::Signed(n) => Some(serde_json::Number::from(n)),
            Item::Float(n) => serde_json::Number::from_f64(n),
        };
        let name = own.unwrap_or(path);
        if TAKEN.contains(&name) {
            return;
        }
        match (item, number) {
            (Item::Text(span), _) => {
                self.note(name, FieldType::String, &decoded(line.str(span)));
            }
            (Item::Bool(b), _) => {
                self.note(name, FieldType::Boolean, if b { "true" } else { "false" });
            }
            (_, Some(n)) => {
                let mut text = std::mem::take(&mut self.number);
                text.clear();
                let _ = write!(text, "{n}");
                self.note(name, FieldType::Number, &text);
                self.number = text;
            }
            _ => {}
        }
    }

    fn note(&mut self, name: &str, kind: FieldType, value: &str) {
        let place = match self.fields.get(self.next) {
            Some((expected, _)) if expected == name => self.next,
            _ => match self.places.get(name) {
                Some(&place) => place,
                None => {
                    if self.fields.len() >= MAX_FIELDS || name.len() > VALUE_BYTES {
                        self.capped = true;
                        return;
                    }
                    let seen = Seen {
                        kind,
                        count: 0,
                        values: Table::default(),
                        capped: false,
                    };
                    self.places.insert(name.to_owned(), self.fields.len());
                    self.fields.push((name.to_owned(), seen));
                    self.fields.len() - 1
                }
            },
        };
        self.next = place + 1;
        let Some((_, seen)) = self.fields.get_mut(place) else {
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

    pub fn finish(mut self) -> Fields {
        self.fields.sort_unstable_by(|a, b| a.0.cmp(&b.0));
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
