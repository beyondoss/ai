//! Which fields lines have, their types and commonest values (`GET /v1/logs/fields`).
//!
//! Bounded: [`MAX_FIELDS`] names, [`MAX_VALUES`] distinct values each, none over [`VALUE_BYTES`].

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};

use serde_json::{Map, Value};

use crate::eval::Scalar;
use crate::record::{Meta, any_at, clean, level_of, message_of, object};

pub const MAX_FIELDS: usize = 200;
pub const MAX_VALUES: usize = 100;
pub const VALUE_BYTES: usize = 128;
/// How many of a field's values are answered.
const TOP: usize = 10;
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
}

impl<'a> Doc<'a> {
    pub(crate) fn new(line: &'a [u8], meta: &Meta<'a>) -> Doc<'a> {
        let text = clean(line);
        let map = object(&text);
        Doc {
            text,
            meta: *meta,
            map,
        }
    }

    fn scalar<T>(&self, name: &str, pick: impl Fn(&Scalar<'_>) -> Option<T>) -> Option<T> {
        let text = |s: &str| pick(&Scalar::Text(Cow::Borrowed(s)));
        match name {
            "job" => text(self.meta.job),
            "stream" => text(self.meta.stream),
            "run" => pick(&Scalar::Run(self.meta.run)),
            "timestamp" => pick(&Scalar::Time(self.meta.time_ms)),
            "level" => text(&level_of(self.map.as_ref()?)?),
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
}

impl FieldCatalog {
    pub fn add(&mut self, line: &[u8]) {
        let text = clean(line);
        let Some(map) = object(&text) else {
            return;
        };
        if let Some(level) = level_of(&map) {
            self.note("level", FieldType::String, &level);
        }
        let mut path = String::new();
        self.walk(&mut path, &map);
    }

    fn walk(&mut self, path: &mut String, map: &Map<String, Value>) {
        for (key, v) in map {
            let len = path.len();
            if len > 0 {
                path.push('.');
            }
            path.push_str(key);
            self.value(path, v);
            path.truncate(len);
        }
    }

    fn value(&mut self, path: &mut String, v: &Value) {
        let kind = match v {
            Value::Null => return,
            Value::Array(a) => return a.iter().for_each(|e| self.value(path, e)),
            Value::Object(m) => return self.walk(path, m),
            Value::String(_) => FieldType::String,
            Value::Number(_) => FieldType::Number,
            Value::Bool(_) => FieldType::Boolean,
        };
        if TAKEN.contains(&path.as_str()) {
            return;
        }
        if let Some(text) = Scalar::of(v).text() {
            self.note(path, kind, &text);
        }
    }

    fn note(&mut self, name: &str, kind: FieldType, value: &str) {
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
                values.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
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
