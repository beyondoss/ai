//! A line's object read for counting: what [`object`](crate::record::object) would build, in buffers that are
//! used again for the next line. Keys and strings are places in the line, or in `unescaped` where the line
//! spells them with escapes, so reading a line allocates nothing once the buffers have grown.
//!
//! An object's members are sorted by key with a repeated key's last value alone, as in the map `object` builds.

use std::fmt;

use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};

use crate::record::looks_like_object;

/// Where a string is: in the line, or in `unescaped`.
#[derive(Clone, Copy)]
pub(crate) struct Span {
    at: usize,
    len: usize,
    own: bool,
}

#[derive(Clone, Copy)]
pub(crate) enum Item {
    Null,
    Bool(bool),
    Unsigned(u64),
    Signed(i64),
    Float(f64),
    Text(Span),
    /// The nodes from the first up to the second.
    Array(usize, usize),
    Object(usize, usize),
}

#[derive(Clone, Copy)]
pub(crate) struct Node {
    /// Empty for an element of an array.
    pub(crate) key: Span,
    pub(crate) item: Item,
}

const NO_KEY: Span = Span {
    at: 0,
    len: 0,
    own: false,
};

#[derive(Default)]
pub(crate) struct Tree {
    nodes: Vec<Node>,
    /// The members of the objects and arrays not yet closed.
    open: Vec<Node>,
    unescaped: String,
}

/// A line that has been read: its tree and the text the spans point into.
#[derive(Clone, Copy)]
pub(crate) struct Read<'a> {
    text: &'a str,
    tree: &'a Tree,
}

impl<'a> Read<'a> {
    pub(crate) fn str(self, span: Span) -> &'a str {
        let from = if span.own {
            &self.tree.unescaped
        } else {
            self.text
        };
        from.get(span.at..span.at + span.len).unwrap_or_default()
    }

    pub(crate) fn nodes(self, from: usize, to: usize) -> &'a [Node] {
        self.tree.nodes.get(from..to).unwrap_or_default()
    }

    /// The member `key` of an object's nodes.
    pub(crate) fn member(self, of: &[Node], key: &str) -> Option<Item> {
        of.binary_search_by(|n| self.str(n.key).cmp(key))
            .ok()
            .and_then(|i| of.get(i))
            .map(|n| n.item)
    }
}

impl Tree {
    /// The line's object, or `None` for a line that is not one: exactly the lines `object` answers for.
    pub(crate) fn read<'a>(&'a mut self, text: &'a str) -> Option<(Read<'a>, &'a [Node])> {
        if !looks_like_object(text) {
            return None;
        }
        self.nodes.clear();
        self.open.clear();
        self.unescaped.clear();
        let mut json = serde_json::Deserializer::from_str(text);
        let root = json.deserialize_map(Value { text, tree: self }).ok()?;
        json.end().ok()?;
        let read = Read { text, tree: self };
        match root {
            Item::Object(from, to) => Some((read, read.nodes(from, to))),
            _ => None,
        }
    }

    fn keep(&mut self, s: &str) -> Span {
        let at = self.unescaped.len();
        self.unescaped.push_str(s);
        Span {
            at,
            len: s.len(),
            own: true,
        }
    }
}

struct Value<'t, 'a> {
    text: &'a str,
    tree: &'t mut Tree,
}

impl<'a> Value<'_, 'a> {
    fn borrowed(&self, s: &'a str) -> Span {
        Span {
            at: s.as_ptr() as usize - self.text.as_ptr() as usize,
            len: s.len(),
            own: false,
        }
    }
}

impl<'de> DeserializeSeed<'de> for Value<'_, 'de> {
    type Value = Item;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Item, D::Error> {
        d.deserialize_any(self)
    }
}

/// A key: borrowed from the line where it can be.
struct Key<'t, 'a>(Value<'t, 'a>);

impl<'de> DeserializeSeed<'de> for Key<'_, 'de> {
    type Value = Span;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Span, D::Error> {
        d.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for Key<'_, 'de> {
    type Value = Span;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a key")
    }

    fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Span, E> {
        Ok(self.0.borrowed(v))
    }

    fn visit_str<E>(self, v: &str) -> Result<Span, E> {
        Ok(self.0.tree.keep(v))
    }
}

impl<'de> Visitor<'de> for Value<'_, 'de> {
    type Value = Item;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Item, E> {
        Ok(Item::Bool(v))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Item, E> {
        Ok(Item::Unsigned(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Item, E> {
        Ok(Item::Signed(v))
    }

    fn visit_f64<E>(self, v: f64) -> Result<Item, E> {
        Ok(Item::Float(v))
    }

    fn visit_unit<E>(self) -> Result<Item, E> {
        Ok(Item::Null)
    }

    fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Item, E> {
        Ok(Item::Text(self.borrowed(v)))
    }

    fn visit_str<E>(self, v: &str) -> Result<Item, E> {
        Ok(Item::Text(self.tree.keep(v)))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Item, A::Error> {
        let Value { text, tree } = self;
        let mark = tree.open.len();
        while let Some(item) = seq.next_element_seed(Value { text, tree })? {
            tree.open.push(Node { key: NO_KEY, item });
        }
        let from = tree.nodes.len();
        tree.nodes.extend(tree.open.drain(mark..));
        Ok(Item::Array(from, tree.nodes.len()))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Item, A::Error> {
        let Value { text, tree } = self;
        let mark = tree.open.len();
        while let Some(key) = map.next_key_seed(Key(Value { text, tree }))? {
            let item = map.next_value_seed(Value { text, tree })?;
            tree.open.push(Node { key, item });
        }
        let Tree {
            nodes,
            open,
            unescaped,
        } = tree;
        let str = |span: Span| {
            let from: &str = if span.own { unescaped } else { text };
            from.get(span.at..span.at + span.len).unwrap_or_default()
        };
        // Stable: of a repeated key the last stays last.
        if let Some(members) = open.get_mut(mark..)
            && !cfg!(feature = "mut_fields_in_line_order")
        {
            members.sort_by(|a, b| str(a.key).cmp(str(b.key)));
        }
        let from = nodes.len();
        let mut members = open.drain(mark..).peekable();
        while let Some(node) = members.next() {
            let repeated = members
                .peek()
                .is_some_and(|next| str(next.key) == str(node.key));
            if !repeated || cfg!(feature = "mut_fields_counts_every_repeat") {
                nodes.push(node);
            }
        }
        drop(members);
        Ok(Item::Object(from, nodes.len()))
    }
}
