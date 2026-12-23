//! A line's object read for counting: what [`object`](crate::record::object) would build, in buffers that are
//! used again for the next line. Keys and strings are places in the line, or in `unescaped` where the line
//! spells them with escapes, so reading a line allocates nothing once the buffers have grown.
//!
//! An object's members are sorted by key with a repeated key's last value alone, as in the map `object` builds.

use std::fmt;

use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};

use crate::record::{Skip, looks_like_object, reached};

/// Where a string is: in the line, or in `unescaped` (the top bit of `len`). Eight bytes, so that a node is
/// small: a long line has very many of them.
#[derive(Clone, Copy)]
pub(crate) struct Span {
    at: u32,
    len: u32,
}

const OWN: u32 = 1 << 31;

impl Span {
    fn of(at: usize, len: usize, own: u32) -> Span {
        // A line is under 2 GiB: its spans are too.
        Span {
            at: u32::try_from(at).unwrap_or(0),
            len: u32::try_from(len).unwrap_or(0) | own,
        }
    }

    fn range(self) -> std::ops::Range<usize> {
        let at = self.at as usize;
        at..at + (self.len & !OWN) as usize
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Item {
    Null,
    Bool(bool),
    Unsigned(u64),
    Signed(i64),
    Float(f64),
    Text(Span),
    /// The elements from the first up to the second: an element has no key, and takes less room without one.
    Array(u32, u32),
    Object(u32, u32),
}

#[derive(Clone, Copy)]
pub(crate) struct Node {
    pub(crate) key: Span,
    pub(crate) item: Item,
}

/// A buffer over this many bytes is given back once its line is counted: what one long line grew is not held.
const KEEP_BYTES: usize = 64 << 10;

/// Members of one object held before the repeated keys among them are dropped, and then again each time they
/// double: a line that repeats a key holds no more than the object it stands for.
const COMPACT_AT: usize = 1024;

#[derive(Default)]
pub(crate) struct Tree {
    nodes: Vec<Node>,
    elements: Vec<Item>,
    /// The members of the objects, and the elements of the arrays, not yet closed.
    open: Vec<Node>,
    open_elements: Vec<Item>,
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
        str_of(self.text, &self.tree.unescaped, span)
    }

    pub(crate) fn nodes(self, from: u32, to: u32) -> &'a [Node] {
        self.tree
            .nodes
            .get(from as usize..to as usize)
            .unwrap_or_default()
    }

    pub(crate) fn elements(self, from: u32, to: u32) -> &'a [Item] {
        self.tree
            .elements
            .get(from as usize..to as usize)
            .unwrap_or_default()
    }

    /// The member `key` of an object's nodes.
    pub(crate) fn member(self, of: &[Node], key: &str) -> Option<Item> {
        of.binary_search_by(|n| self.str(n.key).cmp(key))
            .ok()
            .and_then(|i| of.get(i))
            .map(|n| n.item)
    }
}

fn str_of<'a>(text: &'a str, unescaped: &'a str, span: Span) -> &'a str {
    let from = if span.len & OWN != 0 { unescaped } else { text };
    from.get(span.range()).unwrap_or_default()
}

/// Sort the members by key and, of each key, keep the last. Stable: of a repeated key the last stays last.
fn settle(members: &mut Vec<Node>, mark: usize, text: &str, unescaped: &str) {
    let str = |span| str_of(text, unescaped, span);
    if let Some(members) = members.get_mut(mark..)
        && !cfg!(feature = "mut_fields_in_line_order")
    {
        members.sort_by(|a, b| str(a.key).cmp(str(b.key)));
    }
    if cfg!(feature = "mut_fields_counts_every_repeat") {
        return;
    }
    let mut kept = mark;
    for i in mark..members.len() {
        let repeated = members
            .get(i + 1)
            .is_some_and(|next| str(next.key) == str(members[i].key));
        if !repeated {
            members[kept] = members[i];
            kept += 1;
        }
    }
    members.truncate(kept);
}

impl Tree {
    /// Give back what a long line grew.
    pub(crate) fn give_back(&mut self) {
        fn give<T>(held: &mut Vec<T>) {
            let keep = KEEP_BYTES / size_of::<T>();
            if held.capacity() > keep {
                held.clear();
                held.shrink_to(keep);
            }
        }
        give(&mut self.nodes);
        give(&mut self.open);
        give(&mut self.elements);
        give(&mut self.open_elements);
        if self.unescaped.capacity() > KEEP_BYTES {
            self.unescaped.clear();
            self.unescaped.shrink_to(KEEP_BYTES);
        }
    }

    /// The bytes its buffers hold, for the test of what is kept.
    pub(crate) fn held(&self) -> usize {
        (self.nodes.capacity() + self.open.capacity()) * size_of::<Node>()
            + (self.elements.capacity() + self.open_elements.capacity()) * size_of::<Item>()
            + self.unescaped.capacity()
    }

    /// The line's object, or `None` for a line that is not one: exactly the lines `object` answers for.
    pub(crate) fn read<'a>(&'a mut self, text: &'a str) -> Option<(Read<'a>, &'a [Node])> {
        self.read_only(text, None)
    }

    /// [`Tree::read`] keeping, of the line's own members, those a lookup of one of `only` can reach, as
    /// [`named`](crate::record::named) does. The line is read whole either way.
    pub(crate) fn read_only<'a>(
        &'a mut self,
        text: &'a str,
        only: Option<&[String]>,
    ) -> Option<(Read<'a>, &'a [Node])> {
        if !looks_like_object(text) {
            return None;
        }
        self.nodes.clear();
        self.open.clear();
        self.elements.clear();
        self.open_elements.clear();
        self.unescaped.clear();
        let mut json = serde_json::Deserializer::from_str(text);
        let top = Top {
            value: Value { text, tree: self },
            only,
        };
        let root = json.deserialize_map(top).ok()?;
        json.end().ok()?;
        let read = Read { text, tree: self };
        match root {
            Item::Object(from, to) => Some((read, read.nodes(from, to))),
            _ => None,
        }
    }

    /// Move the members from `mark` on to the nodes; where they end.
    fn close(&mut self, mark: usize) -> u32 {
        self.nodes.extend(self.open.drain(mark..));
        node(self.nodes.len())
    }

    fn keep(&mut self, s: &str) -> Span {
        let at = self.unescaped.len();
        self.unescaped.push_str(s);
        Span::of(at, s.len(), OWN)
    }
}

/// A place among the nodes. A line under 2 GiB has fewer than `u32` counts.
fn node(at: usize) -> u32 {
    u32::try_from(at).unwrap_or(u32::MAX)
}

struct Value<'t, 'a> {
    text: &'a str,
    tree: &'t mut Tree,
}

impl<'a> Value<'_, 'a> {
    fn borrowed(&self, s: &'a str) -> Span {
        Span::of(
            s.as_ptr() as usize - self.text.as_ptr() as usize,
            s.len(),
            0,
        )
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
        let mark = tree.open_elements.len();
        while let Some(item) = seq.next_element_seed(Value { text, tree })? {
            tree.open_elements.push(item);
        }
        let from = node(tree.elements.len());
        tree.elements.extend(tree.open_elements.drain(mark..));
        Ok(Item::Array(from, node(tree.elements.len())))
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Item, A::Error> {
        self.object(map, None)
    }
}

impl<'de> Value<'_, 'de> {
    fn object<A: MapAccess<'de>>(
        self,
        mut map: A,
        only: Option<&[String]>,
    ) -> Result<Item, A::Error> {
        let Value { text, tree } = self;
        let mark = tree.open.len();
        let mut compact = mark + COMPACT_AT;
        while let Some(key) = map.next_key_seed(Key(Value { text, tree }))? {
            if only.is_some_and(|names| !reached(str_of(text, &tree.unescaped, key), names)) {
                map.next_value_seed(Skip)?;
                continue;
            }
            let item = map.next_value_seed(Value { text, tree })?;
            tree.open.push(Node { key, item });
            if tree.open.len() >= compact {
                settle(&mut tree.open, mark, text, &tree.unescaped);
                compact = tree.open.len() + (tree.open.len() - mark).max(COMPACT_AT);
            }
        }
        settle(&mut tree.open, mark, text, &tree.unescaped);
        Ok(Item::Object(node(tree.nodes.len()), tree.close(mark)))
    }
}

/// The line's own object.
struct Top<'t, 'n, 'a> {
    value: Value<'t, 'a>,
    only: Option<&'n [String]>,
}

impl<'de> Visitor<'de> for Top<'_, '_, 'de> {
    type Value = Item;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Item, A::Error> {
        self.value.object(map, self.only)
    }
}
