//! An entry of a read, typed and borrowed from the reader, and the one place one is written as JSON.

use serde::ser::{SerializeMap, Serializer as _};
use std::borrow::Cow;

/// A `line`, `started`, `exited` or `gap`. What an entry does not say is `None` or `false`.
#[derive(Default)]
pub(crate) struct Entry<'a> {
    pub(crate) kind: &'static str,
    pub(crate) t: &'a str,
    pub(crate) job: &'a str,
    pub(crate) run: u64,
    pub(crate) stream: Option<&'static str>,
    /// Of the line's first byte, of a part's own for a part: with the job, run and stream it is the line's
    /// identity (ADR 0005, L7).
    pub(crate) offset: Option<u64>,
    pub(crate) level: Option<&'a str>,
    pub(crate) message: Option<&'a str>,
    /// `context` was asked and this is a match.
    pub(crate) matched: bool,
    /// Lines before it were let go of for their size.
    pub(crate) context_cut: bool,
    pub(crate) line: Option<Cow<'a, str>>,
    pub(crate) partial: bool,
    pub(crate) code: Option<i32>,
    pub(crate) signal: Option<i32>,
    /// A `gap`'s size; absent when it is not known.
    pub(crate) bytes: Option<u64>,
    /// The library's read only.
    pub(crate) mark: Option<&'a str>,
    /// A read of every scope only.
    pub(crate) scope: Option<&'a str>,
}

#[derive(Clone, Copy)]
enum Member {
    Type,
    T,
    Job,
    Run,
    Stream,
    Offset,
    Level,
    Message,
    Match,
    ContextCut,
    Line,
    Partial,
    Code,
    Signal,
    Bytes,
    Mark,
    Scope,
}

/// The order an entry's members come in: the op's stream and the library have one, and a REST document has its
/// names sorted.
#[derive(Clone, Copy)]
pub(crate) struct Order(&'static [Member]);

use Member as M;

impl Order {
    pub(crate) const STREAM: Self = Self(&[
        M::Type,
        M::T,
        M::Job,
        M::Run,
        M::Stream,
        M::Offset,
        M::Level,
        M::Message,
        M::Match,
        M::ContextCut,
        M::Line,
        M::Partial,
        M::Code,
        M::Signal,
        M::Bytes,
        M::Mark,
        M::Scope,
    ]);
    pub(crate) const DOCUMENT: Self = Self(&[
        M::Bytes,
        M::Code,
        M::ContextCut,
        M::Job,
        M::Level,
        M::Line,
        M::Mark,
        M::Match,
        M::Message,
        M::Offset,
        M::Partial,
        M::Run,
        M::Scope,
        M::Signal,
        M::Stream,
        M::T,
        M::Type,
    ]);
}

impl Entry<'_> {
    /// Append the entry's object to `out`.
    pub(crate) fn write(&self, order: Order, out: &mut Vec<u8>) {
        // Writing to memory does not fail.
        let _ = self.members(order, out);
    }

    fn members(&self, order: Order, out: &mut Vec<u8>) -> serde_json::Result<()> {
        let mut json = serde_json::Serializer::new(out);
        let mut map = (&mut json).serialize_map(None)?;
        macro_rules! put {
            ($name:literal, $value:expr) => {
                if let Some(v) = $value {
                    map.serialize_entry($name, &v)?;
                }
            };
        }
        for member in order.0 {
            match member {
                M::Type => map.serialize_entry("type", self.kind)?,
                M::T => map.serialize_entry("t", self.t)?,
                M::Job => map.serialize_entry("job", self.job)?,
                M::Run => map.serialize_entry("run", &self.run)?,
                M::Stream => put!("stream", self.stream),
                M::Offset => put!("offset", self.offset),
                M::Level => put!("level", self.level),
                M::Message => put!("message", self.message),
                M::Match => put!("match", self.matched.then_some(true)),
                M::ContextCut => put!("context_cut", self.context_cut.then_some(true)),
                M::Line => put!("line", self.line.as_deref()),
                M::Partial => put!("partial", self.partial.then_some(true)),
                M::Code => put!("code", self.code),
                M::Signal => put!("signal", self.signal),
                M::Bytes => put!("bytes", self.bytes),
                M::Mark => put!("mark", self.mark),
                M::Scope => put!("scope", self.scope),
            }
        }
        map.end()
    }
}
