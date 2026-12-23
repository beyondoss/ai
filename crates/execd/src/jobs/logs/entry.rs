//! An entry of a read, typed and borrowed from the reader, and the one place one is written as JSON.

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
    /// Append the entry's object to `out`: byte for byte what `serde_json` writes for those members in that
    /// order (a test holds it to that). By hand because a full read writes one for every line, and through
    /// `serde_json`'s map that took half again as long.
    pub(crate) fn write(&self, order: Order, out: &mut Vec<u8>) {
        out.push(b'{');
        let from = out.len();
        for member in order.0 {
            match member {
                M::Type => text(out, from, b"\"type\":", Some(self.kind)),
                M::T => text(out, from, b"\"t\":", Some(self.t)),
                M::Job => text(out, from, b"\"job\":", Some(self.job)),
                M::Run => number(out, from, b"\"run\":", Some(self.run)),
                M::Stream => text(out, from, b"\"stream\":", self.stream),
                M::Offset => number(out, from, b"\"offset\":", self.offset),
                M::Level => text(out, from, b"\"level\":", self.level),
                M::Message => text(out, from, b"\"message\":", self.message),
                M::Match => flag(out, from, b"\"match\":true", self.matched),
                M::ContextCut => flag(out, from, b"\"context_cut\":true", self.context_cut),
                M::Line => text(out, from, b"\"line\":", self.line.as_deref()),
                M::Partial => flag(out, from, b"\"partial\":true", self.partial),
                M::Code => signed(out, from, b"\"code\":", self.code),
                M::Signal => signed(out, from, b"\"signal\":", self.signal),
                M::Bytes => number(out, from, b"\"bytes\":", self.bytes),
                M::Mark => text(out, from, b"\"mark\":", self.mark),
                M::Scope => text(out, from, b"\"scope\":", self.scope),
            }
        }
        out.push(b'}');
    }
}

/// A member's name, after a comma when it is not the object's first.
fn name(out: &mut Vec<u8>, from: usize, name: &[u8]) {
    if out.len() > from {
        out.push(b',');
    }
    out.extend_from_slice(name);
}

fn text(out: &mut Vec<u8>, from: usize, key: &[u8], value: Option<&str>) {
    let Some(value) = value else { return };
    name(out, from, key);
    out.push(b'"');
    push_json_text(out, value);
    out.push(b'"');
}

fn number(out: &mut Vec<u8>, from: usize, key: &[u8], value: Option<u64>) {
    let Some(value) = value else { return };
    name(out, from, key);
    push_u64(out, value);
}

fn signed(out: &mut Vec<u8>, from: usize, key: &[u8], value: Option<i32>) {
    let Some(value) = value else { return };
    name(out, from, key);
    if value < 0 {
        out.push(b'-');
    }
    push_u64(out, u64::from(value.unsigned_abs()));
}

fn flag(out: &mut Vec<u8>, from: usize, whole: &[u8], set: bool) {
    if set {
        name(out, from, whole);
    }
}

fn push_u64(out: &mut Vec<u8>, mut n: u64) {
    let mut d = [0u8; 20];
    let mut i = d.len();
    loop {
        i -= 1;
        d[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.extend_from_slice(&d[i..]);
}

/// A string's bytes as JSON string contents, as `serde_json` writes them: a byte is copied as it is unless it is
/// `"`, `\\` or a control character, which get `serde_json`'s escapes.
fn push_json_text(out: &mut Vec<u8>, text: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let needs = |b: u8| b < 0x20 || b == b'"' || b == b'\\';
    let bytes = text.as_bytes();
    let mut run = 0;
    for (ci, chunk) in bytes.chunks(32).enumerate() {
        // A branch-free pass over each 32 bytes (the compiler vectorizes it): most chunks have nothing to escape.
        if !chunk.iter().fold(false, |bad, &b| bad | needs(b)) {
            continue;
        }
        for (j, &c) in chunk.iter().enumerate() {
            if !needs(c) {
                continue;
            }
            let at = ci * 32 + j;
            out.extend_from_slice(&bytes[run..at]);
            run = at + 1;
            match c {
                b'"' => out.extend_from_slice(b"\\\""),
                b'\\' => out.extend_from_slice(b"\\\\"),
                0x08 => out.extend_from_slice(b"\\b"),
                0x0c => out.extend_from_slice(b"\\f"),
                b'\n' => out.extend_from_slice(b"\\n"),
                b'\r' => out.extend_from_slice(b"\\r"),
                b'\t' => out.extend_from_slice(b"\\t"),
                _ => out.extend_from_slice(&[
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[usize::from(c >> 4)],
                    HEX[usize::from(c & 15)],
                ]),
            }
        }
    }
    out.extend_from_slice(&bytes[run..]);
}
