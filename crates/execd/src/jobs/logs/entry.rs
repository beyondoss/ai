//! An entry of a read, typed and borrowed from the reader, and the one place one is written as JSON.

use std::borrow::Cow;

use super::lines::PART_MAX;
use super::long::LEVEL_MAX;

/// A `line`, `started`, `exited` or `gap`. What an entry does not say is `None` or `false`.
#[derive(Default)]
pub(crate) struct Entry<'a> {
    pub(crate) kind: &'static str,
    pub(crate) t: &'a str,
    /// `t` in unix nanoseconds, for a sink that counts; not written.
    pub(crate) ns: u64,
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
    /// A part after its line's first, for a sink that counts lines; not written.
    pub(crate) continued: bool,
    pub(crate) code: Option<i32>,
    pub(crate) signal: Option<i32>,
    /// An `exited` job ran out of memory, or did not; absent where that is not known.
    pub(crate) oom_killed: Option<bool>,
    /// A `gap`'s size; absent when it is not known.
    pub(crate) bytes: Option<u64>,
    /// The library's read only.
    pub(crate) mark: Option<&'a str>,
    /// A read of every scope only.
    pub(crate) scope: Option<&'a str>,
}

/// The order an entry's members come in: the op's stream and the library have one, and a REST document has its
/// names sorted.
#[derive(Clone, Copy)]
pub(crate) enum Order {
    Stream,
    Document,
}

impl Entry<'_> {
    /// Append the entry's object to `out`: byte for byte what `serde_json` writes for those members in that
    /// order (a test holds it to that). By hand, each order straight through: a full read writes one for every
    /// line, and through `serde_json`'s map that took half again as long. `kind`, `t` and `stream` are execd's
    /// own words, with nothing to escape.
    pub(crate) fn write(&self, order: Order, out: &mut Vec<u8>) {
        match order {
            Order::Stream => self.stream_order(out),
            Order::Document => self.document_order(out),
        }
    }

    fn stream_order(&self, out: &mut Vec<u8>) {
        // Nearly every entry is a line: its opening is one copy of a known length.
        if self.kind == "line" {
            out.extend_from_slice(b"{\"type\":\"line\",\"t\":\"");
        } else {
            out.extend_from_slice(b"{\"type\":\"");
            out.extend_from_slice(self.kind.as_bytes());
            out.extend_from_slice(b"\",\"t\":\"");
        }
        out.extend_from_slice(self.t.as_bytes());
        out.extend_from_slice(b"\",\"job\":\"");
        push_json_text(out, self.job);
        out.extend_from_slice(b"\",\"run\":");
        push_u64(out, self.run);
        if let Some(stream) = self.stream {
            out.extend_from_slice(b",\"stream\":\"");
            out.extend_from_slice(stream.as_bytes());
            out.push(b'"');
        }
        number(out, b",\"offset\":", self.offset);
        text(out, b",\"level\":\"", self.level);
        text(out, b",\"message\":\"", self.message);
        flag(out, b",\"match\":true", self.matched);
        flag(out, b",\"context_cut\":true", self.context_cut);
        text(out, b",\"line\":\"", self.line.as_deref());
        flag(out, b",\"partial\":true", self.partial);
        signed(out, b",\"code\":", self.code);
        signed(out, b",\"signal\":", self.signal);
        self.oom(out);
        number(out, b",\"bytes\":", self.bytes);
        text(out, b",\"mark\":\"", self.mark);
        text(out, b",\"scope\":\"", self.scope);
        out.push(b'}');
    }

    fn oom(&self, out: &mut Vec<u8>) {
        flag(out, b",\"oom_killed\":true", self.oom_killed == Some(true));
        flag(
            out,
            b",\"oom_killed\":false",
            self.oom_killed == Some(false),
        );
    }

    fn document_order(&self, out: &mut Vec<u8>) {
        out.push(b'{');
        // What comes before `job`, which every entry has, is followed by its comma.
        if self.bytes.is_some() {
            number(out, b"\"bytes\":", self.bytes);
            out.push(b',');
        }
        if self.code.is_some() {
            signed(out, b"\"code\":", self.code);
            out.push(b',');
        }
        flag(out, b"\"context_cut\":true,", self.context_cut);
        out.extend_from_slice(b"\"job\":\"");
        push_json_text(out, self.job);
        out.push(b'"');
        text(out, b",\"level\":\"", self.level);
        text(out, b",\"line\":\"", self.line.as_deref());
        text(out, b",\"mark\":\"", self.mark);
        flag(out, b",\"match\":true", self.matched);
        text(out, b",\"message\":\"", self.message);
        number(out, b",\"offset\":", self.offset);
        self.oom(out);
        flag(out, b",\"partial\":true", self.partial);
        out.extend_from_slice(b",\"run\":");
        push_u64(out, self.run);
        text(out, b",\"scope\":\"", self.scope);
        signed(out, b",\"signal\":", self.signal);
        if let Some(stream) = self.stream {
            out.extend_from_slice(b",\"stream\":\"");
            out.extend_from_slice(stream.as_bytes());
            out.push(b'"');
        }
        out.extend_from_slice(b",\"t\":\"");
        out.extend_from_slice(self.t.as_bytes());
        out.extend_from_slice(b"\",\"type\":\"");
        out.extend_from_slice(self.kind.as_bytes());
        out.extend_from_slice(b"\"}");
    }
}

/// A string member, `head` being all before its contents. These are always inlined: a head of known length is
/// then a few stores, where a call to `memcpy` for each took a tenth of a full read.
#[inline(always)]
fn text(out: &mut Vec<u8>, head: &[u8], value: Option<&str>) {
    let Some(value) = value else { return };
    out.extend_from_slice(head);
    push_json_text(out, value);
    out.push(b'"');
}

#[inline(always)]
fn number(out: &mut Vec<u8>, head: &[u8], value: Option<u64>) {
    let Some(value) = value else { return };
    out.extend_from_slice(head);
    push_u64(out, value);
}

#[inline(always)]
fn signed(out: &mut Vec<u8>, head: &[u8], value: Option<i32>) {
    let Some(value) = value else { return };
    out.extend_from_slice(head);
    if value < 0 {
        out.push(b'-');
    }
    push_u64(out, u64::from(value.unsigned_abs()));
}

#[inline(always)]
fn flag(out: &mut Vec<u8>, whole: &[u8], set: bool) {
    if set {
        out.extend_from_slice(whole);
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

/// More than a line's entry takes besides its text, job, scope and what a long line adds: every member's name, an
/// offset and a run of twenty digits each, the time, and a level's name longer than the number it was written as.
const ENTRY_BYTES: u64 = 256;

/// At least what a line's entry takes as written: what a tail's cap counts, so its answer is never over the cap.
/// `first` and `partial` say which part of its line this is.
///
/// It can only be too high. Text is counted escaped, exactly. The `level` and `message` of a line of one part are
/// members of its JSON, which escaped again are never longer than they were in it, so text with a `{` counts twice
/// (more than needed for one that is not an object). A part of a long line says the `level` of the whole line, and
/// its first part the `message`, from anywhere in it: each is counted at the most it can be, six bytes a byte.
pub(crate) fn written_len(job: &str, scope: &str, text: &[u8], first: bool, partial: bool) -> u64 {
    let lossy;
    let bytes = match std::str::from_utf8(text) {
        Ok(_) => text,
        Err(_) => {
            lossy = String::from_utf8_lossy(text);
            lossy.as_bytes()
        }
    };
    let escaped: u64 = bytes
        .iter()
        .map(|&b| match b {
            b'"' | b'\\' | 0x08 | 0x0c | b'\n' | b'\r' | b'\t' => 2,
            0..0x20 => 6,
            _ => 1,
        })
        .sum();
    let said = if first && !partial {
        if memchr::memchr(b'{', text).is_some() {
            escaped
        } else {
            0
        }
    } else {
        let message = if first { PART_MAX } else { 0 };
        6 * (LEVEL_MAX + message) as u64
    };
    // Neither a job's name nor its id needs escaping; a scope is whatever was asked.
    escaped + said + ENTRY_BYTES + job.len() as u64 + 6 * scope.len() as u64
}
