//! Lines from bytes: a log read, cut by stream and at newlines into lines and parts of lines.

use super::super::*;
use bytes::{Buf, BytesMut};
use execd_jobs::logs::part_end;

use super::long::Said;

/// The longest text of one line frame: longer lines are parts, all but the last marked `partial`.
pub(crate) const PART_MAX: usize = 64 * 1024;

pub(super) const OUT: usize = 0;

pub(super) const ERR: usize = 1;

pub(super) const STREAMS: [&str; 2] = ["stdout", "stderr"];

/// One line (or part of one) ready for the merge.
pub(super) struct Ln {
    pub(super) stream: usize,
    /// No line to give: it stands for one a search left out, to be counted in its place.
    pub(super) skipped: bool,
    /// The cursor's mark says an entry at its place was given.
    pub(super) seen: bool,

    pub(super) start: u64,
    /// Where the line it is a part of begins.
    pub(super) line: u64,
    /// What a part of a long line says, or what the query read of a line of one part; `None`: the line is this one
    /// part, which says for itself. Boxed: most have none, and many wait.
    pub(super) said: Option<Box<Said>>,
    pub(super) ns: u64,
    pub(super) partial: bool,
    /// It matches, and `context` was asked.
    pub(super) matched: bool,
    /// Lines before it were let go of for their size.
    pub(super) cut: bool,
    /// The context lines still owed when it was read: where a resume from it stands.
    pub(super) owed: u8,
    pub(super) text: Bytes,
}

/// A part as it was cut from a read, before it is judged.
pub(super) struct Part {
    pub(super) stream: usize,
    pub(super) start: u64,
    pub(super) line: u64,
    pub(super) text: Bytes,
    pub(super) partial: bool,
}

impl Part {
    /// Its line is more than this one part.
    pub(super) fn long(&self) -> bool {
        self.partial || self.start != self.line
    }
}

/// The offset of byte `i` of a buffer whose offsets jump where `at` says.
fn offset_in(at: &[(usize, u64)], i: usize) -> u64 {
    let run = at.partition_point(|&(from, _)| from <= i);
    let (from, offset) = at[run.saturating_sub(1)];
    offset + (i - from) as u64
}

/// A line of a stream that has not ended yet.
pub(super) struct Open {
    /// The offset of the line's first byte.
    pub(super) line: u64,
    /// The offset of its first byte not yet given as a part.
    pub(super) start: u64,
    pub(super) buf: Vec<u8>,
    /// Where `buf`'s bytes are in the output: `(index in buf, offset)` wherever they stop being contiguous (the
    /// other stream wrote in between). A part's offset is where its first byte is, so a resume from it reads
    /// exactly what follows.
    pub(super) at: Vec<(usize, u64)>,
}

impl Open {
    pub(super) fn new(start: u64) -> Self {
        Self {
            line: start,
            start,
            buf: Vec::new(),
            at: vec![(0, start)],
        }
    }

    pub(super) fn push(&mut self, offset: u64, data: &[u8]) {
        let i = self.buf.len();
        if self.offset_of(i) != offset {
            self.at.push((i, offset));
        }
        self.buf.extend_from_slice(data);
    }

    /// The output offset of `buf[i]`.
    pub(super) fn offset_of(&self, i: usize) -> u64 {
        offset_in(&self.at, i)
    }

    /// Take the first part off: it is given.
    pub(super) fn take_part(&mut self) -> Vec<u8> {
        let n = part_end(&self.buf, PART_MAX);
        let next = self.offset_of(n);
        let rest = self.buf.split_off(n);
        let later = self.at.partition_point(|&(from, _)| from <= n);
        self.at = std::iter::once((0, next))
            .chain(self.at[later..].iter().map(|&(from, o)| (from - n, o)))
            .collect();
        self.start = next;
        std::mem::replace(&mut self.buf, rest)
    }

    /// Its parts, as a line that has ended.
    pub(super) fn end(self, emit: &mut impl FnMut(u64, u64, Bytes, bool)) {
        let at = self.at;
        emit_parts(
            self.line,
            Bytes::from(self.buf),
            |i| offset_in(&at, i),
            emit,
        );
    }
}

/// Ends the lines of one stream in `data` (from offset `a`): each whole line, and each full part of a longer
/// one, to `emit` as `(offset, the line's offset, text, partial)`. What has not ended stays in `open`. One function for the forward
/// read and the tail's scan, so both cut the same lines.
pub(super) fn split_lines(
    open: &mut Option<Open>,
    mut a: u64,
    mut data: Bytes,
    emit: &mut impl FnMut(u64, u64, Bytes, bool),
) {
    while !data.is_empty() {
        let Some(i) = memchr::memchr(b'\n', &data) else {
            let o = open.get_or_insert_with(|| Open::new(a));
            o.push(a, &data);
            // A line that has outgrown a part: the part is whole (and partial), the rest still open.
            while o.buf.len() > PART_MAX {
                let (start, line) = (o.start, o.line);
                let head = o.take_part();
                emit(start, line, Bytes::from(head), true);
            }
            return;
        };
        let part = data.split_to(i);
        data.advance(1);
        match open.take() {
            Some(mut o) => {
                o.push(a, &part);
                o.end(emit);
            }
            None => emit_parts(a, part, |i| a + i as u64, emit),
        }
        a += i as u64 + 1;
    }
}

/// A whole line (its newline gone) starting at `line`, in parts when over [`PART_MAX`]; `at(i)` is the offset of
/// its byte `i`.
pub(super) fn emit_parts(
    line: u64,
    text: Bytes,
    at: impl Fn(usize) -> u64,
    emit: &mut impl FnMut(u64, u64, Bytes, bool),
) {
    let mut off = 0;
    while text.len() - off > PART_MAX {
        let n = part_end(&text[off..], PART_MAX);
        emit(at(off), line, text.slice(off..off + n), true);
        off += n;
    }
    emit(at(off), line, text.slice(off..), false);
}

/// The pieces of a log read by stream: `(stream, offset, bytes)` in offset order.
pub(super) fn pieces(
    from: u64,
    data: BytesMut,
    ranges: &[(u64, u64)],
    mut f: impl FnMut(usize, u64, Bytes),
) {
    let chunk = data.freeze();
    let end = from + chunk.len() as u64;
    let (mut pos, mut ri) = (from, 0);
    while pos < end {
        let (s, seg_end) = match ranges.get(ri) {
            Some(&(a, n)) if a <= pos => (ERR, (a + n).min(end)),
            Some(&(a, _)) => (OUT, a.min(end)),
            None => (OUT, end),
        };
        f(
            s,
            pos,
            chunk.slice(usize_of(pos - from)..usize_of(seg_end - from)),
        );
        pos = seg_end;
        if ranges.get(ri).is_some_and(|&(a, n)| a + n <= pos) {
            ri += 1;
        }
    }
}

pub(super) fn usize_of(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}
