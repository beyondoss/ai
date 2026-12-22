//! The `logs` op (ADR 0005, L3 to L7): the output of a scope's named jobs, as lines, merged by time, filtered,
//! resumable by a cursor, optionally followed. Nothing here is a second store: it reads each job's ring
//! ([`crate::ring::Ring`]) and its time index ([`crate::times::Times`]) where they are, under the job's output lock
//! ([`super::output`]).
//!
//! **A line** is the bytes of one stream (`stdout` or `stderr`) up to a newline, its identity the job's mark, its
//! run and the offset of its first byte (L7). A line over [`PART_MAX`] is split into parts of at most that many
//! bytes, each its own offset, all but the last marked `partial` (never cut short, never dropped). A line's time
//! is the time of the read that delivered its first byte ([`crate::times::Times::time_at`]). The text is the
//! raw bytes as UTF-8 text (a byte that is not UTF-8 is U+FFFD); a match ignores ANSI escapes and the line keeps
//! them.
//!
//! **The merge.** Each job is two sources, one per stream, each in offset order. A source's next line is its head;
//! the answer is, repeatedly, the head that [`execd_jobs::logs::merge_pick`] says sorts first by
//! `(time, name, run, offset)`, so a job's lines keep their own order and every line is taken once. A job is read
//! (one ring read of [`CHUNK`] bytes under its lock) only when every wanted stream of it has no line ready, so a
//! 4 x 8 MiB query holds a chunk a job, not the output. A line is held back from the merge only until it ends:
//! an unterminated last line of a running job is not delivered (the cursor stays before it), and is delivered
//! when it ends or when the job does. Two streams of one job interleaved inside a line are ordered by where each
//! line began; a line still open when the other stream's later line is ready does not hold it back (the merge
//! never waits on a job that may not write a newline), so such a pair can come in completion order.
//!
//! **The cursor** is opaque: URL-safe base64 of `{"v":2,"j":{mark:[stdout_offset, stderr_offset, exited, [stdout_cut, stderr_cut]]}}`. An
//! offset is the first byte of the first line of that stream the reader has not been given, so every line the
//! cursor names is delivered by the next read once, and none before it again. A cursor frame follows each batch
//! of lines and events and names exactly what the batch gave (a client counts a line once the frame after it
//! arrived). A resume goes through [`execd_jobs::logs::cursor_resume`]: a byte in the ring is read; one the ring
//! evicted is one `gap` event whose `bytes` is the distance from where the reader was to the first line it is
//! given (the evicted bytes and the fragment of the line that was cut at the ring's edge, which is only there when
//! the ring says the evicted bytes of the stream ended mid-line: a line that begins at the ring's first byte is
//! served, [`execd_jobs::logs::gap_cuts`]); one past the job's end is `409`. A cursor taken once a gap was told, while
//! a stream is still skipping its fragment, names the ring's first byte with `cut` set, so a resume skips to the next
//! newline and tells the gap no second time. A cursor names jobs by mark, so a job that has gone is not in the next one.
//!
//! **Events.** `started`: the first time this reader sees a run (no cursor entry for its mark). `gap`: above.
//! `exited`: once, after the run's last line, with `code` (and `signal` when a signal killed it); the cursor says
//! it was told, so a resume never repeats it.
//!
//! **Tail** (`tail: N`, never with a cursor or a `limit`): the newest `N` lines of the same merge, then a cursor
//! that continues after them. The reader runs the merge from each ring's first byte to where the job's output
//! ended when the job was found (so a job that keeps writing cannot keep it reading), keeping the last `N` lines
//! that passed the filters, and at most [`execd_jobs::logs::TAIL_BYTES`] of their text
//! ([`execd_jobs::logs::tail_holds`]); nothing is written until the scan is done, and
//! one cursor frame ends the whole answer, so a reader cut off before it has been given nothing. `started` and
//! `exited` are said of a job with a line in the tail; a job with none says neither, and an end it had already
//! reached is never said (what happens after the cursor is, as in any resume). A gap is told only when the tail
//! reaches it ([`execd_jobs::logs::tail_gap`]).
//! A ring that evicted past the scan's position is a gap even if no line was read after it: the cursor moves on.
//!
//! **Follow** waits on the table's change signal (the tail bumps it when it has written, the same wake-up
//! `attach` waits on): no polling. A follower is not activity (L5): once it has caught up it gives its request's
//! count back ([`crate::http::Hold::release`]), so it neither keeps the server awake nor holds its connection
//! against the idle timeout. Reading a sleeping sandbox wakes it by arriving; nothing else is owed.
//!
//! **Scope** (L4): the request's own. The one exception is `all_scopes`, which only an embedder that set
//! [`crate::Options::log_grant`] can allow; otherwise it is `403`.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Weak;

use bytes::Buf;
use execd_jobs::logs::{
    Cursor, Key as MergeKey, cursor_resume, gap_cuts, merge_pick, tail_gap, tail_holds,
};
use memchr::memmem;
use serde::Serialize;
use serde_json::Map;

use super::output::Output;
use super::*;
use crate::http::Hold;

/// The longest text of one line frame: longer lines are parts, all but the last marked `partial`.
pub(crate) const PART_MAX: usize = 64 * 1024;
/// How much of a job's output one ring read takes.
const CHUNK: usize = 64 * 1024;
/// A batch of frames is handed to the connection once it is this big (and ends with a cursor frame).
const BATCH: usize = 32 * 1024;
/// The most `tail` may ask: the most lines one REST document holds (`limit`). The text of what a tail keeps is
/// bounded too ([`execd_jobs::logs::TAIL_BYTES`]).
pub(crate) const TAIL_MAX: u64 = 10_000;

const OUT: usize = 0;
const ERR: usize = 1;
const STREAMS: [&str; 2] = ["stdout", "stderr"];

/// One line (or part of one) ready for the merge.
struct Ln {
    stream: usize,
    start: u64,
    ns: u64,
    partial: bool,
    text: Bytes,
}

/// A line of a stream that has not ended yet.
struct Open {
    start: u64,
    buf: Vec<u8>,
}

/// What a frame other than a line says.
enum Ev2 {
    Started,
    /// The bytes lost, and the offset of what was first read after them.
    Gap(u64, u64),
    Exited(i32, Option<i32>),
}

/// What the query asks to see of each line.
struct Want {
    names: Vec<String>,
    run: Option<u64>,
    stream: [bool; 2],
    needle: Option<memmem::Finder<'static>>,
    wh: Vec<(String, String)>,
}

impl Want {
    /// Whether the lines this keeps may be few among those read.
    fn sparse(&self) -> bool {
        self.needle.is_some() || !self.wh.is_empty() || self.stream != [true, true]
    }

    fn keep(&self, line: &[u8]) -> bool {
        if let Some(n) = &self.needle {
            let hit = if memchr::memchr(0x1b, line).is_none() {
                n.find(line).is_some()
            } else {
                n.find(&strip_ansi(line)).is_some()
            };
            if !hit {
                return false;
            }
        }
        if self.wh.is_empty() {
            return true;
        }
        // Only a JSON object can match a field: a line that is not one never does.
        let Ok(obj) = serde_json::from_slice::<Map<String, Value>>(line) else {
            return false;
        };
        self.wh.iter().all(|(k, want)| match obj.get(k) {
            Some(Value::String(s)) => s == want,
            Some(Value::Number(n)) => n.to_string() == *want,
            Some(Value::Bool(b)) => b.to_string() == *want,
            _ => false,
        })
    }
}

/// `line` without its ANSI escape sequences (CSI `ESC [ ... final`, OSC `ESC ] ... BEL|ESC \`, and the two-byte `ESC x`).
pub(crate) fn strip_ansi(line: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(line.len());
    let mut i = 0;
    while i < line.len() {
        if line[i] != 0x1b {
            out.push(line[i]);
            i += 1;
            continue;
        }
        i += 1;
        match line.get(i) {
            Some(b'[') => {
                i += 1;
                while i < line.len() && !(0x40..=0x7e).contains(&line[i]) {
                    i += 1;
                }
                i += 1;
            }
            Some(b']') => {
                i += 1;
                while i < line.len() {
                    if line[i] == 0x07 {
                        i += 1;
                        break;
                    }
                    if line[i] == 0x1b && line.get(i + 1) == Some(&b'\\') {
                        i += 2;
                        break;
                    }
                    i += 1;
                }
            }
            Some(_) => i += 1,
            None => {}
        }
    }
    out
}

/// What times a job's line: its time index, and when it started.
type When<'a> = (&'a Times, u64);

/// One job of the query: where its two streams are, what is ready from them, and what it has told.
struct Src {
    cell: JobCell,
    mark: String,
    scope: String,
    name: String,
    run: u64,
    /// The next byte to read from the ring.
    at: u64,
    /// Where a tail's scan stops: the job's end when it was found. `u64::MAX` for every other read.
    until: u64,
    /// Each stream's resume offset from the cursor: its bytes below are already given.
    below: [u64; 2],
    ready: [VecDeque<Ln>; 2],
    open: [Option<Open>; 2],
    /// The ring evicted a stream's bytes: its next bytes up to a newline are the tail of a line whose start is
    /// gone, dropped (the gap says so). `frag` is the offset the cursor keeps meanwhile, so a resume sees the gap again.
    skip: [bool; 2],
    frag: [u64; 2],
    /// A byte of the stream was seen while it was skipping: its fragment is real (and the cursor keeps `frag`).
    saw: [bool; 2],
    /// Where the reader was when the ring evicted bytes it had not read, until the next line says how far the gap went.
    gap_from: Option<u64>,
    /// Where the ring began when it evicted them: what a skipping stream's cursor keeps once the gap is told.
    gap_next: u64,
    events: Vec<Ev2>,
    exited: bool,
    /// The job has ended and every byte of its output is read: its code and signal.
    fin: Option<(i32, Option<i32>)>,
    gone: bool,
}

impl Src {
    /// The offset of the first line of stream `s` this reader has not been given.
    fn pos(&self, w: &Want, s: usize) -> u64 {
        if !w.stream[s] {
            return self.below[s];
        }
        if self.skip[s] {
            return self.frag[s];
        }
        if let Some(l) = self.ready[s].front() {
            return if cfg!(feature = "mut_logs_cursor_repeats") {
                l.start.saturating_sub(1)
            } else {
                l.start
            };
        }
        if let Some(o) = &self.open[s] {
            return o.start;
        }
        self.at.max(self.below[s])
    }

    /// Whether stream `s`'s offset is inside a fragment being skipped whose gap has been told: a cursor taken now
    /// says so, so a resume neither serves the fragment nor tells the gap again.
    fn cut(&self, w: &Want, s: usize) -> bool {
        w.stream[s] && self.skip[s] && self.gap_from.is_none()
    }

    /// The gap, told once the first line after it is known (`upto`: where that line starts). From here a skipping
    /// stream's cursor is where the ring began, with `cut` set, not the offset before the gap.
    fn announce_gap(&mut self, upto: u64) {
        let Some(from) = self.gap_from.take() else {
            return;
        };
        self.events.push(Ev2::Gap(upto.saturating_sub(from), upto));
        if !cfg!(feature = "mut_logs_gap_repeats") {
            for s in 0..2 {
                if self.skip[s] {
                    self.frag[s] = self.frag[s].max(self.gap_next);
                }
            }
        }
    }

    fn idle(&self, w: &Want) -> bool {
        (0..2).all(|s| !w.stream[s] || self.ready[s].is_empty())
    }

    /// Whether the merge needs more of this job before it can pick: nothing wanted is ready and output may remain.
    fn wants_more(&self, w: &Want) -> bool {
        !self.gone && self.fin.is_none() && self.idle(w)
    }

    /// The ring evicted what this reader had not read: say so once, and begin at `next`.
    ///
    /// `starts`: for each stream, whether the ring knows `next` begins one of its lines (`next` is the ring's
    /// base and the evicted bytes of the stream ended on a newline). The reader drops a fragment only when
    /// bytes were lost and the first byte held is not a line start ([`gap_cuts`]).
    fn evict(&mut self, w: &Want, next: u64, starts: [bool; 2]) {
        let from = (0..2)
            .filter(|&s| w.stream[s])
            .map(|s| self.pos(w, s))
            .min()
            .unwrap_or(self.at);
        for (s, &start) in starts.iter().enumerate() {
            if !w.stream[s] {
                continue;
            }
            let p = self.pos(w, s);
            self.open[s] = None;
            if p < next {
                if gap_cuts(p, next, start) {
                    if !self.skip[s] {
                        self.skip[s] = true;
                        self.saw[s] = false;
                        self.frag[s] = p;
                    }
                } else {
                    self.skip[s] = false;
                }
            }
        }
        self.gap_from.get_or_insert(from);
        self.gap_next = next;
        self.at = next;
    }

    /// For each stream, whether the ring knows its bytes begin a line at `at`: only the ring's base is known.
    fn line_starts(out: &Output, at: u64) -> [bool; 2] {
        [OUT, ERR].map(|s| at == out.ring.base && out.ring.line_start(s == ERR))
    }

    /// One ring read. `true`: something was read or decided; `false`: nothing more now. The output's lock is
    /// taken only when the cell's numbers say there is something to do with it, and the cell is looked at again
    /// under it, where its numbers are the ring's.
    async fn fill(&mut self, w: &Want) -> bool {
        let out = {
            let j = locked(&self.cell);
            if j.removed {
                self.gone = true;
                return false;
            }
            let behind = !matches!(
                cursor_resume(self.at, j.out_base, j.out_end),
                Cursor::Next(_)
            );
            if !behind && self.at >= j.out_end && !(self.fin.is_none() && j.k.ended()) {
                drop(j);
                self.caught_up();
                return false;
            }
            if !behind && self.at >= self.until && self.at < j.out_end {
                return false;
            }
            j.output.clone()
        };
        let out = out.lock_owned().await;
        let (base, end, started) = {
            let j = locked(&self.cell);
            if j.removed {
                self.gone = true;
                return false;
            }
            (j.out_base, j.out_end, j.k.started)
        };
        match cursor_resume(self.at, base, end) {
            Cursor::Next(_) => {}
            Cursor::Gap { next, .. } => self.evict(w, next, Self::line_starts(&out, next)),
            // A cursor past the end was refused at the open; the ring never shrinks, so this is a job that restarted
            // from nothing. Begin at what it has.
            Cursor::Ahead => self.evict(w, base, Self::line_starts(&out, base)),
        }
        let mut progressed = false;
        let stop = end.min(self.until);
        let out = if self.at < stop {
            let max = usize_of(stop - self.at).min(CHUNK);
            let Some((out, (from, data, ranges))) = output::read(out, self.at, max).await else {
                crate::log_warn!("logs: cannot read the output of job {}", self.name);
                self.evict(w, end, [false; 2]);
                return true;
            };
            if data.is_empty() {
                // The chunk went away under the read: what is left of it is evicted.
                self.evict(w, end, [false; 2]);
            } else {
                self.feed((&out.times, started), w, from, data, &ranges);
            }
            progressed = true;
            out
        } else {
            out
        };
        if self.at >= end {
            self.caught_up();
        }
        if self.at >= end && self.fin.is_none() {
            let done = {
                let j = locked(&self.cell);
                // The end as the output's holder left it: a job ends only after its last byte is published.
                (j.k.ended() && self.at >= j.out_end).then(|| (j.k.named().1, j.k.signal()))
            };
            if let Some((code, signal)) = done {
                self.finish((&out.times, started), w, code, signal);
                progressed = true;
            }
        }
        progressed
    }

    /// Caught up, and a stream that has shown no byte since the eviction has no fragment to drop (the ring
    /// holds nothing of it): what it writes next is a whole line, and its cursor is where the reader is.
    fn caught_up(&mut self) {
        for s in 0..2 {
            if self.skip[s] && !self.saw[s] {
                self.skip[s] = false;
            }
        }
    }

    fn feed(&mut self, t: When<'_>, w: &Want, from: u64, data: Vec<u8>, ranges: &[(u64, u64)]) {
        let chunk = Bytes::from(data);
        let end = from + chunk.len() as u64;
        let (mut pos, mut ri) = (from, 0);
        while pos < end {
            let (s, seg_end) = match ranges.get(ri) {
                Some(&(a, n)) if a <= pos => (ERR, (a + n).min(end)),
                Some(&(a, _)) => (OUT, a.min(end)),
                None => (OUT, end),
            };
            let piece = chunk.slice(usize_of(pos - from)..usize_of(seg_end - from));
            self.segment(t, w, s, pos, piece);
            pos = seg_end;
            if ranges.get(ri).is_some_and(|&(a, n)| a + n <= pos) {
                ri += 1;
            }
        }
        self.at = end;
    }

    /// `data`, the bytes of stream `s` from offset `a`.
    fn segment(&mut self, t: When<'_>, w: &Want, s: usize, mut a: u64, mut data: Bytes) {
        if !w.stream[s] || data.is_empty() {
            return;
        }
        let top = a + data.len() as u64;
        if top <= self.below[s] {
            return;
        }
        if a < self.below[s] {
            data = data.slice(usize_of(self.below[s] - a)..);
            a = self.below[s];
        }
        if self.skip[s] {
            self.saw[s] = true;
            match memchr::memchr(b'\n', &data) {
                None => return,
                Some(i) => {
                    self.skip[s] = false;
                    data = data.slice(i + 1..);
                    a += i as u64 + 1;
                }
            }
        }
        while !data.is_empty() {
            match memchr::memchr(b'\n', &data) {
                Some(i) => {
                    let part = data.split_to(i);
                    data.advance(1);
                    match self.open[s].take() {
                        Some(mut o) => {
                            o.buf.extend_from_slice(&part);
                            self.split(t, w, s, o.start, Bytes::from(o.buf));
                        }
                        None => self.split(t, w, s, a, part),
                    }
                    a += i as u64 + 1;
                }
                None => {
                    let o = self.open[s].get_or_insert_with(|| Open {
                        start: a,
                        buf: Vec::new(),
                    });
                    o.buf.extend_from_slice(&data);
                    // A line that has outgrown a part: the part is whole (and partial), the rest still open.
                    let mut parts = Vec::new();
                    while o.buf.len() > PART_MAX {
                        let rest = o.buf.split_off(PART_MAX);
                        parts.push((o.start, std::mem::replace(&mut o.buf, rest)));
                        o.start += PART_MAX as u64;
                    }
                    for (at, head) in parts {
                        self.close(t, w, s, at, Bytes::from(head), true);
                    }
                    return;
                }
            }
        }
    }

    /// A whole line starting at `start` (its newline gone): split into parts when over [`PART_MAX`].
    fn split(&mut self, t: When<'_>, w: &Want, s: usize, start: u64, text: Bytes) {
        if text.len() <= PART_MAX {
            self.close(t, w, s, start, text, false);
            return;
        }
        let mut off = 0;
        while off < text.len() {
            let n = (text.len() - off).min(PART_MAX);
            let last = off + n == text.len();
            self.close(t, w, s, start + off as u64, text.slice(off..off + n), !last);
            off += n;
        }
    }

    /// One line (or part) is whole: time it, apply the filters, queue it.
    fn close(&mut self, t: When<'_>, w: &Want, s: usize, start: u64, text: Bytes, partial: bool) {
        self.announce_gap(start);
        if !w.keep(&text) {
            return;
        }
        let (times, started) = t;
        let ns = times
            .time_at(start)
            .unwrap_or_else(|| started.saturating_mul(1_000_000_000));
        self.ready[s].push_back(Ln {
            stream: s,
            start,
            ns,
            partial,
            text,
        });
    }

    /// The job ended and its output is all read: an unterminated last line is a line now.
    fn finish(&mut self, t: When<'_>, w: &Want, code: Option<i32>, signal: Option<i32>) {
        for s in 0..2 {
            if let Some(o) = self.open[s].take() {
                self.split(t, w, s, o.start, Bytes::from(o.buf));
            }
        }
        self.announce_gap(self.at);
        self.fin = Some((code.unwrap_or(-1), signal));
    }
}

fn usize_of(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

/// What a cursor says of one job: each stream's offset, whether the job's end was told, and for each stream
/// whether its offset is inside a line the reader is skipping (the fragment of a line cut at the ring's edge,
/// whose gap has been told): a resume skips to the next newline first and does not tell the gap again.
type Given = (u64, u64, bool, [bool; 2]);

/// The cursor on the wire.
#[derive(Serialize, Deserialize)]
struct CursorDoc {
    v: u8,
    j: BTreeMap<String, Given>,
}

fn encode_cursor(srcs: &[Src], w: &Want) -> String {
    use base64::Engine as _;
    let j = srcs
        .iter()
        .filter(|s| !s.gone)
        .map(|s| {
            (
                s.mark.clone(),
                (
                    s.pos(w, OUT),
                    s.pos(w, ERR),
                    s.exited,
                    [s.cut(w, OUT), s.cut(w, ERR)],
                ),
            )
        })
        .collect();
    let doc = CursorDoc { v: 2, j };
    let raw = serde_json::to_vec(&doc).unwrap_or_default();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
}

fn decode_cursor(text: &str) -> Option<HashMap<String, Given>> {
    use base64::Engine as _;
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(text)
        .ok()?;
    let doc: CursorDoc = serde_json::from_slice(&raw).ok()?;
    (doc.v == 2).then(|| doc.j.into_iter().collect())
}

/// What of a line's frame depends on its job and stream, not on the line: `"name":..,"run":..,"stream":"..","offset":`
/// (a JSON member list, ending where the offset's digits begin). Made once per round for each of a job's streams.
fn line_head(name: &str, run: u64, stream: &str) -> Vec<u8> {
    let mut h = Vec::with_capacity(64 + name.len());
    h.extend_from_slice(b"\"name\":");
    let _ = serde_json::to_writer(&mut h, name);
    h.extend_from_slice(b",\"run\":");
    push_u64(&mut h, run);
    h.extend_from_slice(b",\"stream\":\"");
    h.extend_from_slice(stream.as_bytes());
    h.extend_from_slice(b"\",\"offset\":");
    h
}

/// `,"scope":".."` for a query over every scope; nothing otherwise.
fn scope_tail(scope: &str) -> Vec<u8> {
    let mut t = b",\"scope\":".to_vec();
    let _ = serde_json::to_writer(&mut t, scope);
    t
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

/// One line's frame, `{"t":..,"name":..,"run":..,"stream":..,"offset":..,"line":..,"partial"?:true,"scope"?:..}` and a
/// newline: byte for byte what `serde_json` writes for the struct of those members (a test holds it to that).
fn write_line(out: &mut Vec<u8>, t: &str, head: &[u8], l: &Ln, tail: Option<&[u8]>) {
    out.extend_from_slice(b"{\"t\":\"");
    out.extend_from_slice(t.as_bytes());
    out.extend_from_slice(b"\",");
    out.extend_from_slice(head);
    push_u64(out, l.start);
    out.extend_from_slice(b",\"line\":\"");
    match std::str::from_utf8(&l.text) {
        Ok(text) => push_json_text(out, text),
        Err(_) => push_json_text(out, &String::from_utf8_lossy(&l.text)),
    }
    out.push(b'"');
    if l.partial {
        out.extend_from_slice(b",\"partial\":true");
    }
    if let Some(t) = tail {
        out.extend_from_slice(t);
    }
    out.extend_from_slice(b"}\n");
}

#[derive(Serialize)]
struct EventFrame<'a> {
    event: &'static str,
    name: &'a str,
    run: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    signal: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<&'a str>,
}

fn write_event(
    out: &mut Vec<u8>,
    src: &Src,
    all: bool,
    event: &'static str,
    code: Option<i32>,
    signal: Option<i32>,
    bytes: Option<u64>,
) {
    let f = EventFrame {
        event,
        name: &src.name,
        run: src.run,
        code,
        signal,
        bytes,
        scope: all.then_some(src.scope.as_str()),
    };
    let _ = serde_json::to_writer(&mut *out, &f);
    out.push(b'\n');
}

/// A tail being collected: the newest lines so far, and the gaps met on the way.
struct Tail {
    n: u64,
    /// Lines merged so far.
    seen: u64,
    /// The newest of them, each with its job.
    lines: VecDeque<(usize, Ln)>,
    /// The text of `lines`.
    bytes: u64,
    gaps: Vec<TailGap>,
}

struct TailGap {
    src: usize,
    bytes: u64,
    /// Where what was read after the gap begins.
    upto: u64,
    /// The merge's number of the job's first line after it, once one is merged.
    at: Option<u64>,
}

impl Tail {
    fn keep(&mut self, src: usize, l: Ln) {
        for g in &mut self.gaps {
            if g.at.is_none() && g.src == src && l.start >= g.upto {
                g.at = Some(self.seen);
            }
        }
        self.seen += 1;
        self.bytes += l.text.len() as u64;
        self.lines.push_back((src, l));
        while !self.lines.is_empty() && !tail_holds(self.lines.len() as u64 - 1, self.bytes, self.n)
        {
            if let Some((_, old)) = self.lines.pop_front() {
                self.bytes -= old.text.len() as u64;
            }
        }
    }
}

/// A query in progress.
struct Reader {
    ctx: Arc<Ctx>,
    /// `Some`: this scope's jobs; `None`: every scope's (`all_scopes`, granted).
    scope: Option<String>,
    want: Want,
    limit: Option<u64>,
    sent: u64,
    /// `Some` while a tail is collected.
    tail: Option<Tail>,
    srcs: Vec<Src>,
    cin: HashMap<String, Given>,
    /// Something was written since the last cursor frame.
    dirty: bool,
}

enum Round {
    /// A batch is full: send it and ask again.
    Full,
    /// Everything read so far is delivered.
    Drained,
    /// The limit was reached.
    Limit,
}

impl Reader {
    /// Look for jobs of the query that the reader does not have yet. `Err`: a cursor past a job's end.
    fn discover(&mut self) -> Result<(), String> {
        let cells = match &self.scope {
            Some(s) if !cfg!(feature = "mut_logs_ignores_scope") => {
                locked(&self.ctx.jobs.map).in_scope(s, Pick::All)
            }
            _ => locked(&self.ctx.jobs.map).all(),
        };
        for ((scope, _id), cell) in cells {
            let j = locked(&cell);
            let Some(name) = j.name.as_deref() else {
                continue;
            };
            if j.removed
                || (!self.want.names.is_empty() && !self.want.names.iter().any(|n| n == name))
                || self.want.run.is_some_and(|r| r != j.run)
            {
                continue;
            }
            if self.srcs.iter().any(|s| s.mark == j.mark) {
                continue;
            }
            let given = self.cin.get(&j.mark).copied();
            let below = given.map_or([0, 0], |(o, e, _, _)| [o, e]);
            let cut = given.map_or([false; 2], |g| g.3);
            let end = j.out_end;
            for (s, &b) in below.iter().enumerate() {
                if self.want.stream[s] && b > end {
                    return Err(format!(
                        "the cursor is past the end of job {name} run {}: it is not a position of this job",
                        j.run
                    ));
                }
            }
            let until = if self.tail.is_some() { end } else { u64::MAX };
            let at = (0..2)
                .filter(|&s| self.want.stream[s])
                .map(|s| below[s])
                .min()
                .unwrap_or(0);
            let mut src = Src {
                cell: cell.clone(),
                mark: j.mark.clone(),
                scope,
                name: name.to_string(),
                run: j.run,
                at,
                until,
                below,
                ready: [VecDeque::new(), VecDeque::new()],
                open: [None, None],
                skip: cut,
                frag: below,
                saw: [false; 2],
                gap_from: None,
                gap_next: 0,
                events: Vec::new(),
                exited: given.is_some_and(|g| g.2),
                fin: None,
                gone: false,
            };
            if given.is_none() {
                src.events.push(Ev2::Started);
            }
            drop(j);
            self.srcs.push(src);
        }
        Ok(())
    }

    fn write_events(&mut self, i: usize, out: &mut Vec<u8>) {
        let all = self.scope.is_none();
        let src = &mut self.srcs[i];
        for ev in std::mem::take(&mut src.events) {
            let (event, code, signal, bytes) = match ev {
                // A tail says it with the job's lines ([`Reader::write_tail`]), if it keeps any.
                Ev2::Started if self.tail.is_some() => continue,
                Ev2::Started => ("started", None, None, None),
                // A tail tells a gap with its lines, or not at all.
                Ev2::Gap(bytes, upto) => match &mut self.tail {
                    Some(t) => {
                        t.gaps.push(TailGap {
                            src: i,
                            bytes,
                            upto,
                            at: None,
                        });
                        continue;
                    }
                    None => ("gap", None, None, Some(bytes)),
                },
                Ev2::Exited(c, s) => ("exited", Some(c), s, None),
            };
            write_event(out, src, all, event, code, signal, bytes);
        }
        self.dirty = true;
    }

    /// Merge what the jobs have into `out`, until it is a batch, the jobs are drained, or the limit.
    async fn round(&mut self, out: &mut Vec<u8>) -> Round {
        // Scratch for the pick, made once for the round, not a line: the heads and their keys. The names are
        // copied so the keys borrow nothing a line's pop changes.
        let names: Vec<String> = self.srcs.iter().map(|s| s.name.clone()).collect();
        let mut who: Vec<(usize, usize)> = Vec::with_capacity(2 * names.len());
        let mut keys: Vec<MergeKey<'_>> = Vec::with_capacity(2 * names.len());
        let heads: Vec<[Vec<u8>; 2]> = self
            .srcs
            .iter()
            .map(|s| [OUT, ERR].map(|st| line_head(&s.name, s.run, STREAMS[st])))
            .collect();
        let tails: Vec<Vec<u8>> = self.srcs.iter().map(|s| scope_tail(&s.scope)).collect();
        let mut tbuf: (u64, String) = (0, String::new());
        loop {
            for i in 0..self.srcs.len() {
                while self.srcs[i].wants_more(&self.want) && self.srcs[i].fill(&self.want).await {
                    if !self.srcs[i].events.is_empty() {
                        self.write_events(i, out);
                    }
                    // A tail writes nothing while it scans, so nothing else makes it let other tasks run.
                    if self.tail.is_some() {
                        tokio::task::yield_now().await;
                    }
                }
                if !self.srcs[i].events.is_empty() {
                    self.write_events(i, out);
                }
            }
            // The heads: each wanted stream's next line of each job.
            who.clear();
            for (i, s) in self.srcs.iter().enumerate() {
                for st in 0..2 {
                    if !s.ready[st].is_empty() {
                        who.push((i, st));
                    }
                }
            }
            keys.clear();
            keys.extend(who.iter().map(|&(i, st)| MergeKey {
                time: self.srcs[i].ready[st][0].ns,
                name: names[i].as_bytes(),
                run: self.srcs[i].run,
                offset: self.srcs[i].ready[st][0].start,
            }));
            if keys.is_empty() {
                break;
            }
            let (i, st) = who[merge_pick(&keys)];
            let all = self.scope.is_none();
            let Some(l) = self.srcs[i].ready[st].pop_front() else {
                break;
            };
            if let Some(tail) = &mut self.tail {
                // A kept line is a slice of the chunk it was read in. Where a filter passes a few lines of each
                // chunk, copy them: the tail holds its lines, not the ring.
                let l = if self.want.sparse() {
                    Ln {
                        text: Bytes::copy_from_slice(&l.text),
                        ..l
                    }
                } else {
                    l
                };
                tail.keep(i, l);
                continue;
            }
            // Lines of one read share its time: the text is made once for a run of them.
            if tbuf.0 != l.ns || tbuf.1.is_empty() {
                tbuf.0 = l.ns;
                tbuf.1 = times::rfc3339(l.ns);
            }
            write_line(
                out,
                &tbuf.1,
                &heads[i][l.stream],
                &l,
                all.then_some(tails[i].as_slice()),
            );
            self.dirty = true;
            self.sent += 1;
            if self.limit.is_some_and(|n| self.sent >= n) {
                return Round::Limit;
            }
            if out.len() >= BATCH {
                return Round::Full;
            }
        }
        // A tail's lines are still to be written ([`Reader::write_tail`]).
        if self.tail.is_none() {
            self.tell_exits(out);
        }
        Round::Drained
    }

    /// A job that ended with every line given says how it ended, once.
    fn tell_exits(&mut self, out: &mut Vec<u8>) {
        for i in 0..self.srcs.len() {
            let s = &mut self.srcs[i];
            if let Some((c, sig)) = s.fin
                && !s.exited
                && s.ready.iter().all(VecDeque::is_empty)
            {
                s.exited = true;
                s.events.push(Ev2::Exited(c, sig));
                self.write_events(i, out);
            }
        }
    }

    /// Collect the tail and send it: the lines, each gap the tail reaches before the line it came before, how the
    /// ended jobs ended, and the one cursor frame that names all of it. The reader goes on as any other after it.
    async fn write_tail(&mut self, out: &mut Vec<u8>, sink: &mut Sink) -> Result<(), Cut> {
        // With no limit, and nothing written per line, one round reads to the end.
        let _ = self.round(out).await;
        // A ring that evicted past the scan leaves its gap untold (no line was read after it): tell it here,
        // or the cursor would pass over the loss.
        for i in 0..self.srcs.len() {
            let src = &mut self.srcs[i];
            if src.gap_from.is_some() && !cfg!(feature = "mut_tail_lap_silent") {
                src.announce_gap(src.gap_next);
                self.write_events(i, out);
            }
        }
        let Some(tail) = self.tail.take() else {
            return Ok(());
        };
        let all = self.scope.is_none();
        let heads: Vec<[Vec<u8>; 2]> = self
            .srcs
            .iter()
            .map(|s| [OUT, ERR].map(|st| line_head(&s.name, s.run, STREAMS[st])))
            .collect();
        let tails: Vec<Vec<u8>> = self.srcs.iter().map(|s| scope_tail(&s.scope)).collect();
        let Tail {
            n,
            seen,
            lines,
            mut gaps,
            ..
        } = tail;
        let len = lines.len() as u64;
        // A gap with no line after it is as new as anything read.
        gaps.retain(|g| tail_gap(g.at.unwrap_or(seen), seen - len, len, n));
        gaps.sort_by_key(|g| g.at.unwrap_or(u64::MAX));
        // `started` and `exited` are said of the jobs with a line in the tail. An end that has no line there is
        // older than the tail: the cursor records it as told.
        let mut has = vec![false; self.srcs.len()];
        for &(i, _) in &lines {
            has[i] = true;
        }
        for (s, &has) in self.srcs.iter_mut().zip(&has) {
            if has {
                write_event(out, s, all, "started", None, None, None);
            } else if s.fin.is_some() && !cfg!(feature = "mut_tail_tells_every_job") {
                s.exited = true;
            }
        }
        let mut gaps = gaps.into_iter().peekable();
        let mut number = seen - lines.len() as u64;
        let mut tbuf: (u64, String) = (0, String::new());
        for (i, l) in lines {
            while let Some(g) = gaps.next_if(|g| g.at.is_some_and(|at| at <= number)) {
                write_event(
                    out,
                    &self.srcs[g.src],
                    all,
                    "gap",
                    None,
                    None,
                    Some(g.bytes),
                );
            }
            number += 1;
            if tbuf.0 != l.ns || tbuf.1.is_empty() {
                tbuf = (l.ns, times::rfc3339(l.ns));
            }
            write_line(
                out,
                &tbuf.1,
                &heads[i][l.stream],
                &l,
                all.then_some(tails[i].as_slice()),
            );
            if out.len() >= BATCH {
                sink.put(take(out)).await?;
            }
        }
        for g in gaps {
            write_event(
                out,
                &self.srcs[g.src],
                all,
                "gap",
                None,
                None,
                Some(g.bytes),
            );
        }
        self.tell_exits(out);
        for s in &mut self.srcs {
            s.until = u64::MAX;
        }
        self.sweep_gone();
        self.cursor_frame(out, true);
        Ok(())
    }

    /// End a batch: the cursor frame that names what it gave.
    fn cursor_frame(&mut self, out: &mut Vec<u8>, always: bool) {
        if !self.dirty && !always {
            return;
        }
        self.dirty = false;
        let c = encode_cursor(&self.srcs, &self.want);
        let _ = serde_json::to_writer(&mut *out, &json!({ "cursor": c }));
        out.push(b'\n');
    }

    /// Jobs removed from the table since: not in the cursor, nothing to read.
    fn sweep_gone(&mut self) {
        for s in &mut self.srcs {
            if !s.gone && locked(&s.cell).removed {
                s.gone = true;
            }
        }
    }
}

/// `logs`: the request's own scope, or every scope when granted and asked.
pub(super) fn serve(ctx: &Arc<Ctx>, req: &Request, job: JobReq) -> Resp {
    if job.all_scopes && !req.log_granted {
        return http::error_response(
            403,
            "all_scopes is not granted to this request: a logs request sees its own scope",
        );
    }
    let follow = job.follow;
    let query = crate::LogsQuery {
        scope: (!job.all_scopes).then_some(job.scope),
        names: job.names,
        run: job.run,
        stream: job.stream,
        match_: job.match_,
        where_: job.where_,
        follow,
        cursor: job.cursor,
        limit: job.limit,
        tail: job.tail,
    };
    let reader = match open(ctx, query) {
        Ok(r) => r,
        Err(e) => return http::error_response(e.status, &e.message),
    };
    let (resp, out) = http::stream_response();
    let hold = req.hold.clone();
    let sink = Sink::new(out, req.beat, None);
    tokio::spawn(drive(reader, follow, hold, sink));
    resp
}

/// The library's `logs`: the same reader as the op, for a caller in this process (no grant to ask: the caller
/// chooses `scope: None` for every scope). The frames of the op, as NDJSON batches, until the query ends, or
/// the receiver is dropped.
pub(crate) fn read(
    ctx: &Arc<Ctx>,
    query: crate::LogsQuery,
) -> Result<tokio::sync::mpsc::Receiver<Bytes>, crate::LogsError> {
    let follow = query.follow;
    let reader = open(ctx, query)?;
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let sink = Sink::new(tx, ctx.opts.heartbeat, None);
    tokio::spawn(drive(reader, follow, None, sink));
    Ok(rx)
}

/// The query's reader, its cursor checked against the jobs it names. The one place `logs` is parsed.
fn open(ctx: &Arc<Ctx>, q: crate::LogsQuery) -> Result<Reader, crate::LogsError> {
    let bad = |status, message: &str| crate::LogsError {
        status,
        message: message.to_string(),
    };
    let stream = match q.stream.as_deref() {
        None | Some("" | "both") => [true, true],
        Some("stdout") => [true, false],
        Some("stderr") => [false, true],
        Some(_) => return Err(bad(400, "stream is stdout, stderr or both")),
    };
    let mut wh = Vec::new();
    if let Some(m) = &q.where_ {
        for (k, v) in m {
            match v {
                Value::String(s) => wh.push((k.clone(), s.clone())),
                _ => return Err(bad(400, "where takes strings: {\"field\": \"value\"}")),
            }
        }
    }
    let cin = match q.cursor.as_deref().filter(|c| !c.is_empty()) {
        None => HashMap::new(),
        Some(c) => {
            decode_cursor(c).ok_or_else(|| bad(400, "cursor is not one this endpoint gave"))?
        }
    };
    let needle = q
        .match_
        .as_deref()
        .filter(|m| !m.is_empty())
        .map(|m| memmem::Finder::new(m.as_bytes()).into_owned());
    if let Some(n) = q.tail {
        if !(1..=TAIL_MAX).contains(&n) {
            return Err(bad(400, &format!("tail is 1 to {TAIL_MAX}")));
        }
        if !cin.is_empty() || q.cursor.as_deref().is_some_and(|c| !c.is_empty()) {
            return Err(bad(400, "tail does not take a cursor: it gives one"));
        }
        if q.limit.is_some_and(|l| l > 0) {
            return Err(bad(400, "tail does not take a limit"));
        }
    }
    let mut reader = Reader {
        ctx: ctx.clone(),
        scope: q.scope,
        want: Want {
            names: q.names,
            run: q.run,
            stream,
            needle,
            wh,
        },
        limit: q.limit.filter(|&n| n > 0),
        sent: 0,
        tail: q.tail.map(|n| Tail {
            n,
            seen: 0,
            lines: VecDeque::new(),
            bytes: 0,
            gaps: Vec::new(),
        }),
        srcs: Vec::new(),
        cin,
        dirty: false,
    };
    reader.discover().map_err(|why| bad(409, &why))?;
    Ok(reader)
}

async fn drive(mut r: Reader, follow: bool, hold: Option<Weak<Hold>>, mut sink: Sink) {
    let _ = run(&mut r, follow, hold, &mut sink).await;
}

async fn run(
    r: &mut Reader,
    follow: bool,
    hold: Option<Weak<Hold>>,
    sink: &mut Sink,
) -> Result<(), Cut> {
    let ctx = r.ctx.clone();
    let mut changed = ctx.jobs.changed.subscribe();
    let mut out: Vec<u8> = Vec::with_capacity(BATCH + 4096);
    loop {
        // Before anything is read: a change after this is seen by the wait below.
        changed.mark_unchanged();
        if let Err(why) = r.discover() {
            // A cursor past a job's end that a follow met on a job it found later: say so, never a quiet 200.
            if !cfg!(feature = "mut_logs_follow_ends_silently") {
                sink.put_final(frame::json(&json!({ "error": why })))
                    .await?;
            }
            return Ok(());
        }
        if r.tail.is_some() {
            r.write_tail(&mut out, sink).await?;
            if !follow {
                sink.put_final(take(&mut out)).await?;
                return Ok(());
            }
            sink.put(take(&mut out)).await?;
            // Then on from there, as any read: what was written during the scan is next.
            continue;
        }
        loop {
            match r.round(&mut out).await {
                Round::Full => {
                    r.cursor_frame(&mut out, false);
                    sink.put(take(&mut out)).await?;
                }
                Round::Drained => break,
                Round::Limit => {
                    r.cursor_frame(&mut out, true);
                    sink.put_final(take(&mut out)).await?;
                    return Ok(());
                }
            }
        }
        r.sweep_gone();
        r.cursor_frame(&mut out, !follow);
        if !out.is_empty() {
            sink.put(take(&mut out)).await?;
        }
        if !follow {
            return Ok(());
        }
        // Caught up and only waiting: no longer activity (L5).
        if !cfg!(feature = "mut_logs_follower_counts")
            && let Some(h) = hold.as_ref().and_then(Weak::upgrade)
        {
            h.release();
        }
        tokio::select! {
            _ = changed.changed() => {}
            q = sink.quiet() => {
                q?;
                sink.put(frame::heartbeat()).await?;
            }
        }
    }
}

fn take(out: &mut Vec<u8>) -> Bytes {
    Bytes::from(std::mem::replace(out, Vec::with_capacity(BATCH + 4096)))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn ctx() -> Arc<Ctx> {
        let activity = Arc::new(tokio::sync::watch::Sender::new(0));
        Arc::new(Ctx {
            opts: crate::Options::new("/"),
            scrub: Vec::new(),
            jobs: Jobs::new(activity.clone(), Ledger::disabled()),
            spool: crate::spool::JobsDir::open(None, None).unwrap(),
            cgroups: crate::fence::Base::open(None).unwrap(),
            tails: tail::Hub::new().unwrap(),
            stopping: std::sync::atomic::AtomicBool::new(false),
            restarting: std::sync::atomic::AtomicBool::new(false),
            drain: None,
            groups: proc::Groups::new(false),
            client: tokio::sync::OnceCell::new(),
            epoch: std::time::Instant::now(),
            lease_clock: Default::default(),
            next_seq: std::sync::atomic::AtomicU64::new(0),
            in_flight: crate::admit::InFlightCount::new(1),
            disk_slots: Arc::new(tokio::sync::Semaphore::new(1)),
            sync_slots: tokio::sync::Semaphore::new(1),
            hot_lanes: AtomicUsize::new(0),
            pipes: std::sync::Mutex::new(None),
            pipes_starting: tokio::sync::Mutex::new(()),
            activity,
            sockets: Default::default(),
        })
    }

    /// The hand-written line frame is `serde_json`'s of the same members, byte for byte.
    #[test]
    fn a_line_frame_is_what_serde_writes() {
        #[derive(Serialize)]
        struct Frame<'a> {
            t: &'a str,
            name: &'a str,
            run: u64,
            stream: &'a str,
            offset: u64,
            line: &'a str,
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            partial: bool,
            #[serde(skip_serializing_if = "Option::is_none")]
            scope: Option<&'a str>,
        }
        let texts: [&[u8]; 10] = [
            b"",
            b"plain text 12345",
            b"quote \" back \\ slash",
            b"tab\tnl\nbell\x07 del\x7f",
            "unicode \u{e9}\u{4e16}\u{1f600}".as_bytes(),
            b"bad \xff\xfe utf8 \xc3",
            &[b'x'; 31],
            &[b'x'; 33],
            b"0123456789012345678901234567890\"2",
            b"0123456789012345678901234567890123456789012345678901234567890\"\x01\x1f\x08\x0c\r y",
        ];
        for text in texts {
            for (partial, scope) in [(false, None), (true, Some("sc\"ope")), (false, Some("s"))] {
                for (name, run, st, offset) in
                    [("web", 1, ERR, 0u64), ("a\"b\\c", 7, OUT, u64::MAX)]
                {
                    let l = Ln {
                        stream: st,
                        start: offset,
                        ns: 0,
                        partial,
                        text: Bytes::copy_from_slice(text),
                    };
                    let t = times::rfc3339(1_700_000_000_123_456_789);
                    let mut got = Vec::new();
                    let tail = scope.map(scope_tail);
                    write_line(
                        &mut got,
                        &t,
                        &line_head(name, run, STREAMS[st]),
                        &l,
                        tail.as_deref(),
                    );
                    let lossy = String::from_utf8_lossy(text);
                    let mut want = serde_json::to_vec(&Frame {
                        t: &t,
                        name,
                        run,
                        stream: STREAMS[st],
                        offset,
                        line: &lossy,
                        partial,
                        scope,
                    })
                    .unwrap();
                    want.push(b'\n');
                    assert_eq!(
                        String::from_utf8_lossy(&got),
                        String::from_utf8_lossy(&want)
                    );
                    assert_eq!(got, want);
                }
            }
        }
    }

    /// A tail whose job's ring evicts past the scan says the loss: its cursor is past it, so no later read would.
    #[tokio::test]
    async fn a_tail_lapped_by_its_job_says_the_gap() {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let mut job = named_job("m");
        let ring = Ring::new(
            64 * 1024,
            dir.path().join("job"),
            crate::ring::Layout::PerChunk,
        );
        job.output = Output::new(ring).shared();
        (job.out_base, job.out_end) = (0, 0);
        job.push(b"first\n", false);
        let cell: JobCell = Arc::new(Mutex::new(job));
        locked(&ctx.jobs.map).insert(("s".into(), "j".into()), cell.clone());
        let query = crate::LogsQuery {
            scope: Some("s".into()),
            tail: Some(5),
            ..Default::default()
        };
        // Found here: the scan is to stop where the job's output ends now.
        let mut r = open(&ctx, query).unwrap();
        for _ in 0..4096 {
            locked(&cell).push(&[b'x'; 63], false);
            locked(&cell).push(b"\n", false);
        }
        let base = locked(&cell).out_base;
        assert!(base > 6, "the ring did not lap the scan: base {base}");
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(64);
        let mut sink = Sink::new(tx, Duration::from_secs(60), None);
        let _ = run(&mut r, false, None, &mut sink).await;
        drop(sink);
        let mut got = Vec::new();
        while let Some(chunk) = rx.recv().await {
            got.extend_from_slice(&chunk);
        }
        let text = String::from_utf8(got).unwrap();
        let gap = text
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .find(|v| v["event"] == "gap");
        assert_eq!(gap.expect(&text)["bytes"], base, "{text}");
    }

    fn named_job(mark: &str) -> Job {
        let mut k = kernel::State::new(0, false, None);
        k.phase = kernel::Phase::Running { pgid: 7 };
        let ring = Ring::new(
            1024,
            std::path::PathBuf::from("/nonexistent/job"),
            crate::ring::Layout::PerChunk,
        );
        let mut job = Job {
            mark: mark.into(),
            fence: None,
            sp: 1,
            label: String::new(),
            name: Some("svc".into()),
            run: 1,
            last: false,
            retain: 1024,
            argv: Argv::default(),
            out_base: 0,
            out_end: 0,
            output: Output::new(ring).shared(),
            spool_dir: None,
            k,
            notify: None,
            notify_lost: false,
            lost: 0,
            notifier: Notifier::default(),
            stdin: None,
            streams: 0,
            idem: None,
            tombstoned: false,
            keeper: None,
            pipes_lost: false,
            unsynced: false,
            unvouched: false,
            intent: false,
        };
        job.push(b"abc\n", false);
        job
    }

    /// A follow that finds a job whose cursor entry is past the job's end ends with an `error` frame naming it,
    /// never a quiet end of the answer.
    #[tokio::test]
    async fn a_follow_that_cannot_resolve_its_cursor_ends_with_an_error_frame() {
        let ctx = ctx();
        let cell: JobCell = Arc::new(Mutex::new(named_job("m")));
        locked(&ctx.jobs.map).insert(("s".into(), "j".into()), cell);
        let mut r = Reader {
            ctx: ctx.clone(),
            scope: Some("s".into()),
            want: Want {
                names: Vec::new(),
                run: None,
                stream: [true, true],
                needle: None,
                wh: Vec::new(),
            },
            limit: None,
            sent: 0,
            tail: None,
            srcs: Vec::new(),
            cin: HashMap::from([("m".to_string(), (1000, 1000, false, [false; 2]))]),
            dirty: false,
        };
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(4);
        let mut sink = Sink::new(tx, Duration::from_secs(60), None);
        let _ = run(&mut r, true, None, &mut sink).await;
        drop(sink);
        let frame = rx.recv().await.expect("a frame: the follow ended silently");
        let v: Value = serde_json::from_slice(&frame).unwrap();
        assert!(
            v["error"]
                .as_str()
                .is_some_and(|e| e.contains("past the end")),
            "{v}"
        );
        assert!(rx.recv().await.is_none());
    }
}
