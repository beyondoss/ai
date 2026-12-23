//! The `logs` op (ADR 0005, L3 to L7): the output of a scope's named jobs, as lines, merged by time, filtered,
//! resumable by a cursor, optionally followed. Nothing here is a second store: it reads each job's ring
//! ([`crate::ring::Ring`]) and its time index ([`crate::times::Times`]) where they are, under the job's output lock
//! ([`super::output`]).
//!
//! **A line** is the bytes of one stream (`stdout` or `stderr`) up to a newline (L7). Every job of the scope is
//! read, a named one under its name and an unnamed one under its id; a one-shot command is not a job. A line over [`PART_MAX`] is split into parts of at most that many
//! bytes, each its own offset, all but the last marked `partial` (never cut short, never dropped). A line's time
//! is the time of the read that delivered its first byte ([`crate::times::Times::time_at`]). The text is the
//! raw bytes as UTF-8 text (a byte that is not UTF-8 is U+FFFD); a match ignores ANSI escapes and the line keeps
//! them.
//!
//! **One list.** A read is one list of entries: `line`, `started` (the run's start), `exited` (its end) and `gap`
//! (the time of the next line it gives). Each has a key `(time, run, place, rank)` ([`execd_jobs::logs::Key`]),
//! and a read is the entries in key order ([`execd_jobs::logs::merge_lt`]), so each run's own lines keep their
//! order and an exit never sorts before the run's last line. A run is read (one ring read of [`CHUNK`] bytes under
//! its lock) only when its next entry could come next, and at most [`execd_jobs::logs::LOADED_MAX`] runs hold
//! output at once: another is let go of and read again from its place. A line is held back only until it ends: an
//! unterminated last line of a running job is not delivered (the cursor stays before it), and is delivered when it
//! ends or when the job does. A line that ends after later ones were read comes then, out of time order.
//!
//! **The cursor** is opaque: URL-safe base64 of `{"v":3,"k":mark,"s":seen,"o":[[born, stdout, stderr, cut]]}`.
//! It says "every entry up to `k` was given" ([`execd_jobs::logs::given`]); `o` names only the runs that differ:
//! those still writing, and those with an entry at or before the mark still to come
//! ([`execd_jobs::logs::may_omit`]). A run is known by the stamp it was born with; one born after `s` is new. So a
//! finished run that was read costs nothing, and the cursor is bounded by the runs still open
//! ([`execd_jobs::logs::cursor_lists`], `lemma_cursor_bounded`). A resume of a named run goes through
//! [`execd_jobs::logs::cursor_resume`]: a byte in the ring is read; one the ring evicted is one `gap` entry whose
//! `bytes` is the distance from where the reader was to the first line it is given (the evicted bytes and the
//! fragment of the line that was cut at the ring's edge, [`execd_jobs::logs::gap_cuts`]); one past the job's end
//! is `409`.
//!
//! **Tail** (`tail: N`, never with a cursor or a `limit`): the reader scans the rings backwards from their ends,
//! the runs with the newest output first, until no unread line could be among the newest `N`
//! ([`execd_jobs::logs::tail_reads`]), keeping keys and sizes only. Then it reads forward from there as any
//! resume does ([`execd_jobs::logs::tail_start`]): every entry from the oldest of those lines on. With fewer than
//! `N` lines it is everything kept. Text past [`execd_jobs::logs::TAIL_BYTES`] is not given: the cursor frame
//! then carries `before`, the mark of where the tail begins. Nothing is written until the scan is done, and one
//! cursor frame ends the whole answer, so a reader cut off before it has been given nothing.
//!
//! **Search** (`jobs/logs/search.rs`): `query` filters lines only; `started`, `exited` and `gap` are always
//! given for the runs the request selects. `context: N` gives the N lines before and after each match, of the
//! same run and stream; a line before a match that came out long ago comes with it, with its own earlier `t`.
//! A search reads for [`search::SEARCH_BUDGET`] an answer: then its cursor frame says `more: true`, once that
//! cursor is past the one it was given ([`execd_jobs::logs::search_stops`]). A follow says so and goes on.
//!
//! **Follow** waits on the table's change signal (the tail bumps it when it has written, the same wake-up
//! `attach` waits on): no polling. A follower is not activity (L5): once it has caught up it gives its request's
//! count back ([`crate::http::Hold::release`]), so it neither keeps the server awake nor holds its connection
//! against the idle timeout. Reading a sleeping sandbox wakes it by arriving; nothing else is owed.
//!
//! **Scope** (L4): the request's own. The one exception is `all_scopes`, which only an embedder that set
//! [`crate::Options::log_grant`] can allow; otherwise it is `403`.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::Weak;

use bytes::Buf;
use std::time::Instant;

use execd_jobs::logs::{
    AnswerEnd, Cursor, EXITED, GAP, Key, LINE, STARTED, answer_more, by_mark, cursor_lists,
    cursor_resume, gap_cuts, given, item_time, mark_advance, may_omit, merge_lt, over_budget,
    search_stops, tail_holds, tail_reads, tail_start,
};
use serde::{Deserialize as De, Serialize};

use super::output::Output;
use super::*;
use crate::fault::{self, At, Who};
use crate::http::Hold;
use crate::refused::Refused;

pub(crate) mod search;

/// The longest text of one line frame: longer lines are parts, all but the last marked `partial`.
pub(crate) const PART_MAX: usize = 64 * 1024;
/// How much of a job's output one ring read takes.
const CHUNK: usize = 64 * 1024;
/// A batch of frames is handed to the connection once it is this big (and ends with a cursor frame).
const BATCH: usize = 32 * 1024;
/// The most `tail` may ask: the most lines one REST document holds (`limit`). The text of what a tail gives is
/// bounded too ([`execd_jobs::logs::TAIL_BYTES`]).
pub(crate) const TAIL_MAX: u64 = 10_000;

const OUT: usize = 0;
const ERR: usize = 1;
const STREAMS: [&str; 2] = ["stdout", "stderr"];
/// How much of a ring's end a tail scans first; each further step doubles it.
const SCAN: u64 = 8 * 1024;
/// The mark before everything.
const ZERO: Key = Key {
    time: 0,
    job: 0,
    pos: 0,
    rank: STARTED,
};

/// One line (or part of one) ready for the merge.
struct Ln {
    stream: usize,
    start: u64,
    ns: u64,
    partial: bool,
    /// It matches, and `context` was asked.
    matched: bool,
    /// Lines before it were let go of for their size.
    cut: bool,
    /// The context lines still owed when it was read: where a resume from it stands.
    owed: u8,
    text: Bytes,
}

/// A line of a stream that has not ended yet.
struct Open {
    /// The offset of the line's first byte.
    line: u64,
    /// The offset of its first byte not yet given as a part.
    start: u64,
    buf: Vec<u8>,
    /// Where `buf`'s bytes are in the output: `(index in buf, offset)` wherever they stop being contiguous (the
    /// other stream wrote in between). A part's offset is where its first byte is, so a resume from it reads
    /// exactly what follows.
    at: Vec<(usize, u64)>,
}

impl Open {
    fn new(start: u64) -> Self {
        Self {
            line: start,
            start,
            buf: Vec::new(),
            at: vec![(0, start)],
        }
    }

    fn push(&mut self, offset: u64, data: &[u8]) {
        let i = self.buf.len();
        if self.offset_of(i) != offset {
            self.at.push((i, offset));
        }
        self.buf.extend_from_slice(data);
    }

    /// The output offset of `buf[i]`.
    fn offset_of(&self, i: usize) -> u64 {
        let run = self.at.partition_point(|&(from, _)| from <= i);
        let (from, offset) = self.at[run.saturating_sub(1)];
        offset + (i - from) as u64
    }

    /// Take the first [`PART_MAX`] bytes off: they are given.
    fn take_part(&mut self) -> Vec<u8> {
        let next = self.offset_of(PART_MAX);
        let rest = self.buf.split_off(PART_MAX);
        let later = self.at.partition_point(|&(from, _)| from <= PART_MAX);
        self.at = std::iter::once((0, next))
            .chain(
                self.at[later..]
                    .iter()
                    .map(|&(from, o)| (from - PART_MAX, o)),
            )
            .collect();
        self.start = next;
        std::mem::replace(&mut self.buf, rest)
    }

    /// Its parts, as a line that has ended.
    fn end(self, emit: &mut impl FnMut(u64, u64, Bytes, bool)) {
        let offsets: Vec<u64> = (0..self.buf.len().div_ceil(PART_MAX).max(1))
            .map(|n| self.offset_of(n * PART_MAX))
            .collect();
        emit_parts(self.line, Bytes::from(self.buf), |n| offsets[n], emit);
    }
}

/// What the query asks to see: which runs and streams, and which of their lines.
struct Want {
    names: Vec<String>,
    run: Option<u64>,
    stream: [bool; 2],
    /// The query as written, and parsed.
    query: Option<(String, logs_query::Query)>,
    context: u64,
}

impl Want {
    /// Whether a line matches. The one place a line is tested.
    fn keep(&self, job: &str, run: u64, s: usize, ns: u64, text: &[u8]) -> bool {
        self.query
            .as_ref()
            .is_none_or(|(_, q)| search::matches(q, job, run, s, ns, text))
    }
}

/// Ends the lines of one stream in `data` (from offset `a`): each whole line, and each full part of a longer
/// one, to `emit` as `(offset, the line's offset, text, partial)`. What has not ended stays in `open`. One function for the forward
/// read and the tail's scan, so both cut the same lines.
fn split_lines(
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
            None => emit_parts(a, part, |n| a + (n * PART_MAX) as u64, emit),
        }
        a += i as u64 + 1;
    }
}

/// A whole line (its newline gone) starting at `line`, in parts when over [`PART_MAX`]; `at(n)` is where part
/// `n` begins.
fn emit_parts(
    line: u64,
    text: Bytes,
    at: impl Fn(usize) -> u64,
    emit: &mut impl FnMut(u64, u64, Bytes, bool),
) {
    if text.len() <= PART_MAX {
        emit(at(0), line, text, false);
        return;
    }
    let mut off = 0;
    while off < text.len() {
        let n = (text.len() - off).min(PART_MAX);
        let last = off + n == text.len();
        emit(at(off / PART_MAX), line, text.slice(off..off + n), !last);
        off += n;
    }
}

/// The pieces of a ring read by stream: `(stream, offset, bytes)` in offset order.
fn pieces(from: u64, data: Vec<u8>, ranges: &[(u64, u64)], mut f: impl FnMut(usize, u64, Bytes)) {
    let chunk = Bytes::from(data);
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

fn started_key(born: u64) -> Key {
    Key {
        time: born,
        job: born,
        pos: 0,
        rank: STARTED,
    }
}

fn exit_key(born: u64, end_ns: u64) -> Key {
    Key {
        time: end_ns,
        job: born,
        pos: u64::MAX,
        rank: EXITED,
    }
}

/// What comes next from one job.
#[derive(Clone, Copy)]
enum Step {
    /// Read more of its output: its next entry is at or after the key.
    Load,
    Started,
    Gap,
    Line(usize),
    Exited,
}

/// How a job ended: its code, signal and stamp.
#[derive(Clone, Copy)]
struct Fin {
    code: Option<i32>,
    signal: Option<i32>,
    end_ns: u64,
}

/// One job of the query: where its two streams are, what is ready from them, and what it has told.
struct Src {
    cell: JobCell,
    born: u64,
    /// The members of its line frames, per stream ([`line_head`]).
    head: [Vec<u8>; 2],
    scope: String,
    /// The job's mark, where the entries carry it: the library's read only ([`read`]).
    mark: Option<String>,
    /// The members that end its line frames ([`line_tail`]).
    tail: Vec<u8>,
    /// Its name, or its id when it has none.
    job: String,
    run: u64,
    /// The next byte to read from the ring.
    at: u64,
    /// Where a tail's read stops: the job's end when it was found. `u64::MAX` for every other read.
    until: u64,
    /// Each stream's resume offset from the cursor: its bytes below are already given.
    below: [u64; 2],
    /// For a run the cursor does not name: its entries at or before this key are already given.
    after: Option<Key>,
    ready: [VecDeque<Ln>; 2],
    open: [Option<Open>; 2],
    ctx: search::Context,
    /// Where its cursor stood when this answer began.
    from: [u64; 2],
    /// A line of it past the mark was read.
    fresh: bool,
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
    /// Gaps to tell: the key and the bytes lost.
    gaps: VecDeque<(Key, u64)>,
    started: bool,
    exited: bool,
    /// The job has ended and every byte of its output is read.
    fin: Option<Fin>,
    /// The key no unread entry of the output sorts before.
    bound: Key,
    /// Nothing more to read until the job changes.
    dry: bool,
    /// An entry of it has been given, by this read or the cursor's.
    gave: bool,
    gone: bool,
}

impl Src {
    fn new(cell: JobCell, born: u64, scope: String, job: String, run: u64) -> Self {
        Self {
            head: [OUT, ERR].map(|s| line_head(&job, run, STREAMS[s])),
            cell,
            born,
            scope,
            mark: None,
            tail: Vec::new(),
            job,
            run,
            at: 0,
            until: u64::MAX,
            below: [0; 2],
            after: None,
            ready: [VecDeque::new(), VecDeque::new()],
            open: [None, None],
            ctx: search::Context::default(),
            from: [0; 2],
            fresh: false,
            skip: [false; 2],
            frag: [0; 2],
            saw: [false; 2],
            gap_from: None,
            gap_next: 0,
            gaps: VecDeque::new(),
            started: false,
            exited: false,
            fin: None,
            bound: started_key(born),
            dry: false,
            gave: false,
            gone: false,
        }
    }

    fn line_key(&self, l: &Ln) -> Key {
        Key {
            time: l.ns,
            job: self.born,
            pos: l.start,
            rank: LINE,
        }
    }

    /// The next entry of this job, or what must be read to know it.
    fn next(&self) -> Option<(Key, Step)> {
        if self.gone {
            return None;
        }
        if !self.started {
            return Some((started_key(self.born), Step::Started));
        }
        let mut best = self.gaps.front().map(|&(k, _)| (k, Step::Gap));
        for s in 0..2 {
            if let Some(l) = self.ready[s].front() {
                let k = self.line_key(l);
                if best.is_none_or(|(b, _)| merge_lt(&k, &b)) {
                    best = Some((k, Step::Line(s)));
                }
            }
        }
        // A held line may yet be given: nothing after it goes first while its job may still match.
        let held = self
            .ctx
            .held
            .iter()
            .filter(|_| self.fin.is_none() && !self.dry)
            .filter_map(|h| h.front().map(|l| self.line_key(l)))
            .reduce(|a, b| if merge_lt(&b, &a) { b } else { a });
        if best.is_some_and(|(b, _)| held.is_none_or(|h| merge_lt(&b, &h))) {
            return best;
        }
        match self.fin {
            None if !self.dry => {
                let at = held.filter(|h| merge_lt(h, &self.bound));
                Some((at.unwrap_or(self.bound), Step::Load))
            }
            Some(f) if !self.exited => Some((exit_key(self.born, f.end_ns), Step::Exited)),
            _ => None,
        }
    }

    /// The offset of the first line of stream `s` this reader has not been given.
    fn pos(&self, w: &Want, s: usize) -> u64 {
        if !w.stream[s] {
            return self.below[s];
        }
        // A gap not yet told: a resume from here is told it.
        if let Some(from) = self.gap_from {
            return from;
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
        if let Some(l) = self.ctx.held[s].front() {
            return l.start;
        }
        if let Some(o) = &self.open[s] {
            return o.start;
        }
        self.at.max(self.below[s])
    }

    /// The context lines owed at [`Src::pos`].
    fn owed_at(&self, s: usize) -> u64 {
        match self.ready[s].front() {
            Some(l) => u64::from(l.owed),
            None if !self.ctx.held[s].is_empty() => 0,
            None => self.ctx.owed[s],
        }
    }

    /// Whether stream `s`'s offset is inside a fragment being skipped whose gap has been told: a cursor taken now
    /// says so, so a resume neither serves the fragment nor tells the gap again.
    fn cut(&self, w: &Want, s: usize) -> bool {
        w.stream[s] && self.skip[s] && self.gap_from.is_none()
    }

    /// The gap, told once the first line after it is known (`upto`: where that line starts, `time`: when it was
    /// read). From here a skipping stream's cursor is where the ring began, with `cut` set, not the offset before
    /// the gap.
    fn announce_gap(&mut self, upto: u64, time: u64) {
        let Some(from) = self.gap_from.take() else {
            return;
        };
        let key = Key {
            time,
            job: self.born,
            pos: upto,
            rank: GAP,
        };
        if self.after.is_none_or(|m| !given(&key, &m)) {
            self.gaps.push_back((key, upto.saturating_sub(from)));
        }
        if !cfg!(feature = "mut_logs_gap_repeats") {
            for s in 0..2 {
                if self.skip[s] {
                    self.frag[s] = self.frag[s].max(self.gap_next);
                }
            }
        }
    }

    /// Whether it holds output in memory.
    fn loaded(&self) -> bool {
        self.ready.iter().any(|r| !r.is_empty())
            || self.ctx.held.iter().any(|h| !h.is_empty())
            || self.open.iter().any(Option::is_some)
    }

    /// Let go of the output held: it is read again from where this reader has got to.
    fn release(&mut self, w: &Want) {
        // Mid-eviction state is not a place to read again from.
        if self.gap_from.is_some() || self.skip != [false; 2] {
            return;
        }
        if let Some((k, _)) = self.next() {
            self.bound = k;
        }
        for s in 0..2 {
            if w.stream[s] {
                let owed = self.owed_at(s);
                self.below[s] = self.pos(w, s);
                self.ctx.cut[s] |= self.ready[s].iter().any(|l| l.cut);
                self.ctx.restart(s, owed);
            }
        }
        self.at = (0..2)
            .filter(|&s| w.stream[s])
            .map(|s| self.below[s])
            .min()
            .unwrap_or(self.at);
        self.ready = [VecDeque::new(), VecDeque::new()];
        self.open = [None, None];
        self.fin = None;
        self.dry = false;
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
        let had: [u64; 2] = [OUT, ERR].map(|s| self.pos(w, s));
        for (s, &start) in starts.iter().enumerate() {
            if !w.stream[s] {
                continue;
            }
            let p = had[s];
            self.open[s] = None;
            if p < next {
                // Context does not reach across a gap.
                self.ctx.restart(s, 0);
                self.ctx.cut[s] = false;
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
        if w.query.is_some() {
            fault::point(At::LogsChunk, Who::Execd).await;
        }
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
        let (base, end) = {
            let j = locked(&self.cell);
            if j.removed {
                self.gone = true;
                return false;
            }
            (j.out_base, j.out_end)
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
                crate::log_warn!("logs: cannot read the output of job {}", self.job);
                self.evict(w, end, [false; 2]);
                return true;
            };
            if data.is_empty() {
                // The chunk went away under the read: what is left of it is evicted.
                self.evict(w, end, [false; 2]);
            } else {
                self.feed(&out.times, w, from, data, &ranges);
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
                let mut j = locked(&self.cell);
                // The end as the output's holder left it: a job ends only after its last byte is published.
                (j.k.ended() && self.at >= j.out_end).then(|| {
                    j.stamp_end();
                    Fin {
                        code: j.k.named().1,
                        signal: j.k.signal(),
                        end_ns: j.end_ns,
                    }
                })
            };
            if let Some(fin) = done {
                self.finish(&out.times, w, fin);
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

    fn feed(&mut self, t: &Times, w: &Want, from: u64, data: Vec<u8>, ranges: &[(u64, u64)]) {
        let end = from + data.len() as u64;
        pieces(from, data, ranges, |s, a, piece| {
            self.segment(t, w, s, a, piece);
        });
        self.at = end;
    }

    /// `data`, the bytes of stream `s` from offset `a`.
    fn segment(&mut self, t: &Times, w: &Want, s: usize, mut a: u64, mut data: Bytes) {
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
        let mut open = self.open[s].take();
        split_lines(&mut open, a, data, &mut |start, _, text, partial| {
            self.close(t, w, s, start, text, partial);
        });
        self.open[s] = open;
    }

    /// One line (or part) is whole: time it, drop it if the cursor says it was given, apply the filters, queue it.
    fn close(&mut self, t: &Times, w: &Want, s: usize, start: u64, text: Bytes, partial: bool) {
        let ns = item_time(t.time_at(start).unwrap_or(self.born), self.born);
        self.announce_gap(start, ns);
        let l = Ln {
            stream: s,
            start,
            ns,
            partial,
            matched: false,
            cut: false,
            owed: 0,
            text,
        };
        let key = self.line_key(&l);
        self.bound = mark_advance(self.bound, key);
        if self.after.is_some_and(|m| given(&key, &m)) {
            return;
        }
        self.fresh = true;
        let matched = w.keep(&self.job, self.run, s, ns, &l.text);
        self.ctx.take(w.context, l, matched, &mut self.ready[s]);
    }

    /// The job ended and its output is all read: an unterminated last line is a line now.
    fn finish(&mut self, t: &Times, w: &Want, fin: Fin) {
        for s in 0..2 {
            if let Some(o) = self.open[s].take() {
                o.end(&mut |start, _, text, partial| {
                    self.close(t, w, s, start, text, partial);
                });
            }
        }
        // No match can come now: nothing held is owed.
        for s in 0..2 {
            self.ctx.restart(s, 0);
        }
        // No line after it (all of it was dropped): it is told with the end.
        self.announce_gap(self.at, fin.end_ns);
        self.fin = Some(fin);
    }
}

fn usize_of(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

/// What a cursor belongs to: a hash of its query's filters (not of how much it asks for). A new filter joins
/// here. FNV-1a over their canonical JSON: it must answer the same after a restart, and is no secret.
fn query_hash(scope: Option<&str>, w: &Want) -> u64 {
    let mut names = w.names.clone();
    names.sort_unstable();
    names.dedup();
    let query = w.query.as_ref().map(|q| q.0.as_str());
    let raw =
        serde_json::to_vec(&(scope, names, w.run, w.stream, query, w.context)).unwrap_or_default();
    raw.iter().fold(0xcbf2_9ce4_8422_2325, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// The cursor's fourth member in a run's entry: an offset is inside a line being skipped (stdout, stderr), and
/// the run's end was given.
const CUT_OUT: u64 = 1;
const CUT_ERR: u64 = 2;
const EXIT_GIVEN: u64 = 4;
/// Held lines of a stream were let go of for their size (stdout, stderr).
const SHORT_OUT: u64 = 8;
const SHORT_ERR: u64 = 16;
/// Where in the flags the context lines owed on each stream are.
const OWED: [u32; 2] = [8, 16];

/// The cursor on the wire: its query ([`query_hash`]), the mark, the greatest stamp seen, and the runs that
/// differ from the mark, each `[born]` (nothing of it given) or `[born, stdout, stderr]` with a fourth member of
/// flags when any is set, and after it the two offsets below which a line opens no context window.
#[derive(Serialize, De)]
struct CursorDoc {
    v: u8,
    q: u64,
    k: [u64; 4],
    s: u64,
    o: Vec<Vec<u64>>,
}

fn encode(query: u64, mark: Key, seen: u64, open: Vec<Vec<u64>>) -> String {
    use base64::Engine as _;
    let doc = CursorDoc {
        v: 3,
        q: query,
        k: [mark.time, mark.job, mark.pos, u64::from(mark.rank)],
        s: seen,
        o: open,
    };
    let raw = serde_json::to_vec(&doc).unwrap_or_default();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
}

/// A cursor read back.
#[derive(Default)]
struct Given {
    query: u64,
    mark: Option<Key>,
    seen: u64,
    open: HashMap<u64, Vec<u64>>,
}

fn decode_cursor(text: &str) -> Option<Given> {
    use base64::Engine as _;
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(text)
        .ok()?;
    let doc: CursorDoc = serde_json::from_slice(&raw).ok()?;
    let [time, job, pos, rank] = doc.k;
    let mut open = HashMap::new();
    for e in doc.o {
        if !matches!(e.len(), 1 | 3 | 4 | 6) {
            return None;
        }
        open.insert(e[0], e);
    }
    (doc.v == 3).then_some(Given {
        query: doc.q,
        mark: Some(Key {
            time,
            job,
            pos,
            rank: u8::try_from(rank).ok()?,
        }),
        seen: doc.s,
        open,
    })
}

/// What of a line's frame depends on its job and stream, not on the line: `"job":..,"run":..,"stream":".."` (a
/// JSON member list). Made once for each of a job's streams.
fn line_head(job: &str, run: u64, stream: &str) -> Vec<u8> {
    let mut h = Vec::with_capacity(48 + job.len());
    h.extend_from_slice(b"\"job\":");
    let _ = serde_json::to_writer(&mut h, job);
    h.extend_from_slice(b",\"run\":");
    push_u64(&mut h, run);
    h.extend_from_slice(b",\"stream\":\"");
    h.extend_from_slice(stream.as_bytes());
    h.push(b'"');
    h
}

/// What ends a line's frame after the line: `,"mark":".."` for the library's read, `,"scope":".."` for a query
/// over every scope.
fn line_tail(mark: Option<&str>, scope: Option<&str>) -> Vec<u8> {
    let mut t = Vec::new();
    for (key, value) in [(&b",\"mark\":"[..], mark), (&b",\"scope\":"[..], scope)] {
        if let Some(v) = value {
            t.extend_from_slice(key);
            let _ = serde_json::to_writer(&mut t, v);
        }
    }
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

/// One line's frame,
/// `{"type":"line","t":..,"job":..,"run":..,"stream":..,"offset":..,"line":..,"partial"?:true,"scope"?:..}` and a
/// newline: byte for byte what `serde_json` writes for the struct of those members (a test holds it to that).
/// `offset` is that of the line's first byte, of a part's own for a part: with the job, run and stream it is the
/// line's identity (ADR 0005, L7).
fn write_line(out: &mut Vec<u8>, t: &str, head: &[u8], l: &Ln, tail: Option<&[u8]>) {
    out.extend_from_slice(b"{\"type\":\"line\",\"t\":\"");
    out.extend_from_slice(t.as_bytes());
    out.extend_from_slice(b"\",");
    out.extend_from_slice(head);
    out.extend_from_slice(b",\"offset\":");
    push_u64(out, l.start);
    search::write_members(out, l);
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

/// A `started`, `exited` or `gap` frame.
#[derive(Serialize)]
struct EventFrame<'a> {
    r#type: &'static str,
    t: String,
    job: &'a str,
    run: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    signal: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mark: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<&'a str>,
}

/// A line a tail might give: its key, its size and where it is. Ordered by key.
#[derive(Clone, Copy)]
struct Cand {
    key: Key,
    len: u64,
    src: usize,
    stream: usize,
    /// Where the line it is a part of begins.
    line: u64,
}

/// A key as a heap holds it, with what it is the key of. The order is the kernel's ([`merge_lt`]).
#[derive(Clone, Copy)]
struct Ranked<T>(Key, T);

impl<T> PartialEq for Ranked<T> {
    fn eq(&self, o: &Self) -> bool {
        self.0 == o.0
    }
}
impl<T> Eq for Ranked<T> {}
impl<T> PartialOrd for Ranked<T> {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl<T> Ord for Ranked<T> {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        if merge_lt(&self.0, &o.0) {
            std::cmp::Ordering::Less
        } else if merge_lt(&o.0, &self.0) {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    }
}

/// The newest lines met so far: at most `n`, and at most [`execd_jobs::logs::TAIL_BYTES`] of text.
struct Newest {
    n: u64,
    held: BinaryHeap<Reverse<Ranked<Cand>>>,
    bytes: u64,
    /// The bytes, not `n`, dropped a line.
    cut: bool,
}

impl Newest {
    fn new(n: u64) -> Self {
        Self {
            n,
            held: BinaryHeap::new(),
            bytes: 0,
            cut: false,
        }
    }

    fn full(&self) -> bool {
        self.cut || self.held.len() as u64 >= self.n
    }

    fn oldest(&self) -> Key {
        self.held.peek().map_or(ZERO, |Reverse(r)| r.0)
    }

    fn hold(&mut self, c: Cand) {
        // Older than what the bytes already dropped: the tail has no hole.
        if self.cut && merge_lt(&c.key, &self.oldest()) {
            return;
        }
        self.bytes += c.len;
        self.held.push(Reverse(Ranked(c.key, c)));
        while !self.held.is_empty() && !tail_holds(self.held.len() as u64 - 1, self.bytes, self.n) {
            if let Some(Reverse(old)) = self.held.pop() {
                self.bytes -= old.1.len;
                self.cut |= (self.held.len() as u64) < self.n;
            }
        }
    }
}

/// One step of a tail's scan of a job: the lines of `[lo, c)`.
struct Window {
    lines: Vec<Cand>,
    /// Every line starting at or after this offset and below `c` is in `lines`; `None`: `lo` is inside a line,
    /// so a longer step is needed.
    from: Option<u64>,
    /// When the byte at `from` was read.
    at_from: u64,
    /// Each stream's offset after its last whole line; `None` where the step did not reach far enough to say.
    tops: [Option<u64>; 2],
    /// `lo` was the ring's first byte: there is nothing older.
    bottom: bool,
}

/// Scan `[lo, c)` of a job's output (and past `c` to the end of a line begun before it) for a tail. `end` is
/// where the job's output ended when the tail began.
#[allow(clippy::too_many_arguments)]
async fn window(
    src: &Src,
    w: &Want,
    index: usize,
    n: u64,
    depth: u64,
    c: u64,
    end: u64,
    sealed: bool,
) -> Option<Window> {
    let output = locked(&src.cell).output.clone();
    let born = src.born;
    let mut newest = Newest::new(n);
    let mut open: [Option<Open>; 2] = [None, None];
    let mut skip = [true; 2];
    let mut first = [0u64; 2];
    let mut has = [false; 2];
    let mut tops = [None; 2];
    let (mut lo, mut at, mut bottom, mut begun) = (0, 0, false, false);
    let mut at_from = Vec::new();
    loop {
        if w.query.is_some() {
            fault::point(At::LogsChunk, Who::Execd).await;
        }
        let out = output.clone().lock_owned().await;
        let base = out.ring.base;
        if !begun || at < base {
            // The first chunk, or the ring evicted under the scan: begin again at what is held.
            lo = c.saturating_sub(depth).max(base);
            at = lo;
            bottom = lo <= base;
            skip = [OUT, ERR].map(|s| !(lo == base && out.ring.line_start(s == ERR)));
            first = [lo; 2];
            has = [false; 2];
            open = [None, None];
            newest = Newest::new(n);
            begun = true;
        }
        let pending = open.iter().flatten().any(|o| o.line < c);
        if at >= end || (at >= c && !pending) {
            let times = &out.times;
            if sealed && at >= end {
                for (s, open) in open.iter_mut().enumerate() {
                    if let Some(o) = open.take() {
                        o.end(&mut |start, line, text, _| {
                            let key = line_key(times, born, start);
                            if line < c && w.keep(&src.job, src.run, s, key.time, &text) {
                                newest.hold(Cand {
                                    key,
                                    len: text.len() as u64,
                                    src: index,
                                    stream: s,
                                    line,
                                });
                            }
                        });
                    }
                }
            }
            for (s, top) in tops.iter_mut().enumerate() {
                *top = match &open[s] {
                    Some(o) => Some(o.start),
                    None if bottom || (has[s] && !skip[s]) => Some(end),
                    None if !has[s] && !out.ring.open_line(s == ERR) => Some(end),
                    None => None,
                };
            }
            let inside = (0..2).any(|s| w.stream[s] && has[s] && skip[s]);
            let from = if bottom {
                Some(lo)
            } else if inside {
                None
            } else {
                Some(
                    (0..2)
                        .filter(|&s| has[s])
                        .map(|s| first[s])
                        .max()
                        .unwrap_or(lo)
                        .min(c),
                )
            };
            at_from.push(from.map_or(0, |f| line_key(times, born, f).time));
            return Some(Window {
                lines: newest
                    .held
                    .into_iter()
                    .map(|Reverse(r)| r.1)
                    .filter(|l| from.is_some_and(|f| l.line >= f))
                    .collect(),
                from,
                at_from: at_from[0],
                tops,
                bottom,
            });
        }
        let max = usize_of(end - at).min(CHUNK);
        let (out, (from, data, ranges)) = output::read(out, at, max).await?;
        if data.is_empty() {
            return None;
        }
        let next = from + data.len() as u64;
        let times = &out.times;
        pieces(from, data, &ranges, |s, mut a, mut piece| {
            if !w.stream[s] {
                return;
            }
            has[s] |= a < c;
            if skip[s] {
                let Some(i) = memchr::memchr(b'\n', &piece) else {
                    return;
                };
                skip[s] = false;
                piece = piece.slice(i + 1..);
                a += i as u64 + 1;
                first[s] = a;
            }
            split_lines(&mut open[s], a, piece, &mut |start, line, text, _| {
                let key = line_key(times, born, start);
                if line < c && w.keep(&src.job, src.run, s, key.time, &text) {
                    newest.hold(Cand {
                        key,
                        len: text.len() as u64,
                        src: index,
                        stream: s,
                        line,
                    });
                }
            });
        });
        at = next;
        drop(out);
        // The scan never holds the runtime's thread for more than a chunk.
        tokio::task::yield_now().await;
    }
}

/// Whether a tail's scan has read any run below its end: its answer then differs from asking nothing.
fn scanned_any(at: &[(u64, u64, [Option<u64>; 2])], ends: &[(u64, bool)]) -> bool {
    at.iter().zip(ends).any(|(a, e)| a.0 < e.0)
}

/// Where to read stream `s` from so that the `n` lines before `anchor` are held when it gets there.
async fn step_back(
    src: &Src,
    index: usize,
    s: usize,
    anchor: u64,
    n: u64,
    end: u64,
    sealed: bool,
) -> u64 {
    let all = Want {
        names: Vec::new(),
        run: None,
        stream: [s == OUT, s == ERR],
        query: None,
        context: 0,
    };
    let (mut c, mut depth, mut start, mut found) = (anchor, SCAN, anchor, 0);
    while found < n && c > 0 {
        let Some(win) = window(src, &all, index, n - found, depth, c, end, sealed).await else {
            break;
        };
        depth = depth.saturating_mul(2);
        let Some(from) = win.from else { continue };
        for l in win.lines.iter().filter(|l| l.key.pos < c) {
            found += 1;
            start = start.min(l.key.pos);
        }
        c = from.min(c);
        if win.bottom {
            break;
        }
    }
    start
}

/// The key of the line starting at `pos` of the run born at `born`.
fn line_key(times: &Times, born: u64, pos: u64) -> Key {
    Key {
        time: item_time(times.time_at(pos).unwrap_or(born), born),
        job: born,
        pos,
        rank: LINE,
    }
}

/// A query in progress.
struct Reader {
    ctx: Arc<Ctx>,
    /// `Some`: this scope's jobs; `None`: every scope's (`all_scopes`, granted).
    scope: Option<String>,
    /// Every entry says its job's mark: the library's read, never the op's.
    marks: bool,
    want: Want,
    /// [`query_hash`] of this read, as its cursors carry it.
    query: u64,
    limit: Option<u64>,
    sent: u64,
    /// The newest lines asked for, until they are found.
    tail: Option<u64>,
    /// A tail's entries are still being written: no cursor frame until they all are.
    tailing: bool,
    /// Where a tail cut by its byte cap begins.
    before: Option<String>,
    srcs: Vec<Src>,
    /// Each job's next entry.
    heap: BinaryHeap<Reverse<Ranked<usize>>>,
    cin: Given,
    /// Every entry at or before this key was given (but for the runs the cursor names).
    mark: Key,
    /// The greatest stamp among the runs found.
    seen: u64,
    /// The runs found, those with nothing left to give among them.
    known: HashSet<u64>,
    /// Something was written since the last cursor frame.
    dirty: bool,
    /// When this answer began, how long a search may read, and whether it has given an entry since.
    since: Instant,
    budget: std::time::Duration,
    moved: bool,
    /// A search's turn, while it reads.
    turn: Option<search::Turn>,
    /// The text of the last time written.
    tbuf: (u64, String),
}

enum Round {
    /// A batch is full: send it and ask again.
    Full,
    /// Everything read so far is delivered.
    Drained,
    /// The limit was reached.
    Limit,
    /// The search's time budget ran out.
    Budget,
}

impl Reader {
    fn new(
        ctx: Arc<Ctx>,
        scope: Option<String>,
        want: Want,
        limit: Option<u64>,
        tail: Option<u64>,
        cin: Given,
    ) -> Self {
        Self {
            query: query_hash(scope.as_deref(), &want),
            ctx,
            scope,
            marks: false,
            want,
            limit,
            sent: 0,
            tail,
            tailing: false,
            before: None,
            srcs: Vec::new(),
            heap: BinaryHeap::new(),
            mark: cin.mark.unwrap_or(ZERO),
            seen: cin.seen,
            cin,
            known: HashSet::new(),
            dirty: false,
            since: Instant::now(),
            budget: search::budget(),
            moved: false,
            turn: None,
            tbuf: (0, String::new()),
        }
    }

    /// Look for jobs of the query that the reader does not have yet, and queue every job's next entry. `Err`: a
    /// cursor past a job's end.
    fn discover(&mut self) -> Result<(), String> {
        let cells = match &self.scope {
            Some(s) if !cfg!(feature = "mut_logs_ignores_scope") => {
                locked(&self.ctx.jobs.map).in_scope(s, Pick::All)
            }
            _ => locked(&self.ctx.jobs.map).all(),
        };
        let was = self.cin.mark.unwrap_or(ZERO);
        for ((scope, id), cell) in cells {
            let mut j = locked(&cell);
            if j.removed || self.known.contains(&j.born) {
                continue;
            }
            let name = match &j.name {
                Some(n) => n.clone(),
                None if !cfg!(feature = "mut_logs_hides_unnamed") => id,
                None => continue,
            };
            if (!self.want.names.is_empty() && !self.want.names.contains(&name))
                || self.want.run.is_some_and(|r| r != j.run)
            {
                continue;
            }
            j.stamp_end();
            let born = j.born;
            let mut src = Src::new(cell.clone(), born, scope, name.clone(), j.run);
            src.mark = self.marks.then(|| j.mark.clone());
            src.tail = line_tail(
                src.mark.as_deref(),
                self.scope.is_none().then_some(src.scope.as_str()),
            );
            self.known.insert(born);
            self.seen = self.seen.max(born);
            match self.cin.open.get(&born) {
                Some(e) if e.len() >= 3 => {
                    src.started = true;
                    src.gave = true;
                    src.below = [e[1], e[2]];
                    src.frag = src.below;
                    let flags = e.get(3).copied().unwrap_or(0);
                    src.skip = [CUT_OUT, CUT_ERR].map(|bit| flags & bit != 0);
                    src.exited = flags & EXIT_GIVEN != 0;
                    src.ctx.cut = [SHORT_OUT, SHORT_ERR].map(|bit| flags & bit != 0);
                    src.ctx.owed = OWED.map(|at| (flags >> at & 0xff).min(self.want.context));
                    src.ctx.quiet = [4, 5].map(|i| e.get(i).copied().unwrap_or(0));
                    for s in 0..2 {
                        if self.want.stream[s] && src.below[s] > j.out_end {
                            return Err(format!(
                                "the cursor is past the end of job {name} run {}: it is not a position of this job",
                                j.run
                            ));
                        }
                    }
                }
                Some(_) => {}
                // Not named and not new: what is at or before the mark was given.
                None if by_mark(born, self.cin.seen, !j.times_lost) => {
                    if j.k.ended() && given(&exit_key(born, j.end_ns), &was) {
                        continue;
                    }
                    src.started = given(&src.bound, &was);
                    src.gave = src.started;
                    src.after = Some(was);
                    let past = Key {
                        rank: was.rank.saturating_add(1),
                        ..was
                    };
                    src.bound = mark_advance(src.bound, past);
                }
                None => {}
            }
            src.at = (0..2)
                .filter(|&s| self.want.stream[s])
                .map(|s| src.below[s])
                .min()
                .unwrap_or(0);
            src.from = [OUT, ERR].map(|s| src.pos(&self.want, s));
            drop(j);
            self.srcs.push(src);
        }
        self.queue();
        Ok(())
    }

    fn queue(&mut self) {
        self.heap.clear();
        for (i, s) in self.srcs.iter_mut().enumerate() {
            s.dry = false;
            if let Some((k, _)) = s.next() {
                self.heap.push(Reverse(Ranked(k, i)));
            }
        }
    }

    /// Keep the runs that hold output within [`execd_jobs::logs::LOADED_MAX`] before `keep` is read: the ones
    /// whose next entry is furthest off let go of theirs.
    fn make_room(&mut self, keep: usize) {
        if self.srcs[keep].loaded() {
            return;
        }
        let mut loaded: Vec<(Ranked<usize>, usize)> = self
            .srcs
            .iter()
            .enumerate()
            .filter(|(i, s)| *i != keep && s.loaded())
            .map(|(i, s)| (Ranked(s.next().map_or(s.bound, |n| n.0), i), i))
            .collect();
        if !over_budget(loaded.len()) {
            return;
        }
        loaded.sort_by_key(|&(r, _)| r);
        while over_budget(loaded.len()) {
            let Some((_, i)) = loaded.pop() else { break };
            self.srcs[i].release(&self.want);
        }
    }

    fn event(
        &mut self,
        out: &mut Vec<u8>,
        i: usize,
        r#type: &'static str,
        key: Key,
        fin: Option<Fin>,
        bytes: Option<u64>,
    ) {
        let src = &self.srcs[i];
        let f = EventFrame {
            r#type,
            t: times::rfc3339(key.time),
            job: &src.job,
            run: src.run,
            code: fin.map(|f| f.code.unwrap_or(-1)),
            signal: fin.and_then(|f| f.signal),
            bytes,
            mark: src.mark.as_deref(),
            scope: self.scope.is_none().then_some(src.scope.as_str()),
        };
        let _ = serde_json::to_writer(&mut *out, &f);
        out.push(b'\n');
    }

    /// Write the jobs' entries into `out` in order, until it is a batch, the jobs are drained, or the limit.
    async fn round(&mut self, out: &mut Vec<u8>) -> Round {
        while let Some(Reverse(Ranked(queued, i))) = self.heap.pop() {
            let Some((key, step)) = self.srcs[i].next() else {
                continue;
            };
            if merge_lt(&queued, &key) {
                self.heap.push(Reverse(Ranked(key, i)));
                continue;
            }
            match step {
                Step::Load => {
                    self.make_room(i);
                    if !self.srcs[i].fill(&self.want).await {
                        self.srcs[i].dry = true;
                    }
                    // A read that matches nothing writes nothing, so nothing else lets other tasks run.
                    tokio::task::yield_now().await;
                }
                Step::Started => {
                    self.srcs[i].started = true;
                    self.event(out, i, "started", key, None, None);
                }
                Step::Gap => {
                    let bytes = self.srcs[i].gaps.pop_front().map(|g| g.1);
                    self.event(out, i, "gap", key, None, bytes);
                }
                Step::Exited => {
                    let fin = self.srcs[i].fin;
                    self.srcs[i].exited = true;
                    self.event(out, i, "exited", key, fin, None);
                }
                Step::Line(stream) => {
                    let src = &mut self.srcs[i];
                    if let Some(l) = src.ready[stream].pop_front() {
                        // Lines of one read share its time: the text is made once for a run of them.
                        if self.tbuf.0 != l.ns || self.tbuf.1.is_empty() {
                            self.tbuf = (l.ns, times::rfc3339(l.ns));
                        }
                        write_line(out, &self.tbuf.1, &src.head[l.stream], &l, Some(&src.tail));
                        self.sent += 1;
                    }
                }
            }
            if !matches!(step, Step::Load) {
                self.srcs[i].gave = true;
                self.mark = mark_advance(self.mark, key);
                self.dirty = true;
                self.moved = true;
            }
            if let Some((k, _)) = self.srcs[i].next() {
                self.heap.push(Reverse(Ranked(k, i)));
            }
            if matches!(step, Step::Load) && !self.tailing && self.may_stop() {
                return Round::Budget;
            }
            if self.limit.is_some_and(|n| self.sent >= n) {
                return Round::Limit;
            }
            if out.len() >= BATCH {
                return Round::Full;
            }
        }
        Round::Drained
    }

    fn spent(&self) -> bool {
        self.want.query.is_some() && self.since.elapsed() >= self.budget
    }

    /// Whether this answer of a search ends here ([`search_stops`]).
    fn may_stop(&self) -> bool {
        if !self.spent() {
            return false;
        }
        let w = &self.want;
        let progressed = self.moved
            || self
                .srcs
                .iter()
                .any(|s| [OUT, ERR].into_iter().any(|i| s.pos(w, i) > s.from[i]));
        let rescanning = self
            .srcs
            .iter()
            .any(|s| s.after.is_some() && s.fin.is_none() && !s.dry && s.at > 0 && !s.fresh);
        // Finished runs read part of the way: the ones a cursor names only up to its cap. With context they are
        // named whatever their number ([`Reader::cursor`]).
        let unsaved = self
            .srcs
            .iter()
            .filter(|s| {
                w.context == 0
                    && !s.gone
                    && s.gave
                    && (s.at > 0 || s.below != [0; 2])
                    && s.next().is_some()
                    && s.gap_from.is_none()
                    && s.open.iter().all(Option::is_none)
                    && locked(&s.cell).k.ended()
            })
            .count() as u64;
        search_stops(true, progressed, unsaved, rescanning)
    }

    /// Take the turn a search reads in, if this is one and it has none. `false`: it was not to be had.
    async fn take_turn(&mut self) -> bool {
        if self.want.query.is_none() || self.turn.is_some() {
            return true;
        }
        self.turn = search::turn().await;
        // Waiting is not reading: the budget is of the time this search had the turn.
        self.since = Instant::now();
        self.turn.is_some()
    }

    /// Send a batch. A search whose client takes nothing for as long as its budget lets go of the turn.
    async fn give(&mut self, sink: &mut Sink, batch: Bytes) -> Result<(), Cut> {
        let mut put = std::pin::pin!(sink.put(batch));
        if self.turn.is_some() {
            if let Ok(sent) = tokio::time::timeout(self.budget, &mut put).await {
                return sent;
            }
            self.turn = None;
        }
        put.await
    }

    /// The next answer of a follow begins: its budget, and the progress it is measured from.
    fn checkpoint(&mut self) {
        self.since = Instant::now();
        self.moved = false;
        let w = &self.want;
        for s in &mut self.srcs {
            s.from = [OUT, ERR].map(|i| s.pos(w, i));
        }
    }

    /// Find where the newest `n` lines begin, and set every job to read on from there. Nothing is written here.
    async fn find_tail(&mut self, n: u64) {
        // Each job's end as it is now: a job that keeps writing cannot keep a tail reading.
        let mut ends = Vec::with_capacity(self.srcs.len());
        let mut unread: BinaryHeap<Ranked<usize>> = BinaryHeap::new();
        for (i, src) in self.srcs.iter_mut().enumerate() {
            let j = locked(&src.cell);
            let (base, end, sealed) = (j.out_base, j.out_end, j.k.ended());
            src.until = end;
            ends.push((end, sealed));
            let bound = Key {
                time: if sealed {
                    item_time(j.last_ns, src.born)
                } else {
                    u64::MAX
                },
                job: src.born,
                pos: end,
                rank: LINE,
            };
            if end > base || !sealed {
                unread.push(Ranked(bound, i));
            }
        }
        let mut newest = Newest::new(n);
        // Per job: how far down it was scanned, the next step's depth, and each stream's last whole line.
        let mut at: Vec<(u64, u64, [Option<u64>; 2])> = ends
            .iter()
            .map(|&(end, _)| (end, SCAN, [None; 2]))
            .collect();
        let mut failed = vec![false; self.srcs.len()];
        // Where a search out of time stopped: every line at or after it was read, none before it.
        let mut stopped = None;
        while let Some(Ranked(bound, i)) = unread.pop() {
            if !tail_reads(newest.full(), newest.oldest(), bound) {
                break;
            }
            let (end, sealed) = ends[i];
            let (c, depth, tops) = at[i];
            let Some(win) = window(&self.srcs[i], &self.want, i, n, depth, c, end, sealed).await
            else {
                crate::log_warn!("logs: cannot read the output of job {}", self.srcs[i].job);
                failed[i] = true;
                continue;
            };
            let tops = [OUT, ERR].map(|s| tops[s].or(if c == end { win.tops[s] } else { None }));
            let resolved = c < end || (0..2).all(|s| !self.want.stream[s] || win.tops[s].is_some());
            // Until each stream's last whole line is found the step is made again, longer, from the end.
            let (next, bound) = match win.from {
                Some(from) if resolved => {
                    for line in win.lines {
                        newest.hold(line);
                    }
                    (
                        from,
                        Key {
                            time: win.at_from,
                            job: bound.job,
                            pos: from,
                            rank: STARTED,
                        },
                    )
                }
                _ => (c, bound),
            };
            at[i] = (next, depth.saturating_mul(2), tops);
            if !(win.bottom && resolved) {
                unread.push(Ranked(bound, i));
            }
            // A run whose end is not known sorts last until it has been scanned once.
            if let Some(&Ranked(b, _)) = unread.peek()
                && self.spent()
                && b.time != u64::MAX
                && tail_reads(newest.full(), newest.oldest(), b)
                && search_stops(true, scanned_any(&at, &ends), 0, false)
            {
                stopped = Some(b);
                break;
            }
        }
        if let Some(f) = stopped {
            while newest.held.peek().is_some_and(|r| merge_lt(&r.0.0, &f)) {
                newest.held.pop();
            }
        }
        let mark = match stopped {
            _ if newest.cut => Some(tail_start(newest.oldest())),
            Some(f) => Some(f),
            None => None,
        };
        if let Some(m) = mark {
            self.before = Some(encode(self.query, m, self.seen, Vec::new()));
        }
        if stopped.is_none() && !newest.full() {
            // Fewer than asked: the tail is everything.
            self.queue();
            return;
        }
        let mark = mark.unwrap_or_else(|| tail_start(newest.oldest()));
        self.mark = mark;
        let mut first: Vec<[Option<u64>; 2]> = vec![[None; 2]; self.srcs.len()];
        for Reverse(Ranked(_, c)) in &newest.held {
            let p = &mut first[c.src][c.stream];
            *p = Some(p.map_or(c.key.pos, |p| p.min(c.key.pos)));
        }
        for (i, src) in self.srcs.iter_mut().enumerate() {
            let (end, sealed) = ends[i];
            src.below = [OUT, ERR].map(|s| first[i][s].or(at[i].2[s]).unwrap_or(end));
            let n = self.want.context;
            for s in [OUT, ERR] {
                // The lines before the oldest match, and before whatever a running job writes next.
                if n > 0 && self.want.stream[s] && (first[i][s].is_some() || !sealed) {
                    let anchor = src.below[s];
                    src.ctx.quiet[s] = anchor;
                    src.below[s] = step_back(src, i, s, anchor, n, end, sealed).await;
                }
            }
            src.at = (0..2)
                .filter(|&s| self.want.stream[s])
                .map(|s| src.below[s])
                .min()
                .unwrap_or(end);
            src.started = given(&started_key(src.born), &mark);
            src.gave = src.started;
            let end_ns = locked(&src.cell).end_ns;
            src.exited = sealed && given(&exit_key(src.born, end_ns), &mark);
            src.bound = mark_advance(
                started_key(src.born),
                Key {
                    rank: mark.rank.saturating_add(1),
                    ..mark
                },
            );
            // Left out of the cursor as given, unless it cannot be resumed by time.
            src.gone |= src.exited && !locked(&src.cell).times_lost;
            // Bytes its ring evicted are a gap among the tail's entries when the oldest it holds is past the mark.
            let (output, base) = {
                let j = locked(&src.cell);
                (j.output.clone(), j.out_base)
            };
            let lost_in_span = base > 0 && {
                let read = output.lock().await.times.time_at(base);
                let key = Key {
                    time: item_time(read.unwrap_or(src.born), src.born),
                    job: src.born,
                    pos: base,
                    rank: GAP,
                };
                !given(&key, &mark)
            };
            // Such a run, and one whose scan could not be read, is read from the start, the mark saying what of
            // it is not asked for.
            if failed[i] || lost_in_span {
                (src.below, src.at, src.after, src.gone) = ([0; 2], 0, Some(mark), false);
                src.exited = false;
            }
        }
        self.queue();
    }

    /// The end of a tail's one batch: from here it reads as any other.
    fn tail_done(&mut self) {
        self.tailing = false;
        for s in &mut self.srcs {
            s.until = u64::MAX;
        }
    }

    /// The cursor after what was written: the mark, and the runs that differ from it.
    fn cursor(&mut self) -> String {
        let mut open = Vec::new();
        let mut hints = 0u64;
        for s in &self.srcs {
            let (sealed, timed) = {
                let j = locked(&s.cell);
                if j.removed || s.gone {
                    continue;
                }
                // An open line or an untold gap is an entry to come that `next` may not show.
                // With context, a finished run read part of the way is named: what is owed or held of it is in
                // its offsets, which the mark does not say.
                let unread = s.at == 0 && s.below == [0; 2];
                let sealed = j.k.ended()
                    && s.gap_from.is_none()
                    && s.open.iter().all(Option::is_none)
                    && (self.want.context == 0 || unread || s.next().is_none())
                    && (s.fin.is_some() || s.ctx.is_clean());
                (sealed, !j.times_lost)
            };
            // A run the mark still answers for and nothing was read of has no offsets of its own.
            if s.after.is_some() && s.at == 0 {
                continue;
            }
            let next = s.next().map(|n| n.0);
            let partial = s.gave && (s.at > 0 || s.below != [0; 2]);
            if !cursor_lists(sealed, timed, next, self.mark, partial, hints) {
                continue;
            }
            hints += u64::from(may_omit(sealed, timed, next, self.mark));
            let mut e = vec![s.born];
            if s.started {
                e.push(s.pos(&self.want, OUT));
                e.push(s.pos(&self.want, ERR));
                let flags = [
                    (s.cut(&self.want, OUT), CUT_OUT),
                    (s.cut(&self.want, ERR), CUT_ERR),
                    (s.exited, EXIT_GIVEN),
                    (
                        s.ctx.cut[OUT] || s.ready[OUT].iter().any(|l| l.cut),
                        SHORT_OUT,
                    ),
                    (
                        s.ctx.cut[ERR] || s.ready[ERR].iter().any(|l| l.cut),
                        SHORT_ERR,
                    ),
                ]
                .iter()
                .fold(0, |f, &(set, bit)| if set { f | bit } else { f });
                let flags = flags | s.owed_at(OUT) << OWED[OUT] | s.owed_at(ERR) << OWED[ERR];
                let quiet = [OUT, ERR].map(|i| s.ctx.quiet[i]);
                let quieted = [OUT, ERR]
                    .into_iter()
                    .any(|i| quiet[i] > s.pos(&self.want, i));
                if flags != 0 || quieted {
                    e.push(flags);
                }
                if quieted {
                    e.extend(quiet);
                }
            }
            open.push(e);
        }
        encode(self.query, self.mark, self.seen, open)
    }

    /// End a batch: the cursor frame that names what it gave, and whether the answer ends here with more to give.
    fn cursor_frame(&mut self, out: &mut Vec<u8>, always: bool, end: AnswerEnd) {
        if !self.dirty && !always {
            return;
        }
        self.dirty = false;
        let c = self.cursor();
        let mut frame = json!({ "cursor": c });
        let before = self.before.take();
        if answer_more(end) || before.is_some() {
            frame["more"] = json!(true);
        }
        if let Some(before) = before {
            frame["before"] = json!(before);
        }
        let _ = serde_json::to_writer(&mut *out, &frame);
        out.push(b'\n');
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
    if job.match_.is_some() || job.where_.is_some() {
        return http::error_response(400, "`match` and `where` are gone: send `query`");
    }
    let follow = job.follow;
    let query = crate::LogsQuery {
        scope: (!job.all_scopes).then_some(job.scope),
        names: job.names,
        run: job.run,
        stream: job.stream,
        query: job.query,
        context: job.context,
        follow,
        cursor: job.cursor,
        limit: job.limit,
        tail: job.tail,
    };
    let reader = match open(ctx, query, false) {
        Ok(r) => r,
        Err(e) if e.code.is_some() => return Refused::CursorQuery.resp(),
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
    let reader = open(ctx, query, true)?;
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let sink = Sink::new(tx, ctx.opts.heartbeat, None);
    tokio::spawn(drive(reader, follow, None, sink));
    Ok(rx)
}

/// The query's reader, its cursor checked against the jobs it names. The one place `logs` is parsed.
fn open(ctx: &Arc<Ctx>, q: crate::LogsQuery, marks: bool) -> Result<Reader, crate::LogsError> {
    let bad = |status, message: &str| crate::LogsError {
        status,
        code: None,
        message: message.to_string(),
    };
    let stream = match q.stream.as_deref() {
        None | Some("" | "both") => [true, true],
        Some("stdout") => [true, false],
        Some("stderr") => [false, true],
        Some(_) => return Err(bad(400, "stream is stdout, stderr or both")),
    };
    let cin = match q.cursor.as_deref().filter(|c| !c.is_empty()) {
        None => Given::default(),
        Some(c) => {
            decode_cursor(c).ok_or_else(|| bad(400, "cursor is not one this endpoint gave"))?
        }
    };
    let query = search::parse(q.query.as_deref()).map_err(|why| bad(400, &why))?;
    let context = q.context.unwrap_or(0);
    if context > search::CONTEXT_MAX {
        return Err(bad(
            400,
            &format!("context is 0 to {}", search::CONTEXT_MAX),
        ));
    }
    if let Some(n) = q.tail {
        if !(1..=TAIL_MAX).contains(&n) {
            return Err(bad(400, &format!("tail is 1 to {TAIL_MAX}")));
        }
        if q.cursor.as_deref().is_some_and(|c| !c.is_empty()) {
            return Err(bad(400, "tail does not take a cursor: it gives one"));
        }
        if q.limit.is_some_and(|l| l > 0) {
            return Err(bad(400, "tail does not take a limit"));
        }
    }
    let want = Want {
        names: q.names,
        run: q.run,
        stream,
        query,
        context,
    };
    let limit = q.limit.filter(|&n| n > 0);
    if q.cursor.as_deref().is_some_and(|c| !c.is_empty())
        && cin.query != query_hash(q.scope.as_deref(), &want)
    {
        let refused = Refused::CursorQuery;
        return Err(crate::LogsError {
            status: refused.status(),
            code: Some(refused.code()),
            message: refused.sentence(),
        });
    }
    let mut reader = Reader::new(ctx.clone(), q.scope, want, limit, q.tail, cin);
    reader.marks = marks;
    reader.discover().map_err(|why| bad(409, &why))?;
    Ok(reader)
}

/// Run the query until it ends or its caller leaves: a search whose caller is gone stops where it is, its turn
/// let go of, whether or not it had anything to write.
async fn drive(mut r: Reader, follow: bool, hold: Option<Weak<Hold>>, mut sink: Sink) {
    let caller = sink.caller();
    tokio::select! {
        biased;
        () = caller.closed(), if !cfg!(feature = "mut_logs_search_outlives_caller") => {}
        _ = run(&mut r, follow, hold, &mut sink) => {}
    }
}

/// The frame a search that got no turn ends with.
async fn busy(sink: &mut Sink) -> Result<(), Cut> {
    let frame = json!({ "error": "another search is running: try again", "code": search::BUSY });
    sink.put_final(frame::json(&frame)).await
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
    // A follow of a search says when it first catches up, so a long poll knows its cursor is past the backlog.
    let mut behind = follow && r.want.query.is_some();
    let mut written = 0;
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
        if !r.take_turn().await {
            return busy(sink).await;
        }
        if let Some(n) = r.tail.take() {
            r.tailing = true;
            r.find_tail(n).await;
        }
        loop {
            if !r.take_turn().await {
                return busy(sink).await;
            }
            match r.round(&mut out).await {
                Round::Full => {
                    // A tail's one cursor frame ends it.
                    if !r.tailing {
                        r.cursor_frame(&mut out, false, AnswerEnd::Drained);
                    }
                    written += out.len();
                    if r.tailing
                        && !follow
                        && r.want.context > 0
                        && written >= search::TAIL_ANSWER_BYTES
                    {
                        r.tail_done();
                        r.cursor_frame(&mut out, true, AnswerEnd::Bytes);
                        r.turn = None;
                        sink.put_final(take(&mut out)).await?;
                        return Ok(());
                    }
                    r.give(sink, take(&mut out)).await?;
                }
                Round::Drained => break,
                Round::Budget => {
                    r.cursor_frame(&mut out, true, AnswerEnd::Budget);
                    // Others waiting go before it reads on.
                    r.turn = None;
                    if !follow {
                        sink.put_final(take(&mut out)).await?;
                        return Ok(());
                    }
                    sink.put(take(&mut out)).await?;
                    r.checkpoint();
                }
                Round::Limit => {
                    r.cursor_frame(&mut out, true, AnswerEnd::Limit);
                    r.turn = None;
                    sink.put_final(take(&mut out)).await?;
                    return Ok(());
                }
            }
        }
        // Everything is read: nothing from here on needs the turn.
        r.turn = None;
        if r.tailing {
            r.tail_done();
            r.cursor_frame(&mut out, true, AnswerEnd::Drained);
            if follow {
                sink.put(take(&mut out)).await?;
                // Then on from there, as any read: what was written during the tail is next.
                continue;
            }
            sink.put_final(take(&mut out)).await?;
            return Ok(());
        }
        r.cursor_frame(&mut out, !follow || behind, AnswerEnd::Drained);
        behind = false;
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
        r.checkpoint();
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
            r#type: &'a str,
            t: &'a str,
            job: &'a str,
            run: u64,
            stream: &'a str,
            offset: u64,
            line: &'a str,
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            partial: bool,
            #[serde(skip_serializing_if = "Option::is_none")]
            mark: Option<&'a str>,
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
            for (partial, mark, scope) in [
                (false, None, None),
                (true, Some("m\"k"), Some("sc\"ope")),
                (false, Some("m"), None),
                (false, None, Some("s")),
            ] {
                for (name, run, st, offset) in
                    [("web", 1, ERR, 0u64), ("a\"b\\c", 7, OUT, u64::MAX)]
                {
                    let l = Ln {
                        stream: st,
                        start: offset,
                        ns: 0,
                        partial,
                        matched: false,
                        cut: false,
                        owed: 0,
                        text: Bytes::copy_from_slice(text),
                    };
                    let t = times::rfc3339(1_700_000_000_123_456_789);
                    let mut got = Vec::new();
                    let tail = line_tail(mark, scope);
                    write_line(
                        &mut got,
                        &t,
                        &line_head(name, run, STREAMS[st]),
                        &l,
                        Some(&tail),
                    );
                    let lossy = String::from_utf8_lossy(text);
                    let mut want = serde_json::to_vec(&Frame {
                        r#type: "line",
                        t: &t,
                        job: name,
                        run,
                        stream: STREAMS[st],
                        offset,
                        line: &lossy,
                        partial,
                        mark,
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
            born: 0,
            end_ns: 0,
            last_ns: 0,
            times_lost: false,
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
        let cell = locked(&ctx.jobs.map).all().remove(0).1;
        let born = locked(&cell).born;
        let want = Want {
            names: Vec::new(),
            run: None,
            stream: [true, true],
            query: None,
            context: 0,
        };
        let cin = Given {
            query: query_hash(Some("s"), &want),
            mark: Some(ZERO),
            seen: born,
            open: HashMap::from([(born, vec![born, 1000, 1000])]),
        };
        let mut r = Reader::new(ctx.clone(), Some("s".into()), want, None, None, cin);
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

    // ---- the reader against a plain model of what was written ----

    /// A job of the model: its cell, and every line written, `(time, offset, stderr, text)`.
    struct Modelled {
        cell: JobCell,
        born: u64,
        lines: Vec<(u64, u64, bool, String)>,
        /// Each stream's unterminated line: its time, each byte's offset, its text.
        open: [Option<(u64, Vec<u64>, String)>; 2],
        ended: bool,
    }

    /// Times stand still, move, or go back, as a clock may.
    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.0 >> 33) % n
        }
    }

    fn start(ctx: &Arc<Ctx>, i: u64, born: u64, dir: &std::path::Path) -> Modelled {
        let mut job = named_job(&format!("m{i}"));
        job.name = Some(format!("j{i}"));
        let ring = Ring::new(
            64 << 20,
            dir.join(format!("j{i}")),
            crate::ring::Layout::PerChunk,
        );
        job.output = Output::new(ring).shared();
        (job.out_base, job.out_end, job.born) = (0, 0, born);
        let cell: JobCell = Arc::new(Mutex::new(job));
        locked(&ctx.jobs.map).insert(("s".into(), format!("j{i}")), cell.clone());
        Modelled {
            cell,
            born,
            lines: Vec::new(),
            open: [None, None],
            ended: false,
        }
    }

    impl Modelled {
        /// What the tail of execd does with a read: its time, then its bytes.
        fn write(&mut self, text: &str, stderr: bool, ns: u64) {
            let mut j = locked(&self.cell);
            let shared = j.output.clone();
            let mut o = shared.try_lock().expect("unshared");
            let mut whole = Vec::new();
            let at = o.ring.end();
            o.times.record(at, ns);
            o.ring.push(text.as_bytes(), stderr);
            (j.out_base, j.out_end, j.last_ns) = (o.ring.base, o.end(), o.times.last());
            let s = usize::from(stderr);
            let mut off = at;
            for piece in text.split_inclusive('\n') {
                let t = item_time(o.times.time_at(off).unwrap(), self.born);
                let line = self.open[s].get_or_insert((t, Vec::new(), String::new()));
                let text = piece.trim_end_matches('\n');
                line.1.extend(off..off + text.len() as u64);
                line.2.push_str(text);
                while line.2.len() > PART_MAX {
                    let rest = line.2.split_off(PART_MAX);
                    let at = line.1.split_off(PART_MAX);
                    whole.push((
                        line.0,
                        std::mem::replace(&mut line.1, at),
                        std::mem::replace(&mut line.2, rest),
                    ));
                    line.0 = item_time(o.times.time_at(line.1[0]).unwrap(), self.born);
                }
                off += piece.len() as u64;
                if piece.ends_with('\n') {
                    whole.extend(self.open[s].take());
                }
            }
            drop((o, j));
            for (t, at, text) in whole {
                self.close(t, &at, stderr, text);
            }
        }

        /// A line, or the parts of a long one, each a line of the model.
        fn close(&mut self, t: u64, offsets: &[u64], stderr: bool, text: String) {
            let shared = locked(&self.cell).output.clone();
            let o = shared.try_lock().expect("unshared");
            let n = text.len().div_ceil(PART_MAX).max(1);
            for i in 0..n {
                let at = offsets[i * PART_MAX];
                let part = &text[i * PART_MAX..text.len().min((i + 1) * PART_MAX)];
                let t = if i == 0 {
                    t
                } else {
                    item_time(o.times.time_at(at).unwrap(), self.born)
                };
                self.lines.push((t, at, stderr, part.to_string()));
            }
        }

        fn end(&mut self, ns: u64) {
            for s in 0..2 {
                if let Some((t, at, text)) = self.open[s].take() {
                    self.close(t, &at, s == ERR, text);
                }
            }
            let mut j = locked(&self.cell);
            j.k.phase = kernel::Phase::Ended {
                pgid: 7,
                code: 1,
                signal: None,
                at: 0,
                shell_told: true,
            };
            j.end_ns = ns.max(j.last_ns).max(j.born);
            self.ended = true;
        }
    }

    /// One read: its entry frames and its cursor.
    async fn read_once(
        ctx: &Arc<Ctx>,
        cursor: Option<String>,
        limit: Option<u64>,
        tail: Option<u64>,
    ) -> (Vec<Value>, String) {
        let query = crate::LogsQuery {
            scope: Some("s".into()),
            cursor,
            limit,
            tail,
            ..Default::default()
        };
        let mut r = open(ctx, query, false).unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(64);
        let mut sink = Sink::new(tx, Duration::from_secs(60), None);
        let collect = tokio::spawn(async move {
            let mut got = Vec::new();
            while let Some(chunk) = rx.recv().await {
                got.extend_from_slice(&chunk);
            }
            got
        });
        let _ = run(&mut r, false, None, &mut sink).await;
        drop(sink);
        let got = collect.await.unwrap();
        let mut entries = Vec::new();
        let mut cursor = String::new();
        for line in got.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
            let f: Value = serde_json::from_slice(line).unwrap();
            match f.get("cursor").and_then(Value::as_str) {
                Some(c) => cursor = c.to_string(),
                None => entries.push(f),
            }
        }
        (entries, cursor)
    }

    fn name_of(e: &Value) -> usize {
        e["job"].as_str().unwrap()[1..].parse().unwrap()
    }

    /// P1, P2, P4, P9: jobs that write whole lines, halves of lines and lines of many chunks on both streams, at
    /// equal times and with the clock stepping back, start and end while a reader pages through them by cursor:
    /// every line once, each stream of a job in order, one `started` and one `exited` after the job's lines. A tail
    /// taken on the way holds exactly the newest lines by `(time, born, offset)`, and its cursor continues with
    /// no line twice.
    #[tokio::test]
    async fn p1_p4_a_paged_read_and_a_tail_match_what_was_written() {
        for seed in 0..60u64 {
            let ctx = ctx();
            let dir = tempfile::tempdir().unwrap();
            let mut rng = Rng(seed * 977 + 5);
            let mut clock = 1_000_000_000u64;
            let mut jobs: Vec<Modelled> = Vec::new();
            let mut cursor = None;
            let mut got: Vec<Value> = Vec::new();
            let mut born = 0;
            let mut n = 0u64;
            for _step in 0..60 {
                match rng.below(8) {
                    0 if jobs.len() < 5 => {
                        born += 1;
                        // A run born after another may still be born at an earlier clock.
                        jobs.push(start(
                            &ctx,
                            jobs.len() as u64,
                            1_000_000_000 + born,
                            dir.path(),
                        ));
                    }
                    1..=4 if !jobs.is_empty() => {
                        let j = rng.below(jobs.len() as u64) as usize;
                        if jobs[j].ended {
                            continue;
                        }
                        clock += [0, 0, 2_000_000, 5_000_000][rng.below(4) as usize];
                        let at = if rng.below(10) == 0 {
                            clock - 3_000_000
                        } else {
                            clock
                        };
                        let stderr = rng.below(3) == 0;
                        let mut text = String::new();
                        for _ in 0..=rng.below(4) {
                            n += 1;
                            let long = match rng.below(40) {
                                0 => 20_000,
                                1 => 90_000,
                                _ => 0,
                            };
                            text.push_str(&format!("{n}{}", "x".repeat(long)));
                            if rng.below(5) != 0 {
                                text.push('\n');
                            }
                        }
                        jobs[j].write(&text, stderr, at);
                    }
                    5 if !jobs.is_empty() => {
                        let j = rng.below(jobs.len() as u64) as usize;
                        if !jobs[j].ended && rng.below(3) == 0 {
                            jobs[j].end(clock);
                        }
                    }
                    6 => {
                        let limit = Some(1 + rng.below(6));
                        let (e, c) = read_once(&ctx, cursor.clone(), limit, None).await;
                        got.extend(e);
                        cursor = Some(c);
                    }
                    7 => check_tail(&ctx, &jobs, 1 + rng.below(12), seed).await,
                    _ => {}
                }
            }
            for j in &mut jobs {
                if !j.ended {
                    j.end(clock);
                }
            }
            check_tail(&ctx, &jobs, 1 + rng.below(12), seed).await;
            loop {
                let (e, c) = read_once(&ctx, cursor.clone(), Some(3), None).await;
                cursor = Some(c);
                if e.is_empty() {
                    break;
                }
                got.extend(e);
            }
            for (i, job) in jobs.iter().enumerate() {
                let mine: Vec<&Value> = got.iter().filter(|e| name_of(e) == i).collect();
                for stderr in [false, true] {
                    let mut want: Vec<_> = job.lines.iter().filter(|l| l.2 == stderr).collect();
                    want.sort_by_key(|l| l.1);
                    let want: Vec<(u64, &str)> = want.iter().map(|l| (l.1, l.3.as_str())).collect();
                    let had: Vec<(u64, &str)> = mine
                        .iter()
                        .filter(|e| e["type"] == "line" && (e["stream"] == "stderr") == stderr)
                        .map(|e| (e["offset"].as_u64().unwrap(), e["line"].as_str().unwrap()))
                        .collect();
                    let short =
                        |v: &[(u64, &str)]| v.iter().map(|l| (l.0, l.1.len())).collect::<Vec<_>>();
                    assert!(
                        had == want,
                        "seed {seed} job {i} stderr {stderr}: (offset, length) {:?} / {:?}",
                        short(&had),
                        short(&want),
                    );
                }
                let kinds: Vec<&str> = mine.iter().map(|e| e["type"].as_str().unwrap()).collect();
                assert_eq!(
                    kinds.iter().filter(|k| **k == "started").count(),
                    1,
                    "seed {seed}"
                );
                assert_eq!(
                    kinds.iter().filter(|k| **k == "exited").count(),
                    1,
                    "seed {seed}"
                );
                assert_eq!(
                    kinds.first(),
                    Some(&"started"),
                    "seed {seed} job {i}: {kinds:?}"
                );
                assert_eq!(
                    kinds.last(),
                    Some(&"exited"),
                    "seed {seed} job {i}: {kinds:?}"
                );
            }
        }
    }

    async fn check_tail(ctx: &Arc<Ctx>, jobs: &[Modelled], n: u64, seed: u64) {
        let (tail, cursor) = read_once(ctx, None, None, Some(n)).await;
        let mut all: Vec<_> = jobs
            .iter()
            .flat_map(|j| j.lines.iter().map(|l| ((l.0, j.born, l.1), l.3.as_str())))
            .collect();
        all.sort();
        let mut want: Vec<&str> = all[all.len().saturating_sub(n as usize)..]
            .iter()
            .map(|l| l.1)
            .collect();
        let mut had: Vec<&str> = tail
            .iter()
            .filter(|e| e["type"] == "line")
            .map(|e| e["line"].as_str().unwrap())
            .collect();
        want.sort_unstable();
        had.sort_unstable();
        let short = |v: &[&str]| {
            v.iter()
                .map(|l| l[..l.len().min(8)].to_string())
                .collect::<Vec<_>>()
        };
        assert!(
            had == want,
            "seed {seed} tail {n}: {:?} / {:?}",
            short(&had),
            short(&want)
        );
        let (next, _) = read_once(ctx, Some(cursor), None, None).await;
        assert!(next.is_empty(), "seed {seed} after tail {n}: {next:?}");
    }

    /// P1: a run whose time index was refused, restarted with earlier times than a cursor's mark: the cursor that
    /// left it out reads it from the start (repeated, never skipped), names it from then on, and the paging ends.
    #[tokio::test]
    async fn p1_a_run_with_lost_times_repeats_and_is_never_skipped() {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let mut old = start(&ctx, 0, 1_000, dir.path());
        for n in 0..5 {
            old.write(&format!("{n}\n"), false, 5_000_000_000);
        }
        old.end(5_000_000_000);
        // A cursor past the run's every entry, which names no run.
        let mut new = start(&ctx, 1, 2_000, dir.path());
        new.write("later\n", false, 9_000_000_000);
        let (first, cursor) = read_once(&ctx, None, None, None).await;
        assert_eq!(first.iter().filter(|e| e["type"] == "line").count(), 6);
        // What a restart leaves of it: no index, so its lines take its birth.
        {
            let mut j = locked(&old.cell);
            j.times_lost = true;
            j.output.try_lock().expect("unshared").times = Times::memory();
        }
        let mut got = Vec::new();
        let mut cursor = Some(cursor);
        for _ in 0..20 {
            let (e, c) = read_once(&ctx, cursor, Some(2), None).await;
            cursor = Some(c);
            if e.is_empty() {
                break;
            }
            got.extend(e);
        }
        let lines: Vec<&str> = got
            .iter()
            .filter(|e| e["type"] == "line")
            .map(|e| e["line"].as_str().unwrap())
            .collect();
        assert_eq!(lines, ["0", "1", "2", "3", "4"], "{got:?}");
        assert_eq!(got.iter().filter(|e| e["type"] == "exited").count(), 1);
        let (again, _) = read_once(&ctx, cursor, None, None).await;
        assert!(again.is_empty(), "it repeats once: {again:?}");
    }

    /// P11: 1,000 finished runs cost the cursor nothing, read to the end, part of the way or as a tail.
    #[tokio::test]
    async fn p11_a_thousand_finished_runs_leave_a_small_cursor() {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        for i in 0..1000u64 {
            let mut j = start(&ctx, i, 1_000_000_000 + i, dir.path());
            j.write("x\n", false, 2_000_000_000 + i * 2_000_000);
            j.end(2_000_000_000 + i * 2_000_000);
        }
        for (what, limit, tail) in [
            ("all", None, None),
            ("page", Some(100), None),
            ("tail", None, Some(10)),
        ] {
            let (entries, cursor) = read_once(&ctx, None, limit, tail).await;
            assert!(!entries.is_empty());
            println!(
                "p11 {what}: {} entries, cursor {} bytes",
                entries.len(),
                cursor.len()
            );
            assert!(
                // A page adds only the hints for runs read part of the way, at most `HINTS`.
                cursor.len() < 600,
                "{what}: {} bytes: {cursor}",
                cursor.len()
            );
        }
    }

    /// P3: a ring that laps a tail between its scan and its read loses nothing silently: the next read says the gap.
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
        let mut r = open(&ctx, query, false).unwrap();
        r.tail = None;
        r.tailing = true;
        r.find_tail(5).await;
        for _ in 0..4096 {
            locked(&cell).push(&[b'x'; 63], false);
            locked(&cell).push(b"\n", false);
        }
        let base = locked(&cell).out_base;
        assert!(base > 6, "the ring did not lap the scan: base {base}");
        let mut out = Vec::new();
        let _ = r.round(&mut out).await;
        r.tail_done();
        let cursor = r.cursor();
        let (next, _) = read_once(&ctx, Some(cursor), Some(1), None).await;
        let gap = next.iter().find(|v| v["type"] == "gap");
        // The evicted bytes and the fragment of the line cut at the edge: lines of 64 bytes after 6.
        assert_eq!(gap.expect("no gap")["bytes"], base + 6, "{next:?}");
    }

    /// Not a test of anything: what `tail=200` costs with 1, 10 and 100 full rings.
    /// `cargo test --release -p beyond-execd --lib tail_cost -- --ignored --nocapture`
    #[tokio::test]
    #[ignore = "a measurement"]
    async fn tail_cost() {
        for (jobs, running) in [(1u64, false), (10, false), (100, false), (100, true)] {
            let ctx = ctx();
            let dir = tempfile::tempdir().unwrap();
            let now = times::now_ns();
            for i in 0..jobs {
                let mut job = named_job(&format!("m{i}"));
                job.name = Some(format!("j{i}"));
                let ring = Ring::new(
                    8 << 20,
                    dir.path().join(format!("j{i}")),
                    crate::ring::Layout::PerChunk,
                );
                job.output = Output::new(ring).shared();
                (job.out_base, job.out_end) = (0, 0);
                let chunk = format!("{}\n", "x".repeat(99)).repeat(640);
                for c in 0..132u64 {
                    // Running jobs write in turns, ended ones one after another.
                    let ns = now + 2_000_000 * if running { c * jobs + i } else { i * 132 + c };
                    let end = job.output.try_lock().unwrap().ring.end();
                    job.output.try_lock().unwrap().times.record(end, ns);
                    job.push(chunk.as_bytes(), false);
                    job.last_ns = ns; // new
                }
                if !running {
                    job.k.phase = kernel::Phase::Ended {
                        pgid: 7,
                        code: 0,
                        signal: None,
                        at: now / 1_000_000_000 + 60,
                        shell_told: true,
                    };
                }
                locked(&ctx.jobs.map)
                    .insert(("s".into(), format!("j{i}")), Arc::new(Mutex::new(job)));
            }
            let mut took = Vec::new();
            for _ in 0..30 {
                let query = crate::LogsQuery {
                    scope: Some("s".into()),
                    tail: Some(200),
                    ..Default::default()
                };
                let start = std::time::Instant::now();
                let mut r = open(&ctx, query, false).unwrap();
                let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(64);
                let mut sink = Sink::new(tx, Duration::from_secs(60), None);
                let read = tokio::spawn(async move {
                    let mut n = 0;
                    while let Some(c) = rx.recv().await {
                        n += c.len();
                    }
                    n
                });
                let _ = run(&mut r, false, None, &mut sink).await;
                drop(sink);
                assert!(read.await.unwrap() > 200 * 100);
                took.push(start.elapsed().as_secs_f64() * 1000.0);
            }
            took.sort_by(f64::total_cmp);
            println!(
                "tail_cost jobs={jobs} running={running} p50={:.2}ms p95={:.2}ms",
                took[14], took[28]
            );
        }
    }
}
