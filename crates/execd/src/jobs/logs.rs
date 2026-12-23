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
//! **The cursor** is opaque: URL-safe base64 of
//! `{"v":4,"k":mark,"s":seen,"o":[[[born, run, stdout, stderr, cut], job, mark, scope]]}`.
//! It says "every entry up to `k` was given" ([`execd_jobs::logs::given`]); `o` names only the runs that differ:
//! those still writing, and those with an entry at or before the mark still to come
//! ([`execd_jobs::logs::may_omit`]). A run is known by the stamp it was born with; one born after `s` is new. So a
//! finished run that was read costs nothing, and the cursor is bounded by the runs still open
//! ([`execd_jobs::logs::cursor_lists`]); finished runs read part of the way are named too while the text stays under
//! [`execd_jobs::logs::CURSOR_CHARS`] (`lemma_cursor_bounded`). A resume of a named run goes through
//! [`execd_jobs::logs::cursor_resume`]: a byte in the ring is read; one the ring evicted is one `gap` entry whose
//! `bytes` is the distance from where the reader was to the first line it is given (the evicted bytes and the
//! fragment of the line that was cut at the ring's edge, [`execd_jobs::logs::gap_cuts`]); one past the job's end
//! is `409`.
//!
//! **Tail** (`tail: N`, never with a cursor or a `limit`): the reader scans the rings backwards from their ends,
//! the runs with the newest output first, until no unread line could be among the newest `N + 1`
//! ([`execd_jobs::logs::tail_reads`]), keeping keys and sizes only. Then it reads forward from the `N`th as any
//! resume does ([`execd_jobs::logs::tail_start`]): every entry from the oldest of those lines on. With no more
//! than `N` lines it is everything kept. Text past [`execd_jobs::logs::TAIL_BYTES`] is not given, and the frame
//! says `more`. Nothing is written until the scan is done, and one cursor frame ends the whole answer, so a
//! reader cut off before it has been given nothing.
//!
//! **Back.** An answer read with no cursor says `before`: where its oldest line is when older lines are kept
//! ([`execd_jobs::logs::older_page`]), else null. A read given `before` is a tail of what comes before that place
//! ([`execd_jobs::logs::page_ceil`]): pages share no entry and miss none, and the gap at the oldest end is in the
//! last. A line a run had not finished at the first answer is the cursor's alone: `before` carries where that
//! cursor reads such runs on ([`execd_jobs::logs::page_holds`]). A page ends with a `before` frame and no cursor: what comes next is the first answer's cursor.
//!
//! **A time range** (`since`, `until`; [`range`]) is the entries between two keys
//! ([`execd_jobs::logs::in_span`]), and `before` a second upper one. A run is read from where its time index says
//! the range can begin ([`execd_jobs::logs::index_from`]), and no further than its first entry past the end. A
//! cursor and a `before` carry the range as it was resolved when first asked, and that wins over a `since` or
//! `until` sent with them: they are not among the filters a cursor belongs to.
//!
//! **A run that is gone** (removed, or dropped by the retention) while its reader was not done with it is one
//! `gap` with no `bytes` ([`execd_jobs::logs::vanished_owes`]): a cursor names each run with its job for this. A
//! run a cursor leaves out ([`execd_jobs::logs::may_omit`]) and that is then removed is not announced.
//!
//! **A followed range** (`follow` with `until`) ends with a cursor frame saying `end` once `until` has passed
//! and everything before it was given, a line begun before it having ended.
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
    AnswerEnd, CURSOR_BYTES, Cursor, EXITED, GAP, INDEX_GAP_NS, Key, LINE, STARTED, answer_more,
    by_mark, cursor_lists, cursor_resume, gap_cuts, given, in_span, item_time, mark_advance,
    may_omit, merge_lt, older_page, over_budget, page_ceil, page_cuts, page_holds, page_reads,
    rewind_owes, search_stops, tail_holds, tail_reads, tail_start, time_ceil, time_floor,
    vanished_owes,
};
use serde::{Deserialize as De, Serialize};

use super::output::Output;
use super::*;
use crate::fault::{self, At, Who};
use crate::http::Hold;
use crate::refused::Refused;

#[path = "logs_range.rs"]
mod range;
use range::Range;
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
/// The lines of a page back when `tail` names none.
pub(crate) const PAGE: u64 = 100;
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
    /// The cursor's mark says an entry at its place was given.
    seen: bool,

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
    /// The run is gone and was not all given.
    Lost,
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
    /// The read's bounds ([`Span`]): an entry outside them is not this read's.
    span: Span,
    /// The read is `since` a time and nothing of the run is read: find where to begin first.
    seek: Option<u64>,
    /// A page back: its end. Past it only the context still owed to one of its matches is read.
    page: Option<Key>,
    /// A page back: where each stream's lines become the first answer's cursor's ([`page_holds`]).
    cut_at: [u64; 2],
    /// The first key among the lines still open: an entry to come that [`Src::next`] may not show.
    opened: Option<Key>,
    /// [`Src::after`] is where a tail begins, not what was given: a line one of its matches brings from before
    /// it has not been.
    by_tail: bool,
    /// The run went away with entries of it still to give.
    owes: bool,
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
    /// Gaps to tell: the key and the bytes lost, when that is known.
    gaps: VecDeque<(Key, Option<u64>)>,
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
            span: Span::default(),
            seek: None,
            page: None,
            owes: false,
            by_tail: false,
            opened: None,
            cut_at: [u64::MAX; 2],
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
            return self.owes.then_some((self.bound, Step::Lost));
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
                let next = self.late().unwrap_or(self.bound);
                let at = held.filter(|h| merge_lt(h, &next));
                Some((at.unwrap_or(next), Step::Load))
            }
            Some(f) if !self.exited => Some((exit_key(self.born, f.end_ns), Step::Exited)),
            _ => None,
        }
    }

    /// A line still open that began before the read's end: it is read on for, whatever came after it.
    fn late(&self) -> Option<Key> {
        let ceil = self.span.ending(self.page).ceil?;
        self.opened.filter(|k| merge_lt(k, &ceil))
    }

    /// No entry of the run still to be given sorts before this; `None` when there is none to give.
    fn pending(&self) -> Option<Key> {
        [self.next().map(|n| n.0), self.opened]
            .into_iter()
            .flatten()
            .min_by_key(|&k| Ranked(k, ()))
    }

    /// Whether a line is one this read is about: the one filter of the forward read and of a tail's scan.
    fn matches(&self, w: &Want, s: usize, start: u64, key: &Key, text: &[u8]) -> bool {
        self.span.ending(self.page).holds(key)
            && page_holds(start, self.cut_at[s])
            && w.keep(&self.job, self.run, s, key.time, text)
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
        if self.after.is_none_or(|m| !given(&key, &m)) && self.span.holds(&key) {
            self.gaps.push_back((key, Some(upto.saturating_sub(from))));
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
        if let Some(k) = self.pending() {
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
        self.opened = None;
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
        if let Some(since) = self.seek.take() {
            self.seek(w, since).await;
        }
        if w.query.is_some() {
            fault::point(At::LogsChunk, Who::Execd).await;
        }
        let out = {
            let j = locked(&self.cell);
            if j.removed {
                drop(j);
                self.lose();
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
                drop(j);
                self.lose();
                return false;
            }
            (j.out_base, j.out_end)
        };
        match cursor_resume(self.at, base, end) {
            Cursor::Next(_) => {}
            Cursor::Gap { next, .. } => self.evict(w, next, Self::line_starts(&out, next)),
            // A cursor past the end was refused at the open; the ring never shrinks, so this is a job that restarted
            // from nothing. Begin at what it has.
            Cursor::Ahead => self.rewind(base),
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

    /// The run is gone: what of it was not given never will be, and the reader is told.
    fn lose(&mut self) {
        if !self.gone {
            self.owes = vanished_owes(self.exited);
            self.gone = true;
        }
    }

    /// Read again from the ring's first byte, saying a gap of unknown size if bytes before it were dropped.
    fn rewind(&mut self, base: u64) {
        self.ready = [VecDeque::new(), VecDeque::new()];
        self.open = [None, None];
        self.skip = [false; 2];
        self.gap_from = None;
        self.below = [base; 2];
        self.at = base;
        if rewind_owes(base) {
            let key = Key {
                time: self.bound.time,
                job: self.born,
                pos: base,
                rank: GAP,
            };
            self.gaps.push_back((key, None));
        }
    }

    /// Set each stream to begin at the first line of it that can be `since` or later, scanning nothing before
    /// the index's answer but that line's own start.
    async fn seek(&mut self, w: &Want, since: u64) {
        // Every entry of a run born since then is inside.
        if self.born >= since {
            return;
        }
        let output = locked(&self.cell).output.clone();
        let (mut hi, mut done) = (0, [false; 2]);
        let mut from = [0u64; 2];
        let mut first = true;
        loop {
            let out = output.clone().lock_owned().await;
            let base = out.ring.base;
            if first {
                let at = out.times.since(since).min(out.ring.end());
                // At or before what is held: read from the start, where a dropped byte is a gap.
                if at <= base {
                    return;
                }
                (hi, from, first) = (at, [at; 2], false);
                done = [!w.stream[0], !w.stream[1]];
            }
            if hi <= base || done == [true; 2] {
                break;
            }
            let lo = ((hi - 1) / CHUNK as u64 * CHUNK as u64).max(base);
            let Some((out, (read, data, ranges))) = output::read(out, lo, usize_of(hi - lo)).await
            else {
                crate::log_warn!("logs: cannot read the output of job {}", self.job);
                return;
            };
            let (mut after_newline, mut first_byte) = ([None; 2], [None; 2]);
            pieces(read, data, &ranges, |s, a, piece| {
                first_byte[s].get_or_insert(a);
                if let Some(i) = memchr::memrchr(b'\n', &piece) {
                    after_newline[s] = Some(a + i as u64 + 1);
                }
            });
            for (s, (from, done)) in from.iter_mut().zip(&mut done).enumerate() {
                if *done {
                    continue;
                }
                if let Some(at) = after_newline[s] {
                    (*from, *done) = (at, true);
                    continue;
                }
                *from = first_byte[s].unwrap_or(*from);
                *done = !out.ring.mid_line_at(lo, s == ERR);
            }
            hi = lo;
            drop(out);
            tokio::task::yield_now().await;
        }
        for ((below, from), want) in self.below.iter_mut().zip(from).zip(w.stream) {
            if want {
                *below = from;
            }
        }
        self.at = (0..2)
            .filter(|&s| w.stream[s])
            .map(|s| self.below[s])
            .min()
            .unwrap_or(0);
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
        self.opened = self
            .open
            .iter()
            .enumerate()
            .filter_map(|(s, o)| o.as_ref().filter(|o| page_holds(o.start, self.cut_at[s])))
            .map(|o| line_key(t, self.born, o.start))
            .min_by_key(|&k| Ranked(k, ()));
    }

    /// One line (or part) is whole: time it, drop it if the cursor says it was given, apply the filters, queue it.
    fn close(&mut self, t: &Times, w: &Want, s: usize, start: u64, text: Bytes, partial: bool) {
        let ns = item_time(t.time_at(start).unwrap_or(self.born), self.born);
        self.announce_gap(start, ns);
        let mut l = Ln {
            stream: s,
            seen: false,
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
        if !self.span.holds(&key) || !page_holds(start, self.cut_at[s]) {
            return;
        }
        // Past a page's end a line is no match of this page: it is read only as the context of one.
        let past = self.page.is_some_and(|p| !merge_lt(&key, &p));
        if !page_reads(past, self.ctx.owed[s]) {
            self.ctx.restart(s, 0);
            return;
        }
        // What was given is still read through the context, which decides what it brought.
        l.seen = self.after.is_some_and(|m| given(&key, &m));
        self.fresh |= !l.seen;
        let matched = self.matches(w, s, start, &key, &l.text);
        self.ctx
            .take(w.context, l, matched, self.by_tail, &mut self.ready[s]);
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
        self.opened = None;
        self.announce_gap(self.at, fin.end_ns);
        self.exited |= !in_span(&exit_key(self.born, fin.end_ns), &self.span.floor, None);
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

/// A run a cursor names: `[born, run]`, or `[born, run, stdout, stderr]` with a fifth member of flags when any
/// is set; then its job, and what the entries of this read also carry (its mark and scope, else empty), so that
/// a run that is gone can still be named.
#[derive(Clone, Serialize, De)]
struct Named(Vec<u64>, String, String, String);

/// A search adds two numbers after the flags: the offsets below which a line opens no context window.
///
/// The cursor on the wire: its query ([`query_hash`]), the mark, the greatest stamp seen, the range as resolved
/// (`[since, until]`, 0 and `u64::MAX` for none), the runs that differ from the mark, and for a page back that
/// was cut short, where the page ends.
#[derive(Serialize, De)]
struct CursorDoc {
    v: u8,
    q: u64,
    k: [u64; 4],
    s: u64,
    r: [u64; 2],
    o: Vec<Named>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    p: Option<[u64; 4]>,
}

/// A `before` on the wire: its query, the range as resolved, the key its page ends at, and `[born, stdout,
/// stderr]` of each run that was still writing at the first answer ([`page_cuts`]).
#[derive(Serialize, De)]
struct PlaceDoc {
    v: u8,
    q: u64,
    r: [u64; 2],
    b: [u64; 4],
    o: Vec<[u64; 3]>,
}

fn wire_key(k: Key) -> [u64; 4] {
    [k.time, k.job, k.pos, u64::from(k.rank)]
}

fn read_key([time, job, pos, rank]: [u64; 4]) -> Option<Key> {
    Some(Key {
        time,
        job,
        pos,
        rank: u8::try_from(rank).ok()?,
    })
}

fn to_token(doc: &impl Serialize) -> String {
    use base64::Engine as _;
    let raw = serde_json::to_vec(doc).unwrap_or_default();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
}

fn from_token<T: serde::de::DeserializeOwned>(text: &str) -> Option<T> {
    use base64::Engine as _;
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(text)
        .ok()?;
    serde_json::from_slice(&raw).ok()
}

/// A cursor read back.
#[derive(Default)]
struct Given {
    query: u64,
    mark: Option<Key>,
    seen: u64,
    range: [u64; 2],
    open: HashMap<u64, Named>,
    page: Option<Key>,
}

fn decode_cursor(text: &str) -> Option<Given> {
    let doc: CursorDoc = from_token(text)?;
    let mut open = HashMap::new();
    for e in doc.o {
        if !matches!(e.0.len(), 2 | 4 | 5 | 7) {
            return None;
        }
        open.insert(e.0[0], e);
    }
    (doc.v == 4).then_some(Given {
        query: doc.q,
        mark: Some(read_key(doc.k)?),
        seen: doc.s,
        range: doc.r,
        open,
        page: match doc.p {
            Some(k) => Some(read_key(k)?),
            None => None,
        },
    })
}

fn decode_place(text: &str) -> Option<(PlaceDoc, Key)> {
    let doc: PlaceDoc = from_token(text)?;
    let key = read_key(doc.b)?;
    (doc.v == 4).then_some((doc, key))
}

/// The entries a read is between: past `floor` ([`time_floor`]) and before `ceil`.
#[derive(Clone, Copy)]
struct Span {
    floor: Key,
    ceil: Option<Key>,
}

impl Default for Span {
    fn default() -> Self {
        Self {
            floor: ZERO,
            ceil: None,
        }
    }
}

impl Span {
    fn new([since, until]: [u64; 2]) -> Self {
        let floor = if since > 0 { time_floor(since) } else { ZERO };
        let ceil = (until < u64::MAX).then(|| time_ceil(until));
        Self { floor, ceil }
    }

    /// The span ending at a page's end too, when that comes first: what a page's own lines are in.
    fn ending(self, page: Option<Key>) -> Self {
        let ceil = match (self.ceil, page) {
            (Some(a), Some(b)) => Some(if merge_lt(&a, &b) { a } else { b }),
            (a, b) => a.or(b),
        };
        Self { ceil, ..self }
    }

    fn holds(&self, k: &Key) -> bool {
        in_span(k, &self.floor, self.ceil)
    }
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
    /// A `gap`'s size; absent when it is not known.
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
    /// Only lines the read is between.
    span: Span,
    held: BinaryHeap<Reverse<Ranked<Cand>>>,
    bytes: u64,
    /// The bytes, not `n`, dropped a line.
    cut: bool,
}

impl Newest {
    fn new(n: u64, span: Span) -> Self {
        Self {
            n,
            span,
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
        if !self.span.holds(&c.key) || (self.cut && merge_lt(&c.key, &self.oldest())) {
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
    /// The scan read to `end`.
    ended: bool,
    /// `lo` was the ring's first byte: there is nothing older.
    bottom: bool,
}

/// A line, or part of one, a tail's scan met: its run, stream, own offset and its line's.
#[derive(Clone, Copy)]
struct Found {
    index: usize,
    stream: usize,
    start: u64,
    line: u64,
}

/// Offer a line the scan met below `c` to the tail, when it is one the read is about ([`Src::matches`]).
fn offer(newest: &mut Newest, src: &Src, w: &Want, times: &Times, c: u64, f: Found, text: &[u8]) {
    let key = line_key(times, src.born, f.start);
    if f.line < c && src.matches(w, f.stream, f.start, &key, text) {
        newest.hold(Cand {
            key,
            len: text.len() as u64,
            src: f.index,
            stream: f.stream,
            line: f.line,
        });
    }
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
    let (born, span) = (src.born, src.span.ending(src.page));
    let mut newest = Newest::new(n, span);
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
            newest = Newest::new(n, span);
            begun = true;
        }
        let pending = open.iter().flatten().any(|o| o.line < c);
        if at >= end || (at >= c && !pending) {
            let times = &out.times;
            if sealed && at >= end {
                for (s, open) in open.iter_mut().enumerate() {
                    if let Some(o) = open.take() {
                        o.end(&mut |start, line, text, _| {
                            let found = Found {
                                index,
                                stream: s,
                                start,
                                line,
                            };
                            offer(&mut newest, src, w, times, c, found, &text);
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
                ended: at >= end,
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
                let found = Found {
                    index,
                    stream: s,
                    start,
                    line,
                };
                offer(&mut newest, src, w, times, c, found, &text);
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
    /// `since` and `until` as resolved, carried by the cursor and `before`.
    times: [u64; 2],
    span: Span,
    /// This read is a page back, ending here. Whole, it ends with its `before` and gives no cursor.
    page: Option<Key>,
    /// A tail that has older lines: the key the page before it ends at, until its token is made.
    place: Option<Key>,
    /// The runs still writing at the first answer, which `before` hands from page to page.
    cuts: Vec<[u64; 3]>,
    /// A follow of a range whose end has passed: the next cursor frame is the last.
    end: bool,
    /// What the next frame says of what is older: a token, or that nothing is.
    before: Option<Option<String>>,
    /// A tail cut by its byte cap: the next frame says `more`.
    cut: bool,
    /// Runs the cursor names that are gone and not yet told.
    vanished: Vec<Named>,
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
    /// Output was read with the search's time budget spent: the answer may end here.
    Spent,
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
            times: [0, u64::MAX],
            span: Span::default(),
            page: None,
            // An answer that began without a cursor says where it can be scrolled back from.
            before: cin.mark.is_none().then_some(None),
            cut: false,
            vanished: Vec::new(),
            place: None,
            cuts: Vec::new(),
            end: false,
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

    /// Read only the range `times` and, for a page back, what is before `before`.
    fn bounded(mut self, times: [u64; 2], before: Option<Key>) -> Self {
        self.times = times;
        self.span = Span::new(times);
        self.page = before.or(self.cin.page);
        self.mark = self.cin.mark.unwrap_or(self.span.floor);
        self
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
        // The cursor's runs that are there; the rest of them are gone.
        let mut there = HashSet::new();
        for ((scope, id), cell) in cells {
            let mut j = locked(&cell);
            if j.removed {
                continue;
            }
            there.insert(j.born);
            if self.known.contains(&j.born) {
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
            src.span = self.span;
            src.page = self.page;
            if let Some(&[_, out, err]) = self.cuts.iter().find(|c| c[0] == born) {
                src.cut_at = [out, err];
            }
            src.tail = line_tail(
                src.mark.as_deref(),
                self.scope.is_none().then_some(src.scope.as_str()),
            );
            self.known.insert(born);
            self.seen = self.seen.max(born);
            match self.cin.open.get(&born).map(|at| &at.0) {
                Some(e) if e.len() >= 4 => {
                    src.started = true;
                    src.gave = true;
                    src.below = [e[2], e[3]];
                    src.frag = src.below;
                    let flags = e.get(4).copied().unwrap_or(0);
                    src.skip = [CUT_OUT, CUT_ERR].map(|bit| flags & bit != 0);
                    src.exited = flags & EXIT_GIVEN != 0;
                    src.ctx.cut = [SHORT_OUT, SHORT_ERR].map(|bit| flags & bit != 0);
                    src.ctx.owed = OWED.map(|at| (flags >> at & 0xff).min(self.want.context));
                    src.ctx.quiet = [5, 6].map(|i| e.get(i).copied().unwrap_or(0));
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
            // An entry before the range is not this read's.
            src.started |= given(&started_key(born), &self.span.floor);
            src.exited |= j.k.ended() && given(&exit_key(born, j.end_ns), &self.span.floor);
            if self.times[0] > 0 && src.below == [0; 2] && src.skip == [false; 2] {
                src.seek = Some(self.times[0]);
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
        // What the cursor names and is no longer here (taken, so it is found once).
        // Once: a run this reader has found and then loses is told by its own reader.
        for (born, at) in std::mem::take(&mut self.cin.open) {
            let given = at.0.get(4).is_some_and(|f| f & EXIT_GIVEN != 0);
            if !there.contains(&born) && !self.known.contains(&born) && vanished_owes(given) {
                self.vanished.push(at);
            } else {
                self.cin.open.insert(born, at);
            }
        }
        self.vanished.sort_by_key(|at| Reverse(at.0[0]));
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

    /// A run that is gone, told once: a `gap` with no size, timed where the reader was.
    fn vanished_event(&mut self, out: &mut Vec<u8>, at: &Named) {
        let Named(n, job, mark, scope) = at;
        let f = EventFrame {
            r#type: "gap",
            t: times::rfc3339(item_time(self.mark.time, n[0])),
            job,
            run: n[1],
            code: None,
            signal: None,
            bytes: None,
            mark: (!mark.is_empty()).then_some(mark.as_str()),
            scope: (!scope.is_empty()).then_some(scope.as_str()),
        };
        let _ = serde_json::to_writer(&mut *out, &f);
        out.push(b'\n');
        self.dirty = true;
    }

    /// Write the jobs' entries into `out` in order, until it is a batch, the jobs are drained, or the limit.
    async fn round(&mut self, out: &mut Vec<u8>) -> Round {
        while let Some(at) = self.vanished.pop() {
            self.vanished_event(out, &at);
            if out.len() >= BATCH {
                return Round::Full;
            }
        }
        while let Some(Reverse(Ranked(queued, i))) = self.heap.pop() {
            let Some((key, step)) = self.srcs[i].next() else {
                continue;
            };
            if merge_lt(&queued, &key) {
                self.heap.push(Reverse(Ranked(key, i)));
                continue;
            }
            // Nothing from here on is before the end.
            if self.span.ceil.is_some_and(|c| !merge_lt(&key, &c)) && !matches!(step, Step::Lost) {
                self.heap.push(Reverse(Ranked(key, i)));
                return Round::Drained;
            }
            // Past a page's end only the context owed to its matches is given.
            if self.page.is_some_and(|p| !merge_lt(&key, &p))
                && !matches!(step, Step::Line(_) | Step::Lost)
                && !(matches!(step, Step::Load) && self.srcs[i].ctx.owed != [0; 2])
            {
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
                Step::Lost => {
                    self.srcs[i].owes = false;
                    self.event(out, i, "gap", key, None, None);
                }
                Step::Gap => {
                    let bytes = self.srcs[i].gaps.pop_front().and_then(|g| g.1);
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
            if matches!(step, Step::Load) && !self.tailing && self.spent() {
                return Round::Spent;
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

    /// Whether this answer of a search, its budget spent, ends here ([`search_stops`]).
    fn may_stop(&self) -> bool {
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
        search_stops(true, progressed, self.cursor_doc().1, rescanning)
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
        let span = self.span.ending(self.page);
        let mut unread: BinaryHeap<Ranked<usize>> = BinaryHeap::new();
        // Per job: how far down it was scanned, the next step's depth, and each stream's last whole line.
        let mut at: Vec<(u64, u64, [Option<u64>; 2])> = Vec::with_capacity(self.srcs.len());
        for (i, src) in self.srcs.iter_mut().enumerate() {
            let (base, end, sealed, last_ns, output) = {
                let j = locked(&src.cell);
                let output = j.output.clone();
                (j.out_base, j.out_end, j.k.ended(), j.last_ns, output)
            };
            src.until = end;
            ends.push((end, sealed));
            let mut bound = Key {
                time: if sealed {
                    item_time(last_ns, src.born)
                } else {
                    u64::MAX
                },
                job: src.born,
                pos: end,
                rank: LINE,
            };
            let mut top = end;
            if let Some(ceil) = span.ceil {
                if merge_lt(&ceil, &bound) {
                    bound = ceil;
                }
                // No line at or past the end's time is in: the scan begins where those do.
                let past = output.lock().await.times.since(ceil.time.saturating_add(1));
                top = past.clamp(base, end);
            }
            at.push((top, SCAN, [None; 2]));
            if (end > base || !sealed) && !given(&bound, &self.span.floor) {
                unread.push(Ranked(bound, i));
            }
        }
        // One more than asked, to know whether there is an older one.
        let want_lines = n.saturating_add(1);
        let mut newest = Newest::new(want_lines, span);
        let mut failed = vec![false; self.srcs.len()];
        // The runs whose scan reached the ring's first byte.
        let mut bottomed = vec![false; self.srcs.len()];
        let tops_at: Vec<u64> = at.iter().map(|a| a.0).collect();
        // Where a search out of time stopped: every line at or after it was read, none before it.
        let mut stopped = None;
        while let Some(Ranked(bound, i)) = unread.pop() {
            if !tail_reads(newest.full(), newest.oldest(), bound) {
                break;
            }
            let (end, sealed) = ends[i];
            let (c, depth, tops) = at[i];
            let Some(win) = window(
                &self.srcs[i],
                &self.want,
                i,
                want_lines,
                depth,
                c,
                end,
                sealed,
            )
            .await
            else {
                crate::log_warn!("logs: cannot read the output of job {}", self.srcs[i].job);
                failed[i] = true;
                continue;
            };
            let first_step = c == tops_at[i];
            let tops = [OUT, ERR].map(|s| {
                let seen = (first_step && (c == end || win.ended))
                    .then_some(win.tops[s])
                    .flatten();
                tops[s].or(seen)
            });
            let resolved = c < end || (0..2).all(|s| !self.want.stream[s] || win.tops[s].is_some());
            // Until each stream's last whole line is found the step is made again, longer, from the end.
            let (next, bound) = match win.from {
                Some(from) if resolved => {
                    for line in win.lines {
                        newest.hold(line);
                    }
                    bottomed[i] = win.bottom;
                    (
                        from,
                        Key {
                            time: win.at_from,
                            // The run's own, not the bound's, which may be the end of the range.
                            job: self.srcs[i].born,
                            pos: from,
                            rank: STARTED,
                        },
                    )
                }
                _ => (c, bound),
            };
            at[i] = (next, depth.saturating_mul(2), tops);
            // What is left of a run below a line before the range is all before it.
            if !(win.bottom && resolved || given(&bound, &self.span.floor)) {
                unread.push(Ranked(bound, i));
            }
            // A run whose end is not known sorts last until it has been scanned once. A page stops only below
            // where it began, so the next one is shorter.
            if let Some(&Ranked(b, _)) = unread.peek()
                && self.spent()
                && b.time != u64::MAX
                && tail_reads(newest.full(), newest.oldest(), b)
                && search_stops(
                    true,
                    match self.page {
                        Some(p) => merge_lt(&page_ceil(Key { rank: LINE, ..b }), &p),
                        None => scanned_any(&at, &ends),
                    },
                    false,
                    false,
                )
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
        let older = stopped.is_some() || older_page(newest.held.len() as u64, n, newest.cut);
        self.cut = newest.cut || (stopped.is_some() && answer_more(AnswerEnd::Budget));
        while newest.held.len() as u64 > n {
            newest.held.pop();
        }
        if !older {
            // The span holds no more than that: the tail is everything in it.
            self.queue();
            return;
        }
        // A search out of time reads on from where it stopped, as if a line began there.
        let oldest = match stopped {
            Some(f) if !newest.cut => Key { rank: LINE, ..f },
            _ => newest.oldest(),
        };
        let mark = tail_start(oldest);
        self.mark = mark;
        self.place = self.before.is_some().then(|| page_ceil(oldest));
        let mut first: Vec<[Option<u64>; 2]> = vec![[None; 2]; self.srcs.len()];
        for Reverse(Ranked(_, c)) in &newest.held {
            let p = &mut first[c.src][c.stream];
            *p = Some(p.map_or(c.key.pos, |p| p.min(c.key.pos)));
        }
        for (i, src) in self.srcs.iter_mut().enumerate() {
            let (end, sealed) = ends[i];
            src.seek = None;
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
            let (end_ns, base, lost_times) = {
                let j = locked(&src.cell);
                (j.end_ns, j.out_base, j.times_lost)
            };
            src.exited = sealed && given(&exit_key(src.born, end_ns), &mark);
            src.bound = mark_advance(
                started_key(src.born),
                Key {
                    rank: mark.rank.saturating_add(1),
                    ..mark
                },
            );
            // Left out of the cursor as given, unless it cannot be resumed by time.
            src.gone |= src.exited && !lost_times;
            // A run whose ring dropped bytes, and whose oldest held is in reach of the page, is read from the
            // start: its gap comes where its first line does, and the mark says what of it is not asked for. So
            // is one whose scan could not be read.
            if failed[i] || (base > 0 && (bottomed[i] || base == end)) {
                (src.below, src.at, src.after, src.gone) = ([0; 2], 0, Some(mark), false);
                src.by_tail = true;
            }
        }
        self.queue();
    }

    /// Make `before` for a tail's answer, its entries written: a page hands on the runs it was given; a first
    /// answer names those still writing and where its cursor reads them on.
    fn mint_place(&mut self) {
        let Some(place) = self.place.take() else {
            return;
        };
        if self.page.is_none() {
            let now = times::now_ns();
            for s in &self.srcs {
                let pos = [OUT, ERR].map(|i| s.pos(&self.want, i));
                let (ended, last) = {
                    let j = locked(&s.cell);
                    (j.k.ended(), j.last_ns)
                };
                let pending = (0..2).any(|i| self.want.stream[i] && pos[i] < s.until);
                if s.fin.is_none() && !ended && page_cuts(pending, last, now) {
                    self.cuts.push([s.born, pos[OUT], pos[ERR]]);
                }
            }
        }
        self.before = Some(Some(to_token(&PlaceDoc {
            v: 4,
            q: self.query,
            r: self.times,
            b: wire_key(place),
            o: self.cuts.clone(),
        })));
    }

    /// The range's end has passed: wait out any batch now being written, whose bytes may be timed before it.
    async fn settle(&self) {
        for s in &self.srcs {
            let output = locked(&s.cell).output.clone();
            drop(output.lock().await);
        }
    }

    /// Nothing of the range is still to come: no line that began inside it is still open.
    fn all_given(&self) -> bool {
        self.srcs
            .iter()
            .all(|s| s.gone || s.fin.is_some() || s.late().is_none())
    }

    /// How long until the range's end has passed, and every read timed before it is made.
    fn until_over(&self) -> Option<Duration> {
        (self.times[1] < u64::MAX).then(|| {
            let at = self.times[1].saturating_add(INDEX_GAP_NS);
            Duration::from_nanos(at.saturating_sub(times::now_ns()))
        })
    }

    /// The end of a tail's one batch: from here it reads as any other.
    fn tail_done(&mut self) {
        self.tailing = false;
        for s in &mut self.srcs {
            s.until = u64::MAX;
        }
    }

    /// The cursor after what was written: the mark, and the runs that differ from it.
    fn cursor(&self) -> String {
        to_token(&self.cursor_doc().0)
    }

    /// The cursor's document, and whether a finished run read part of the way did not fit in it (it would be
    /// read from its start again).
    fn cursor_doc(&self) -> (CursorDoc, bool) {
        // A run that is gone and not yet told stays named until it is.
        let mut open = self.vanished.clone();
        // Finished runs read part of the way: named only as far as they fit.
        let mut spare = Vec::new();
        for s in &self.srcs {
            let (sealed, timed) = {
                let j = locked(&s.cell);
                if j.removed || s.gone {
                    let owed = if s.gone {
                        s.owes
                    } else {
                        vanished_owes(s.exited)
                    };
                    if owed {
                        open.push(self.named(s));
                    }
                    continue;
                }
                // An untold gap is an entry to come with no key yet.
                let sealed = j.k.ended() && s.gap_from.is_none();
                (sealed, !j.times_lost)
            };
            // A run the mark still answers for and nothing was read of has no offsets of its own.
            if s.after.is_some() && s.at == 0 {
                continue;
            }
            let next = s.pending();
            if may_omit(sealed, timed, next, self.mark) {
                if s.gave && next.is_some() {
                    spare.push((s, next));
                }
                continue;
            }
            open.push(self.named(s));
        }
        let mut doc = CursorDoc {
            v: 4,
            q: self.query,
            k: wire_key(self.mark),
            s: self.seen,
            r: self.times,
            o: open,
            p: self.page.map(wire_key),
        };
        let mut dropped = false;
        let size = |v: &[u8]| v.len() as u64;
        let mut used = size(&serde_json::to_vec(&doc).unwrap_or_default());
        for (s, next) in spare {
            // Nothing as small as an entry fits any more.
            if used + 16 > CURSOR_BYTES {
                dropped = true;
                break;
            }
            let at = self.named(s);
            let cost = size(&serde_json::to_vec(&at).unwrap_or_default()) + 1;
            if cursor_lists(true, true, next, self.mark, s.gave, used, cost) {
                used += cost;
                doc.o.push(at);
            } else {
                dropped = true;
            }
        }
        (doc, dropped)
    }

    /// A run as a cursor names it.
    fn named(&self, s: &Src) -> Named {
        let mut n = vec![s.born, s.run];
        if s.started {
            n.push(s.pos(&self.want, OUT));
            n.push(s.pos(&self.want, ERR));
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
                n.push(flags);
            }
            if quieted {
                n.extend(quiet);
            }
        }
        Named(
            n,
            s.job.clone(),
            s.mark.clone().unwrap_or_default(),
            if self.scope.is_none() {
                s.scope.clone()
            } else {
                String::new()
            },
        )
    }

    /// End a batch: the cursor frame that names what it gave, and whether the answer ends here with more to give.
    fn cursor_frame(&mut self, out: &mut Vec<u8>, always: bool, end: AnswerEnd) {
        if !self.dirty && !always {
            return;
        }
        self.dirty = false;
        let c = self.cursor();
        self.frame(out, Some(c), end);
    }

    /// The frame that commits what came before it: the cursor (none for a page back that is whole), and once,
    /// what is older. `more`: the answer ends short of what there is to give.
    fn frame(&mut self, out: &mut Vec<u8>, cursor: Option<String>, end: AnswerEnd) {
        let mut f = serde_json::Map::new();
        if let Some(c) = cursor {
            f.insert("cursor".into(), c.into());
            if self.end {
                f.insert("end".into(), true.into());
            }
        }
        if let Some(b) = self.before.take() {
            f.insert("before".into(), b.map_or(Value::Null, Value::from));
        }
        if std::mem::take(&mut self.cut) | answer_more(end) {
            f.insert("more".into(), true.into());
        }
        let _ = serde_json::to_writer(&mut *out, &f);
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
        since: job.since,
        until: job.until,
        before: job.before,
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
    // A follower that reconnects sends its first request again with the cursor: the cursor wins.
    let tail = q
        .tail
        .filter(|_| !(q.follow && q.cursor.as_deref().is_some_and(|c| !c.is_empty())));
    if let Some(n) = tail {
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
    if q.follow && cin.page.is_some() {
        return Err(bad(400, "a page's cursor does not take follow"));
    }
    let asked = Range::parse(q.since.as_deref(), q.until.as_deref(), times::now_ns())
        .map_err(|why| bad(400, &why))?;
    let want = Want {
        names: q.names,
        run: q.run,
        stream,
        query,
        context,
    };
    let limit = q.limit.filter(|&n| n > 0);
    let resumed = q.cursor.as_deref().is_some_and(|c| !c.is_empty());
    let place = match q.before.as_deref().filter(|b| !b.is_empty()) {
        None => None,
        Some(_) if resumed => return Err(bad(400, "before does not take a cursor")),
        Some(_) if q.follow => return Err(bad(400, "before does not take follow")),
        Some(_) if limit.is_some() => {
            return Err(bad(400, "before takes tail, not limit"));
        }
        Some(b) => {
            Some(decode_place(b).ok_or_else(|| bad(400, "before is not one this endpoint gave"))?)
        }
    };
    let hash = query_hash(q.scope.as_deref(), &want);
    if (resumed && cin.query != hash) || place.as_ref().is_some_and(|(p, _)| p.q != hash) {
        let refused = Refused::CursorQuery;
        return Err(crate::LogsError {
            status: refused.status(),
            code: Some(refused.code()),
            message: refused.sentence(),
        });
    }
    // A relative time was fixed by the first request: what resumes or scrolls back from it carries it.
    let times = match &place {
        Some((p, _)) => p.r,
        None if resumed => cin.range,
        None => asked.resolved().map_err(|why| bad(400, why))?,
    };
    let tail = tail.or(place.is_some().then_some(PAGE));
    let (cuts, before) = match place {
        Some((p, key)) => (p.o, Some(key)),
        None => (Vec::new(), None),
    };
    let mut reader =
        Reader::new(ctx.clone(), q.scope, want, limit, tail, cin).bounded(times, before);
    reader.cuts = cuts;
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
    let mut framed = false;
    // A follow of a search says when it first catches up, so a long poll knows its cursor is past the backlog.
    let mut behind = follow && r.want.query.is_some();
    let mut written = 0;
    loop {
        // Before anything is read: a change after this is seen by the wait below.
        changed.mark_unchanged();
        // The end of a followed range, looked at before the read that will be its last.
        let over = follow && r.until_over() == Some(Duration::ZERO);
        if let Err(why) = r.discover() {
            // A cursor past a job's end that a follow met on a job it found later: say so, never a quiet 200.
            if !cfg!(feature = "mut_logs_follow_ends_silently") {
                sink.put_final(frame::json(&json!({ "error": why })))
                    .await?;
            }
            return Ok(());
        }
        if over {
            r.settle().await;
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
                        r.mint_place();
                        r.tail_done();
                        r.cursor_frame(&mut out, true, AnswerEnd::Bytes);
                        r.turn = None;
                        sink.put_final(take(&mut out)).await?;
                        return Ok(());
                    }
                    r.give(sink, take(&mut out)).await?;
                }
                Round::Drained => break,
                // Not yet: what is done would be done again. The limit and the batch are seen on the next turn.
                Round::Spent if !r.may_stop() => {}
                Round::Spent => {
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
            framed = true;
            r.mint_place();
            r.tail_done();
            if r.page.is_some() {
                r.frame(&mut out, None, AnswerEnd::Drained);
            } else {
                r.cursor_frame(&mut out, true, AnswerEnd::Drained);
            }
            if follow {
                sink.put(take(&mut out)).await?;
                // Then on from there, as any read: what was written during the tail is next.
                continue;
            }
            sink.put_final(take(&mut out)).await?;
            return Ok(());
        }
        // Everything before the end was written, and it has passed: the last cursor frame says so.
        if over && r.all_given() {
            r.end = true;
            r.cursor_frame(&mut out, true, AnswerEnd::Drained);
            sink.put_final(take(&mut out)).await?;
            return Ok(());
        }
        // A follow's first frame says where it stands, even with nothing yet: its range is fixed from here.
        r.cursor_frame(&mut out, !follow || !framed || behind, AnswerEnd::Drained);
        framed = true;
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
        // A range that ends: wake for it, however quiet the jobs are.
        let ends = r.until_over().filter(|_| !over);
        tokio::select! {
            _ = changed.changed() => {}
            () = tokio::time::sleep(ends.unwrap_or_default().min(Duration::from_secs(3600))), if ends.is_some() => {}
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
                        seen: false,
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
            range: [0, u64::MAX],
            page: None,
            open: HashMap::from([(
                born,
                Named(
                    vec![born, 1, 1000, 1000],
                    "svc".into(),
                    String::new(),
                    String::new(),
                ),
            )]),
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

    /// What one read answered: its entry frames, its cursor, and what it said is older.
    struct Answer {
        entries: Vec<Value>,
        cursor: Option<String>,
        before: Value,
    }

    async fn ask(ctx: &Arc<Ctx>, mut query: crate::LogsQuery) -> Answer {
        query.scope = Some("s".into());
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
        let mut answer = Answer {
            entries: Vec::new(),
            cursor: None,
            before: Value::Null,
        };
        for line in got.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
            let f: Value = serde_json::from_slice(line).unwrap();
            if f.get("type").is_some() {
                answer.entries.push(f);
                continue;
            }
            if let Some(c) = f["cursor"].as_str() {
                answer.cursor = Some(c.to_string());
            }
            if let Some(b) = f.get("before") {
                answer.before = b.clone();
            }
        }
        answer
    }

    /// One read: its entry frames and its cursor.
    async fn read_once(
        ctx: &Arc<Ctx>,
        cursor: Option<String>,
        limit: Option<u64>,
        tail: Option<u64>,
    ) -> (Vec<Value>, String) {
        let query = crate::LogsQuery {
            cursor,
            limit,
            tail,
            ..Default::default()
        };
        let a = ask(ctx, query).await;
        (a.entries, a.cursor.expect("a cursor"))
    }

    /// The newest `n` of a read, then every page before it, oldest first; and how many pages there were.
    async fn page_back(ctx: &Arc<Ctx>, n: u64, range: &crate::LogsQuery) -> Vec<Value> {
        let mut query = range.clone();
        query.tail = Some(n);
        let mut got = Vec::new();
        for _ in 0..10_000 {
            let a = ask(ctx, query.clone()).await;
            let lines = a.entries.iter().filter(|e| e["type"] == "line").count() as u64;
            assert!(lines <= n, "a page of {n} holds {lines}");
            // A page back has no cursor: what comes next is the first answer's.
            assert_eq!(a.cursor.is_none(), query.before.is_some());
            got.splice(0..0, a.entries);
            match a.before.as_str() {
                Some(b) => query.before = Some(b.to_string()),
                None => return got,
            }
        }
        panic!("paging back did not end")
    }

    /// An entry by what identifies it.
    fn ids(entries: &[Value]) -> Vec<String> {
        let mut ids: Vec<String> = entries
            .iter()
            .map(|e| {
                format!(
                    "{} {} {} {} {}",
                    e["job"], e["type"], e["stream"], e["offset"], e["t"]
                )
            })
            .collect();
        ids.sort();
        ids
    }

    /// P5, P6: pages back from the newest give every entry of a full read once; two ranges that meet give every
    /// entry of the range they cover once, each on its own side; a tail or pages inside a range are that range.
    async fn check_back_and_ranges(ctx: &Arc<Ctx>, jobs: &[Modelled], rng: &mut Rng, seed: u64) {
        let all = ask(ctx, crate::LogsQuery::default()).await.entries;
        let n = 1 + rng.below(9);
        let paged = page_back(ctx, n, &crate::LogsQuery::default()).await;
        assert_eq!(ids(&paged), ids(&all), "seed {seed}: pages of {n}");

        let mut times: Vec<u64> = jobs
            .iter()
            .flat_map(|j| j.lines.iter().map(|l| l.0))
            .collect();
        if times.is_empty() {
            return;
        }
        times.sort_unstable();
        // Ends on a line's own time, or just beside it.
        let mut end = || times[rng.below(times.len() as u64) as usize] + rng.below(3) - 1;
        let mut ends = [end(), end(), end()];
        ends.sort_unstable();
        let [a, b, c] = ends;
        let range = |since: u64, until: u64| crate::LogsQuery {
            since: Some(times::rfc3339(since)),
            until: Some(times::rfc3339(until)),
            ..Default::default()
        };
        for (since, until) in [(a, b), (b, c), (a, c)] {
            if since == until {
                continue;
            }
            let got = ask(ctx, range(since, until)).await.entries;
            let inside: Vec<Value> = all
                .iter()
                .filter(|e| {
                    let t = e["t"].as_str().unwrap();
                    *t >= *times::rfc3339(since) && *t < *times::rfc3339(until)
                })
                .cloned()
                .collect();
            assert_eq!(ids(&got), ids(&inside), "seed {seed}: {since}..{until}");
            let mut want: Vec<&str> = jobs
                .iter()
                .flat_map(|j| j.lines.iter())
                .filter(|l| (since..until).contains(&l.0))
                .map(|l| l.3.as_str())
                .collect();
            let mut had: Vec<&str> = got.iter().filter_map(|e| e["line"].as_str()).collect();
            want.sort_unstable();
            had.sort_unstable();
            assert!(had == want, "seed {seed}: {since}..{until}: lines differ");
            let paged = page_back(ctx, n, &range(since, until)).await;
            assert_eq!(
                ids(&paged),
                ids(&got),
                "seed {seed}: pages in {since}..{until}"
            );
        }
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
                    _ if rng.below(3) == 0 => {
                        check_back_and_ranges(&ctx, &jobs, &mut rng, seed).await;
                    }
                    _ => {}
                }
            }
            for j in &mut jobs {
                if !j.ended {
                    j.end(clock);
                }
            }
            check_tail(&ctx, &jobs, 1 + rng.below(12), seed).await;
            check_back_and_ranges(&ctx, &jobs, &mut rng, seed).await;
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
                cursor.len() < 2048,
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

    /// P5, P3: a ring that has dropped output, paged back to its start: every line held once, and one gap with
    /// the bytes dropped, the same as a read from the start tells.
    #[tokio::test]
    async fn p5_paging_back_a_lapped_ring_ends_at_one_gap() {
        for (lines, page) in [(4096u64, 100u64), (4096, 1), (2000, 7)] {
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
            for i in 0..lines {
                let at = job.output.try_lock().unwrap().ring.end();
                job.output
                    .try_lock()
                    .unwrap()
                    .times
                    .record(at, 2_000_000_000 + i * 2_000_000);
                // 71 bytes, so the ring's first byte is inside a line.
                job.push(format!("{i:070}\n").as_bytes(), false);
            }
            assert!(job.out_base > 0);
            locked(&ctx.jobs.map).insert(("s".into(), "j".into()), Arc::new(Mutex::new(job)));
            let all = ask(&ctx, crate::LogsQuery::default()).await.entries;
            let gaps: Vec<&Value> = all.iter().filter(|e| e["type"] == "gap").collect();
            assert_eq!(gaps.len(), 1, "{gaps:?}");
            if page > 1 {
                let paged = page_back(&ctx, page, &crate::LogsQuery::default()).await;
                assert_eq!(ids(&paged), ids(&all), "pages of {page}");
                let again: Vec<&Value> = paged.iter().filter(|e| e["type"] == "gap").collect();
                assert_eq!(again, gaps);
            }
            // Just the lines held, so the oldest page is also the first.
            let held = all.iter().filter(|e| e["type"] == "line").count() as u64;
            let a = ask(
                &ctx,
                crate::LogsQuery {
                    tail: Some(held),
                    ..Default::default()
                },
            )
            .await;
            assert_eq!(a.before, Value::Null, "nothing older is kept");
            assert_eq!(ids(&a.entries), ids(&all));
        }
    }

    /// P1: a follower cut again and again, each time resuming from its last cursor frame while the job writes,
    /// is given every line once.
    #[tokio::test]
    async fn p1_a_follower_cut_twenty_times_misses_and_repeats_nothing() {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let mut job = start(&ctx, 0, 1_000, dir.path());
        let mut written = 0u64;
        let mut got: Vec<String> = Vec::new();
        let mut cursor: Option<String> = None;
        for cut in 0..20u64 {
            let query = crate::LogsQuery {
                scope: Some("s".into()),
                follow: true,
                cursor: cursor.clone(),
                ..Default::default()
            };
            let mut r = open(&ctx, query, false).unwrap();
            let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(1);
            let mut sink = Sink::new(tx, Duration::from_secs(60), None);
            let follower = tokio::spawn(async move {
                let _ = run(&mut r, true, None, &mut sink).await;
            });
            // Read some batches, committing each at its cursor frame, then leave.
            let mut pending: Vec<String> = Vec::new();
            let mut commits = 0;
            while commits <= cut % 3 {
                // Several batches a write, so a cut falls inside one read.
                // Once no read holds the output: nothing is awaited between this and the write.
                let output = locked(&job.cell).output.clone();
                drop(output.lock().await);
                let from = written + 1;
                written += 100 * (1 + cut % 5);
                let text: String = (from..=written).map(|n| format!("{n:0400}\n")).collect();
                job.write(&text, false, 2_000_000_000 + written * 2_000_000);
                ctx.jobs.changed.send_modify(|_| {});
                let chunk = rx.recv().await.expect("a batch");
                for line in chunk.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
                    let f: Value = serde_json::from_slice(line).unwrap();
                    if let Some(c) = f["cursor"].as_str() {
                        cursor = Some(c.to_string());
                        got.append(&mut pending);
                        commits += 1;
                    } else if let Some(l) = f["line"].as_str() {
                        pending.push(l.to_string());
                    }
                }
            }
            drop(rx);
            follower.await.unwrap();
        }
        let (rest, _) = read_once(&ctx, cursor, None, None).await;
        got.extend(
            rest.iter()
                .filter_map(|e| e["line"].as_str().map(str::to_string)),
        );
        let got: Vec<u64> = got.iter().map(|l| l.parse().unwrap()).collect();
        let want: Vec<u64> = (1..=written).collect();
        assert!(written > 1000);
        assert_eq!(got, want);
    }

    /// P3: a run removed while its reader was not done with it is one gap with no size, naming it, told once;
    /// one that had been read to its end is nothing.
    #[tokio::test]
    async fn p3_a_run_removed_before_it_was_read_is_announced_once() {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let mut half = start(&ctx, 0, 1_000, dir.path());
        half.write("a\nb\nc\n", false, 2_000_000_000);
        let mut done = start(&ctx, 1, 2_000, dir.path());
        done.write("x\n", false, 1_500_000_000);
        done.end(1_500_000_000);
        let (first, cursor) = read_once(&ctx, None, Some(2), None).await;
        assert!(first.iter().any(|e| e["line"] == "a"), "{first:?}");
        for name in ["j0", "j1"] {
            let mut map = locked(&ctx.jobs.map);
            let cell = map.get(&("s".into(), name.into())).expect("there");
            assert_eq!(
                map.take(&[(("s".into(), name.into()), cell.clone())]).len(),
                1
            );
            locked(&cell).k.removed = true;
        }
        let (next, cursor) = read_once(&ctx, Some(cursor), None, None).await;
        assert_eq!(next.len(), 1, "{next:?}");
        assert_eq!(next[0]["type"], "gap");
        assert_eq!(
            (&next[0]["job"], &next[0]["run"]),
            (&json!("j0"), &json!(1))
        );
        assert_eq!(next[0].get("bytes"), None);
        let (again, _) = read_once(&ctx, Some(cursor), None, None).await;
        assert!(again.is_empty(), "told once: {again:?}");
    }

    /// P5, P6: a line that ends after lines past the end of a range or a page is still in it.
    #[tokio::test]
    async fn p6_a_line_that_ends_late_is_in_its_range_and_its_page() {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let mut job = start(&ctx, 0, 1_000, dir.path());
        job.write("open ", true, 2_000_000_000);
        job.write("later\n", false, 3_000_000_000);
        job.write("done\n", true, 4_000_000_000);
        let early = crate::LogsQuery {
            until: Some(times::rfc3339(2_500_000_000)),
            ..Default::default()
        };
        let got = ask(&ctx, early).await.entries;
        let lines: Vec<&str> = got.iter().filter_map(|e| e["line"].as_str()).collect();
        assert_eq!(lines, ["open done"], "{got:?}");
        let newest = ask(
            &ctx,
            crate::LogsQuery {
                tail: Some(1),
                ..Default::default()
            },
        )
        .await;
        let older = ask(
            &ctx,
            crate::LogsQuery {
                before: newest.before.as_str().map(str::to_string),
                ..Default::default()
            },
        )
        .await
        .entries;
        let lines: Vec<&str> = older.iter().filter_map(|e| e["line"].as_str()).collect();
        assert_eq!(lines, ["open done"], "{older:?}");
    }

    /// P5: a line begun before the newest page was read and ended after it comes once: from the cursor, in no
    /// page back.
    #[tokio::test]
    async fn p5_a_line_open_at_the_first_answer_comes_once() {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let mut job = start(&ctx, 0, 1_000, dir.path());
        job.write("zero\n", false, 2_000_000_000);
        job.write("open ", true, 3_000_000_000);
        job.write("one\ntwo\n", false, 4_000_000_000);
        let tail = |before: Option<String>| crate::LogsQuery {
            tail: Some(1),
            before,
            ..Default::default()
        };
        let first = ask(&ctx, tail(None)).await;
        job.write("done\n", true, 5_000_000_000);
        job.end(5_000_000_000);
        let mut all = first.entries;
        let mut before = first.before;
        while let Some(b) = before.as_str() {
            let page = ask(&ctx, tail(Some(b.to_string()))).await;
            all.extend(page.entries);
            before = page.before;
        }
        all.extend(read_once(&ctx, first.cursor, None, None).await.0);
        let mut lines: Vec<&str> = all.iter().filter_map(|e| e["line"].as_str()).collect();
        lines.sort_unstable();
        assert_eq!(lines, ["one", "open done", "two", "zero"]);
    }

    /// P6: a follow with an end still to come gives what is before it, waits for a line begun before it, and
    /// closes with `end`; one whose end has passed gives the range and closes.
    #[tokio::test]
    async fn p6_a_followed_range_ends_when_it_has_passed() {
        for ahead in [true, false] {
            let ctx = ctx();
            let dir = tempfile::tempdir().unwrap();
            let now = times::now_ns();
            let mut job = start(&ctx, 0, 1_000, dir.path());
            job.write("a\n", false, now - 1_000_000_000);
            job.write("open ", true, now - 900_000_000);
            let until = if ahead {
                now + 300_000_000
            } else {
                now - 500_000_000
            };
            let query = crate::LogsQuery {
                scope: Some("s".into()),
                follow: true,
                until: Some(times::rfc3339(until)),
                ..Default::default()
            };
            let mut r = open(&ctx, query, false).unwrap();
            let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(64);
            let mut sink = Sink::new(tx, Duration::from_secs(60), None);
            let follower = tokio::spawn(async move {
                let _ = run(&mut r, true, None, &mut sink).await;
            });
            tokio::time::sleep(Duration::from_millis(600)).await;
            assert!(!follower.is_finished(), "a line begun in the range is open");
            job.write("done\n", true, times::now_ns());
            job.write("late\n", false, times::now_ns());
            ctx.jobs.changed.send_modify(|_| {});
            tokio::time::timeout(Duration::from_secs(10), follower)
                .await
                .expect("closes")
                .unwrap();
            let mut got = Vec::new();
            while let Some(chunk) = rx.recv().await {
                got.extend_from_slice(&chunk);
            }
            let frames: Vec<Value> = got
                .split(|&b| b == b'\n')
                .filter(|l| !l.is_empty())
                .map(|l| serde_json::from_slice(l).unwrap())
                .collect();
            let lines: Vec<&str> = frames.iter().filter_map(|f| f["line"].as_str()).collect();
            assert_eq!(lines, ["a", "open done"], "ahead {ahead}: {frames:?}");
            let last = frames.last().unwrap();
            assert!(
                last["cursor"].is_string() && last["end"] == true,
                "{frames:?}"
            );
        }
    }

    /// `runs` finished runs of 2,000 lines each, their output interleaved in time, paged 1,000 lines at a time:
    /// the lines given, each page's time in ms, and the longest cursor.
    async fn paged(runs: u64, long: bool) -> (usize, Vec<f64>, usize) {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let mut jobs: Vec<Modelled> = (0..runs)
            .map(|i| start(&ctx, i, 1_000 + i, dir.path()))
            .collect();
        if long {
            for (i, j) in jobs.iter().enumerate() {
                locked(&j.cell).name = Some(format!("{i:064}"));
            }
        }
        let chunk = format!("{}\n", "x".repeat(99)).repeat(100);
        for c in 0..20u64 {
            for (i, j) in jobs.iter_mut().enumerate() {
                j.write(
                    &chunk,
                    false,
                    1_000_000_000 + (c * runs + i as u64) * 2_000_000,
                );
            }
        }
        for j in &mut jobs {
            j.end(9_000_000_000_000);
        }
        let (mut lines, mut took, mut size, mut cursor) = (0, Vec::new(), 0, None);
        loop {
            let start = std::time::Instant::now();
            let (entries, c) = read_once(&ctx, cursor, Some(1000), None).await;
            if entries.is_empty() {
                return (lines, took, size);
            }
            took.push(start.elapsed().as_secs_f64() * 1000.0);
            lines += entries.iter().filter(|e| e["type"] == "line").count();
            size = size.max(c.len());
            cursor = Some(c);
        }
    }

    /// P11: however many finished runs a paged read is partway through, and however long their names, the cursor
    /// stays under 2,048 characters, and every line still comes once.
    #[tokio::test]
    async fn p11_interleaved_finished_runs_leave_a_cursor_under_2048() {
        for long in [false, true] {
            let (lines, _, size) = paged(32, long).await;
            println!("p11 interleaved long_names={long}: cursor max {size}");
            assert_eq!(lines, 64_000);
            assert!(size < 2048, "long names {long}: {size} characters");
        }
    }

    // Inside: the reread happens only where the scan reaches the first byte a lapped ring holds, which a job's
    // 8 MiB floor puts at a place a test cannot choose.
    #[tokio::test]
    async fn a_search_of_a_lapped_ring_keeps_the_lines_before_its_match() {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let mut job = start(&ctx, 0, 1_000, dir.path());
        let ring = Ring::new(16, dir.path().join("small"), crate::ring::Layout::PerChunk);
        locked(&job.cell).output = Output::new(ring).shared();
        // One whole chunk, which the ring drops, and then less than a tail's first step.
        let filler = "x".repeat(crate::frame::FRAME_MAX - 1);
        let text = format!("{filler}\nold-ERR\nx1\nx2\nx3\na\nb\nnew-ERR\n");
        job.write(&text, false, 2_000_000_000);
        let query = crate::LogsQuery {
            query: Some("ERR".into()),
            context: Some(2),
            tail: Some(1),
            ..Default::default()
        };
        let got = ask(&ctx, query).await.entries;
        let lines: Vec<&str> = got.iter().filter_map(|e| e["line"].as_str()).collect();
        assert!(locked(&job.cell).out_base > 0, "the ring lapped");
        assert_eq!(lines, ["a", "b", "new-ERR"]);
    }

    /// Not a test of anything: what paging finished runs by cursor costs.
    #[tokio::test]
    #[ignore = "a measurement"]
    async fn paging_cost() {
        for (runs, long) in [(8u64, false), (8, true), (32, false), (32, true)] {
            let (_, mut took, size) = paged(runs, long).await;
            let total: f64 = took.iter().sum();
            took.sort_by(f64::total_cmp);
            println!(
                "paging_cost runs={runs} long_names={long} pages={} p50={:.2}ms p95={:.2}ms total={total:.0}ms cursor_max={size}",
                took.len(),
                took[took.len() / 2],
                took[took.len() * 95 / 100],
            );
        }
    }

    /// P3: of a run read halfway, output dropped by the retention is a gap of exactly the bytes not read; the
    /// run removed instead is a gap with no size.
    #[tokio::test]
    async fn p3_dropped_output_keeps_its_size_and_a_removed_run_has_none() {
        for removed in [false, true] {
            let ctx = ctx();
            let dir = tempfile::tempdir().unwrap();
            let mut job = start(&ctx, 0, 1_000, dir.path());
            job.write("a\nb\nc\n", false, 2_000_000_000);
            job.end(2_000_000_000);
            let (first, cursor) = read_once(&ctx, None, Some(1), None).await;
            assert!(first.iter().any(|e| e["line"] == "a"), "{first:?}");
            if removed {
                let mut map = locked(&ctx.jobs.map);
                let key = ("s".into(), "j0".into());
                let cell = map.get(&key).expect("there").clone();
                assert_eq!(map.take(&[(key, cell.clone())]).len(), 1);
                locked(&cell).k.removed = true;
            } else {
                // What the retention does: the output and its times go, the entry and its offsets stay.
                let mut j = locked(&job.cell);
                let output = j.output.clone();
                let mut o = output.try_lock().expect("unshared");
                o.ring.evict_all();
                o.times.drop_all();
                j.out_base = o.ring.base;
            }
            let (next, _) = read_once(&ctx, Some(cursor), None, None).await;
            let gaps: Vec<&Value> = next.iter().filter(|e| e["type"] == "gap").collect();
            assert_eq!(gaps.len(), 1, "removed {removed}: {next:?}");
            assert_eq!(
                gaps[0].get("bytes").and_then(Value::as_u64),
                (!removed).then_some(4),
                "removed {removed}: {next:?}"
            );
        }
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
            // A page halfway back, and a read of the last tenth by time.
            let mut before = None;
            let tail = crate::LogsQuery {
                tail: Some(10_000),
                ..Default::default()
            };
            let mut query = tail.clone();
            for _ in 0..4 {
                before = ask(&ctx, query.clone())
                    .await
                    .before
                    .as_str()
                    .map(str::to_string);
                query.before.clone_from(&before);
            }
            let page = crate::LogsQuery {
                tail: Some(100),
                before,
                ..Default::default()
            };
            let at = now + 2_000_000 * 120 * if running { jobs } else { 1 };
            let since = crate::LogsQuery {
                since: Some(times::rfc3339(at)),
                limit: Some(200),
                ..Default::default()
            };
            for (what, query) in [("page_back", page), ("since", since)] {
                let mut took = Vec::new();
                for _ in 0..30 {
                    let start = std::time::Instant::now();
                    let a = ask(&ctx, query.clone()).await;
                    assert!(!a.entries.is_empty(), "{what}");
                    took.push(start.elapsed().as_secs_f64() * 1000.0);
                }
                took.sort_by(f64::total_cmp);
                println!(
                    "{what} jobs={jobs} running={running} p50={:.2}ms p95={:.2}ms",
                    took[14], took[28]
                );
            }
        }
    }
}
