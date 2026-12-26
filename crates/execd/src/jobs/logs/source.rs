//! One job's source: its log read into the entries that come next from it.

use super::super::output::{self, Guard, Marks};
use super::super::*;
use super::context;
use super::lines::{ERR, Ln, OUT, Open, Part, pieces, split_lines, usize_of};
use super::long::{Judged, Said, Verdict, judge};
use super::order::{Ranked, Span, exit_key, started_key};
use super::select::Want;
use crate::fault::{self, At, Who};
use bytes::BytesMut;
use execd_jobs::logs::{
    Cursor, GAP, Key, LINE, LongPart, cursor_before_loss, cursor_resume, fragment_resume, gap_cuts,
    gap_upto, given, in_span, item_time, long_part, mark_advance, merge_lt, page_holds, page_reads,
    rewind_owes, vanished_owes,
};
use execd_jobs::logs::{LINE_MAX, after_read, to_come};
use logs_query::Summary;
use std::collections::VecDeque;

/// How much of a job's output one log read takes.
pub(super) const CHUNK: usize = 64 * 1024;

/// The offsets a job's output is held between, as its cell has them published.
pub(super) fn bounds(job: &Job) -> (u64, u64) {
    (job.out_base, job.out_end)
}

/// The key of the line of the run born at `born` that starts at `pos`.
pub(super) fn line_key(marks: &Marks, born: u64, pos: u64) -> Key {
    Key {
        time: item_time(marks.time_at(pos).unwrap_or(born), born),
        job: born,
        pos,
        rank: LINE,
    }
}

/// Where the entries of a run that are not read yet can sort from, and whether one can be at the key itself.
#[derive(Clone, Copy)]
pub(super) enum Bound {
    /// Read through this key: what is unread sorts after it.
    Read(Key),
    /// Still to come from this key on: an entry at it, or after, is to be read, or read again.
    From(Key),
}

impl Bound {
    pub(super) fn key(self) -> Key {
        match self {
            Self::Read(k) | Self::From(k) => k,
        }
    }

    /// An entry at `k` was read.
    pub(super) fn read(&mut self, k: Key) {
        match *self {
            Self::From(from) if merge_lt(&k, &from) => {}
            _ => *self = Self::Read(mark_advance(self.key(), k)),
        }
    }

    /// The entry at `k`, not given, was let go of.
    fn let_go(&mut self, k: Key) {
        if !merge_lt(&self.key(), &k) {
            *self = Self::From(k);
        }
    }
}

/// What comes next from one job.
#[derive(Clone, Copy)]
pub(super) enum Step {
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
pub(super) struct Fin {
    pub(super) code: Option<i32>,
    pub(super) signal: Option<i32>,
    pub(super) oom_killed: Option<bool>,
    pub(super) end_ns: u64,
}

/// [`Src::buf`].
pub(super) type Buf = std::sync::Arc<std::sync::Mutex<BytesMut>>;

/// One job of the query: where its two streams are, what is ready from them, and what it has told.
pub(super) struct Src {
    pub(super) cell: JobCell,
    pub(super) born: u64,
    pub(super) scope: String,
    /// Kept from this request's first read of the output to its end.
    pub(super) pin: std::sync::OnceLock<output::Pin>,
    /// Held by a follow that waits.
    pub(super) watched: Option<output::Watched>,
    /// The memory of the last window, for the next: one for all of a request's sources, which it reads one at a
    /// time, so that a search over many programs holds no more than over one. Kept only while there is more to
    /// read.
    pub(super) buf: Buf,
    /// The job's mark, where the entries carry it: the library's read only ([`super::read`]).
    pub(super) mark: Option<String>,
    /// Its name, or its id when it has none.
    pub(super) job: String,
    pub(super) run: u64,
    /// The next byte to read from the log.
    pub(super) at: u64,
    /// Where a tail's read stops: the job's end when it was found. `u64::MAX` for every other read.
    pub(super) until: u64,
    /// Each stream's resume offset from the cursor: its bytes below are already given.
    pub(super) below: [u64; 2],
    /// For a run the cursor does not name: its entries at or before this key are already given.
    pub(super) after: Option<Key>,
    /// The read's bounds ([`Span`]): an entry outside them is not this read's.
    pub(super) span: Span,
    /// The read is `since` a time and nothing of the run is read: find where to begin first.
    pub(super) seek: Option<u64>,
    /// The log bytes read for this run.
    pub(super) taken: u64,
    /// A page back: its end. Past it only the context still owed to one of its matches is read.
    pub(super) page: Option<Key>,
    /// A page back: where each stream's lines become the first answer's cursor's ([`page_holds`]).
    pub(super) cut_at: [u64; 2],
    /// The first key among the lines still open: an entry to come that [`Src::next`] may not show.
    pub(super) opened: Option<Key>,
    /// [`Src::after`] is where a tail begins, not what was given: a line one of its matches brings from before
    /// it has not been.
    pub(super) by_tail: bool,
    /// Where a stream was read on from inside a line, and where that line begins.
    pub(super) resumed: [Option<(u64, u64)>; 2],
    /// The verdict on the long line a stream is in.
    pub(super) verdict: [Option<Verdict>; 2],
    /// A stream inside a long line a search cannot judge yet: none of it is held, or given.
    pub(super) waiting: [Option<Waiting>; 2],
    /// The run went away with entries of it still to give.
    pub(super) owes: bool,
    pub(super) ready: [VecDeque<Ln>; 2],
    pub(super) open: [Option<Open>; 2],
    /// When the reads of the lines still to be closed were made.
    marks: Marks,
    pub(super) ctx: context::Context,
    /// Where its cursor stood when this answer began.
    pub(super) from: [u64; 2],
    /// The log evicted a stream's bytes: its next bytes up to a newline are the tail of a line whose start is
    /// gone, dropped (the gap says so). `frag` is the offset the cursor keeps meanwhile, so a resume sees the gap again.
    pub(super) skip: [bool; 2],
    pub(super) frag: [u64; 2],
    /// Where the reader was when the log evicted bytes it had not read, until the next line says how far the gap went.
    pub(super) gap_from: Option<u64>,
    /// Where each stream was then, past what it had queued.
    pub(super) lost_at: [u64; 2],
    /// Where the log began when it evicted them: what a skipping stream's cursor keeps once the gap is told.
    pub(super) gap_next: u64,
    /// Gaps to tell: the key and the bytes lost, when that is known.
    /// Each with where the loss began for each stream.
    pub(super) gaps: VecDeque<(Key, Option<u64>, [u64; 2])>,
    pub(super) started: bool,
    pub(super) exited: bool,
    /// The job has ended and every byte of its output is read.
    pub(super) fin: Option<Fin>,
    /// The job was over when this reader looked at it: when found, or when a tail took its end.
    pub(super) over: bool,
    /// When its output was last read, as a tail that took its end saw it.
    pub(super) last_ns: u64,
    pub(super) bound: Bound,
    /// Nothing more to read until the job changes.
    pub(super) dry: bool,
    /// An entry of it has been given, by this read or the cursor's.
    pub(super) gave: bool,
    pub(super) gone: bool,
}

/// A long line still being written that a search waits on.
pub(super) struct Waiting {
    /// The first byte of it not given.
    start: u64,
    line: u64,
    /// Its bytes so far.
    len: u64,
    /// It ended, or outgrew [`LINE_MAX`]: it is read again from `start`.
    over: bool,
}

// Every byte of output the reads of a test took from rings: a test's runtime reads on the test's own thread.
#[cfg(test)]
thread_local!(pub(super) static READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) });

/// `(at, line)` when `at` is inside the line that begins at `line`.
pub(super) fn mid_line(at: u64, line: u64) -> Option<(u64, u64)> {
    (at != line).then_some((at, line))
}

/// Where the line a read cut as beginning at `line` begins: a read from inside one cuts from where it began
/// reading.
fn true_line(resumed: Option<(u64, u64)>, line: u64) -> u64 {
    match resumed {
        Some((at, of)) if at == line => of,
        _ => line,
    }
}

impl Src {
    pub(super) fn new(cell: JobCell, born: u64, scope: String, job: String, run: u64) -> Self {
        Self {
            cell,
            born,
            scope,
            pin: std::sync::OnceLock::new(),
            watched: None,
            buf: Default::default(),
            mark: None,
            job,
            run,
            at: 0,
            until: u64::MAX,
            below: [0; 2],
            after: None,
            span: Span::default(),
            seek: None,
            taken: 0,
            page: None,
            resumed: [None; 2],
            verdict: [None, None],
            waiting: [None, None],
            owes: false,
            by_tail: false,
            opened: None,
            cut_at: [u64::MAX; 2],
            ready: [VecDeque::new(), VecDeque::new()],
            open: [None, None],
            marks: Marks::default(),
            ctx: context::Context::default(),
            from: [0; 2],
            skip: [false; 2],
            frag: [0; 2],
            gap_from: None,
            lost_at: [0; 2],
            gap_next: 0,
            gaps: VecDeque::new(),
            started: false,
            exited: false,
            fin: None,
            over: false,
            last_ns: 0,
            bound: Bound::Read(started_key(born)),
            dry: false,
            gave: false,
            gone: false,
        }
    }

    pub(super) fn line_key(&self, l: &Ln) -> Key {
        Key {
            time: l.ns,
            job: self.born,
            pos: l.start,
            rank: LINE,
        }
    }

    /// A finished run that the cursor left to its mark, and that is not read yet: only reading it says where it
    /// goes on from. (A run still writing is never left out, so it is resumed this way once at most.)
    pub(super) fn back_by_mark(&self) -> bool {
        self.over && self.after.is_some() && self.seek.is_some()
    }

    /// The next entry of this job, or what must be read to know it.
    pub(super) fn next(&self) -> Option<(Key, Step)> {
        if self.gone {
            return self.owes.then_some((self.bound.key(), Step::Lost));
        }
        if !self.started {
            return Some((started_key(self.born), Step::Started));
        }
        let mut best = self.gaps.front().map(|&(k, ..)| (k, Step::Gap));
        for s in 0..2 {
            if let Some(l) = self.ready[s].front() {
                let k = self.line_key(l);
                if best.is_none_or(|(b, _)| merge_lt(&k, &b)) {
                    best = Some((k, Step::Line(s)));
                }
            }
        }
        // A held line may yet be given: nothing after it goes first while its job may still match.
        let held = self.held();
        if best.is_some_and(|(b, _)| held.is_none_or(|h| merge_lt(&b, &h))) {
            return best;
        }
        match self.fin {
            None if !self.dry => {
                let next = self.late().unwrap_or(self.bound.key());
                let at = held.filter(|h| merge_lt(h, &next));
                Some((at.unwrap_or(next), Step::Load))
            }
            Some(f) if !self.exited => Some((exit_key(self.born, f.end_ns), Step::Exited)),
            _ => None,
        }
    }

    /// A line still open that began before the read's end: it is read on for, whatever came after it.
    pub(super) fn late(&self) -> Option<Key> {
        let ceil = self.span.ending(self.page).ceil?;
        self.opened.filter(|k| merge_lt(k, &ceil))
    }

    /// No entry of the run still to be given sorts before this; `None` when there is none to give. A cursor and its
    /// mark go by it: what is only still to be read sorts after what was
    /// ([`after_read`]), and what was let go of is where it was ([`Bound::From`]).
    pub(super) fn to_give(&self) -> Option<Key> {
        let next = self.next().map(|(k, step)| {
            // A held line has not been judged: it is where it is.
            let held = self.held().is_some_and(|h| h == k);
            match self.bound {
                Bound::Read(read) if matches!(step, Step::Load) && !held && k == read => {
                    after_read(k)
                }
                _ => k,
            }
        });
        [next, self.opened]
            .into_iter()
            .flatten()
            .min_by_key(|&k| Ranked(k, ()))
    }

    /// Whether a cursor may say nothing of this run and have it read on by the mark: only on what this reader saw
    /// of it, never on what the job is by now. `next`: [`Src::to_give`]. A run it found running is not over until
    /// it has read its end, whatever has happened since; and "nothing to give" is believed only of a run whose end
    /// it read or gave: one found with no more for now may have written since, at times behind the mark.
    pub(super) fn sealed(&self, next: Option<Key>) -> bool {
        let ended = self.fin.is_some() || self.exited || (self.over && next.is_some());
        // An untold gap is a place only the run's offsets keep.
        ended && self.gap_from.is_none() && self.gaps.is_empty()
    }

    /// The first line held for context that may yet be given.
    fn held(&self) -> Option<Key> {
        self.ctx
            .held
            .iter()
            .filter(|_| self.fin.is_none() && !self.dry)
            .filter_map(|h| {
                h.iter()
                    .map(|l| self.line_key(l))
                    .find(|&k| to_come(k, self.judged_to()))
            })
            .reduce(|a, b| if merge_lt(&b, &a) { b } else { a })
    }

    /// The mark this run was resumed by, under which its lines were judged.
    fn judged_to(&self) -> Option<Key> {
        self.after.filter(|_| !self.by_tail)
    }

    /// Whether a line is one this read is about: the one filter of the forward read and of a tail's scan.
    /// `None`: it is not; else what [`Want::keep`] read of it. `judged` is the verdict on a long line, whose part
    /// `text` is not asked itself.
    pub(super) fn matches(
        &self,
        w: &Want,
        s: usize,
        start: u64,
        key: &Key,
        text: &[u8],
        judged: Option<bool>,
    ) -> Option<Option<Summary>> {
        let held = self.span.ending(self.page).holds(key) && page_holds(start, self.cut_at[s]);
        held.then(|| match judged {
            Some(matched) => matched.then_some(None),
            None => w.keep(&self.job, self.run, s, key.time, text),
        })
        .flatten()
    }

    /// The offset of the first line of stream `s` this reader has not been given.
    pub(super) fn pos(&self, w: &Want, s: usize) -> u64 {
        if !w.stream[s] {
            return self.below[s];
        }
        cursor_before_loss(self.reached(s), self.lost(s))
    }

    /// The offset of the next line of stream `s` to give, whatever was lost before it.
    fn reached(&self, s: usize) -> u64 {
        if self.skip[s] && self.ready[s].is_empty() {
            return self.fragment(s);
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
        if let Some(wait) = &self.waiting[s] {
            return wait.start;
        }
        if let Some(o) = &self.open[s] {
            return o.start;
        }
        self.at.max(self.below[s])
    }

    /// Where the line at [`Src::pos`] begins.
    pub(super) fn line_of(&self, w: &Want, s: usize) -> u64 {
        let pos = self.pos(w, s);
        // Where the cursor was held back before a loss, it is at no line yet known.
        if !w.stream[s] || self.skip[s] || self.reached(s) != pos {
            return pos;
        }
        if let Some(l) = self.ready[s].front().or_else(|| self.ctx.held[s].front()) {
            return l.line;
        }
        if let Some(wait) = &self.waiting[s] {
            return wait.line;
        }
        match &self.open[s] {
            Some(o) => true_line(self.resumed[s], o.line),
            None => true_line(self.resumed[s], pos),
        }
    }

    /// Where stream `s` was when output not yet told was lost: the oldest such loss.
    pub(super) fn lost(&self, s: usize) -> Option<u64> {
        let queued = self.gaps.front().map(|g| g.2[s]);
        queued.or(self.gap_from.map(|_| self.lost_at[s]))
    }

    /// The gap that has to go out before the first line ready on `stream`, when that line is past a loss not yet
    /// told. The keys put a gap before every line after its loss, so `Some` is a bug elsewhere; the loss is told
    /// either way, from where it began to this line when it was not entered yet.
    #[inline]
    pub(super) fn gap_before(&mut self, stream: usize) -> Option<(Key, Option<u64>)> {
        // Asked of every line written: nearly always there is no loss to tell.
        if self.gap_from.is_none() && self.gaps.is_empty() {
            return None;
        }
        let (start, time) = self.ready[stream].front().map(|l| (l.start, l.ns))?;
        if self.lost(stream).is_none_or(|lost| start < lost) {
            return None;
        }
        if let Some((key, bytes, _)) = self.gaps.pop_front() {
            return Some((key, bytes));
        }
        let from = self.gap_from.take()?;
        let key = Key {
            time,
            job: self.born,
            pos: start,
            rank: GAP,
        };
        Some((key, Some(start.saturating_sub(from))))
    }

    /// The context lines owed at [`Src::pos`].
    pub(super) fn owed_at(&self, s: usize) -> u64 {
        let front = self.ready[s].front();
        // Context does not reach across a loss.
        if let Some(lost) = self.lost(s)
            && front.is_none_or(|l| l.start >= lost)
        {
            return 0;
        }
        match front {
            Some(l) => u64::from(l.owed),
            None if !self.ctx.held[s].is_empty() => 0,
            None => self.ctx.owed[s],
        }
    }

    /// The offset kept of stream `s` while it skips the rest of a cut line.
    fn fragment(&self, s: usize) -> u64 {
        fragment_resume(self.frag[s], self.at.max(self.below[s]))
    }

    /// Whether stream `s`'s offset is inside a fragment being skipped whose gap has been told: a cursor taken now
    /// says so, so a resume neither serves the fragment nor tells the gap again.
    pub(super) fn in_fragment(&self, w: &Want, s: usize) -> bool {
        w.stream[s] && self.skip[s] && self.lost(s).is_none()
    }

    /// The gap, told once a line after it has ended. It is entered at the first line in offset order, that one or
    /// one still open ([`gap_upto`]), at the time `time` gives for it, so it sorts before all of them.
    /// From here a skipping stream's cursor is where the log began, with `cut` set, not the offset before
    /// the gap.
    pub(super) fn announce_gap(&mut self, closed: u64, time: impl Fn(u64) -> u64) {
        let Some(from) = self.gap_from.take() else {
            return;
        };
        let open = |s: usize| self.open[s].as_ref().map(|o| o.start);
        let upto = gap_upto(closed, open(OUT), open(ERR));
        let key = Key {
            time: time(upto),
            job: self.born,
            pos: upto,
            rank: GAP,
        };
        if self.after.is_none_or(|m| !given(&key, &m)) && self.span.holds(&key) {
            self.gaps
                .push_back((key, Some(upto.saturating_sub(from)), self.lost_at));
        }
        if !cfg!(feature = "mut_logs_gap_repeats") {
            for s in 0..2 {
                if self.skip[s] {
                    self.frag[s] = self.frag[s].max(self.gap_next);
                }
            }
        }
    }

    /// Whether a page back still has lines of its matches' context to read past its end.
    pub(super) fn owes_context(&self, context: u64) -> bool {
        (0..2).any(|s| {
            let open = self.open[s]
                .as_ref()
                .map(|o| true_line(self.resumed[s], o.line));
            self.ctx.owed[s] > 0 || context > 0 && open.is_some_and(|line| self.ctx.takes(s, line))
        })
    }

    /// Whether it holds output in memory.
    pub(super) fn loaded(&self) -> bool {
        self.ready.iter().any(|r| !r.is_empty())
            || self.ctx.held.iter().any(|h| !h.is_empty())
            || self.open.iter().any(Option::is_some)
    }

    /// Let go of the output held: it is read again from where this reader has got to.
    pub(super) fn release(&mut self, w: &Want) {
        // A gap still to be told is not a place to read again from: it would be found, and told, twice.
        if self.gap_from.is_some() || !self.gaps.is_empty() {
            return;
        }
        // What is let go of unread is still to come.
        let ready = match self.next() {
            Some((k, Step::Line(_))) => Some(k),
            _ => None,
        };
        for k in [ready, self.held(), self.opened].into_iter().flatten() {
            self.bound.let_go(k);
        }
        // A stream skipping an evicted line's fragment holds nothing and keeps its cursor where it is: it asks
        // for nothing to be read again. (Each stream of a lapped log skips until its next byte.)
        let mut again = None;
        for s in 0..2 {
            if w.stream[s] && !self.skip[s] {
                let owed = self.owed_at(s);
                let (at, line) = (self.pos(w, s), self.line_of(w, s));
                self.below[s] = at;
                self.resumed[s] = mid_line(at, line);
                (self.waiting[s], self.verdict[s]) = (None, None);
                self.ctx.cut[s] |= self.ready[s].iter().any(|l| l.cut);
                self.ctx.restart(s, owed);
                again = Some(again.map_or(self.below[s], |a: u64| a.min(self.below[s])));
            }
        }
        self.at = again.unwrap_or(self.at);
        self.ready = [VecDeque::new(), VecDeque::new()];
        self.open = [None, None];
        self.opened = None;
        self.fin = None;
        self.dry = false;
    }

    /// The log evicted what this reader had not read: say so once, and begin at `next`.
    ///
    /// `starts`: for each stream, whether the log knows `next` begins one of its lines (`next` is the log's
    /// base and the evicted bytes of the stream ended on a newline). The reader drops a fragment only when
    /// bytes were lost and the first byte held is not a line start ([`gap_cuts`]).
    pub(super) fn evict(&mut self, w: &Want, next: u64, starts: [bool; 2]) {
        let had: [u64; 2] = [OUT, ERR].map(|s| self.pos(w, s));
        // Where each stream's loss begins: past the lines queued from it, which are still given.
        let lost = [OUT, ERR].map(|s| {
            if !w.stream[s] {
                self.below[s]
            } else if self.skip[s] {
                self.fragment(s)
            } else if let Some(wait) = &self.waiting[s] {
                wait.start
            } else {
                self.open[s]
                    .as_ref()
                    .map_or(self.at.max(self.below[s]), |o| o.start)
            }
        });
        let from = (0..2)
            .filter(|&s| w.stream[s])
            .map(|s| lost[s])
            .min()
            .unwrap_or(self.at);
        for (s, &start) in starts.iter().enumerate() {
            if !w.stream[s] {
                continue;
            }
            let p = had[s];
            self.open[s] = None;
            (self.waiting[s], self.verdict[s]) = (None, None);
            if p < next {
                // Context does not reach across a gap.
                self.ctx.restart(s, 0);
                self.ctx.cut[s] = false;
                if gap_cuts(p, next, start) {
                    if !self.skip[s] {
                        self.skip[s] = true;
                        self.frag[s] = p;
                    }
                } else {
                    self.skip[s] = false;
                }
            }
        }
        if self.gap_from.is_none() {
            (self.gap_from, self.lost_at) = (Some(from), lost);
        }
        self.gap_next = next;
        self.at = next;
    }

    /// One log read. `true`: something was read or decided; `false`: nothing more now. The output's lock is
    /// taken only when the cell's numbers say there is something to do with it, and the cell is looked at again
    /// under it, where its numbers are the log's.
    /// `Err`: output still held could not be read; nothing of this reader has moved past it.
    pub(super) async fn fill(&mut self, w: &Want, piece: usize) -> Result<bool, String> {
        if let Some(since) = self.seek.take() {
            let back = context::lines_back(w.context);
            self.seek(w, since, back).await?;
        }
        if w.searches() {
            fault::point(At::LogsChunk, Who::Execd).await;
        }
        let out = {
            let j = locked(&self.cell);
            if j.removed {
                drop(j);
                self.lose();
                return Ok(false);
            }
            let behind = !matches!(
                cursor_resume(self.at, bounds(&j).0, bounds(&j).1),
                Cursor::Next(_)
            );
            if !behind && self.at >= j.out_end && !(self.fin.is_none() && j.k.ended()) {
                return Ok(false);
            }
            if !behind && self.at >= self.until && self.at < j.out_end {
                return Ok(false);
            }
            j.output.clone()
        };
        let out = out.lock_owned().await;
        let (base, end) = {
            let j = locked(&self.cell);
            if j.removed {
                drop(j);
                self.lose();
                return Ok(false);
            }
            bounds(&j)
        };
        // A cursor past the end was refused at the open; the output never shrinks, so this is a job that restarted
        // from nothing. Begin at what it has. One behind the base is told by the read.
        if let Cursor::Ahead = cursor_resume(self.at, base, end) {
            self.rewind(base, line_key(&self.marks, self.born, base).time);
        }
        let mut progressed = false;
        let stop = end.min(self.until);
        let out = if self.at < stop {
            let max = usize_of(stop - self.at).min(piece);
            let (out, window) = self.read_on(out, self.at, max, stop).await?;
            progressed = true;
            self.taken += window.data.len() as u64;
            // What was there is gone, from here or a hole further on.
            if window.from > self.at {
                // All of it, of a job still writing: where the output goes on is not published yet.
                if window.data.is_empty() && !locked(&self.cell).k.ended() {
                    return Ok(false);
                }
                let starts = if window.data.is_empty() {
                    [true; 2]
                } else {
                    window.starts
                };
                self.evict(w, window.from, starts);
            }
            if window.data.is_empty() {
                out
            } else {
                let parts = self.feed(w, window);
                let out = self.judged(w, out, parts).await?;
                self.note_open();
                out
            }
        } else {
            out
        };
        for s in 0..2 {
            if self.waiting[s].as_ref().is_some_and(|wait| wait.over) {
                self.read_again(s);
            }
        }
        if self.at >= end && self.fin.is_none() {
            let done = {
                let mut j = locked(&self.cell);
                // Over, with its output not known yet: never said to be over here.
                if j.k.ended() && j.unseen {
                    return Err(self.unread());
                }
                // The end as the output's holder left it: a job ends only after its last byte is published.
                (j.k.ended() && self.at >= j.out_end).then(|| {
                    j.stamp_end();
                    Fin {
                        code: j.k.named().1,
                        signal: j.k.signal(),
                        oom_killed: j.oom_killed(),
                        end_ns: j.end_ns,
                    }
                })
            };
            if let Some(fin) = done {
                if self.waiting.iter().any(Option::is_some) {
                    // No more can come: what was waited on can be judged.
                    for s in 0..2 {
                        self.read_again(s);
                    }
                } else {
                    let parts = self.last_parts();
                    self.judged(w, out, parts).await?;
                    self.finish(fin);
                }
                progressed = true;
            }
        }
        Ok(progressed)
    }

    /// One read of the job's output, or why it could not be made.
    pub(super) async fn read(
        &self,
        out: output::Guard,
        offset: u64,
        max: usize,
    ) -> Result<(output::Guard, output::Window), String> {
        self.read_as(out, offset, max, false).await
    }

    /// [`Src::read`] for a scan that goes forward: a full chunk ends where a record does, which may be past
    /// [`CHUNK`]. Nothing at or past `stop` is given.
    pub(super) async fn read_on(
        &self,
        out: output::Guard,
        offset: u64,
        max: usize,
        stop: u64,
    ) -> Result<(output::Guard, output::Window), String> {
        let (out, mut window) = self.read_as(out, offset, max, max == CHUNK).await?;
        window
            .data
            .truncate(usize_of(stop.saturating_sub(window.from)));
        Ok((out, window))
    }

    async fn read_as(
        &self,
        out: output::Guard,
        offset: u64,
        max: usize,
        whole_records: bool,
    ) -> Result<(output::Guard, output::Window), String> {
        let upto = output::Upto::of(&locked(&self.cell));
        self.pin.get_or_init(|| out.pin());
        let into = std::mem::take(&mut *locked(&self.buf));
        match output::read_checked(out, upto, offset, max, whole_records, into).await {
            Some((out, Ok(mut window))) => {
                let data = window.data.split();
                let rest = std::mem::replace(&mut window.data, data);
                if window.from + (window.data.len() as u64) < upto.end {
                    *locked(&self.buf) = rest;
                }
                #[cfg(test)]
                READ.set(READ.get() + window.data.len() as u64);
                Ok((out, window))
            }
            _ => Err(self.unread()),
        }
    }

    /// The read that could not be made, logged, as the answer's error says it.
    pub(super) fn unread(&self) -> String {
        crate::log_warn!("logs: cannot read the output of job {}", self.job);
        format!(
            "cannot read the output of job {} run {}: try again",
            self.job, self.run
        )
    }

    /// Read a stream again from where the long line it waited on was not given. The other stream is not read
    /// again.
    fn read_again(&mut self, s: usize) {
        let Some(wait) = self.waiting[s].take() else {
            return;
        };
        self.below[1 - s] = self.below[1 - s].max(self.at);
        self.below[s] = wait.start;
        self.resumed[s] = mid_line(wait.start, wait.line);
        self.verdict[s] = None;
        self.at = wait.start;
        self.dry = false;
    }

    /// The run is gone: what of it was not given never will be, and the reader is told.
    pub(super) fn lose(&mut self) {
        if !self.gone {
            self.owes = vanished_owes(self.exited);
            self.gone = true;
        }
    }

    /// Read again from the log's first byte, saying a gap of unknown size if bytes before it were dropped.
    pub(super) fn rewind(&mut self, base: u64, time: u64) {
        self.ready = [VecDeque::new(), VecDeque::new()];
        self.open = [None, None];
        (self.waiting, self.verdict, self.resumed) = ([None, None], [None, None], [None; 2]);
        self.skip = [false; 2];
        self.gap_from = None;
        self.below = [base; 2];
        self.at = base;
        if rewind_owes(base) {
            let key = Key {
                // Before every line that will be read: what was read last says nothing of the new output.
                time,
                job: self.born,
                pos: base,
                rank: GAP,
            };
            // Its size is not known here; a resume reads from the start and finds it.
            self.gaps.push_back((key, None, [0; 2]));
        }
    }

    /// Set each stream to begin at the first line of it that can be `since` or later, and `back` lines before
    /// that, scanning nothing before the index's answer but those lines and the start of the first of them.
    pub(super) async fn seek(&mut self, w: &Want, since: u64, back: u64) -> Result<(), String> {
        // Every entry of a run born since then is inside.
        if self.born >= since {
            return Ok(());
        }
        let output = locked(&self.cell).output.clone();
        let (mut hi, mut done) = (0, [false; 2]);
        let mut from = [0u64; 2];
        let mut first = true;
        // Whether each stream begins a line at the lowest place read back to.
        let mut begins = [true; 2];
        // The newlines still to pass going back: the one before the line itself, and one for each line before it.
        let mut need = [back + 1; 2];
        loop {
            let mut out = output.clone().lock_owned().await;
            let upto = output::Upto::of(&locked(&self.cell));
            let base = locked(&self.cell).out_base;
            if first {
                let Some((guard, at)) = output::since(out, upto, since).await else {
                    return Err(self.unread());
                };
                out = guard;
                let at = at.map_err(|_| self.unread())?.min(upto.end);
                // At or before what is held: read from the start, where a dropped byte is a gap.
                if at <= base {
                    return Ok(());
                }
                (hi, from, first) = (at, [at; 2], false);
                done = [!w.stream[0], !w.stream[1]];
            }
            if done == [true; 2] {
                break;
            }
            if hi <= base {
                // Nothing held ended a line of a stream still looked for. If what is held of that stream begins
                // inside a line, no place here is a line's start: read the run from the start, which drops it.
                if (0..2).any(|s| !done[s] && !begins[s]) {
                    return Ok(());
                }
                break;
            }
            let lo = ((hi - 1) / CHUNK as u64 * CHUNK as u64).max(base);
            let (out, window) = self.read(out, lo, usize_of(hi - lo)).await?;
            // Gone under the walk back: read from the start, where a dropped byte is a gap.
            if window.from > lo || window.data.is_empty() {
                return Ok(());
            }
            begins = window.starts;
            let (mut newlines, mut first_byte) = ([const { Vec::new() }; 2], [None; 2]);
            pieces(window.from, window.data, &window.stderr, |s, a, piece| {
                first_byte[s].get_or_insert(a);
                newlines[s].extend(memchr::memchr_iter(b'\n', &piece).map(|i| a + i as u64 + 1));
            });
            for (s, (from, done)) in from.iter_mut().zip(&mut done).enumerate() {
                if *done {
                    continue;
                }
                for &at in newlines[s].iter().rev() {
                    need[s] -= 1;
                    if need[s] == 0 {
                        (*from, *done) = (at, true);
                        break;
                    }
                }
                if *done {
                    continue;
                }
                *from = first_byte[s].unwrap_or(*from);
                // A line begins at `lo`: it is the one looked for when only it is still needed.
                *done = need[s] == 1 && window.starts[s];
            }
            hi = lo;
            drop(out);
            tokio::task::yield_now().await;
        }
        for (s, &at) in from.iter().enumerate() {
            if w.stream[s] {
                self.below[s] = at;
            }
        }
        self.at = (0..2)
            .filter(|&s| w.stream[s])
            .map(|s| self.below[s])
            .min()
            .unwrap_or(0);
        Ok(())
    }

    /// Take in a read. A part of a long line, and what was cut after it, is handed back to be judged first.
    pub(super) fn feed(&mut self, w: &Want, window: output::Window) -> Vec<Part> {
        let output::Window {
            from,
            data,
            stderr,
            marks,
            starts: _,
        } = window;
        let end = from + data.len() as u64;
        let mut later = Vec::new();
        let open = self.open.iter().flatten().map(|o| o.start);
        let waiting = self.waiting.iter().flatten().map(|w| w.start);
        let keep: Vec<u64> = open.chain(waiting).collect();
        self.marks.take(keep, marks);
        pieces(from, data, &stderr, |s, a, piece| {
            self.segment(w, s, a, piece, &mut later);
        });
        self.at = end;
        later
    }

    /// `data`, the bytes of stream `s` from offset `a`.
    fn segment(&mut self, w: &Want, s: usize, mut a: u64, mut data: Bytes, later: &mut Vec<Part>) {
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
        if let Some(wait) = &mut self.waiting[s] {
            wait.len += data.len() as u64;
            wait.over |= memchr::memchr(b'\n', &data).is_some() || wait.len > LINE_MAX;
            return;
        }
        if self.skip[s] {
            match memchr::memchr(b'\n', &data) {
                None => return,
                Some(i) => {
                    self.skip[s] = false;
                    data = data.slice(i + 1..);
                    a += i as u64 + 1;
                }
            }
        }
        let resumed = self.resumed[s];
        let mut open = self.open[s].take();
        split_lines(&mut open, a, data, &mut |start, line, text, partial| {
            let part = Part {
                stream: s,
                start,
                line: true_line(resumed, line),
                text,
                partial,
            };
            if later.is_empty() && !part.long() {
                self.close(w, part, None);
            } else {
                later.push(part);
            }
        });
        self.open[s] = open;
    }

    /// Close the parts a read left, judging each long line once.
    async fn judged(
        &mut self,
        w: &Want,
        mut out: Guard,
        parts: Vec<Part>,
    ) -> Result<Guard, String> {
        let mut dropped = [false; 2];
        // Parts held back to be judged may begin before the one closed first.
        if let Some(first) = parts.iter().map(|p| p.start).min() {
            self.announce_read_gap(first);
        }
        for p in parts {
            let s = p.stream;
            if dropped[s] {
                continue;
            }
            if !p.long() {
                self.close(w, p, None);
                continue;
            }
            let mut message = None;
            if self.verdict[s].as_ref().is_none_or(|v| v.line != p.line) {
                let (born, job, run, line) = (self.born, &self.job, self.run, p.line);
                let (guard, judged) = judge(out, &self.cell, s, line, born, |time, text| {
                    w.keep(job, run, s, time, text).is_some()
                })
                .await
                .map_err(|()| self.unread())?;
                out = guard;
                self.verdict[s] = Some(match judged {
                    Judged::Line(verdict, said) => {
                        message = said;
                        verdict
                    }
                    Judged::Unfinished { len } if w.query.is_some() => {
                        self.waiting[s] = Some(Waiting {
                            start: p.start,
                            line,
                            len,
                            over: false,
                        });
                        self.open[s] = None;
                        dropped[s] = true;
                        continue;
                    }
                    Judged::Unfinished { .. } => Verdict {
                        line,
                        matched: true,
                        too_long: false,
                        level: None,
                    },
                });
            }
            let Some(v) = self.verdict[s].as_ref() else {
                continue;
            };
            match long_part(w.query.is_some(), v.too_long, p.start == p.line) {
                LongPart::Read => {
                    let said = Said {
                        level: v.level.clone(),
                        message: message.filter(|_| p.start == p.line),
                    };
                    let said = (v.matched, Box::new(said));
                    self.close(w, p, Some(said));
                }
                LongPart::Count => self.skip_line(p),
                LongPart::Drop => {}
            }
        }
        Ok(out)
    }

    /// [`Self::announce_gap`], at the time the record read there says.
    fn announce_read_gap(&mut self, closed: u64) {
        let marks = std::mem::take(&mut self.marks);
        let born = self.born;
        self.announce_gap(closed, |at| {
            item_time(marks.time_at(at).unwrap_or(born), born)
        });
        self.marks = marks;
    }

    /// A line a search leaves out, at its first part: queued in its place, to be counted as the merge passes it, so
    /// a cursor taken before then reads it again and one taken after is past it. Context does not reach across it.
    fn skip_line(&mut self, p: Part) {
        let (s, start) = (p.stream, p.start);
        let ns = item_time(self.marks.time_at(start).unwrap_or(self.born), self.born);
        self.announce_read_gap(start);
        let l = Ln {
            stream: s,
            skipped: true,
            seen: false,
            start,
            line: p.line,
            said: None,
            ns,
            partial: false,
            matched: false,
            cut: false,
            owed: u8::try_from(self.ctx.owed[s]).unwrap_or(u8::MAX),
            text: Bytes::new(),
        };
        let key = self.line_key(&l);
        self.bound.read(key);
        let past = self.page.is_some_and(|p| !merge_lt(&key, &p));
        let given = self.after.is_some_and(|m| given(&key, &m));
        if !self.span.holds(&key) || !page_holds(start, self.cut_at[s]) {
            return;
        }
        // Context stops here whoever counts the line: a page or a resume that does not must give the same lines.
        self.ctx.restart(s, 0);
        // Not this answer's to count: past its page, given by an earlier one, or before a tail's oldest match,
        // where it is read only on the way to the lines of context.
        if !past && !given && start >= self.ctx.quiet[s] {
            self.ready[s].push_back(l);
        }
    }

    /// The first key among the lines still to be read on for.
    fn note_open(&mut self) {
        let open = self.open.iter().map(|o| o.as_ref().map(|o| o.start));
        let waiting = self.waiting.iter().map(|w| w.as_ref().map(|w| w.start));
        self.opened = open
            .zip(waiting)
            .enumerate()
            .filter_map(|(s, (o, w))| o.or(w).filter(|&start| page_holds(start, self.cut_at[s])))
            .map(|start| line_key(&self.marks, self.born, start))
            .filter(|&k| to_come(k, self.judged_to()))
            .min_by_key(|&k| Ranked(k, ()));
    }

    /// One line (or part) is whole: time it, drop it if the cursor says it was given, apply the filters, queue it.
    /// `judged`: the verdict on its line and what it says, for a part of a long one.
    fn close(&mut self, w: &Want, p: Part, judged: Option<(bool, Box<Said>)>) {
        let (s, start) = (p.stream, p.start);
        let ns = item_time(self.marks.time_at(start).unwrap_or(self.born), self.born);
        self.announce_read_gap(start);
        let (judged, said) = match judged {
            Some((matched, said)) => (Some(matched), Some(said)),
            None => (None, None),
        };
        let mut l = Ln {
            stream: s,
            skipped: false,
            seen: false,
            start,
            line: p.line,
            said,
            ns,
            partial: p.partial,
            matched: false,
            cut: false,
            owed: 0,
            text: p.text,
        };
        let key = self.line_key(&l);
        self.bound.read(key);
        if !self.span.holds(&key) || !page_holds(start, self.cut_at[s]) {
            return;
        }
        // Past a page's end a line is no match of this page: it is read only as the context of one.
        let past = self.page.is_some_and(|p| !merge_lt(&key, &p));
        // With context, the rest of a line this page already takes goes with it.
        if !(page_reads(past, self.ctx.owed[s]) || w.context > 0 && self.ctx.takes(s, l.line)) {
            self.ctx.restart(s, 0);
            return;
        }
        // What was given is still read through the context, which decides what it brought.
        l.seen = self.after.is_some_and(|m| given(&key, &m));
        let found = self.matches(w, s, start, &key, &l.text, judged);
        let matched = found.is_some();
        // A line of one part says what the query read of it.
        if l.said.is_none() {
            l.said = found.flatten().map(|read| {
                Box::new(Said {
                    level: read.level,
                    message: read.message,
                })
            });
        }
        self.ctx
            .take(w.context, l, matched, self.by_tail, &mut self.ready[s]);
    }

    /// The parts of the unterminated last lines of a job that has ended: they are lines now.
    fn last_parts(&mut self) -> Vec<Part> {
        let mut parts = Vec::new();
        for s in 0..2 {
            if let Some(o) = self.open[s].take() {
                let resumed = self.resumed[s];
                o.end(&mut |start, line, text, partial| {
                    parts.push(Part {
                        stream: s,
                        start,
                        line: true_line(resumed, line),
                        text,
                        partial,
                    });
                });
            }
        }
        parts
    }

    /// The job ended and its output is all read and closed.
    fn finish(&mut self, fin: Fin) {
        // No match can come now: nothing held is owed.
        for s in 0..2 {
            self.ctx.restart(s, 0);
        }
        // No line after it (all of it was dropped): it is told with the end.
        self.opened = None;
        self.announce_gap(self.at, |_| fin.end_ns);
        self.exited |= !in_span(&exit_key(self.born, fin.end_ns), &self.span.floor, None);
        self.fin = Some(fin);
    }
}
