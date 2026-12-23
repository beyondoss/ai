//! One job's source: its ring read into the entries that come next from it.

use super::super::output::Output;
use super::super::*;
use super::context;
use super::lines::{ERR, Ln, OUT, Open, pieces, split_lines, usize_of};
use super::order::{Ranked, Span, exit_key, line_key, started_key};
use super::select::Want;
use crate::fault::{self, At, Who};
use execd_jobs::logs::{
    Cursor, GAP, Key, LINE, cursor_resume, gap_cuts, given, in_span, item_time, mark_advance,
    merge_lt, page_holds, page_reads, rewind_owes, vanished_owes,
};
use logs_query::Summary;
use std::collections::VecDeque;

/// How much of a job's output one ring read takes.
pub(super) const CHUNK: usize = 64 * 1024;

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
    pub(super) end_ns: u64,
}

/// One job of the query: where its two streams are, what is ready from them, and what it has told.
pub(super) struct Src {
    pub(super) cell: JobCell,
    pub(super) born: u64,
    pub(super) scope: String,
    /// The job's mark, where the entries carry it: the library's read only ([`super::read`]).
    pub(super) mark: Option<String>,
    /// Its name, or its id when it has none.
    pub(super) job: String,
    pub(super) run: u64,
    /// The next byte to read from the ring.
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
    /// A page back: its end. Past it only the context still owed to one of its matches is read.
    pub(super) page: Option<Key>,
    /// A page back: where each stream's lines become the first answer's cursor's ([`page_holds`]).
    pub(super) cut_at: [u64; 2],
    /// The first key among the lines still open: an entry to come that [`Src::next`] may not show.
    pub(super) opened: Option<Key>,
    /// [`Src::after`] is where a tail begins, not what was given: a line one of its matches brings from before
    /// it has not been.
    pub(super) by_tail: bool,
    /// The run went away with entries of it still to give.
    pub(super) owes: bool,
    pub(super) ready: [VecDeque<Ln>; 2],
    pub(super) open: [Option<Open>; 2],
    pub(super) ctx: context::Context,
    /// Where its cursor stood when this answer began.
    pub(super) from: [u64; 2],
    /// A line of it past the mark was read.
    pub(super) fresh: bool,
    /// The ring evicted a stream's bytes: its next bytes up to a newline are the tail of a line whose start is
    /// gone, dropped (the gap says so). `frag` is the offset the cursor keeps meanwhile, so a resume sees the gap again.
    pub(super) skip: [bool; 2],
    pub(super) frag: [u64; 2],
    /// A byte of the stream was seen while it was skipping: its fragment is real (and the cursor keeps `frag`).
    pub(super) saw: [bool; 2],
    /// Where the reader was when the ring evicted bytes it had not read, until the next line says how far the gap went.
    pub(super) gap_from: Option<u64>,
    /// Where the ring began when it evicted them: what a skipping stream's cursor keeps once the gap is told.
    pub(super) gap_next: u64,
    /// Gaps to tell: the key and the bytes lost, when that is known.
    pub(super) gaps: VecDeque<(Key, Option<u64>)>,
    pub(super) started: bool,
    pub(super) exited: bool,
    /// The job has ended and every byte of its output is read.
    pub(super) fin: Option<Fin>,
    /// The key no unread entry of the output sorts before.
    pub(super) bound: Key,
    /// Nothing more to read until the job changes.
    pub(super) dry: bool,
    /// An entry of it has been given, by this read or the cursor's.
    pub(super) gave: bool,
    pub(super) gone: bool,
}

impl Src {
    pub(super) fn new(cell: JobCell, born: u64, scope: String, job: String, run: u64) -> Self {
        Self {
            cell,
            born,
            scope,
            mark: None,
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
            ctx: context::Context::default(),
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

    pub(super) fn line_key(&self, l: &Ln) -> Key {
        Key {
            time: l.ns,
            job: self.born,
            pos: l.start,
            rank: LINE,
        }
    }

    /// The next entry of this job, or what must be read to know it.
    pub(super) fn next(&self) -> Option<(Key, Step)> {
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
    pub(super) fn late(&self) -> Option<Key> {
        let ceil = self.span.ending(self.page).ceil?;
        self.opened.filter(|k| merge_lt(k, &ceil))
    }

    /// No entry of the run still to be given sorts before this; `None` when there is none to give.
    pub(super) fn pending(&self) -> Option<Key> {
        [self.next().map(|n| n.0), self.opened]
            .into_iter()
            .flatten()
            .min_by_key(|&k| Ranked(k, ()))
    }

    /// Whether a line is one this read is about: the one filter of the forward read and of a tail's scan.
    /// `None`: it is not; else what [`Want::keep`] read of it.
    pub(super) fn matches(
        &self,
        w: &Want,
        s: usize,
        start: u64,
        key: &Key,
        text: &[u8],
    ) -> Option<Option<Summary>> {
        let held = self.span.ending(self.page).holds(key) && page_holds(start, self.cut_at[s]);
        held.then(|| w.keep(&self.job, self.run, s, key.time, text))
            .flatten()
    }

    /// The offset of the first line of stream `s` this reader has not been given.
    pub(super) fn pos(&self, w: &Want, s: usize) -> u64 {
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
    pub(super) fn owed_at(&self, s: usize) -> u64 {
        match self.ready[s].front() {
            Some(l) => u64::from(l.owed),
            None if !self.ctx.held[s].is_empty() => 0,
            None => self.ctx.owed[s],
        }
    }

    /// Whether stream `s`'s offset is inside a fragment being skipped whose gap has been told: a cursor taken now
    /// says so, so a resume neither serves the fragment nor tells the gap again.
    pub(super) fn in_fragment(&self, w: &Want, s: usize) -> bool {
        w.stream[s] && self.skip[s] && self.gap_from.is_none()
    }

    /// The gap, told once the first line after it is known (`upto`: where that line starts, `time`: when it was
    /// read). From here a skipping stream's cursor is where the ring began, with `cut` set, not the offset before
    /// the gap.
    pub(super) fn announce_gap(&mut self, upto: u64, time: u64) {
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
    pub(super) fn loaded(&self) -> bool {
        self.ready.iter().any(|r| !r.is_empty())
            || self.ctx.held.iter().any(|h| !h.is_empty())
            || self.open.iter().any(Option::is_some)
    }

    /// Let go of the output held: it is read again from where this reader has got to.
    pub(super) fn release(&mut self, w: &Want) {
        // A gap still to be told is not a place to read again from.
        if self.gap_from.is_some() {
            return;
        }
        if let Some(k) = self.pending() {
            self.bound = k;
        }
        // A stream skipping an evicted line's fragment holds nothing and keeps its cursor where it is: it asks
        // for nothing to be read again. (Each stream of a lapped ring skips until its next byte.)
        let mut again = None;
        for s in 0..2 {
            if w.stream[s] && !self.skip[s] {
                let owed = self.owed_at(s);
                self.below[s] = self.pos(w, s);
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

    /// The ring evicted what this reader had not read: say so once, and begin at `next`.
    ///
    /// `starts`: for each stream, whether the ring knows `next` begins one of its lines (`next` is the ring's
    /// base and the evicted bytes of the stream ended on a newline). The reader drops a fragment only when
    /// bytes were lost and the first byte held is not a line start ([`gap_cuts`]).
    pub(super) fn evict(&mut self, w: &Want, next: u64, starts: [bool; 2]) {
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
    pub(super) fn line_starts(out: &Output, at: u64) -> [bool; 2] {
        [OUT, ERR].map(|s| at == out.ring.base && out.ring.line_start(s == ERR))
    }

    /// One ring read. `true`: something was read or decided; `false`: nothing more now. The output's lock is
    /// taken only when the cell's numbers say there is something to do with it, and the cell is looked at again
    /// under it, where its numbers are the ring's.
    /// `Err`: output still held could not be read; nothing of this reader has moved past it.
    pub(super) async fn fill(&mut self, w: &Want) -> Result<bool, String> {
        if let Some(since) = self.seek.take() {
            self.seek(w, since).await?;
        }
        if w.query.is_some() {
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
                cursor_resume(self.at, j.out_base, j.out_end),
                Cursor::Next(_)
            );
            if !behind && self.at >= j.out_end && !(self.fin.is_none() && j.k.ended()) {
                drop(j);
                self.caught_up();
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
            let (out, (from, data, ranges)) = self.read(out, self.at, max).await?;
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
        Ok(progressed)
    }

    /// One read of the job's output, or why it could not be made.
    pub(super) async fn read(
        &self,
        out: output::Guard,
        offset: u64,
        max: usize,
    ) -> Result<(output::Guard, output::Window), String> {
        match output::read_checked(out, offset, max).await {
            Some((out, Ok(window))) => Ok((out, window)),
            _ => {
                crate::log_warn!("logs: cannot read the output of job {}", self.job);
                Err(format!(
                    "cannot read the output of job {} run {}: try again",
                    self.job, self.run
                ))
            }
        }
    }

    /// The run is gone: what of it was not given never will be, and the reader is told.
    pub(super) fn lose(&mut self) {
        if !self.gone {
            self.owes = vanished_owes(self.exited);
            self.gone = true;
        }
    }

    /// Read again from the ring's first byte, saying a gap of unknown size if bytes before it were dropped.
    pub(super) fn rewind(&mut self, base: u64) {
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
    pub(super) async fn seek(&mut self, w: &Want, since: u64) -> Result<(), String> {
        // Every entry of a run born since then is inside.
        if self.born >= since {
            return Ok(());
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
                    return Ok(());
                }
                (hi, from, first) = (at, [at; 2], false);
                done = [!w.stream[0], !w.stream[1]];
            }
            if hi <= base || done == [true; 2] {
                break;
            }
            let lo = ((hi - 1) / CHUNK as u64 * CHUNK as u64).max(base);
            let (out, (read, data, ranges)) = self.read(out, lo, usize_of(hi - lo)).await?;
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
        Ok(())
    }

    /// Caught up, and a stream that has shown no byte since the eviction has no fragment to drop (the ring
    /// holds nothing of it): what it writes next is a whole line, and its cursor is where the reader is.
    pub(super) fn caught_up(&mut self) {
        for s in 0..2 {
            if self.skip[s] && !self.saw[s] {
                self.skip[s] = false;
            }
        }
    }

    pub(super) fn feed(
        &mut self,
        t: &Times,
        w: &Want,
        from: u64,
        data: Vec<u8>,
        ranges: &[(u64, u64)],
    ) {
        let end = from + data.len() as u64;
        pieces(from, data, ranges, |s, a, piece| {
            self.segment(t, w, s, a, piece);
        });
        self.at = end;
    }

    /// `data`, the bytes of stream `s` from offset `a`.
    pub(super) fn segment(&mut self, t: &Times, w: &Want, s: usize, mut a: u64, mut data: Bytes) {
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
    pub(super) fn close(
        &mut self,
        t: &Times,
        w: &Want,
        s: usize,
        start: u64,
        text: Bytes,
        partial: bool,
    ) {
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
            said: None,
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
        let found = self.matches(w, s, start, &key, &l.text);
        let matched = found.is_some();
        l.said = found.flatten().map(Box::new);
        self.ctx
            .take(w.context, l, matched, self.by_tail, &mut self.ready[s]);
    }

    /// The job ended and its output is all read: an unterminated last line is a line now.
    pub(super) fn finish(&mut self, t: &Times, w: &Want, fin: Fin) {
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
