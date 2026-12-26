//! The merge: the jobs of a read, and their entries written in order.

use super::super::*;
use super::answer::Answer;
use super::cursor::{Given, Named, query_hash};
use super::entry::Entry;
use super::lines::{ERR, OUT, STREAMS};
use super::order::{Queued, Span, ZERO, exit_key, started_key};
use super::select::Want;
use super::source::{Fin, Src, Step, bounds, mid_line};
use super::turn;
use crate::fault::{self, At, Who};
use execd_jobs::logs::{
    INDEX_GAP_NS, Key, given, item_time, mark_advance, merge_lt, over_budget, vanished_owes,
};
use logs_query::with_summary;
use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet};
use std::time::Instant;

/// A batch of frames is handed to the connection once it is this big (and ends with a cursor frame).
pub(super) const BATCH: usize = 32 * 1024;

/// A query in progress.
pub(crate) struct Reader {
    pub(super) ctx: Arc<Ctx>,
    /// `Some`: this scope's jobs; `None`: every scope's (`all_scopes`, granted).
    pub(super) scope: Option<String>,
    /// Every entry says its job's mark: the library's read, never the op's.
    pub(super) marks: bool,
    pub(super) want: Want,
    /// [`query_hash`] of this read, as its cursors carry it.
    pub(super) query: u64,
    pub(super) limit: Option<u64>,
    pub(super) sent: u64,
    /// The newest lines asked for, until they are found.
    pub(super) tail: Option<u64>,
    /// A tail's entries are still being written: no cursor frame until they all are.
    pub(super) tailing: bool,
    /// `since` and `until` as resolved, carried by the cursor and `before`.
    pub(super) times: [u64; 2],
    pub(super) span: Span,
    /// This read is a page back, ending here. Whole, it ends with its `before` and gives no cursor.
    pub(super) page: Option<Key>,
    /// A tail that has older lines: the key the page before it ends at, until its token is made.
    pub(super) place: Option<Key>,
    /// The runs still writing at the first answer, which `before` hands from page to page.
    pub(super) cuts: Vec<[u64; 3]>,
    /// A follow of a range whose end has passed: the next cursor frame is the last.
    pub(super) range_over: bool,
    /// What the next frame says of what is older: a token, or that nothing is.
    pub(super) before: Option<Option<String>>,
    /// A tail stopped short (its bytes, a search's budget): the next frame says `more`.
    pub(super) more: bool,
    /// Runs the cursor names that are gone and not yet told.
    pub(super) vanished: Vec<Named>,
    pub(super) srcs: Vec<Src>,
    /// [`Src::buf`].
    buf: super::source::Buf,
    /// Each job's next entry.
    pub(super) heap: BinaryHeap<Reverse<Queued>>,
    pub(super) cin: Given,
    /// Every entry at or before this key was given (but for the runs the cursor names).
    pub(super) mark: Key,
    /// The greatest stamp among the runs found.
    pub(super) seen: u64,
    /// The runs found, those with nothing left to give among them.
    pub(super) known: HashSet<u64>,
    /// Lines a search left out since the last commit, for their size.
    pub(super) skipped: u64,
    /// Something was written since the last cursor frame.
    pub(super) dirty: bool,
    /// When this answer began, and how long a search may read.
    pub(super) since: Instant,
    pub(super) budget: std::time::Duration,
    /// [`turn::SEARCH_CAP`].
    pub(super) cap: std::time::Duration,
    /// The mark of the cursor this answer began from.
    pub(super) asked: Key,
    /// The log bytes this answer read, and those of them read to get back to where the runs it resumed by the
    /// mark were ([`reread_paid`]).
    pub(super) read: u64,
    pub(super) again: u64,
    /// This read, among those sharing what is loaded: from its first load until it holds nothing.
    pub(super) live: Option<turn::Live>,
    /// A search's turn, while it reads.
    pub(super) turn: Option<turn::Turn>,
    /// When the turn was last taken: it is given up again after as long as the budget.
    pub(super) held_since: Instant,
    /// The text of the last time written.
    pub(super) tbuf: (u64, String),
    /// Why kept output could not be read: the read ends here.
    pub(super) failed: Option<String>,
}

pub(super) enum Round {
    /// A batch is full: send it and ask again.
    Full,
    /// Everything read so far is delivered.
    Drained,
    /// The limit was reached.
    Limit,
    /// Output could not be read ([`Reader::failed`]).
    Failed,
    /// Output was read with the search's time budget spent: the answer may end here.
    Spent,
}

impl Reader {
    pub(super) fn new(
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
            more: false,
            vanished: Vec::new(),
            place: None,
            cuts: Vec::new(),
            range_over: false,
            srcs: Vec::new(),
            buf: Default::default(),
            heap: BinaryHeap::new(),
            mark: cin.mark.unwrap_or(ZERO),
            seen: cin.seen,
            cin,
            known: HashSet::new(),
            dirty: false,
            skipped: 0,
            since: Instant::now(),
            budget: turn::budget(),
            cap: turn::SEARCH_CAP,
            asked: ZERO,
            read: 0,
            again: 0,
            turn: None,
            live: None,
            held_since: Instant::now(),
            tbuf: (0, String::new()),
            failed: None,
        }
    }

    /// Read only the range `times` and, for a page back, what is before `before`.
    pub(super) fn bounded(mut self, times: [u64; 2], before: Option<Key>) -> Self {
        self.times = times;
        self.span = Span::new(times);
        self.page = before.or(self.cin.page);
        self.mark = self.cin.mark.unwrap_or(self.span.floor);
        self.asked = self.mark;
        self
    }

    /// Look for jobs of the query that the reader does not have yet, and queue every job's next entry. `Err`: a
    /// cursor past a job's end.
    pub(super) fn discover(&mut self) -> Result<(), String> {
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
            src.buf = self.buf.clone();
            src.mark = self.marks.then(|| j.mark.clone());
            src.span = self.span;
            src.page = self.page;
            src.over = j.k.ended();
            if let Some(&[_, out, err]) = self.cuts.iter().find(|c| c[0] == born) {
                src.cut_at = [out, err];
            }
            self.known.insert(born);
            self.seen = self.seen.max(born);
            match self.cin.open.get(&born).map(Named::left) {
                Some(Some(left)) => {
                    src.started = true;
                    src.gave = true;
                    src.below = left.at;
                    src.resumed = [OUT, ERR].map(|s| mid_line(left.at[s], left.line[s]));
                    src.frag = left.at;
                    src.skip = left.skip;
                    src.exited = left.exited;
                    src.ctx.cut = left.short;
                    src.ctx.owed = left.owed.map(|n| n.min(self.want.context));
                    src.ctx.quiet = left.quiet;
                    for s in 0..2 {
                        if self.want.stream[s] && src.below[s] > bounds(&j).1 {
                            return Err(format!(
                                "the cursor is past the end of job {name} run {}: it is not a position of this job",
                                j.run
                            ));
                        }
                    }
                }
                Some(_) => {}
                // Not named and not new: what is at or before the mark was given.
                None if born <= self.cin.seen => {
                    if j.k.ended() && given(&exit_key(born, j.end_ns), &was) {
                        continue;
                    }
                    src.started = given(&src.bound.key(), &was);
                    src.gave = src.started;
                    src.after = Some(was);
                    // What was read before the mark's time is all at or before the mark.
                    src.seek = Some(was.time);
                    src.bound.read(was);
                }
                None => {}
            }
            // An entry before the range is not this read's.
            src.started |= given(&started_key(born), &self.span.floor);
            src.exited |= j.k.ended() && given(&exit_key(born, j.end_ns), &self.span.floor);
            if self.times[0] > 0 && src.below == [0; 2] && src.skip == [false; 2] {
                src.seek = src.seek.max(Some(self.times[0]));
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
            let given = at.left().is_some_and(|l| l.exited);
            if !there.contains(&born) && !self.known.contains(&born) && vanished_owes(given) {
                self.vanished.push(at);
            } else {
                self.cin.open.insert(born, at);
            }
        }
        self.vanished.sort_by_key(|at| Reverse(at.born()));
        self.queue();
        Ok(())
    }

    pub(super) fn queue(&mut self) {
        self.heap.clear();
        for (i, s) in self.srcs.iter_mut().enumerate() {
            s.dry = false;
            if let Some((k, _)) = s.next() {
                self.heap.push(Reverse(Queued(k, i)));
            }
        }
    }

    /// Keep the runs that hold output within [`execd_jobs::logs::LOADED_MAX`] before `keep` is read: the ones
    /// whose next entry is furthest off let go of theirs.
    pub(super) fn make_room(&mut self, keep: usize) {
        if self.srcs[keep].loaded() {
            return;
        }
        let mut loaded: Vec<Queued> = self
            .srcs
            .iter()
            .enumerate()
            .filter(|(i, s)| *i != keep && s.loaded())
            .map(|(i, s)| Queued(s.next().map_or(s.bound.key(), |n| n.0), i))
            .collect();
        if !over_budget(loaded.len()) {
            return;
        }
        loaded.sort_unstable();
        while over_budget(loaded.len()) {
            let Some(Queued(_, i)) = loaded.pop() else {
                break;
            };
            self.srcs[i].release(&self.want);
        }
    }

    pub(super) fn event<A: Answer>(
        &mut self,
        out: &mut A,
        i: usize,
        kind: &'static str,
        key: Key,
        fin: Option<Fin>,
        bytes: Option<u64>,
    ) {
        let src = &self.srcs[i];
        out.entry(&Entry {
            kind,
            t: &stamp::rfc3339(key.time),
            ns: key.time,
            job: &src.job,
            run: src.run,
            code: fin.map(|f| f.code.unwrap_or(-1)),
            signal: fin.and_then(|f| f.signal),
            oom_killed: fin.and_then(|f| f.oom_killed),
            bytes,
            mark: src.mark.as_deref(),
            scope: self.scope.is_none().then_some(src.scope.as_str()),
            ..Entry::default()
        });
    }

    /// A run that is gone, told once: a `gap` with no size, timed where the reader was.
    pub(super) fn vanished_event<A: Answer>(&mut self, out: &mut A, at: &Named) {
        out.entry(&Entry {
            kind: "gap",
            t: &stamp::rfc3339(item_time(self.mark.time, at.born())),
            ns: item_time(self.mark.time, at.born()),
            job: at.job(),
            run: at.run(),
            mark: at.mark(),
            scope: at.scope(),
            ..Entry::default()
        });
        self.dirty = true;
    }

    /// The first line ready on stream `stream` of job `i`.
    fn line<A: Answer>(&mut self, out: &mut A, i: usize, stream: usize) {
        // A line past a loss never goes out ahead of its gap. The keys see to it; this holds to it, so that
        // whatever breaks that is loud and the loss still told.
        let early = self.srcs[i].gap_before(stream);
        if let Some((key, bytes)) = early {
            let job = &self.srcs[i].job;
            crate::log_error!(
                "logs: a line of job {job} was about to be given before the gap ahead of it"
            );
            debug_assert!(
                early.is_none(),
                "a line of job {job} before its gap: stream {stream}, gap at {}, {bytes:?} bytes",
                key.pos,
            );
            self.event(out, i, "gap", key, None, bytes);
        }
        let src = &mut self.srcs[i];
        let Some(l) = src.ready[stream].pop_front() else {
            return;
        };
        if l.skipped {
            self.skipped += 1;
            return;
        }
        // Lines of one read share its time: the text is made once for a run of them.
        let shows = out.shows();
        if shows && (self.tbuf.0 != l.ns || self.tbuf.1.is_empty()) {
            self.tbuf = (l.ns, stamp::rfc3339(l.ns));
        }
        // Checked before it is taken apart: nearly every line is UTF-8, and this is the faster way to know.
        let line: Cow<'_, str> = match std::str::from_utf8(&l.text) {
            Ok(line) => line.into(),
            Err(_) => String::from_utf8_lossy(&l.text),
        };
        let mut give = |level: Option<&str>, message: Option<&str>| {
            out.entry(&Entry {
                kind: "line",
                t: &self.tbuf.1,
                ns: l.ns,
                job: &src.job,
                run: src.run,
                stream: Some(STREAMS[l.stream]),
                offset: Some(l.start),
                level,
                message,
                matched: l.matched,
                context_cut: l.cut,
                line: Some(line.as_ref().into()),
                partial: l.partial,
                continued: l.start != l.line,
                mark: src.mark.as_deref(),
                scope: self.scope.is_none().then_some(src.scope.as_str()),
                ..Entry::default()
            });
        };
        match &l.said {
            // Already read, so free: a count takes a long line's `level` from it.
            Some(said) => give(said.level.as_deref(), said.message.as_deref()),
            None if !shows => give(None, None),
            None => with_summary(&l.text, give),
        }
        self.sent += 1;
    }

    /// Write the jobs' entries into `out` in order, until it is a batch, the jobs are drained, or the limit.
    pub(super) async fn round<A: Answer>(&mut self, out: &mut A) -> Round {
        while let Some(at) = self.vanished.pop() {
            self.vanished_event(out, &at);
            if out.full() {
                return Round::Full;
            }
        }
        while let Some(Reverse(Queued(queued, i))) = self.heap.pop() {
            let Some((key, step)) = self.srcs[i].next() else {
                continue;
            };
            if merge_lt(&queued, &key) {
                self.heap.push(Reverse(Queued(key, i)));
                continue;
            }
            // Nothing from here on is before the end.
            if self.span.ceil.is_some_and(|c| !merge_lt(&key, &c)) && !matches!(step, Step::Lost) {
                self.heap.push(Reverse(Queued(key, i)));
                return Round::Drained;
            }
            // Past a page's end only the context owed to its matches is given.
            if self.page.is_some_and(|p| !merge_lt(&key, &p))
                && !matches!(step, Step::Line(_) | Step::Lost)
                && !(matches!(step, Step::Load) && self.srcs[i].owes_context(self.want.context))
            {
                continue;
            }
            match step {
                Step::Load => {
                    self.make_room(i);
                    let runs = self.srcs.iter().filter(|s| s.fin.is_none() && !s.dry);
                    let runs = runs.count();
                    let piece = self.live.get_or_insert_with(turn::Live::new).piece(runs);
                    let cell = self.srcs[i].cell.clone();
                    if locked(&cell).unseen {
                        super::super::output::catch_up(&self.ctx, &cell).await;
                    }
                    let src = &mut self.srcs[i];
                    let again = src.back_by_mark();
                    let taken = src.taken;
                    let filled = src.fill(&self.want, piece).await;
                    let taken = src.taken - taken;
                    self.read += taken;
                    if again {
                        self.again += taken;
                    }
                    match filled {
                        Ok(true) => {}
                        Ok(false) => {
                            self.srcs[i].dry = true;
                            fault::point(At::LogsDry, Who::Execd).await;
                        }
                        Err(why) => {
                            self.failed = Some(why);
                            return Round::Failed;
                        }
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
                Step::Line(stream) => self.line(out, i, stream),
            }
            if !matches!(step, Step::Load) {
                self.srcs[i].gave = true;
                self.mark = mark_advance(self.mark, key);
                self.dirty = true;
            }
            if let Some((k, _)) = self.srcs[i].next() {
                self.heap.push(Reverse(Queued(k, i)));
            }
            if matches!(step, Step::Load) && !self.tailing && self.spent() {
                return Round::Spent;
            }
            if self.limit.is_some_and(|n| self.sent >= n) {
                return Round::Limit;
            }
            if out.full() {
                return Round::Full;
            }
        }
        Round::Drained
    }

    pub(super) fn spent(&self) -> bool {
        self.want.searches() && self.since.elapsed() >= self.budget
    }

    /// Read for a count, over `turns` of a search's budget: it takes a search's turn, query or none, and holds it
    /// until it ends, so that one that waits holds nothing it has read.
    pub(crate) fn count(&mut self, turns: u32) {
        self.want.counted = true;
        self.budget = turn::budget() * turns;
    }

    /// The range's end has passed: wait out any batch now being written, whose bytes may be timed before it.
    pub(super) async fn settle(&self) {
        for s in &self.srcs {
            super::super::output::catch_up(&self.ctx, &s.cell).await;
        }
    }

    /// Nothing of the range is still to come: no line that began inside it is still open.
    pub(super) fn all_given(&self) -> bool {
        self.srcs
            .iter()
            .all(|s| s.gone || s.fin.is_some() || s.late().is_none())
    }

    /// How long until the range's end has passed, and every read timed before it is made.
    pub(super) fn until_over(&self) -> Option<Duration> {
        (self.times[1] < u64::MAX).then(|| {
            let at = self.times[1].saturating_add(INDEX_GAP_NS);
            Duration::from_nanos(at.saturating_sub(stamp::now_ns()))
        })
    }

    /// The end of a tail's one batch: from here it reads as any other.
    pub(super) fn tail_done(&mut self) {
        self.tailing = false;
        for s in &mut self.srcs {
            s.until = u64::MAX;
        }
    }
}
