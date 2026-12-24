//! The loop that drives a read, until it ends or its caller leaves.

use super::super::*;
use super::answer::{Answer, Failure};
use super::lines::{ERR, OUT};
use super::merge::{Reader, Round};
use super::source::Src;
use super::turn;
use crate::http::Hold;
use execd_jobs::logs::AnswerEnd;
use std::sync::Weak;
use std::time::Instant;

impl Reader {
    /// Take the turn a search reads in, if this is one and it has none. `false`: it was not to be had.
    pub(super) async fn take_turn(&mut self) -> bool {
        if !self.want.searches() || self.turn.is_some() {
            return true;
        }
        self.turn = turn::turn().await;
        // Waiting is not reading: the budget is of the time this search had the turn.
        self.since = Instant::now();
        self.held_since = self.since;
        self.turn.is_some()
    }

    /// A search past its budget that cannot end its answer yet lets those waiting read first.
    async fn yield_turn(&mut self) {
        // A counted read keeps it: another let in now would count beside it.
        if cfg!(feature = "mut_logs_search_keeps_turn")
            || self.want.counted
            || self.held_since.elapsed() < self.budget
        {
            return;
        }
        self.turn = None;
        self.turn = turn::again().await;
        // Its own clock: the answer's budget stays spent, so it ends as soon as it can.
        self.held_since = Instant::now();
    }

    /// A read that holds no output takes no share of what reads load.
    fn uncount(&mut self) {
        if !self.srcs.iter().any(Src::loaded) {
            self.live = None;
        }
    }

    /// Hand over a batch. A reader whose client takes nothing lets go of the output it has loaded, to read it
    /// again when the client takes more; and a search, after as long as its budget, of the turn.
    pub(super) async fn give<A: Answer>(&mut self, out: &mut A, last: bool) -> Result<(), Cut> {
        let mut hand = std::pin::pin!(out.hand(last));
        let stalled = STALLED.min(self.budget);
        if let Ok(sent) = tokio::time::timeout(stalled, &mut hand).await {
            return sent;
        }
        self.let_go();
        if self.turn.is_some() {
            if let Ok(sent) = tokio::time::timeout(self.budget - stalled, &mut hand).await {
                return sent;
            }
            self.turn = None;
        }
        hand.await
    }

    /// Runs let go of the output they hold: what was not given is read again from its place. A run with a gap still
    /// to tell keeps its own, which the gap could not be found again without.
    pub(super) fn let_go(&mut self) {
        if cfg!(feature = "mut_logs_stalled_reader_holds") {
            return;
        }
        for s in &mut self.srcs {
            s.release(&self.want);
        }
        self.queue();
        self.uncount();
    }

    /// The next answer of a follow begins: its budget, and the progress it is measured from.
    pub(super) fn checkpoint(&mut self) {
        self.since = Instant::now();
        (self.read, self.again) = (0, 0);
        self.asked = self.cursor_mark();
        let w = &self.want;
        for s in &mut self.srcs {
            s.from = [OUT, ERR].map(|i| s.pos(w, i));
        }
    }
}

/// How long a hand may wait before the client counts as taking nothing. A client that keeps up takes a batch
/// far sooner, so its reader never reads anything twice.
const STALLED: Duration = Duration::from_millis(100);

/// Run the query until it ends or its caller leaves: a search whose caller is gone stops where it is, its turn
/// let go of, whether or not it had anything to write.
pub(crate) async fn drive<A: Answer>(
    mut r: Reader,
    follow: bool,
    hold: Option<Weak<Hold>>,
    mut out: A,
) -> A {
    let caller = out.caller();
    tokio::select! {
        biased;
        () = caller.closed(), if !cfg!(feature = "mut_logs_search_outlives_caller") => {}
        _ = run(&mut r, follow, hold, &mut out) => {}
    }
    out
}

/// A search that got no turn ends.
pub(super) async fn busy<A: Answer>(out: &mut A) -> Result<(), Cut> {
    out.fail(Failure::Busy);
    out.hand(true).await
}

/// Kept output could not be read: what was given before that is committed, and the answer ends with the error.
/// A tail that was cut off is committed by nothing, as any.
async fn failed<A: Answer>(r: &mut Reader, out: &mut A) -> Result<(), Cut> {
    if !r.tailing {
        r.cursor_frame(out, false, AnswerEnd::Drained);
    }
    out.fail(Failure::Read(r.failed.take().unwrap_or_default()));
    r.give(out, true).await
}

pub(super) async fn run<A: Answer>(
    r: &mut Reader,
    follow: bool,
    hold: Option<Weak<Hold>>,
    out: &mut A,
) -> Result<(), Cut> {
    let ctx = r.ctx.clone();
    let mut changed = ctx.jobs.changed.subscribe();
    // The first answer says the newest line there is when it was asked: later ones are told by the subscription.
    super::super::output::fresh(&ctx, r.srcs.iter().map(|s| s.cell.clone())).await;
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
                out.fail(Failure::Refused(why));
                r.give(out, true).await?;
            }
            return Ok(());
        }
        if over {
            r.settle().await;
        }
        if !r.take_turn().await {
            return busy(out).await;
        }
        if let Some(n) = r.tail.take() {
            r.tailing = true;
            r.find_tail(n).await;
            if r.failed.is_some() {
                return failed(r, out).await;
            }
        }
        loop {
            if !r.take_turn().await {
                return busy(out).await;
            }
            match r.round(out).await {
                Round::Full => {
                    // A tail's one cursor frame ends it.
                    if !r.tailing {
                        r.cursor_frame(out, false, AnswerEnd::Drained);
                    }
                    written += out.held();
                    if r.tailing
                        && !follow
                        && r.want.context > 0
                        && written >= turn::TAIL_ANSWER_BYTES
                    {
                        r.mint_place();
                        r.tail_done();
                        r.cursor_frame(out, true, AnswerEnd::Bytes);
                        r.turn = None;
                        r.give(out, true).await?;
                        return Ok(());
                    }
                    r.give(out, false).await?;
                }
                Round::Drained => break,
                // Not yet: what is done would be done again. The limit and the batch are seen on the next turn.
                Round::Spent if !r.may_stop() => r.yield_turn().await,
                Round::Spent => {
                    r.cursor_frame(out, true, AnswerEnd::Budget);
                    // Others waiting go before it reads on.
                    r.turn = None;
                    if !follow {
                        r.give(out, true).await?;
                        return Ok(());
                    }
                    r.give(out, false).await?;
                    r.checkpoint();
                }
                Round::Limit => {
                    r.cursor_frame(out, true, AnswerEnd::Limit);
                    r.turn = None;
                    r.give(out, true).await?;
                    return Ok(());
                }
                Round::Failed => return failed(r, out).await,
            }
        }
        // Everything is read: nothing from here on needs the turn.
        r.turn = None;
        if r.tailing {
            framed = true;
            r.mint_place();
            r.tail_done();
            if r.page.is_some() {
                r.frame(out, None, AnswerEnd::Drained);
            } else {
                r.cursor_frame(out, true, AnswerEnd::Drained);
            }
            if follow {
                r.give(out, false).await?;
                // Then on from there, as any read: what was written during the tail is next.
                continue;
            }
            r.give(out, true).await?;
            return Ok(());
        }
        // Everything before the end was written, and it has passed: the last cursor frame says so.
        if over && r.all_given() {
            r.range_over = true;
            r.cursor_frame(out, true, AnswerEnd::Drained);
            r.give(out, true).await?;
            return Ok(());
        }
        // A follow's first frame says where it stands, even with nothing yet: its range is fixed from here.
        r.cursor_frame(out, !follow || !framed || behind, AnswerEnd::Drained);
        framed = true;
        behind = false;
        if out.held() > 0 {
            r.give(out, false).await?;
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
        r.uncount();
        // A range that ends: wake for it, however quiet the jobs are.
        let ends = r.until_over().filter(|_| !over);
        // Each job read from now on: its follower looks at every write while this reader is here.
        for s in &mut r.srcs {
            if s.watched.is_none() {
                s.watched = super::super::output::watched(&s.cell);
            }
        }
        tokio::select! {
            _ = changed.changed() => {}
            () = tokio::time::sleep(ends.unwrap_or_default().min(Duration::from_secs(3600))), if ends.is_some() => {}
            due = out.quiet() => {
                due?;
                out.beat();
                r.give(out, false).await?;
            }
        }
        r.checkpoint();
    }
}
