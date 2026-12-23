//! The loop that drives a read, until it ends or its caller leaves.

use super::super::*;
use super::answer::{Answer, Failure};
use super::lines::{ERR, OUT};
use super::merge::{Reader, Round};
use super::turn;
use crate::http::Hold;
use execd_jobs::logs::AnswerEnd;
use std::sync::Weak;
use std::time::Instant;

impl Reader {
    /// Take the turn a search reads in, if this is one and it has none. `false`: it was not to be had.
    pub(super) async fn take_turn(&mut self) -> bool {
        if self.want.query.is_none() || self.turn.is_some() {
            return true;
        }
        self.turn = turn::turn().await;
        // Waiting is not reading: the budget is of the time this search had the turn.
        self.since = Instant::now();
        self.turn.is_some()
    }

    /// Hand over a batch. A search whose client takes nothing for as long as its budget lets go of the turn.
    pub(super) async fn give<A: Answer>(&mut self, out: &mut A, last: bool) -> Result<(), Cut> {
        let mut hand = std::pin::pin!(out.hand(last));
        if self.turn.is_some() {
            if let Ok(sent) = tokio::time::timeout(self.budget, &mut hand).await {
                return sent;
            }
            self.turn = None;
        }
        hand.await
    }

    /// The next answer of a follow begins: its budget, and the progress it is measured from.
    pub(super) fn checkpoint(&mut self) {
        self.since = Instant::now();
        self.moved = false;
        let w = &self.want;
        for s in &mut self.srcs {
            s.from = [OUT, ERR].map(|i| s.pos(w, i));
        }
    }
}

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
    out.hand(true).await
}

pub(super) async fn run<A: Answer>(
    r: &mut Reader,
    follow: bool,
    hold: Option<Weak<Hold>>,
    out: &mut A,
) -> Result<(), Cut> {
    let ctx = r.ctx.clone();
    let mut changed = ctx.jobs.changed.subscribe();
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
                out.hand(true).await?;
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
                        out.hand(true).await?;
                        return Ok(());
                    }
                    r.give(out, false).await?;
                }
                Round::Drained => break,
                // Not yet: what is done would be done again. The limit and the batch are seen on the next turn.
                Round::Spent if !r.may_stop() => {}
                Round::Spent => {
                    r.cursor_frame(out, true, AnswerEnd::Budget);
                    // Others waiting go before it reads on.
                    r.turn = None;
                    if !follow {
                        out.hand(true).await?;
                        return Ok(());
                    }
                    out.hand(false).await?;
                    r.checkpoint();
                }
                Round::Limit => {
                    r.cursor_frame(out, true, AnswerEnd::Limit);
                    r.turn = None;
                    out.hand(true).await?;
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
                out.hand(false).await?;
                // Then on from there, as any read: what was written during the tail is next.
                continue;
            }
            out.hand(true).await?;
            return Ok(());
        }
        // Everything before the end was written, and it has passed: the last cursor frame says so.
        if over && r.all_given() {
            r.range_over = true;
            r.cursor_frame(out, true, AnswerEnd::Drained);
            out.hand(true).await?;
            return Ok(());
        }
        // A follow's first frame says where it stands, even with nothing yet: its range is fixed from here.
        r.cursor_frame(out, !follow || !framed || behind, AnswerEnd::Drained);
        framed = true;
        behind = false;
        if out.held() > 0 {
            out.hand(false).await?;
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
            due = out.quiet() => {
                due?;
                out.beat();
                out.hand(false).await?;
            }
        }
        r.checkpoint();
    }
}
