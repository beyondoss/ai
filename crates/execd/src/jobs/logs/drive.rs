//! The loop that drives a read, until it ends or its caller leaves.

use super::super::*;
use super::lines::{ERR, OUT};
use super::merge::BATCH;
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

    /// Send a batch. A search whose client takes nothing for as long as its budget lets go of the turn.
    pub(super) async fn give(&mut self, sink: &mut Sink, batch: Bytes) -> Result<(), Cut> {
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
pub(super) async fn drive(mut r: Reader, follow: bool, hold: Option<Weak<Hold>>, mut sink: Sink) {
    let caller = sink.caller();
    tokio::select! {
        biased;
        () = caller.closed(), if !cfg!(feature = "mut_logs_search_outlives_caller") => {}
        _ = run(&mut r, follow, hold, &mut sink) => {}
    }
}

/// The frame a search that got no turn ends with.
pub(super) async fn busy(sink: &mut Sink) -> Result<(), Cut> {
    let frame = json!({ "error": "another search is running: try again", "code": turn::BUSY });
    sink.put_final(frame::json(&frame)).await
}

pub(super) async fn run(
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
                        && written >= turn::TAIL_ANSWER_BYTES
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
            r.range_over = true;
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

pub(super) fn take(out: &mut Vec<u8>) -> Bytes {
    Bytes::from(std::mem::replace(out, Vec::with_capacity(BATCH + 4096)))
}
