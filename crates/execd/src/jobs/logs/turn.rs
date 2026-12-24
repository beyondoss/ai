//! The time one answer of a search may read, and the turn searches take.

use super::super::*;
use crate::fault::{self, At, Who};
use execd_jobs::logs::{LOADED_POOL, read_piece};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{Semaphore, SemaphorePermit};

/// How long one answer of a search reads before it ends with `more: true` and a cursor to go on from.
// PLACEHOLDER: the number is set after measuring in the smallest sandbox.
pub(crate) const SEARCH_BUDGET: Duration = Duration::from_millis(1000);

/// How long an answer reads before it stops at the first later cursor, whatever it has read again
/// ([`execd_jobs::logs::reread_paid`]): on a slow disk it does not go on to read as much again.
pub(crate) const SEARCH_CAP: Duration = Duration::from_secs(10);

/// The most one answer of a tail with context writes before it ends with `more: true`: context multiplies what
/// [`execd_jobs::logs::TAIL_BYTES`] bounds.
pub(super) const TAIL_ANSWER_BYTES: usize = 1 << 20;

/// How long a search waits for its turn before it is told it cannot be served.
// PLACEHOLDER: set with [`SEARCH_BUDGET`].
pub(crate) const SEARCH_WAIT: Duration = Duration::from_secs(5);

/// The `code` of the error frame a search that got no turn ends with.
pub(crate) const BUSY: &str = "search_busy";

/// Searches run one at a time, in the order they asked: one holds the turn while it reads, and lets go of it
/// while its client takes nothing and while a follow has nothing to read.
pub(super) static TURN: Semaphore = Semaphore::const_new(1);

pub(super) type Turn = SemaphorePermit<'static>;

/// The turn, or `None` after [`SEARCH_WAIT`] (a test's `logs.wait`, in ms) of others holding it.
pub(super) async fn turn() -> Option<Turn> {
    let wait = fault::knob(At::LogsWait, Who::Execd)
        .and_then(|v| v.parse().ok())
        .map_or(SEARCH_WAIT, Duration::from_millis);
    tokio::time::timeout(wait, TURN.acquire()).await.ok()?.ok()
}

/// The turn again, for a search part way through its answer: behind all that wait, and however long that is,
/// since it holds what it has not yet committed.
pub(super) async fn again() -> Option<Turn> {
    TURN.acquire().await.ok()
}

/// [`SEARCH_BUDGET`], or what a test says (`logs.budget`: ms).
pub(super) fn budget() -> Duration {
    fault::knob(At::LogsBudget, Who::Execd)
        .and_then(|v| v.parse().ok())
        .map_or(SEARCH_BUDGET, Duration::from_millis)
}

/// The reads there are now.
static READERS: AtomicU64 = AtomicU64::new(0);

/// A read, counted for as long as it holds this.
pub(super) struct Live;

impl Live {
    pub(super) fn new() -> Self {
        READERS.fetch_add(1, Ordering::Relaxed);
        Self
    }

    /// How much of one of its `runs` runs the next log read takes ([`read_piece`]). The pool is
    /// [`LOADED_POOL`], or what a test says (`logs.pool`: bytes).
    pub(super) fn piece(&self, runs: usize) -> usize {
        let pool = fault::knob(At::LogsPool, Who::Execd)
            .and_then(|v| v.parse().ok())
            .unwrap_or(LOADED_POOL);
        let piece = read_piece(pool, READERS.load(Ordering::Relaxed), runs as u64);
        usize::try_from(piece).unwrap_or(usize::MAX)
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        READERS.fetch_sub(1, Ordering::Relaxed);
    }
}
