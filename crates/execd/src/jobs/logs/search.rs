//! Search in the `logs` op: `query=` (the language is `logs_query`, `crates/logs-query/RULES.md`),
//! `context` around its matches, and the time one answer of a search may take. The decisions are
//! `execd_jobs::logs` ([`context_step`], [`context_keeps`], [`execd_jobs::logs::search_stops`]).

use std::collections::VecDeque;
use std::time::Duration;

use bytes::Bytes;
use execd_jobs::logs::{ContextStep, context_keeps, context_step, window_owes};
use logs_query::{Meta, Query, summarize};
use tokio::sync::{Semaphore, SemaphorePermit};

use super::{Ln, STREAMS};
use crate::fault::{self, At, Who};

/// How long one answer of a search reads before it ends with `more: true` and a cursor to go on from.
// PLACEHOLDER: the number is set after measuring in the smallest sandbox.
pub(crate) const SEARCH_BUDGET: Duration = Duration::from_millis(1000);
/// The most `context` may ask.
pub(crate) const CONTEXT_MAX: u64 = 50;
/// The most one answer of a tail with context writes before it ends with `more: true`: context multiplies what
/// [`execd_jobs::logs::TAIL_BYTES`] bounds.
pub(super) const TAIL_ANSWER_BYTES: usize = 8 << 20;
/// How long a search waits for its turn before it is told it cannot be served.
// PLACEHOLDER: set with [`SEARCH_BUDGET`].
pub(crate) const SEARCH_WAIT: Duration = Duration::from_secs(5);
/// The `code` of the error frame a search that got no turn ends with.
pub(crate) const BUSY: &str = "search_busy";

/// Searches run one at a time, in the order they asked: one holds the turn while it reads, and lets go of it
/// while its client takes nothing and while a follow has nothing to read.
static TURN: Semaphore = Semaphore::const_new(1);

pub(super) type Turn = SemaphorePermit<'static>;

/// The turn, or `None` after [`SEARCH_WAIT`] (a test's `logs.wait`, in ms) of others holding it.
pub(super) async fn turn() -> Option<Turn> {
    let wait = fault::knob(At::LogsWait, Who::Execd)
        .and_then(|v| v.parse().ok())
        .map_or(SEARCH_WAIT, Duration::from_millis);
    tokio::time::timeout(wait, TURN.acquire()).await.ok()?.ok()
}

/// [`SEARCH_BUDGET`], or what a test says (`logs.budget`: ms).
pub(super) fn budget() -> Duration {
    fault::knob(At::LogsBudget, Who::Execd)
        .and_then(|v| v.parse().ok())
        .map_or(SEARCH_BUDGET, Duration::from_millis)
}

/// The query as written and parsed; `None` for none.
pub(super) fn parse(text: Option<&str>) -> Result<Option<(String, Query)>, String> {
    let Some(text) = text.filter(|t| !t.is_empty()) else {
        return Ok(None);
    };
    match logs_query::parse(text) {
        Ok(q) => Ok(Some((text.to_owned(), q))),
        Err(e) => Err(e.to_string()),
    }
}

/// Whether the query takes the line of `job`'s `run` on stream `s`, read at `ns`: its exact bytes and its facts.
pub(super) fn matches(q: &Query, job: &str, run: u64, s: usize, ns: u64, text: &[u8]) -> bool {
    let meta = Meta {
        job,
        run,
        stream: STREAMS[s],
        time_ms: i64::try_from(ns / 1_000_000).unwrap_or(i64::MAX),
    };
    q.matches(text, &meta)
}

/// What a line's frame says beside the line: its `level` and `message` where it has them, `match` where context
/// was asked and it is one, `context_cut` where lines before it were let go of for their size.
pub(super) fn write_members(out: &mut Vec<u8>, l: &Ln) {
    let said = summarize(&l.text);
    for (key, value) in [
        (&b",\"level\":"[..], said.level),
        (&b",\"message\":"[..], said.message),
    ] {
        if let Some(v) = value {
            out.extend_from_slice(key);
            let _ = serde_json::to_writer(&mut *out, &v);
        }
    }
    if l.matched {
        out.extend_from_slice(b",\"match\":true");
    }
    if l.cut {
        out.extend_from_slice(b",\"context_cut\":true");
    }
}

/// The context state of one run's two streams.
#[derive(Default)]
pub(super) struct Context {
    /// Lines that may come to precede a match, oldest first, none given. They are read again on a resume.
    pub held: [VecDeque<Ln>; 2],
    bytes: [u64; 2],
    /// The lines still to give after the last match.
    pub owed: [u64; 2],
    /// Held lines were let go of for their size since the last match.
    pub cut: [bool; 2],
    /// A line that begins below this opens no window: a tail counted the matches it gives from here on.
    pub quiet: [u64; 2],
}

impl Context {
    /// The next line of its stream: into `ready` if it is given now, held if it may be, else dropped.
    pub fn take(
        &mut self,
        n: u64,
        mut line: Ln,
        matched: bool,
        by_tail: bool,
        ready: &mut VecDeque<Ln>,
    ) {
        let s = line.stream;
        line.matched = matched && n > 0;
        line.owed = u8::try_from(self.owed[s]).unwrap_or(u8::MAX);
        let (step, owed) = context_step(matched && line.start >= self.quiet[s], self.owed[s], n);
        self.owed[s] = owed;
        match step {
            ContextStep::Open => {
                line.cut = self.cut[s] && (self.held[s].len() as u64) < n;
                for before in self.held[s].drain(..) {
                    if window_owes(by_tail, line.seen, before.seen) {
                        ready.push_back(before);
                    }
                }
                self.bytes[s] = 0;
                self.cut[s] = false;
                if window_owes(by_tail, line.seen, line.seen) {
                    ready.push_back(line);
                }
            }
            ContextStep::Give => {
                if window_owes(by_tail, line.seen, line.seen) {
                    ready.push_back(line);
                }
            }
            ContextStep::Hold if n == 0 => {}
            ContextStep::Hold => {
                // Its own copy: a slice would keep the whole chunk it came in.
                line.text = Bytes::copy_from_slice(&line.text);
                self.bytes[s] += line.text.len() as u64;
                self.held[s].push_back(line);
                loop {
                    let newer = self.held[s].len().saturating_sub(1) as u64;
                    if self.held[s].is_empty() || context_keeps(newer, self.bytes[s], n) {
                        break;
                    }
                    if let Some(old) = self.held[s].pop_front() {
                        self.bytes[s] -= old.text.len() as u64;
                        self.cut[s] = newer < n;
                    }
                }
            }
        }
    }

    /// Stream `s` starts again, owing `owed`: what it held is read again, or is gone.
    pub fn restart(&mut self, s: usize, owed: u64) {
        self.held[s].clear();
        self.bytes[s] = 0;
        self.owed[s] = owed;
    }
}
