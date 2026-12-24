//! History to verdict: one function per promise of `crates/execd/docs/PROMISES.md`.
//!
//! An operation with no answer may or may not have happened. Each function accuses only when no
//! possibility explains what was seen. Promises marked "after calm" read only what was seen after
//! [`Event::Settled`], and are listed as not judged when the history has something for them to
//! judge and no such sight of it.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use crate::history::{
    Answer, Event, Fault, GRANTED, History, Leftover, Line, Meta, Op, PointFault, QUEUED, Row,
    SYNCED, SYNCING, Witness,
};
use crate::register::{Act, Does, Found, MAX_STATES, search};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Promise {
    P1,
    P2,
    P3,
    P4,
    P5,
    P6,
    P7,
    P8,
    P9,
    P10,
    P11,
    P12,
}

/// The status of a terminal whose output could no longer be kept.
const SPOOL_FAILED: i32 = 74;
/// The status of a job whose own was seen by no one.
const LOST: i32 = -1;

/// A lease longer than any settle bound.
const LONG_LEASE_MS: u64 = 60_000;

/// A broken promise, with the places in the history that show it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    pub promise: Promise,
    pub events: Vec<usize>,
    pub what: String,
}

#[derive(Debug, Default)]
pub struct Verdict {
    pub violations: Vec<Violation>,
    /// Too many possibilities to decide within the bound: not a pass, and counted.
    pub too_ambiguous: Vec<(Promise, String)>,
    /// The history lacks what would decide it.
    pub not_judged: BTreeSet<Promise>,
    /// Events no run of execd produces: the director's fault, and nothing is trusted.
    pub malformed: Vec<String>,
}

impl Verdict {
    /// Every promise was judged, and held.
    pub fn passed(&self) -> bool {
        self.violations.is_empty()
            && self.too_ambiguous.is_empty()
            && self.not_judged.is_empty()
            && self.malformed.is_empty()
    }

    pub fn broke(&self, p: Promise) -> bool {
        self.violations.iter().any(|v| v.promise == p)
    }

    fn accuse(&mut self, promise: Promise, events: Vec<usize>, what: impl Into<String>) {
        self.violations.push(Violation {
            promise,
            events,
            what: what.into(),
        });
    }
}

/// One operation, with where it was sent and answered.
struct Call<'h> {
    id: u32,
    sent: usize,
    scope: &'h str,
    op: &'h Op,
    answer: Option<(usize, &'h Answer)>,
}

impl Call<'_> {
    fn ok(&self) -> bool {
        !matches!(self.answer, None | Some((_, Answer::Error { .. })))
    }
}

struct Index<'h> {
    h: &'h History,
    calls: Vec<Call<'h>>,
    seen: Vec<(usize, &'h Witness)>,
    settled: Option<usize>,
    /// The points reached, by name and operation.
    points: Vec<(usize, &'h str, Option<u32>)>,
    /// Where each client that left did.
    left: BTreeMap<u32, usize>,
    /// Where the power was lost.
    losses: Vec<usize>,
    /// Every fault and injected failure, in order.
    faults: Vec<usize>,
    /// execd was ended or started again, and nothing else went wrong: no job's status is lost to that.
    restarted_only: bool,
    /// Where execd was ended, or ended: nothing it was doing goes on past one.
    deaths: Vec<usize>,
    /// Where execd was killed, or lost its power: it finished nothing first, as a graceful restart does.
    killed: Vec<usize>,
    /// What a sent path names on disk, where a witness saw it name something else.
    files: BTreeMap<(u32, &'h str), &'h str>,
}

/// The writes a job's output reaches its log by: a segment made, its header, a record.
const LOG_WRITES: [&str; 3] = ["log.create", "log.header", "log.append"];

/// The points the output keeper reaches itself: a death at one is the keeper's, not execd's.
const KEEPER_POINTS: [&str; 7] = [
    "keeper.exec",
    "keeper.verdict",
    "log.create",
    "log.header",
    "log.append",
    "log.unlink",
    "term.status",
];

impl<'h> Index<'h> {
    fn new(h: &'h History, v: &mut Verdict) -> Self {
        let mut calls: Vec<Call<'h>> = Vec::new();
        let mut ids: BTreeMap<u32, usize> = BTreeMap::new();
        let mut left = BTreeMap::new();
        let (mut seen, mut settled) = (Vec::new(), None);
        let (mut points, mut losses, mut faults) = (Vec::new(), Vec::new(), Vec::new());
        let mut files = BTreeMap::new();
        let mut deaths = Vec::new();
        let mut killed = Vec::new();
        let (mut restarted, mut otherwise) = (false, false);
        for (at, event) in h.events.iter().enumerate() {
            match event {
                Event::Sent { id, scope, op } => {
                    if ids.insert(*id, calls.len()).is_some() {
                        v.malformed
                            .push(format!("event {at}: operation {id} sent twice"));
                    }
                    calls.push(Call {
                        id: *id,
                        sent: at,
                        scope,
                        op,
                        answer: None,
                    });
                }
                Event::Answered { id, answer } => {
                    match ids.get(id).and_then(|i| calls.get_mut(*i)) {
                        Some(c) if c.answer.is_none() && !left.contains_key(id) => {
                            if !answers(c.op, answer) {
                                v.malformed
                                    .push(format!("event {at}: not an answer to {:?}", c.op));
                            }
                            c.answer = Some((at, answer));
                        }
                        _ => v.malformed.push(format!(
                            "event {at}: an answer operation {id} is not waiting for"
                        )),
                    }
                }
                Event::Left { id } => {
                    left.insert(*id, at);
                }
                Event::Witness(w) => {
                    if let Witness::Resolved { id, path, file } = w {
                        files.insert((*id, path.as_str()), file.as_str());
                    }
                    if *w == Witness::ExecdDied {
                        deaths.push(at);
                    }
                    seen.push((at, w));
                }
                Event::Settled => settled = Some(at),
                Event::Point { name, id } => points.push((at, name.as_str(), *id)),
                Event::Injected { fault, .. } => {
                    faults.push(at);
                    otherwise = true;
                    if *fault == PointFault::Die {
                        deaths.push(at);
                        killed.push(at);
                    }
                }
                Event::Fault(fault) => {
                    faults.push(at);
                    let restart = matches!(fault, Fault::KillExecd | Fault::RestartExecd);
                    restarted |= restart;
                    otherwise |= !restart;
                    if fault.loses_power() {
                        losses.push(at);
                    }
                    if fault.ends_execd() {
                        killed.push(at);
                    }
                    if fault.ends_execd() || *fault == Fault::RestartExecd {
                        deaths.push(at);
                    }
                }
                Event::Calm => {}
            }
        }
        // An answer to a request sent before execd died was made before it died, whenever it was read.
        for c in &mut calls {
            if let Some((at, _)) = &mut c.answer
                && let Some(d) = deaths.iter().find(|d| (c.sent + 1..*at).contains(d))
            {
                *at = d - 1;
            }
        }
        Self {
            h,
            calls,
            seen,
            settled,
            points,
            left,
            losses,
            faults,
            restarted_only: restarted && !otherwise,
            deaths,
            killed,
            files,
        }
    }

    /// The file operation `id` names by `path`.
    fn file(&self, id: u32, path: &'h str) -> &'h str {
        self.files.get(&(id, path)).copied().unwrap_or(path)
    }

    /// Whether what the ledger held at event `at` is still held after every later power loss. `claim`:
    /// a keyed start's, which is synced before anything is spawned. Any other change is held once a sync
    /// pass that began after it has ended: a slow pass under way at the time does not cover it.
    fn kept_through_loss(&self, at: usize, claim: bool) -> bool {
        self.losses.iter().filter(|l| **l > at).all(|l| {
            let mut began = false;
            self.h.ledger_durable
                && (claim
                    || self.points.iter().any(|(p, name, _)| {
                        began |= *name == SYNCING && *p > at && p < l;
                        began && *name == SYNCED && p < l
                    }))
        })
    }

    /// Whether `run`'s terminal is one execd said it gave up on, so that output it had not yet kept was
    /// dropped. Its spool could not be written: the command was killed and its status is
    /// [`SPOOL_FAILED`] (Q6). Or its keeper died at that write, and the status is the lost one.
    fn output_dropped(&self, run: &str) -> bool {
        let listed = |code| {
            self.calls.iter().any(|c| {
                matches!(c.answer, Some((_, Answer::Rows(rows)))
                    if rows.iter().any(|r| r.run == run && r.ended == Some(code)))
            })
        };
        self.h.events.iter().any(|e| match e {
            Event::Injected { point, fault, .. } => match fault {
                PointFault::Hold => false,
                // A death at an earlier write is [`Self::lost_with_its_keeper`]'s to judge.
                PointFault::Die => point == "log.append" && listed(LOST),
                _ => LOG_WRITES.contains(&point.as_str()) && listed(SPOOL_FAILED),
            },
            _ => false,
        })
    }

    /// Whether the keeper that held `run` (of the incarnation in `span`) died, and the job was listed as
    /// lost: what the keeper had not yet written went with it. Excuses only an end told over a gap. A
    /// job that ran only after the death was never that keeper's.
    fn lost_with_its_keeper(&self, run: &str, span: &Range<usize>) -> bool {
        // Held: that keeper was asked to spawn it, or it was already seen running. A job's first record
        // can come in after the death its keeper was told to die.
        let held = |died: usize| {
            let spawned = self.points.iter().any(|(at, name, id)| {
                *at < died
                    && *name == "keeper.exec"
                    && self.calls.iter().any(|c| {
                        Some(c.id) == *id
                            && span.contains(&c.sent)
                            && matches!(c.op, Op::Start { run: r, .. } if r == run)
                    })
            });
            spawned
                || self.seen.iter().any(|(at, w)| {
                    *at < died
                        && span.contains(at)
                        && matches!(w, Witness::Ran { run: r, .. } | Witness::Wrote { run: r, .. } if r == run)
                })
        };
        self.h.events.iter().enumerate().any(|(died, e)| {
            matches!(e, Event::Injected { point, fault: PointFault::Die, .. }
                if KEEPER_POINTS.contains(&point.as_str()))
                && held(died)
        }) && self.calls.iter().any(|c| {
            matches!(c.answer, Some((_, Answer::Rows(rows)))
                if rows.iter().any(|r| r.run == run && r.ended == Some(LOST)))
        })
    }

    /// Whether the first power cut after `run` wrote found its ended row on the disk. Only that one counts:
    /// a row that first cut did not find was written by the boot after it, and says what the cut took.
    fn row_was_on_disk(&self, run: &str, now: usize) -> bool {
        let wrote = self
            .seen
            .iter()
            .find(|(_, w)| matches!(w, Witness::Wrote { run: r, .. } if r == run));
        let Some(cut) = wrote.and_then(|(at, _)| self.losses.iter().find(|l| *l > at)) else {
            return false;
        };
        let found = self.seen.iter().find_map(|(at, w)| match w {
            Witness::DurableEnded { runs } if at > cut => Some(runs),
            _ => None,
        });
        *cut < now && found.is_some_and(|runs| runs.iter().any(|r| r == run))
    }

    /// Whether `run` came back lost from a death that found its start unanswered: execd died between the claim
    /// and the group's save (K9, K11), the restart listed the job as lost and took its spool, and such a row
    /// promises no output however long it has been on the disk.
    fn lost_in_its_start(&self, run: &str) -> bool {
        let starts = || {
            self.calls
                .iter()
                .filter(move |c| matches!(c.op, Op::Start { run: r, .. } if r == run))
        };
        let listed_lost = self.calls.iter().any(|c| {
            matches!(c.answer, Some((_, Answer::Rows(rows)))
                if rows.iter().any(|r| r.run == run && r.ended == Some(LOST)))
        });
        // An answer to a start sent before a death was made before it, whenever it was read.
        listed_lost
            && self.deaths.iter().any(|d| {
                starts().any(|c| c.sent < *d)
                    && !starts().any(|c| {
                        c.sent < *d && matches!(c.answer, Some((_, Answer::Started { .. })))
                    })
            })
    }

    /// Whether a sync was made to fail in this run.
    fn sync_failed(&self) -> bool {
        self.h.events.iter().any(|e| {
            matches!(e, Event::Injected { point, fault, .. }
                if point.contains("fsync") && *fault != PointFault::Hold)
        })
    }

    /// Whether a power cut before the answer at `now` may have taken the end of `run`'s output, in the one
    /// window ARCHITECTURE.md states: the job's ended row was not on the disk at the cut (by what the syncs had
    /// recorded), and it came back lost (-1). The row is written only once the output is synced, so a job
    /// that has its row on the disk has its output there too.
    fn cut_took_tail(&self, run: &str, since: usize, now: usize) -> bool {
        self.losses
            .iter()
            .filter(|l| (since..now).contains(*l))
            .any(|l| {
                let on_disk = self.seen.iter().find_map(|(at, w)| match w {
                    Witness::DurableEnded { runs } if at > l => Some(runs),
                    _ => None,
                });
                on_disk.is_some_and(|runs| !runs.iter().any(|r| r == run))
                    && self.calls.iter().any(|c| {
                        matches!(c.answer, Some((a, Answer::Rows(rows)))
                        if a > *l && rows.iter().any(|r| r.run == run && r.ended == Some(-1)))
                    })
            })
    }

    /// Whether `run`'s removal was answered and its row never written, and execd ended before event `now`: the
    /// one way a removed job comes back (ARCHITECTURE.md, "What a machine crash keeps"). The append was
    /// refused, or every sync was and with it the table's rewrite, no later write of the ledger succeeded, and
    /// execd died. Its output went with the removal.
    fn removal_not_saved(&self, run: &str, now: usize) -> bool {
        let events = &self.h.events;
        self.calls.iter().any(|c| {
            if !(self.removes(c, run) && c.ok()) {
                return false;
            }
            let refused = events.iter().enumerate().find_map(|(at, e)| match e {
                Event::Injected { id, point, fault }
                    if *id == c.id && point == "ledger.append" && *fault != PointFault::Hold =>
                {
                    Some((
                        at,
                        matches!(fault, PointFault::FailStays | PointFault::FullStays),
                    ))
                }
                Event::Injected {
                    point,
                    fault: PointFault::FailStays | PointFault::FullStays,
                    ..
                } if point == "fsync" => Some((at.max(c.sent), true)),
                _ => None,
            });
            refused.is_some_and(|(at, stays)| {
                // Where it dies at the write itself, that is its death.
                self.deaths
                    .iter()
                    .filter(|d| (at..now).contains(*d))
                    .min()
                    .is_some_and(|died| {
                        // A point is reached before its effect: only a later step of the ledger says a write went
                        // through.
                        let mut writing = false;
                        stays
                            || !events[at + 1..=*died].iter().any(|e| {
                                let Event::Point { name, .. } = e else {
                                    return false;
                                };
                                let wrote = writing && name.starts_with("ledger.");
                                writing |= name == "ledger.append" || name == "ledger.rename";
                                wrote
                            })
                    })
            })
        })
    }

    /// Whether a removal of `run` that was never answered was cut before event `now` by execd being killed: its
    /// files may be gone and its row still there (ARCHITECTURE.md, "What a machine crash keeps").
    fn removal_halved(&self, run: &str, now: usize) -> bool {
        self.calls.iter().any(|c| {
            c.answer.is_none()
                && self.removes(c, run)
                && self.killed.iter().any(|k| (c.sent..now).contains(k))
        })
    }

    /// Whether a retire accounts for `c` being turned away at `at`. A lease nobody commits runs out
    /// before the run settles.
    fn intake_may_be_shut(&self, c: &Call<'_>, at: usize) -> bool {
        self.calls.iter().any(|r| {
            let shut = matches!(r.op, Op::Retire)
                && r.sent < at
                && !matches!(r.answer, Some((a, Answer::Retired { idle: false, .. })) if a < c.sent);
            // A commit with no answer may have landed.
            let committed = self.calls.iter().any(|k| {
                matches!(k.op, Op::Commit)
                    && k.sent > r.sent
                    && k.sent < at
                    && !matches!(k.answer, Some((_, Answer::Error { .. })))
            });
            let reopened = self.calls.iter().any(|o| {
                matches!(o.op, Op::Reopen)
                    && o.sent > r.sent
                    && o.ok()
                    && o.answer.is_some_and(|a| a.0 < c.sent)
            });
            // A lease longer than the settle bound runs out only when the wall clock is stepped past it.
            let lease = match r.answer {
                Some((_, Answer::Retired { lease_ms, .. })) => *lease_ms,
                _ => 0,
            };
            let expired = if lease > LONG_LEASE_MS {
                // Only a step after the retire was answered is surely after the lease began.
                let from = r.answer.map_or(c.sent, |a| a.0.min(c.sent));
                let stepped: i64 = self.h.events[from..c.sent]
                    .iter()
                    .map(|e| match e {
                        Event::Fault(Fault::StepClock { secs }) => *secs,
                        _ => 0,
                    })
                    .sum();
                u64::try_from(stepped).is_ok_and(|s| s.saturating_mul(1000) >= lease)
            } else {
                self.settled.is_some_and(|s| c.sent >= s)
            };
            shut && !reopened && (committed || !expired)
        })
    }

    /// Whether `run`'s start said its job was not on disk, and execd ended before the answer at `now`:
    /// what it said would be lost with the job was.
    fn lost_unsaved(&self, run: &str, now: usize) -> bool {
        self.calls.iter().any(|c| {
            matches!(c.answer, Some((at, Answer::Started { run: r, unsaved: true }))
                if r == run && self.deaths.iter().any(|d| at < *d && *d < now))
        })
    }

    /// What `run`'s command recorded writing to one stream.
    fn wrote(&self, run: &str, stderr: bool) -> Vec<u8> {
        self.wrote_in(run, stderr, 0..usize::MAX)
    }

    /// [`Index::wrote`], between two events.
    fn wrote_in(&self, run: &str, stderr: bool, span: Range<usize>) -> Vec<u8> {
        let mut out = Vec::new();
        for (_, w) in self.seen.iter().filter(|s| span.contains(&s.0)) {
            if let Witness::Wrote {
                run: r,
                stderr: s,
                data,
            } = w
                && r == run
                && *s == stderr
            {
                out.extend_from_slice(data.as_bytes());
            }
        }
        out
    }

    /// The events each run of the command owns: a removal frees a key, and the retry that follows is
    /// another run, with output of its own from offset 0.
    fn incarnations(&self, run: &str) -> Vec<Range<usize>> {
        let mut pids = BTreeSet::new();
        let mut from = vec![0];
        for (at, w) in &self.seen {
            if let Witness::Ran { run: r, pid } = w
                && r == run
                && pids.insert(*pid)
                && pids.len() > 1
                && self.removal_asked(run)
            {
                from.push(*at);
            }
        }
        let to = from.iter().skip(1).copied().chain([usize::MAX]);
        from.iter().copied().zip(to).map(|(a, b)| a..b).collect()
    }

    /// The scope that started `run`, and where.
    fn started(&self, run: &str) -> Option<(usize, &'h str)> {
        self.calls.iter().find_map(|c| {
            matches!(c.op, Op::Start { run: r, .. } if r == run).then_some((c.sent, c.scope))
        })
    }

    /// The first fault of any kind.
    fn faulted(&self) -> Option<usize> {
        self.faults.first().copied()
    }

    /// Every run something was started or seen for.
    fn runs(&self) -> BTreeSet<&'h str> {
        let started = self.calls.iter().filter_map(|c| match c.op {
            Op::Start { run, .. } | Op::Exec { run, .. } => Some(run.as_str()),
            _ => None,
        });
        let ran = self.seen.iter().filter_map(|(_, w)| match w {
            Witness::Ran { run, .. } => Some(run.as_str()),
            _ => None,
        });
        started.chain(ran).collect()
    }

    /// The last sight of `run`'s processes after the settle bound.
    fn processes(&self, run: &str) -> Option<(usize, &'h [u32])> {
        let settled = self.settled?;
        self.seen.iter().rev().find_map(|(at, w)| match w {
            Witness::Processes { run: r, alive } if r == run && *at > settled => {
                Some((*at, alive.as_slice()))
            }
            _ => None,
        })
    }

    /// The last list `scope` asked for after the settle bound, and its answer.
    fn list(&self, scope: &str) -> Option<(usize, &'h [Row])> {
        let settled = self.settled?;
        self.calls
            .iter()
            .rev()
            .find_map(|c| match (c.op, c.answer) {
                (Op::List, Some((at, Answer::Rows(rows))))
                    if c.scope == scope && c.sent > settled =>
                {
                    Some((at, rows.as_slice()))
                }
                _ => None,
            })
    }

    fn signal_sent(&self, run: &str, name: &str) -> bool {
        self.calls
            .iter()
            .any(|c| matches!(c.op, Op::Signal { run: r, signal } if r == run && signal == name))
    }

    /// Whether `c` asks for `run` to be removed: by name, or with all of its scope.
    fn removes(&self, c: &Call<'_>, run: &str) -> bool {
        match c.op {
            Op::Remove { run: r }
            | Op::Stop {
                run: r,
                remove: true,
            } => r == run,
            Op::Wipe => self.started(run).is_some_and(|(_, s)| s == c.scope),
            _ => false,
        }
    }

    /// Whether a removal of `run` was asked for, answered or not.
    fn removal_asked(&self, run: &str) -> bool {
        self.calls.iter().any(|c| self.removes(c, run))
    }
}

/// Whether `answer` is of the kind `op` is answered with.
fn answers(op: &Op, answer: &Answer) -> bool {
    matches!(
        (op, answer),
        (_, Answer::Error { .. })
            | (Op::Start { .. }, Answer::Started { .. })
            | (Op::Stop { .. }, Answer::Stopped { .. })
            | (Op::Keep { .. } | Op::Seen { .. }, Answer::Unsaved)
            | (Op::List, Answer::Rows(_))
            | (Op::Output { .. } | Op::Attach { .. }, Answer::Output { .. })
            | (Op::Read { .. }, Answer::Value(_))
            | (Op::Exec { .. }, Answer::Ran { .. })
            | (Op::Get { .. }, Answer::Rows(_))
            | (Op::Wipe, Answer::Stopped { .. })
            | (Op::Logs { .. }, Answer::Lines { .. })
            | (Op::Stat { .. }, Answer::Size(_))
            | (Op::ListDir { .. } | Op::Search { .. }, Answer::Paths(_))
            | (Op::ReadArchive { .. }, Answer::Files(_))
            | (Op::Retire, Answer::Retired { .. })
            | (
                Op::Remove { .. }
                    | Op::Keep { .. }
                    | Op::Input { .. }
                    | Op::Write { .. }
                    | Op::Delete { .. }
                    | Op::Upload { .. }
                    | Op::Seen { .. }
                    | Op::CloseInput { .. }
                    | Op::Signal { .. }
                    | Op::Resize { .. }
                    | Op::Commit
                    | Op::Reopen,
                Answer::Ok
            )
    )
}

/// Judge a whole history by every promise.
pub fn judge(history: &History) -> Verdict {
    let mut v = Verdict::default();
    let ix = Index::new(history, &mut v);
    // A ledger that does not parse says nothing of any job: all that is left to promise is that no output is
    // deleted for it.
    if history
        .events
        .iter()
        .any(|e| matches!(e, Event::Fault(Fault::DamageLedger)))
    {
        p10_damaged_ledger(&ix, &mut v);
        return v;
    }
    p1_supervised(&ix, &mut v);
    p2_stop_kills(&ix, &mut v);
    p3_output(&ix, &mut v);
    p3_exec(&ix, &mut v);
    p3_follow(&ix, &mut v);
    p3_logs(&ix, &mut v);
    p4_runs_once(&ix, &mut v);
    p5_p6_files(&ix, &mut v);
    p6_refused_start(&ix, &mut v);
    p7_answers(&ix, &mut v);
    p8_leaks(&ix, &mut v);
    p9_scopes(&ix, &mut v);
    p10_loss(&ix, &mut v);
    p10_removed(&ix, &mut v);
    p11_reads(&ix, &mut v);
    p11_writes(&ix, &mut v);
    p11_input(&ix, &mut v);
    p11_signals(&ix, &mut v);
    p11_retire(&ix, &mut v);
    p12_order(&ix, &mut v);
    v
}

/// P10, after a damaged ledger: every spool is still on disk.
fn p10_damaged_ledger(ix: &Index<'_>, v: &mut Verdict) {
    let mut looked = false;
    for (at, w) in &ix.seen {
        if let Witness::Spools { lost } = w {
            looked = true;
            if !lost.is_empty() {
                v.accuse(
                    Promise::P10,
                    vec![*at],
                    format!("a damaged ledger deleted {lost:?}"),
                );
            }
        }
    }
    if !looked {
        v.not_judged.insert(Promise::P10);
    }
}

/// P1: after calm, a job with processes is listed running, and one with none is not.
fn p1_supervised(ix: &Index<'_>, v: &mut Verdict) {
    for run in ix.runs() {
        let Some((start, scope)) = ix.started(run) else {
            continue;
        };
        let (Some((seen, alive)), Some((listed, rows))) = (ix.processes(run), ix.list(scope))
        else {
            v.not_judged.insert(Promise::P1);
            continue;
        };
        let row = rows.iter().find(|r| r.run == run);
        if !alive.is_empty() && row.is_none_or(|r| r.ended.is_some()) {
            v.accuse(
                Promise::P1,
                vec![start, seen, listed],
                format!("{run} has processes {alive:?} and is not listed running"),
            );
        }
        if alive.is_empty() && row.is_some_and(|r| r.ended.is_none()) {
            v.accuse(
                Promise::P1,
                vec![start, seen, listed],
                format!("{run} has no process and is listed running"),
            );
        }
    }
}

/// P2: an accepted stop leaves alive only the survivors it named. It is accepted when it was
/// answered, or when the job's own record shows its signal arrived, answer or none.
fn p2_stop_kills(ix: &Index<'_>, v: &mut Verdict) {
    // Each stop, with the run it was for: a wipe is one of every job its scope had by then.
    let mut stops: Vec<(&Call<'_>, &str)> = Vec::new();
    for c in &ix.calls {
        match c.op {
            Op::Stop { run, .. } => stops.push((c, run)),
            Op::Wipe => stops.extend(ix.calls.iter().filter_map(|s| match (s.op, s.answer) {
                (Op::Start { run, .. }, Some((at, Answer::Started { .. })))
                    if s.scope == c.scope && at < c.sent =>
                {
                    Some((c, run.as_str()))
                }
                _ => None,
            })),
            _ => {}
        }
    }
    for (c, run) in stops {
        let (accepted, named) = match c.answer {
            Some((at, Answer::Stopped { survivors })) => (at, survivors.as_slice()),
            Some(_) => continue,
            None => {
                // A SIGTERM sent by name is not the stop's.
                if ix.signal_sent(run, "SIGTERM") {
                    continue;
                }
                let signalled = ix.seen.iter().find(|(at, w)| {
                    *at > c.sent && matches!(w, Witness::Signalled { run: r } if r == run)
                });
                match signalled {
                    Some((at, _)) => (*at, &[][..]),
                    None => continue,
                }
            }
        };
        match ix.processes(run) {
            None => {
                v.not_judged.insert(Promise::P2);
            }
            Some((seen, alive)) => {
                // A start sent after the stop (a retry, its key freed) may have run the command again: that
                // one was not this stop's.
                let again = ix.calls.iter().any(|s| {
                    s.sent > c.sent && matches!(s.op, Op::Start { run: r, .. } if r == run)
                });
                let later: Vec<u32> = ix
                    .seen
                    .iter()
                    .filter_map(|(at, w)| match w {
                        Witness::Ran { run: r, pid } if again && r == run && *at > accepted => {
                            Some(*pid)
                        }
                        _ => None,
                    })
                    .collect();
                if alive
                    .iter()
                    .any(|p| !named.contains(p) && !later.contains(p))
                {
                    v.accuse(
                        Promise::P2,
                        vec![c.sent, accepted, seen],
                        format!("stop of {run} named survivors {named:?}, and {alive:?} are alive"),
                    );
                }
            }
        }
    }
}

/// P3: every byte served is the byte the job wrote at that offset; what is missing is a declared gap.
fn p3_output(ix: &Index<'_>, v: &mut Verdict) {
    let spans: Vec<(&str, Range<usize>)> = ix
        .runs()
        .into_iter()
        .flat_map(|run| ix.incarnations(run).into_iter().map(move |s| (run, s)))
        .collect();
    for (run, span) in spans {
        // The record, per stream; the command's own, never execd's.
        let wrote = [
            ix.wrote_in(run, false, span.clone()),
            ix.wrote_in(run, true, span.clone()),
        ];
        let total = (wrote[0].len() + wrote[1].len()) as u64;
        let finished = ix.seen.iter().find_map(|(at, w)| {
            (span.contains(at) && matches!(w, Witness::Exited { run: r, .. } if r == run))
                .then_some(*at)
        });
        served_right(ix, v, run, &span, &wrote, total, finished);
    }
}

/// [`p3_output`], for one run of a command: every answer of every life of execd agrees, a power cut included.
#[allow(clippy::too_many_arguments)] // one caller, each from a different step
fn served_right(
    ix: &Index<'_>,
    v: &mut Verdict,
    run: &str,
    span: &Range<usize>,
    wrote: &[Vec<u8>; 2],
    total: u64,
    finished: Option<usize>,
) {
    // What an answer said was gone, `[from, to)`, and where it said so: eviction and loss give nothing back.
    let mut gone: Vec<(u64, u64, usize)> = Vec::new();
    // Where the output ended, once an answer has said it is done: it never moves.
    let mut ended: Option<(u64, usize)> = None;
    // Every byte served, by offset, with the answer that first served it.
    let mut served: BTreeMap<u64, (u8, bool, usize)> = BTreeMap::new();
    for c in ix.calls.iter().filter(|c| span.contains(&c.sent)) {
        let (
            Op::Output {
                run: r,
                from: asked,
            }
            | Op::Attach {
                run: r,
                from: asked,
            },
            Some((at, Answer::Output { from, chunks, done })),
        ) = (c.op, c.answer)
        else {
            continue;
        };
        if r != run {
            continue;
        }
        if from < asked {
            v.accuse(
                Promise::P3,
                vec![c.sent, at],
                format!("{run}: asked from {asked}, served from {from}"),
            );
        }
        let upto = from + chunks.iter().map(|k| k.data.len() as u64).sum::<u64>();
        let back = gone.iter().find(|(lo, hi, told)| {
            c.sent > *told
                && !ix.deaths.iter().any(|d| *d > *told && *d < at)
                && *from < *hi
                && upto > *lo
        });
        if let Some(&(lo, hi, told)) = back {
            v.accuse(
                Promise::P3,
                vec![told, at],
                format!("{run}: offsets {lo}..{hi} were said to be gone and are served"),
            );
        }
        if from > asked {
            gone.push((*asked, *from, at));
        }
        let mut offset = *from;
        for chunk in chunks {
            for &byte in chunk.data.as_bytes() {
                let first = *served.entry(offset).or_insert((byte, chunk.stderr, at));
                if (first.0, first.1) != (byte, chunk.stderr) {
                    v.accuse(
                        Promise::P3,
                        vec![first.2, at],
                        format!("{run}: offset {offset} served as two different bytes"),
                    );
                    return;
                }
                offset += 1;
            }
        }
        // An answer of nothing from where it was asked says no end.
        if *done && !(from == asked && chunks.is_empty()) {
            let (end, first) = *ended.get_or_insert((offset, at));
            // It may move only where the cut took the tail: told before the ended row was on the disk.
            let taken = from > asked
                && chunks.iter().all(|k| k.data.is_empty())
                && ix.cut_took_tail(run, first, at);
            if end != offset && taken {
                ended = Some((offset, at));
            } else if end != offset {
                v.accuse(
                    Promise::P3,
                    vec![first, at],
                    format!("{run}: output was said to end at {end}, and then at {offset}"),
                );
            }
        }
        // The ended row is written once the output is synced: with it on the disk at a cut, the output is there
        // too. An end said exactly, over a gap where all of it was, is that output lost. (A sync that failed
        // ends the job all the same.)
        if *done
            && total > 0
            && from > asked
            && chunks.iter().all(|k| k.data.is_empty())
            && ix.row_was_on_disk(run, c.sent)
            && !(ix.lost_unsaved(run, at)
                || ix.lost_in_its_start(run)
                || ix.output_dropped(run)
                || ix.sync_failed())
        {
            v.accuse(
                Promise::P3,
                vec![c.sent, at],
                format!("{run}: its ended row was on the disk at the cut and its output is gone"),
            );
        }
        // A finished command's output ends where its record does: short is a loss no gap names, and a gap to
        // an end short of it is an end told on a guess.
        if *done
            && let Some(exit) = finished
            && offset != total
            && !(offset < total
                && ((from > asked
                    && chunks.iter().all(|k| k.data.is_empty())
                    && ix.cut_took_tail(run, 0, at))
                    || ix.lost_unsaved(run, at)
                    || (from > asked
                        && chunks.iter().all(|k| k.data.is_empty())
                        && (ix.removal_not_saved(run, at) || ix.removal_halved(run, at)))
                    || (from > asked
                        && chunks.iter().all(|k| k.data.is_empty())
                        // What the log already served is owed, keeper or none.
                        && served.keys().next_back().is_none_or(|last| last < asked)
                        && ix.lost_with_its_keeper(run, span))
                    || ix.output_dropped(run)))
        {
            v.accuse(
                Promise::P3,
                vec![at, exit],
                format!("{run}: output ends at {offset}, the job wrote {total} bytes"),
            );
        }
    }
    // Each run of consecutive offsets is, per stream, a piece of the record: at its start if
    // nothing is missing before it, and after the last piece otherwise.
    let mut cursor = [0usize; 2];
    let mut next = 0u64;
    let mut segment = [Vec::new(), Vec::new()];
    let mut answers = Vec::new();
    let mut bytes = served.iter().peekable();
    let mut whole = true;
    while let Some((&offset, &(byte, stderr, at))) = bytes.next() {
        if offset != next {
            whole = false;
        }
        segment[usize::from(stderr)].push(byte);
        if !answers.contains(&at) {
            answers.push(at);
        }
        next = offset + 1;
        if bytes.peek().is_some_and(|(o, _)| **o == next) {
            continue;
        }
        for stream in 0..2 {
            let piece = std::mem::take(&mut segment[stream]);
            if piece.is_empty() {
                continue;
            }
            let rest = &wrote[stream][cursor[stream]..];
            let found = if whole {
                rest.starts_with(&piece).then_some(0)
            } else {
                rest.windows(piece.len()).position(|w| w == piece)
            };
            let Some(found) = found else {
                v.accuse(
                    Promise::P3,
                    answers.clone(),
                    format!(
                        "{run}: bytes ending at offset {next} are not what the job wrote there"
                    ),
                );
                return;
            };
            cursor[stream] += found + piece.len();
        }
        answers.clear();
    }
}

/// P3 and P11, for a command that lives with its request: it answers its own output, whole and with
/// its own status once it has finished, and a start of it otherwise.
fn p3_exec(ix: &Index<'_>, v: &mut Verdict) {
    for c in &ix.calls {
        let (Op::Exec { run, .. }, Some((at, Answer::Ran { code, chunks }))) = (c.op, c.answer)
        else {
            continue;
        };
        for stderr in [false, true] {
            let got: String = chunks
                .iter()
                .filter(|c| c.stderr == stderr)
                .map(|c| c.data.as_str())
                .collect();
            let wrote = ix.wrote(run, stderr);
            // A command that never ran has no output: what execd says in its place is its own.
            let refused = code.is_none()
                && got.starts_with("execd: ")
                && !ix
                    .seen
                    .iter()
                    .any(|(_, w)| matches!(w, Witness::Ran { run: r, .. } if r == run));
            let right = refused
                || match code {
                    Some(_) => got.as_bytes() == wrote,
                    None => wrote.starts_with(got.as_bytes()),
                };
            if !right {
                v.accuse(
                    Promise::P3,
                    vec![c.sent, at],
                    format!("{run}: answered output is not what the command wrote"),
                );
            }
        }
        let own = ix.seen.iter().find_map(|(at, w)| match w {
            Witness::Exited { run: r, code } if r == run => Some((*at, *code)),
            _ => None,
        });
        if let (Some(code), Some((seen, own))) = (code, own)
            && *code != own
        {
            v.accuse(
                Promise::P11,
                vec![c.sent, at, seen],
                format!("{run} exited {own} and was answered {code}"),
            );
        }
    }
}

/// P3, for logs: each line is one the job wrote, or the tail of one cut by retention, in the order
/// it wrote them.
fn p3_logs(ix: &Index<'_>, v: &mut Verdict) {
    for c in &ix.calls {
        let (
            Op::Logs {
                tail, query, from, ..
            },
            Some((
                at,
                Answer::Lines {
                    lines,
                    gaps,
                    exited,
                    more,
                    ..
                },
            )),
        ) = (c.op, c.answer)
        else {
            continue;
        };
        // Asked for every line, and not told that the answer stops short.
        // An answer read on from a cursor holds no run's first lines: its chain is judged whole.
        if from.is_none() && tail.is_none() && query.as_deref().is_none_or(|q| q == "*") && !more {
            let runs = said_of(lines, gaps, exited);
            logs_skip_nothing_unsaid(ix, v, (c.sent, at), runs, lines, gaps, exited);
        }
        if let Some(n) = tail
            && lines.len() > *n as usize
        {
            v.accuse(
                Promise::P3,
                vec![c.sent, at],
                format!("a tail of {n} answered {} lines", lines.len()),
            );
            return;
        }
        let mut rest: BTreeMap<(&str, bool), (Vec<u8>, usize)> = BTreeMap::new();
        for line in lines {
            // P9: a run's exit never sorts before its last line.
            if line.after_exit {
                v.accuse(
                    Promise::P3,
                    vec![c.sent, at],
                    format!("{}: a line after its run's exit", line.run),
                );
                return;
            }
            let (record, from) = rest
                .entry((line.run.as_str(), line.stderr))
                .or_insert_with(|| (ix.wrote(&line.run, line.stderr), 0));
            let found = record[*from..]
                .split_inclusive(|b| *b == b'\n')
                .scan(*from, |end, l| {
                    *end += l.len();
                    Some((*end, l.strip_suffix(b"\n").unwrap_or(l)))
                })
                .find(|(_, l)| l.ends_with(line.text.as_bytes()));
            match found {
                Some((end, _)) => *from = end,
                None => {
                    v.accuse(
                        Promise::P3,
                        vec![c.sent, at],
                        format!(
                            "{}: logged {:?}, which it did not write there",
                            line.run, line.text
                        ),
                    );
                    return;
                }
            }
        }
    }
}

/// The runs an answer says anything of.
fn said_of<'a>(
    lines: &'a [Line],
    gaps: &'a [(String, Option<u64>)],
    exited: &'a [String],
) -> BTreeSet<&'a str> {
    lines
        .iter()
        .map(|l| l.run.as_str())
        .chain(gaps.iter().map(|g| g.0.as_str()))
        .chain(exited.iter().map(String::as_str))
        .collect()
}

/// What the answers of a chain of logs calls gave, oldest first, and the call the chain began with.
struct Chain<'a, 'h> {
    root: &'a Call<'h>,
    lines: Vec<Line>,
    gaps: Vec<(String, Option<u64>)>,
    exited: Vec<String>,
}

impl<'h> Index<'h> {
    /// `leaf` and every call it goes on from, by the cursor (`from`) or by the page before (`before`). `None`
    /// when one of them was not answered with lines: the reader then has no place to go on from.
    fn chain<'a>(&'a self, leaf: &'a Call<'h>) -> Option<Chain<'a, 'h>> {
        let mut chain = Chain {
            root: leaf,
            lines: Vec::new(),
            gaps: Vec::new(),
            exited: Vec::new(),
        };
        // Read on by cursor, what a call went on from is older; page by page back, it is newer.
        let forward = matches!(leaf.op, Op::Logs { from: Some(_), .. });
        loop {
            let Some((
                _,
                Answer::Lines {
                    lines,
                    gaps,
                    exited,
                    ..
                },
            )) = chain.root.answer
            else {
                return None;
            };
            let Op::Logs { from, before, .. } = chain.root.op else {
                return None;
            };
            let at = if forward { 0 } else { chain.lines.len() };
            chain.lines.splice(at..at, lines.iter().cloned());
            chain.gaps.extend(gaps.iter().cloned());
            chain.exited.extend(exited.iter().cloned());
            let Some(on) = (*from).or(*before) else {
                return Some(chain);
            };
            chain.root = self.calls.iter().find(|c| c.id == on)?;
        }
    }
}

/// P3, for a reader that keeps its place. Read on by cursor to the end of a settled execd (an empty answer that
/// says no more), or back page by page to where nothing is older: what its answers gave together is every line
/// and the exit of every run of its scope, or a gap. An answer that stays empty with lines never given is how a
/// mark that passed them looks. A reader that began with a tail is owed this of the runs started after its first
/// answer.
fn p3_follow(ix: &Index<'_>, v: &mut Verdict) {
    let Some(settled) = ix.settled else {
        return;
    };
    let gone_on: BTreeSet<u32> = ix
        .calls
        .iter()
        .filter_map(|c| match c.op {
            Op::Logs { from, before, .. } => (*from).or(*before),
            _ => None,
        })
        .collect();
    for leaf in &ix.calls {
        let Op::Logs {
            tail,
            query,
            before,
            ..
        } = leaf.op
        else {
            continue;
        };
        let Some((
            at,
            Answer::Lines {
                lines,
                gaps,
                exited,
                more,
                older,
            },
        )) = leaf.answer
        else {
            continue;
        };
        let back = before.is_some();
        // The end of what there is to read: forward, an empty answer; back, nothing older.
        let end = if back {
            !older
        } else {
            tail.is_none() && !more && lines.is_empty() && gaps.is_empty() && exited.is_empty()
        };
        if gone_on.contains(&leaf.id)
            || query.as_deref().is_some_and(|q| q != "*")
            || leaf.sent < settled
            || !end
        {
            continue;
        }
        let Some(mut chain) = ix.chain(leaf) else {
            continue;
        };
        let Op::Logs { tail: began, .. } = chain.root.op else {
            continue;
        };
        let (root_sent, root_at) = (
            chain.root.sent,
            chain.root.answer.map_or(usize::MAX, |a| a.0),
        );
        // Every run of the scope the reader is owed, the ones no answer spoke of among them.
        // A run had started after the first answer only if every start of it was sent after it: a retry of
        // an older run's start is not a new run.
        let new = |run: &str| {
            ix.calls
                .iter()
                .filter(|s| matches!(s.op, Op::Start { .. }) && s.op.run() == Some(run))
                .all(|s| s.sent > root_at)
        };
        let runs: BTreeSet<&str> = ix
            .calls
            .iter()
            .filter(|c| c.scope == leaf.scope && matches!(c.op, Op::Start { .. }))
            .filter(|c| matches!(c.answer, Some((_, Answer::Started { .. }))))
            .filter_map(|c| c.op.run())
            .filter(|run| back || began.is_none() || new(run))
            .collect();
        // A run that finished is owed its exit.
        for run in &runs {
            let finished =
                ix.h.events.iter().any(
                    |e| matches!(e, Event::Witness(Witness::Exited { run: r, .. }) if r == run),
                );
            if finished
                && ix.incarnations(run).len() == 1
                && ix.deaths.is_empty()
                && !ix.removal_asked(run)
                && !chain.exited.iter().any(|e| e == run)
            {
                v.accuse(
                    Promise::P3,
                    vec![root_sent, at],
                    format!("{run}: it ended, and a reader that read to the end was not told"),
                );
                return;
            }
        }
        // Pages say a loss where it is met, which may be on two of them: no count is made of their gaps.
        if back {
            chain.gaps.iter_mut().for_each(|g| g.1 = None);
        }
        logs_skip_nothing_unsaid(
            ix,
            v,
            (root_sent, at),
            runs,
            &chain.lines,
            &chain.gaps,
            &chain.exited,
        );
    }
}

/// P3, for a read of every line: a run's lines are its first ones, none left out, and all of them once it is said to
/// have exited. With a gap said they and the gap's bytes are what it wrote. Judged for a run that lived one life
/// through one execd and was not asked to be removed.
fn logs_skip_nothing_unsaid(
    ix: &Index<'_>,
    v: &mut Verdict,
    (sent, at): (usize, usize),
    runs: BTreeSet<&str>,
    lines: &[Line],
    gaps: &[(String, Option<u64>)],
    exited: &[String],
) {
    for run in runs {
        // A terminal echoes what it is sent.
        let terminal = ix
            .calls
            .iter()
            .any(|c| matches!(c.op, Op::Start { run: r, pty: true, .. } if r == run));
        if terminal
            || ix.incarnations(run).len() != 1
            || ix.deaths.iter().any(|d| *d < at)
            || ix.removal_asked(run)
            || ix.output_dropped(run)
        {
            continue;
        }
        let said: Vec<Option<u64>> = gaps.iter().filter(|g| g.0 == run).map(|g| g.1).collect();
        let ended = exited.iter().any(|e| e == run);
        let (mut given, mut wrote) = (0, 0);
        for stderr in [false, true] {
            let record = ix.wrote(run, stderr);
            wrote += record.len() as u64;
            let record: Vec<&[u8]> = record
                .split_inclusive(|b| *b == b'\n')
                .map(|l| l.strip_suffix(b"\n").unwrap_or(l))
                .collect();
            let got: Vec<&[u8]> = lines
                .iter()
                .filter(|l| l.run == run && l.stderr == stderr)
                .map(|l| l.text.as_bytes())
                .collect();
            given += got.iter().map(|l| l.len() as u64 + 1).sum::<u64>();
            if !said.is_empty() {
                continue;
            }
            let first = got.len() <= record.len() && got.iter().zip(&record).all(|(g, r)| g == r);
            if !first || (ended && got.len() != record.len()) {
                v.accuse(
                    Promise::P3,
                    vec![sent, at],
                    format!("{run}: lines left out of a log and no gap said"),
                );
                return;
            }
        }
        if let Some(missing) = said.iter().copied().sum::<Option<u64>>()
            && ended
            && !said.is_empty()
            && given + missing != wrote
        {
            v.accuse(
                Promise::P3,
                vec![sent, at],
                format!(
                    "{run}: a log gave {given} bytes and said {missing} are missing of {wrote}"
                ),
            );
        }
    }
}

/// P4: a start runs its command once, however often it is retried and execd restarted. A removal
/// frees the key, so a start sent after one may run it again.
fn p4_runs_once(ix: &Index<'_>, v: &mut Verdict) {
    for run in ix.runs() {
        let mut pids = BTreeSet::new();
        let mut spawns = Vec::new();
        for (at, w) in &ix.seen {
            if let Witness::Ran { run: r, pid } = w
                && r == run
                && pids.insert(*pid)
            {
                spawns.push(*at);
            }
        }
        let starts = ix
            .calls
            .iter()
            .filter(|c| matches!(c.op, Op::Start { run: r, .. } if r == run));
        let execs = ix
            .calls
            .iter()
            .filter(|c| matches!(c.op, Op::Exec { run: r, .. } if r == run))
            .count();
        let (mut keyed, mut unkeyed) = (Vec::new(), execs);
        for c in starts {
            match c.op {
                Op::Start { key: Some(_), .. } => keyed.push(c.sent),
                _ => unkeyed += 1,
            }
        }
        let freed = ix
            .calls
            .iter()
            .filter(|c| ix.removes(c, run) && keyed.iter().any(|s| *s > c.sent))
            .count();
        // A ledger in memory goes with the power, and its keys with it.
        let forgot = ix
            .losses
            .iter()
            .filter(|l| !ix.h.ledger_durable && keyed.iter().any(|s| s > *l))
            .count();
        let allowed = unkeyed + usize::from(!keyed.is_empty()) + freed + forgot;
        if spawns.len() > allowed {
            keyed.extend(spawns.iter().copied());
            v.accuse(
                Promise::P4,
                keyed,
                format!("{run} ran {} times, {allowed} allowed", spawns.len()),
            );
        }
    }
}

/// One operation on one file, before it is known how strictly to read an error.
struct FileOp<'h> {
    sent: usize,
    /// `None`: a witness's sight, or the power going.
    call: Option<&'h Call<'h>>,
    /// The path as sent, which an error names.
    path: &'h str,
    does: Does<'h>,
    /// The run had settled here: an upload committed and never answered is there by then.
    owed: Option<usize>,
}

impl<'h> FileOp<'h> {
    fn answered(&self) -> usize {
        self.call.and_then(|c| c.answer).map_or(self.sent, |a| a.0)
    }

    fn read(&self) -> bool {
        matches!(
            self.does,
            Does::Read(_) | Does::Size(_) | Does::Listed(_) | Does::Has { .. }
        )
    }

    /// The register's view of it as known at event `now`. `strict` reads an error as P6 does: it
    /// happened before its answer, and only to the paths it names.
    fn act(&self, now: usize, strict: bool) -> Option<Act<'h>> {
        let (by, must) = match self.call.and_then(|c| c.answer) {
            // What no one sent is an instant.
            _ if self.call.is_none() => (Some(self.sent), true),
            Some((at, Answer::Error { changed, later, .. })) if at <= now && strict => {
                let names = |paths: &[String]| paths.iter().any(|p| p == self.path);
                if names(later) {
                    (None, false)
                } else if names(changed) {
                    (Some(at), false)
                } else {
                    return None;
                }
            }
            Some((at, Answer::Error { .. })) if at <= now => (None, false),
            Some((at, _)) if at <= now => (Some(at), true),
            // An upload execd committed to, and lost its answer, is there once the run has settled.
            _ => match self.owed {
                Some(settled) if settled <= now => (Some(settled), true),
                _ => (None, false),
            },
        };
        Some(Act {
            sent: self.sent,
            by,
            must,
            does: self.does,
        })
    }
}

/// Where an upload with no answer must be in place by: it was journaled, so a death of execd leaves
/// it to the next start, and a client that left does not cut it short. A power loss, a disk fault or
/// a step that failed may each lose it.
fn owed(ix: &Index<'_>, c: &Call<'_>) -> Option<usize> {
    let journaled = || {
        ix.points
            .iter()
            .any(|(_, n, id)| *n == "upload.journaled" && *id == Some(c.id))
    };
    let lost = || {
        ix.losses.iter().any(|l| *l > c.sent)
            || ix.points.iter().any(|p| p.1 == "upload.failed")
            || ix.h.events.iter().any(|e| {
                matches!(e, Event::Injected { fault, .. }
                    if !matches!(fault, PointFault::Hold | PointFault::Die | PointFault::Leave))
            })
    };
    (matches!(c.op, Op::Upload { .. }) && c.answer.is_none() && journaled() && !lost())
        .then_some(ix.settled)
        .flatten()
}

/// Every operation and sight, by the file it is about.
fn by_file<'h>(ix: &'h Index<'h>) -> BTreeMap<&'h str, Vec<FileOp<'h>>> {
    let mut files: BTreeMap<&str, Vec<FileOp<'_>>> = BTreeMap::new();
    for c in &ix.calls {
        let mut on = |path: &'h str, does| {
            files.entry(ix.file(c.id, path)).or_default().push(FileOp {
                sent: c.sent,
                call: Some(c),
                path,
                does,
                owed: owed(ix, c),
            });
        };
        let write = |value| Does::Write { value, over: None };
        match (c.op, c.answer) {
            (Op::Write { path, value, over }, _) => on(
                path,
                Does::Write {
                    value: Some(value),
                    over: over.as_deref(),
                },
            ),
            (Op::Delete { path }, _) => on(path, write(None)),
            (Op::Upload { files }, _) => {
                for (path, value) in files {
                    on(path, write(Some(value)));
                }
            }
            (Op::Read { path }, Some((_, Answer::Value(value)))) => {
                on(path, Does::Read(value.as_deref()));
            }
            (Op::Stat { path }, Some((_, Answer::Size(size)))) => on(path, Does::Size(*size)),
            _ => {}
        }
    }
    // A delete of a directory takes every file under it.
    for c in &ix.calls {
        let Op::Delete { path } = c.op else {
            continue;
        };
        let dir = ix.file(c.id, path);
        for (&file, ops) in &mut files {
            if file != dir && overlaps(file, dir) && file.starts_with(dir) {
                ops.push(FileOp {
                    sent: c.sent,
                    call: Some(c),
                    path: file,
                    does: Does::Write {
                        value: None,
                        over: None,
                    },
                    owed: None,
                });
            }
        }
    }
    // A list, a search and an archive read every file under their path: each is a read of every file
    // the history changes there. A path they give and nothing changes is not judged.
    let changed: Vec<&str> = files.keys().copied().collect();
    for c in &ix.calls {
        let (dir, answer) = match (c.op, c.answer) {
            (
                Op::ListDir { path } | Op::Search { path, .. } | Op::ReadArchive { path },
                Some((_, answer)),
            ) => (path.as_str(), answer),
            _ => continue,
        };
        for &file in &changed {
            if !overlaps(dir, file) && !dir.is_empty() {
                continue;
            }
            let listed = |paths: &[String]| paths.iter().any(|p| p == file);
            let does = match (c.op, answer) {
                (Op::Search { query, .. }, Answer::Paths(paths)) => Does::Has {
                    query,
                    found: listed(paths),
                },
                (_, Answer::Paths(paths)) => Does::Listed(listed(paths)),
                (_, Answer::Files(got)) => {
                    Does::Read(got.iter().find(|(p, _)| p == file).map(|(_, v)| v.as_str()))
                }
                _ => continue,
            };
            files.entry(file).or_default().push(FileOp {
                sent: c.sent,
                call: Some(c),
                path: file,
                does,
                owed: None,
            });
        }
    }
    for (at, w) in &ix.seen {
        if let Witness::File { path, value } = w {
            files.entry(path).or_default().push(FileOp {
                sent: *at,
                call: None,
                path,
                does: Does::Read(value.as_deref()),
                owed: None,
            });
        }
    }
    files
}

/// Whether nothing in the history writes the file, and a witness saw what a plain read of it gives.
fn only_witnessed(ops: &[FileOp<'_>]) -> bool {
    ops.iter().all(FileOp::read) && ops.iter().any(|o| o.call.is_none())
}

/// P5: a read returns the latest completed write, or one that overlapped it. P6: an operation
/// answered with an error changes only what it names, and nothing later. A power loss takes back any
/// write, none of which execd syncs.
///
/// Both are one search: P5 lets a failed write happen at any time, P6 holds it to its answer.
fn p5_p6_files(ix: &Index<'_>, v: &mut Verdict) {
    for (file, mut ops) in by_file(ix) {
        if only_witnessed(&ops) {
            continue;
        }
        ops.extend(ix.losses.iter().map(|at| FileOp {
            sent: *at,
            call: None,
            path: file,
            does: Does::PowerLoss,
            owed: None,
        }));
        // Each read in the order it was answered: the first that cannot be explained is the evidence.
        let mut reads: Vec<usize> = ops
            .iter()
            .filter(|o| o.read())
            .map(FileOp::answered)
            .collect();
        reads.sort_unstable();
        'reads: for now in reads {
            let known = |o: &&FileOp<'_>| {
                if o.read() {
                    o.answered() <= now
                } else {
                    o.sent < now
                }
            };
            for (strict, promise) in [(false, Promise::P5), (true, Promise::P6)] {
                let acts: Vec<Act<'_>> = ops
                    .iter()
                    .filter(known)
                    .filter_map(|o| o.act(now, strict))
                    .collect();
                match search(&acts) {
                    Found::Order => {}
                    Found::TooMany => {
                        v.too_ambiguous.push((promise, file.to_string()));
                        break 'reads;
                    }
                    Found::None => {
                        let mut events: Vec<usize> =
                            ops.iter().filter(known).map(|o| o.sent).collect();
                        events.push(now);
                        events.sort_unstable();
                        events.dedup();
                        v.accuse(
                            promise,
                            events,
                            format!(
                                "{file}: no order of its writes explains the read answered at {now}"
                            ),
                        );
                        break 'reads;
                    }
                }
            }
        }
    }
}

/// P6, for a start: one that failed never runs.
fn p6_refused_start(ix: &Index<'_>, v: &mut Verdict) {
    for run in ix.runs() {
        let starts: Vec<&Call<'_>> = ix
            .calls
            .iter()
            .filter(|c| matches!(c.op, Op::Start { run: r, .. } if r == run))
            .collect();
        let failed = |c: &&Call<'_>| matches!(c.answer, Some((_, Answer::Error { .. })));
        if starts.is_empty() || !starts.iter().all(failed) {
            continue;
        }
        let ran = ix
            .seen
            .iter()
            .find(|(_, w)| matches!(w, Witness::Ran { run: r, .. } if r == run));
        if let Some((at, _)) = ran {
            let mut events: Vec<usize> = starts.iter().map(|c| c.sent).collect();
            events.push(*at);
            v.accuse(
                Promise::P6,
                events,
                format!("{run}: every start was answered with an error, and it ran"),
            );
        }
    }
}

/// P7: what waits on nothing is answered within the bound, and execd does not die. With no fault
/// behind it, and after calm whatever came before, no request is answered with an internal error.
fn p7_answers(ix: &Index<'_>, v: &mut Verdict) {
    for c in &ix.calls {
        if let Some((at, Answer::Error { code, .. })) = c.answer
            && *code >= 500
            && !(*code == 503 && ix.intake_may_be_shut(c, at))
            && (ix.faulted().is_none_or(|f| f > at) || ix.settled.is_some_and(|s| at > s))
        {
            v.accuse(
                Promise::P7,
                vec![c.sent, at],
                format!("{:?} was answered {code} with no fault to blame", c.op),
            );
        }
    }
    let bound = ix.h.probe_bound_ms;
    let probed = |w: &Witness| matches!(w, Witness::Probe { .. });
    let unprobed = ix
        .seen
        .iter()
        .any(|(_, w)| matches!(w, Witness::Unprobed { .. }));
    if unprobed || !ix.calls.is_empty() && !ix.seen.iter().any(|(_, w)| probed(w)) {
        v.not_judged.insert(Promise::P7);
    }
    for (at, w) in &ix.seen {
        match w {
            Witness::Probe { what, took_ms } if took_ms.is_none_or(|t| t > bound) => {
                v.accuse(
                    // A stop that does not reach its command is P2's.
                    if what.starts_with("stop ") {
                        Promise::P2
                    } else {
                        Promise::P7
                    },
                    vec![*at],
                    format!("{what} took {took_ms:?} ms, bound {bound}"),
                )
            }
            Witness::ExecdDied => v.accuse(Promise::P7, vec![*at], "execd died"),
            _ => {}
        }
    }
}

/// P8: after calm, nothing is left that was not there before.
fn p8_leaks(ix: &Index<'_>, v: &mut Verdict) {
    let mut looked = false;
    for (at, w) in &ix.seen {
        if let Witness::Leftovers(found) = w
            && ix.settled.is_some_and(|s| *at > s)
        {
            looked = true;
            let leaks: Vec<&Leftover> = found
                .iter()
                .filter(|l| {
                    !matches!(
                        l,
                        Leftover::Process {
                            contained: false,
                            ..
                        }
                    )
                })
                .collect();
            if !leaks.is_empty() {
                v.accuse(Promise::P8, vec![*at], format!("left behind: {leaks:?}"));
            }
        }
    }
    if !looked && !ix.calls.is_empty() {
        v.not_judged.insert(Promise::P8);
    }
}

/// P9: an answer to one scope never shows or changes another's job.
fn p9_scopes(ix: &Index<'_>, v: &mut Verdict) {
    for c in &ix.calls {
        if !c.ok() {
            continue;
        }
        let mut about: Vec<&str> = Vec::new();
        match c.op {
            Op::Stop { run, .. }
            | Op::Remove { run }
            | Op::Keep { run, .. }
            | Op::Seen { run, .. }
            | Op::Get { run }
            | Op::Input { run, .. }
            | Op::CloseInput { run }
            | Op::Signal { run, .. }
            | Op::Resize { run, .. }
            | Op::Attach { run, .. }
            | Op::Output { run, .. } => about.push(run),
            _ => {}
        }
        match c.answer {
            Some((_, Answer::Rows(rows))) => about.extend(rows.iter().map(|r| r.run.as_str())),
            Some((_, Answer::Started { run, .. })) => about.push(run),
            Some((_, Answer::Lines { lines, .. })) => {
                about.extend(lines.iter().map(|l| l.run.as_str()))
            }
            _ => {}
        }
        for run in about {
            if let Some((start, owner)) = ix.started(run)
                && owner != c.scope
            {
                v.accuse(
                    Promise::P9,
                    vec![start, c.sent],
                    format!("scope {} reached {run} of scope {owner}", c.scope),
                );
            }
        }
    }
}

/// P10: a job, its status or the callback it owes is never lost without a caller being told.
/// P10: a removal answered is kept. After a machine crash it may not be yet (two syncs); after execd alone
/// ended, only as [`Index::removal_not_saved`] says, with its output told as a gap: lost, or with its own status, where its
/// keeper left that in the spool as it was removed.
fn p10_removed(ix: &Index<'_>, v: &mut Verdict) {
    for c in &ix.calls {
        let (Op::Remove { run }, Some((answered, _))) = (c.op, c.answer) else {
            continue;
        };
        if !c.ok() {
            continue;
        }
        let again = ix
            .calls
            .iter()
            .filter(|s| matches!(s.op, Op::Start { run: r, .. } if r == run) && s.sent > c.sent)
            .map(|s| s.sent)
            .min()
            .unwrap_or(usize::MAX);
        for l in ix.calls.iter().filter(|l| l.sent > answered) {
            let Some((at, answer)) = l.answer else {
                continue;
            };
            if at > again || ix.losses.iter().any(|d| (c.sent..at).contains(d)) {
                continue;
            }
            let back = match (l.op, answer) {
                (_, Answer::Rows(rows)) => rows.iter().find(|r| r.run == *run).map(|r| {
                    let own = ix.seen.iter().find_map(|(_, w)| match w {
                        Witness::Exited { run: r, code } if r == run => Some(*code),
                        _ => None,
                    });
                    let said = r.ended.is_none_or(|code| code == LOST || Some(code) == own);
                    said && ix.removal_not_saved(run, at)
                }),
                (Op::Output { run: r, .. }, Answer::Output { chunks, .. }) if r == run => {
                    let empty = chunks.iter().all(|k| k.data.is_empty());
                    Some(empty && ix.removal_not_saved(run, at))
                }
                _ => None,
            };
            if back == Some(false) {
                v.accuse(
                    Promise::P10,
                    vec![answered, at],
                    format!("{run}: removed, and it is back"),
                );
                return;
            }
        }
    }
}

fn p10_loss(ix: &Index<'_>, v: &mut Verdict) {
    for run in ix.runs() {
        let Some((start, scope)) = ix.started(run) else {
            continue;
        };
        // Where it was first accepted, and whether by a claim.
        let accepted = ix.calls.iter().find_map(|c| match c.answer {
            Some((at, Answer::Started { run: r, .. })) if r == run && c.scope == scope => {
                Some((at, matches!(c.op, Op::Start { key: Some(_), .. })))
            }
            _ => None,
        });
        let exit = ix.seen.iter().find_map(|(at, w)| match w {
            Witness::Exited { run: r, code } if r == run => Some((*at, *code)),
            _ => None,
        });
        // A start that said its job is not on disk yet allows its loss to a restart, and what was asked of
        // the job since with it.
        let unsaved = ix.calls.iter().any(|c| {
            matches!(c.answer, Some((_, Answer::Started { run: r, unsaved: true })) if r == run)
        }) && ix.faulted().is_some();
        // An accepted job stays listed until a removal, with its own status or the one that says it is lost.
        if let Some((at, claim)) = accepted
            && !ix.removal_asked(run)
        {
            let kept = ix.kept_through_loss(at, claim) && !unsaved;
            match ix.list(scope) {
                None => {
                    v.not_judged.insert(Promise::P10);
                }
                Some((at, rows)) => match rows.iter().find(|r| r.run == run) {
                    None if !kept => {}
                    None => v.accuse(
                        Promise::P10,
                        vec![start, at],
                        format!("{run} is gone and nothing said so"),
                    ),
                    Some(row) => {
                        // A command records that it exits before it has: a SIGKILL sent to it may
                        // still land.
                        let killed = |code| code == 128 + 9 && ix.signal_sent(run, "SIGKILL");
                        if let (Some(code), Some((seen, own))) = (row.ended, exit)
                            && code != own
                            && (code != -1 || ix.restarted_only)
                            && !killed(code)
                            && !(code == SPOOL_FAILED && ix.output_dropped(run))
                        {
                            v.accuse(
                                Promise::P10,
                                vec![seen, at],
                                format!("{run} exited {own} and is listed as {code}"),
                            );
                        }
                    }
                },
            }
        }
        // A callback accepted is made once the job has ended.
        for c in &ix.calls {
            let asked = matches!(c.op, Op::Keep { run: r, notify: true } if r == run) && c.ok();
            let lost = c.answer.is_some_and(|a| {
                !ix.kept_through_loss(a.0, false)
                    || (*a.1 == Answer::Unsaved && ix.faulted().is_some())
            });
            // A loss that is said is not a silent one: the caller asks again.
            let said = ix.calls.iter().any(|l| {
                matches!(l.answer, Some((_, Answer::Rows(rows))) if rows.iter().any(|r| r.run == run && r.notify_lost))
            });
            let lost = lost || said || unsaved;
            if !asked || lost || ix.removal_asked(run) {
                continue;
            }
            let called = ix
                .seen
                .iter()
                .any(|(_, w)| matches!(w, Witness::Called { run: r } if r == run));
            match ix.processes(run) {
                Some((at, alive)) if alive.is_empty() && !called => v.accuse(
                    Promise::P10,
                    vec![c.sent, at],
                    format!("{run} ended and the callback it was asked for never came"),
                ),
                Some(_) => {}
                None => {
                    v.not_judged.insert(Promise::P10);
                }
            }
        }
    }
}

/// P11, reads: a file no one here writes is read whole, as a plain read of the disk gives it.
fn p11_reads(ix: &Index<'_>, v: &mut Verdict) {
    for (file, ops) in by_file(ix) {
        if !only_witnessed(&ops) {
            continue;
        }
        let sights: Vec<&FileOp<'_>> = ops.iter().filter(|o| o.call.is_none()).collect();
        for o in ops.iter().filter(|o| o.call.is_some()) {
            let Does::Read(value) = o.does else { continue };
            if !sights
                .iter()
                .any(|s| matches!(s.does, Does::Read(v) if v == value))
            {
                let mut events: Vec<usize> = sights.iter().map(|s| s.sent).collect();
                events.extend([o.sent, o.answered()]);
                v.accuse(
                    Promise::P11,
                    events,
                    format!("{file}: read as {value:?}, which a plain read never gave"),
                );
            }
        }
    }
}

/// P11, writes: a write that succeeded left the file's owner, mode and kind as they were.
fn p11_writes(ix: &Index<'_>, v: &mut Verdict) {
    let metas: Vec<(usize, &str, Meta)> = ix
        .seen
        .iter()
        .filter_map(|(at, w)| match w {
            Witness::Meta { file, meta } => Some((*at, file.as_str(), *meta)),
            _ => None,
        })
        .collect();
    for c in &ix.calls {
        let (Op::Write { path, .. }, Some((answered, Answer::Ok))) = (c.op, c.answer) else {
            continue;
        };
        let file = ix.file(c.id, path);
        let of = |m: &&(usize, &str, Meta)| m.1 == file;
        let Some(before) = metas.iter().filter(of).rev().find(|m| m.0 < c.sent) else {
            continue;
        };
        let Some(after) = metas.iter().filter(of).find(|m| m.0 > answered) else {
            v.not_judged.insert(Promise::P11);
            continue;
        };
        // A delete or an upload between the two sights may have made another file.
        let remade = ix.calls.iter().any(|d| {
            let touches = match d.op {
                Op::Delete { path } => {
                    let dir = ix.file(d.id, path);
                    overlaps(dir, file) && file.starts_with(dir)
                }
                Op::Upload { files } => files.iter().any(|(p, _)| ix.file(d.id, p) == file),
                _ => false,
            };
            touches && d.sent < after.0 && d.answer.is_none_or(|a| a.0 > before.0)
        });
        if !remade && before.2 != after.2 {
            v.accuse(
                Promise::P11,
                vec![before.0, c.sent, answered, after.0],
                format!(
                    "{file} was {:?} and is {:?} after a write",
                    before.2, after.2
                ),
            );
        }
    }
}

/// P11, input: what a job reads is what was sent to it: each input whole if answered, at most a piece
/// from its start if not, in an order the answers allow, and nothing else.
fn p11_input(ix: &Index<'_>, v: &mut Verdict) {
    for run in ix.runs() {
        let mut got = Vec::new();
        let mut events = Vec::new();
        for (at, w) in &ix.seen {
            if let Witness::Received { run: r, data } = w
                && r == run
            {
                got.extend_from_slice(data.as_bytes());
                events.push(*at);
            }
        }
        if got.is_empty() {
            continue;
        }
        let sent: Vec<(&Call<'_>, &[u8])> = ix
            .calls
            .iter()
            .filter_map(|c| match c.op {
                Op::Input { run: r, data } if r == run => Some((c, data.as_bytes())),
                _ => None,
            })
            .collect();
        match arrives(&got, &sent) {
            Found::Order => {}
            Found::TooMany => v.too_ambiguous.push((Promise::P11, run.to_string())),
            Found::None => {
                events.extend(sent.iter().map(|(c, _)| c.sent));
                events.sort_unstable();
                v.accuse(
                    Promise::P11,
                    events,
                    format!("{run} read bytes that are not what was sent to it"),
                );
            }
        }
    }
}

/// P11, signals and the end of input: a job gets only what was sent to it, and what was accepted
/// lands.
fn p11_signals(ix: &Index<'_>, v: &mut Verdict) {
    for (at, w) in &ix.seen {
        let calm = ix.faulted().is_none_or(|f| f > *at);
        match w {
            Witness::Caught { run, signal } if calm && !ix.signal_sent(run, signal) => {
                v.accuse(
                    Promise::P11,
                    vec![*at],
                    format!("{run} got {signal}, which nobody sent"),
                );
            }
            Witness::InputEnded { run } => input_ended(ix, v, run, *at, calm),
            _ => {}
        }
    }
    // A SIGKILL that was sent leaves the command dead.
    for c in &ix.calls {
        let (Op::Signal { run, signal }, Some((answered, Answer::Ok))) = (c.op, c.answer) else {
            continue;
        };
        if signal != "SIGKILL" {
            continue;
        }
        let command = ix.seen.iter().find_map(|(_, w)| match w {
            Witness::Ran { run: r, pid } if r == run => Some(*pid),
            _ => None,
        });
        match (command, ix.processes(run)) {
            (Some(pid), Some((seen, alive))) if alive.contains(&pid) => v.accuse(
                Promise::P11,
                vec![c.sent, answered, seen],
                format!("{run} was sent SIGKILL and its command is alive"),
            ),
            (Some(_), None) => {
                v.not_judged.insert(Promise::P11);
            }
            _ => {}
        }
    }
}

/// The end of `run`'s input came at `at`: someone closed it, and everything accepted before the
/// close came first.
fn input_ended(ix: &Index<'_>, v: &mut Verdict, run: &str, at: usize, calm: bool) {
    let close = ix
        .calls
        .iter()
        .find(|c| matches!(c.op, Op::CloseInput { run: r } if r == run));
    // A pipe also closes when execd dies or the job is stopped.
    let Some(close) = close else {
        let stopped = ix
            .calls
            .iter()
            .any(|c| matches!(c.op, Op::Stop { run: r, .. } if r == run));
        if calm && !stopped && !ix.removal_asked(run) {
            v.accuse(
                Promise::P11,
                vec![at],
                format!("{run} read the end of its input, which nobody closed"),
            );
        }
        return;
    };
    let got: Vec<u8> = ix
        .seen
        .iter()
        .filter_map(|(_, w)| match w {
            Witness::Received { run: r, data } if r == run => Some(data.as_bytes()),
            _ => None,
        })
        .flatten()
        .copied()
        .collect();
    for c in &ix.calls {
        let Op::Input { run: r, data } = c.op else {
            continue;
        };
        let before = c.answer.is_some_and(|a| a.0 < close.sent);
        if r == run
            && c.ok()
            && before
            && !data.is_empty()
            && !got.windows(data.len()).any(|w| w == data.as_bytes())
        {
            v.accuse(
                Promise::P11,
                vec![c.sent, close.sent, at],
                format!("{run}: input was accepted, and its end came without it"),
            );
        }
    }
}

/// P11, retire: idle means no command is running, and intake then stays shut until it is reopened.
fn p11_retire(ix: &Index<'_>, v: &mut Verdict) {
    for r in &ix.calls {
        let (Op::Retire, Some((idle, Answer::Retired { idle: true, .. }))) = (r.op, r.answer)
        else {
            continue;
        };
        for run in ix.runs() {
            let ran = ix.seen.iter().find_map(|(at, w)| {
                matches!(w, Witness::Ran { run: x, .. } if x == run).then_some(*at)
            });
            let over = ix.seen.iter().any(|(at, w)| {
                *at < idle && matches!(w, Witness::Exited { run: x, .. } if x == run)
            });
            // Nothing else may have ended it: no stop, signal or fault before the answer.
            let ended = ix.faulted().is_some_and(|f| f < idle)
                || ix.calls.iter().any(|c| {
                    c.sent < idle
                        && (ix.removes(c, run)
                            || matches!(c.op, Op::Stop { run: x, .. } | Op::Signal { run: x, .. } if x == run)
                            || matches!(c.op, Op::Exec { run: x, .. } if x == run && ix.left.contains_key(&c.id)))
                });
            if let Some(ran) = ran
                && ran < r.sent
                && !over
                && !ended
            {
                v.accuse(
                    Promise::P11,
                    vec![ran, r.sent, idle],
                    format!("idle was answered while {run} ran"),
                );
            }
        }
        // The lease of a retire nobody commits runs out before the run settles.
        let until = ix
            .calls
            .iter()
            .find(|o| matches!(o.op, Op::Reopen) && o.sent > r.sent)
            .map(|o| o.sent)
            .into_iter()
            .chain(ix.faults.iter().copied().find(|f| *f > r.sent))
            .chain(ix.settled)
            .min();
        for c in &ix.calls {
            let control = matches!(c.op, Op::Commit | Op::Reopen | Op::Retire);
            if !control && c.sent > idle && c.ok() && until.is_none_or(|u| c.sent < u) {
                v.accuse(
                    Promise::P11,
                    vec![r.sent, idle, c.sent],
                    format!("{:?} was served while intake was shut", c.op),
                );
            }
        }
    }
}

/// Whether `got` is the start of what the inputs `sent` can have put in a pipe.
fn arrives(got: &[u8], sent: &[(&Call<'_>, &[u8])]) -> Found {
    if sent.len() > 128 {
        return Found::TooMany;
    }
    let mut seen = BTreeSet::new();
    let mut todo = vec![(0u128, 0usize)];
    while let Some((used, at)) = todo.pop() {
        if at == got.len() {
            return Found::Order;
        }
        for (i, (c, data)) in sent.iter().enumerate() {
            // An input answered before this one was sent goes first.
            let early = sent.iter().enumerate().any(|(j, (b, _))| {
                used & (1 << j) == 0 && b.ok() && b.answer.is_some_and(|a| a.0 < c.sent)
            });
            if used & (1 << i) != 0 || early {
                continue;
            }
            let rest = &got[at..];
            let common = rest.iter().zip(*data).take_while(|(a, b)| a == b).count();
            // The job may stop reading inside an input; one not answered may have landed in part.
            if common == rest.len() {
                return Found::Order;
            }
            let landed = if c.ok() {
                if common < data.len() {
                    continue;
                }
                common..=common
            } else {
                1..=common
            };
            for n in landed {
                let next = (used | (1 << i), at + n);
                if seen.insert(next) {
                    if seen.len() > MAX_STATES {
                        return Found::TooMany;
                    }
                    todo.push(next);
                }
            }
        }
    }
    Found::None
}

/// Whether one path is the other or holds it.
fn overlaps(a: &str, b: &str) -> bool {
    let under = |a: &str, b: &str| a.strip_prefix(b).is_some_and(|r| r.starts_with('/'));
    a == b || under(a, b) || under(b, a)
}

/// P12: of two changes to overlapping files, the one that asked for the lock later is not given it
/// first, unless the earlier one's client has gone or it was already answered.
fn p12_order(ix: &Index<'_>, v: &mut Verdict) {
    let point = |id: u32, name: &str| {
        ix.points
            .iter()
            .find(|(_, n, i)| *n == name && *i == Some(id))
            .map(|p| p.0)
    };
    let changes: Vec<(&Call<'_>, Vec<&str>)> = ix
        .calls
        .iter()
        .filter_map(|c| {
            let files = match c.op {
                Op::Write { path, .. } | Op::Delete { path } => vec![ix.file(c.id, path)],
                // An upload locks where it unpacks: a name outside that is refused, never locked.
                Op::Upload { files } => files
                    .iter()
                    .filter(|(p, _)| !p.starts_with('/'))
                    .map(|(p, _)| ix.file(c.id, p))
                    .collect(),
                _ => return None,
            };
            Some((c, files))
        })
        .collect();
    for (a, mine) in &changes {
        for (b, theirs) in &changes {
            let conflict =
                a.id != b.id && mine.iter().any(|x| theirs.iter().any(|y| overlaps(x, y)));
            // `a` was still under way when `b` was sent.
            if !conflict || b.sent < a.sent || a.answer.is_some_and(|x| x.0 < b.sent) {
                continue;
            }
            let (Some(asked_a), Some(asked_b)) = (point(a.id, QUEUED), point(b.id, QUEUED)) else {
                if a.ok() || b.ok() {
                    v.not_judged.insert(Promise::P12);
                }
                continue;
            };
            // Reports of two requests under way at once arrive in either order: who asked first is known
            // only where one had asked before the other was sent.
            if asked_a > b.sent {
                continue;
            }
            let (first, second, after) = (a, b, asked_b);
            let Some(given) = point(second.id, GRANTED) else {
                if second.ok() {
                    v.not_judged.insert(Promise::P12);
                }
                continue;
            };
            // An execd that ended between the two took its queue with it.
            let asked = asked_a.min(asked_b);
            if ix.deaths.iter().any(|d| asked < *d && *d < given) {
                continue;
            }
            let before = |at: Option<usize>| at.is_some_and(|at| at < given);
            if !before(point(first.id, GRANTED))
                && !before(ix.left.get(&first.id).copied())
                && !before(first.answer.map(|x| x.0))
            {
                v.accuse(
                    Promise::P12,
                    vec![first.sent, second.sent, after, given],
                    format!(
                        "operation {} was given its lock ahead of {}, which asked first",
                        second.id, first.id
                    ),
                );
            }
        }
    }
}
