//! jobs: sandbox jobs, natively. A job is a command that outlives the request that started it: it
//! runs in a process group of its own, its output (stdout and stderr, combined) is kept by byte
//! offset, and it ends when its group is empty. Every job belongs to a *scope*, an opaque name for
//! one session's jobs, and an operation only ever sees the jobs of its own scope.
//!
//! **Bounds.**
//!
//! - *Output*: at least the last [`crate::Options::job_output_retention`] bytes per job (8 MiB, the spec's
//!   floor), in one log of segments in the job's spool that its keeper writes and execd only reads
//!   ([`crate::log`]); in memory, nothing. Older bytes are dropped a segment at a time and read back as a
//!   gap. A slow `attach` never slows the job (it reads a gap instead).
//! - *The table*: one entry per job the agent has started and not removed. The agent keeps at most
//!   `MAX_YIELDED_JOBS` (4) + `MAX_INTENDED_JOBS` (8) running and `MAX_ENDED_JOBS` (8) ended jobs
//!   per session, and removes them (`remove`, `kill` with `remove`, `wipe`) when the session lets
//!   them go, so a session holds at most 20 entries, 160 MiB of output at the floor. An ended job a
//!   client never frees is bounded by the retention ([`crate::Retention`], [`sweep`]): its output
//!   goes after 15 min or past 256 MiB over ended jobs, its entry past 256 ended entries. N concurrent cold callers (N sessions)
//!   hold N times that, as the sandbox's own memory allows.
//! - *A read*: answers at most the output held, so `max` cannot ask for more than the retention.
//! - *Streams* (`attach`, a held `start`): the same bounded channel as streaming, one task each, freed
//!   when the stream ends or its client leaves.
//! - *The follower*: one task per running job publishes where its output ends each time its log is written
//!   ([`output`]); it ends with the job.

use std::os::fd::{AsFd, OwnedFd};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use nix::sys::signal::Signal;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::answer;
use crate::exec::{self, Cut, Sink};
use crate::fault::{self, At, Who};
use crate::fence::{self, Join};
use crate::frame::{self, FRAME_MAX};
use crate::http::{self, Line, Request, Resp};
use crate::job_kernel::{
    self as kernel, Act, Admit, Alive, Attach, Begin, Ev, Follow, Gate, Keeper, Kind, Launch,
    Persist, Pick, Rec, Recovery, Refusal, Removal, Replied, Resizable, Sink as Dest, Size, Sweep,
    Term, Unsent,
};
use crate::kept::Spec;
use crate::ledger::{Entry, Idem, Ledger, Saved};
use crate::notify::{self, Notifier, NotifyTarget};
use crate::pipes;
use crate::proc::{self, locked};
use crate::refused::Refused;
use crate::runas;
use crate::spool::Spool;
use crate::stamp;
use crate::term;
use crate::{Ctx, Retention, StreamEnd, StreamStart};

pub(crate) mod budget;
pub(crate) mod logs;
use budget::Budget;
pub(crate) mod output;

/// `(scope, id)`: a job's address.
pub(crate) type Key = kernel::Key;

/// One job, shared between its supervisor, its pumps and the requests that name it.
pub(crate) type JobCell = Arc<Mutex<Job>>;

/// One job, as the endpoint keeps it. Its life (phase, who owns it, what was seen, removed) is
/// [`kernel::State`], changed only by [`kernel::step`]; the rest is what the shell holds for it.
pub(crate) struct Job {
    /// What every process of the job carries in its environment ([`proc::JOB_MARK_ENV`]).
    mark: String,
    /// The path of the job's cgroup when it is fenced by one (`crate::fence`); `None`: unfenced, its
    /// processes are its group's and those carrying its mark. Saved in the ledger, so a restart
    /// adopts the cgroup.
    fence: Option<String>,
    /// Which spawn its process group is, for a signal by number ([`proc::Pg`]); 0 before the spawn.
    sp: u64,
    label: String,
    /// `start`'s `name` (ADR 0005, L3): unique among the scope's running jobs, and what a log reader filters by.
    /// `label` is the other member: a free-form note `list` echoes, not unique, not checked.
    name: Option<String>,
    /// Which run of `name` this is: 1 for the first, one more for each later start of it; 0 for an unnamed job.
    run: u64,
    /// A named job's the greatest run of its name the table holds: its output is kept for the deadlines the
    /// retention would take it at (L10), until a later run starts. Only the byte budget takes it.
    last: bool,
    /// The bytes of output the job's log keeps: the server's retention, or the start's `retain_bytes`.
    retain: usize,
    /// What the job runs, as `list` reports it.
    argv: Argv,
    /// The offsets of the first byte its output holds and of the next one, as last published: every byte in
    /// `out_base..out_end` is in its log, or is a gap a read of it says.
    out_base: u64,
    out_end: u64,
    /// The output itself ([`output`]): never locked with this cell's lock held.
    output: output::Shared,
    /// Its spool's directory, which the ledger records, while it has one.
    spool_dir: Option<std::path::PathBuf>,
    k: kernel::State,
    /// The latest `keep`'s `notify` (notify), if it carried one.
    pub notify: Option<NotifyTarget>,
    /// A restart dropped the target this job had, and no `keep` has answered that since.
    notify_lost: bool,
    /// When it calls back.
    pub notifier: Notifier,
    /// When the run was born, unix ns, issued by [`Map::insert`] and never shared: the run's start in the log
    /// and its identity in a log cursor. 0 until it is in the table.
    born: u64,
    /// When it ended, unix ns ([`Job::stamp_end`]); 0 until then.
    end_ns: u64,
    /// When the last record of its output was read, as last published.
    last_ns: u64,
    /// Its output, as last looked at, ends in a loss: a gap is told after its last line.
    end_lost: bool,
    /// Publishes the output while the job runs ([`output::follow`]).
    follow: Option<Arc<output::Follower>>,
    /// Its numbers say nothing yet: its log has not been looked at since this execd started, or, of an ended
    /// job with no verdict, its end is not known. Reads are refused until a look works.
    unseen: bool,
    /// The keeper's word on where its output ended, when this execd heard it say so.
    said: Option<pipes::Verdict>,
    /// The limit its keeper was last told ([`shrink`]); 0: none yet.
    told: u64,
    /// Its keeper is being told one ([`tell_its_limit`]).
    telling: bool,
    /// The job's open stdin, when it was started with `stdin_open`.
    stdin: Option<Arc<JobStdin>>,
    /// Streams open on it now (an `attach`, a held start): a terminal someone watches is attached.
    streams: usize,
    /// The start's idempotency key and spec digest, for the ledger (the table's own record of the key is
    /// [`kernel::Rec`]); `None` for an unkeyed start. Written once, at the start or the restart.
    idem: Option<Idem>,
    /// The retention dropped this job's output and kept its entry (a *tombstone*, [`sweep`]): the
    /// log holds nothing at the end offset, the spool is gone, and the ledger says so
    /// ([`crate::ledger::Entry::out`]), so a restart answers from the same offset. Never unset.
    tombstoned: bool,
    /// The keeper of the job's pipes (`pipes.rs`); `None` for a job whose stdout is its spool file (a
    /// terminal, or one an execd without pipes started).
    keeper: Option<Arc<str>>,
    /// The keeper of its pipes ended holding bytes of it, or the disk took nothing: a loss, declared as a
    /// gap when the job's end is published ([`output::finish`]).
    pipes_lost: bool,
    /// The job ended and its output is not yet on disk ([`settle`]): the ledger keeps it as running
    /// ([`Entry::unended`]), so no durable row says ended ahead of the output, and the retention leaves it.
    unsynced: bool,
    /// The ledger never vouches for its output: a sync of it failed, or a restart found it over
    /// (`persist::found_over_unvouched`).
    unvouched: bool,
    /// Whether it ran out of memory ([`fence::oom_killed`]), read at its end. `None` until then, and where
    /// that is not known.
    oom_killed: Option<bool>,
    /// An unkeyed start with no cgroup, whose row is saved before its spawn (`kernel::fence::unnamed_intent`).
    intent: bool,
}

/// A job's command and arguments (never its environment), kept with it and in the ledger.
#[derive(Clone, Default)]
pub(crate) struct Argv {
    pub command: String,
    pub args: Vec<String>,
}

impl Job {
    /// Whether it ran out of memory, once it is said to have ended.
    fn oom_killed(&self) -> Option<bool> {
        self.oom_killed.filter(|_| self.k.ended())
    }

    /// The end's stamp, set once, when the job is first known ended: at or after its last read and its birth.
    fn stamp_end(&mut self) {
        if self.end_ns == 0 && self.k.ended() {
            self.end_ns = kernel::logs::log_stamp(stamp::now_ns(), self.last_ns.max(self.born));
        }
    }

    /// The job's process group as a signal names it: the kernel's number and the spawn it is.
    fn pg(&self) -> proc::Pg {
        proc::Pg {
            id: self.k.pgid(),
            sp: self.sp,
        }
    }
}

/// `notify` reads the kernel's `removed` as a field of the job.
impl std::ops::Deref for Job {
    type Target = kernel::State;

    fn deref(&self) -> &kernel::State {
        &self.k
    }
}

/// The table, and the index of its named jobs: scope, then name, then the jobs that hold the name (every run
/// the table still has). Changed only through [`Map::insert`] and [`Map::take`], under the same lock as the
/// table, so a start's admission and its insert stay one critical section and a lookup of a name costs the
/// name's runs, not the table.
///
/// `marks` is the other half of a name's identity: the greatest run ever issued for each `(scope, name)`, which
/// [`Map::insert`] raises and [`Map::take`] never lowers (LG2), so a run number is never issued twice. It is
/// seeded from the ledger's marks at a restart ([`recover`]), which keeps them across the rows of removed jobs.
/// It holds one number for every name a scope ever used (see `ARCHITECTURE.md`, "A name's run").
#[derive(Default)]
pub(crate) struct Map {
    table: kernel::Table<JobCell>,
    names: std::collections::HashMap<String, std::collections::HashMap<String, Vec<JobCell>>>,
    /// The name of each named job, by key: a take finds the job's place in `names` without its lock (the sweep
    /// takes a job it holds the lock of).
    named: std::collections::HashMap<(String, String), String>,
    marks: std::collections::HashMap<String, std::collections::HashMap<String, u64>>,
    /// The greatest stamp a run has been born or ended at (`execd_jobs::logs::log_stamp`).
    clock: u64,
}

impl std::ops::Deref for Map {
    type Target = kernel::Table<JobCell>;

    fn deref(&self) -> &Self::Target {
        &self.table
    }
}

impl std::ops::DerefMut for Map {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.table
    }
}

impl Map {
    /// [`kernel::Table::insert`], and the job's place in the name index.
    fn insert(&mut self, key: Key, cell: JobCell) {
        // Stamped here, under the table's lock: a reader that sees a run has seen every run born before it.
        let name = {
            let mut j = locked(&cell);
            if j.born == 0 {
                j.born = kernel::logs::log_stamp(stamp::now_ns(), self.clock);
            }
            self.clock = self.clock.max(j.born).max(j.end_ns);
            j.name.clone()
        };
        if let Some(name) = name {
            let run = locked(&cell).run;
            self.raise_mark(&key.0, &name, run);
            self.named.insert(key.clone(), name.clone());
            self.names
                .entry(key.0.clone())
                .or_default()
                .entry(name)
                .or_default()
                .push(cell.clone());
        }
        self.table.insert(key, cell);
    }

    /// A run of `name` exists (issued, or restored from the ledger): its mark is no less than it.
    fn raise_mark(&mut self, scope: &str, name: &str, run: u64) {
        let m = self
            .marks
            .entry(scope.to_string())
            .or_default()
            .entry(name.to_string())
            .or_insert(0);
        *m = kernel::logs::mark_raise(*m, run);
    }

    /// The name's high-water mark in `scope`: the greatest run ever issued for it (0: none).
    fn mark(&self, scope: &str, name: &str) -> u64 {
        self.marks
            .get(scope)
            .and_then(|n| n.get(name))
            .copied()
            .unwrap_or(0)
    }

    /// [`kernel::Table::take`], and the taken jobs' leaving the name index (never the name's mark).
    fn take(&mut self, checked: &[(Key, JobCell)]) -> Vec<(Key, JobCell)> {
        let taken = self.table.take(checked, Arc::ptr_eq);
        for (key, cell) in &taken {
            let scope = &key.0;
            let Some(name) = self.named.remove(key) else {
                continue;
            };
            let Some(names) = self.names.get_mut(scope) else {
                continue;
            };
            if let Some(runs) = names.get_mut(&name) {
                runs.retain(|c| !Arc::ptr_eq(c, cell));
                let held_last = runs.iter().map(|c| locked(c).run).max().unwrap_or(0);
                if let Some(m) = self.marks.get_mut(scope).and_then(|n| n.get_mut(&name)) {
                    *m = kernel::logs::mark_take(*m, held_last);
                }
                if runs.is_empty() {
                    names.remove(&name);
                }
            }
            if names.is_empty() {
                self.names.remove(scope);
            }
        }
        taken
    }

    /// The jobs of `scope` that hold `name`: its runs the table has.
    fn runs(&self, scope: &str, name: &str) -> &[JobCell] {
        self.names
            .get(scope)
            .and_then(|n| n.get(name))
            .map_or(&[], Vec::as_slice)
    }
}

/// Every job, by `(scope, id)`, and a counter bumped on every change a stream may be waiting for.
pub(crate) struct Jobs {
    map: Mutex<Map>,
    changed: watch::Sender<u64>,
    /// [`crate::Handle::activity_changed`]'s counter.
    activity: Arc<watch::Sender<u64>>,
    /// The table's jobs, kept across a restart of execd ([`crate::ledger`]).
    ledger: Ledger,
    /// Wakes the retention sweeper ([`start_retention`]). Coalescing: one `notify_one` per event a
    /// sweep may act on (a job ended, a stream closed, a callback settled, a restart recovered) and
    /// never one per sweep.
    retention: tokio::sync::Notify,
    /// The running jobs' output budget ([`crate::Options::running_bytes`]).
    running: Budget,
    /// A stop of execd has killed every group: every row written from now says so (S6, [`record_stopped`]).
    halted: AtomicBool,
    /// Read by each removal from its take until its files are gone and its row saved; a graceful stop writes it
    /// and keeps it ([`Jobs::seal_removals`]).
    removing: Arc<tokio::sync::RwLock<()>>,
}

impl Jobs {
    pub fn new(activity: Arc<watch::Sender<u64>>, ledger: Ledger) -> Self {
        Self {
            map: Mutex::default(),
            changed: watch::Sender::new(0),
            activity,
            ledger,
            retention: tokio::sync::Notify::new(),
            running: Budget::new(0, 0),
            halted: AtomicBool::new(false),
            removing: Arc::default(),
        }
    }

    /// Keep the running jobs' output within `total`; a job that asks for nothing wants `default`.
    pub(crate) fn bounded(mut self, total: u64, default: u64) -> Self {
        self.running = Budget::new(total, default);
        self
    }

    /// The jobs ledger, for the paths that write it off the runtime ([`crate::Ctx::save_jobs`]).
    pub(crate) fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    /// Record the table's jobs in the ledger: every job that has a group and is not removed. Called
    /// with no job's lock held, at each change of a job's life (spawn, shell exit, end, keep,
    /// removal); a no-op without [`crate::Options::state_dir`]. Blocking, and each change appends the
    /// rows that differ (`ledger.rs`): every caller runs it off the runtime thread, holding a disk turn
    /// ([`crate::Ctx::save_jobs`]).
    pub fn save(&self) -> bool {
        if !self.ledger.enabled() {
            return true;
        }
        self.ledger.save(|| self.entries())
    }

    /// [`Self::save`] whole: the table as one file, its log folded. For the writes that must leave
    /// [`crate::ledger`]'s file complete — a retention sweep's one pass and a restart's (`jobs::recover`)
    /// — where the cost is one write per sweep, not per life change, and an execd that knows nothing of
    /// the log still reads the file.
    pub fn save_whole(&self) {
        if !self.ledger.enabled() {
            return;
        }
        self.ledger.save_whole(|| self.entries());
    }

    /// [`Self::save`] for a keyed start's claim: durable, and how it came out (K10). Blocking; a start
    /// runs it off the runtime ([`crate::Ctx::claim_jobs`]).
    pub(crate) fn claim(&self) -> Persist {
        self.ledger.claim(|| self.entries())
    }

    /// What the ledger holds of the table: each job that has a group (or a keyed intent) and is not removed.
    fn entries(&self) -> Vec<Entry> {
        let cells = locked(&self.map).all();
        cells
            .into_iter()
            .filter_map(|((scope, id), cell)| {
                let j = locked(&cell);
                let keeper = j
                    .stdin
                    .as_ref()
                    .and_then(|s| s.term.as_ref())
                    .map(|t| t.keeper_pid);
                let row = Entry::of(
                    (&scope, &id),
                    &j.label,
                    j.name.as_deref().map(|n| (n, j.run)),
                    j.retain,
                    &j.argv,
                    &j.mark,
                    j.fence.as_deref(),
                    &j.k,
                    j.spool_dir.as_deref(),
                    j.tombstoned.then_some(j.out_end),
                    keeper,
                    j.idem.as_ref(),
                    j.intent,
                    j.keeper.as_deref(),
                    j.notify_lost,
                    // Final only: a withheld end is not, nor one not known.
                    (matches!(j.k.phase, kernel::Phase::Ended { .. })
                        && !j.tombstoned
                        && !j.unseen)
                        .then_some(j.out_end),
                )?;
                let mut row = row;
                (row.born, row.end_ns) = (j.born, j.end_ns);
                row.oom_killed = j.oom_killed;
                row.halted = self.halted.load(Ordering::Acquire);
                Some(
                    if kernel::persist::says_ended(j.unsynced, j.unvouched, j.tombstoned) {
                        row
                    } else {
                        row.unended()
                    },
                )
            })
            .collect()
    }

    fn bump(&self) {
        self.bump_output();
        self.bump_activity();
    }

    /// Output came or went: readers look again. Not activity, or a server that prints would keep an idle machine awake.
    fn bump_output(&self) {
        self.changed.send_modify(|v| *v = v.wrapping_add(1));
    }

    fn bump_activity(&self) {
        self.activity.send_modify(|v| *v = v.wrapping_add(1));
    }

    /// Every job in the table that has not ended (held or kept, any scope), and the kept ones of them.
    /// And how many jobs are owed a notify callback that is neither settled nor abandoned.
    pub fn alive(&self) -> (usize, Vec<crate::KeptJob>, usize) {
        let cells = locked(&self.map).all();
        let mut alive = 0;
        let mut owed = 0;
        let mut kept = Vec::new();
        for ((scope, id), cell) in cells {
            let j = locked(&cell);
            // An attempt in flight, a retry waiting out its backoff: owed and not yet settled.
            if !j.removed && j.notifier.owes() {
                owed += 1;
            }
            match j.k.alive() {
                Alive::No => {}
                Alive::Yes => alive += 1,
                Alive::Kept => {
                    alive += 1;
                    kept.push(crate::KeptJob {
                        pgid: j.k.pgid(),
                        scope,
                        id,
                    });
                }
            }
        }
        (alive, kept, owed)
    }

    /// The kept terminals that have not ended and whose keeper holds them: what a host that sleeps
    /// idle machines asks of each (a read, not a decision).
    pub fn terminals(&self) -> Vec<crate::Terminal> {
        let cells = locked(&self.map).all();
        let mut out = Vec::new();
        for ((scope, id), cell) in cells {
            let (pgid, mark, (rdev, fs), attached) = {
                let j = locked(&cell);
                if j.removed
                    || !matches!(j.k.term, Term::Open { .. })
                    || !matches!(j.k.alive(), Alive::Kept)
                {
                    continue;
                }
                let ids = j
                    .stdin
                    .as_ref()
                    .and_then(|s| s.term.as_ref())
                    .map_or((0, 0), |t| (t.pts_rdev, t.pts_fs));
                (j.k.pgid(), j.mark.clone(), ids, j.streams > 0)
            };
            // The same members the kill path signals: the group and every marked process that left it. Never the
            // keeper, which rides the job's cgroup but is execd's: it always has more than the terminal to wait
            // on, so a host that read it as a member would never find the terminal waiting.
            let mut members = proc::job_members(pgid, &mark).unwrap_or_default();
            let keeper = fence::of(&mark).and_then(|f| f.keeper());
            members.retain(|&pid| Some(pid) != keeper);
            out.push(crate::Terminal {
                scope,
                id,
                pgid,
                pts_rdev: rdev,
                pts_fs: fs,
                attached,
                // None where they cannot be seen: a terminal with no member is never one that waits.
                members,
            });
        }
        out
    }

    fn get(&self, key: &Key) -> Option<JobCell> {
        locked(&self.map).get(key)
    }

    /// The jobs of `scope` that `pick` names.
    fn in_scope(&self, scope: &str, pick: Pick<'_>) -> Vec<(Key, JobCell)> {
        locked(&self.map).in_scope(scope, pick)
    }

    /// Take the `checked` jobs out of the table; their pumps and timers stop. A key that now holds
    /// another job than the one checked keeps it (J10).
    async fn remove(&self, ctx: &Arc<Ctx>, checked: &[(Key, JobCell)]) -> usize {
        fault::point(At::RemoveTake, Who::Execd).await;
        let removing = self.removing.clone().read_owned().await;
        let cells = locked(&self.map).take(checked);
        let taken = cells.len();
        let outputs = self.release(cells);
        self.bump();
        // The files go on a thread of their own, after a batch still writing them ([`output::delete`]), and the row
        // is saved beside them. One task for both, so a handler dropped here still does both, counted as work in
        // flight until it has (RT5) and waited for by a graceful stop.
        let held = ctx.hold();
        let ctx = ctx.clone();
        let task = tokio::spawn(crate::fault::context::carried(async move {
            let files = async { outputs.is_empty() || output::delete_all(outputs).await };
            let row = async {
                fault::point(At::RemoveSave, Who::Execd).await;
                ctx.save_jobs().await
            };
            let (deleted, _) = tokio::join!(files, row);
            drop((held, removing));
            deleted
        }));
        if !matches!(task.await, Ok(true)) {
            crate::log_warn!("cannot delete a removed job's output: the deletion panicked");
        }
        taken
    }

    /// For a graceful stop of execd: waits for the removals under way, and no other starts after. A removal is
    /// then either done or never begun, and only a kill or a power cut can halve one.
    pub(crate) async fn seal_removals(&self) {
        // Never released: the server is leaving.
        std::mem::forget(self.removing.clone().write_owned().await);
    }

    /// The table's half of a removal, for cells already taken out of it: the kernel lets each go
    /// (`Ev::Taken`, the only step that sets `removed`), its callback is abandoned and its stdin
    /// closed, and its output is handed back if it has files. No I/O and no ledger write: the caller deletes
    /// them and writes the ledger where that is cheap ([`sweep`], off the runtime thread) — which
    /// is what [`Self::remove`] does inline.
    fn release(&self, cells: Vec<(Key, JobCell)>) -> Vec<output::Shared> {
        let mut outputs = Vec::new();
        for (_, cell) in cells {
            let mut j = locked(&cell);
            outputs.extend(let_go(&self.running, &mut j));
        }
        outputs
    }

    /// Ask the retention sweeper to look at the table soon ([`start_retention`]). Coalescing: a
    /// second call before the sweep runs costs one stored permit.
    pub(crate) fn wake_retention(&self) {
        self.retention.notify_one();
    }
}

/// The most a job may ask to keep when the ended-jobs budget is off: 1 GiB.
const RETAIN_MAX_UNBUDGETED: u64 = 1 << 30;

/// The most output the last runs of names keep between them when the ended-jobs budget is off (`0`): 1 GiB, the
/// most one job may ask for, so a single such run always fits, and the least that bounds a server that keeps a
/// last run for every name it was ever given. With a budget set the last runs are inside it (they are ended jobs,
/// and the byte pressure tombstones the oldest, last or not), so this is the same ceiling by another name there.
const LAST_RUNS_BYTES_MAX: u64 = RETAIN_MAX_UNBUDGETED;

/// The retention a start may ask for (LG3): from the server's own to the ended-jobs budget (a job's output
/// is only ever kept within it).
fn retain_range(ctx: &Ctx) -> (u64, u64) {
    let floor = ctx.opts.job_output_retention as u64;
    let cap = match ctx.opts.retention.bytes {
        0 => RETAIN_MAX_UNBUDGETED,
        b => b,
    };
    (floor, cap.max(floor))
}

/// Whether a job of `scope` that has not ended holds `name`, and the name's high-water mark (the greatest run
/// ever issued for it, 0: none), for [`kernel::logs::name_start`]. A job that is spawning, running or exited
/// holds it; one that ended does not. Read from the name's index, each job under its own lock (map first, then
/// cell). The mark is the table's, not the greatest run it still holds: a name whose runs were all removed
/// continues where it stopped.
fn name_state(map: &Map, scope: &str, name: &str) -> (bool, u64) {
    let held = map
        .runs(scope, name)
        .iter()
        .any(|cell| !locked(cell).k.ended());
    (held, map.mark(scope, name))
}

/// A start's `name`, decided by the kernel (LG1, LG2) over what the table holds: its run (`None` for an unnamed
/// job), or why it is refused.
fn admit_name(map: &Map, scope: &str, name: Option<&str>) -> Result<Option<u64>, Refused> {
    let Some(name) = name else {
        return Ok(None);
    };
    let (held, last_run) = name_state(map, scope, name);
    match kernel::logs::name_start(kernel::id_ok(name.as_bytes()), held, last_run) {
        kernel::logs::NameStart::Run(r) => Ok(Some(r)),
        kernel::logs::NameStart::Taken => Err(Refused::NameTaken),
        kernel::logs::NameStart::Bad => Err(Refused::BadName),
    }
}

/// `new` has started, and is the latest run of its name: the runs of the name before it stop being the last (L10),
/// as [`kernel::logs::demoted_by`] decides. Called once the run exists (its spawn, or its restore), never at
/// admission: a start that fails leaves the run before it the last, and its output protected.
fn demote_older(map: &Map, scope: &str, name: &str, new: &JobCell) {
    let new_run = locked(new).run;
    for cell in map.runs(scope, name) {
        if !Arc::ptr_eq(cell, new) {
            let mut j = locked(cell);
            if kernel::logs::demoted_by(j.run, new_run, true) {
                j.last = false;
            }
        }
    }
}

fn epoch() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------------------------
// Ended jobs: what is kept of one, and for how long.
//
// A job's end is the moment it stops being worth a stream and starts costing the server for as long
// as no client says `remove`: up to its retention of output (8 MiB, plus ≤1 MiB of stderr labels,
// plus <72 KiB in memory) and one table entry, forever. [`sweep`] bounds both, in two tiers, and
// touches nothing else:
//
// 1. **Tombstone** (on by default, 15 min and 256 MiB): drop the output, keep the entry. The entry
//    keeps its offset, `state: "ended"`, code, signal and end, and the log goes to `base == end`.
//    A late reader gets what it would get past the retention floor anyway: the status, and a gap
//    (`exec_endpoint.rs`, "dropping old output leaves a gap; offsets never move"). `attach` streams
//    one `{"gap": n}` and then the exit.
// 2. **Reap** (a count ceiling of 256, on; a clock, off): take the entry itself, through the same
//    gate `remove` takes (`removable`, `kernel::step(Ev::Remove { ended_counts: true })`,
//    `Table::take` with `Arc::ptr_eq`). Only then does a client get `404 no such job`, which the
//    client kernel calls terminal, and only past a ceiling or a deadline an operator asked for.
//
// Five things are never reaped, and three of them are why this module exists rather than a timer:
//
// - a job with an open stream (`streams > 0`): its output is the only copy of the last bytes, and
//   a take ends the stream early (J9). Registered under the job's own lock, in `attach` and at a
//   held start, so a sweep cannot find it at 0 while an attach is deciding to stream (see `attach`
//   in `serve_op`);
// - a job whose notify callback is owed (`Notifier::owes`): the take abandons the count and the
//   fleet never learns the end;
// - a job that is not `Phase::Ended`: a `Running`/`Exited` job's group can be *observed* empty and
//   fill again (`removable`'s second step), and its leftovers' bytes are still arriving;
// - a **keyed** job, ever: its key's record leaves with it (K8), so a reaped keyed job would let a
//   retried start run the command twice. It is tombstoned, never reaped (ARCHITECTURE.md: "a keyed
//   job must not be evicted");
// - a job whose remaining deadlines are all in the future.
//
// Every step is idempotent and atomic, in this order: the decision and the state change are one
// critical section under the job's lock; the ledger (the durable marker: the entry names no spool,
// and names the offset) is written before anything is unlinked; a crash between the two leaves a
// spool directory the next start deletes (`Spool::retain`). All of it runs off the runtime thread,
// and a sweep writes the ledger once however many jobs it touched.
// ---------------------------------------------------------------------------------------------

/// What the retention does with one ended job now, and why (for the log, and the tests).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Keep(Why),
    /// Drop its output, keep its entry.
    Tombstone(Why),
    /// Take its entry out.
    Reap(Why),
}

/// Why a job is kept, tombstoned or reaped. `name` is what the log says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Why {
    /// Not `Phase::Ended`.
    Running,
    /// A stream is open on it.
    Attached,
    /// Its output is still being synced.
    Syncing,
    /// Its notify callback is owed.
    OwedCallback,
    /// A keyed job a reap would have taken: it keeps its entry (a liveness gap, logged).
    Keyed,
    /// Its output deadline arrived.
    OutputTtl,
    /// Its entry deadline arrived.
    EntryTtl,
    /// The server holds more ended entries than the ceiling.
    Count,
    /// More output is retained over ended jobs than the budget.
    Bytes,
    /// The last runs of names hold more output than their budget ([`LAST_RUNS_BYTES_MAX`]), and this is the oldest.
    LastBytes,
    /// Nothing is due for it.
    WithinDeadline,
    /// The gate refused a take the policy asked for (never happens for an ended job, L1).
    NotRemovable,
}

impl Why {
    fn name(self) -> &'static str {
        match self {
            Why::Running => "running",
            Why::Attached => "attached",
            Why::Syncing => "syncing",
            Why::OwedCallback => "owed_callback",
            Why::Keyed => "keyed",
            Why::OutputTtl => "output_ttl",
            Why::EntryTtl => "entry_ttl",
            Why::Count => "count",
            Why::Bytes => "bytes",
            Why::LastBytes => "last_bytes",
            Why::WithinDeadline => "within_deadline",
            Why::NotRemovable => "not_removable",
        }
    }
}

/// The kernel's `Taken` step for a cell the table has let go, and what the shell does with it: the
/// callback is abandoned, stdin closed, the output handed back if it has files. `removed` is set here, final, and it
/// is what an `attach` that lost the race with a take answers `404` for; idempotent, so a second
/// `Taken` (a retried release) does nothing.
fn let_go(running: &Budget, j: &mut Job) -> Option<output::Shared> {
    if let Act::Release { .. } = kernel::step(&mut j.k, Ev::Taken) {
        running.release(&j.mark);
        j.notifier = Notifier::removed();
        if let Some(f) = j.follow.take() {
            f.stop();
        }
        if let Some(s) = &j.stdin {
            s.close();
        }
        return j.spool_dir.take().map(|_| j.output.clone());
    }
    None
}

/// The two ceilings, as the sweep walks the ended jobs oldest first and both move as it acts: what
/// is over when this job is looked at.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Pressure {
    over_bytes: bool,
    over_count: bool,
    /// The last runs of names hold more than [`LAST_RUNS_BYTES_MAX`] (only with the ended-jobs budget off).
    over_last: bool,
}

/// The vetoes, in one place for [`decide`] and [`next_wake`]: the moment the job ended
/// (epoch seconds) when the retention may act on it at all, or why it may not. Each line is the one
/// protection a test in `tests/retention.rs` (or the unit tests below) deletes with a `mut_*` feature
/// and watches go red.
fn candidate(j: &Job) -> Result<u64, Why> {
    // Only an ended job. Not `pgid != 0`, not "its group looks empty": a job the kernel has not
    // ended can still gain a process or a byte.
    let at = match j.k.phase {
        kernel::Phase::Ended { at, .. } => at,
        _ if cfg!(feature = "mut_retention_any_phase") => j.k.started,
        _ => return Err(Why::Running),
    };
    if j.streams > 0 && !cfg!(feature = "mut_retention_ignores_streams") {
        return Err(Why::Attached);
    }
    // A take deletes the files, which waits for the sync: a disk that hangs one would stall the sweep.
    if j.unsynced {
        return Err(Why::Syncing);
    }
    if j.notifier.owes() && !cfg!(feature = "mut_retention_ignores_owed") {
        return Err(Why::OwedCallback);
    }
    Ok(at)
}

/// The policy: what the retention does with `j` at `now` (epoch seconds), given the ceilings. Pure,
/// so the tests drive it over every [`kernel::Phase`] with no table, no socket and no clock.
fn decide(j: &Job, now: u64, ret: &Retention, p: Pressure) -> Step {
    let at = match candidate(j) {
        Ok(at) => at,
        Err(why) => return Step::Keep(why),
    };
    let age_ms = now.saturating_sub(at).saturating_mul(1000);
    // The last run of a name is kept until the next run of it (ADR 0005, L10): no deadline and no count takes
    // it, only the byte budget, so a restarted server's last logs are there to read.
    let kept_last = j.last && j.name.is_some() && !cfg!(feature = "mut_retention_drops_last_run");
    // A job whose log cannot be looked at ([`Job::unseen`]) is taken by no deadline, only by a ceiling, after
    // every job that can be read ([`sweep`]'s order): what its output holds is not known, and it may yet be.
    let entry_due = !j.unseen && !kept_last && ret.entry_ms > 0 && age_ms >= ret.entry_ms;
    // Output first, whatever the numbers say: an entry deadline never lets output outlive it.
    let output_due =
        entry_due || (!j.unseen && !kept_last && ret.output_ms > 0 && age_ms >= ret.output_ms);
    let holds = j.out_base < j.out_end || j.spool_dir.is_some();
    let keyed = j.idem.is_some() && !cfg!(feature = "mut_retention_reaps_keyed");
    let reap = if entry_due {
        Some(Why::EntryTtl)
    } else if p.over_count && !kept_last {
        Some(Why::Count)
    } else {
        None
    };
    if let Some(why) = reap.filter(|_| !keyed) {
        return Step::Reap(why);
    }
    if holds {
        if output_due {
            return Step::Tombstone(Why::OutputTtl);
        }
        if p.over_bytes {
            return Step::Tombstone(Why::Bytes);
        }
        // A last run is kept past every deadline, but not past its budget: the oldest goes first.
        if kept_last && p.over_last && !cfg!(feature = "mut_last_runs_unbounded") {
            return Step::Tombstone(Why::LastBytes);
        }
    }
    match reap {
        // Everything a keyed job may lose is lost, and it keeps its entry.
        Some(_) => Step::Keep(Why::Keyed),
        None if j.unseen => Step::Keep(Why::Syncing),
        None => Step::Keep(Why::WithinDeadline),
    }
}

/// What one sweep did, for the log and the tests.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Swept {
    /// Ended jobs in the table when it began, and the output they held.
    pub ended: usize,
    pub bytes: u64,
    pub tombstoned: usize,
    pub reaped: usize,
    /// Ended jobs a veto or a future deadline kept, by reason.
    pub kept: std::collections::BTreeMap<&'static str, usize>,
}

impl Swept {
    fn keep(&mut self, why: Why) {
        *self.kept.entry(why.name()).or_default() += 1;
    }

    fn acted(&self) -> bool {
        self.tombstoned + self.reaped > 0
    }
}

/// The most jobs one sweep acts on, so a pass never holds the table for long or hands the blocking
/// pool a burst: what is left is due again, and the sweeper looks again at once.
const SWEEP_ACTIONS_MAX: usize = 64;

/// The least the sweeper sleeps between two looks, so a job due but vetoed (or one the gate
/// refused) can never spin.
const SWEEP_MIN_SLEEP_MS: u64 = 50;

/// The most ended rows one `list` answer carries ([`serve_op`]). An ended entry is cheap to keep and
/// the ceiling lets a table hold thousands, while the answer is rebuilt on every reattach: past this
/// many the newest are listed and the rest are only counted (`"more"`). At 4096 ended entries the
/// answer would otherwise be 1.45 MB of output and 37 ms of the runtime thread, measured
/// (`benches/retention_scale.py`).
pub(crate) const LIST_ENDED_MAX: usize = 512;

/// One pass of the retention: drop the output of the ended jobs the policy names, reap the entries
/// it names, then — in **one** pass, off the runtime thread — write the ledger and delete every
/// file no entry names any more.
///
/// Callers: [`start_retention`]. It may run concurrently with `remove`, `kill`, a `start` and a
/// restart: every take goes through `Table::take` with `Arc::ptr_eq` (J10), so a job a client took
/// first is simply not found, and one a client started under the same id afterwards is not the one
/// this sweep gated.
pub(crate) async fn sweep(ctx: &Arc<Ctx>) -> Swept {
    let jobs = &ctx.jobs;
    let ret = &ctx.opts.retention;
    let now = epoch();
    // An ended job whose log could not be looked at is looked at again here, with no table lock held, so that
    // one a disk failed for a moment does not wait for a reader. Nothing wakes the sweeper for it.
    let unread: Vec<JobCell> = locked(&jobs.map)
        .all()
        .into_iter()
        .map(|(_, cell)| cell)
        .filter(|cell| {
            let j = locked(cell);
            j.k.ended() && j.unseen && !j.tombstoned
        })
        .collect();
    output::fresh(ctx, unread).await;
    // The ended jobs, oldest first: the order both ceilings act in. A snapshot, with the map guard
    // held while each cell is read (the order `entries` takes them: map, then cell).
    // Every job is looked at (the phase is [`candidate`]'s to judge, and only there); the ceilings
    // count the ended ones.
    let mut ended: Vec<(Key, JobCell, u64)> = {
        let table = locked(&jobs.map);
        let cells = table.all();
        cells
            .into_iter()
            .map(|(key, cell)| {
                let at = locked(&cell).k.ended_at();
                (key, cell, at)
            })
            .collect()
    };
    // Those whose logs still cannot be looked at go last.
    ended.sort_by_cached_key(|(_, cell, at)| (locked(cell).unseen, *at));
    let (mut count, mut bytes, mut last_bytes) = (0usize, 0u64, 0u64);
    for (_, cell, _) in &ended {
        let j = locked(cell);
        if j.k.ended() {
            count += 1;
            bytes += j.out_end - j.out_base;
            if j.last && j.name.is_some() {
                last_bytes += j.out_end - j.out_base;
            }
        }
    }
    let mut sweep = Swept {
        ended: count,
        bytes,
        ..Swept::default()
    };
    let mut outputs: Vec<output::Shared> = Vec::new();
    {
        let mut table = locked(&jobs.map);
        for (key, cell, _) in &ended {
            if sweep.tombstoned + sweep.reaped >= SWEEP_ACTIONS_MAX {
                break;
            }
            let mut j = locked(cell);
            let step = decide(
                &j,
                now,
                ret,
                Pressure {
                    over_bytes: ret.bytes > 0 && bytes > ret.bytes,
                    over_count: ret.max > 0 && count > ret.max,
                    over_last: ret.bytes == 0 && last_bytes > LAST_RUNS_BYTES_MAX,
                },
            );
            let freed = j.out_end - j.out_base;
            let was_last = j.last && j.name.is_some();
            match step {
                Step::Keep(why) => {
                    drop(j);
                    if !matches!(why, Why::Running) {
                        sweep.keep(why);
                    }
                    if !matches!(why, Why::Running | Why::WithinDeadline) {
                        crate::log_debug!(
                            "job retained scope={:?} id={:?} reason={}",
                            key.0,
                            key.1,
                            why.name()
                        );
                    }
                }
                Step::Tombstone(why) => {
                    // A read is a gap from here; the bytes go with the files, below.
                    j.out_base = j.out_end;
                    j.spool_dir = None;
                    j.tombstoned = true;
                    // All of it is a gap now: there is nothing left to look for.
                    j.unseen = false;
                    outputs.push(j.output.clone());
                    drop(j);
                    bytes = bytes.saturating_sub(freed);
                    if was_last {
                        last_bytes = last_bytes.saturating_sub(freed);
                    }
                    sweep.tombstoned += 1;
                    if matches!(why, Why::LastBytes) {
                        crate::log_warn!(
                            "job output dropped scope={:?} id={:?} reason={} freed_bytes={freed}: the last runs of names hold more than {LAST_RUNS_BYTES_MAX} bytes",
                            key.0,
                            key.1,
                            why.name()
                        );
                    } else {
                        crate::log_debug!(
                            "job output dropped scope={:?} id={:?} reason={} freed_bytes={freed}",
                            key.0,
                            key.1,
                            why.name()
                        );
                    }
                }
                Step::Reap(why) => {
                    // The same gate `remove` takes, asked and committed in one critical section:
                    // `Ev::Remove` cannot mutate (a refusal leaves nothing behind), the take keeps
                    // only the cell that was checked (J10), and `let_go` sets `removed` before this
                    // lock is dropped — so an attach waiting on it finds a job the table no longer
                    // has and answers `404`, never a stream of a job that is gone.
                    let gate = kernel::step(
                        &mut j.k,
                        Ev::Remove {
                            empty: false,
                            ended_counts: true,
                        },
                    );
                    if gate != Act::Take {
                        sweep.keep(Why::NotRemovable);
                        continue;
                    }
                    let gone = table.take(std::slice::from_ref(&(key.clone(), cell.clone())));
                    if gone.is_empty() {
                        sweep.keep(Why::NotRemovable);
                        continue;
                    }
                    debug_assert_eq!(gone.len(), 1);
                    outputs.extend(let_go(&jobs.running, &mut j));
                    drop(j);
                    bytes = bytes.saturating_sub(freed);
                    if was_last {
                        last_bytes = last_bytes.saturating_sub(freed);
                    }
                    count = count.saturating_sub(1);
                    sweep.reaped += 1;
                    crate::log_debug!(
                        "job entry reaped scope={:?} id={:?} reason={} freed_bytes={freed}",
                        key.0,
                        key.1,
                        why.name()
                    );
                }
            }
        }
    }
    crate::log_debug!(
        "retention sweep ended={} bytes={} tombstoned={} reaped={} kept={:?}",
        sweep.ended,
        sweep.bytes,
        sweep.tombstoned,
        sweep.reaped,
        sweep.kept
    );
    if sweep.tombstoned + sweep.reaped >= SWEEP_ACTIONS_MAX {
        // The pass stopped at its cap with work left: the next one runs as soon as this one is
        // written, not at the next deadline (a ceiling has none).
        jobs.wake_retention();
    }
    if sweep.acted() {
        jobs.bump();
        // One pass off the runtime thread (the write on the ledger's writer), holding one of the `DISK_WRITERS` turns
        // (`Ctx::disk_turn`): the ledger first (the durable marker — this
        // entry's output is gone and its offsets are these — then the files it no longer names),
        // and every unlink here. The order is the whole point: a crash between the two leaves a
        // ledger that names no file, which the next start's `retain` finishes, never a file no
        // ledger names (`a_crash_after_the_ledger_write_leaves_no_spool_behind`).
        let turn = ctx.disk_turn().await;
        // No turn of its own for the write: the sweep holds one.
        ctx.on_ledger_writer(None, Jobs::save_whole).await;
        fault::point(At::RetentionSaved, Who::Execd).await;
        if !output::delete_all(outputs).await {
            crate::log_warn!("a retention sweep panicked while deleting a job's output");
        }
        drop(turn);
        crate::log_info!(
            "retention sweep acted ended={} bytes={} tombstoned={} reaped={} kept={:?}",
            sweep.ended,
            sweep.bytes,
            sweep.tombstoned,
            sweep.reaped,
            sweep.kept
        );
    } else if ret.bytes > 0 && sweep.bytes > ret.bytes {
        // Every job holding output is vetoed (attached, owed a callback) or keyed and already
        // tombstoned: said once per sweep, and a sweep runs only on an event, never on a timer for
        // a vetoed job, so this cannot spin.
        crate::log_warn!(
            "retention cannot meet the output budget ended={} bytes={} limit={} kept={:?}",
            sweep.ended,
            sweep.bytes,
            ret.bytes,
            sweep.kept
        );
    }
    sweep
}

/// When the retention must look at the table again, or `None` when no ended job has a deadline
/// ahead and no ceiling is over. Only jobs no veto blocks: a vetoed job is woken by its veto's own
/// release (the stream closing, the callback settling), so nothing is polled.
///
/// The answer is a moment on the wall clock in ms: what a job's age is measured on ([`decide`]), so a
/// machine that slept past a deadline acts on it as it wakes.
fn next_wake(jobs: &Jobs, ret: &Retention, now_ms: u64) -> Option<u64> {
    if !ret.enabled() {
        return None;
    }
    let mut best: Option<u64> = None;
    let table = locked(&jobs.map);
    let cells = table.all();
    drop(table);
    for (_, cell) in cells {
        let j = locked(&cell);
        // A vetoed job is woken by its veto's own release (the stream closing, the callback
        // settling), never by a timer: nothing is polled.
        let Ok(at) = candidate(&j) else {
            continue;
        };
        // No deadline takes it, so none is waited for.
        if j.unseen {
            continue;
        }
        if j.last && j.name.is_some() {
            // Kept until the next run of its name: no deadline of its own (`decide`).
            continue;
        }
        let holds = j.out_base < j.out_end || j.spool_dir.is_some();
        let mut deadlines = Vec::with_capacity(2);
        if holds && ret.output_ms > 0 {
            deadlines.push(ret.output_ms);
        }
        if (j.idem.is_none() || cfg!(feature = "mut_retention_reaps_keyed")) && ret.entry_ms > 0 {
            deadlines.push(ret.entry_ms);
        }
        for deadline in deadlines {
            // Ages are whole seconds, so the first moment one reaches the deadline is one too.
            let due = at
                .saturating_add(deadline.div_ceil(1000))
                .saturating_mul(1000);
            best = Some(best.map_or(due, |b: u64| b.min(due)));
        }
    }
    best.map(|due| due.max(now_ms.saturating_add(SWEEP_MIN_SLEEP_MS)))
}

/// The retry of a ledger write that failed. A change of a job's life is saved once, when it happens,
/// so without this a job whose one save failed stays out of the ledger until some other job changes,
/// and a restart in that time kills it as unknown. Asleep until a write fails, then saves again,
/// from [`LEDGER_RETRY_FIRST`] doubling to [`LEDGER_RETRY_MAX`] apart, until one succeeds.
pub(crate) fn start_ledger_retry(ctx: &Arc<Ctx>, stop: CancellationToken) {
    if !ctx.jobs.ledger.enabled() {
        return;
    }
    let ctx = ctx.clone();
    tokio::spawn(async move {
        let retry = async {
            loop {
                ctx.jobs.ledger.failed().await;
                let mut wait = LEDGER_RETRY_FIRST;
                while ctx.jobs.ledger.unsaved() {
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(LEDGER_RETRY_MAX);
                    ctx.save_jobs().await;
                }
                crate::log_info!("the jobs ledger is saved again");
            }
        };
        tokio::select! {
            () = stop.cancelled() => {}
            () = retry => {}
        }
    });
}

const LEDGER_RETRY_FIRST: std::time::Duration = std::time::Duration::from_millis(100);
const LEDGER_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(5);

/// The retention's one task: asleep until a job ends, a vetoed job's veto lifts, or a deadline
/// arrives, and then one [`sweep`]. Started by [`crate::serve`] only when one of the four knobs is
/// on, and cancelled with the server, so a deployment with today's configuration pays no wakeup and
/// no task for it at all.
pub(crate) fn start_retention(ctx: &Arc<Ctx>, stop: CancellationToken) {
    if !ctx.opts.retention.enabled() {
        return;
    }
    let ctx = ctx.clone();
    // Made here, not in the task: `serve` has opened every descriptor it holds idle when it returns.
    let alarm = crate::wall::Alarm::new();
    tokio::spawn(async move {
        loop {
            let wake = next_wake(&ctx.jobs, &ctx.opts.retention, crate::wall_ms());
            tokio::select! {
                _ = stop.cancelled() => return,
                // A job ended, a stream closed, a callback settled: look now.
                _ = ctx.jobs.retention.notified() => {}
                _ = async {
                    match wake {
                        Some(at) => alarm.at(at).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
            sweep(&ctx).await;
        }
    });
}

/// `(state, code)` as `read` and `list` answer it: the code once there is one.
fn state_of(j: &Job) -> (&'static str, Option<i32>) {
    let (state, code) = j.k.named();
    (state.as_str(), code)
}

/// `pty`, on a terminal job's `read` and `list` entries: its size, and whether its keeper still holds
/// it. Absent for a job with no terminal.
fn pty_of(j: &Job) -> Option<answer::Pty> {
    match j.k.term {
        Term::No => None,
        Term::Open { size, .. } => Some(answer::Pty {
            cols: size.cols,
            open: true,
            rows: size.rows,
        }),
        Term::Gone { size } => Some(answer::Pty {
            cols: size.cols,
            open: false,
            rows: size.rows,
        }),
    }
}

/// One `list` row of `j`, as the answer writes it.
pub(crate) fn row_of<'a>(id: &'a str, j: &'a Job) -> answer::Row<'a> {
    let (state, code) = state_of(j);
    answer::Row {
        args: &j.argv.args,
        code,
        command: &j.argv.command,
        ended: j.k.ended_at(),
        id,
        kept: j.k.kept(),
        kind: j.k.kind(),
        label: &j.label,
        fenced: j.fence.is_some(),
        mark: &j.mark,
        name: j.name.as_deref(),
        notify_lost: j.notify_lost,
        num: j.k.num(),
        oom_killed: j.oom_killed(),
        output_end: j.out_end,
        output_start: j.out_base,
        pty: pty_of(j),
        run: j.run,
        seen: j.k.seen,
        signal: j.k.signal(),
        started: j.k.started,
        state,
    }
}

/// The job's status as a `read` answers it beside its window, taken in one look at the cell.
struct Status {
    code: Option<i32>,
    end: u64,
    oom_killed: Option<bool>,
    pty: Option<answer::Pty>,
    signal: Option<i32>,
    state: &'static str,
}

fn status_of(j: &Job) -> Status {
    let (state, code) = state_of(j);
    Status {
        code,
        end: j.out_end,
        oom_killed: j.oom_killed(),
        pty: pty_of(j),
        signal: j.k.signal(),
        state,
    }
}

/// One `read` answer: the window, and the job's status beside it.
fn read_answer(
    s: Status,
    output::Window {
        from,
        data,
        stderr: ranges,
        ..
    }: output::Window,
) -> Result<Bytes, serde_json::Error> {
    let body = answer::ReadBody {
        code: s.code,
        data: answer::B64(&data),
        end: s.end,
        offset: from,
        oom_killed: s.oom_killed,
        pty: s.pty,
        signal: s.signal,
        state: s.state,
        stderr_ranges: &ranges,
    };
    answer::body(&body, data.len().div_ceil(3) * 4 + 512)
}

/// `read` of the job in `cell`. The mark is checked against this very job, under its lock (M1): another
/// incarnation's mark finds no job, never the replacement's bytes. A window with no bytes is answered from the
/// cell alone; one with bytes takes the output's lock and reads the log to the end the cell publishes.
/// `None`: the read panicked. A read the disk refused with no byte to give is refused, not answered empty: a
/// caller could not tell that from nothing written yet.
async fn read_job(
    ctx: &Arc<Ctx>,
    cell: &JobCell,
    mark: &Option<String>,
    offset: u64,
    max: usize,
) -> Option<Result<Bytes, Refused>> {
    let gone = || Some(Ok(Bytes::from_static(answer::GONE)));
    let answered = |s, w| read_answer(s, w).map_err(|_| Refused::Failed);
    let empty = |j: &Job| {
        let (from, want) = execd_jobs::window(offset, j.out_base, j.out_end, max);
        let window = output::Window {
            from,
            ..output::Window::default()
        };
        (want == 0 && !j.unseen).then(|| answered(status_of(j), window))
    };
    output::fresh(ctx, [cell.clone()]).await;
    let out = {
        let j = locked(cell);
        if !guard_ok(mark, &j.mark) {
            return gone();
        }
        if let Some(body) = empty(&j) {
            return Some(body);
        }
        j.output.clone()
    };
    let out = out.lock_owned().await;
    let (status, upto) = {
        let j = locked(cell);
        // The table let it go while this waited: its files may be next.
        if j.k.removed {
            return gone();
        }
        if let Some(body) = empty(&j) {
            return Some(body);
        }
        if j.unseen {
            return Some(Err(Refused::Unreadable));
        }
        (status_of(&j), output::Upto::of(&j))
    };
    Some(
        match output::window(out, upto, offset, max, None).await?.0 {
            // No bytes below the end: asked for again, it would answer the same. What is lost to the end answers
            // from the end, and stays a gap.
            Ok(w) if w.data.is_empty() && w.from < status.end => Err(Refused::Unreadable),
            Ok(window) => answered(status, window),
            Err(_) => Err(Refused::Unreadable),
        },
    )
}

/// How long a stop waits for its row to be saved before it signals: an append takes milliseconds, so this is
/// room for a busy disk, and under a `kill`'s own 300 ms grace for a stuck one.
const STOP_SAVE_WAIT: Duration = Duration::from_millis(250);

/// Save that a stop is accepted (S2), without letting the disk hold the signals back: past [`STOP_SAVE_WAIT`]
/// the save goes on alone and the stop goes ahead.
async fn save_stop(ctx: &Arc<Ctx>) {
    let theirs = ctx.clone();
    let save = tokio::spawn(async move { theirs.save_jobs().await });
    if cfg!(feature = "mut_stop_waits_for_ledger") {
        let _ = save.await;
    } else {
        let _ = tokio::time::timeout(STOP_SAVE_WAIT, save).await;
    }
}

/// `SIGTERM` the jobs (each `(pgid, mark)`), wait up to `grace` for them to empty, `SIGKILL` what is
/// left, wait up to a second more (jobs `kill`).
async fn stop_jobs(jobs: &[(proc::Pg, String)], grace: Duration) {
    let jobs = jobs.to_vec();
    // Not even the loop in a release build.
    if cfg!(debug_assertions) {
        for (_, mark) in &jobs {
            fault::point(At::StopAccepted, Who::Mark(mark)).await;
        }
    }
    let mut missed = proc::signal_jobs(jobs.clone(), Signal::SIGTERM).await;
    if cfg!(debug_assertions) {
        for (_, mark) in &jobs {
            fault::point(At::StopSignalled, Who::Mark(mark)).await;
        }
    }
    let any_live = |jobs: &[(proc::Pg, String)]| {
        let jobs = jobs.to_vec();
        async move {
            proc::off_runtime(proc::Spare::Kernel, move || {
                Some(jobs.iter().any(|(g, m)| !proc::job_empty(g.id, m)))
            })
            .await
            .unwrap_or(true)
        }
    };
    let deadline = tokio::time::Instant::now() + grace;
    while any_live(&jobs).await && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
        missed = proc::signal_strays(missed, Signal::SIGTERM).await;
    }
    let live = {
        let theirs = jobs.clone();
        proc::off_runtime(proc::Spare::Kernel, move || {
            let live = theirs.into_iter();
            Some(live.filter(|(g, m)| !proc::job_empty(g.id, m)).collect())
        })
        .await
        .unwrap_or_else(|| jobs.clone())
    };
    let mut missed = proc::signal_jobs(live, Signal::SIGKILL).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while any_live(&jobs).await && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
        missed = proc::signal_strays(missed, Signal::SIGKILL).await;
    }
}

/// A start's claim on its id until its spawn. A start whose handler is dropped before the spawn (its client hung up,
/// or execd is stopping and its connections are dropped) leaves a row no spawn will ever answer, which a stop
/// would wait for in vain (S1): the guard takes the row out, as a failed spawn does. Disarmed by the spawn.
struct ClaimGuard {
    ctx: Arc<Ctx>,
    key: Key,
    cell: Option<JobCell>,
}

impl Drop for ClaimGuard {
    fn drop(&mut self) {
        let Some(cell) = self.cell.take() else { return };
        // An error path took it already: nothing to do.
        if locked(&cell).removed {
            return;
        }
        // Dropped with no runtime (the runtime itself is going): the table goes with the process.
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (ctx, key) = (self.ctx.clone(), self.key.clone());
        rt.spawn(async move {
            ctx.jobs.remove(&ctx, &[(key, cell)]).await;
        });
    }
}

/// The longest a stop waits for a job it owes (S1) to be spawned and killed, beyond its grace: the spawn is a
/// `fork` and an `exec`, so this is a bound that is never reached unless the spawn itself is stuck.
const OWED_SPAWN_WAIT: Duration = Duration::from_secs(10);

/// A stop of a job still spawning is owed (S1): the spawn kills the group the moment it exists. Wait until
/// the job has ended (its group is empty) or left the table (its spawn failed), at most `grace` plus
/// [`OWED_SPAWN_WAIT`]. `false`: it did not, and the caller says so (fail loud).
async fn await_owed(ctx: &Ctx, cell: &JobCell, grace: Duration) -> bool {
    await_ended(ctx, cell, grace + OWED_SPAWN_WAIT).await
}

/// How long a stop that answers on its job's end waits for the end to be recorded.
const ENDED_WAIT: Duration = Duration::from_secs(30);

/// Wait until this very job (the cell, never the id) has ended or been removed; `false`: not within `bound`.
async fn await_ended(ctx: &Ctx, cell: &JobCell, bound: Duration) -> bool {
    let mut changes = ctx.jobs.changed.subscribe();
    let by = tokio::time::Instant::now() + bound;
    loop {
        {
            let j = locked(cell);
            if j.removed || j.k.ended() {
                return true;
            }
        }
        tokio::select! {
            r = changes.changed() => if r.is_err() { return false },
            () = tokio::time::sleep_until(by) => return false,
        }
    }
}

/// A stop of execd: end every job that has not ended (`SIGTERM`, `SIGKILL` after `grace`), as a
/// `wipe` of every scope does. The marks of the groups it ended: their cgroups are still there, for [`release_stopped`].
pub(crate) async fn stop_all(
    ctx: &Arc<Ctx>,
    grace: Duration,
    by: tokio::time::Instant,
) -> Vec<String> {
    let cells = locked(&ctx.jobs.map).all();
    let mut owed = Vec::new();
    let mut targets: Vec<(proc::Pg, String)> = cells
        .into_iter()
        .filter_map(|(_, c)| {
            let mut j = locked(&c);
            let act = kernel::step(&mut j.k, Ev::Stop { mark_ok: true });
            match act {
                Act::Stop => Some((j.pg(), j.mark.clone())),
                // Still spawning: the spawn kills it (S1); it is waited for below.
                Act::StopOwed => {
                    drop(j);
                    owed.push(c);
                    None
                }
                _ => None,
            }
        })
        .collect();
    let grace = grace.min(by.saturating_duration_since(tokio::time::Instant::now()));
    stop_jobs(&targets, grace).await;
    for c in owed {
        let left =
            before(by, STOP_SYNC_WAIT).saturating_duration_since(tokio::time::Instant::now());
        if await_ended(ctx, &c, left).await {
            let j = locked(&c);
            // A spawn that failed took its entry and has no group.
            if !j.removed {
                targets.push((j.pg(), j.mark.clone()));
            }
        } else {
            crate::log_warn!("a job still spawning at shutdown did not end");
        }
    }
    // These groups are counted here: take them out of the set, or `groups.shutdown` counts a job
    // whose supervisor has not yet seen it end a second time.
    for (g, _) in &targets {
        ctx.groups.remove(*g);
    }
    targets.into_iter().map(|(_, mark)| mark).collect()
}

/// The server is stopping: no job's cgroup outlives it (a restart keeps them, and never gets here). Last in the
/// stop, and off the runtime, so that a `rmdir` that does not return holds up nothing the ledger needs. What is
/// not removed by `by` is found by the next start's sweep.
pub(crate) async fn release_stopped(marks: Vec<String>, by: tokio::time::Instant) {
    let gone = async {
        fence::release_all(marks.iter().map(String::as_str));
        fence::removed().await;
    };
    let _ = tokio::time::timeout_at(at_least_once(by), gone).await;
}

/// `by`, or long enough from now for a step that must be tried even when the stop is already late.
pub(crate) fn at_least_once(by: tokio::time::Instant) -> tokio::time::Instant {
    by.max(tokio::time::Instant::now() + STOP_LATE_WAIT)
}

/// S6, after [`stop_all`] and the groups' kill: the ledger keeps every job, so its end and output are read after the
/// stop. Every step is inside `by`, and what is on disk when execd is killed or the machine is cut off is a ledger
/// the next start reads: an end that is not in it is lost, as after a crash, and no row runs again (`Entry::halted`).
///
/// In this order, so that nothing slow comes before what is cheap: the ends the supervisors see (the kills are
/// sent), written by appends, which wait for no `fsync`; then each output's sync (`settle`) and the whole ledger,
/// synced.
pub(crate) async fn record_stopped(ctx: &Arc<Ctx>, by: tokio::time::Instant) {
    ctx.jobs.halted.store(true, Ordering::Release);
    let cells = locked(&ctx.jobs.map).all();
    let ends_by = before(by, STOP_SYNC_WAIT);
    wait_every(&cells, ends_by, |j| j.k.ended()).await;
    // The rows say `halted` from here: written even when the stop is already late. An append, no `fsync`.
    let _ = tokio::time::timeout_at(at_least_once(by), ctx.save_jobs()).await;
    wait_every(&cells, before(by, STOP_WRITE_WAIT), |j| {
        j.k.ended() && !j.unsynced
    })
    .await;
    let wrote = tokio::time::timeout_at(by, ctx.claim_jobs()).await;
    if !matches!(wrote, Ok(Persist::Durable)) {
        crate::log_warn!("the jobs ledger was not synced before the stop's deadline");
    }
}

/// Wait until `done` holds of every job that is not removed, or `by`.
async fn wait_every(
    cells: &[(Key, JobCell)],
    by: tokio::time::Instant,
    done: impl Fn(&Job) -> bool,
) {
    while tokio::time::Instant::now() < by
        && !cells.iter().all(|(_, c)| {
            let j = locked(c);
            j.removed || done(&j)
        })
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// `by` less `reserve`; `by` itself on a clock too young to hold that (a caller's `by` long past).
fn before(by: tokio::time::Instant, reserve: Duration) -> tokio::time::Instant {
    by.checked_sub(reserve).unwrap_or(by)
}

/// Of a stop's deadline, what is left for outputs' syncs and the ledger's own after the last wait for an end.
const STOP_SYNC_WAIT: Duration = Duration::from_millis(2000);
/// Of it, what is kept for the ledger's synced write.
const STOP_WRITE_WAIT: Duration = Duration::from_millis(500);

/// What a late step of a stop still gets ([`at_least_once`]).
const STOP_LATE_WAIT: Duration = Duration::from_millis(250);

/// Fuzz seam: whether `job` is a well-formed job operation (and its `notify`, if it has one, passes
/// the grammar). Never panics.
pub(crate) fn fuzz_job(job: &Value) -> bool {
    match JobReq::deserialize(job) {
        Ok(j) => {
            j.op != "keep"
                || j.notify
                    .as_ref()
                    .is_none_or(|n| notify::parse_notify(n).is_ok())
        }
        Err(_) => false,
    }
}

/// A job operation: the request's `job` object.
#[derive(Deserialize, Default)]
#[serde(default)]
struct JobReq {
    /// `commit`, `reopen`: the token a `retire` answered.
    token: Option<u64>,
    /// `retire`: how long an idle answer holds intake shut with nobody committing or reopening.
    lease_ms: Option<u64>,
    op: String,
    scope: String,
    id: String,
    hold: bool,
    label: String,
    /// `start`: the job's name (1 to 64 characters of `[0-9a-z_-]`), unique among the scope's running jobs.
    name: Option<String>,
    /// `start`: the bytes of output to keep, from the server's retention to the ended-jobs budget.
    retain_bytes: Option<u64>,
    offset: u64,
    max: u64,
    ids: Vec<String>,
    /// `attach`, `remove`: the incarnation the request means (the `mark` a start answered). `attach`
    /// takes one, `remove` one per id (`marks`); a job whose mark differs is not touched.
    mark: Option<String>,
    marks: std::collections::HashMap<String, String>,
    /// `attach`: stream the job's output (default), or only its end (`false`).
    output: Option<bool>,
    remove: bool,
    /// `kill`: answer only once every job it stopped (by cell, not by id) has ended; the ones that did not
    /// within the bound are `unended`.
    wait_ended: bool,
    grace_ms: Option<u64>,
    num: Option<u64>,
    kind: Option<String>,
    seen: Option<u64>,
    notify: Option<Value>,
    /// `logs`: only these jobs' names (empty: every named job of the scope).
    names: Vec<String>,
    /// `logs`: only this run of each name (REST `run`).
    run: Option<u64>,
    /// `logs`: `stdout`, `stderr` or `both` (default).
    stream: Option<String>,
    /// `logs`: only lines this query takes (`crates/logs-query/RULES.md`).
    query: Option<String>,
    /// `logs`: with each match, this many lines before and after it of its run and stream.
    context: Option<u64>,
    /// The filters `query` replaced: refused, since a client that still sends one must not get every line.
    #[serde(rename = "match")]
    match_: Option<serde::de::IgnoredAny>,
    #[serde(rename = "where")]
    where_: Option<serde::de::IgnoredAny>,
    /// `logs`: keep the stream open for new lines.
    follow: bool,
    /// `logs`: where to resume (a cursor frame's text).
    cursor: Option<String>,
    /// `logs`: at most this many lines.
    limit: Option<u64>,
    /// `logs`: the newest this many lines, then a cursor. Not with `cursor` or `limit`.
    tail: Option<u64>,
    /// `logs`: only entries from this time (`10m`, `2h`, RFC 3339), included.
    since: Option<String>,
    /// `logs`: only entries before this time.
    until: Option<String>,
    /// `logs`: the page before an earlier answer (its `before`).
    before: Option<String>,
    /// `logs`: every scope's jobs, if the embedder's `log_grant` allows (else `403`).
    all_scopes: bool,
    /// `start`: keep the job's stdin open for `write` (default: `/dev/null`).
    stdin_open: bool,
    /// `start`: the idempotency key. A start that carries the key of an earlier start of the same spec
    /// answers that job and runs nothing; the same key with another spec is `409`.
    idempotency_key: Option<String>,
    /// `signal`: the signal's name.
    signal: Option<String>,
    /// `write`: the stream position of the data's first byte and whether to close
    /// the job's stdin after them.
    at: u64,
    eof: bool,
    /// `write`: the fence the writer's take was given.
    fence: Option<u64>,
    /// `write`: take the stream instead of writing to it.
    take: bool,
    /// `start`: a terminal of this size (`{cols, rows}`), the job's stdin, stdout and stderr in one.
    pty: Option<Value>,
    /// `resize`: the terminal's new size.
    cols: Option<u64>,
    rows: Option<u64>,
}

/// The signals `signal` sends: names only, no `SIGSTOP` (it would freeze a sandbox's job beyond the
/// reach of anything but another signal) and no real-time ones.
pub(crate) fn parse_signal(name: &str) -> Option<Signal> {
    Some(match name {
        "SIGHUP" => Signal::SIGHUP,
        "SIGINT" => Signal::SIGINT,
        "SIGQUIT" => Signal::SIGQUIT,
        "SIGUSR1" => Signal::SIGUSR1,
        "SIGUSR2" => Signal::SIGUSR2,
        "SIGTERM" => Signal::SIGTERM,
        "SIGKILL" => Signal::SIGKILL,
        _ => return None,
    })
}

/// The most decoded bytes one `write` carries (symmetric with the client's `READ_MAX`).
pub(crate) const WRITE_MAX: usize = 128 * 1024;
/// The most writes waiting on one job's stdin is `kernel::WAITERS_MAX`: each holds at most `WRITE_MAX`
/// bytes plus its base64, so a job that never reads costs a bounded amount.
/// How long a write waits for earlier bytes (a gap) when the request names no `timeout_ms`.
const GAP_WAIT: Duration = Duration::from_secs(30);

/// A job's open stdin. Writes are positional: `written` counts the bytes of the stream applied so
/// far, a write at `at` skips what is below it and waits for what is missing, so a retry, a replay
/// and a reordering all land the same bytes once, in order.
pub(crate) struct JobStdin {
    /// `None` once closed (EOF written, the job ended or removed). The async mutex is FIFO, so
    /// writes that are in position apply in the order they asked.
    pipe: tokio::sync::Mutex<Option<tokio::process::ChildStdin>>,
    written: watch::Sender<u64>,
    /// The fence the last take was given (`kernel::fence_take`); a change wakes every waiting write.
    fence: watch::Sender<Option<u64>>,
    /// The highest fence a terminal's keeper has said it has, with no older writer's input left.
    fenced: watch::Sender<Option<u64>>,
    /// Cancelled when the job ends or is removed: pending writes stop, the pipe is dropped.
    dead: CancellationToken,
    waiters: AtomicUsize,
    /// A terminal's input is its keeper's: the keeper holds the master and applies the writes.
    /// `written` then mirrors the keeper's count.
    term: Option<Arc<term::Link>>,
}

impl JobStdin {
    fn new(pipe: tokio::process::ChildStdin) -> Arc<Self> {
        Arc::new(Self {
            pipe: tokio::sync::Mutex::new(Some(pipe)),
            written: watch::Sender::new(0),
            fence: watch::Sender::new(None),
            fenced: watch::Sender::new(None),
            dead: CancellationToken::new(),
            waiters: AtomicUsize::new(0),
            term: None,
        })
    }

    /// A terminal's input, which its keeper has applied `written` bytes of, under `fence`.
    fn terminal(link: Arc<term::Link>, written: u64, fence: Option<u64>) -> Arc<Self> {
        Arc::new(Self {
            pipe: tokio::sync::Mutex::new(None),
            written: watch::Sender::new(written),
            fence: watch::Sender::new(fence),
            fenced: watch::Sender::new(None),
            dead: CancellationToken::new(),
            waiters: AtomicUsize::new(0),
            term: Some(link),
        })
    }

    /// The next fence, to one taker: every older writer is superseded from here. `None`: none is left.
    fn take(&self) -> Option<u64> {
        let mut given = None;
        self.fence.send_if_modified(|current| {
            given = kernel::fence_take(*current);
            if given.is_some() {
                *current = given;
            }
            given.is_some()
        });
        given
    }

    /// Whether the write that named `mine` has the stream: asked at the door and again wherever it waited.
    fn admits(&self, mine: Option<u64>) -> bool {
        kernel::fence_admit(*self.fence.borrow(), mine)
    }

    fn written(&self) -> u64 {
        *self.written.borrow()
    }

    /// The `200` of a write.
    fn answer(&self, closed: bool) -> Resp {
        let mut b = json!({ "written": self.written() });
        if closed {
            b["closed"] = json!(true);
        }
        http::json_response(200, &b)
    }

    /// The job is over: no write lands again and the fd is released once any write in flight
    /// has noticed. A terminal's connection to its keeper goes with it (the keeper ends when its
    /// master reads EIO, which it does once no process of the session is left).
    fn close(self: &Arc<Self>) {
        self.dead.cancel();
        let me = self.clone();
        tokio::spawn(async move {
            me.pipe.lock().await.take();
            if let Some(t) = &me.term {
                t.close();
            }
        });
    }
}

/// Read a terminal keeper's frames until it is gone: the count of what landed is mirrored into
/// `stdin.written`, the shell's status goes to `exit` once, and the end of the connection is the
/// terminal hanging up (`Ev::Hangup`). Ends with the job (`stdin.dead`).
async fn term_reader(
    ctx: Arc<Ctx>,
    cell: JobCell,
    stdin: Arc<JobStdin>,
    mut rd: tokio::net::unix::OwnedReadHalf,
    mut frames: term::Frames,
    exit: tokio::sync::oneshot::Sender<Option<(i32, Option<i32>)>>,
) {
    use tokio::io::AsyncReadExt as _;
    let mut exit = Some(exit);
    let mut buf = vec![0u8; 4096];
    let mut alive = true;
    'read: loop {
        loop {
            match frames.next() {
                Ok(Some((tag, p))) => match term::parse_said(tag, &p) {
                    Some(term::Said::Written(n)) | Some(term::Said::Ready { written: n, .. }) => {
                        stdin.written.send_modify(|w| *w = n.max(*w));
                    }
                    Some(term::Said::Fenced { fence, written }) => {
                        stdin.written.send_modify(|w| *w = written.max(*w));
                        stdin.fenced.send_modify(|f| *f = Some(fence).max(*f));
                    }
                    Some(term::Said::Exit { code, signal }) => {
                        if let Some(tx) = exit.take() {
                            let _ = tx.send(Some((code, signal)));
                        }
                    }
                    None => {}
                },
                Ok(None) => break,
                Err(_) => break 'read,
            }
        }
        tokio::select! {
            r = rd.read(&mut buf) => match r {
                Ok(0) | Err(_) => break,
                Ok(n) => frames.push(&buf[..n]),
            },
            () = stdin.dead.cancelled() => {
                alive = false;
                break;
            }
        }
    }
    if let Some(tx) = exit.take() {
        let _ = tx.send(None);
    }
    if alive {
        // The keeper is gone: nothing more can be written or resized.
        let hung = {
            let mut j = locked(&cell);
            kernel::step(&mut j.k, Ev::Hangup);
            !j.k.ended()
        };
        stdin.dead.cancel();
        let _ = hung;
        ctx.jobs.bump();
        ctx.save_jobs().await;
    }
}

struct Waiter<'a>(&'a AtomicUsize);

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Completes once a fence other than `mine` has the stream.
async fn superseded(fence: &mut watch::Receiver<Option<u64>>, mine: Option<u64>) {
    while kernel::fence_admit(*fence.borrow_and_update(), mine) {
        if fence.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// `write`: apply `data` at position `at` of the job's stdin. See the spec's "Job stdin".
async fn write_stdin(ctx: &Arc<Ctx>, req: &Request, job: &JobReq, data: Vec<u8>) -> Resp {
    use tokio::io::AsyncWriteExt as _;
    let Some(cell) = ctx.jobs.get(&(job.scope.clone(), job.id.clone())) else {
        return Refused::NoJob.resp();
    };
    // The mark is checked under the lock that hands out this incarnation's stdin: every byte after it
    // goes to that pipe, never to whichever job holds the id by then (M1).
    let (term_state, stdin) = {
        let j = locked(&cell);
        if !guard_ok(&job.mark, &j.mark) {
            return Refused::MarkMismatch.resp();
        }
        (j.k.term, j.stdin.clone())
    };
    // A terminal has no end of input, and nothing goes to one that hung up (T10 to T12).
    match kernel::write_gate(term_state, job.eof) {
        Gate::NoEnd => {
            return Refused::NoEnd.resp();
        }
        Gate::HungUp => {
            let written = stdin.as_ref().map_or(0, |s| s.written());
            return hung_up(written);
        }
        Gate::Go => {}
    }
    let Some(stdin) = stdin else {
        return Refused::NoStdin.resp();
    };
    let deadline = req
        .timeout_ms
        .map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
    if job.take {
        return take_stdin(&stdin, deadline).await;
    }
    let mine = job.fence;
    if !stdin.admits(mine) {
        return stale(stdin.written());
    }
    let mut fence = stdin.fence.subscribe();
    if !kernel::admit_waiter(stdin.waiters.fetch_add(1, Ordering::Relaxed)) {
        stdin.waiters.fetch_sub(1, Ordering::Relaxed);
        return Refused::TooManyWrites.resp();
    }
    let _waiting = Waiter(&stdin.waiters);
    let len = data.len() as u64;
    // Earlier bytes first: wait (without holding the pipe) until the stream reaches `at`.
    let mut rx = stdin.written.subscribe();
    let gap_by = deadline.unwrap_or_else(|| tokio::time::Instant::now() + GAP_WAIT);
    while kernel::stdin_plan(
        *rx.borrow_and_update(),
        job.at,
        len,
        job.eof,
        true,
        stdin.dead.is_cancelled(),
    ) == kernel::Plan::Wait
        && stdin.admits(mine)
    {
        tokio::select! {
            _ = rx.changed() => {}
            () = superseded(&mut fence, mine) => {}
            () = stdin.dead.cancelled() => break,
            () = tokio::time::sleep_until(gap_by) => {
                return Refused::Gap { written: stdin.written() }.resp();
            }
        }
    }
    let mut pipe = tokio::select! {
        p = stdin.pipe.lock() => p,
        () = superseded(&mut fence, mine) => return stale(stdin.written()),
        () = stdin.dead.cancelled() => {
            if stdin.term.is_some() {
                return hung_up(stdin.written());
            }
            // Over: bytes already applied are idempotent, anything else is refused.
            let plan = kernel::stdin_plan(*stdin.written.borrow(), job.at, len, job.eof, false, true);
            return match plan {
                kernel::Plan::Done { .. } => stdin.answer(true),
                _ => closed(stdin.written()),
            };
        }
    };
    if !stdin.admits(mine) {
        return stale(stdin.written());
    }
    if let Some(link) = stdin.term.clone() {
        return write_term(&stdin, &link, job, &data, deadline).await;
    }
    // The kernel decides what lands: the shell does the pipe's I/O it names.
    let plan = kernel::stdin_plan(
        *stdin.written.borrow(),
        job.at,
        len,
        job.eof,
        pipe.is_some(),
        stdin.dead.is_cancelled(),
    );
    let (skip, take, close) = match plan {
        // `Wait` cannot be asked here: the loop above left only with the bytes before `at`
        // applied or the job over.
        kernel::Plan::Wait | kernel::Plan::Refuse => return closed(stdin.written()),
        kernel::Plan::Done { close } => {
            if close {
                pipe.take();
            }
            return stdin.answer(pipe.is_none());
        }
        kernel::Plan::Apply { skip, take, close } => {
            (usize::try_from(skip).unwrap_or(usize::MAX), take, close)
        }
    };
    let body = &data[skip.min(data.len())..];
    let mut landed = 0u64;
    while kernel::remaining(take, landed) > 0 {
        let Some(p) = pipe.as_mut() else { break };
        // A higher fence's write waits for this pipe: nothing more of ours goes into it.
        if !stdin.admits(mine) {
            return stale(stdin.written());
        }
        let step = async {
            tokio::select! {
                r = fault::write_async(At::JobStdin, Who::Execd, &body[landed as usize..], |b| {
                    p.write(b)
                }) => Some(r),
                () = stdin.dead.cancelled() => None,
                () = superseded(&mut fence, mine) => None,
                () = async {
                    match deadline {
                        Some(d) => tokio::time::sleep_until(d).await,
                        None => std::future::pending().await,
                    }
                } => None,
            }
        };
        match step.await {
            Some(Ok(n)) if n > 0 => {
                landed += n as u64;
                stdin
                    .written
                    .send_modify(|w| *w = kernel::advance(*w, n as u64));
            }
            // The reader is gone (EPIPE) or the pipe broke: nothing more can land.
            Some(_) => {
                pipe.take();
                return closed(stdin.written());
            }
            // Cancelled, superseded or out of time: a short write, exact `written`.
            None => {
                return if stdin.dead.is_cancelled() {
                    closed(stdin.written())
                } else if !stdin.admits(mine) {
                    stale(stdin.written())
                } else {
                    stdin.answer(false)
                };
            }
        }
    }
    if kernel::closes(close, kernel::remaining(take, landed)) {
        pipe.take();
    }
    stdin.answer(pipe.is_none())
}

/// `409` for a write that does not name the stdin's fence, and for a take a later one overtook.
fn stale(written: u64) -> Resp {
    Refused::StaleWriter { written }.resp()
}

/// `take`: give the caller the next fence, and answer once nothing of an older writer's can land, so that
/// `written` is exact and only the caller moves it.
async fn take_stdin(stdin: &Arc<JobStdin>, deadline: Option<tokio::time::Instant>) -> Resp {
    let Some(given) = stdin.take() else {
        return stale(stdin.written());
    };
    let mine = Some(given);
    let mut fence = stdin.fence.subscribe();
    // Not counted as a waiter: the older writes it ends may hold every place.
    let pipe = tokio::select! {
        p = stdin.pipe.lock() => p,
        () = superseded(&mut fence, mine) => return stale(stdin.written()),
    };
    if let Some(link) = &stdin.term
        && let Err(refused) = fence_term(stdin, link, given, deadline).await
    {
        return refused;
    }
    if !stdin.admits(mine) {
        return stale(stdin.written());
    }
    let mut b = json!({ "written": stdin.written(), "fence": given });
    if stdin.term.is_none() && (pipe.is_none() || stdin.dead.is_cancelled()) {
        b["closed"] = json!(true);
    }
    http::json_response(200, &b)
}

/// Hand a terminal's keeper the fence, behind every input the older writers sent it, and wait until it holds
/// none of it.
async fn fence_term(
    stdin: &Arc<JobStdin>,
    link: &Arc<term::Link>,
    given: u64,
    deadline: Option<tokio::time::Instant>,
) -> Result<(), Resp> {
    let mine = Some(given);
    if stdin.dead.is_cancelled() {
        return Err(hung_up(stdin.written()));
    }
    let mut fence = stdin.fence.subscribe();
    let mut fenced = stdin.fenced.subscribe();
    let mut rx = stdin.written.subscribe();
    match link.send(term::fence_frame(given)).await {
        term::Sent::Queued => {}
        term::Sent::Gone => return Err(hung_up(stdin.written())),
        term::Sent::Stalled => return Err(stalled(Some(stdin.written()))),
    }
    let silent = tokio::time::Instant::now() + term::KEEPER_STALL;
    let by = deadline.unwrap_or_else(|| tokio::time::Instant::now() + GAP_WAIT);
    let mut heard = false;
    while *fenced.borrow_and_update() < mine {
        tokio::select! {
            _ = fenced.changed() => {}
            _ = rx.changed() => heard = true,
            () = superseded(&mut fence, mine) => return Err(stale(stdin.written())),
            () = stdin.dead.cancelled() => return Err(hung_up(stdin.written())),
            () = tokio::time::sleep_until(silent), if !heard => return Err(stalled(Some(stdin.written()))),
            // The program has not taken the older writer's bytes: `written` could still move.
            () = tokio::time::sleep_until(by) => return Err(stalled(Some(stdin.written()))),
        }
    }
    Ok(())
}

/// `409` for a terminal that hung up, with how much of the stream landed.
fn hung_up(written: u64) -> Resp {
    Refused::HungUp {
        written: Some(written),
    }
    .resp()
}

/// `503` for a terminal whose keeper is not reading. The write or resize may still be applied when it reads
/// again; a retry of a write at the same position lands once.
fn stalled(written: Option<u64>) -> Resp {
    crate::log_error!(
        "a terminal's keeper is not reading: nothing from it for {} s",
        term::KEEPER_STALL.as_secs()
    );
    Refused::Stalled { written }.resp()
}

/// A write to a terminal: the keeper applies it (and counts it, so a retry across a restart of
/// execd still lands once); this sends it and waits until the keeper says it landed, the terminal
/// hung up, or the request's time ran out (a short write: the exact `written`). The `pipe` mutex,
/// held by the caller, keeps one write in flight.
async fn write_term(
    stdin: &Arc<JobStdin>,
    link: &Arc<term::Link>,
    job: &JobReq,
    data: &[u8],
    deadline: Option<tokio::time::Instant>,
) -> Resp {
    let len = data.len() as u64;
    let written = || *stdin.written.borrow();
    let mine = job.fence;
    let mut fence = stdin.fence.subscribe();
    let plan = kernel::stdin_plan(
        written(),
        job.at,
        len,
        false,
        !stdin.dead.is_cancelled(),
        stdin.dead.is_cancelled(),
    );
    match plan {
        kernel::Plan::Done { .. } => return stdin.answer(false),
        kernel::Plan::Wait | kernel::Plan::Refuse => return hung_up(stdin.written()),
        kernel::Plan::Apply { .. } => {}
    }
    let mut rx = stdin.written.subscribe();
    match link.send(term::write_frame(job.at, data)).await {
        term::Sent::Queued => {}
        term::Sent::Gone => return hung_up(stdin.written()),
        term::Sent::Stalled => return stalled(Some(stdin.written())),
    }
    // The keeper answers every write frame at once, landed or not: silence is a keeper that is not reading,
    // which no wait for the bytes to land (the program's to decide) would tell apart.
    let silent = tokio::time::Instant::now() + term::KEEPER_STALL;
    let mut heard = false;
    let target = job.at.saturating_add(len);
    loop {
        if *rx.borrow_and_update() >= target {
            return stdin.answer(false);
        }
        tokio::select! {
            r = rx.changed() => {
                if r.is_err() {
                    return hung_up(stdin.written());
                }
                heard = true;
            }
            // The keeper still types what it was handed; the higher writer's answer counts it.
            () = superseded(&mut fence, mine) => return stale(stdin.written()),
            () = tokio::time::sleep_until(silent), if !heard => {
                return stalled(Some(stdin.written()));
            }
            () = stdin.dead.cancelled() => {
                return if written() >= target {
                    stdin.answer(false)
                } else {
                    hung_up(stdin.written())
                };
            }
            () = async {
                match deadline {
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending().await,
                }
            } => return stdin.answer(false),
        }
    }
}

fn closed(written: u64) -> Resp {
    Refused::StdinClosed { written }.resp()
}

/// Answer a request carrying a `job` object.
///
/// An operation that changes a job runs on a task of its own ([`owned_op`]): hyper drops a request's handler when
/// its client leaves, and a change dropped between two of its steps is one nobody finishes.
pub(crate) async fn serve(ctx: &Arc<Ctx>, mut req: Request) -> Resp {
    // A write's bytes are decoded once, here, and the request's base64 text is dropped at once: a
    // write that waits (for the pipe, or for earlier bytes) holds its decoded bytes and nothing of
    // the request that carried them.
    let mut data = Vec::new();
    if let Some(Value::Object(o)) = req.job.as_mut()
        && o.get("op").and_then(Value::as_str) == Some("write")
        && let Some(d) = o.remove("data")
    {
        use base64::Engine as _;
        let Value::String(text) = d else {
            return Refused::BadData.resp();
        };
        if text.len() > WRITE_MAX.div_ceil(3) * 4 {
            return Refused::TooLarge.resp();
        }
        data = match base64::engine::general_purpose::STANDARD.decode(&text) {
            Ok(d) => d,
            Err(_) => return Refused::BadData.resp(),
        };
        if data.len() > WRITE_MAX {
            return Refused::TooLarge.resp();
        }
    }
    let job: JobReq = match req.job.as_ref().map(JobReq::deserialize) {
        Some(Ok(j)) => j,
        _ => return http::error_response(400, "bad job"),
    };
    let line = Line::new("job", &req.command);
    let resp = if changes_a_job(&job.op) {
        owned_op(ctx, req, job).await
    } else {
        serve_op(ctx, &req, job, data, &AtomicBool::new(false)).await
    };
    line.done(resp.status().as_u16(), "answered");
    resp
}

/// The operations that must not stop halfway. Not a `write`, which waits on the job's pipe for as long as its client
/// does (its answer's offset says how much landed), nor a `resize`, which is one frame to a keeper that may not read it.
fn changes_a_job(op: &str) -> bool {
    matches!(
        op,
        "start" | "signal" | "keep" | "seen" | "kill" | "wipe" | "remove"
    )
}

/// Dropped with a request's handler. Unless the operation has answered, its client left: the operation is told, and
/// is handed a count of its own, taken here because the request's own ends with the handler (RT5) and a retire must
/// see no gap between the two.
struct Leaving(Arc<Ctx>, Option<tokio::sync::oneshot::Sender<crate::Held>>);

impl Drop for Leaving {
    fn drop(&mut self) {
        if let Some(tell) = self.1.take() {
            let _ = tell.send(self.0.hold());
        }
    }
}

/// Run `op` to its end on a task of its own, whether or not its client stays for the answer. Until `committed` is set
/// a client that leaves calls it off instead.
async fn owned<T: Send + 'static>(
    ctx: &Arc<Ctx>,
    committed: Arc<AtomicBool>,
    op: impl Future<Output = T> + Send + 'static,
) -> T {
    if cfg!(feature = "mut_op_in_handler") {
        return op.await;
    }
    let (tell, left) = tokio::sync::oneshot::channel();
    let mut leaving = Leaving(ctx.clone(), Some(tell));
    let task = tokio::spawn(crate::fault::context::carried(async move {
        let mut op = std::pin::pin!(op);
        let _held = tokio::select! {
            biased;
            done = &mut op => return Some(done),
            held = left => held,
        };
        if committed.load(Ordering::Relaxed) {
            Some(op.await)
        } else {
            None
        }
    }));
    let done = task.await;
    leaving.1 = None;
    match done {
        Ok(Some(done)) => done,
        // Called off, which happens only once this handler is gone.
        Ok(None) => std::future::pending().await,
        // A panic in the operation is one in its handler, as it was before it had a task.
        Err(e) => std::panic::resume_unwind(e.into_panic()),
    }
}

/// An RPC operation that changes a job. A `start` is the one that can be called off, until the moment it spawns:
/// nothing runs yet, and [`ClaimGuard`] takes its row out.
async fn owned_op(ctx: &Arc<Ctx>, req: Request, job: JobReq) -> Resp {
    let committed = Arc::new(AtomicBool::new(job.op != "start"));
    let (theirs, set) = (ctx.clone(), committed.clone());
    owned(ctx, committed, async move {
        serve_op(&theirs, &req, job, Vec::new(), &set).await
    })
    .await
}

/// `committed` is set the moment a start can no longer be called off ([`owned_op`]).
async fn serve_op(
    ctx: &Arc<Ctx>,
    req: &Request,
    job: JobReq,
    data: Vec<u8>,
    committed: &AtomicBool,
) -> Resp {
    let jobs = &ctx.jobs;
    let key = |id: &str| (job.scope.clone(), id.to_string());
    match job.op.as_str() {
        "start" => start_job(ctx, req, &job, committed).await,
        "attach" => {
            let k = key(&job.id);
            let Some(cell) = jobs.get(&k) else {
                return Refused::NoJob.resp();
            };
            // A job taken between the lookup and the decision answers `404`, never a stream of a job that
            // is gone.
            fault::point(At::AttachLookup, Who::Scope(&job.scope)).await;
            let output = job.output.unwrap_or(true);
            // An offset a reader got from the log is never past the end it is judged against.
            output::fresh(ctx, [cell.clone()]).await;
            // The mark and the stream's start are the kernel's (M1, M4 to M6), read under one lock —
            // and the stream is registered in that same lock (`Watching::open`), so the retention's
            // attached-stream veto never sees this job at `streams == 0` after it has been told to
            // stream. An attach that loses to a take finds no job and answers `404 no such job`, the
            // defined answer.
            let from = {
                let mut j = locked(&cell);
                // The table let this job go between the lookup above and this lock (a `remove`, or
                // a sweep reaping it): the defined answer is `404 no such job`, and a client that
                // retries never gets a stream of a job that is already gone.
                if j.k.removed && !cfg!(feature = "mut_attach_ignores_removed") {
                    return Refused::NoJob.resp();
                }
                let ok = kernel::mark_ok(&job.mark, &j.mark);
                match kernel::attach_plan(ok, output, job.offset, j.out_end) {
                    Attach::Refuse => None,
                    Attach::Stream { from } => Some((
                        from,
                        j.mark.clone(),
                        (!cfg!(feature = "mut_attach_registers_late"))
                            .then(|| Watching::open(ctx, &cell, &mut j)),
                    )),
                }
            };
            let Some((from, mark, watching)) = from else {
                return Refused::NoJob.resp();
            };
            // The window this closes, made testable: a sweep cannot take the job while the attach is held here.
            fault::point(At::AttachDecided, Who::Mark(&mark)).await;
            // Today's order, kept only as the mutant that proves the window is real: the count is
            // taken here, after the decision, where a sweep can run between the two.
            let watching = watching.unwrap_or_else(|| Watching::new(ctx, &cell));
            let (resp, out) = http::stream_response();
            tokio::spawn(stream_job(
                ctx.clone(),
                k,
                cell,
                watching,
                false,
                Opening {
                    offset: from,
                    output,
                    first: Some(json!({ "attached": { "mark": mark, "from": from } })),
                },
                Sink::new(out, req.beat, None),
            ));
            resp
        }
        "read" => {
            let body = match jobs.get(&key(&job.id)) {
                None => Ok(Bytes::from_static(answer::GONE)),
                Some(cell) => {
                    let max = usize::try_from(job.max).unwrap_or(usize::MAX);
                    match read_job(ctx, &cell, &job.mark, job.offset, max).await {
                        Some(body) => body,
                        None => return answer::failed(),
                    }
                }
            };
            match body {
                Ok(b) => http::json_bytes(200, b),
                Err(refused) => refused.resp(),
            }
        }
        "write" => write_stdin(ctx, req, &job, data).await,
        "logs" => logs::serve(ctx, req, job),
        "signal" => {
            let Some(sig) = job.signal.as_deref().and_then(parse_signal) else {
                return Refused::BadSignal.resp();
            };
            // Never a group whose job has ended: its number may be reused. No grace, no wait.
            let mut seen = std::collections::HashSet::new();
            let mut sent = Vec::new();
            let mut targets = Vec::new();
            for id in &job.ids {
                if !seen.insert(id.as_str()) {
                    continue;
                }
                let Some(cell) = jobs.get(&key(id)) else {
                    continue;
                };
                if let Ok(target) = signal_target(&cell) {
                    sent.push((id.clone(), target.0));
                    targets.push(target);
                }
            }
            let missed = proc::signal_jobs_through(targets, sig).await;
            // A job not all of which could be reached is not said to be sent to.
            let sent: Vec<String> = sent
                .into_iter()
                .filter(|(_, pg)| !missed.iter().any(|(g, _)| g == pg))
                .map(|(id, _)| id)
                .collect();
            http::json_response(200, &json!({ "sent": sent }))
        }
        "resize" => resize_job(ctx, &job).await,
        "keep" | "seen" => keep_or_seen(ctx, &job).await,
        "kill" | "wipe" => {
            let wipe = job.op == "wipe";
            let grace = Duration::from_millis(job.grace_ms.unwrap_or(300));
            // Never a group whose job has ended: its number may be reused.
            let pick = if wipe { Pick::All } else { Pick::Ids(&job.ids) };
            let mut owed = Vec::new();
            // Every job the mark guard let through, by cell: the removal below takes these and no
            // other, so a job started under a named id meanwhile is never looked up (K2).
            let mut named: Vec<(Key, JobCell)> = Vec::new();
            let mut mismatch: Vec<String> = Vec::new();
            let targets: Vec<(Key, JobCell, proc::Pg, String)> = jobs
                .in_scope(&job.scope, pick)
                .into_iter()
                .filter_map(|(k, c)| {
                    let (act, pgid, mark) = {
                        let mut j = locked(&c);
                        let mark_ok = guard_ok(&job.marks.get(&k.1).cloned(), &j.mark);
                        let act = kernel::step(&mut j.k, Ev::Stop { mark_ok });
                        (act, j.pg(), j.mark.clone())
                    };
                    if act == Act::Mismatch {
                        mismatch.push(k.1);
                        return None;
                    }
                    named.push((k.clone(), c.clone()));
                    match act {
                        Act::Stop => Some((k, c, pgid, mark)),
                        // Still spawning: the spawn kills it (S1); it is waited for below.
                        Act::StopOwed => {
                            owed.push((k.1, c));
                            None
                        }
                        _ => None,
                    }
                })
                .collect();
            let stopping: Vec<(proc::Pg, String)> =
                targets.iter().map(|(_, _, g, m)| (*g, m.clone())).collect();
            // The cells whose processes this stop owes an end: the guard let them through and they were running.
            let mut stopped: Vec<(Key, JobCell)> = targets
                .iter()
                .map(|(k, c, _, _)| (k.clone(), c.clone()))
                .collect();
            // And those over with an end still to tell, which `wait_ended` waits for.
            stopped.extend(
                named
                    .iter()
                    .filter(|(_, c)| locked(c).k.draining())
                    .cloned(),
            );
            // Saved before anything is signalled: a restart from here on carries the stop out (S2).
            if !stopping.is_empty() {
                save_stop(ctx).await;
            }
            stop_jobs(&stopping, grace).await;
            let mut survivors = Vec::new();
            for (id, c) in &owed {
                // Ended or never spawned: nothing of it is left. Otherwise the stop did not land, and says so.
                if !await_owed(ctx, c, grace).await {
                    survivors.push(json!({ "id": id, "pids": [] }));
                }
            }
            for ((_, id), _, g, m) in &targets {
                // With no pids where they could not be seen: never "all gone" without having looked.
                if let Some(left) = proc::left_of(proc::job_members_async(g.id, m).await) {
                    survivors.push(json!({ "id": id, "pids": left }));
                }
            }
            // A stop carried out is owed no longer; one that left a survivor still is (S2).
            for (k, c) in &stopped {
                if !survivors
                    .iter()
                    .any(|v| v["id"].as_str() == Some(k.1.as_str()))
                {
                    kernel::step(&mut locked(c).k, Ev::Stopped);
                }
            }
            if wipe || job.remove {
                // Every named job whose group is empty goes, the ended ones included.
                let mut gone = Vec::new();
                for (k, c) in named {
                    if removable(&c, false).await {
                        gone.push((k, c));
                    }
                }
                jobs.remove(ctx, &gone).await;
            }
            jobs.bump();
            // The processes are gone, the answer not yet made (`tests/rest_markguard.rs`).
            fault::point(At::StopAnswer, Who::Scope(&job.scope)).await;
            // The job's own end is recorded a step after its processes are gone: wait for that on the cell
            // that was stopped, so a job started under the id meanwhile is never the one waited for.
            let alive: std::collections::HashSet<&str> =
                survivors.iter().filter_map(|v| v["id"].as_str()).collect();
            let mut unended = Vec::new();
            if job.wait_ended {
                for (k, c) in &stopped {
                    // A job with survivors is not going to end: it is reported as a survivor, not waited for.
                    if !alive.contains(k.1.as_str()) && !await_ended(ctx, c, ENDED_WAIT).await {
                        unended.push(k.1.clone());
                    }
                }
            }
            let mut doc = json!({ "survivors": survivors });
            if !unended.is_empty() {
                doc["unended"] = json!(unended);
            }
            if !mismatch.is_empty() {
                doc["mismatch"] = json!(mismatch);
            }
            http::json_response(200, &doc)
        }
        "remove" => {
            let named = jobs.in_scope(&job.scope, Pick::Ids(&job.ids));
            let (mut gone, mut running, mut mismatch) = (Vec::new(), Vec::new(), Vec::new());
            for (k, c) in named {
                let ok = {
                    let j = locked(&c);
                    kernel::mark_ok(&job.marks.get(&k.1).cloned(), &j.mark)
                };
                let take = removable(&c, true).await;
                match kernel::removal(ok, take) {
                    Removal::Take => gone.push((k, c)),
                    Removal::Running => running.push(k.1),
                    Removal::Mismatch => mismatch.push(k.1),
                }
            }
            jobs.remove(ctx, &gone).await;
            http::json_response(200, &json!({ "running": running, "mismatch": mismatch }))
        }
        "list" => {
            // Every job that has not ended answers in full; the ended ones past [`LIST_ENDED_MAX`]
            // are counted, not listed. The newest rows are the ones kept: the count ceiling reaps the
            // oldest first, and a client that reattaches wants what just happened. A table of 256
            // ended entries — what the old ceiling held — is answered byte for byte as before, since
            // `more` is absent unless rows were left out.
            let cells = jobs.in_scope(&job.scope, Pick::All);
            output::fresh(ctx, cells.iter().map(|c| c.1.clone())).await;
            let mut ended: Vec<(u64, usize)> = Vec::new();
            for (i, (_, cell)) in cells.iter().enumerate() {
                let j = locked(cell);
                if j.k.ended() {
                    ended.push((j.k.ended_at(), i));
                }
            }
            let mut dropped = vec![false; cells.len()];
            if ended.len() > LIST_ENDED_MAX {
                ended.sort_unstable_by(|a, b| b.0.cmp(&a.0));
                for &(_, i) in &ended[LIST_ENDED_MAX..] {
                    dropped[i] = true;
                }
            }
            let more = ended.len().saturating_sub(LIST_ENDED_MAX);
            match answer::list(&cells, &dropped, more) {
                Ok(b) => http::json_bytes(200, b),
                Err(_) => answer::failed(),
            }
        }
        "retire" => retire(ctx, job.lease_ms),
        "commit" => {
            let Some(token) = job.token else {
                return http::error_response(400, "commit needs a token");
            };
            if ctx.in_flight.commit(token, ctx.now_ms()) {
                http::json_response(200, &json!({ "committed": true }))
            } else {
                http::json_response(
                    409,
                    &json!({ "committed": false, "error": "the token no longer holds intake" }),
                )
            }
        }
        "reopen" => {
            let Some(token) = job.token else {
                return http::error_response(400, "reopen needs a token");
            };
            let opened = ctx.in_flight.reopen(token);
            ctx.activity_changed();
            http::json_response(200, &json!({ "reopened": opened }))
        }
        other => {
            // An op this server does not implement: the embedder's, if it has a hook.
            let hooked = ctx
                .opts
                .job_op_hook
                .as_ref()
                .zip(req.job.as_ref())
                .and_then(|(hook, whole)| hook(other, whole));
            match hooked {
                Some((status, body)) => http::json_response(status, &body),
                None => http::error_response(400, &format!("unknown job op {other:?}")),
            }
        }
    }
}

/// The default and the ceiling of a `retire`'s lease: an idle answer nobody commits or reopens
/// reopens on its own after this.
const RETIRE_LEASE_MS: u64 = 10 * 60 * 1000;
const RETIRE_LEASE_MAX_MS: u64 = 60 * 60 * 1000;

/// `retire` (RT1, RT2, RT4; the decisions are `execd_jobs::retire`'s): shut intake and count the other
/// requests in one step, then, with intake shut, the jobs that have not ended and the embedder's
/// foreign work. `{"idle": true, "token": T}` keeps intake shut under `T` for the lease;
/// `{"idle": false, "work": N}` has reopened it. A foreign count that fails reopens and answers `500`.
fn retire(ctx: &Arc<Ctx>, lease_ms: Option<u64>) -> Resp {
    let lease = lease_ms
        .unwrap_or(RETIRE_LEASE_MS)
        .clamp(1, RETIRE_LEASE_MAX_MS);
    let (token, others) = ctx.in_flight.close();
    let (jobs, _, _) = ctx.jobs.alive();
    let foreign = match ctx.opts.foreign_work.as_ref().map(|f| f()) {
        None => 0,
        Some(Ok(n)) => n,
        Some(Err(e)) => {
            ctx.in_flight.reopen(token);
            ctx.activity_changed();
            return http::error_response(500, &format!("cannot count foreign work: {e}"));
        }
    };
    let verdict = ctx.in_flight.settle(
        token,
        ctx.now_ms(),
        lease,
        others,
        jobs as u64,
        foreign as u64,
    );
    ctx.activity_changed();
    match verdict {
        execd_jobs::retire::Verdict::Idle { token } => {
            crate::log_info!("retire idle token={token} lease_ms={lease}");
            http::json_response(
                200,
                &json!({ "idle": true, "token": token, "lease_ms": lease }),
            )
        }
        execd_jobs::retire::Verdict::Busy { work } => {
            http::json_response(200, &json!({ "idle": false, "work": work }))
        }
    }
}

/// Whether the kernel lets `cell`'s job leave the table. Asked first without looking at its
/// processes (an ended job needs none, for `remove`), then with what the shell sees of its group.
async fn removable(cell: &JobCell, ended_counts: bool) -> bool {
    let (act, pgid, mark) = {
        let mut j = locked(cell);
        let act = kernel::step(
            &mut j.k,
            Ev::Remove {
                empty: false,
                ended_counts,
            },
        );
        (act, j.k.pgid(), j.mark.clone())
    };
    if act == Act::Take {
        return true;
    }
    // A group exists from the spawn: before it there is nothing to observe.
    let empty = pgid != 0 && proc::left_of(proc::job_members_async(pgid, &mark).await).is_none();
    let mut j = locked(cell);
    kernel::step(
        &mut j.k,
        Ev::Remove {
            empty,
            ended_counts,
        },
    ) == Act::Take
}

/// `resize`: set a terminal's size (absolute, so a retry is idempotent). Nothing is changed unless
/// the terminal is open and its job has not ended (T1); a size asked for while the job is spawning
/// is recorded and applied at its spawn (T1-live).
async fn resize_job(ctx: &Arc<Ctx>, job: &JobReq) -> Resp {
    let Some(size) = job
        .cols
        .zip(job.rows)
        .and_then(|(c, r)| kernel::size_ok(c, r))
    else {
        return Refused::BadPty.resp();
    };
    let Some(cell) = ctx.jobs.get(&(job.scope.clone(), job.id.clone())) else {
        return Refused::NoJob.resp();
    };
    let (answer, act, link) = {
        let mut j = locked(&cell);
        // Checked and applied in one step: another incarnation's mark changes no size (M1).
        if !guard_ok(&job.mark, &j.mark) {
            return Refused::MarkMismatch.resp();
        }
        let answer = kernel::resizable(&j.k);
        let act = kernel::step(&mut j.k, Ev::Resize { size });
        (answer, act, j.stdin.as_ref().and_then(|s| s.term.clone()))
    };
    match answer {
        Resizable::NoTerminal => return Refused::NoTerminal.resp(),
        Resizable::Ended => return Refused::Ended.resp(),
        Resizable::HungUp => {
            return Refused::HungUp { written: None }.resp();
        }
        Resizable::Yes => {}
    }
    if let (Act::Resize { size }, Some(link)) = (act, link) {
        match link.send(term::resize_frame(size)).await {
            term::Sent::Queued => {}
            term::Sent::Gone => {
                return Refused::HungUp { written: None }.resp();
            }
            term::Sent::Stalled => return stalled(None),
        }
    }
    ctx.save_jobs().await;
    http::json_response(200, &json!({ "cols": size.cols, "rows": size.rows }))
}

/// What a patch does to the job's notify target (K1): the target itself is the shell's, the decision
/// to leave it, set it or clear it is the kernel's ([`Ev::Patch`]).
pub(crate) enum NotifyPatch {
    Keep,
    Set(NotifyTarget),
    Clear,
}

/// One change of a job's attributes (K1): `keep`, `seen` and `notify` land together under the job's lock.
/// The RPC's `keep` is `Set` or `Clear` with `keep` (and maybe `seen`), its `seen` is `Keep` with `seen`.
pub(crate) struct Patch {
    pub keep: Option<kernel::Keeping>,
    pub seen: Option<u64>,
    pub notify: NotifyPatch,
}

/// Apply `patch` to the job at `key`: `false` when the table has no such job. A patch that kept the job
/// bumps the activity and saves the ledger.
pub(crate) async fn patch_job(
    ctx: &Arc<Ctx>,
    key: Key,
    mark: Option<&str>,
    patch: Patch,
    answer: bool,
) -> Patched {
    let Some(cell) = ctx.jobs.get(&key) else {
        return Patched::NoJob;
    };
    let kept = patch.keep.is_some();
    if answer {
        // The row says where the output is as it is asked.
        output::fresh(ctx, [cell.clone()]).await;
    }
    // The patched job's own row, made under the lock that patched it (never a lookup of the id after).
    let row = {
        let mut j = locked(&cell);
        // The mark is checked against this very job, under its lock, before anything changes (M1).
        if !guard_ok(&mark.map(str::to_string), &j.mark) {
            return Patched::Mismatch;
        }
        let (notify, target) = match patch.notify {
            NotifyPatch::Keep => (kernel::Notify::Keep, None),
            NotifyPatch::Set(t) => (kernel::Notify::Set, Some(t)),
            NotifyPatch::Clear => (kernel::Notify::Clear, None),
        };
        j.notify_lost = kernel::notify_lost_after(j.notify_lost, &notify);
        let act = kernel::step(
            &mut j.k,
            Ev::Patch {
                keep: patch.keep,
                seen: patch.seen,
                notify,
            },
        );
        // The kernel decided whether the job has a target; the shell holds it.
        if let Some(t) = target {
            j.notify = Some(t);
        } else if !j.k.notify {
            j.notify = None;
        }
        debug_assert_eq!(j.notify.is_some(), j.k.notify);
        // The latest keep governs (N6): with notify it replaces the job's (and its proof abandons
        // whatever was in flight), without it removes it.
        if act == (Act::Patched { feed: true }) {
            let event = exec_notify::Event::Keep { notify: j.k.notify };
            notify::feed(ctx, &cell, &key, &mut j, event);
        }
        let row = answer.then(|| row_with_notify(&key.1, &j)).flatten();
        // A target given or taken is part of the saved row, with or without a `keep`.
        (row, act == (Act::Patched { feed: true }))
    };
    let (row, fed) = row;
    let mut row = row;
    let mut unsaved = false;
    if kept || fed {
        ctx.jobs.bump_activity();
        let written = ctx.save_jobs().await;
        // W4, for a change: a restart before the retried save succeeds loses it, the callback with it.
        unsaved = !cfg!(feature = "mut_keep_hides_unsaved")
            && crate::wire_kernel::unsaved_start(ctx.jobs.ledger.enabled(), written);
    }
    if unsaved && let Some(row) = &mut row {
        row["saved"] = json!(false);
    }
    // The patch is applied, the answer not yet made (`tests/rest_markguard.rs`).
    fault::point(At::PatchAnswer, Who::Scope(&key.0)).await;
    Patched::Done { row, unsaved }
}

/// REST's `PATCH`: [`patch_job`] on a task of its own ([`owned`]), so the ledger has it whoever stays to hear.
pub(crate) async fn rest_patch(
    ctx: &Arc<Ctx>,
    key: Key,
    mark: Option<String>,
    patch: Patch,
) -> Patched {
    let theirs = ctx.clone();
    owned(ctx, Arc::new(AtomicBool::new(true)), async move {
        patch_job(&theirs, key, mark.as_deref(), patch, true).await
    })
    .await
}

/// What a `keep`, `seen` or `PATCH` of one job came to.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Patched {
    /// Done; with the patched job's row when the caller asked for it. `unsaved`: the change is not in the
    /// jobs ledger yet, and the answer says `saved: false`.
    Done { row: Option<Value>, unsaved: bool },
    /// The table has no such job.
    NoJob,
    /// The mark named another incarnation: nothing changed.
    Mismatch,
}

/// M1 for a job op that reaches one job: the request's mark (if it named one) is this incarnation's.
/// Always asked of the job under its lock, never of the id.
fn guard_ok(expected: &Option<String>, actual: &String) -> bool {
    cfg!(feature = "mut_mark_guard_skipped") || kernel::mark_ok(expected, actual)
}

/// `keep` (the job is the endpoint's now, with its `notify`) and `seen` (how much output the model
/// has been shown).
async fn keep_or_seen(ctx: &Arc<Ctx>, job: &JobReq) -> Resp {
    let keep = job.op == "keep";
    // notify: a `notify` that fails the grammar refuses the whole `keep`, before anything is
    // recorded (N4, N5). The reason never quotes the token.
    let notify = match (&job.notify, keep) {
        (Some(n), true) => match notify::parse_notify(n) {
            Ok(t) => NotifyPatch::Set(t),
            Err(why) => {
                return Refused::BadNotify(why.to_string()).resp();
            }
        },
        (None, true) => NotifyPatch::Clear,
        _ => NotifyPatch::Keep,
    };
    let patch = if keep {
        Patch {
            keep: Some(kernel::Keeping {
                num: job.num,
                kind: job.kind.clone(),
            }),
            seen: job.seen,
            notify,
        }
    } else {
        Patch {
            keep: None,
            seen: Some(job.offset),
            notify,
        }
    };
    match patch_job(
        ctx,
        (job.scope.clone(), job.id.clone()),
        job.mark.as_deref(),
        patch,
        false,
    )
    .await
    {
        Patched::Done { unsaved: false, .. } => http::json_response(200, &json!({})),
        Patched::Done { unsaved: true, .. } => http::json_response(200, &json!({ "saved": false })),
        // Another incarnation's mark names no job here (M1).
        Patched::NoJob | Patched::Mismatch => Refused::NoJob.resp(),
    }
}

/// What a `signal` of one job came to (K3): the kernel's reason, never a lookup after the fact.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Signalled {
    Sent,
    /// The job ended (its group's number may name another process now).
    Ended,
    /// The job has no group yet.
    Absent,
    /// The table has no such job.
    NoJob,
    /// The mark named another incarnation: nothing was signalled.
    Mismatch,
    /// The job's group was signalled; what left it could not be looked for.
    Unseen,
}

/// The group to signal for `cell`'s job, or why there is none: the kernel decides under the job's lock.
fn signal_target(cell: &JobCell) -> Result<(proc::Pg, String), Unsent> {
    signal_locked(&mut locked(cell))
}

fn signal_locked(j: &mut Job) -> Result<(proc::Pg, String), Unsent> {
    match kernel::step(&mut j.k, Ev::Signal) {
        Act::Signal => Ok((j.pg(), j.mark.clone())),
        Act::Refused { why } => Err(why),
        other => unreachable!("a signal is sent or refused, not {other:?}"),
    }
}

/// `signal` one job (K3): the incarnation `mark` names (any, with none), checked under the lock that
/// decides the signal.
pub(crate) async fn signal_job(
    ctx: &Arc<Ctx>,
    key: &Key,
    mark: Option<String>,
    sig: Signal,
) -> Signalled {
    let Some(cell) = ctx.jobs.get(key) else {
        return Signalled::NoJob;
    };
    let target = {
        let mut j = locked(&cell);
        if !guard_ok(&mark, &j.mark) {
            return Signalled::Mismatch;
        }
        signal_locked(&mut j)
    };
    match target {
        Ok((g, m)) => {
            if proc::signal_jobs_through(vec![(g, m)], sig)
                .await
                .is_empty()
            {
                Signalled::Sent
            } else {
                Signalled::Unseen
            }
        }
        Err(Unsent::Ended) => Signalled::Ended,
        Err(Unsent::Absent) => Signalled::Absent,
    }
}

/// What a `DELETE` of one job came to (K2).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Deleted {
    /// Stopped if it ran, out of the table.
    Gone,
    /// The table has no such job.
    NoJob,
    /// The mark named another incarnation: nothing was stopped or removed.
    Mismatch,
    /// Processes of the job outlived the stop: the job stays (fail loud).
    Survivors(Vec<u32>),
}

/// Stop and remove the incarnation of `key` that `mark` names (any, with none), as one decision (K2):
/// the mark is checked against the very job whose group is stopped and whose entry is taken, under the
/// job's lock and by the cell, never by the id again, so a job started under the same id between the
/// steps is neither stopped nor taken. On a task of its own ([`owned`]), as every operation that changes a job.
pub(crate) async fn delete_job(
    ctx: &Arc<Ctx>,
    key: Key,
    mark: Option<String>,
    grace: Duration,
) -> Deleted {
    let theirs = ctx.clone();
    owned(ctx, Arc::new(AtomicBool::new(true)), async move {
        delete_one(&theirs, &key, mark, grace).await
    })
    .await
}

async fn delete_one(ctx: &Arc<Ctx>, key: &Key, mark: Option<String>, grace: Duration) -> Deleted {
    let Some(cell) = ctx.jobs.get(key) else {
        return Deleted::NoJob;
    };
    let (act, pg, jmark) = {
        let mut j = locked(&cell);
        let mark_ok = kernel::mark_ok(&mark, &j.mark);
        let act = kernel::step(&mut j.k, Ev::Stop { mark_ok });
        (act, j.pg(), j.mark.clone())
    };
    match act {
        Act::Mismatch => return Deleted::Mismatch,
        // Still spawning: the spawn kills it (S1), and this answers once it has ended.
        Act::StopOwed => {
            if !await_owed(ctx, &cell, grace).await {
                ctx.jobs.bump();
                return Deleted::Survivors(Vec::new());
            }
        }
        Act::Stop => {
            save_stop(ctx).await;
            let one = [(pg, jmark.clone())];
            stop_jobs(&one, grace).await;
            if let Some(left) = proc::left_of(proc::job_members_async(pg.id, &jmark).await) {
                ctx.jobs.bump();
                return Deleted::Survivors(left);
            }
            kernel::step(&mut locked(&cell).k, Ev::Stopped);
        }
        // Ended: nothing to stop; the removal below counts an ended job.
        Act::Refused { why: Unsent::Ended } => {}
        other => {
            unreachable!("a stop is made, owed, refused as ended or a mismatch, not {other:?}")
        }
    }
    if !removable(&cell, false).await {
        // Something entered the group after the check: the job stays, and it says so.
        let now = locked(&cell).k.pgid();
        let left = proc::left_of(proc::job_members_async(now, &jmark).await).unwrap_or_default();
        ctx.jobs.bump();
        return Deleted::Survivors(left);
    }
    // The entry goes once: a delete of the same incarnation that took it first leaves this one nothing.
    if ctx.jobs.remove(ctx, &[(key.clone(), cell)]).await == 0
        && !cfg!(feature = "mut_delete_repeats_gone")
    {
        return Deleted::NoJob;
    }
    ctx.jobs.bump();
    Deleted::Gone
}

/// The terminal's size a start asked for: `Ok(None)` for none, `Err` for one that is not two integers
/// from 1 to 1024 (T3, T4).
fn pty_size(pty: Option<&Value>) -> Result<Option<Size>, ()> {
    let Some(v) = pty else { return Ok(None) };
    let get = |k: &str| v.get(k).and_then(Value::as_u64);
    match (get("cols"), get("rows")) {
        (Some(c), Some(r)) => kernel::size_ok(c, r).map(Some).ok_or(()),
        _ => Err(()),
    }
}

/// What a start put in motion: a command's own process, or a terminal's keeper and its session.
enum Lead {
    Proc(proc::Proc),
    Term(TermLead),
    Kept(KeptLead),
}

/// A job the keeper started, and this execd's end of its stdin.
struct KeptLead {
    kept: pipes::Kept,
    stdin: Option<tokio::process::ChildStdin>,
}

/// A launched terminal: its keeper (execd's child), the connection to it, and what its `Ready` said.
struct TermLead {
    keeper: proc::Proc,
    link: Arc<term::Link>,
    rd: tokio::net::unix::OwnedReadHalf,
    frames: term::Frames,
    pgid: i32,
    written: u64,
}

/// Start a terminal's keeper over `out` (the job's spool file) and wait for its `Ready`: the session
/// leads its own group, and the pty is open at `size`. `Err`: what a start answers.
async fn launch_term(
    ctx: &Arc<Ctx>,
    req: &Request,
    cmd: &mut std::process::Command,
    size: Size,
    limit: u64,
    dir: &Path,
    join: Join,
) -> Result<TermLead, Refused> {
    // A cap on open terminals (a test's way to the 503 without filling the machine's ptys).
    let max = ctx.opts.terminals_max.map(|m| m as u64);
    if max.is_some() {
        // The start itself is in the table already.
        let open = locked(&ctx.jobs.map)
            .all()
            .into_iter()
            .filter(|(_, c)| matches!(locked(c).k.term, Term::Open { .. }))
            .count() as u64;
        if kernel::pty_cap(open, max) == kernel::PtyBegin::NoPty {
            return Err(Refused::NoPty);
        }
    }
    // The request's own TERM wins; a terminal otherwise gets the usual one.
    if !req.env_pairs.iter().any(|(k, _)| k == "TERM") {
        cmd.env("TERM", "xterm-256color");
    }
    let chown = ctx.opts.run_as.as_ref().map(|r| (r.uid, r.gid));
    let env = term::full_env(cmd);
    let exe = ctx
        .opts
        .helper_exe
        .clone()
        .unwrap_or_else(|| std::path::PathBuf::from("/proc/self/exe"));
    let mut k = term::keeper_command(&exe, dir, size, cmd, chown, &env, limit);
    // The keeper's own errors go where execd's do (its log).
    k.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    // The keeper is born in the job's cgroup, and so is the session it starts.
    let mut keeper = proc::spawn(&mut k, join).await.map_err(|e| {
        crate::log_warn!("cannot start a terminal's keeper: {e}");
        Refused::StartFailed("cannot start the terminal".into())
    })?;
    drop(k);
    ctx.groups.insert(keeper.pg(), Kind::Job);
    let pid = keeper.pgid;
    let give_up = |ctx: &Arc<Ctx>, keeper: &proc::Proc| {
        proc::kill_group(keeper.pg());
        ctx.groups.remove(keeper.pg());
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let (stream, said, frames) = loop {
        let d = dir.to_path_buf();
        let mut attempt = Box::pin(tokio::time::timeout_at(
            deadline,
            proc::off_runtime(proc::Spare::Wait, move || {
                term::connect_sync(&d, pid)
                    .ok()
                    .and_then(term::Met::answered)
            }),
        ));
        let answered = tokio::select! {
            r = &mut attempt => r.ok().flatten(),
            st = keeper.wait() => {
                // A keeper whose shell ended at once serves execd before it ends: its answer is
                // already in the socket, so the attempt in flight gets to read it.
                let late = attempt.await.ok().flatten();
                if late.is_none() {
                    ctx.groups.remove(keeper.pg());
                    crate::log_warn!("a terminal's keeper ended before it answered: {st:?}");
                    // 124: no pseudo-terminal is free (the table is full, or the kernel is out of memory for one).
                    return Err(
                        match kernel::keeper_ended(st.as_ref().ok().and_then(|s| s.code())) {
                            kernel::PtyBegin::NoPty => Refused::NoPty,
                            _ => Refused::StartFailed("cannot start the terminal".into()),
                        },
                    );
                }
                late
            }
        };
        match answered {
            Some(c) => break c,
            None if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            None => {
                crate::log_warn!("a terminal's keeper did not answer");
                give_up(ctx, &keeper);
                return Err(Refused::StartFailed("cannot start the terminal".into()));
            }
        }
    };
    let term::Said::Ready { pgid, written, .. } = said else {
        give_up(ctx, &keeper);
        return Err(Refused::StartFailed("cannot start the terminal".into()));
    };
    let stream = stream
        .set_nonblocking(true)
        .and_then(|()| tokio::net::UnixStream::from_std(stream))
        .map_err(|_| {
            give_up(ctx, &keeper);
            Refused::StartFailed("cannot start the terminal".into())
        })?;
    let (rd, wr) = stream.into_split();
    Ok(TermLead {
        keeper,
        link: Arc::new(term::Link::new(pid, wr, term::pts_ids(pgid))),
        rd,
        frames,
        pgid,
        written,
    })
}

/// Start a job: its own process group, its output kept under the retention, its end recorded once
/// the group is empty.
async fn start_job(ctx: &Arc<Ctx>, req: &Request, job: &JobReq, committed: &AtomicBool) -> Resp {
    if !kernel::id_ok(job.id.as_bytes()) {
        return Refused::BadId.resp();
    }
    let pty = match pty_size(job.pty.as_ref()) {
        Ok(p) => p,
        Err(()) => {
            return Refused::BadPty.resp();
        }
    };
    // A name is a job id's grammar (LG1); a retention is between the floor and the budget (LG3). Refused before
    // anything is made.
    if let Some(n) = &job.name
        && kernel::logs::name_start(kernel::id_ok(n.as_bytes()), false, 0)
            == kernel::logs::NameStart::Bad
    {
        return Refused::BadName.resp();
    }
    let retain = match job.retain_bytes {
        None => ctx.opts.job_output_retention,
        Some(want) => {
            let (floor, cap) = retain_range(ctx);
            if !kernel::logs::retain_admit(want, floor, cap) {
                return Refused::BadRetain { floor, cap }.resp();
            }
            usize::try_from(want).unwrap_or(ctx.opts.job_output_retention)
        }
    };
    let key = (job.scope.clone(), job.id.clone());
    let idem = match job.idempotency_key.as_deref() {
        None => None,
        Some(k) if kernel::key_valid(k.as_bytes()) => Some(Idem {
            key: k.to_string(),
            digest: spec_digest(req, job),
        }),
        Some(_) => return Refused::BadKey.resp(),
    };
    /// What the table's decision leaves to do once its lock is dropped.
    enum Gate {
        Run(JobCell),
        Answer(Resp),
        Replay(Key, Option<JobCell>),
    }
    // Ends with this request owning a new row, or answered. It goes round only when the start it replays was
    // called off before it spawned (K17).
    let cell = loop {
        let gate = {
            let mut map = locked(&ctx.jobs.map);
            // The kernel's decision (K1-K5): a key already used for this command replays its job, a key used
            // for another command is refused, and an id in the table is the claim.
            let begin = map.begin(
                &key.0,
                &key.1,
                idem.as_ref().map(|i| i.key.as_str()),
                idem.as_ref().map_or("", |i| i.digest.as_str()),
            );
            match begin {
                Begin::Refuse(Refusal::IdExists) => Gate::Answer(Refused::Exists.resp()),
                Begin::Refuse(Refusal::KeyReused) => Gate::Answer(Refused::KeyConflict.resp()),
                Begin::Replay(id) => {
                    let replayed = (job.scope.clone(), id);
                    let cell = map.get(&replayed);
                    Gate::Replay(replayed, cell)
                }
                Begin::Start => {
                    // LG1, LG2: under the table's lock, so two starts of one name are not both admitted.
                    let mark = proc::new_job_mark(ctx.next_seq.fetch_add(1, Ordering::Relaxed));
                    let run = admit_name(&map, &key.0, job.name.as_deref()).and_then(|run| {
                        // P23: what it asks for above the default has to fit beside the running jobs.
                        match ctx.jobs.running.admit(&mark, retain as u64) {
                            Ok(()) => Ok(run),
                            Err(fits) => Err(Refused::RetainOver { fits }),
                        }
                    });
                    match run {
                        Err(refused) => Gate::Answer(refused.resp()),
                        Ok(run) => {
                            // Until the spawn gives the group, the entry is the claim on the id.
                            let cell = Arc::new(Mutex::new(Job {
                                mark,
                                fence: None,
                                sp: 0,
                                label: job.label.clone(),
                                name: job.name.clone(),
                                run: run.unwrap_or(0),
                                last: run.is_some(),
                                retain,
                                argv: Argv {
                                    command: req.command.clone(),
                                    args: req.args.clone(),
                                },
                                out_base: 0,
                                out_end: 0,
                                output: output::Output::default().shared(),
                                spool_dir: None,
                                k: kernel::State::new(epoch(), job.hold, pty),
                                born: 0,
                                end_ns: 0,
                                last_ns: 0,
                                follow: None,
                                unseen: false,
                                end_lost: false,
                                said: None,
                                told: 0,
                                telling: false,
                                notify: None,
                                notify_lost: false,
                                notifier: Notifier::default(),
                                stdin: None,
                                streams: 0,
                                idem: idem.clone(),
                                tombstoned: false,
                                keeper: None,
                                pipes_lost: false,
                                unsynced: false,
                                oom_killed: None,
                                unvouched: false,
                                intent: false,
                            }));
                            map.insert(key.clone(), cell.clone());
                            // The key's record goes in with the entry, under the same lock: no other start sees the id
                            // without it.
                            if let Some(i) = &idem {
                                map.record(Rec {
                                    scope: key.0.clone(),
                                    key: i.key.clone(),
                                    id: key.1.clone(),
                                    digest: i.digest.clone(),
                                });
                            }
                            Gate::Run(cell)
                        }
                    }
                }
            }
        };
        match gate {
            Gate::Run(cell) => break cell,
            Gate::Answer(resp) => return resp,
            Gate::Replay(replayed, cell) => {
                if let Some(resp) = replay_job(ctx, req, job, replayed, cell).await {
                    return resp;
                }
            }
        }
    };
    let mut claimed = ClaimGuard {
        ctx: ctx.clone(),
        key: key.clone(),
        cell: Some(cell.clone()),
    };
    // A keyed start's claim is durable before anything is spawned (K9, K10): a crash from here to the group's save
    // leaves an intent a restart answers as lost, never a start to run again. A claim that cannot be written is a
    // start that does not run: the kernel says which refusal, and the retry, once the disk takes it, starts.
    let claim = match idem.is_some() {
        true => Some(ctx.claim_jobs().await),
        false => None,
    };
    match kernel::launch(claim) {
        Launch::Spawn => {}
        Launch::DiskFull => {
            ctx.jobs.remove(ctx, &[(key, cell)]).await;
            return Refused::DiskFull("the sandbox's disk is full: no room to record the start")
                .resp();
        }
        Launch::Failed => {
            ctx.jobs.remove(ctx, &[(key, cell)]).await;
            return Refused::StartFailed("cannot record the start".into()).resp();
        }
    }
    let mut cmd = exec::command_for(ctx, req, Kind::Job);
    cmd.stdin(if job.stdin_open && pty.is_none() {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    let mark = locked(&cell).mark.clone();
    fault::point_blocking(At::StartReserved, Who::Mark(&mark));
    cmd.env(proc::JOB_MARK_ENV, &mark);
    // The job's cgroup, which its first process is born into (`crate::fence`): every process it
    // ever starts is the job's wherever it goes. Where one cannot be made the job runs unfenced,
    // says so, and keeps the group-plus-mark membership; the reason is logged once.
    let mut fence_guard = fence::Guard {
        mark: &mark,
        keep: false,
    };
    let mut fenced = None;
    let mut fence_path = None;
    let owner = fence::owner(ctx.opts.state_dir.as_deref());
    if let Some(f) = ctx.cgroups.create_aside(owner, mark.clone()).await {
        match ctx.cgroups.join(Some(&f)) {
            Ok(j) => {
                fenced = Some(j);
                fence_path = Some(f.path());
            }
            Err(e) => {
                crate::log_warn!("jobs are not fenced by a cgroup: cannot open cgroup.procs: {e}");
                fence::release(&mark).await;
            }
        }
    }
    // F1: the job is fenced exactly when a cgroup was made and its first process will be born in it.
    let is_fenced = kernel::fence::is_fenced(fenced.is_some());
    if is_fenced {
        locked(&cell).fence = fence_path;
    }
    // Unfenced, it is still born under the named parent if there is one, or it does not start.
    let join = match fenced.map_or_else(|| ctx.cgroups.join(None), Ok) {
        Ok(j) => j,
        Err(e) => {
            ctx.jobs.remove(ctx, &[(key, cell.clone())]).await;
            crate::log_warn!("cannot open the cgroup a job starts in: {e}");
            return Refused::StartFailed("cannot start the job in its cgroup".into()).resp();
        }
    };
    // The job's output goes where the kernel says (S1): a log in its spool, which its keeper writes and which
    // outlives execd. A terminal's keeper writes its own (`kernel::sinks`).
    // The spool's directory, where the job's pipes have a keeper write there.
    let mut piped_output = None;
    let mut keeper_out = false;
    let mut spool_dir = None;
    if kernel::output_sink(Kind::Job) == Dest::Spool {
        let (base, theirs) = (spool_base(ctx).clone(), mark.clone());
        let made = proc::on_disk(move || Spool::create(&base, &theirs))
            .await
            .unwrap_or_else(|| Err(std::io::Error::other("the making of the spool panicked")));
        match made.map(|fresh| fresh.take()) {
            Ok(Some((sp, dir))) => {
                if kernel::sinks(locked(&cell).k.term).err {
                    piped_output = Some(dir);
                } else {
                    keeper_out = true;
                }
                spool_dir = Some(sp.dir().to_path_buf());
                let mut j = locked(&cell);
                j.spool_dir = spool_dir.clone();
                j.output = output::Output::new(sp).shared();
            }
            // Only [`Fresh::take`] empties one.
            Ok(None) => {}
            Err(e) => {
                ctx.jobs.remove(ctx, &[(key, cell.clone())]).await;
                crate::log_warn!("cannot make a job's spool: {e}");
                return spool_failure(&e).resp();
            }
        }
    }
    // With no cgroup and no key, nothing would name the process if execd died between the spawn and the group's
    // save: the row that does is written first (K11). Not synced: a machine crash kills the process too.
    if kernel::fence::unnamed_intent(idem.is_some(), is_fenced) {
        locked(&cell).intent = true;
        ctx.save_jobs().await;
    }
    // The others keep less now that this one runs: they let go before it writes.
    shrink(ctx).await;
    // The row exists, the process does not.
    fault::point(At::StartBeforeSpawn, Who::Mark(&mark)).await;
    // From here the start runs to its end: a process nobody supervises would be "running" for ever.
    committed.store(true, Ordering::Relaxed);
    // The job holds pipes, never a file of its spool, which a `>` through `/proc` would truncate.
    let mut piped = false;
    // With a ledger the job outlives this execd, so the keeper of its pipes starts it too and is its parent
    // (`crate::kept`).
    let mut keep = None;
    let logged = piped_output.is_some() || keeper_out;
    if let Some(dir) = piped_output {
        if ctx.jobs.ledger.enabled() {
            keep = Some(dir);
        } else {
            match pipe_output(ctx, &cell, &mark, &dir).await {
                Ok((w_out, w_err)) => {
                    cmd.stdout(Stdio::from(w_out)).stderr(Stdio::from(w_err));
                    piped = true;
                }
                Err(e) => {
                    ctx.jobs.remove(ctx, &[(key, cell.clone())]).await;
                    crate::log_warn!("cannot give a job's output to its keeper: {e}");
                    return spool_failure(&e).resp();
                }
            }
        }
    }
    let lead = match (pty, keeper_out, &spool_dir) {
        (Some(size), true, Some(dir)) => {
            let limit = tell_limit(ctx, &cell);
            match launch_term(ctx, req, &mut cmd, size, limit, dir, join).await {
                Ok(t) => {
                    if let Some(f) = fence::of(&mark) {
                        f.set_keeper(t.keeper.pgid);
                    }
                    Lead::Term(t)
                }
                Err(refused) => {
                    ctx.jobs.remove(ctx, &[(key, cell.clone())]).await;
                    return refused.resp();
                }
            }
        }
        _ => match match keep {
            Some(dir) => {
                match start_kept(ctx, &cell, &cmd, job.stdin_open, &mark, &dir, join).await {
                    Ok(k) => Ok(Lead::Kept(k)),
                    Err(pipes::Refused::Spawn(e)) => Err(e),
                    Err(pipes::Refused::Output(e)) => {
                        ctx.jobs.remove(ctx, &[(key, cell.clone())]).await;
                        crate::log_warn!("cannot give a job's output to its keeper: {e}");
                        return spool_failure(&e).resp();
                    }
                }
            }
            None => proc::spawn(&mut cmd, join).await.map(Lead::Proc),
        } {
            Ok(lead) => lead,
            Err(e) => {
                let (_, why) = exec::spawn_failure(ctx, req, &e);
                // The keeper lets go of pipes no process will ever hold.
                drop(cmd);
                if piped {
                    finish_output(ctx, &cell).await;
                }
                ctx.jobs.remove(ctx, &[(key, cell.clone())]).await;
                if proc::out_of_fds(&e) {
                    return Refused::Full.resp();
                }
                return Refused::StartFailed(why.trim_end().to_string()).resp();
            }
        },
    };
    fence_guard.keep = true;
    // The child has its own copies of the write ends; execd holds none.
    drop(cmd);
    // Spawned, the group not yet saved (K11).
    fault::point_blocking(At::StartSpawned, Who::Mark(&mark));
    let (pgid, pg) = match &lead {
        Lead::Proc(p) => (p.pgid, p.pg()),
        // The session leads a group of its own, which a keeper started: held as an adopted one.
        Lead::Term(t) => (t.pgid, proc::adopt_group(t.pgid)),
        Lead::Kept(k) => (k.kept.pid, proc::adopt_group(k.kept.pid)),
    };
    let mut lead = lead;
    let stdin = match &mut lead {
        Lead::Proc(p) => p.stdin.take().map(JobStdin::new),
        Lead::Term(t) => Some(JobStdin::terminal(t.link.clone(), t.written, None)),
        Lead::Kept(k) => k.stdin.take().map(JobStdin::new),
    };
    // The spawn answers for the row from here: no await separates it from the step below.
    claimed.cell = None;
    let (act, moved) = {
        let mut j = locked(&cell);
        let act = kernel::step(&mut j.k, Ev::Spawned { pgid });
        j.sp = pg.sp;
        j.stdin = stdin.clone();
        (act, j.told != output::limit_of(ctx, &j))
    };
    // The total moved while the job was starting, when its keeper could not be told.
    if moved {
        let (ctx, cell) = (ctx.clone(), cell.clone());
        tokio::spawn(async move { tell_its_limit(&ctx, &cell).await });
    }
    // The run exists now, so the runs of its name before it stop being the last (L10): not at admission, where a
    // start that fails would leave the name with no last run.
    if let Some(name) = job.name.as_deref() {
        demote_older(&locked(&ctx.jobs.map), &key.0, name, &cell);
    }
    ctx.groups.insert(pg, Kind::Job);
    if let Act::Kill { .. } = act {
        // A stop asked while the job was spawning is answered now (S1): the group and every process that
        // carries its mark die before the job runs on.
        let mark = mark.clone();
        // What is missed is logged; the stop that asked waits for the job's end and names it if it does not.
        let _ = proc::signal_jobs_through(vec![(pg, mark)], Signal::SIGKILL).await;
    }
    if let (Act::Resize { size }, Some(link)) = (&act, stdin.as_ref().and_then(|s| s.term.as_ref()))
    {
        // A size asked for while the job was spawning reaches the terminal at its spawn (T1-live).
        if link.send(term::resize_frame(*size)).await != term::Sent::Queued {
            crate::log_error!("the size asked for while a terminal was starting did not reach it");
        }
    }
    ctx.jobs.bump_activity();
    let written = ctx.save_jobs().await;
    fault::point_blocking(At::StartSaved, Who::Mark(&mark));
    let unsaved = crate::wire_kernel::unsaved_start(ctx.jobs.ledger.enabled(), written);

    // The keeper has made the log by now: it answered for the pipes, or said the terminal is ready.
    if logged {
        output::follow(ctx, &cell).await;
    }
    match lead {
        Lead::Proc(proc) => {
            tokio::spawn(supervise(ctx.clone(), cell.clone(), key.clone(), proc));
        }
        Lead::Kept(k) => {
            tokio::spawn(supervise_kept(
                ctx.clone(),
                cell.clone(),
                key.clone(),
                pg,
                k.kept,
            ));
        }
        Lead::Term(t) => {
            let TermLead {
                keeper, rd, frames, ..
            } = t;
            let Some(stdin) = stdin.clone() else {
                unreachable!()
            };
            let (tx, rx) = tokio::sync::oneshot::channel();
            tokio::spawn(term_reader(
                ctx.clone(),
                cell.clone(),
                stdin,
                rd,
                frames,
                tx,
            ));
            tokio::spawn(supervise_term(
                ctx.clone(),
                cell.clone(),
                key.clone(),
                pg,
                (Some(keeper), None),
                rx,
            ));
        }
    }

    fault::point_blocking(At::StartSupervised, Who::Mark(&mark));
    let opened = job.stdin_open || pty.is_some();
    let fenced = locked(&cell).fence.is_some();
    let named = {
        let j = locked(&cell);
        j.name.clone().map(|n| (n, j.run))
    };
    if named.as_ref().is_some_and(|(_, run)| *run > 1) {
        // The run before this one is no longer the last: the retention may now act on it.
        ctx.jobs.wake_retention();
    }
    let first_frame = started_json(
        pgid,
        &mark,
        fenced,
        opened,
        pty,
        job.idempotency_key.as_deref(),
        named.as_ref().map(|(n, r)| (n.as_str(), *r)),
        unsaved,
    );
    if job.hold {
        let (resp, out) = http::stream_response();
        let seq = ctx.next_seq.fetch_add(1, Ordering::Relaxed);
        if let Some(o) = &ctx.opts.observer {
            o.stream_started(&StreamStart {
                seq,
                pgid: u32::try_from(pgid).unwrap_or(0),
                command: req.command.clone(),
                args: req.args.clone(),
                at: std::time::Instant::now(),
            });
        }
        let ctx2 = ctx.clone();
        let beat = req.beat;
        let first = first_frame.clone();
        // Registered before the stream is spawned, as `attach` does: the job is spawning, and a held
        // stream on an ended job is exactly what the retention must never take.
        let watching = Watching::new(ctx, &cell);
        tokio::spawn(async move {
            let end = stream_job(
                ctx2.clone(),
                key,
                cell,
                watching,
                true,
                Opening {
                    offset: 0,
                    output: true,
                    first: Some(first),
                },
                Sink::new(out, beat, None),
            )
            .await;
            if let Some(o) = &ctx2.opts.observer {
                o.stream_ended(seq, end, std::time::Instant::now());
            }
        });
        resp
    } else {
        http::json_response(200, &first_frame)
    }
}

/// The digest of what a start runs: command, args, cwd, env, stdin_open and hold, length-prefixed so no two
/// specs share a byte string, hashed with SHA-256. This is all execd keeps of a keyed start's spec: the env can
/// hold secrets, so the spec itself is never stored. The label is not in it (a name, not a command). Every field
/// that decides what runs is here: a field added to `start` that changes the command belongs in this list.
fn spec_digest(req: &Request, job: &JobReq) -> String {
    use sha2::{Digest as _, Sha256};
    let mut h = Sha256::new();
    let mut field = |tag: u8, bytes: &[u8]| {
        h.update([tag]);
        h.update((bytes.len() as u64).to_le_bytes());
        h.update(bytes);
    };
    field(b'c', req.command.as_bytes());
    for a in &req.args {
        field(b'a', a.as_bytes());
    }
    match &req.cwd {
        Some(c) => field(b'd', c.as_bytes()),
        None => field(b'D', b""),
    }
    // The environment is a set: the order a client wrote it in is not part of the spec.
    let mut env: Vec<&(String, String)> = req.env_pairs.iter().collect();
    env.sort();
    for (k, v) in env {
        field(b'k', k.as_bytes());
        field(b'v', v.as_bytes());
    }
    field(b'i', &[u8::from(job.stdin_open)]);
    field(b'h', &[u8::from(job.hold)]);
    let out = h.finalize();
    out.iter().fold(String::with_capacity(64), |mut s, b| {
        use std::fmt::Write as _;
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// The answer to a start the key ledger already has: the original job's, as its start answered (its group, mark and
/// `stdin`; the key, echoed), or, for a held start, its stream from the first byte. Nothing is spawned. A replay that
/// arrives while the original is still spawning waits for its group, so it never answers a job with no process; what
/// it answers at each look is the kernel's (K14, K15). `cell` is `None` when the table no longer holds the job: the
/// same refusal as a job removed before it started.
async fn replay_job(
    ctx: &Arc<Ctx>,
    req: &Request,
    job: &JobReq,
    key: Key,
    cell: Option<JobCell>,
) -> Option<Resp> {
    let mut waited = 0;
    let (cell, pgid) = loop {
        let (pgid, ended, removed) = match &cell {
            Some(c) => {
                let j = locked(c);
                (j.k.pgid(), j.k.ended() || j.k.draining(), j.k.removed)
            }
            None => (0, false, true),
        };
        match (kernel::replay_poll(pgid, ended, removed, waited), &cell) {
            // A job a restart found claimed and never spawned is ended with no group: its answer is that.
            (Replied::Answer, Some(c)) => break (c.clone(), pgid),
            (Replied::Again, _) => return None,
            (Replied::Wait, Some(c)) => {
                fault::point(At::ReplayWait, Who::Mark(&point_mark(c))).await;
                waited += 1;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            // A refusal, or (never: no job is no group, so the kernel refuses it) an answer with no job: fail closed.
            _ => return Some(Refused::StartFailed("the job did not start".into()).resp()),
        }
    };
    // The replay answers as the first start did, with the same incarnation's mark and terminal.
    let (mark, pty) = {
        let j = locked(&cell);
        let pty = match j.k.term {
            Term::Open { size, .. } | Term::Gone { size } => Some(size),
            Term::No => None,
        };
        (j.mark.clone(), pty)
    };
    let opened = job.stdin_open || pty.is_some();
    let fenced = locked(&cell).fence.is_some();
    let named = {
        let j = locked(&cell);
        j.name.clone().map(|n| (n, j.run))
    };
    // The original start's write may still be failing: asked again, never assumed.
    let written = ctx.save_jobs().await;
    let first = started_json(
        pgid,
        &mark,
        fenced,
        opened,
        pty,
        job.idempotency_key.as_deref(),
        named.as_ref().map(|(n, r)| (n.as_str(), *r)),
        crate::wire_kernel::unsaved_start(ctx.jobs.ledger.enabled(), written),
    );
    if job.hold {
        let (resp, out) = http::stream_response();
        let ctx2 = ctx.clone();
        let beat = req.beat;
        let watching = Watching::new(ctx, &cell);
        tokio::spawn(async move {
            stream_job(
                ctx2,
                key,
                cell,
                watching,
                true,
                Opening {
                    offset: 0,
                    output: true,
                    first: Some(first),
                },
                Sink::new(out, beat, None),
            )
            .await;
        });
        Some(resp)
    } else {
        Some(http::json_response(200, &first))
    }
}

/// What a start answers: the job's process group, its incarnation's mark, `stdin` when its stdin was opened, the
/// terminal's size when it has one, and the start's key when it had one: the echo that tells a client its key was
/// kept (an execd that ignores keys says nothing), and `saved: false` when the jobs ledger does not yet hold the
/// job (W4). A held start's first frame is the same value.
#[allow(clippy::too_many_arguments)] // one answer, each member from a different owner
fn started_json(
    pgid: i32,
    mark: &str,
    fenced: bool,
    opened: bool,
    pty: Option<Size>,
    key: Option<&str>,
    named: Option<(&str, u64)>,
    unsaved: bool,
) -> Value {
    let mut body = json!({ "started": pgid, "mark": mark, "fenced": fenced });
    if let Some((name, run)) = named {
        body["name"] = json!(name);
        body["run"] = json!(run);
    }
    if opened {
        body["stdin"] = json!(true);
    }
    if let Some(size) = pty {
        body["pty"] = json!({ "cols": size.cols, "rows": size.rows });
    }
    if let Some(k) = key {
        body["key"] = json!(k);
    }
    if unsaved {
        body["saved"] = json!(false);
    }
    body
}

/// What starting a keeper takes: the binary (`None`: a thread here), the spool base, and whether there is a
/// ledger.
fn keeper_start(
    ctx: &Arc<Ctx>,
) -> std::io::Result<(Option<std::path::PathBuf>, Arc<std::os::fd::OwnedFd>, bool)> {
    let durable = ctx.jobs.ledger.enabled();
    let exe = ctx
        .opts
        .helper_exe
        .clone()
        .or_else(|| runas::hosted().then(|| std::path::PathBuf::from("/proc/self/exe")));
    // A ledger's jobs outlive this process, so their keeper must too: never a thread that dies with it.
    if exe.is_none() && durable {
        return Err(std::io::Error::other(
            "a ledger's jobs need a keeper process: call `helper_main` or set `Options::helper_exe`",
        ));
    }
    Ok((exe, spool_base(ctx).guard(), durable))
}

/// Hold a launched keeper as the server's.
fn hold_keeper(ctx: &Arc<Ctx>, made: pipes::Launched) -> std::io::Result<Arc<pipes::Keeper>> {
    let weak = Arc::downgrade(ctx);
    let k = pipes::Keeper::attach(made, move |name| {
        if let Some(ctx) = weak.upgrade() {
            keeper_gone(&ctx, name);
        }
    })?;
    *locked(&ctx.pipes) = Some(k.clone());
    Ok(k)
}

/// The server's first keeper, started before the first command can run: it is then nobody's child here.
/// Blocking: nothing is served yet.
pub(crate) fn start_keeper(ctx: &Arc<Ctx>) -> std::io::Result<()> {
    let (exe, base, durable) = keeper_start(ctx)?;
    let made = pipes::Keeper::launch(exe.as_deref(), &base, durable, true)?;
    hold_keeper(ctx, made).map(drop)
}

/// The keeper the server holds, if it has not ended.
fn live_keeper(ctx: &Ctx) -> Option<Arc<pipes::Keeper>> {
    locked(&ctx.pipes).clone().filter(|k| !k.dead())
}

/// The keeper of the jobs' pipes, started off the runtime if there is none or the last one ended; the
/// starts that find none share one.
async fn pipe_keeper(ctx: &Arc<Ctx>) -> std::io::Result<Arc<pipes::Keeper>> {
    if let Some(k) = live_keeper(ctx) {
        return Ok(k);
    }
    let _one = ctx.pipes_starting.lock().await;
    if let Some(k) = live_keeper(ctx) {
        return Ok(k);
    }
    let (exe, base, durable) = keeper_start(ctx)?;
    let made = proc::off_runtime(proc::Spare::Wait, move || {
        Some(pipes::Keeper::launch(exe.as_deref(), &base, durable, false))
    })
    .await
    .unwrap_or_else(|| {
        Err(std::io::Error::other(
            "the start of the output keeper panicked",
        ))
    })?;
    hold_keeper(ctx, made)
}

/// The job's two pipes, held by the keeper: what it is to have as stdout and stderr.
async fn pipe_output(
    ctx: &Arc<Ctx>,
    cell: &JobCell,
    mark: &str,
    dir: &OwnedFd,
) -> std::io::Result<(std::os::fd::OwnedFd, std::os::fd::OwnedFd)> {
    let keeper = pipe_keeper(ctx).await?;
    let run_as = ctx.opts.run_as.as_ref().map(|r| (r.uid, r.gid));
    locked(cell).keeper = Some(keeper.name.clone());
    let limit = tell_limit(ctx, cell);
    keeper.assign(mark, dir, limit, run_as).await
}

/// Have the keeper of the jobs' pipes start `cmd`, its output in a log of the spool, in `join`'s cgroup.
async fn start_kept(
    ctx: &Arc<Ctx>,
    cell: &JobCell,
    cmd: &std::process::Command,
    stdin_open: bool,
    mark: &str,
    dir: &OwnedFd,
    join: fence::Join,
) -> Result<KeptLead, pipes::Refused> {
    use pipes::Refused::{Output, Spawn};
    let keeper = pipe_keeper(ctx).await.map_err(Output)?;
    let run_as = ctx.opts.run_as.as_ref().map(|r| (r.uid, r.gid));
    let mut spec = Spec::of(cmd, join.reset_oom, run_as).map_err(Spawn)?;
    let (input, stdin) = (|| -> std::io::Result<_> {
        if !stdin_open {
            return Ok((OwnedFd::from(std::fs::File::open("/dev/null")?), None));
        }
        let (r, w) = rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC)?;
        let w = std::process::ChildStdin::from(w);
        Ok((r, Some(tokio::process::ChildStdin::from_std(w)?)))
    })()
    .map_err(Spawn)?;
    // The keeper spawns it: this is the job's spawn as this process knows it.
    fault::io_async(At::ProcSpawn, Who::Execd, || {
        std::future::ready(Ok::<_, std::io::Error>(()))
    })
    .await
    .map_err(Spawn)?;
    locked(cell).keeper = Some(keeper.name.clone());
    let limit = tell_limit(ctx, cell);
    let kept = keeper
        .start(
            mark,
            &mut spec,
            limit,
            [dir.as_fd(), input.as_fd()],
            join.procs.as_ref().map(AsFd::as_fd),
        )
        .await?;
    Ok(KeptLead { kept, stdin })
}

/// [`supervise`] for a job the keeper started: the shell's status is the keeper's word, else the file
/// it left, else (it ended first) lost.
async fn supervise_kept(ctx: Arc<Ctx>, cell: JobCell, key: Key, pg: proc::Pg, kept: pipes::Kept) {
    let ended = kept.exit.await.ok();
    let alone = ended.as_ref().is_some_and(|e| e.alone);
    let status = ended.map(|e| (e.code, e.signal)).or_else(|| {
        let dir = locked(&cell).spool_dir.clone()?;
        term::read_status(&dir)
    });
    // The keeper is every process of this job's ancestor, so its empty child list answers the end as
    // execd's does for a job of its own (`proc::job_gone_owned`).
    let parent = Parent::Keeper { alone };
    supervise_after(&ctx, &cell, &key, pg, status, &[pg], parent).await;
    proc::free_if_gone(pg);
}

/// Who started a job, which says how its end is seen.
#[derive(Clone, Copy)]
enum Parent {
    Execd,
    /// `alone`: the keeper had no other child when the shell ended.
    Keeper {
        alone: bool,
    },
}

impl Parent {
    /// Whether the job has no process left, for its supervisor's first look and every later one.
    async fn gone(self, pgid: i32, mark: &str, precise: bool, first: bool) -> bool {
        match self {
            Self::Execd => proc::job_gone_owned(pgid, mark, precise).await,
            Self::Keeper { alone } => {
                (first && alone && !proc::group_exists(pgid))
                    || proc::job_gone(pgid, mark, precise).await
            }
        }
    }
}

/// The keeper `name` ended: every job it held that has not ended has lost what its pipes held, and
/// gets `SIGPIPE` at its next write. Said on each.
fn keeper_gone(ctx: &Arc<Ctx>, name: &str) {
    let cells = locked(&ctx.jobs.map).all();
    for (_, cell) in cells {
        let mut j = locked(&cell);
        if j.keeper.as_deref() == Some(name) && !j.removed && !j.k.ended() {
            j.pipes_lost = true;
            crate::log_error!("a job's output is lost: its keeper ended mark={}", j.mark);
        }
    }
    ctx.jobs.bump();
}

/// What asking a job's keeper needs: its name, the job's mark, and the handle if this execd started it.
fn asked(ctx: &Arc<Ctx>, cell: &JobCell) -> Option<(Arc<str>, String, Option<Arc<pipes::Keeper>>)> {
    let (name, mark) = {
        let j = locked(cell);
        (j.keeper.clone()?, j.mark.clone())
    };
    let own = locked(&ctx.pipes).clone().filter(|k| k.name == name);
    Some((name, mark, own))
}

/// The longest a live job's supervisor waits for what its pipes hold: a disk that takes nothing holds
/// the job, not its supervision.
const SYNC_WAIT: Duration = Duration::from_secs(5);

/// Put what the job's pipes hold now into its files (before `shell_exit` is said).
async fn drain_pipes(ctx: &Arc<Ctx>, cell: &JobCell) {
    let Some((name, mark, own)) = asked(ctx, cell) else {
        return;
    };
    let waiting = match own {
        Some(k) => tokio::time::timeout(SYNC_WAIT, k.ask(b'S', &mark))
            .await
            .is_err(),
        None => {
            let base = spool_base(ctx).guard();
            let theirs = mark.clone();
            let asked = proc::off_runtime(proc::Spare::Wait, move || {
                pipes::ask_foreign(&base, &name, b'S', &theirs, Some(SYNC_WAIT));
            });
            tokio::time::timeout(SYNC_WAIT, asked).await.is_err()
        }
    };
    if waiting {
        crate::log_warn!("a job's output is waiting for the disk mark={mark}");
    }
}

/// The job's processes are gone: everything it wrote is in its files before this returns, or the job
/// says it is not. Its end is recorded only after.
async fn finish_output(ctx: &Arc<Ctx>, cell: &JobCell) {
    let Some((name, mark, own)) = asked(ctx, cell) else {
        return;
    };
    let base = spool_base(ctx);
    let (fd, dir) = (base.guard(), base.access().join(&mark));
    let answer = match &own {
        Some(k) => k.ask(b'C', &mark).await.and_then(|(v, end)| {
            let lost = pipes::verdict(v)?;
            locked(cell).said = Some(if lost {
                pipes::Verdict::Lost(end)
            } else {
                pipes::Verdict::Done(end)
            });
            Some(lost)
        }),
        None => None,
    };
    let lost = match answer {
        Some(lost) => lost,
        // An option: the default a panicked thread leaves must not read as "nothing lost".
        None => proc::off_runtime(proc::Spare::Wait, move || {
            Some(match own {
                Some(_) => pipes::lost(None, &dir),
                None => pipes::finish_blocking(&fd, &dir, &name, &mark),
            })
        })
        .await
        .unwrap_or(true),
    };
    if lost {
        let mut j = locked(cell);
        j.pipes_lost = true;
        crate::log_error!("a job's output is lost mark={}", j.mark);
    }
}

/// What a start answers when its output spool cannot be made: `507` with a plain reason when the
/// disk is out of space (`ENOSPC`; E2B's envd answers `507` for the same), else `500`.
fn spool_failure(e: &std::io::Error) -> Refused {
    if e.kind() == std::io::ErrorKind::StorageFull {
        Refused::DiskFull("the sandbox's disk is full: no room for the job's output")
    } else if proc::out_of_fds(e) {
        Refused::Full
    } else {
        Refused::StartFailed("cannot make the job's output spool".into())
    }
}

/// Where a job's spool files live (S7, `kernel::spool_root`): under the jobs directory, never the
/// ledger's. The kernel chooses between the directory that outlives this execd (a ledger's spools:
/// a restart finds one by the path the ledger names) and this execd's own.
fn spool_base(ctx: &Ctx) -> &crate::spool::Base {
    match kernel::spool_root(ctx.jobs.ledger.enabled()) {
        kernel::Root::Stable => ctx.spool.stable(),
        kernel::Root::PerServer => ctx.spool.server(),
    }
}

/// The limit job `cell`'s keeper is told as it takes the job.
fn tell_limit(ctx: &Ctx, cell: &JobCell) -> u64 {
    let mut j = locked(cell);
    j.told = output::limit_of(ctx, &j);
    j.told
}

/// The running total moved: each running job's keeper is told what its job may keep now, one that is not
/// writing included (P23). The keeper retires what the limit does not need at once, and what is left is
/// published before this returns, so a start waits for the others to have let go: for [`SYNC_WAIT`] in all, as
/// a stuck disk holds no start for each job that runs. The rest are told meanwhile.
async fn shrink(ctx: &Arc<Ctx>) {
    let ctx = ctx.clone();
    let told = tokio::spawn(async move { tell_limits(&ctx).await });
    let _ = tokio::time::timeout(SYNC_WAIT, told).await;
}

/// Tell each running job's keeper its limit, if that is not what it was told last.
async fn tell_limits(ctx: &Arc<Ctx>) {
    let cells = locked(&ctx.jobs.map).all();
    for (_, cell) in cells {
        tell_its_limit(ctx, &cell).await;
    }
}

/// Tell job `cell`'s keeper its limit until it was told the one that holds. One caller at a time does, and the
/// others leave it to that one, so an older limit never follows a newer. Never dropped half way: its callers are
/// tasks of their own.
async fn tell_its_limit(ctx: &Arc<Ctx>, cell: &JobCell) {
    let mut mine = false;
    loop {
        let (limit, mark, name, link) = {
            let mut j = locked(cell);
            // One still starting has no keeper to tell: its start does once it is done.
            if j.telling && !mine || j.k.pgid() == 0 {
                return;
            }
            let limit = output::limit_of(ctx, &j);
            if j.told == limit || !ctx.jobs.running.holds(&j.mark) {
                j.telling = false;
                return;
            }
            (j.told, j.telling, mine) = (limit, true, true);
            let link = j.stdin.as_ref().and_then(|s| s.term.clone());
            (limit, j.mark.clone(), j.keeper.clone(), link)
        };
        let told = match (link, name) {
            (Some(link), _) => link.send(term::limit_frame(limit)).await == term::Sent::Queued,
            (None, Some(name)) => tell_keeper(ctx, &name, &mark, limit).await,
            (None, None) => false,
        };
        if !told {
            let mut j = locked(cell);
            // Said again at the next change.
            (j.told, j.telling) = (0, false);
            crate::log_warn!("cannot tell a job's keeper its output limit mark={mark}");
            return;
        }
        output::catch_up(ctx, cell).await;
    }
}

/// Tell the pipes' keeper `name` to keep `limit` bytes of job `mark`, and wait until it has read that: it
/// answers what it is asked in order. Bounded by [`SYNC_WAIT`].
async fn tell_keeper(ctx: &Arc<Ctx>, name: &str, mark: &str, limit: u64) -> bool {
    let own = locked(&ctx.pipes).clone().filter(|k| &*k.name == name);
    match own {
        Some(k) => {
            let told = async {
                k.set_limit(mark, limit).await.is_ok() && k.ask(b'S', mark).await.is_some()
            };
            tokio::time::timeout(SYNC_WAIT, told).await.unwrap_or(false)
        }
        None => {
            let base = spool_base(ctx).guard();
            let (name, mark) = (name.to_string(), mark.to_string());
            let told = proc::off_runtime(proc::Spare::Wait, move || {
                pipes::tell_foreign(&base, &name, &mark, limit, SYNC_WAIT)
            });
            tokio::time::timeout(SYNC_WAIT, told).await.unwrap_or(false)
        }
    }
}

/// The job's life: wait for the shell, report `shell_exit` if its group lives on, wait for the
/// group to empty, record the end. Each is a state change notify calls back about.
async fn supervise(ctx: Arc<Ctx>, cell: JobCell, key: Key, mut proc: proc::Proc) {
    let status = proc.wait().await;
    let (code, signal) = status.map_or((-1, None), |s| {
        use std::os::unix::process::ExitStatusExt as _;
        match s.code() {
            Some(c) => (c, None),
            None => {
                let sig = s.signal().unwrap_or(0);
                (128 + sig, Some(sig).filter(|&n| n > 0))
            }
        }
    });
    supervise_after(
        &ctx,
        &cell,
        &key,
        proc.pg(),
        Some((code, signal)),
        &[proc.pg()],
        Parent::Execd,
    )
    .await;
}

/// [`supervise`] for a terminal: the shell's status comes from its keeper (the frame, else the file
/// the keeper wrote, else lost), and the keeper's own group is let go with the job's.
async fn supervise_term(
    ctx: Arc<Ctx>,
    cell: JobCell,
    key: Key,
    pg: proc::Pg,
    (keeper, adopted_keeper): (Option<proc::Proc>, Option<proc::Pg>),
    exit: tokio::sync::oneshot::Receiver<Option<(i32, Option<i32>)>>,
) {
    let mut groups = vec![pg];
    groups.extend(adopted_keeper);
    if let Some(mut keeper) = keeper {
        let kpg = keeper.pg();
        groups.push(kpg);
        let ctx2 = ctx.clone();
        // The keeper is execd's child: collect it whenever it ends.
        tokio::spawn(async move {
            let _ = keeper.wait().await;
            ctx2.groups.remove(kpg);
        });
    }
    let status = exit.await.ok().flatten().or_else(|| {
        let dir = locked(&cell).spool_dir.clone()?;
        term::read_status(&dir)
    });
    // No status at all (the keeper died before it wrote one): the shell's exit is unknown, so it is
    // not said; the job ends when its group is empty, with the lost code.
    supervise_after(&ctx, &cell, &key, pg, status, &groups, Parent::Execd).await;
}

/// What a job's supervisor does once the shell has a status: say `shell_exit` if the group lives
/// on, wait for it to empty and record the end.
#[allow(clippy::too_many_arguments)] // one end of a job, each member from a different owner
async fn supervise_after(
    ctx: &Arc<Ctx>,
    cell: &JobCell,
    key: &Key,
    pg: proc::Pg,
    status: Option<(i32, Option<i32>)>,
    release: &[proc::Pg],
    parent: Parent,
) {
    let (code, signal) = status.unwrap_or((kernel::LOST_CODE, None));
    let pgid = pg.id;
    let mark = locked(cell).mark.clone();
    // This server spawned the job, so its processes are this process's descendants and an empty
    // child list answers the end without a `/proc` scan (`proc::job_gone_owned`); a fenced job's
    // end is its cgroup's (`populated 0`, which the kernel notifies).
    let mut exits = proc::Waiter::new(&ctx.hub, &mark);
    if !parent.gone(pgid, &mark, false, true).await {
        // What the shell printed goes before `shell_exit`: the keeper puts it in the log, and it is published.
        drain_pipes(ctx, cell).await;
        output::catch_up(ctx, cell).await;
        // The moment a held stream would send `shell_exit`: notify calls back.
        if status.is_some() {
            let mut j = locked(cell);
            if kernel::step(&mut j.k, Ev::ShellExit { code, signal }) == Act::Exited {
                notify::change(ctx, cell, key, &mut j);
            }
        }
        ctx.jobs.bump();
        ctx.save_jobs().await;
        loop {
            let wake = exits.next().await;
            if parent
                .gone(pgid, &mark, wake == proc::Wake::Tick, false)
                .await
            {
                break;
            }
        }
    }
    // The group is empty: what its pipes still held goes to the log, and then its end is published.
    fault::point_blocking(At::EndGroupEmpty, Who::Mark(&mark));
    finish_output(ctx, cell).await;
    output::finish(ctx, cell, false).await;
    drop(exits);
    fault::point_blocking(At::EndOutputFinished, Who::Mark(&mark));
    // Nothing is left in the job's cgroup: it goes, and what it counted is kept.
    let oom_killed = fence::oom_killed(&mark);
    fence::release(&mark).await;
    if cfg!(feature = "mut_end_waits_for_output_sync") {
        let _ = sync_output(ctx, cell).await;
    }
    // The end is observable from here on: notify calls back. The disk is not waited for ([`settle`]).
    {
        let mut j = locked(cell);
        j.oom_killed = oom_killed;
        let act = kernel::step(
            &mut j.k,
            Ev::GroupEmpty {
                code,
                signal,
                now: epoch(),
            },
        );
        if let Act::Ended { notify, .. } = act {
            // Its output is the ended budget's from here.
            ctx.jobs.running.release(&j.mark);
            j.stamp_end();
            j.unsynced = ctx.jobs.ledger.enabled();
            if let Some(s) = &j.stdin {
                s.close();
            }
            if notify {
                notify::change(ctx, cell, key, &mut j);
            }
        }
    }
    fault::point(At::EndRelease, Who::Mark(&mark)).await;
    for g in release {
        ctx.groups.remove(*g);
    }
    ctx.jobs.bump();
    ctx.save_jobs().await;
    // What it held of the running total is the others' again.
    shrink(ctx).await;
    settle(ctx, cell).await;
}

/// Tell the end [`recover`] withheld, now that the output's end offset is final. An end never withheld: nothing.
async fn tell_end(ctx: &Arc<Ctx>, cell: &JobCell, key: &Key) {
    {
        let mut j = locked(cell);
        let Act::Ended { notify, .. } = kernel::step(&mut j.k, Ev::Drained) else {
            return;
        };
        ctx.jobs.running.release(&j.mark);
        if notify {
            notify::change(ctx, cell, key, &mut j);
        }
        j.stamp_end();
    }
    ctx.jobs.bump();
    ctx.save_jobs().await;
}

/// The status the job's parent left in its spool, for a job this execd did not start. A terminal's
/// comes from its keeper's connection, not from here.
fn left_status(cell: &JobCell) -> Option<(i32, Option<i32>)> {
    let dir = {
        let j = locked(cell);
        if !matches!(
            (&j.k.term, &j.k.phase),
            (Term::No, kernel::Phase::Running { .. })
        ) {
            return None;
        }
        j.spool_dir.clone()?
    };
    term::read_status(&dir)
}

/// The job's mark, for a point to say which job: read only where there are points.
fn point_mark(cell: &JobCell) -> String {
    if cfg!(debug_assertions) {
        locked(cell).mark.clone()
    } else {
        String::new()
    }
}

/// What is owed after a job's end is announced, in this order: its output is synced, and only then does
/// the ledger say it ended. A failed sync is loud ([`sync_output`]) and the row never says ended: a machine
/// crash then loses the job and says so, rather than ending it over output that is gone.
async fn settle(ctx: &Arc<Ctx>, cell: &JobCell) {
    let kept = sync_output(ctx, cell).await;
    fault::point_blocking(At::EndOutputSynced, Who::Mark(&point_mark(cell)));
    let held = {
        let mut j = locked(cell);
        j.unvouched |= !kept;
        std::mem::take(&mut j.unsynced)
    };
    if held {
        ctx.save_jobs().await;
    }
    fault::point_blocking(At::EndSaved, Who::Mark(&point_mark(cell)));
    // The end is what makes a job a candidate for the retention (a deadline, or the count ceiling, which
    // has no clock): look when nothing else is owed.
    ctx.jobs.wake_retention();
}

/// `fsync` a job's spool, for a job nothing writes any more: on a thread of its own, on a sync turn of its own
/// ([`Ctx::sync_slots`]), holding the output's files ([`output::Output::files`]) and no cell's lock. A removal
/// and the retention unlink only once they have them ([`output::delete_all`]), so neither takes the files from
/// under the sync; reads do not wait for it, so a stream delivers its job's end while the disk is busy.
/// A job's output is not synced while it runs, so this is what an ended job's history survives a machine
/// crash by. A failure is logged and counted, and the job still ends; so is finding no thread to sync on (the
/// runtime never runs an `fsync`). A no-op without a ledger, which no restart reads a spool without.
async fn sync_output(ctx: &Arc<Ctx>, cell: &JobCell) -> bool {
    if !ctx.jobs.ledger.enabled() {
        return true;
    }
    // Closed only with the server: the sync then goes on without a turn rather than not at all. Taken before the
    // files, so a job waiting for a turn holds up no removal.
    let turn = if cfg!(feature = "mut_output_sync_holds_disk_turn") {
        ctx.disk_turn().await
    } else {
        ctx.sync_slots.acquire().await.ok()
    };
    let out = locked(cell).output.clone();
    let out = out.lock_owned().await;
    // Removed, or its output dropped: nothing left to keep.
    let Some((spool, hold)) = out.spool.as_ref().map(|s| (s.access(), s.guard())) else {
        return true;
    };
    // Taken under the output's lock, so no removal is between letting the spool go and unlinking it.
    let files = if cfg!(feature = "mut_output_sync_unlocked") {
        None
    } else {
        Some(out.files.clone().lock_owned().await)
    };
    drop(out);
    let mark = point_mark(cell);
    let synced = output::try_thread(move || {
        let _held = (files, hold);
        fault::point_blocking(At::OutputSyncBegin, Who::Mark(&mark));
        crate::durable::output(&spool)
    })
    .await;
    drop(turn);
    let failed = match synced {
        Some(Some(r)) => r.err(),
        Some(None) => Some(std::io::Error::other("the sync panicked")),
        None => Some(std::io::Error::other("no thread to sync on")),
    };
    // A removed job's spool goes with it: nothing was lost.
    if let Some(e) = failed
        && !locked(cell).removed
    {
        ctx.jobs.ledger.output_unsynced(&e);
        return false;
    }
    true
}

/// The `SIGTERM` grace of a stop carried out again after a restart: a `kill`'s default.
const RESUMED_GRACE: Duration = Duration::from_millis(300);

/// How many times a restart's sweep of a lost claim's marked processes looks again after a kill.
const SWEEP_PASSES: usize = 5;

/// Start of a server: the jobs a previous execd saved ([`crate::ledger`]) come back as
/// [`kernel::recover`] decides, each in the table under its address. A job whose group lives is
/// adopted (watched until the group empties, then ended with the shell's saved status, else
/// [`kernel::LOST_CODE`]) and a held start no one kept, whose client left with the old process, is
/// killed as any disconnect kills it; the rest come back as they ended or not at all. The output
/// of a recovered job is empty. Idempotent: the ledger's record of what recovery changed is written back as the table
/// now is ([`Jobs::save`]: an append of the rows that differ, or a fold when a crash left the log torn).
pub(crate) fn recover(ctx: &Arc<Ctx>) -> std::io::Result<()> {
    let base = spool_base(ctx);
    let mut adopted: Vec<std::path::PathBuf> = Vec::new();
    // The one bound on everything this start waits for from the keepers it finds: never the disk.
    let asked_by = std::time::Instant::now() + pipes::STARTUP_ASK;
    let saved = ctx.jobs.ledger.load()?;
    // Stops a previous execd accepted and did not finish.
    let mut resumed: Vec<(proc::Pg, String)> = Vec::new();
    // Held starts whose kill could not look beyond the group.
    let mut missed = proc::Missed::new();
    fault::point_blocking(At::RecoverLoaded, Who::Execd);
    // Every name's mark comes back first, the marks of removed jobs and of rows dropped below included.
    {
        let mut map = locked(&ctx.jobs.map);
        for (scope, name, run) in ctx.jobs.ledger.marks() {
            map.raise_mark(&scope, &name, run);
        }
    }
    for e in saved {
        fault::point_blocking(At::RecoverJob, Who::Mark(&e.mark));
        // The job's cgroup, if the ledger names one that is still there: its members are the job's,
        // wherever they went. A job whose cgroup is gone is unfenced from here.
        // R3b: a row of another boot has no processes: whatever the scan below finds under its group number is not the job's.
        let same_boot = e.same_boot();
        let held = e
            .fence
            .as_deref()
            .filter(|_| same_boot)
            .and_then(|p| ctx.cgroups.adopt(&e.mark, p));
        if let (Some(f), Some(t)) = (&held, &e.term) {
            f.set_keeper(t.keeper_pid);
        }
        let fence_path = if may_be_alive(e.phase) {
            held.map(|f| f.path())
        } else {
            e.fence.clone()
        };
        let dir = e.spool.as_deref().map(Path::new);
        // A job the keeper started: what has exited is collected, and its status left, before the keeper
        // answers. A keeper that does not answer in time may still write one.
        let mut owed = false;
        if let (None, Some(name), Some(dir)) = (&e.term, e.pipes.as_deref(), dir)
            && may_be_alive(e.phase)
            && !name.contains('/')
        {
            let left = asked_by.saturating_duration_since(std::time::Instant::now());
            let heard = pipes::ask_foreign(&base.guard(), name, b'S', &e.mark, Some(left));
            owed = heard == pipes::Heard::Silent && term::read_status(dir).is_none();
        }
        let alive = kernel::alive_in_boot(
            same_boot,
            e.halted,
            may_be_alive(e.phase)
                // A job whose processes cannot be seen is adopted: its supervisor looks again.
                && (owed || proc::left_of(proc::job_members(saved_pgid(&e), &e.mark)).is_some()),
        );
        // A terminal's keeper, asked while its group lives: it answers (and is the keeper this
        // execd must trust: its pid and uid are checked) or it is gone, and it may have left the
        // shell's status.
        let mut conn = None;
        let met = match (&e.term, dir) {
            (Some(t), Some(dir)) if alive && t.open && e.phase != Saved::Ended => {
                term::connect_sync(dir, t.keeper_pid).ok()
            }
            _ => None,
        };
        // Everything below reads the keeper's file through this. The read above (`owed`) does not: it only says
        // whether a status is still to come, and no job of another boot is alive whatever it says
        // (`alive_in_boot`). Those of a supervisor follow a start or an adoption, both of this boot. A keeper's
        // verdict on the output (`pipes::verdict_left`) is read in any boot: it can only add a gap, or say where
        // the output ended, past which the reader is told a gap.
        let left = kernel::left_in_boot(same_boot, dir.and_then(term::read_status));
        let status = left.filter(|_| e.term.is_some());
        let keeper =
            kernel::keeper_of(e.term.is_some(), met.as_ref().map(term::Met::reply), status);
        if let (Keeper::Answered { .. }, Some(t), Some(m)) = (keeper, &e.term, met)
            && let Some((stream, term::Said::Ready { written, fence, .. }, frames)) = m.ready
        {
            conn = Some((stream, (written, fence), frames, t.keeper_pid));
        }
        let mut was = e.state();
        // A row saved as running with a status is an end announced before its output was synced
        // ([`Entry::unended`]). This boot's page cache still holds that output, so the status is the job's;
        // after a machine crash it is not, and the job is lost.
        let stands = kernel::persist::status_stands(
            matches!(e.phase, Saved::Running),
            same_boot,
            e.code.is_some(),
        );
        // R6: the row's status, else what the job's parent left in the spool (a terminal's is its keeper's
        // to say, below).
        let row = stands.then_some(e.code).flatten().map(|c| (c, e.signal));
        // A stopped job's keeper is not asked, so whatever was left is read here, a terminal's too.
        let theirs = left.filter(|_| e.halted || (e.term.is_none() && e.pipes.is_some()));
        if let Some((code, signal)) = kernel::adopted_status(row, theirs, e.halted) {
            kernel::step(&mut was, Ev::ShellExit { code, signal });
        }
        let (mut state, how, sweep) =
            kernel::recover(was, alive, keeper, epoch(), e.idem.is_some());
        // The shell's status a keeper left, for a group that outlived the shell.
        if let (
            Recovery::Adopt,
            Keeper::Silent {
                status: Some((code, signal)),
            },
        ) = (how, keeper)
        {
            kernel::step(&mut state, Ev::ShellExit { code, signal });
        }
        if sweep == Sweep::KillMarked {
            // The intent's spawn may have happened and its save not: nobody can find its processes but by the
            // mark, and its answer is lost. Never leave them running unseen (K11). A process still between its
            // fork and its exec carries execd's environment, not the mark, so the sweep looks again until a pass
            // finds none.
            // Its cgroup, whole, if it made one; then whatever carries the mark.
            fence::release_now(&e.mark);
            let mut passes = 0;
            while passes < SWEEP_PASSES {
                let (marked, seen) = match proc::job_members(0, &e.mark) {
                    Ok(pids) => (pids, true),
                    Err(unseen) => (unseen.found, false),
                };
                if seen && marked.is_empty() {
                    break;
                }
                for pid in marked {
                    // 0 is a process outside our pid namespace, and `kill(0)` is our own group.
                    if let Ok(raw @ 1..) = i32::try_from(pid) {
                        let _ = nix::sys::signal::kill(
                            nix::unistd::Pid::from_raw(raw),
                            Signal::SIGKILL,
                        );
                    }
                }
                // A look that failed is no pass: it is made again, within the start's one bound.
                if seen {
                    passes += 1;
                } else if std::time::Instant::now() < asked_by {
                    std::thread::sleep(Duration::from_millis(20));
                } else {
                    crate::log_error!(
                        "a start cut off before its save may still run: its processes could not be looked for mark={}",
                        e.mark
                    );
                    break;
                }
            }
        }
        // An unfenced start's intent is dropped here: it was never answered.
        if how == Recovery::Drop {
            fence::release_now(&e.mark);
            continue;
        }
        let key = (e.scope.clone(), e.id.clone());
        let pgid = state.pgid();
        let pg = if how == Recovery::Adopt {
            let pg = proc::adopt_group(pgid);
            // A held start's client was the old process's connection, which is gone.
            if let Act::Kill { marked, .. } =
                kernel::step(&mut state, Ev::Disconnect { hold: true })
            {
                // A terminal's whole session dies with its client (T9), not only its first group.
                if marked {
                    if !proc::signal_job(pg, &e.mark, Signal::SIGKILL) {
                        missed.push((pg, e.mark.clone()));
                    }
                } else {
                    proc::kill_group(pg);
                }
            }
            if kernel::step(&mut state, Ev::Resume) == Act::Stop {
                resumed.push((pg, e.mark.clone()));
            }
            Some(pg)
        } else {
            None
        };
        // A row that says how the job ended says this too.
        let mut oom_killed = e
            .oom_killed
            .filter(|_| stands || matches!(e.phase, Saved::Ended));
        // A job that does not come back as running holds no cgroup: one that ended while no execd ran left its
        // count there.
        if pg.is_none() {
            oom_killed = oom_killed.or_else(|| fence::oom_killed(&e.mark));
            fence::release_now(&e.mark);
        }
        // The job's spool, which the old execd made and the ledger names, and whose log its keeper still writes.
        // A job restored ended (one lost at a memory-loss wake, -1, included) keeps its spool as well: its
        // output is read like any ended job's (`kernel::keeps_spool`).
        let spool = e
            .spool
            .as_deref()
            .filter(|_| kernel::keeps_spool(how))
            .and_then(|d| Spool::at(base, Path::new(d)));
        let retain = if e.retain == 0 {
            ctx.opts.job_output_retention
        } else {
            e.retain
        };
        // A job with a keeper: one that ended while no execd ran has its output finished before it is
        // read; a running one whose keeper is gone says so now.
        let keeper: Option<Arc<str>> = e
            .pipes
            .as_deref()
            .filter(|n| may_be_alive(e.phase) && !n.contains('/'))
            .map(Arc::from);
        let (mut keeper, mut pipes_lost) = (keeper, false);
        if let (Some(name), Some(sp)) = (&keeper, &spool) {
            let (fd, dir) = (base.guard(), sp.access());
            let op = if how == Recovery::Adopt { b'S' } else { b'C' };
            let left = asked_by.saturating_duration_since(std::time::Instant::now());
            let said =
                pipes::said_lost(pipes::ask_foreign(&fd, name, op, &e.mark, Some(left)), &dir);
            pipes_lost = said.unwrap_or(false);
            // An ended job's keeper has answered: it is not asked again.
            if how != Recovery::Adopt && said == Some(false) {
                keeper = None;
            }
        }
        // A job whose output the previous execd dropped keeps its offsets, so a client's reads never go
        // backwards. An ended job's row says where its output ends. Any other's log says.
        let tombstoned = e.out.is_some();
        let saved = e.out.or(e.end);
        // A job this restart found over, whose output no one has synced ([`Job::unsynced`]).
        // Its output is synced all the same (the task below), and it is vetoed from retention until then.
        let unvouched = kernel::persist::found_over_unvouched(
            matches!(e.phase, Saved::Ended),
            state.ended(),
            spool.is_some(),
        );
        let spool_dir = spool.as_ref().map(|s| s.dir().to_path_buf());
        if let Some(sp) = &spool {
            adopted.push(sp.dir().to_path_buf());
        }
        let output = spool.map_or_else(output::Output::default, output::Output::new);
        let log = output.log().filter(|_| !tombstoned);
        // Output the ledger names and nothing is there for is output lost, not a job that printed nothing.
        let gone =
            !tombstoned && e.spool.is_some() && kernel::keeps_spool(how) && output.spool.is_none();
        if gone {
            crate::log_error!(
                "a job's output cannot be found mark={}: readers see a gap",
                e.mark
            );
            pipes_lost |= saved.is_none();
        }
        let gone = gone && saved.is_none();
        // A lost job whose row names no spool: what it wrote is not known.
        pipes_lost |=
            !tombstoned && saved.is_none() && kernel::loses_unsaid(how, &state, e.spool.is_some());
        // A running job takes its share once it is in the table.
        let runs = !state.ended();
        // A row from before the stamps has only its seconds.
        let born = match e.born {
            0 => e.started.saturating_mul(1_000_000_000),
            born => born,
        };
        // What its keeper left, if it is over. `None`: it could not be looked for.
        let verdict = match &output.spool {
            Some(s) => pipes::verdict_left(&s.access()).ok(),
            None => Some(None),
        };
        pipes_lost |= matches!(verdict, Some(Some(pipes::Verdict::Lost(_))));
        // A keeper of its pipes that will not be asked again and left no verdict never finished: a loss.
        pipes_lost |= e.pipes.is_some()
            && keeper.is_none()
            && saved.is_none()
            && state.ended()
            && verdict == Some(None);
        let mut job = Job {
            born,
            end_ns: e.end_ns,
            last_ns: 0,
            follow: None,
            unseen: false,
            end_lost: false,
            said: None,
            told: 0,
            telling: false,
            mark: e.mark.clone(),
            fence: fence_path,
            sp: pg.map_or(0, |p| p.sp),
            label: e.label.clone(),
            name: e.name.clone(),
            run: e.run,
            last: e.name.is_some(),
            retain,
            argv: Argv {
                command: e.command.clone(),
                args: e.args.clone(),
            },
            out_base: e.out.unwrap_or(0),
            out_end: saved.unwrap_or(0),
            output: Arc::default(),
            spool_dir,
            k: state,
            notify: None,
            notify_lost: e.notify,
            notifier: Notifier::default(),
            stdin: None,
            streams: 0,
            idem: e.idem.clone(),
            tombstoned,
            keeper,
            pipes_lost,
            unsynced: unvouched,
            oom_killed,
            unvouched,
            intent: false,
        };
        // Read before the server answers: what the job had printed is there. A log that cannot be looked at
        // says nothing, and is looked at again.
        let mut torn = false;
        let looked = match &log {
            Some(at) => match output::look_now(&mut job, at) {
                output::Looked::At { torn: t } => {
                    torn = t;
                    true
                }
                output::Looked::Refused => false,
            },
            None => true,
        };
        // The end is told only with its final offset. A keeper that has not answered, or a log that could not
        // be looked at, leaves it open: it is withheld until the task below has published it.
        let unread = !tombstoned
            && saved.is_none()
            && !gone
            && log.is_some()
            && (job.keeper.is_some() || !looked);
        kernel::withhold_end(&mut job.k, unread);
        // Over, and nothing to wait for: its end is said now, a loss the keeper has said with it.
        if !unread
            && saved.is_none()
            && !tombstoned
            && job.k.ended()
            && !cfg!(feature = "mut_end_told_before_loss")
        {
            let log_end = job.out_end;
            let unheard = torn || job.pipes_lost;
            job.unseen = match verdict {
                Some(verdict) => !output::settle_end(&mut job, verdict, Some(log_end), unheard),
                None => true,
            };
        }
        if job.end_ns == 0 && job.k.ended() {
            job.end_ns = (job.k.ended_at().saturating_mul(1_000_000_000))
                .max(job.last_ns)
                .max(born);
        }
        job.output = output.shared();
        let cell: JobCell = Arc::new(Mutex::new(job));
        {
            let mut map = locked(&ctx.jobs.map);
            if map.admit(&key) == Admit::Exists {
                continue;
            }
            map.insert(key.clone(), cell.clone());
            if runs {
                ctx.jobs.running.adopt(&e.mark, retain as u64);
            }
            // A name's runs come back with it: the greatest is the last (L10).
            if let Some(name) = &e.name {
                let newer = map
                    .runs(&key.0, name)
                    .iter()
                    .any(|c| !Arc::ptr_eq(c, &cell) && locked(c).run > e.run);
                if newer {
                    locked(&cell).last = false;
                } else {
                    demote_older(&map, &key.0, name, &cell);
                }
            }
            // K6: the job came back, so does its key's record.
            if let Some(i) = &e.idem
                && kernel::keeps_record(how)
            {
                map.record(Rec {
                    scope: key.0.clone(),
                    key: i.key.clone(),
                    id: key.1.clone(),
                    digest: i.digest.clone(),
                });
            }
        }
        if let Some(pg) = pg {
            ctx.groups.insert(pg, Kind::Job);
            let open = matches!(locked(&cell).k.term, Term::Open { .. });
            match conn {
                // An adopted terminal: its keeper still holds the master, the count of what landed
                // is the keeper's, and its shell's status arrives as a frame.
                Some((stream, (written, fence), frames, kpid)) if open => {
                    let adopted = stream
                        .set_nonblocking(true)
                        .and_then(|()| tokio::net::UnixStream::from_std(stream));
                    match adopted {
                        Ok(stream) => {
                            let (rd, wr) = stream.into_split();
                            let link = Arc::new(term::Link::new(kpid, wr, term::pts_ids(pgid)));
                            let stdin = JobStdin::terminal(link, written, fence);
                            locked(&cell).stdin = Some(stdin.clone());
                            let kpg = proc::adopt_group(kpid);
                            ctx.groups.insert(kpg, Kind::Job);
                            let (tx, rx) = tokio::sync::oneshot::channel();
                            tokio::spawn(term_reader(
                                ctx.clone(),
                                cell.clone(),
                                stdin,
                                rd,
                                frames,
                                tx,
                            ));
                            let ctx = ctx.clone();
                            tokio::spawn(async move {
                                output::follow(&ctx, &cell).await;
                                supervise_term(ctx, cell, key, pg, (None, Some(kpg)), rx).await;
                            });
                        }
                        Err(_) => {
                            kernel::step(&mut locked(&cell).k, Ev::Hangup);
                            let ctx = ctx.clone();
                            tokio::spawn(async move {
                                output::follow(&ctx, &cell).await;
                                supervise_adopted(ctx, cell, key, pg).await;
                            });
                        }
                    }
                }
                _ => {
                    let ctx = ctx.clone();
                    tokio::spawn(async move {
                        output::follow(&ctx, &cell).await;
                        supervise_adopted(ctx, cell, key, pg).await;
                    });
                }
            }
        } else if locked(&cell).spool_dir.is_some() {
            // Restored ended: nothing writes the log now. Its end is published if the row does not say it, and
            // then it is synced. The server answers meanwhile.
            let ctx = ctx.clone();
            tokio::spawn(async move {
                // A keeper that did not answer at the start: asked for as long as it takes, before the
                // end and the sync.
                finish_output(&ctx, &cell).await;
                if saved.is_none() {
                    output::finish(&ctx, &cell, false).await;
                }
                tell_end(&ctx, &cell, &key).await;
                settle(&ctx, &cell).await;
            });
        }
    }
    if !missed.is_empty() {
        tokio::spawn(async move {
            // What is still missed is logged.
            let _ = proc::signal_jobs_through(missed, Signal::SIGKILL).await;
        });
    }
    if !resumed.is_empty() {
        tokio::spawn(async move { stop_jobs(&resumed, RESUMED_GRACE).await });
    }
    // F5: a job cgroup of this ledger that no entry came back for belongs to a job nobody can find or
    // end: what runs in it is killed and it is removed, so nothing runs unseen.
    if ctx.jobs.ledger.enabled() {
        let n = ctx
            .cgroups
            .sweep_orphans(&fence::owner(ctx.opts.state_dir.as_deref()), &|m| {
                fence::of(m).is_some()
            });
        if n > 0 {
            crate::log_warn!("killed {n} job cgroup(s) the ledger did not name");
        }
    }
    // A spool no job in the table owns (its job ended, or was removed, before the restart, or whose
    // output the retention dropped after the ledger named it and before it was unlinked).
    if ctx.jobs.ledger.enabled() && !ctx.jobs.ledger.was_set_aside() {
        let keep: Vec<&Path> = adopted.iter().map(std::path::PathBuf::as_path).collect();
        Spool::retain(base, &keep);
    }
    ctx.jobs.bump_activity();
    // Inline, unlike every other life change: this is the start of the process, before the server
    // accepts anything, and the machine has at most one record to append — what recovery changed. A log a
    // crash left torn is not appended to at all: the load says so and this write folds it instead.
    ctx.jobs.save();
    fault::point_blocking(At::RecoverSaved, Who::Execd);
    // The recovered jobs took their shares one by one: the earlier ones may hold more than the level now.
    let all = ctx.clone();
    tokio::spawn(async move { tell_limits(&all).await });
    // A recovered ended job is a candidate for the retention at once: its deadline may be long past.
    ctx.jobs.wake_retention();
    Ok(())
}

fn saved_pgid(e: &Entry) -> i32 {
    e.state().pgid()
}

/// Whether recovery must look for a row's processes at all: only a row that can still have them.
///
/// A row saved as `ended` cannot: a job ends only when its group and every process carrying its mark
/// are gone, and no process can take the mark afterwards, so its `alive` is false by construction. And
/// `execd_jobs::recover` ignores it for that phase anyway (an ended state comes back `Restore`,
/// unchanged) — so recovery would scan `/proc` once per row, 4096 times for a full table, to be told
/// what the phase already says. Measured at 4096 rows: 63,000 `/proc` opens, 7.0 s of start on an
/// 86-process host, and it scales with the host's process count.
fn may_be_alive(phase: Saved) -> bool {
    phase != Saved::Ended || cfg!(feature = "mut_recover_scans_ended")
}

/// [`supervise`] for a job a previous execd started: not our child, so no status arrives. Wait for
/// its group to empty and end it with what the kernel was given: the shell's saved status, else
/// the lost one.
async fn supervise_adopted(ctx: Arc<Ctx>, cell: JobCell, key: Key, pg: proc::Pg) {
    let mark = locked(&cell).mark.clone();
    let mut exits = proc::Waiter::new(&ctx.hub, &mark);
    // The scan (or the cgroup) is the only answer here: a previous execd spawned this group, so its processes are
    // not this process's descendants and an empty child list says nothing about them.
    while !proc::job_gone(pg.id, &mark, false).await {
        // The shell ended and the group lives on: said as for a job of this execd's own.
        if let Some((code, signal)) = left_status(&cell) {
            let exited = {
                let mut j = locked(&cell);
                let exited = kernel::step(&mut j.k, Ev::ShellExit { code, signal }) == Act::Exited;
                if exited {
                    notify::change(&ctx, &cell, &key, &mut j);
                }
                exited
            };
            if exited {
                ctx.jobs.bump();
                ctx.save_jobs().await;
            }
        }
        let wake = exits.next().await;
        if proc::job_gone(pg.id, &mark, wake == proc::Wake::Tick).await {
            break;
        }
    }
    drop(exits);
    let oom_killed = fence::oom_killed(&mark);
    fence::release(&mark).await;
    finish_output(&ctx, &cell).await;
    output::finish(&ctx, &cell, false).await;
    if cfg!(feature = "mut_end_waits_for_output_sync") {
        let _ = sync_output(&ctx, &cell).await;
    }
    // Read after `finish_output` asked the keeper, which leaves the status before it answers.
    let left = left_status(&cell);
    {
        let mut j = locked(&cell);
        let row = match j.k.phase {
            kernel::Phase::Exited { code, signal, .. } => Some((code, signal)),
            _ => None,
        };
        let (code, signal) =
            kernel::adopted_status(row, left, false).unwrap_or((kernel::LOST_CODE, None));
        j.oom_killed = oom_killed;
        let act = kernel::step(
            &mut j.k,
            Ev::GroupEmpty {
                code,
                signal,
                now: epoch(),
            },
        );
        if let Act::Ended { notify, .. } = act {
            // Its output is the ended budget's from here.
            ctx.jobs.running.release(&j.mark);
            j.stamp_end();
            j.unsynced = ctx.jobs.ledger.enabled();
            if let Some(s) = &j.stdin {
                s.close();
            }
            if notify {
                notify::change(&ctx, &cell, &key, &mut j);
            }
        }
    }
    ctx.groups.remove(pg);
    ctx.jobs.bump();
    ctx.save_jobs().await;
    shrink(&ctx).await;
    settle(&ctx, &cell).await;
}

/// The job a stream attached to, while the table still holds that very job under `key`: a removed
/// job is gone to its streams, and a later job of the same id is not its successor.
fn bound(ctx: &Ctx, key: &Key, attached: &JobCell) -> Option<JobCell> {
    let found = ctx.jobs.get(key);
    let same = found.as_ref().is_some_and(|c| Arc::ptr_eq(c, attached));
    kernel::bound(found, same)
}

/// One open stream on a job, counted for [`Jobs::terminals`] while it lives.
struct Watching {
    ctx: Arc<Ctx>,
    cell: JobCell,
}

impl Watching {
    fn new(ctx: &Arc<Ctx>, cell: &JobCell) -> Self {
        let mut j = locked(cell);
        Self::open(ctx, cell, &mut j)
    }

    /// Register a stream on `cell`, whose lock the caller holds as `j`. The caller must hold it from
    /// the moment it *decides* to stream (`attach_plan`, the held `start`) to this call: the
    /// retention's attached-stream veto is only airtight if no sweep can see `streams == 0` between
    /// the decision to stream and the count. See `attach` in [`serve_op`].
    fn open(ctx: &Arc<Ctx>, cell: &JobCell, j: &mut Job) -> Self {
        j.streams += 1;
        ctx.jobs.bump_activity();
        Self {
            ctx: ctx.clone(),
            cell: cell.clone(),
        }
    }
}

impl Drop for Watching {
    fn drop(&mut self) {
        let mut j = locked(&self.cell);
        j.streams = j.streams.saturating_sub(1);
        // The last stream on an ended job the retention was holding back may have just closed:
        // look again. One permit, and nothing to look at for a job that is still running.
        let ended = j.k.ended();
        drop(j);
        self.ctx.jobs.bump_activity();
        if ended {
            self.ctx.jobs.wake_retention();
        }
    }
}

/// How a job stream opens: where it starts, whether it carries output, and the frame that says
/// which job it is (`started` on a held start, `attached` on an attach).
struct Opening {
    offset: u64,
    output: bool,
    first: Option<Value>,
}

/// Stream a job's output from `open.offset` to its end. `hold`: a held start, whose job dies with
/// the connection unless it was kept by then. How the stream ended.
async fn stream_job(
    ctx: Arc<Ctx>,
    key: Key,
    attached: JobCell,
    // The stream's registration, taken by the caller *before* anything could drop the job's output
    // (`Watching::open`): while this lives the job is attached (a host that lets idle machines sleep
    // asks), and the retention never touches it.
    watching: Watching,
    hold: bool,
    open: Opening,
    mut sink: Sink,
) -> StreamEnd {
    let _open = watching;
    // A job stream has no deadline of its own: it lives as long as the job or the connection.
    if let Ok(end) = follow(&ctx, &key, &attached, open, &mut sink).await {
        return end;
    }
    // The connection is gone before the job's end: a held job nobody kept dies with it. Not when it
    // went because execd is stopping and the kernel leaves this job's group alone (S3): the next
    // execd finds the unvouched held start in the ledger and ends it as any disconnect does.
    let stopping = ctx.restarting.load(Ordering::Acquire)
        && !ctx.groups.at_shutdown(Kind::Job, kernel::Stop::Hup).signal;
    if hold
        && !stopping
        && let Some(cell) = bound(&ctx, &key, &attached)
    {
        let job = {
            let mut j = locked(&cell);
            match kernel::step(&mut j.k, Ev::Disconnect { hold }) {
                Act::Kill { marked, .. } => Some((j.pg(), j.mark.clone(), marked)),
                _ => None,
            }
        };
        if let Some((g, m, marked)) = job {
            // The group, and with `marked` every process that carries the mark: a terminal's session
            // (T9). Without it the group alone.
            if marked {
                // What is missed is logged, and keeps the job running in the table.
                let _ = proc::signal_jobs_through(vec![(g, m)], Signal::SIGKILL).await;
            } else {
                proc::kill_group(g);
            }
            return StreamEnd::Disconnected { killed: true };
        }
    }
    StreamEnd::Disconnected { killed: false }
}

/// The most a stream reads of a job's output at once: what one hop off the runtime pays for.
const READ_AHEAD: usize = 8 * FRAME_MAX;

/// Whether `w` holds the byte at `at`.
fn covers(w: &output::Window, at: u64) -> bool {
    at >= w.from && at - w.from < w.data.len() as u64
}

/// The next output frame at `at`, out of `w`: at most [`FRAME_MAX`] bytes, and never across a stream
/// change (the stderr run at its start, or the stdout before the next stderr run). `None`: `w` does
/// not hold the byte.
fn cut_frame(w: &output::Window, at: u64) -> Option<(&'static str, &[u8])> {
    if !covers(w, at) {
        return None;
    }
    let rest = &w.data[usize::try_from(at - w.from).ok()?..];
    let mut n = rest.len().min(FRAME_MAX);
    let mut key = "stdout";
    if let Some(&(a, len)) = w.stderr.iter().find(|&&(a, len)| a + len > at) {
        let upto = if a <= at {
            key = "stderr";
            a + len - at
        } else {
            a - at
        };
        n = n.min(usize::try_from(upto).unwrap_or(usize::MAX));
    }
    Some((key, &rest[..n]))
}

/// The frames of a job stream, until its final frame (`Ok`) or the client leaves (`Err`).
async fn follow(
    ctx: &Arc<Ctx>,
    key: &Key,
    attached: &JobCell,
    open: Opening,
    sink: &mut Sink,
) -> Result<StreamEnd, Cut> {
    if let Some(first) = &open.first {
        sink.put(frame::json(first)).await?;
    }
    let output = open.output;
    let mut changed = ctx.jobs.changed.subscribe();
    let mut sent = open.offset;
    let mut shell_told = false;
    // Bytes read and not yet framed: a window on disk costs a thread, so one read serves up to
    // [`READ_AHEAD`] of them.
    let mut ahead = output::Window::default();
    let mut watched = None;
    // Where the last read stopped, so that the next one lists nothing.
    let mut place = None;
    loop {
        changed.mark_unchanged();
        enum Next {
            /// Bytes to read, up to this end, and the output's lock when `ahead` does not hold them. The lock
            /// is nowhere else, so no other step can wait for the client with it: a client that does not read
            /// would hold up the job's writer, and with it one of the few turns at the disk.
            Data(Option<(output::Guard, output::Upto)>),
            Frame(Bytes),
            End(i32, Option<i32>, u64, Option<bool>),
            /// Over, with its output not known yet.
            Unsettled,
            Wait,
            Missing,
        }
        // The output's lock, taken only when the kernel says there are bytes to send, and then the decision is
        // made again under it, where the cell's numbers are the log's.
        let next = {
            let mut held: Option<output::Guard> = None;
            loop {
                let want = match bound(ctx, key, attached) {
                    None => break Next::Missing,
                    Some(cell) => {
                        let j = locked(&cell);
                        let total = j.out_end;
                        // A status-only stream is never behind: it sends no bytes and no gap (M7).
                        let (at, frame) =
                            kernel::stream_next(output, &j.k, sent, j.out_base, total, shell_told);
                        match (frame, &held) {
                            (Follow::Data, None) if !covers(&ahead, at) => j.output.clone(),
                            (Follow::Data, _) => {
                                sent = at;
                                break Next::Data(held.map(|g| (g, output::Upto::of(&j))));
                            }
                            (Follow::Gap(n), _) => {
                                sent = j.out_base;
                                break Next::Frame(frame::json(&json!({ "gap": n })));
                            }
                            (Follow::ShellExit(c), _) => {
                                sent = at;
                                shell_told = true;
                                break Next::Frame(frame::json(&json!({ "shell_exit": c })));
                            }
                            // The end time is the one `info` and `list` report: one read of the kernel's phase.
                            (Follow::End(c, signal), _) => {
                                if j.unseen && output {
                                    break Next::Unsettled;
                                }
                                break Next::End(c, signal, j.k.ended_at(), j.oom_killed());
                            }
                            (Follow::Wait, _) => {
                                sent = at;
                                break Next::Wait;
                            }
                        }
                    }
                };
                // A batch stuck on the disk holds it: the client still hears from the stream.
                tokio::select! {
                    g = want.lock_owned() => held = Some(g),
                    r = sink.quiet() => {
                        r?;
                        sink.put(frame::heartbeat()).await?;
                    }
                }
            }
        };
        let next = match next {
            Next::Data(held) => {
                let mut gap = None;
                if let Some((out, upto)) = held {
                    let mut read =
                        std::pin::pin!(output::window(out, upto, sent, READ_AHEAD, place.take()));
                    // A read stuck on the disk: the client still hears from the stream.
                    let read = loop {
                        tokio::select! {
                            r = &mut read => break r,
                            r = sink.quiet() => {
                                r?;
                                sink.put(frame::heartbeat()).await?;
                            }
                        }
                    };
                    // A read the disk refused is not a gap: the bytes are still held, and a client that attaches
                    // again from where it is gets them.
                    let window = match read {
                        // No bytes and no gap below the end: said, never taken for either.
                        Some((Ok(w), at)) if !w.data.is_empty() || w.from > sent => {
                            place = at;
                            w
                        }
                        _ => {
                            let _ = sink
                                .put_final(frame::json(
                                    &json!({ "error": "cannot read the output" }),
                                ))
                                .await;
                            return Ok(StreamEnd::Finished);
                        }
                    };
                    // What was there is gone: exactly that much, and then what follows it.
                    gap = (window.from > sent).then(|| window.from - sent);
                    sent = sent.max(window.from);
                    ahead = window;
                }
                match (gap, cut_frame(&ahead, sent)) {
                    (Some(n), _) => Next::Frame(frame::json(&json!({ "gap": n }))),
                    (None, Some((key, piece))) => {
                        sent += piece.len() as u64;
                        Next::Frame(frame::output(key, piece))
                    }
                    (None, None) => Next::Wait,
                }
            }
            next => next,
        };
        match next {
            // Made a frame above.
            Next::Data(..) => {}
            Next::Frame(f) => sink.put(f).await?,
            Next::End(c, signal, ended, oom) => {
                // As a stream reports it: `signal` in place of `exit_code` for a death by signal, and
                // `ended`, the epoch second `info` and `list` give, once the job has one.
                let mut last = match signal {
                    Some(s) => json!({ "signal": s }),
                    None => json!({ "exit_code": c }),
                };
                if ended > 0 {
                    last["ended"] = json!(ended);
                }
                if let Some(oom) = oom {
                    last["oom_killed"] = json!(oom);
                }
                sink.put_final(frame::json(&last)).await?;
                return Ok(StreamEnd::Finished);
            }
            Next::Unsettled => {
                if let Some(cell) = bound(ctx, key, attached) {
                    output::catch_up(ctx, &cell).await;
                    if !locked(&cell).unseen {
                        continue;
                    }
                }
                let _ = sink
                    .put_final(frame::json(&json!({ "error": "cannot read the output" })))
                    .await;
                return Ok(StreamEnd::Finished);
            }
            Next::Missing => {
                let _ = sink
                    .put_final(frame::json(&json!({ "error": "the job is gone" })))
                    .await;
                return Ok(StreamEnd::Finished);
            }
            Next::Wait => {
                // From the first wait on: the job's follower looks at every write while this stream lasts.
                if watched.is_none() {
                    watched = bound(ctx, key, attached).and_then(|cell| output::watched(&cell));
                }
                tokio::select! {
                    _ = changed.changed() => {}
                    r = sink.quiet() => {
                        r?;
                        sink.put(frame::heartbeat()).await?;
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The REST routes' reads (`rest/jobs.rs`): what a handler needs to know of one job that the RPC's
// answers do not carry. Reads only; every change goes through [`serve`], the RPC's own entry.
// ---------------------------------------------------------------------------------------------

/// Whether the table holds the job `(scope, id)`.
pub(crate) fn rest_exists(ctx: &Ctx, scope: &str, id: &str) -> bool {
    ctx.jobs
        .get(&(scope.to_string(), id.to_string()))
        .is_some_and(|c| !locked(&c).removed)
}

/// The job's callback target as a row shows it: `{"url"}` (never the token) or `null`.
pub(crate) fn rest_notify(ctx: &Ctx, scope: &str, id: &str) -> Value {
    ctx.jobs
        .get(&(scope.to_string(), id.to_string()))
        .and_then(|c| locked(&c).notify.as_ref().map(|n| json!({ "url": n.url })))
        .unwrap_or(Value::Null)
}

/// One job's row as `GET /v1/jobs/{id}` shows it: the `list` row plus `notify`. `None`: no such job.
/// [`output::fresh`] for [`rest_row`].
pub(crate) async fn rest_fresh(ctx: &Arc<Ctx>, scope: &str, id: &str) {
    if let Some(cell) = ctx.jobs.get(&(scope.to_string(), id.to_string())) {
        output::fresh(ctx, [cell]).await;
    }
}

/// The row does not depend on the list's bound: a job the list leaves out has one.
pub(crate) fn rest_row(ctx: &Ctx, scope: &str, id: &str) -> Option<Value> {
    let cell = ctx.jobs.get(&(scope.to_string(), id.to_string()))?;
    let j = locked(&cell);
    row_with_notify(id, &j)
}

/// The row of a job whose lock the caller holds; `None` once it is removed.
fn row_with_notify(id: &str, j: &Job) -> Option<Value> {
    if j.removed {
        return None;
    }
    let mut row = serde_json::to_value(row_of(id, j)).ok()?;
    row["notify"] = j
        .notify
        .as_ref()
        .map_or(Value::Null, |n| json!({ "url": n.url }));
    Some(row)
}

#[cfg(test)]
mod spool_failure_tests {
    use super::spool_failure;

    /// A start whose spool cannot be made for want of disk answers `507` with a reason a client
    /// can act on; any other failure stays `500`. Red without the mapping (a bare `500`).
    #[test]
    fn a_full_disk_is_507_and_any_other_failure_is_500() {
        let full = std::io::Error::from_raw_os_error(28) /* ENOSPC */;
        assert_eq!(spool_failure(&full).status(), 507);
        assert!(spool_failure(&full).sentence().contains("disk is full"));
        let other = std::io::Error::from_raw_os_error(13) /* EACCES */;
        assert_eq!(spool_failure(&other).status(), 500);
    }
}

#[cfg(test)]
mod recovery_scan_tests {
    use super::*;

    /// Recovery asks `/proc` only for the rows that can still have processes. An `ended` row is what a
    /// full table is made of, and its answer is not just useless but already known: delete the
    /// exception and recovery spends one scan of every process per ended row.
    #[test]
    fn only_a_row_that_can_still_have_processes_is_asked_for_them() {
        for phase in [Saved::Spawning, Saved::Running, Saved::Exited] {
            assert!(may_be_alive(phase), "{phase:?} must be looked for");
        }
        assert!(!may_be_alive(Saved::Ended), "an ended row is never scanned");
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod retention_policy_tests {
    use super::*;

    fn job(phase: kernel::Phase) -> Job {
        let mut k = kernel::State::new(0, false, None);
        k.phase = phase;
        Job {
            mark: "m".into(),
            fence: None,
            sp: 1,
            label: String::new(),
            name: None,
            run: 0,
            last: false,
            retain: 1024,
            argv: Argv::default(),
            out_base: 0,
            out_end: 0,
            // A log that touches no file until something is pushed into it.
            output: Default::default(),
            spool_dir: None,
            k,
            born: 0,
            end_ns: 0,
            last_ns: 0,
            follow: None,
            unseen: false,
            end_lost: false,
            said: None,
            told: 0,
            telling: false,
            notify: None,
            notify_lost: false,
            notifier: Notifier::default(),
            stdin: None,
            streams: 0,
            idem: None,
            tombstoned: false,
            keeper: None,
            pipes_lost: false,
            unsynced: false,
            oom_killed: None,
            unvouched: false,
            intent: false,
        }
    }

    /// An ended job that still holds output: a few bytes in the unfinished chunk, which touches no
    /// file (a chunk is written only at 64 KiB).
    fn holding(at: u64) -> Job {
        let mut j = job(ended(at));
        j.push(b"out", false);
        j
    }

    fn ended(at: u64) -> kernel::Phase {
        kernel::Phase::Ended {
            pgid: 7,
            code: 0,
            signal: None,
            at,
            shell_told: false,
        }
    }

    fn pressure() -> Pressure {
        Pressure {
            over_bytes: true,
            over_count: true,
            over_last: false,
        }
    }

    fn every_knob(due: bool) -> Retention {
        Retention {
            output_ms: if due { 1 } else { 0 },
            bytes: if due { 1 } else { 0 },
            max: if due { 1 } else { 0 },
            entry_ms: if due { 1 } else { 0 },
        }
    }

    /// **Only an ended job is a candidate.** The policy reads the kernel's phase, and nothing about
    /// the group: a `Running` job whose group was just observed empty (which is enough for
    /// `removable`'s second step, and not enough for this) is kept, and its bytes stay readable when
    /// its leftovers arrive. Red if the policy ages a job from `started`, takes a `Running` or
    /// `Exited` job, or falls back to "its group looks empty".
    #[test]
    fn only_an_ended_job_is_a_candidate() {
        let ret = every_knob(true);
        let now = 10_000;
        for phase in [
            kernel::Phase::Spawning,
            kernel::Phase::Running { pgid: 7 },
            kernel::Phase::Exited {
                pgid: 7,
                code: 0,
                signal: None,
            },
        ] {
            let j = job(phase.clone());
            assert_eq!(
                decide(&j, now, &ret, pressure()),
                Step::Keep(Why::Running),
                "{phase:?} is a candidate"
            );
        }
        // The same job, ended, is a candidate: the phase is the only difference (and the deadline
        // has passed: `ended` is at 0, `now` is 10,000).
        assert_eq!(
            decide(&job(ended(0)), now, &ret, pressure()),
            Step::Reap(Why::EntryTtl)
        );
    }

    /// **The vetoes, one each.** An open stream, an owed callback, a keyed job, and a job nothing is
    /// due for: every one of them is kept even with both ceilings over and every deadline past.
    #[test]
    fn each_veto_keeps_a_job_that_is_due() {
        let ret = every_knob(true);
        // An attached stream: the output is the only copy of the last bytes, and a take ends the
        // stream early (J9).
        let mut attached = job(ended(0));
        attached.streams = 1;
        assert_eq!(
            decide(&attached, 10_000, &ret, pressure()),
            Step::Keep(Why::Attached)
        );
        // An owed callback: a take abandons the count and the fleet never learns the end.
        let mut owing = job(ended(0));
        owing.notifier = Notifier::owing();
        assert_eq!(
            decide(&owing, 10_000, &ret, pressure()),
            Step::Keep(Why::OwedCallback)
        );
        // A keyed job: its key's record leaves with it (K8), so a retried start would run the
        // command a second time. It keeps its entry (`Why::Keyed`), and its output goes like anyone
        // else's.
        let mut keyed = job(ended(0));
        keyed.idem = Some(Idem {
            key: "k".into(),
            digest: "d".into(),
        });
        assert_eq!(
            decide(&keyed, 10_000, &ret, pressure()),
            Step::Keep(Why::Keyed)
        );
        // ...and while it still holds output, the output goes and the entry stays.
        keyed.push(b"out", false);
        assert_eq!(
            decide(&keyed, 10_000, &ret, pressure()),
            Step::Tombstone(Why::OutputTtl)
        );
        // Nothing due: no deadline has passed and neither ceiling is over.
        assert_eq!(
            decide(
                &job(ended(9_999)),
                10_000,
                &every_knob(false),
                Pressure::default()
            ),
            Step::Keep(Why::WithinDeadline)
        );
        // Every knob at its off value is exactly today: nothing is ever due, whatever the age.
        assert_eq!(
            decide(
                &holding(0),
                u64::MAX,
                &every_knob(false),
                Pressure::default()
            ),
            Step::Keep(Why::WithinDeadline)
        );
    }

    /// **The tiers.** Tier 1 drops the output and keeps the entry; tier 2 takes the entry; the byte
    /// budget only ever tombstones (a take needs a count ceiling or a clock, so byte pressure alone
    /// never answers a client `404`); and an entry deadline never lets output outlive it.
    #[test]
    fn the_tiers_are_output_first_and_entry_only_on_a_ceiling_or_a_clock() {
        let now = 10_000;
        // `Phase::Ended.at` is epoch seconds: 1,000 s here.
        let output_only = Retention {
            output_ms: 1_000_000,
            ..every_knob(false)
        };
        // Due by time: the output goes, the entry stays.
        assert_eq!(
            decide(&holding(1), now, &output_only, Pressure::default()),
            Step::Tombstone(Why::OutputTtl)
        );
        // Not yet due.
        assert_eq!(
            decide(&holding(9_500), now, &output_only, Pressure::default()),
            Step::Keep(Why::WithinDeadline)
        );
        // Over the byte budget, no clock: the output goes, oldest first (the caller's order), and
        // the entry is never taken for it.
        let bytes_only = Retention {
            bytes: 1,
            ..every_knob(false)
        };
        assert_eq!(
            decide(
                &holding(9_999),
                now,
                &bytes_only,
                Pressure {
                    over_bytes: true,
                    over_count: false,
                    ..Pressure::default()
                }
            ),
            Step::Tombstone(Why::Bytes)
        );
        // Over the count ceiling, no clock: the entry goes (the oldest is the caller's first).
        let max_only = Retention {
            max: 1,
            ..every_knob(false)
        };
        assert_eq!(
            decide(
                &job(ended(9_999)),
                now,
                &max_only,
                Pressure {
                    over_bytes: false,
                    over_count: true,
                    ..Pressure::default()
                }
            ),
            Step::Reap(Why::Count)
        );
        // An entry deadline reaps, and it also takes the output's deadline with it: whatever the
        // numbers say, output never outlives the entry.
        let entry_first = Retention {
            output_ms: 1_000_000,
            entry_ms: 1_000,
            ..every_knob(false)
        };
        assert_eq!(
            decide(&job(ended(1)), now, &entry_first, Pressure::default()),
            Step::Reap(Why::EntryTtl)
        );
    }

    /// L10: a last run is kept past every deadline, but the last runs of all names hold at most
    /// `LAST_RUNS_BYTES_MAX` between them: past it the oldest last run's output goes, whatever the
    /// ended-jobs budget (off here). An ordinary job is not the last-run budget's to take.
    #[test]
    fn the_last_runs_of_names_keep_to_a_budget() {
        let now = 10_000;
        let off = every_knob(false);
        let over = Pressure {
            over_last: true,
            ..Pressure::default()
        };
        let mut last = holding(1);
        last.name = Some("svc".into());
        last.run = 1;
        last.last = true;
        assert_eq!(
            decide(&last, now, &off, Pressure::default()),
            Step::Keep(Why::WithinDeadline)
        );
        assert_eq!(
            decide(&last, now, &off, over),
            Step::Tombstone(Why::LastBytes)
        );
        let mut older = holding(1);
        older.name = Some("svc".into());
        older.run = 1;
        assert_eq!(
            decide(&older, now, &off, over),
            Step::Keep(Why::WithinDeadline)
        );
        assert_eq!(
            decide(&holding(1), now, &off, over),
            Step::Keep(Why::WithinDeadline)
        );
    }

    /// The name index follows the table: `insert` adds a named job, `take` removes it, and an empty
    /// name leaves nothing behind.
    #[test]
    fn the_name_index_follows_the_table() {
        let mut map = Map::default();
        let mut cells = Vec::new();
        for (i, name) in ["a", "a", "b"].into_iter().enumerate() {
            let mut j = job(ended(1));
            j.name = Some(name.into());
            j.run = i as u64 + 1;
            let cell: JobCell = Arc::new(Mutex::new(j));
            map.insert(("s".into(), format!("j{i}")), cell.clone());
            cells.push((("s".to_string(), format!("j{i}")), cell));
        }
        assert_eq!(map.runs("s", "a").len(), 2);
        assert_eq!(name_state(&map, "s", "a"), (false, 2));
        assert_eq!(name_state(&map, "t", "a"), (false, 0));
        map.take(&cells[1..2]);
        // A take never lowers the mark: the next run of "a" is 3, not 2.
        assert_eq!(name_state(&map, "s", "a"), (false, 2));
        map.take(&cells[0..1]);
        map.take(&cells[2..3]);
        assert!(map.names.is_empty() && map.named.is_empty());
        assert_eq!(name_state(&map, "s", "a"), (false, 2));
        assert_eq!(name_state(&map, "s", "b"), (false, 3));
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod answer_tests {
    use base64::Engine as _;

    use super::*;

    fn old_state_of(j: &Job) -> (&'static str, Value) {
        let (state, code) = j.k.named();
        (state.as_str(), code.map_or(Value::Null, |c| json!(c)))
    }

    fn old_put_signal(j: &Job, obj: &mut Value) {
        if let Some(sig) = j.k.signal() {
            obj["signal"] = json!(sig);
        }
    }

    fn old_put_pty(j: &Job, obj: &mut Value) {
        match j.k.term {
            Term::No => {}
            Term::Open { size, .. } => {
                obj["pty"] = json!({ "cols": size.cols, "rows": size.rows, "open": true });
            }
            Term::Gone { size } => {
                obj["pty"] = json!({ "cols": size.cols, "rows": size.rows, "open": false });
            }
        }
    }

    fn old_row(id: &str, j: &Job) -> Value {
        let (state, code) = old_state_of(j);
        let mut entry = json!({
            "id": id,
            "mark": j.mark,
            "fenced": j.fence.is_some(),
            "command": j.argv.command,
            "args": j.argv.args,
            "outputStart": j.out_base,
            "outputEnd": j.out_end,
            "state": state,
            "code": code,
            "kept": j.k.kept(),
            "num": j.k.num(),
            "kind": j.k.kind(),
            "seen": j.k.seen,
            "started": j.k.started,
            "ended": j.k.ended_at(),
            "label": j.label,
        });
        old_put_signal(j, &mut entry);
        old_put_pty(j, &mut entry);
        entry
    }

    fn old_read(j: &Job, offset: u64, max: usize) -> Value {
        let (state, code) = old_state_of(j);
        let output::Window {
            from,
            data,
            stderr: ranges,
            ..
        } = j.window(offset, max);
        let mut body = json!({
            "state": state,
            "code": code,
            "offset": from,
            "end": j.out_end,
            "data": base64::engine::general_purpose::STANDARD.encode(&data),
        });
        if !ranges.is_empty() {
            body["stderr_ranges"] = ranges.iter().map(|&(a, n)| json!([a, n])).collect();
        }
        old_put_signal(j, &mut body);
        old_put_pty(j, &mut body);
        body
    }

    /// The old builder for a `read` of a job the table does not hold.
    fn old_gone() -> Value {
        json!({ "state": "gone", "offset": 0, "end": 0, "data": "" })
    }

    /// A job with the fields every case shares; each case below changes what its shape is about.
    fn job() -> Job {
        let mut k = kernel::State::new(1_700_000_000, false, None);
        k.phase = kernel::Phase::Running { pgid: 4242 };
        Job {
            mark: "0123456789abcdef".into(),
            fence: None,
            sp: 1,
            label: "migration".into(),
            name: None,
            run: 0,
            last: false,
            retain: 1024,
            argv: Argv {
                command: "bash".into(),
                args: vec!["-lc".into(), "cargo test --workspace".into()],
            },
            out_base: 0,
            out_end: 0,
            // A log that touches no file until a chunk is full.
            output: Default::default(),
            spool_dir: None,
            k,
            born: 0,
            end_ns: 0,
            last_ns: 0,
            follow: None,
            unseen: false,
            end_lost: false,
            said: None,
            told: 0,
            telling: false,
            notify: None,
            notify_lost: false,
            notifier: Notifier::default(),
            stdin: None,
            streams: 0,
            idem: None,
            tombstoned: false,
            keeper: None,
            pipes_lost: false,
            unsynced: false,
            oom_killed: None,
            unvouched: false,
            intent: false,
        }
    }

    /// Every shape either op answers: each phase, a terminal open and hung up, signalled and plain
    /// exits, output the retention dropped, a held start, a keyed job, empty argv, and strings
    /// carrying every byte that needs escaping.
    fn fixtures() -> Vec<(&'static str, Job)> {
        let ended = |code: i32, signal: Option<i32>, at: u64| kernel::Phase::Ended {
            pgid: 4242,
            code,
            signal,
            at,
            shell_told: true,
        };
        let mut out: Vec<(&'static str, Job)> = Vec::new();

        let mut j = job();
        j.push(b"hello\n", false);
        j.k.seen = 6;
        out.push(("running with output read", j));

        let mut j = job();
        j.k.term = Term::Open {
            size: kernel::Size { cols: 80, rows: 24 },
            applied: true,
        };
        out.push(("running, terminal open", j));

        let mut j = job();
        j.k.phase = kernel::Phase::Spawning;
        out.push(("spawning", j));

        let mut j = job();
        j.k.phase = kernel::Phase::Exited {
            pgid: 4242,
            code: 0,
            signal: None,
        };
        out.push(("exited, code only", j));

        let mut j = job();
        j.k.phase = kernel::Phase::Exited {
            pgid: 4242,
            code: 137,
            signal: Some(9),
        };
        out.push(("exited by a signal", j));

        let mut j = job();
        j.k.phase = ended(0, None, 1_700_000_100);
        j.push(b"out:", false);
        j.push(b"err", true);
        j.push(b"\n", false);
        out.push(("ended, both streams", j));

        let mut j = job();
        j.k.phase = ended(3, None, 1_700_000_200);
        j.push(b"dropped\n", false);
        j.out_base = j.out_end;
        j.out_base = j.out_end;
        j.tombstoned = true;
        out.push(("tombstoned output", j));

        let mut j = job();
        j.k.phase = ended(139, Some(11), 1_700_000_300);
        j.k.term = Term::Gone {
            size: kernel::Size {
                cols: 132,
                rows: 43,
            },
        };
        out.push(("ended by SIGSEGV, terminal hung up", j));

        let mut j = job();
        j.k.claim = kernel::Claim::Held;
        out.push(("held start", j));

        let mut j = job();
        j.k.claim = kernel::Claim::Kept {
            num: Some(7),
            kind: None,
        };
        out.push(("kept with a number, no kind", j));

        let mut j = job();
        j.label = String::new();
        j.argv = Argv::default();
        j.k.term = Term::Open {
            size: kernel::Size {
                cols: 1,
                rows: 1024,
            },
            applied: false,
        };
        out.push(("empty argv and label, a 1x1024 terminal", j));

        let mut j = job();
        j.label = "quote \" backslash \\ nl \n tab \t nul \u{0} del \u{7f} emoji 🐹 end".into();
        j.argv = Argv {
            command: "sh".into(),
            args: vec![
                "-c".into(),
                "echo \"hi\" && printf '\\n'".into(),
                String::new(),
            ],
        };
        j.mark = "\u{1f}-\"x\"".into();
        out.push(("strings that must escape", j));
        out
    }

    /// Every row shape, byte for byte — the id included, which is escaped like every other string.
    #[test]
    fn a_rows_bytes_are_the_ones_the_value_wrote() {
        for (what, j) in fixtures() {
            for id in ["job_01J8Z9K3", "job\"0/\u{7f}\u{1}"] {
                let mut buf = Vec::new();
                serde_json::to_writer(&mut buf, &row_of(id, &j)).unwrap();
                assert_eq!(
                    String::from_utf8(buf).unwrap(),
                    old_row(id, &j).to_string(),
                    "{what}, id {id:?}"
                );
            }
        }
    }

    /// The whole `list` answer: every row in the table's order, the rows the bound dropped left out,
    /// and the count last and only when rows were left out.
    #[test]
    fn a_list_answer_is_the_bytes_the_value_wrote() {
        for more in [0usize, 3, 4096] {
            for every in [0usize, 1, 3] {
                let cells: Vec<(Key, JobCell)> = fixtures()
                    .into_iter()
                    .enumerate()
                    .map(|(i, (_, j))| {
                        (
                            (String::new(), format!("job_{i:02}")),
                            Arc::new(Mutex::new(j)),
                        )
                    })
                    .collect();
                let dropped: Vec<bool> = (0..cells.len())
                    .map(|i| every > 0 && i % every == 0)
                    .collect();
                let old = {
                    let rows: Vec<Value> = cells
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| !dropped[*i])
                        .map(|(_, ((_, id), c))| old_row(id, &locked(c)))
                        .collect();
                    let mut body = json!({ "jobs": rows });
                    if more > 0 {
                        body["more"] = json!(more);
                    }
                    body.to_string()
                };
                let new = answer::list(&cells, &dropped, more).unwrap();
                assert_eq!(
                    String::from_utf8(new.to_vec()).unwrap(),
                    old,
                    "more = {more}, every {every}th row dropped"
                );
            }
        }
        let empty = answer::list(&[], &[], 0).unwrap();
        assert_eq!(String::from_utf8(empty.to_vec()).unwrap(), r#"{"jobs":[]}"#);
    }

    /// Every `read` window shape: from the start, from the middle, at the end, past it, and with a
    /// window that names stderr bytes and one that must not.
    #[test]
    fn a_read_answer_is_the_bytes_the_value_wrote() {
        for (what, j) in fixtures() {
            let windows = [
                (0u64, 1 << 20),
                (0, 1),
                (2, 5),
                (3, 7),
                (u64::MAX, 64),
                (j.out_end, 16),
            ];
            for (offset, max) in windows {
                let new = read_answer(status_of(&j), j.window(offset, max)).unwrap();
                assert_eq!(
                    String::from_utf8(new.to_vec()).unwrap(),
                    old_read(&j, offset, max).to_string(),
                    "{what} at {offset}+{max}"
                );
            }
        }
    }

    /// A `read` of a job the table does not hold.
    #[test]
    fn the_gone_answer_is_the_bytes_the_value_wrote() {
        assert_eq!(answer::GONE, old_gone().to_string().as_bytes());
    }
}
