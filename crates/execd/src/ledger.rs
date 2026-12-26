//! The jobs ledger: the one typed value execd keeps across a restart of its own process.
//!
//! A job's processes run on when execd is killed, crashes or is restarted; what dies is the table
//! that knew them. With [`crate::Options::state_dir`] set, the table's jobs are kept in two files, and
//! a restarted execd reads them back and asks [`crate::job_kernel::recover`] what each job becomes
//! (`jobs::recover`).
//!
//! **A file of the table, and a log of the changes since it.** `execd-jobs.json` is the table as one
//! file: `{"version":3,"table":N,"jobs":[...]}`, written aside and renamed, so a reader sees the old file or the
//! new one, never half of one. `execd-jobs.log` is what has happened to it since: one framed record per
//! change of a job's life, each the job's whole row (or the fact that its row is gone), a length and a
//! checksum in front of it so a record cut short by a crash is dropped instead of believed. A life
//! change appends its record; nothing rewrites the table. The log is folded back into a new
//! `execd-jobs.json` when it outgrows [`LOG_MIN`] or the size of the table it sits on, and its own
//! header names the file it was written against by number, length and checksum, so a log of a compaction
//! that did not finish is dropped rather than applied over a file it does not describe.
//!
//! Why: the file used to be replaced whole on **every** change of a job's life, 1.16 MB written per
//! start→end→remove cycle at 1024 ended entries and 4.6 MB at the 4096 ceiling — 26/46/134 ms a cycle,
//! serialized, on a table that only grows. An append is one 350-byte record (`reports/CAPY-9.md`).
//!
//! Only what a restart cannot learn from the OS is kept: the job's address, its label, its mark (how
//! its processes are found again, wherever they went), the kernel's [`State`] (phase, claim, what
//! the model has seen) and, once it has them, the shell's status and the end's. Its output is not in it: the entry names the job's spool directory
//! (`Entry::spool`), where the job's log is,
//! and a restarted execd rebuilds the log from there.
//!
//! **The mark of a name's runs.** A removed job's row is gone from both files, but its run is not forgotten: the
//! table also keeps, for every `(scope, name)` that ever had a saved row, the greatest run it ever had (its
//! high-water mark, `execd_jobs::logs::mark_raise`), and it only rises. [`FILE`] holds it (`marks`); a record of
//! [`LOG`] carries a run in its row, so replaying one raises it. It outlives the rows, a retention sweep, a
//! restart and the server's stop, so a name's next run is never
//! one that was issued.
//!
//! **Who writes.** A thread of the ledger's own, started with the server ([`Ledger::queue`]): a write needs no
//! thread to be made and never runs on one that serves requests. It is not the sync thread below, so a hung
//! `fsync` holds no append.
//!
//! **What a machine crash can lose.** A change is in the page cache when [`Ledger::save`] returns, and a thread of the
//! ledger's own `fsync`s it at once: the log's bytes, and the directory when a name in it is new. No answer waits for it
//! and it holds no lock. One sync runs and at most one more is asked for, however many changes land meanwhile, so a
//! change is durable within two syncs of its append. A sync that fails is logged at error, counted
//! ([`Ledger::failures`]) and answered by rewriting the whole table at the next change (Linux may drop the pages a failed
//! `fsync` could not write, so syncing the same file again proves nothing). A keyed start's claim ([`Ledger::claim`]) is
//! synced before it answers. A job's output is synced before its end is recorded (`jobs::settle`).
//!
//! The files are `0600` in a `0700` directory. A file that does not parse is never trusted: it and its log are
//! set aside under another name ([`ASIDE`]), the start begins with no jobs and deletes no output. So is a log whose records stop making sense, from there on. A file or a log that names a
//! version this execd does not know stops the start: another execd wrote it, and read as empty every
//! job it names would be lost and its output deleted. A change of either format changes its version.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;

use serde::{Deserialize, Serialize};

use crate::durable;
use crate::fault::{self, At, Who};
use crate::job_kernel::persist::{self, Synced, Write};
use crate::job_kernel::{Claim, Persist, Phase, Size, State, Term};

/// The table, whole: the write every life change made before this crate appended, and still the form a
/// fold, a retention sweep and a keyed start's claim leave behind. Its shape is the whole table because
/// that is what a full write wants to be and what [`LOG`]'s header names by number, length and checksum — no
/// other execd reads it, since a sandbox gets the binary it was built for.
const FILE: &str = "execd-jobs.json";
/// The changes since [`FILE`], one framed record each.
const LOG: &str = "execd-jobs.log";
/// What a table that does not parse, and its log, are renamed with.
const ASIDE: &str = ".unreadable";
pub(crate) const VERSION: u32 = 3;
/// [`LOG`]'s own format: its header and its framing.
const LOG_VERSION: u32 = 2;
/// The most a record may claim to be. A row of a full table is ~350 bytes and the longest argv is
/// bounded; a longer length is a corrupt one, and the record is not read.
const RECORD_MAX: u64 = 1 << 20;
/// The log is folded into a new [`FILE`] once the bytes appended to it pass this much — or the size the
/// table itself takes as a file, if that is more. So the two files together hold at most two tables, and
/// a small table never rewrites itself on every change. At the 4096-entry ceiling (1.5 MB) a fold is one
/// write every ~3800 life changes: 4 cases in 10 000 of what the whole-file write cost per change.
const LOG_MIN: u64 = 64 * 1024;

/// One saved job.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Entry {
    pub scope: String,
    pub id: String,
    pub label: String,
    /// The job's `name` and which run of it this is (ADR 0005): a restart puts them back, so a name is still
    /// held by its running job and the next start of it is the next run. Absent for an unnamed job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub run: u64,
    /// The bytes of output the job's log keeps when it is not the server's retention; 0 is the server's.
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub retain: usize,
    /// What the job runs, for `list`. Never its environment.
    #[serde(default)]
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    pub mark: String,
    pub phase: Saved,
    pub pgid: i32,
    /// The shell's exit code, once it has one (`exited`, `ended`; `running` for [`Entry::unended`]).
    pub code: Option<i32>,
    pub signal: Option<i32>,
    /// When it ended (`ended`).
    pub at: Option<u64>,
    /// The shell's exit was reported before the end (`ended`).
    pub told: Option<bool>,
    /// `None`: a held start nobody kept.
    pub kept: Option<Kept>,
    pub seen: u64,
    pub started: u64,
    /// The run's birth and end stamps, unix ns (`jobs::Job`): its place in the log. 0: not stamped.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub born: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub end_ns: u64,
    /// The directory of the job's output (`spool.rs`), which holds its log. A restarted execd, and whoever
    /// clears stale directories at its start, keep what
    /// this names. `None` for a job with no spool.
    #[serde(default)]
    pub spool: Option<String>,
    /// The offset every byte of the job's output ends at, when the retention dropped the output and
    /// kept the entry (a tombstone, `jobs::sweep`): nothing is held, and a restart rebuilds the log
    /// at this offset so a client's reads never go backwards. `None`: the output is the spool's, if
    /// any. Serde-default, so a file whose writer did not know it still parses, and absent when `None`,
    /// so a row without one costs no bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub out: Option<u64>,
    /// The keeper of the job's pipes: its socket's name in the spool base. Absent for a job whose stdout
    /// is its spool file (a terminal, or one an execd without pipes started).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipes: Option<String>,
    /// A terminal's: its size, its keeper's pid and whether it was open. The keeper's socket is in the spool.
    #[serde(default)]
    pub term: Option<SavedTerm>,
    /// The start's idempotency key and the digest of the spec it started with (`jobs::spec_digest`): the
    /// job's record in the key ledger. Never the spec itself, which can hold secrets in its env. A restarted
    /// execd puts it back (K6), so a start retried across the restart replays the job. `None`: an unkeyed start.
    #[serde(default)]
    pub idem: Option<Idem>,
    /// Whether the job ran out of memory (`jobs::Job`), once it ended; absent where that is not known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oom_killed: Option<bool>,
    /// The path of the job's cgroup, when it has one: a restart adopts it (and an execd whose ledger
    /// does not name a job cgroup kills what runs in it). Absent for an unfenced job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<String>,
    /// The boot of the machine that saved this row ([`boot_id`]). A restart on another boot ends a row that was
    /// running (R3b): its processes did not outlive the boot. Absent (a row of a writer that did not know it) or
    /// unreadable is never the same boot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot: Option<String>,
    /// The job wants a callback (`execd_jobs::notify_record`). Never its target: the URL and the
    /// token are written nowhere, so a restart can only say the target is gone.
    #[serde(default, skip_serializing_if = "is_false")]
    pub notify: bool,
    /// Where an ended job's output ends, what was lost of it included: its log says where it has got to, and
    /// past that is a gap. Saved once it is final, by a row that does not yet say ended too: an end once told
    /// never moves. `None`: not final, and the log and its keeper say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<u64>,
    /// A stop of it was accepted (`State::stop_owed`): a restart that finds its group alive carries it out.
    #[serde(default, skip_serializing_if = "is_false")]
    pub stop: bool,
    /// A stop of execd killed every group before this row was written (S6): a restart adopts nothing of it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub halted: bool,
}

/// The kernel's id of this boot (`/proc/sys/kernel/random/boot_id`), read once; `EXECD_BOOT_ID` stands in for
/// it where a test needs another boot. `None` when it cannot be read (logged at ERROR): no row is then of this boot.
pub(crate) fn boot_id() -> Option<&'static str> {
    static ID: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    ID.get_or_init(|| {
        if let Ok(id) = std::env::var("EXECD_BOOT_ID") {
            return Some(id);
        }
        match fs::read_to_string("/proc/sys/kernel/random/boot_id") {
            Ok(id) => Some(id.trim().to_string()),
            Err(e) => {
                crate::log_error!(
                    "boot id unreadable: saved running jobs end at the next start: {e}"
                );
                None
            }
        }
    })
    .as_deref()
}

fn is_false(b: &bool) -> bool {
    !*b
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

fn is_zero_usize(n: &usize) -> bool {
    *n == 0
}

/// What a restart needs of a terminal: the keeper to ask (its pid is what `SO_PEERCRED` must say) and
/// the size the job had.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SavedTerm {
    pub cols: u16,
    pub rows: u16,
    pub keeper_pid: i32,
    pub open: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Idem {
    pub key: String,
    pub digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Kept {
    pub num: Option<u64>,
    pub kind: Option<String>,
}

/// How far the job's life had gone: the kernel's [`Phase`] past its spawn (a job with no group is never saved). The fields a
/// phase carries are flat on the entry, present as far as the phase has them: this is a record of the kernel's value, not a
/// second state machine; every decision about it is `job_kernel`'s.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Saved {
    /// A start's intent, written before its spawn (`pgid` is 0): a keyed one's claim (`idem` is set), or an
    /// unfenced start's (F6).
    Spawning,
    Running,
    Exited,
    Ended,
}

#[derive(Serialize)]
struct FileRef<'a> {
    version: u32,
    /// Which table this is: every whole write takes the next number ([`persist::next_table`]), so no two are
    /// the same bytes, whatever their rows.
    table: u64,
    jobs: &'a [Entry],
    marks: Vec<MarkRow<'a>>,
}

#[derive(Deserialize)]
struct File {
    version: u32,
    table: u64,
    jobs: Vec<Entry>,
    /// Serde-default: a file written before the marks existed has none, and its rows' runs are the marks.
    #[serde(default)]
    marks: Vec<MarkRowOwned>,
}

/// The one member every version of [`FILE`] and of [`LOG`]'s header has.
#[derive(Deserialize)]
struct Versioned {
    version: u32,
}

/// An error where `bytes` name a version that is not `known` ([`Ledger::load`]).
fn known_version(path: &Path, bytes: &[u8], known: u32) -> std::io::Result<()> {
    match serde_json::from_slice::<Versioned>(bytes) {
        Ok(v) if v.version != known => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "the jobs ledger {} is version {}, and this execd reads version {known}",
                path.display(),
                v.version
            ),
        )),
        _ => Ok(()),
    }
}

/// One name's high-water mark in [`FILE`].
#[derive(Serialize)]
struct MarkRow<'a> {
    scope: &'a str,
    name: &'a str,
    run: u64,
}

#[derive(Deserialize)]
struct MarkRowOwned {
    scope: String,
    name: String,
    run: u64,
}

/// The greatest run ever saved for each `(scope, name)`: scope, then name. Only ever raised.
#[derive(Default)]
struct Marks(HashMap<String, HashMap<String, u64>>);

impl Marks {
    /// The saved row of a named job exists: its name's mark is no less than its run (`logs::mark_raise`).
    fn raise(&mut self, scope: &str, name: &str, run: u64) {
        if let Some(m) = self.0.get_mut(scope).and_then(|n| n.get_mut(name)) {
            *m = crate::job_kernel::logs::mark_raise(*m, run);
            return;
        }
        self.0
            .entry(scope.to_string())
            .or_default()
            .insert(name.to_string(), run);
    }

    fn get(&self, scope: &str, name: &str) -> u64 {
        self.0
            .get(scope)
            .and_then(|n| n.get(name))
            .copied()
            .unwrap_or(0)
    }

    fn rows(&self) -> Vec<MarkRow<'_>> {
        let mut v: Vec<_> = self
            .0
            .iter()
            .flat_map(|(scope, names)| {
                names
                    .iter()
                    .map(|(name, &run)| MarkRow { scope, name, run })
            })
            .collect();
        v.sort_by(|a, b| (a.scope, a.name).cmp(&(b.scope, b.name)));
        v
    }

    fn note(&mut self, rows: &[Entry]) {
        for e in rows {
            if let Some(n) = &e.name {
                self.raise(&e.scope, n, e.run);
            }
        }
    }
}

/// One change of a job's life, as [`LOG`] records it: the job's row as it now is, or the fact that the
/// table no longer has it.
#[allow(clippy::large_enum_variant)] // one row, built to be written and dropped: a box would allocate for nothing
#[derive(Serialize, Deserialize)]
enum Record {
    Put(Entry),
    Del { scope: String, id: String },
}

/// [`LOG`]'s header: which [`FILE`] its records belong to, by the table's number, length and checksum
/// ([`persist::log_names`]), so a log written against a table that is no longer there — a fold that renamed
/// its file and crashed before its log — is a log of nothing, and is dropped. The number is what tells two
/// tables of the same rows apart: all jobs added and then removed is the table that was there before them.
#[derive(Serialize, Deserialize)]
struct Head {
    version: u32,
    table: u64,
    len: u64,
    crc: u32,
}

impl Entry {
    /// What to save of a job, or `None` for one not worth saving: no group yet, or removed.
    #[allow(clippy::too_many_arguments)] // one saved row, each field from a different owner
    pub fn of(
        (scope, id): (&str, &str),
        label: &str,
        named: Option<(&str, u64)>,
        retain: usize,
        argv: &crate::jobs::Argv,
        mark: &str,
        fence: Option<&str>,
        k: &State,
        spool: Option<&Path>,
        // Where the job's output ends, when its output was dropped and only its entry kept
        // (a tombstone): a restart answers from there.
        out: Option<u64>,
        keeper_pid: Option<i32>,
        idem: Option<&Idem>,
        // An unfenced, unkeyed start wrote its intent (F6): saved while it has no group, as a keyed claim is.
        intent: bool,
        pipes: Option<&str>,
        // A restart already dropped the job's notify target, and no `keep` has given another.
        notify_lost: bool,
        end: Option<u64>,
    ) -> Option<Self> {
        if k.removed {
            return None;
        }
        let (phase, pgid, code, signal, at, told) = match k.phase {
            // A keyed start's intent is saved before the spawn, so a crash before the group's save leaves a claim a
            // restart can answer (K9); an unfenced one's too, so its process can be found (K11). Any other start
            // with no group is not saved (R4).
            Phase::Spawning if idem.is_some() || intent => {
                (Saved::Spawning, 0, None, None, None, None)
            }
            Phase::Spawning => return None,
            Phase::Running { pgid } => (Saved::Running, pgid, None, None, None, None),
            Phase::Exited { pgid, code, signal } => {
                (Saved::Exited, pgid, Some(code), signal, None, None)
            }
            // A withheld end is saved as the end it is.
            Phase::Ended {
                pgid,
                code,
                signal,
                at,
                shell_told,
            }
            | Phase::Draining {
                pgid,
                code,
                signal,
                at,
                shell_told,
            } => (
                Saved::Ended,
                pgid,
                Some(code),
                signal,
                Some(at),
                Some(shell_told),
            ),
        };
        let kept = match &k.claim {
            Claim::Held => None,
            Claim::Kept { num, kind } => Some(Kept {
                num: *num,
                kind: kind.clone(),
            }),
        };
        Some(Self {
            scope: scope.to_string(),
            id: id.to_string(),
            label: label.to_string(),
            name: named.map(|(n, _)| n.to_string()),
            run: named.map_or(0, |(_, r)| r),
            retain,
            command: argv.command.clone(),
            args: argv.args.clone(),
            mark: mark.to_string(),
            pipes: pipes.map(str::to_string),
            fence: fence.map(str::to_string),
            phase,
            pgid,
            code,
            signal,
            at,
            told,
            kept,
            seen: k.seen,
            stop: k.stop_owed,
            halted: false,
            started: k.started,
            born: 0,
            end_ns: 0,
            oom_killed: None,
            spool: spool.map(|p| p.to_string_lossy().into_owned()),
            out,
            term: match k.term {
                Term::No => None,
                Term::Open { size, .. } => Some(SavedTerm {
                    cols: size.cols,
                    rows: size.rows,
                    keeper_pid: keeper_pid.unwrap_or(0),
                    open: true,
                }),
                Term::Gone { size } => Some(SavedTerm {
                    cols: size.cols,
                    rows: size.rows,
                    keeper_pid: keeper_pid.unwrap_or(0),
                    open: false,
                }),
            },
            idem: idem.cloned(),
            boot: boot_id().map(str::to_string),
            notify: crate::job_kernel::notify_record(k.notify, notify_lost),
            end,
        })
    }

    /// An ended job whose output is not yet on disk, as it is saved until then: running, with the status
    /// its end was announced with (none for a lost one). A restart on this boot ends it with that status; one
    /// after a machine crash ends it as lost (`jobs::recover`).
    pub fn unended(mut self) -> Self {
        if self.phase == Saved::Ended {
            self.phase = Saved::Running;
            self.code = self.code.and_then(persist::unended_status);
            self.signal = self.signal.filter(|_| self.code.is_some());
            (self.at, self.told, self.end_ns) = (None, None, 0);
        }
        self
    }

    /// Whether this row was saved by this boot of the machine ([`boot_id`]).
    pub fn same_boot(&self) -> bool {
        self.boot.is_some() && self.boot.as_deref() == boot_id()
    }

    /// The kernel state this entry saved.
    pub fn state(&self) -> State {
        let (pgid, code, signal) = (self.pgid, self.code.unwrap_or(0), self.signal);
        let phase = match self.phase {
            Saved::Spawning => Phase::Spawning,
            Saved::Running => Phase::Running { pgid },
            Saved::Exited => Phase::Exited { pgid, code, signal },
            Saved::Ended => Phase::Ended {
                pgid,
                code,
                signal,
                at: self.at.unwrap_or(0),
                shell_told: self.told.unwrap_or(false),
            },
        };
        let claim = match &self.kept {
            None => Claim::Held,
            Some(k) => Claim::Kept {
                num: k.num,
                kind: k.kind.clone(),
            },
        };
        State {
            phase,
            claim,
            seen: self.seen,
            removed: false,
            started: self.started,
            term: match self.term {
                None => Term::No,
                Some(t) => {
                    let size = Size {
                        cols: t.cols,
                        rows: t.rows,
                    };
                    if t.open {
                        Term::Open {
                            size,
                            applied: true,
                        }
                    } else {
                        Term::Gone { size }
                    }
                }
            },
            // The ledger holds no notify target: a restored job has none (the host `keep`s again).
            notify: false,
            stop_owed: self.stop,
        }
    }
}

/// Where the ledger lives; `None` keeps nothing, as execd always did.
pub(crate) struct Ledger {
    dir: Option<PathBuf>,
    /// One writer at a time: a record is built from the table *and* written under this, so records for
    /// one job are appended in the order their states were read, and a fold replaces the file and the
    /// log as one step no append can land inside.
    state: std::sync::Mutex<Log>,
    /// Asks the sync thread for a pass. It holds one request, so a pass in flight and one pending are all there are.
    sync: Option<mpsc::SyncSender<()>>,
    syncs: Arc<Syncs>,
    aside: std::sync::atomic::AtomicBool,
    /// The writer thread's queue (`None`: it did not start, or the ledger keeps nothing).
    writer: Option<mpsc::Sender<Queued>>,
}

/// One write for the writer thread.
pub(crate) type Queued = Box<dyn FnOnce() + Send>;

/// The writer thread: each write in the order it was asked for, until the ledger is dropped. A write that panics
/// drops its answer, which its caller reads as not written.
fn write_loop(asked: &mpsc::Receiver<Queued>) {
    for write in asked {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(write));
    }
}

/// What the ledger, its sync thread and the retry (`jobs::start_ledger_retry`) tell each other.
#[derive(Default)]
struct Syncs {
    /// Saves and syncs that failed ([`Ledger::failures`]).
    failures: AtomicU64,
    /// A sync failed: the next write rewrites the table.
    repair: AtomicBool,
    /// A name in the directory changed since it was last synced.
    renamed: AtomicBool,
    /// The last write failed and none has succeeded since: the files lack something the table has.
    unwritten: AtomicBool,
    /// A sync failed and no pass has succeeded since the rewrite it asked for.
    unsynced: AtomicBool,
    /// Signalled by a failed write or sync ([`Ledger::failed`]).
    failed: tokio::sync::Notify,
}

impl Syncs {
    fn count(&self, what: &str, e: &std::io::Error) {
        let n = self.failures.fetch_add(1, Ordering::Relaxed) + 1;
        crate::log_error!(
            "{what}: it is not on disk and a machine crash loses it error={e} failures={n}"
        );
    }

    /// The ledger's sync failed: rewrite the table (the same pages are not synced again) and retry until a
    /// pass succeeds.
    fn sync_lost(&self, what: &str, e: &std::io::Error) {
        self.repair.store(true, Ordering::Release);
        self.unsynced.store(true, Ordering::Release);
        self.count(what, e);
        self.failed.notify_one();
    }
}

/// The sync thread: a pass for every request, until the ledger is dropped. A pass that panics is a pass that
/// failed.
fn sync_loop(dir: &Path, syncs: &Syncs, asked: &mpsc::Receiver<()>) {
    // The directory's own name, once: a ledger whose directory vanished is no ledger.
    let mut own_name = false;
    while asked.recv().is_ok() {
        if !persist::sync_runs() {
            continue;
        }
        let pass = std::panic::AssertUnwindSafe(|| -> std::io::Result<()> {
            fault::io(At::LedgerSync, Who::Path(dir), || {
                durable::file(&fs::File::open(dir.join(LOG))?)?;
                if syncs.renamed.swap(false, Ordering::AcqRel)
                    && let Err(e) = durable::dir(dir)
                {
                    syncs.renamed.store(true, Ordering::Release);
                    return Err(e);
                }
                if !own_name {
                    dir.parent().map_or(Ok(()), durable::dir)?;
                    own_name = true;
                }
                Ok(())
            })
        });
        let r = std::panic::catch_unwind(pass)
            .unwrap_or_else(|_| Err(std::io::Error::other("the sync panicked")));
        // A pass after a failure whose rewrite has not been taken up yet does not make it good.
        let repair = syncs.repair.load(Ordering::Acquire);
        match (persist::sync_verdict(r.is_ok(), repair), r) {
            (Synced::Durable, _) => {
                syncs.unsynced.store(false, Ordering::Release);
                fault::point_blocking(At::LedgerSynced, Who::Path(dir));
            }
            (_, Err(e)) => syncs.sync_lost("cannot sync the jobs ledger", &e),
            _ => {}
        }
    }
}

/// What the ledger knows of its two files.
struct Log {
    /// The log, opened for appending: `None` until the first append, and after a fold (the log is a new
    /// file then, and the old handle one that is gone).
    file: Option<fs::File>,
    /// What the log says: the rows of [`FILE`] plus every record applied over them, so the next change
    /// can append only what differs.
    base: HashMap<(String, String), Entry>,
    /// The bytes of records in the log.
    bytes: u64,
    /// The number, length and checksum of the [`FILE`] the log on disk names.
    number: u64,
    /// The greatest table number that may be on disk, in either file: taken before a fold writes anything, so
    /// one that fails or is cut half way never has its number used again.
    used: u64,
    len: u64,
    crc: u32,
    /// The bytes [`FILE`] takes: the log may grow to as much before it is folded.
    table: u64,
    /// The log on disk is not to be appended to until a fold rewrites it: a record was cut short, a
    /// write failed, or the log names a file that is not the one there.
    repair: bool,
    /// The marks of the names' runs ([`Marks`]): never lowered, kept when the rows are gone.
    marks: Marks,
}

impl Log {
    fn none() -> Self {
        Self {
            file: None,
            base: HashMap::new(),
            bytes: 0,
            number: 0,
            used: 0,
            len: 0,
            crc: 0,
            table: 0,
            repair: true,
            marks: Marks::default(),
        }
    }
}

impl Ledger {
    pub fn disabled() -> Self {
        Self {
            dir: None,
            state: std::sync::Mutex::new(Log::none()),
            sync: None,
            syncs: Arc::default(),
            aside: Default::default(),
            writer: None,
        }
    }

    /// Whether the disk lacks what a failed write or sync held, so it is saved again with no change of any job.
    pub fn unsaved(&self) -> bool {
        persist::retries(
            self.syncs.unwritten.load(Ordering::Acquire),
            self.syncs.unsynced.load(Ordering::Acquire),
        )
    }

    /// Until a write or a sync fails: the retry's wake (`jobs::start_ledger_retry`). A failure before this
    /// call keeps its permit.
    pub async fn failed(&self) {
        self.syncs.failed.notified().await;
    }

    /// A write did not reach the files: the log is not appended to until a fold rewrites it (a fold
    /// that failed half way leaves a log that names another table), and the write is retried.
    fn lost(&self, st: &mut Log) {
        st.file = None;
        st.repair = true;
        self.syncs.unwritten.store(true, Ordering::Release);
        self.syncs.failed.notify_one();
    }

    /// The ledger in `dir`, made (`0700`) if need be. A directory that cannot be made disables it,
    /// said once: jobs are then not remembered across a restart.
    pub fn at(dir: &Path) -> Self {
        match fault::io(At::LedgerMkdir, Who::Path(dir), || {
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(dir)
        }) {
            Ok(()) => {
                let syncs = Arc::new(Syncs {
                    renamed: AtomicBool::new(true),
                    ..Syncs::default()
                });
                let (tx, rx) = mpsc::sync_channel(1);
                let (theirs, at) = (syncs.clone(), dir.to_path_buf());
                // A thread that does not start drops the receiver: every request then says so.
                if let Err(e) = fault::io(At::LedgerThread, Who::Path(dir), || {
                    std::thread::Builder::new()
                        .name("execd-ledger-sync".into())
                        .stack_size(256 << 10)
                        .spawn(move || sync_loop(&at, &theirs, &rx))
                }) {
                    syncs.count("cannot start the jobs ledger's sync thread", &e);
                }
                // A thread of its own, never the sync's: a write must go through while an `fsync` hangs.
                let (writer, rx) = mpsc::channel();
                let writer = match fault::io(At::LedgerWriter, Who::Path(dir), || {
                    std::thread::Builder::new()
                        .name("execd-ledger-write".into())
                        .stack_size(256 << 10)
                        .spawn(move || write_loop(&rx))
                }) {
                    Ok(_) => Some(writer),
                    Err(e) => {
                        syncs.count("cannot start the jobs ledger's writer thread", &e);
                        None
                    }
                };
                Self {
                    dir: Some(dir.to_path_buf()),
                    state: std::sync::Mutex::new(Log::none()),
                    sync: Some(tx),
                    syncs,
                    aside: Default::default(),
                    writer,
                }
            }
            Err(e) => {
                crate::log_warn!(
                    "no state directory: jobs are not remembered across a restart dir={} error={e}",
                    dir.display()
                );
                Self::disabled()
            }
        }
    }

    pub fn enabled(&self) -> bool {
        self.dir.is_some()
    }

    /// Saves and syncs of the ledger and of jobs' output that failed since the server started.
    pub fn failures(&self) -> u64 {
        self.syncs.failures.load(Ordering::Relaxed)
    }

    /// An ended job's output could not be synced.
    pub(crate) fn output_unsynced(&self, e: &std::io::Error) {
        self.syncs.count("cannot sync an ended job's output", e);
    }

    /// Have the writer thread run `write`, after the writes already asked of it. Without that thread `write` is
    /// dropped, never run here: the caller's thread serves requests, and a disk that hangs would hang them all.
    pub(crate) fn queue(&self, write: Queued) {
        // A ledger that keeps nothing has no thread, and its writes touch no disk.
        if self.dir.is_none() {
            return write();
        }
        if let Some(writer) = &self.writer
            && writer.send(write).is_ok()
        {
            return;
        }
        let gone = std::io::Error::other("the writer thread is gone");
        self.syncs.count("cannot save the jobs ledger", &gone);
        self.syncs.unwritten.store(true, Ordering::Release);
        self.syncs.failed.notify_one();
    }

    /// Ask for the change just written to be synced, off this thread.
    fn request_sync(&self) {
        // Full: a pass is pending that has not begun, and it covers this change.
        if let Some(tx) = &self.sync
            && let Err(mpsc::TrySendError::Disconnected(())) = tx.try_send(())
        {
            let gone = std::io::Error::other("the sync thread is gone");
            self.syncs.sync_lost("cannot sync the jobs ledger", &gone);
        }
    }

    /// A change of a job's life: append the rows that differ from what the log says, and fold the log
    /// into a new file once it has outgrown the table. The table is read under the writer lock, so what
    /// is appended is the table as of the moment of the write, whatever the caller changed — the
    /// guarantee the whole-file write gave, which is why two writers (a life change, a retention sweep)
    /// cannot lose each other's fact.
    ///
    /// A write that fails is logged and retried until it succeeds ([`Self::lost`]); the next write
    /// folds the log, so a record cut short is never appended past.
    ///
    /// `true`: the files hold the table as it was read here. A ledger that keeps nothing has nothing
    /// to hold.
    pub fn save(&self, snapshot: impl FnOnce() -> Vec<Entry>) -> bool {
        let Some(dir) = &self.dir else { return true };
        let mut st = crate::proc::locked(&self.state);
        let rows = snapshot();
        st.marks.note(&rows);
        // The rows the log does not have as they now are, and the ones it has that the table does not.
        let live: HashSet<(&str, &str)> = rows
            .iter()
            .map(|e| (e.scope.as_str(), e.id.as_str()))
            .collect();
        let mut buf: Vec<u8> = Vec::new();
        let mut framed = true;
        for e in &rows {
            if st.base.get(&(e.scope.clone(), e.id.clone())) != Some(e) {
                framed &= frame(&mut buf, &Record::Put(e.clone())).is_ok();
            }
        }
        for (scope, id) in st.base.keys() {
            if !live.contains(&(scope.as_str(), id.as_str())) {
                let del = Record::Del {
                    scope: scope.clone(),
                    id: id.clone(),
                };
                framed &= frame(&mut buf, &del).is_ok();
            }
        }
        drop(live);
        // A test's fold: the same write, taken down the fold's path whatever the log's size.
        let forced = fault::knob(At::LedgerForceFold, Who::Path(dir)).is_some();
        let full = !cfg!(feature = "mut_ledger_never_folds")
            && st.bytes + buf.len() as u64 > LOG_MIN.max(st.table);
        st.repair |= self.syncs.repair.swap(false, Ordering::AcqRel);
        let empty = buf.is_empty() || cfg!(feature = "mut_ledger_append_skipped");
        match persist::write_way(st.repair, framed, forced, full, empty) {
            Write::Fold => return self.whole(dir, &mut st, false, &rows),
            Write::Nothing => return true,
            Write::Append => {}
        }
        match append(dir, &mut st, &buf) {
            Ok(false) => {}
            Ok(true) => self.syncs.renamed.store(true, Ordering::Release),
            Err(e) => {
                self.syncs.count("cannot append to the jobs ledger", &e);
                self.lost(&mut st);
                return false;
            }
        }
        self.request_sync();
        st.bytes += buf.len() as u64;
        st.base = rows
            .into_iter()
            .map(|e| ((e.scope.clone(), e.id.clone()), e))
            .collect();
        true
    }

    /// [`Self::save`] for a write that must leave the table whole in [`FILE`]: a retention sweep's (one
    /// pass, off the runtime, whenever it acted), and the server's going away. The log is folded, so the
    /// file is the table and the log is empty after it. A sweep writes whole because its unlinks follow
    /// this write and the order is only safe when the ledger it leaves is the table itself. Best effort,
    /// as [`Self::save`].
    pub fn save_whole(&self, snapshot: impl FnOnce() -> Vec<Entry>) {
        let Some(dir) = &self.dir else { return };
        let mut st = crate::proc::locked(&self.state);
        let rows = snapshot();
        st.marks.note(&rows);
        self.whole(dir, &mut st, false, &rows);
    }

    /// [`Self::save`] for a keyed start's claim (K10): the file is written, synced, renamed and its directory synced,
    /// and how that came out is returned, so the start can refuse when the claim is not on disk. The claim is a whole
    /// write because it must be *synced* before anything is spawned, and the fold is the path that syncs; an appended
    /// record plus an `fsync` would do the same for less, and is the next change. A ledger that is not enabled keeps
    /// nothing across a restart, so there is nothing to lose: `Durable`.
    pub fn claim(&self, snapshot: impl FnOnce() -> Vec<Entry>) -> Persist {
        let Some(dir) = &self.dir else {
            return Persist::Durable;
        };
        let mut st = crate::proc::locked(&self.state);
        let rows = snapshot();
        st.marks.note(&rows);
        let written = fault::io(At::LedgerClaim, Who::Path(dir), || {
            self.fold(dir, &mut st, true, &rows)
        });
        match written {
            Ok(()) => Persist::Durable,
            Err(e) => {
                crate::log_warn!(
                    "cannot save a start's claim dir={} error={e}",
                    dir.display()
                );
                self.lost(&mut st);
                if e.kind() == std::io::ErrorKind::StorageFull {
                    Persist::DiskFull
                } else {
                    Persist::Failed
                }
            }
        }
    }

    /// The table did not parse: it and its log are kept under another name for whoever can read them, and this
    /// start begins with none. **Nothing they named is deleted** ([`Self::was_set_aside`]).
    fn set_aside(&self, dir: &Path) -> std::io::Result<()> {
        for name in [FILE, LOG] {
            let (from, to) = (dir.join(name), dir.join(format!("{name}{ASIDE}")));
            let renamed = fault::io(At::LedgerRename, Who::Path(&from), || {
                fs::rename(&from, &to)
            });
            match renamed {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        self.aside.store(true, Ordering::Release);
        crate::log_error!(
            "the jobs ledger does not parse; set aside as {}{ASIDE}, starting with no jobs and deleting no output",
            dir.join(FILE).display()
        );
        Ok(())
    }

    /// Whether this start set a ledger aside: what it does not name may be what that one named.
    pub fn was_set_aside(&self) -> bool {
        self.aside.load(Ordering::Acquire)
    }

    /// The saved jobs: none if there is no file, or it is not one of ours (it is set aside). The rows of [`FILE`] with the
    /// records of [`LOG`] applied over them, in the order the table had them — which is the order `list`
    /// answers in, so a restart never reorders a client's answer.
    /// A file that is there and cannot be read, or that another version of execd wrote, is an error, not
    /// an empty ledger: read as empty, every job it names would be ended as nobody's and its output
    /// deleted.
    pub fn load(&self) -> std::io::Result<Vec<Entry>> {
        let Some(dir) = &self.dir else {
            return Ok(Vec::new());
        };
        let read = |name: &str| match fs::read(dir.join(name)) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(std::io::Error::new(
                e.kind(),
                format!(
                    "cannot read the jobs ledger {}: {e}",
                    dir.join(name).display()
                ),
            )),
        };
        let bytes = read(FILE)?.unwrap_or_default();
        known_version(&dir.join(FILE), &bytes, VERSION)?;
        let log = read(LOG)?;
        let mut logged = 0;
        if let Some(head) = log.as_deref().and_then(|l| l.split(|&b| b == b'\n').next()) {
            known_version(&dir.join(LOG), head, LOG_VERSION)?;
            logged = serde_json::from_slice::<Head>(head).map_or(0, |h| h.table);
        }
        let mut number = 0;
        // A file that is absent or unreadable is not a table a log can sit on: the next write folds
        // instead. (A directory nothing has written yet takes its first change as a fold of a one-row
        // table, so from then on a log always sits on a file.)
        let mut unreadable = !dir.join(FILE).is_file();
        // `saved`: every run the files say existed, rows since removed included.
        let mut saved = Marks::default();
        let rows = match serde_json::from_slice::<File>(&bytes) {
            Ok(f) if f.version == VERSION => {
                number = f.table;
                for m in &f.marks {
                    saved.raise(&m.scope, &m.name, m.run);
                }
                f.jobs
            }
            _ if bytes.is_empty() => Vec::new(),
            _ => {
                unreadable = true;
                self.set_aside(dir)?;
                Vec::new()
            }
        };
        saved.note(&rows);
        let mut st = Log {
            number,
            used: number.max(logged),
            len: bytes.len() as u64,
            crc: crc32(&bytes),
            table: bytes.len() as u64,
            ..Log::none()
        };
        let mut rows = Rows::of(rows, saved);
        // The records since it. Read even with `append` off: a log a previous run of this execd left
        // names changes this file does not have, and the first whole write puts them in it.
        if let Some(raw) = log.filter(|_| !self.was_set_aside()) {
            st.bytes = replay(&raw, (st.number, st.len, st.crc), &mut rows);
        }
        // A log whose records stop holding together (a cut-off last one) is folded at the next write:
        // appending after the fragment would leave every later record unreadable behind it.
        st.repair = persist::load_repair(rows.repair, unreadable);
        let (rows, saved) = rows.entries();
        // What a restart continues from: at least the mark the files kept and at least the runs of the rows it holds.
        let mut held = Marks::default();
        held.note(&rows);
        for (scope, names) in &saved.0 {
            for (name, &run) in names {
                let mark = crate::job_kernel::logs::mark_restore(run, held.get(scope, name));
                st.marks.raise(scope, name, mark);
            }
        }
        st.base = rows
            .iter()
            .map(|e| ((e.scope.clone(), e.id.clone()), e.clone()))
            .collect();
        *crate::proc::locked(&self.state) = st;
        Ok(rows)
    }

    /// The marks of names' runs [`Self::load`] read: `(scope, name, run)`, the greatest run each name ever had
    /// among the rows the files held, those since removed included.
    pub fn marks(&self) -> Vec<(String, String, u64)> {
        let st = crate::proc::locked(&self.state);
        st.marks
            .rows()
            .into_iter()
            .map(|m| (m.scope.to_string(), m.name.to_string(), m.run))
            .collect()
    }

    /// [`Self::fold`], best effort: a failure is logged and the previous state stands.
    fn whole(&self, dir: &Path, st: &mut Log, durable: bool, rows: &[Entry]) -> bool {
        match self.fold(dir, st, durable, rows) {
            Ok(()) => {
                self.request_sync();
                true
            }
            Err(e) => {
                self.syncs.count("cannot save the jobs ledger", &e);
                self.lost(st);
                false
            }
        }
    }

    /// Write the table whole, and fold the log into a new one that names it: [`FILE`] aside, synced,
    /// renamed over the old one; then [`LOG`] aside, renamed over the old one. What a crash can leave:
    ///
    /// - before [`FILE`]'s rename: the old file, and the old log, which names it — the state before;
    /// - between the two renames: the new file, and a log that names the old one, and is dropped — the
    ///   state after;
    /// - after both: the new file and an empty log naming it — the state after.
    ///
    /// So the pair is the old state or the new one, never a mix, and the log in force always names the
    /// file it was written against. The table's bytes are synced before the log's rename, so no crash
    /// leaves a log naming a file whose bytes are not on disk.
    fn fold(&self, dir: &Path, st: &mut Log, durable: bool, rows: &[Entry]) -> std::io::Result<()> {
        // Nothing to write: the table on disk holds exactly these rows and the log holds nothing. (Never for a
        // durable write: "the same rows as last time" is not "on disk".) The marks only rise from rows, so the
        // same rows are the same marks.
        let same = rows.len() == st.base.len()
            && rows
                .iter()
                .all(|e| st.base.get(&(e.scope.clone(), e.id.clone())) == Some(e));
        if !durable && !st.repair && st.bytes == 0 && same {
            return Ok(());
        }
        let number = persist::next_table(st.used);
        st.used = number;
        let bytes = serde_json::to_vec(&FileRef {
            version: VERSION,
            table: number,
            jobs: rows,
            marks: st.marks.rows(),
        })
        .map_err(std::io::Error::other)?;
        let crc = crc32(&bytes);
        // The table's bytes are on disk before the log that names them.
        replace(dir, FILE, &bytes, true, durable)?;
        // The one window the pair is not written as one step: the table is renamed, its log is not.
        fault::point_blocking(At::LedgerFolding, Who::Path(dir));
        st.file = None;
        st.bytes = 0;
        st.number = number;
        st.len = bytes.len() as u64;
        st.crc = crc;
        st.table = st.len;
        st.repair = false;
        st.base = rows
            .iter()
            .map(|e| ((e.scope.clone(), e.id.clone()), e.clone()))
            .collect();
        replace(dir, LOG, &header(number, st.len, crc)?, durable, durable)?;
        self.syncs.renamed.store(true, Ordering::Release);
        self.syncs.unwritten.store(false, Ordering::Release);
        Ok(())
    }
}

/// The rows of a ledger, in the order the table had them: [`Ledger::load`]'s output and, through it,
/// the order `list` answers in after a restart.
struct Rows {
    v: Vec<Entry>,
    /// A row a record deleted: kept in `v` (its place in the order taken by nothing) and dropped at the
    /// end, so deleting one row never shifts another.
    gone: Vec<bool>,
    at: HashMap<(String, String), usize>,
    /// A record could not be read, so the log is not trusted from there on.
    repair: bool,
    /// The runs of every row the files held or a record put, a deleted one too.
    saved: Marks,
}

impl Rows {
    fn of(v: Vec<Entry>, saved: Marks) -> Self {
        let at = v
            .iter()
            .enumerate()
            .map(|(i, e)| ((e.scope.clone(), e.id.clone()), i))
            .collect();
        let gone = vec![false; v.len()];
        Self {
            v,
            gone,
            at,
            repair: false,
            saved,
        }
    }

    fn put(&mut self, e: Entry) {
        self.saved.note(std::slice::from_ref(&e));
        let key = (e.scope.clone(), e.id.clone());
        match self.at.get(&key) {
            Some(&i) => self.v[i] = e,
            None => {
                self.at.insert(key, self.v.len());
                self.v.push(e);
                self.gone.push(false);
            }
        }
    }

    fn del(&mut self, scope: &str, id: &str) {
        if let Some(i) = self.at.remove(&(scope.to_string(), id.to_string())) {
            self.gone[i] = true;
        }
    }

    fn entries(self) -> (Vec<Entry>, Marks) {
        let rows = self
            .v
            .into_iter()
            .zip(self.gone)
            .filter_map(|(e, gone)| (!gone).then_some(e))
            .collect();
        (rows, self.saved)
    }
}

/// Apply the log's records to `rows`, and return the bytes of the log after its header (what the fold's
/// limit counts). Everything from the first record that does not hold together — a length that runs
/// past the end, a checksum that does not match, bytes that are not a record — is left alone, and
/// `rows.repair` says so, so the next write folds instead of appending past it.
fn replay(raw: &[u8], (number, len, crc): (u64, u64, u32), rows: &mut Rows) -> u64 {
    let Some(nl) = raw.iter().position(|&b| b == b'\n') else {
        // No header: a log that cannot be read at all (an empty file is one that was made and never
        // used, which is not a repair).
        rows.repair = !raw.is_empty();
        return raw.len() as u64;
    };
    match serde_json::from_slice::<Head>(&raw[..nl]) {
        Ok(h)
            if h.version == LOG_VERSION
                && persist::log_names(h.table, h.len, h.crc, number, len, crc) => {}
        _ => {
            // A log of another file: a fold renamed its file and died before its log, so its records
            // are in that file already and dropping them costs nothing.
            rows.repair = true;
            return (raw.len() - nl - 1) as u64;
        }
    }
    let mut i = nl + 1;
    while i < raw.len() {
        if raw.len() - i < 8 {
            rows.repair = true;
            break;
        }
        let n = u32_at(raw, i);
        let want = u32_at(raw, i + 4) as u32;
        let start = i + 8;
        if n > RECORD_MAX || n > (raw.len() - start) as u64 {
            rows.repair = true;
            break;
        }
        let body = &raw[start..start + n as usize];
        if crc32(body) != want && !cfg!(feature = "mut_ledger_trusts_checksum") {
            rows.repair = true;
            break;
        }
        match serde_json::from_slice::<Record>(body) {
            Ok(Record::Put(e)) => rows.put(e),
            Ok(Record::Del { scope, id }) => rows.del(&scope, &id),
            Err(_) => {
                rows.repair = true;
                break;
            }
        }
        i = start + n as usize;
    }
    (raw.len() - nl - 1) as u64
}

fn u32_at(b: &[u8], o: usize) -> u64 {
    u64::from(u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]]))
}

/// One framed record: a length, a checksum, the record.
fn frame(buf: &mut Vec<u8>, r: &Record) -> Result<(), ()> {
    let body = serde_json::to_vec(r).map_err(|_| ())?;
    let len = u32::try_from(body.len()).map_err(|_| ())?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(&crc32(&body).to_le_bytes());
    buf.extend_from_slice(&body);
    Ok(())
}

/// [`LOG`]'s header: the file its records belong to, named by number, length and checksum, and a newline so the
/// records read on from it.
fn header(table: u64, len: u64, crc: u32) -> std::io::Result<Vec<u8>> {
    let mut head = serde_json::to_vec(&Head {
        version: LOG_VERSION,
        table,
        len,
        crc,
    })
    .map_err(std::io::Error::other)?;
    head.push(b'\n');
    Ok(head)
}

/// Open the log for appending (once) and append `buf`. A log file that is not there is not recreated: a
/// log with no header is one nothing can read, so the caller folds instead (`st.repair`).
/// `true`: the log was made, so its name is new.
fn append(dir: &Path, st: &mut Log, buf: &[u8]) -> std::io::Result<bool> {
    let mut made = false;
    if st.file.is_none() {
        // A log that is not there is made, header first: a state directory nothing has written yet
        // (a first job, or one that ran with `append` off) gets its log at its first change.
        if !dir.join(LOG).exists() {
            replace(dir, LOG, &header(st.number, st.len, st.crc)?, false, false)?;
            made = true;
        }
        let opened = fs::OpenOptions::new()
            .append(true)
            .mode(0o600)
            .open(dir.join(LOG))?;
        st.file = Some(opened);
    }
    let Some(f) = st.file.as_mut() else {
        return Err(std::io::Error::other("the jobs log is not open"));
    };
    fault::write_all(At::LedgerAppend, Who::Path(dir), buf, |b| f.write_all(b))?;
    Ok(made)
}

/// Replace `dir/name` with `bytes`: written aside, renamed over. `sync_file` syncs the bytes before the
/// rename and `sync_dir` the rename itself, so a crash of the host leaves the old file or a whole new
/// one; a failure at any step is the caller's to see (the temporary is removed).
fn replace(
    dir: &Path,
    name: &str,
    bytes: &[u8],
    sync_file: bool,
    sync_dir: bool,
) -> std::io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    let _ = fault::io(At::LedgerUnlink, Who::Path(&tmp), || fs::remove_file(&tmp));
    let put = || -> std::io::Result<()> {
        let mut f = fault::io(At::LedgerCreate, Who::Path(&tmp), || {
            fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp)
        })?;
        fault::write_all(At::LedgerWrite, Who::Path(&tmp), bytes, |b| f.write_all(b))?;
        // The bytes before the name: a crash leaves the old file or a whole new one, never a new name
        // over half a file.
        if sync_file {
            durable::file(&f)?;
        }
        drop(f);
        fault::io(At::LedgerRename, Who::Path(&tmp), || {
            fs::rename(&tmp, dir.join(name))
        })?;
        if sync_dir {
            durable::dir(dir)?;
        }
        Ok(())
    };
    let r = put();
    if r.is_err() {
        let _ = fault::io(At::LedgerUnlink, Who::Path(&tmp), || fs::remove_file(&tmp));
    }
    r
}

/// CRC-32 (the checksum gzip uses): each record and each table file is named by it, so a record cut
/// short, or a log whose table is not the one there, is not mistaken for a whole one.
fn crc32(bytes: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut t = [0u32; 256];
        let mut i = 0;
        while i < 256 {
            let mut c = i as u32;
            let mut k = 0;
            while k < 8 {
                c = if c & 1 != 0 {
                    0xEDB8_8320 ^ (c >> 1)
                } else {
                    c >> 1
                };
                k += 1;
            }
            t[i] = c;
            i += 1;
        }
        t
    };
    let mut c = u32::MAX;
    for &b in bytes {
        c = TABLE[((c ^ u32::from(b)) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    /// The checksum is CRC-32: the vectors every implementation agrees on, so a change that keeps "some"
    /// checksum but not this one is caught.
    #[test]
    fn the_checksum_is_crc_32() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0);
        assert_eq!(crc32(b"a"), 0xE8B7_BE43);
    }

    fn row(id: &str) -> Entry {
        serde_json::from_value(serde_json::json!({
            "scope": "s", "id": id, "label": "", "mark": "m", "phase": "ended", "pgid": 1,
            "code": 143, "signal": null, "at": 1, "told": true, "kept": null,
            "seen": 0, "started": 0,
        }))
        .unwrap()
    }

    /// A fold cut between its two renames leaves the new table with the old log. With the rows added and
    /// then removed, the new table holds what the old one did; its number is what drops the log. Red under
    /// `mut_ledger_reuses_table_number`.
    #[test]
    fn a_removed_row_stays_removed_when_its_fold_is_cut_between_the_renames() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::at(dir.path());
        ledger.save_whole(Vec::new);
        assert!(ledger.save(|| vec![row("a")]));
        let log = fs::read(dir.path().join(LOG)).unwrap();
        ledger.save_whole(Vec::new);
        fs::write(dir.path().join(LOG), &log).unwrap();
        assert!(Ledger::at(dir.path()).load().unwrap().is_empty());
    }

    /// A number taken is never taken again: not by the execd that reads the files a half write left.
    #[test]
    fn a_table_number_is_never_used_twice() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::at(dir.path());
        ledger.save_whole(|| vec![row("a")]);
        let number = |name: &str| {
            let raw = fs::read(dir.path().join(name)).unwrap();
            let line = raw.split(|&b| b == b'\n').next().unwrap();
            serde_json::from_slice::<serde_json::Value>(line).unwrap()["table"]
                .as_u64()
                .unwrap()
        };
        // The log names a later table than the one there: the table's write was lost, the log's was not.
        fs::write(dir.path().join(LOG), header(9, 0, 0).unwrap()).unwrap();
        let next = Ledger::at(dir.path());
        assert_eq!(next.load().unwrap().len(), 1);
        next.save_whole(Vec::new);
        assert_eq!(number(FILE), 10);
        assert_eq!(number(LOG), 10);
    }

    fn named(id: &str, name: &str, run: u64) -> Entry {
        let mut e = row(id);
        e.name = Some(name.into());
        e.run = run;
        e
    }

    /// A name's mark outlives its rows: saved by a record and folded into the file. Red under
    /// `mut_mark_restart_forgets` (a load continues from the rows it holds).
    #[test]
    fn a_mark_outlives_the_rows_of_its_name() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::at(dir.path());
        ledger.save(|| vec![named("a", "web", 1)]);
        ledger.save(|| vec![named("b", "web", 2)]);
        // Run 2 was only ever a record of the log; its row is removed too.
        ledger.save(Vec::new);
        let l = Ledger::at(dir.path());
        assert!(l.load().unwrap().is_empty());
        assert_eq!(l.marks(), [("s".to_string(), "web".to_string(), 2)]);
        // A fold writes the marks into the file.
        l.save_whole(Vec::new);
        let l = Ledger::at(dir.path());
        assert!(l.load().unwrap().is_empty());
        assert_eq!(l.marks(), [("s".to_string(), "web".to_string(), 2)]);
    }

    fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !ok() {
            assert!(std::time::Instant::now() < deadline, "never: {what}");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    /// A sync that fails is counted and leaves the ledger unsaved until the table is rewritten and that
    /// rewrite synced: the same file is not just synced again.
    #[test]
    fn a_failed_sync_is_counted_and_answered_by_a_rewrite() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::at(dir.path());
        ledger.save(|| vec![row("a")]);
        // The log is gone from under the sync thread: its next pass fails.
        fs::remove_file(dir.path().join(LOG)).unwrap();
        ledger.request_sync();
        eventually("a failure", || ledger.failures() > 0 && ledger.unsaved());
        ledger.save(|| vec![row("a")]);
        assert!(
            dir.path().join(LOG).is_file(),
            "the table was not rewritten"
        );
        eventually("saved again", || !ledger.unsaved());
    }

    /// A sync thread that is gone is said at every change, never silence.
    #[test]
    fn a_sync_thread_that_is_gone_is_loud() {
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = Ledger::at(dir.path());
        ledger.sync = Some(mpsc::sync_channel(1).0);
        ledger.save(|| vec![row("a")]);
        assert_eq!(ledger.failures(), 1);
        assert!(ledger.unsaved());
    }
}
