//! The jobs ledger: the one typed value execd keeps across a restart of its own process.
//!
//! A job's processes run on when execd is killed, crashes or is restarted; what dies is the table
//! that knew them. With [`crate::Options::state_dir`] set, the table's jobs are kept in two files, and
//! a restarted execd reads them back and asks [`crate::job_kernel::recover`] what each job becomes
//! (`jobs::recover`).
//!
//! **A file of the table, and a log of the changes since it.** `execd-jobs.json` is the table as one
//! file: `{"version":1,"jobs":[...]}`, written aside and renamed, so a reader sees the old file or the
//! new one, never half of one. `execd-jobs.log` is what has happened to it since: one framed record per
//! change of a job's life, each the job's whole row (or the fact that its row is gone), a length and a
//! checksum in front of it so a record cut short by a crash is dropped instead of believed. A life
//! change appends its record; nothing rewrites the table. The log is folded back into a new
//! `execd-jobs.json` when it outgrows [`LOG_MIN`] or the size of the table it sits on, and its own
//! header names the file it was written against by length and checksum, so a log of a compaction that
//! did not finish is dropped rather than applied over a file it does not describe.
//!
//! Why: the file used to be replaced whole on **every** change of a job's life, 1.16 MB written per
//! start→end→remove cycle at 1024 ended entries and 4.6 MB at the 4096 ceiling — 26/46/134 ms a cycle,
//! serialized, on a table that only grows. An append is one 350-byte record (`reports/CAPY-9.md`).
//!
//! Only what a restart cannot learn from the OS is kept: the job's address, its label, its mark (how
//! its processes are found again, wherever they went), the kernel's [`State`] (phase, claim, what
//! the model has seen) and, once it has them, the shell's status and the end's. Its output is not in it: the entry names the job's spool directory
//! (`Entry::spool`, see `tail.rs`), where the job's files, the journal and the ring's chunks are,
//! and a restarted execd rebuilds the ring from there.
//!
//! **The mark of a name's runs.** A removed job's row is gone from both files, but its run is not forgotten: the
//! table also keeps, for every `(scope, name)` that ever had a saved row, the greatest run it ever had (its
//! high-water mark, `execd_jobs::logs::mark_raise`), and it only rises. [`FILE`] holds it (`marks`); a record of
//! [`LOG`] carries a run in its row, so replaying one raises it. It outlives the rows, a retention sweep, a
//! restart and the server's stop (`forget` empties the rows, never the marks), so a name's next run is never
//! one that was issued.
//!
//! A named start's run is claimed before its process is spawned: [`Ledger::claim`] appends the raised mark as a
//! [`Record::Mark`] and syncs it (LG2-claim), so a crash from the spawn on never lets a restart issue it again.
//!
//! The files are `0600` in a `0700` directory. A file that does not parse, or names a version this
//! execd does not know, is read as no rows and never trusted, and **never as no marks**: the loss is counted
//! ([`unreadable_total`]), logged at ERROR, and raises the floor every name's run counts on from to the wall clock
//! (LG2-floor), kept in [`FILE`]. A log whose records stop making sense is read up to there.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::job_kernel::{Claim, Persist, Phase, Size, State, Term};

/// How many times a ledger could not be read (corrupt, unreadable or of a version this execd does not know) since
/// this process began: [`unreadable_total`].
static UNREADABLE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many times a jobs ledger could not be read since the process began. Each is also an error in the log; names'
/// run numbers jump to the wall clock after one (LG2-floor), which is visible and only happens here.
pub fn unreadable_total() -> u64 {
    UNREADABLE.load(std::sync::atomic::Ordering::Relaxed)
}

/// The table, whole: the write every life change made before this crate appended, and still the form a
/// fold, a retention sweep and a keyed start's claim leave behind. Its shape is the whole table because
/// that is what a full write wants to be and what [`LOG`]'s header names by length and checksum — no
/// other execd reads it, since a sandbox gets the binary it was built for.
const FILE: &str = "execd-jobs.json";
/// The changes since [`FILE`], one framed record each.
const LOG: &str = "execd-jobs.log";
const VERSION: u32 = 1;
/// [`LOG`]'s own format: its header and its framing.
const LOG_VERSION: u32 = 1;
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
    /// The bytes of output the job's ring keeps when it is not the server's retention; 0 is the server's.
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
    /// The shell's exit code, once it has one (`exited`, `ended`).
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
    /// The directory of the job's output (`tail.rs`): its two files, its journal and its ring's
    /// chunks. A restarted execd, and whoever clears stale directories at its start, keep what
    /// this names. `None` for a job with no spool.
    #[serde(default)]
    pub spool: Option<String>,
    /// The offset every byte of the job's output ends at, when the retention dropped the output and
    /// kept the entry (a tombstone, `jobs::sweep`): nothing is held, and a restart rebuilds the ring
    /// at this offset so a client's reads never go backwards. `None`: the output is the spool's, if
    /// any. Serde-default, so a file whose writer did not know it still parses, and absent when `None`,
    /// so a row without one costs no bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub out: Option<u64>,
    /// A terminal's: its size, its keeper's pid and whether it was open. The keeper's socket is in the spool.
    #[serde(default)]
    pub term: Option<SavedTerm>,
    /// The start's idempotency key and the digest of the spec it started with (`jobs::spec_digest`): the
    /// job's record in the key ledger. Never the spec itself, which can hold secrets in its env. A restarted
    /// execd puts it back (K6), so a start retried across the restart replays the job. `None`: an unkeyed start.
    #[serde(default)]
    pub idem: Option<Idem>,
    /// The path of the job's cgroup, when it has one: a restart adopts it (and an execd whose ledger
    /// does not name a job cgroup kills what runs in it). Absent for an unfenced job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<String>,
    /// The boot of the machine that saved this row ([`boot_id`]). A restart on another boot ends a row that was
    /// running (R3b): its processes did not outlive the boot. Absent (a row of a writer that did not know it) or
    /// unreadable is never the same boot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot: Option<String>,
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
    /// A keyed start's claim, written before its spawn (`idem` is set, `pgid` is 0).
    Spawning,
    Running,
    Exited,
    Ended,
}

#[derive(Serialize)]
struct FileRef<'a> {
    version: u32,
    jobs: &'a [Entry],
    marks: Vec<MarkRow<'a>>,
    /// The least any name's mark is (LG2-floor); 0 until a ledger could not be read.
    floor: u64,
}

#[derive(Deserialize)]
struct File {
    version: u32,
    jobs: Vec<Entry>,
    /// Serde-default: a file written before the marks existed has none, and its rows' runs are the marks.
    #[serde(default)]
    marks: Vec<MarkRowOwned>,
    #[serde(default)]
    floor: u64,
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
    Del {
        scope: String,
        id: String,
    },
    /// A name's run was issued: its mark is no less than it. Appended and synced before the run's process is spawned.
    Mark {
        scope: String,
        name: String,
        run: u64,
    },
}

/// [`LOG`]'s header: which [`FILE`] its records belong to. A file is named by what it is (its length and
/// its checksum), so a log written against a table that is no longer there — a compaction that renamed
/// its file and crashed before its log — is a log of nothing, and is dropped.
#[derive(Serialize, Deserialize)]
struct Head {
    version: u32,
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
        // (`crate::ring::Ring::evict_all`): a restart answers from there.
        out: Option<u64>,
        keeper_pid: Option<i32>,
        idem: Option<&Idem>,
    ) -> Option<Self> {
        if k.removed {
            return None;
        }
        let (phase, pgid, code, signal, at, told) = match k.phase {
            // A keyed start's intent is saved before the spawn, so a crash before the group's save leaves a claim a
            // restart can answer (K9). An unkeyed start with no group is not saved (R4).
            Phase::Spawning if idem.is_some() => (Saved::Spawning, 0, None, None, None, None),
            Phase::Spawning => return None,
            Phase::Running { pgid } => (Saved::Running, pgid, None, None, None, None),
            Phase::Exited { pgid, code, signal } => {
                (Saved::Exited, pgid, Some(code), signal, None, None)
            }
            Phase::Ended {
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
            fence: fence.map(str::to_string),
            phase,
            pgid,
            code,
            signal,
            at,
            told,
            kept,
            seen: k.seen,
            started: k.started,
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
        })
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
            stop_owed: false,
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
    /// The length and checksum of the [`FILE`] the log on disk names.
    len: u64,
    crc: u32,
    /// The bytes [`FILE`] takes: the log may grow to as much before it is folded.
    table: u64,
    /// The log on disk is not to be appended to until a fold rewrites it: a record was cut short, a
    /// write failed, or the log names a file that is not the one there.
    repair: bool,
    /// [`Ledger::forget`] ran: the server is stopping and has ended every job. Nothing writes the
    /// ledger again, so a save that was already on its way (a job's end, seen after the forget) cannot
    /// put the table back for the next execd to find.
    forgotten: bool,
    /// The marks of the names' runs ([`Marks`]): never lowered, kept when the rows are gone.
    marks: Marks,
    /// The least a name's mark is (`logs::floor_unreadable`): raised when the files could not be read, kept in [`FILE`].
    floor: u64,
}

impl Log {
    fn none() -> Self {
        Self {
            file: None,
            base: HashMap::new(),
            bytes: 0,
            len: 0,
            crc: 0,
            table: 0,
            repair: true,
            forgotten: false,
            marks: Marks::default(),
            floor: 0,
        }
    }
}

impl Ledger {
    pub fn disabled() -> Self {
        Self {
            dir: None,
            state: std::sync::Mutex::new(Log::none()),
        }
    }

    /// The ledger in `dir`, made (`0700`) if need be. A directory that cannot be made disables it,
    /// said once: jobs are then not remembered across a restart.
    pub fn at(dir: &Path) -> Self {
        match fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
        {
            Ok(()) => Self {
                dir: Some(dir.to_path_buf()),
                state: std::sync::Mutex::new(Log::none()),
            },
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

    /// A change of a job's life: append the rows that differ from what the log says, and fold the log
    /// into a new file once it has outgrown the table. The table is read under the writer lock, so what
    /// is appended is the table as of the moment of the write, whatever the caller changed — the
    /// guarantee the whole-file write gave, which is why two writers (a life change, a retention sweep)
    /// cannot lose each other's fact.
    ///
    /// Best effort, as the whole-file write was: a write that fails is logged and the previous state
    /// stands, and the next write folds the log, so a record cut short is never appended past.
    pub fn save(&self, snapshot: impl FnOnce() -> Vec<Entry>) {
        let Some(dir) = &self.dir else { return };
        let mut st = crate::proc::locked(&self.state);
        if st.forgotten {
            return;
        }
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
        // A test's fold (`fault.rs`): the same write, taken down the fold's path whatever the log's size.
        let forced = crate::fault::at("ledger_fold").is_some();
        let full = !cfg!(feature = "mut_ledger_never_folds")
            && st.bytes + buf.len() as u64 > LOG_MIN.max(st.table);
        if !framed || forced || st.repair || full {
            self.whole(dir, &mut st, false, &rows);
            return;
        }
        if buf.is_empty() || cfg!(feature = "mut_ledger_append_skipped") {
            return;
        }
        if let Err(e) = append(dir, &mut st, &buf, false) {
            crate::log_warn!(
                "cannot append to the jobs ledger dir={} error={e}",
                dir.display()
            );
            st.repair = true;
            return;
        }
        st.bytes += buf.len() as u64;
        st.base = rows
            .into_iter()
            .map(|e| ((e.scope.clone(), e.id.clone()), e))
            .collect();
    }

    /// [`Self::save`] for a write that must leave the table whole in [`FILE`]: a retention sweep's (one
    /// pass, off the runtime, whenever it acted), and the server's going away. The log is folded, so the
    /// file is the table and the log is empty after it. A sweep writes whole because its unlinks follow
    /// this write and the order is only safe when the ledger it leaves is the table itself. Best effort,
    /// as [`Self::save`].
    pub fn save_whole(&self, snapshot: impl FnOnce() -> Vec<Entry>) {
        let Some(dir) = &self.dir else { return };
        let mut st = crate::proc::locked(&self.state);
        if st.forgotten {
            return;
        }
        let rows = snapshot();
        st.marks.note(&rows);
        self.whole(dir, &mut st, false, &rows);
    }

    /// The server is going away and kills every group: the table is empty, and both files say so.
    pub fn forget(&self) {
        let Some(dir) = &self.dir else { return };
        let mut st = crate::proc::locked(&self.state);
        st.forgotten = true;
        self.whole(dir, &mut st, false, &[]);
    }

    /// [`Self::save`] for a keyed start's claim (K10): the file is written, synced, renamed and its directory synced,
    /// and how that came out is returned, so the start can refuse when the claim is not on disk. The claim is a whole
    /// write because it must be *synced* before anything is spawned, and the fold is the path that syncs; an appended
    /// record plus an `fsync` would do the same for less, and is the next change. A ledger that is not enabled keeps
    /// nothing across a restart, so there is nothing to lose: `Durable`.
    ///
    /// A named start with no key (`run` set, `keyed` false) claims its run (LG2-claim): the raised mark is one
    /// framed record appended to [`LOG`] and synced, which is cheaper than the table and as durable, before anything
    /// is spawned and before any client can see the run. A log that cannot be appended to (`repair`) takes the
    /// fold, which writes the marks whole.
    pub fn claim(
        &self,
        keyed: bool,
        run: Option<(&str, &str, u64)>,
        snapshot: impl FnOnce() -> Vec<Entry>,
    ) -> Persist {
        let Some(dir) = &self.dir else {
            return Persist::Durable;
        };
        let mut st = crate::proc::locked(&self.state);
        if st.forgotten {
            // A start that reached here as the server stopped: its claim is not kept, so it is refused.
            return Persist::Failed;
        }
        if let Some((scope, name, run)) = run {
            st.marks.raise(scope, name, run);
        }
        let forced = crate::fault::at("ledger_fold").is_some();
        let written = match crate::fault::at("claim_save").as_deref() {
            Some("full") => Err(std::io::ErrorKind::StorageFull.into()),
            Some(_) => Err(std::io::Error::other("injected claim fault")),
            None => match run {
                Some((scope, name, run)) if !keyed && !st.repair && !forced => {
                    self.append_mark(dir, &mut st, scope, name, run)
                }
                _ => {
                    let rows = snapshot();
                    st.marks.note(&rows);
                    self.fold(dir, &mut st, true, &rows)
                }
            },
        };
        match written {
            Ok(()) => Persist::Durable,
            Err(e) => {
                crate::log_warn!(
                    "cannot save a start's claim dir={} error={e}",
                    dir.display()
                );
                if e.kind() == std::io::ErrorKind::StorageFull {
                    Persist::DiskFull
                } else {
                    Persist::Failed
                }
            }
        }
    }

    /// One framed [`Record::Mark`], appended and synced (data, and the directory entry of a log made now).
    fn append_mark(
        &self,
        dir: &Path,
        st: &mut Log,
        scope: &str,
        name: &str,
        run: u64,
    ) -> std::io::Result<()> {
        let mut buf = Vec::new();
        let rec = Record::Mark {
            scope: scope.to_string(),
            name: name.to_string(),
            run,
        };
        frame(&mut buf, &rec).map_err(|()| std::io::Error::other("cannot frame a mark"))?;
        if let Err(e) = append(dir, st, &buf, true) {
            st.repair = true;
            return Err(e);
        }
        st.bytes += buf.len() as u64;
        Ok(())
    }

    /// The least a name's mark is (`logs::mark_floor`): raised when the ledger could not be read.
    pub fn floor(&self) -> u64 {
        crate::proc::locked(&self.state).floor
    }

    /// The saved jobs: none if there is no file, or it is not one of ours. The rows of [`FILE`] with the
    /// records of [`LOG`] applied over them, in the order the table had them — which is the order `list`
    /// answers in, so a restart never reorders a client's answer.
    pub fn load(&self) -> Vec<Entry> {
        let Some(dir) = &self.dir else {
            return Vec::new();
        };
        // Only a file that is not there is a fresh directory. One that cannot be read, or does not parse (an empty
        // one too), may have held marks: that is `lost`, never an empty table.
        let (bytes, mut file_bad) = match fs::read(dir.join(FILE)) {
            Ok(b) => (b, false),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (Vec::new(), false),
            Err(_) => (Vec::new(), true),
        };
        let file_missing = !file_bad && !dir.join(FILE).exists();
        let mut floor = 0;
        // A file that is absent or unreadable is not a table a log can sit on: the next write folds
        // instead. (A directory nothing has written yet takes its first change as a fold of a one-row
        // table, so from then on a log always sits on a file.)
        let mut unreadable = !dir.join(FILE).is_file();
        // `saved`: every run the files say existed, rows since removed included.
        let mut saved = Marks::default();
        let rows = match serde_json::from_slice::<File>(&bytes) {
            Ok(f) if f.version == VERSION => {
                floor = f.floor;
                for m in &f.marks {
                    saved.raise(&m.scope, &m.name, m.run);
                }
                f.jobs
            }
            _ if file_missing => Vec::new(),
            _ => {
                unreadable = true;
                file_bad = true;
                Vec::new()
            }
        };
        saved.note(&rows);
        let mut log_unreadable = false;
        let log = match fs::read(dir.join(LOG)) {
            Ok(raw) => Some(raw),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => {
                log_unreadable = true;
                unreadable = true;
                None
            }
        };
        let log_present = log.is_some();
        let mut st = Log {
            floor,
            len: bytes.len() as u64,
            crc: crc32(&bytes),
            table: bytes.len() as u64,
            ..Log::none()
        };
        let mut rows = Rows::of(rows, saved);
        // The records since it. Read even with `append` off: a log a previous run of this execd left
        // names changes this file does not have, and the first whole write puts them in it.
        if let Some(raw) = log {
            st.bytes = replay(&raw, (st.len, st.crc), &mut rows);
        }
        if crate::job_kernel::logs::ledger_lost(
            file_bad,
            file_missing,
            log_present,
            log_unreadable,
            rows.lost,
        ) {
            // Never silently lower (LG2-floor): the marks this ledger held may be gone, so every name counts on from
            // above any run it can have had, the wall clock in milliseconds, and the loss is counted and logged.
            let now = if cfg!(feature = "mut_floor_uses_seconds") {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs())
            } else {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
            };
            st.floor = crate::job_kernel::logs::floor_unreadable(floor, now);
            UNREADABLE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            crate::log_error!(
                "the jobs ledger cannot be read: run numbers of every name continue from {}, not from their marks dir={}",
                st.floor,
                dir.display()
            );
        }
        // A log whose records stop holding together (a cut-off last one) is folded at the next write:
        // appending after the fragment would leave every later record unreadable behind it.
        st.repair = if cfg!(feature = "mut_ledger_appends_past_tail") {
            unreadable
        } else {
            rows.repair || unreadable
        };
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
        rows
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
    fn whole(&self, dir: &Path, st: &mut Log, durable: bool, rows: &[Entry]) {
        if let Err(e) = self.fold(dir, st, durable, rows) {
            crate::log_warn!(
                "cannot save the jobs ledger dir={} error={e}",
                dir.display()
            );
            st.file = None;
            st.repair = true;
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
        let bytes = serde_json::to_vec(&FileRef {
            version: VERSION,
            jobs: rows,
            marks: st.marks.rows(),
            floor: st.floor,
        })
        .map_err(std::io::Error::other)?;
        let crc = crc32(&bytes);
        // Nothing to write: the file holds exactly these bytes and the log holds nothing, so the pair on
        // disk is the state that was just read — a restart that adopted nothing new, on a clean log. (Never
        // for a durable write: "the same bytes as last time" is not "on disk".)
        if !durable && !st.repair && st.bytes == 0 && st.len == bytes.len() as u64 && st.crc == crc
        {
            return Ok(());
        }
        // The table's bytes are on disk before the log that names them.
        // The directory is synced after the table's rename, whatever the caller asked: the log's rename follows and
        // carries the folded records' facts, and a host crash must not keep that rename without this one (the marks
        // of the old log would be in neither file).
        replace(dir, FILE, &bytes, true, true)?;
        // A test's crash between the two files (`fault.rs`): the table is renamed and the process is
        // gone before its log is, which is the one window the pair is not written as one step.
        if crate::fault::at("ledger_fold_crash").as_deref() == Some("exit") {
            std::process::exit(88);
        }
        st.file = None;
        st.bytes = 0;
        st.len = bytes.len() as u64;
        st.crc = crc;
        st.table = st.len;
        st.repair = false;
        st.base = rows
            .iter()
            .map(|e| ((e.scope.clone(), e.id.clone()), e.clone()))
            .collect();
        replace(dir, LOG, &header(st.len, crc)?, durable, durable)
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
    /// A record that was not a cut-off last one did not hold together: the acked marks after it are dropped.
    lost: bool,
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
            lost: false,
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
/// `rows.repair` says so, so the next write folds instead of appending past it. A record that is complete
/// but bad (a checksum or a body that does not hold) is a loss (`rows.lost`): acked marks may follow it.
fn replay(raw: &[u8], (len, crc): (u64, u32), rows: &mut Rows) -> u64 {
    let Some(nl) = raw.iter().position(|&b| b == b'\n') else {
        // No header: a log that cannot be read at all (an empty file is one that was made and never
        // used, which is not a repair).
        rows.repair = !raw.is_empty();
        return raw.len() as u64;
    };
    match serde_json::from_slice::<Head>(&raw[..nl]) {
        Ok(h)
            if h.version == LOG_VERSION
                && (cfg!(feature = "mut_ledger_ignores_base")
                    || (h.len == len && h.crc == crc)) => {}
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
        if n > RECORD_MAX {
            rows.repair = true;
            rows.lost = true;
            break;
        }
        if n > (raw.len() - start) as u64 {
            // A last record cut short: it was never acked, so nothing after it is lost.
            rows.repair = true;
            break;
        }
        let body = &raw[start..start + n as usize];
        if crc32(body) != want && !cfg!(feature = "mut_ledger_trusts_checksum") {
            rows.repair = true;
            rows.lost = true;
            break;
        }
        match serde_json::from_slice::<Record>(body) {
            Ok(Record::Put(e)) => rows.put(e),
            Ok(Record::Del { scope, id }) => rows.del(&scope, &id),
            Ok(Record::Mark { scope, name, run }) => rows.saved.raise(&scope, &name, run),
            Err(_) => {
                rows.repair = true;
                rows.lost = true;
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

/// [`LOG`]'s header: the file its records belong to, named by length and checksum, and a newline so the
/// records read on from it.
fn header(len: u64, crc: u32) -> std::io::Result<Vec<u8>> {
    let mut head = serde_json::to_vec(&Head {
        version: LOG_VERSION,
        len,
        crc,
    })
    .map_err(std::io::Error::other)?;
    head.push(b'\n');
    Ok(head)
}

/// Open the log for appending (once) and append `buf`. A log file that is not there is not recreated: a
/// log with no header is one nothing can read, so the caller folds instead (`st.repair`).
fn append(dir: &Path, st: &mut Log, buf: &[u8], durable: bool) -> std::io::Result<()> {
    if let Some(ms) = slow() {
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
    if st.file.is_none() {
        // A log that is not there is made, header first: a state directory nothing has written yet
        // (a first job, or one that ran with `append` off) gets its log at its first change.
        if !dir.join(LOG).exists() {
            replace(dir, LOG, &header(st.len, st.crc)?, durable, durable)?;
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
    // A test's torn tail (`fault.rs`): this record's first `n` bytes reach the file and the process is
    // gone, as a crash in the middle of the write leaves it.
    if let Some(n) = crate::fault::at("ledger_append_crash").and_then(|v| v.parse::<usize>().ok()) {
        let _ = f.write_all(&buf[..n.min(buf.len())]);
        let _ = f.sync_all();
        std::process::exit(87);
    }
    f.write_all(buf)?;
    if durable {
        f.sync_data()?;
    }
    Ok(())
}

/// A test's slow disk (`fault.rs`): every ledger write costs this long, on the thread that wrote it.
fn slow() -> Option<u64> {
    crate::fault::at("ledger_slow").and_then(|v| v.parse::<u64>().ok())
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
    if let Some(ms) = slow() {
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
    let tmp = dir.join(format!("{name}.tmp"));
    let _ = fs::remove_file(&tmp);
    let put = || -> std::io::Result<()> {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(bytes)?;
        // The bytes before the name: a crash leaves the old file or a whole new one, never a new name
        // over half a file.
        if sync_file {
            f.sync_all()?;
        }
        drop(f);
        fs::rename(&tmp, dir.join(name))?;
        if sync_dir && !cfg!(feature = "mut_ledger_replace_no_dir_fsync") {
            fs::File::open(dir)?.sync_all()?;
            #[cfg(test)]
            DIR_SYNCS.with(|c| c.set(c.get() + 1));
        }
        Ok(())
    };
    let r = put();
    if r.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    r
}

#[cfg(test)]
thread_local! {
    /// The syncs of a directory [`replace`] made on this thread: what a test counts.
    static DIR_SYNCS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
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

    /// A stop that ended every job leaves the ledger empty, and a save already on its way (a job's end
    /// seen after the stop's forget) does not put the table back. Red when `forget` does not close the
    /// ledger: the next execd would adopt a job the stop ended.
    #[test]
    fn a_save_after_the_stops_forget_leaves_the_ledger_empty() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::at(dir.path());
        ledger.save(|| vec![row("a")]);
        assert_eq!(ledger.load().len(), 1);
        ledger.forget();
        ledger.save(|| vec![row("a")]);
        ledger.save_whole(|| vec![row("a")]);
        assert_eq!(ledger.claim(true, None, || vec![row("a")]), Persist::Failed);
        assert!(Ledger::at(dir.path()).load().is_empty());
    }

    fn named(id: &str, name: &str, run: u64) -> Entry {
        let mut e = row(id);
        e.name = Some(name.into());
        e.run = run;
        e
    }

    /// A name's mark outlives its rows: saved by a record, folded into the file, and kept by the stop that
    /// empties the table. Red under `mut_mark_restart_forgets` (a load continues from the rows it holds).
    #[test]
    fn a_mark_outlives_the_rows_of_its_name() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::at(dir.path());
        ledger.save(|| vec![named("a", "web", 1)]);
        ledger.save(|| vec![named("b", "web", 2)]);
        // Run 2 was only ever a record of the log; its row is removed too.
        ledger.save(Vec::new);
        let l = Ledger::at(dir.path());
        assert!(l.load().is_empty());
        assert_eq!(l.marks(), [("s".to_string(), "web".to_string(), 2)]);
        // A fold writes the marks into the file; the stop keeps them.
        l.save_whole(Vec::new);
        l.forget();
        let l = Ledger::at(dir.path());
        assert!(l.load().is_empty());
        assert_eq!(l.marks(), [("s".to_string(), "web".to_string(), 2)]);
    }

    /// LG2-claim: a named start's mark is on disk when the claim returns, as a record appended to a log that sits
    /// on a file, with no save after it. Red under `mut_claim_skips_named` (the start never claims) in the
    /// binary's test; here the ledger's half: the claim alone is read back by a load.
    #[test]
    fn a_claimed_run_is_read_back_without_a_save() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::at(dir.path());
        ledger.load();
        // The first claim of a directory is a fold (no table to append to); the next is a record.
        assert_eq!(
            ledger.claim(false, Some(("s", "web", 1)), Vec::new),
            Persist::Durable
        );
        assert_eq!(
            ledger.claim(false, Some(("s", "web", 2)), Vec::new),
            Persist::Durable
        );
        let l = Ledger::at(dir.path());
        assert!(l.load().is_empty());
        assert_eq!(l.marks(), [("s".to_string(), "web".to_string(), 2)]);
    }

    /// LG2-floor: a table file that does not parse, is empty, or has a version this execd does not know is counted,
    /// and raises the floor to at least the wall clock; a mark is never read as lower. Red under
    /// `mut_corrupt_ledger_lowers`.
    #[test]
    fn a_ledger_that_cannot_be_read_raises_the_floor() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        for bad in [&b"{not json"[..], b"", br#"{"version":99,"jobs":[]}"#] {
            let dir = tempfile::tempdir().unwrap();
            let ledger = Ledger::at(dir.path());
            ledger.save(|| vec![named("a", "web", 5)]);
            ledger.save_whole(|| vec![named("a", "web", 5)]);
            std::fs::write(dir.path().join(FILE), bad).unwrap();
            let before = unreadable_total();
            let l = Ledger::at(dir.path());
            assert!(l.load().is_empty());
            assert!(unreadable_total() > before, "the loss is counted");
            assert!(
                l.floor() >= now,
                "the floor is the wall clock in milliseconds"
            );
            // The next write is a fold: the floor is on disk, and a clean load keeps it.
            assert_eq!(
                l.claim(false, Some(("s", "web", 6)), Vec::new),
                Persist::Durable
            );
            let again = Ledger::at(dir.path());
            let before = unreadable_total();
            again.load();
            assert_eq!(unreadable_total(), before, "a clean ledger is not counted");
            assert!(again.floor() >= now);
        }
    }

    fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }

    /// LG2-floor: a bad record in the middle of the log (a complete one whose checksum does not hold) drops the marks
    /// acked after it, so it is a loss: counted and the floor raised. A last record cut short is not. Red under
    /// `mut_ledger_bad_record_silent`.
    #[test]
    fn a_bad_record_mid_log_is_a_loss_and_a_cut_last_one_is_not() {
        let build = || {
            let dir = tempfile::tempdir().unwrap();
            let ledger = Ledger::at(dir.path());
            ledger.save_whole(|| vec![named("a", "web", 1)]);
            for run in 2..=4 {
                assert_eq!(
                    ledger.claim(false, Some(("s", "web", run)), Vec::new),
                    Persist::Durable
                );
            }
            dir
        };
        let dir = build();
        let log = dir.path().join(LOG);
        let mut raw = fs::read(&log).unwrap();
        let nl = raw.iter().position(|&b| b == b'\n').unwrap();
        raw[nl + 1 + 8] ^= 0xff; // the first record's body
        fs::write(&log, &raw).unwrap();
        let before = unreadable_total();
        let l = Ledger::at(dir.path());
        l.load();
        assert!(unreadable_total() > before, "the loss is counted");
        assert!(l.floor() >= now_ms(), "the floor is the wall clock");

        let dir = build();
        let log = dir.path().join(LOG);
        let raw = fs::read(&log).unwrap();
        fs::write(&log, &raw[..raw.len() - 3]).unwrap();
        let before = unreadable_total();
        let l = Ledger::at(dir.path());
        l.load();
        assert_eq!(
            unreadable_total(),
            before,
            "a cut-off last record is no loss"
        );
        assert_eq!(l.floor(), 0);
    }

    /// LG2-floor: a log with no table file means the state was lost: counted, floor raised. A fresh directory (no
    /// file, no log) is not a loss and has no floor. Red under `mut_ledger_log_no_file_silent`.
    #[test]
    fn a_log_without_its_file_is_a_loss_and_a_fresh_directory_is_not() {
        let fresh = tempfile::tempdir().unwrap();
        let before = unreadable_total();
        let l = Ledger::at(fresh.path());
        l.load();
        assert_eq!(unreadable_total(), before);
        assert_eq!(l.floor(), 0);

        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::at(dir.path());
        ledger.save_whole(|| vec![named("a", "web", 1)]);
        assert_eq!(
            ledger.claim(false, Some(("s", "web", 2)), Vec::new),
            Persist::Durable
        );
        fs::remove_file(dir.path().join(FILE)).unwrap();
        assert!(dir.path().join(LOG).exists());
        let before = unreadable_total();
        let l = Ledger::at(dir.path());
        l.load();
        assert!(unreadable_total() > before, "the loss is counted");
        assert!(l.floor() >= now_ms());
    }

    /// LG2-claim, host crash: the table's rename is followed by a sync of the directory, so the log's rename cannot
    /// persist without it. Red under `mut_ledger_replace_no_dir_fsync`.
    #[test]
    fn a_fold_syncs_the_directory_after_each_table_rename() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::at(dir.path());
        let syncs = || DIR_SYNCS.with(std::cell::Cell::get);
        let before = syncs();
        ledger.save_whole(|| vec![named("a", "web", 1)]);
        assert!(
            syncs() > before,
            "a whole write renamed the table without syncing its directory"
        );
        let before = syncs();
        ledger.forget();
        assert!(
            syncs() > before,
            "a forget renamed the table without syncing its directory"
        );
    }
}
