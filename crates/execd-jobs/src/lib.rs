//! The decisions of execd's job table (`execd::job_kernel`), as pure functions: which `(scope, id)` a start may take,
//! which jobs an operation sees, what state a job is in and what each event does to it, when a
//! signal is sent, when a job may leave the table, when a held job dies with its client, and where
//! an output read or a stream frame starts. The shell is `jobs.rs`.
//!
//! No I/O, no async, no clock (a time arrives in the event), no closure or trait object in a
//! decision, so a model checker calls exactly what production calls (`tests/job_model.rs`) and a
//! proof takes it as it is: every decision below is written inside `verus!`, so the function production runs is the one [Verus](https://github.com/verus-lang/verus) checks (see the README's Proven section). The table's storage is inside it too: a `Vec` of `(key, job)` that Verus checks (lookup, insert, take, scope), so no `HashMap` stands behind a proven decision. Outside it are only the accessors that reshape a field and the table's `Clone`, `Debug` and `Eq`. Production keeps two locks and the kernel follows them:
//!
//! - **the table's** (`Jobs::map`): [`Table`], the `(scope, id)` → job map: [`Table::admit`],
//!   [`Table::get`], [`Table::in_scope`], [`Table::insert`], [`Table::take`];
//! - **one job's** (`Job`'s mutex): [`State`], one job's state, changed only by [`step`], which
//!   returns the [`Act`] the shell performs under the same lock.
//!
//! Output is bytes in a ring owned by the shell; the kernel owns the offset arithmetic that must
//! hold whatever the ring does: `execd_ring::window` (where a read starts; the ring kernel's, R1) and [`follow`] (what a stream
//! sends next). What the job's processes do, and what a pump reads, is the shell's: it passes the
//! facts it observed in the event (`empty`).
//!
//! | event | decision |
//! |---|---|
//! | [`Table::admit`] | a key that is in the table is `Exists` (409); a free one is `Fresh` |
//! | [`Ev::Spawned`] | `Spawning` → `Running`; with a stop owed, also kills the group at once ([`Act::Kill`], S1) |
//! | [`Ev::ShellExit`] | `Running` → `Exited` (the shell is gone, its group lives); any other phase: nothing |
//! | [`Ev::GroupEmpty`] | `Running` or `Exited` → `Ended` once, with the code, signal and time; stdin closes; a callback is owed only if the job is not removed; an ended job never changes |
//! | [`Ev::Patch`] | `Held` → `Kept` (never back); `seen` is what the model has been shown |
//! | [`Ev::Taken`] | the table let the job go: `removed`, final; the shell drops its notifier and stdin |
//! | [`Ev::Push`] | a pump's bytes are stored unless the job is removed |
//! | [`Ev::Signal`] | a group is signalled only while the job is running and has a group (a number of an ended job may be reused) |
//! | [`Ev::Stop`] | `kill` stops what has not ended; a job still spawning has nothing to signal, so the stop is owed ([`State::stop_owed`], [`Act::StopOwed`]) and its spawn honours it (S1) |
//! | [`Ev::Remove`] | a job leaves only once its group is observed empty, or (for `remove`) once it has ended |
//! | [`bound`] | a stream goes on only with the job it attached to |
//! | [`Ev::Disconnect`] | a held job nobody kept, still running, dies with its client's connection; a kept one never does |
//!
//! There is no cap and no expiry: the agent bounds its jobs, and an ended job is freed only by an
//! explicit `remove`, `kill` with `remove` or `wipe` (see `ARCHITECTURE.md`). Mutations (cargo
//! features `mut_*`, used only by the model's red runs) each remove one guard.

// The code inside `verus!` takes the shapes Verus can prove (a `match` where `matches!` reads better, an
// explicit subtraction guard, a mutation's `cfg!` branch beside its twin); clippy's rewrites are not those.
#![allow(
    clippy::nonminimal_bool,
    clippy::len_zero,
    clippy::manual_range_contains,
    clippy::match_like_matches_macro,
    clippy::if_same_then_else,
    clippy::implicit_saturating_sub,
    clippy::single_match,
    clippy::collapsible_if,
    clippy::ptr_arg,
    non_shorthand_field_patterns
)]

use vstd::prelude::*;

pub mod fence;
pub mod keeper;
pub mod logs;
pub mod persist;
pub mod retire;
pub mod running;
pub mod tail;

verus! {

// ---------------------------------------------------------------------------------------------
// The table: its decisions, as functions of what the storage observed. The storage is below.
// ---------------------------------------------------------------------------------------------

/// Whether a start may take its key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admit {
    Fresh,
    /// The key is in the table: the id is the claim, so two starts of one id cannot both run.
    Exists,
}

/// J1: a key that is in the table (`present`) is `Exists`; a free one is `Fresh`. [`Table::admit`]
/// asks the storage whether the key is there and feeds the answer here.
pub fn admit(present: bool) -> (r: Admit)
    ensures
        present ==> r is Exists,
        !present ==> r is Fresh,
{
    if present && !cfg!(feature = "mut_start_overwrites") {
        Admit::Exists
    } else {
        Admit::Fresh
    }
}

/// J2: an entry is seen by an operation only if it is in the operation's scope (`same_scope`) and the
/// operation names its id (`named`). [`Table::in_scope`] feeds each entry's two facts here.
pub fn visible(same_scope: bool, named: bool) -> (r: bool)
    ensures
        r ==> same_scope,
        r == (same_scope && named),
{
    (same_scope || cfg!(feature = "mut_scope_ignored")) && named
}

/// Why a start is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The id is a job in the table, and the start's key is not the one that job was started under (or the start has
    /// no key): the id is the claim (J1). `409`, "the job exists".
    IdExists,
    /// The key was used for a different command: it names a job whose spec digest is not this start's. `409`,
    /// "the key was used for a different command".
    KeyReused,
}

/// What a start does.
#[verifier::allow(autoderive_clone_without_spec)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Begin {
    /// Run the job: take the id (and the key, if the start has one).
    Start,
    /// The key was already used for this very command: answer that job (its id), run nothing.
    Replay(String),
    Refuse(Refusal),
}

/// K1-K5: what a start does. `id_held` is whether the table has a job under the start's `(scope, id)`; `by_key` is
/// the ledger's record for the start's key in its scope, when the start has a key and the record names a job still in
/// the table: that job's id, and whether its stored spec digest is this start's. A start with no key, or whose key
/// the ledger has not seen, has `None`. [`Table::begin`] feeds both from the table and the ledger.
///
/// - K1: a key already used for this command is a replay of that job; it never starts a second one.
/// - K2: a key already used for another command is refused (`KeyReused`); it neither replays nor starts.
/// - K3 (the completeness half of K2's refusal and of J1's): a key the ledger has not seen, with a free id, always
///   starts; a key already used for this command always replays. A refusal clears: the same start with a fresh
///   key (or after the id's job is removed) is admitted.
/// - K4: a start with no key never replays and never answers `KeyReused`.
/// - K5: an id in the table with no key that names it is `IdExists`: a start under another key never takes a
///   running job's id.
pub fn start_decision(id_held: bool, by_key: Option<(String, bool)>) -> (r: Begin)
    ensures
        (by_key is Some && by_key->Some_0.1) ==> (r is Replay && r->Replay_0@ == by_key->Some_0.0@),
        (by_key is Some && !by_key->Some_0.1) ==> r == Begin::Refuse(Refusal::KeyReused),
        (by_key is None && id_held) ==> r == Begin::Refuse(Refusal::IdExists),
        (by_key is None && !id_held) ==> r is Start,
{
    match by_key {
        Some((id, same)) => {
            if same {
                if cfg!(feature = "mut_key_replay_starts") {
                    Begin::Start
                } else {
                    Begin::Replay(id)
                }
            } else if cfg!(feature = "mut_key_digest_ignored") {
                Begin::Replay(id)
            } else {
                Begin::Refuse(Refusal::KeyReused)
            }
        },
        None => {
            if id_held && !cfg!(feature = "mut_key_held_starts") {
                Begin::Refuse(Refusal::IdExists)
            } else if cfg!(feature = "mut_key_fresh_refused") {
                Begin::Refuse(Refusal::IdExists)
            } else {
                Begin::Start
            }
        },
    }
}

/// K6: a restarted execd keeps the start key's record of every job it brings back (running, or as it ended): a
/// retry of a start whose answer was lost across the restart replays, never starts a second job. A job `recover`
/// drops (it never had a group, or was removed) is not in the table, so its record goes with it.
pub open spec fn keeps_spec(how: Recovery) -> bool {
    !(how is Drop)
}

pub fn keeps_record(how: Recovery) -> (r: bool)
    ensures
        r == keeps_spec(how),
{
    match how {
        Recovery::Drop => false,
        Recovery::Adopt => true,
        Recovery::Restore => !cfg!(feature = "mut_key_forgotten_on_restart"),
    }
}

pub open spec fn unsaid_spec(how: Recovery, s: State, names_spool: bool) -> bool {
    how is Restore && s.phase is Ended && s.phase->Ended_code == -1i32 && !names_spool
}

/// L-gap: a job that comes back lost and whose row names no spool (a keyed start's claim, saved before the row
/// that names one: a crash came between) may have run and written, and nothing can say what. Its reader is told a
/// gap of unknown size, never a clean end. A start refused for want of its claim leaves no row to ask about.
pub fn loses_unsaid(how: Recovery, s: &State, names_spool: bool) -> (r: bool)
    ensures
        r == unsaid_spec(how, *s, names_spool),
{
    if cfg!(feature = "mut_claim_says_nothing_lost") {
        return false;
    }
    let lost = match s.phase {
        Phase::Ended { code, .. } => code == -1i32,
        _ => false,
    };
    match how {
        Recovery::Restore => lost && !names_spool,
        _ => false,
    }
}

/// L-out: a restarted execd keeps the output spool of every job it brings back, running (adopted) or as it
/// ended (restored, a job lost at a memory-loss wake included, code -1): its files are the job's output, read
/// through `logs` and history like any ended job's, until the retention drops it. Only a job `recover` drops has
/// its spool swept. Same shape as [`keeps_record`], but it decides what the sweep (`Spool::retain`) deletes.
pub fn keeps_spool(how: Recovery) -> (r: bool)
    ensures
        r == keeps_spec(how),
{
    match how {
        Recovery::Drop => false,
        Recovery::Adopt => true,
        Recovery::Restore => !cfg!(feature = "mut_lost_job_drops_output"),
    }
}

// ---------------------------------------------------------------------------------------------
// A keyed start's claim, its key's grammar, and the answer to a replay.
// ---------------------------------------------------------------------------------------------

/// What writing a keyed start's claim (its key, digest and id, in the ledger) came to. `Durable`: the claim is on
/// disk (written, synced, renamed, the directory synced), or there is no ledger, so nothing survives a restart to
/// be lost. `DiskFull` and `Failed`: it is not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Persist {
    Durable,
    DiskFull,
    Failed,
}

/// What a start does once its claim step is over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Launch {
    /// Spawn the job.
    Spawn,
    /// Refuse, spawning nothing (`507`): the claim could not be written for want of space.
    DiskFull,
    /// Refuse, spawning nothing (`500`): the claim could not be written.
    Failed,
}

/// NL1: whether a job's saved row says it has a callback wanted: it holds a target (`target`), or a
/// restart already dropped one and nobody has given another (`lost`). The target itself, its URL and
/// its token, is never saved.
pub fn notify_record(target: bool, lost: bool) -> (r: bool)
    ensures
        r == (target || lost),
{
    if cfg!(feature = "mut_restart_forgets_notify") {
        return false;
    }
    target || lost
}

/// NL2: whether a job still says its target was lost after a patch of its `notify`: a `keep` or a
/// `PATCH` that gives a target or clears it answers the loss; one that leaves `notify` alone does not.
pub fn notify_lost_after(lost: bool, patch: &Notify) -> (r: bool)
    ensures
        r == (lost && *patch is Keep),
{
    if cfg!(feature = "mut_keep_leaves_notify_lost") {
        return lost;
    }
    lost && matches!(patch, Notify::Keep)
}

/// K10, K16: whether a start spawns. `claim` is how its claim's write came out, `None` for a start with no key (it
/// has no claim to write).
///
/// - K10: a keyed start whose claim is not durable spawns nothing: it is refused, `507` for a full disk and `500`
///   otherwise. A crash after a spawn with no claim on disk would leave a process no restart can name, and the
///   retry would start a second one (K9's hole).
/// - K16 (K10's liveness partner): a start with no key, or whose claim is durable, always spawns. A refusal clears:
///   the retry, once the disk takes the claim again, starts.
pub fn launch(claim: Option<Persist>) -> (r: Launch)
    ensures
        (claim is Some && !(claim->Some_0 is Durable)) ==> !(r is Spawn),
        (claim is Some && claim->Some_0 is DiskFull) ==> r is DiskFull,
        (claim is Some && claim->Some_0 is Failed) ==> r is Failed,
        (claim is None || claim->Some_0 is Durable) ==> r is Spawn,
{
    match claim {
        None => Launch::Spawn,
        Some(Persist::Durable) => {
            if cfg!(feature = "mut_durable_claim_refused") { Launch::Failed } else { Launch::Spawn }
        },
        Some(Persist::DiskFull) => {
            if cfg!(feature = "mut_spawn_without_claim") { Launch::Spawn } else { Launch::DiskFull }
        },
        Some(Persist::Failed) => {
            if cfg!(feature = "mut_spawn_without_claim") { Launch::Spawn } else { Launch::Failed }
        },
    }
}

/// A byte of a start key: `[0-9A-Za-z._:-]`.
pub open spec fn key_byte_spec(b: u8) -> bool {
    (48 <= b && b <= 57) || (65 <= b && b <= 90) || (97 <= b && b <= 122) || b == 46 || b == 95 || b == 58 || b == 45
}

/// The longest start key, in bytes.
pub const KEY_MAX: usize = 128;

/// A key's byte, as the grammar says (K12, K13).
#[allow(clippy::manual_range_contains)] // the proof speaks of comparisons, not ranges
pub fn key_byte_ok(b: u8) -> (r: bool)
    ensures
        r == key_byte_spec(b),
{
    (48 <= b && b <= 57) || (65 <= b && b <= 90) || (97 <= b && b <= 122) || b == 46 || b == 95 || b == 58 || b == 45
}

/// K12, K13: whether a start's idempotency key is one. A key is 1 to 128 bytes of `[0-9A-Za-z._:-]`.
///
/// - K12: a key outside that is refused (`400`); it never reaches the ledger, the table or a spawn.
/// - K13 (K12's liveness partner, the completeness of the validator): a key inside it is never refused, so the
///   refusal clears by sending a valid key.
#[allow(clippy::len_zero)] // the proof speaks of `len()`
pub fn key_valid(k: &[u8]) -> (r: bool)
    ensures
        r ==> (1 <= k@.len() && k@.len() <= 128 && forall|j: int| 0 <= j < k@.len() ==> key_byte_spec(#[trigger] k@[j])),
        (1 <= k@.len() && k@.len() <= 128 && forall|j: int| 0 <= j < k@.len() ==> key_byte_spec(#[trigger] k@[j])) ==> r,
{
    if k.len() == 0 {
        return false;
    }
    if (k.len() > KEY_MAX && !cfg!(feature = "mut_bad_key_accepted"))
        || (k.len() == KEY_MAX && cfg!(feature = "mut_valid_key_refused"))
    {
        return false;
    }
    let mut i = 0;
    while i < k.len()
        invariant
            i <= k.len(),
            forall|j: int| 0 <= j < i ==> key_byte_spec(#[trigger] k@[j]),
        decreases k.len() - i,
    {
        if !key_byte_ok(k[i]) {
            return false;
        }
        i += 1;
    }
    true
}

/// How many times a replay polls for its job's group before it gives up.
pub const REPLAY_POLLS: u32 = 1000;

/// What a replay answers, one poll at a time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Replied {
    /// Answer with the job: its group (or, for an ended job, the answer it ended with).
    Answer,
    /// The original start has not spawned yet: look again.
    Wait,
    /// The wait ran out on a job that never started: `500`, "the job did not start".
    Refuse,
    /// The original start was called off before it spawned (its client left, or it failed) and its row and key
    /// are gone: this request starts the job, as if it were the first.
    Again,
}

/// K14, K15: what a replay does. `pgid` is the job's group (`0`: none yet), `ended` whether it has ended,
/// `removed` whether it was taken out of the table, `waited` how many polls the replay has made.
///
/// - K14: a job that has a group, or has ended (a restart found it claimed and never spawned), is answered with it
///   whatever else is true of it: the replay never says "did not start" of a job that did.
/// - K15 (the progress half): a replay waits only while the job is in the table with no group and the wait has not
///   run out (`waited < REPLAY_POLLS`, the ranking function), and it refuses only a job that never started: a
///   replay always ends, in an answer, a refusal or a start of its own.
/// - K17: a replay of a start that left the table without spawning starts the job itself: a client that left is no
///   failure of the one that asks again.
pub fn replay_poll(pgid: i32, ended: bool, removed: bool, waited: u32) -> (r: Replied)
    ensures
        (pgid != 0 || ended) ==> r is Answer,
        (pgid == 0 && !ended && removed) ==> r is Again,
        (pgid == 0 && !ended && !removed && waited >= REPLAY_POLLS) ==> r is Refuse,
        (pgid == 0 && !ended && !removed && waited < REPLAY_POLLS) ==> r is Wait,
{
    if cfg!(feature = "mut_replay_refuses_started") && removed {
        return Replied::Refuse;
    }
    if pgid != 0 || ended {
        Replied::Answer
    } else if removed && !cfg!(feature = "mut_replay_refuses_abandoned") {
        Replied::Again
    } else if removed {
        Replied::Refuse
    } else if waited >= REPLAY_POLLS && !cfg!(feature = "mut_replay_waits_forever") {
        Replied::Refuse
    } else {
        Replied::Wait
    }
}

// ---------------------------------------------------------------------------------------------
// One job's state.
// ---------------------------------------------------------------------------------------------

/// Where a job is in its life. One way only: `Spawning → Running → Exited → Ended` (`Exited` is
/// skipped when the group dies with the shell). The number of the group exists from `Running`.
#[verifier::allow(autoderive_clone_without_spec)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Phase {
    /// The entry holds its id; the process is not yet spawned.
    Spawning,
    Running {
        pgid: i32,
    },
    /// The shell is gone and its group lives on. `signal` is what killed the shell, if one did.
    Exited {
        pgid: i32,
        code: i32,
        signal: Option<i32>,
    },
    /// The group is empty. The code, signal and time are final.
    Ended {
        pgid: i32,
        code: i32,
        signal: Option<i32>,
        at: u64,
        /// The shell's exit was reported first (the group outlived it): a stream says so.
        shell_told: bool,
    },
    /// Ended, found so by a restart, with output not yet read: the end is withheld ([`withhold_end`]), since
    /// an end is told only with its final offset. [`Ev::Drained`] tells it. Never saved: the ledger's row is
    /// the end itself.
    Draining {
        pgid: i32,
        code: i32,
        signal: Option<i32>,
        at: u64,
        shell_told: bool,
    },
}

/// Who owns the job's life: a held start's connection, or the endpoint.
#[verifier::allow(autoderive_clone_without_spec)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Claim {
    /// A held start no one has kept: it dies with its connection.
    Held,
    /// `keep` (or a start that was not held) made it the endpoint's, for good.
    Kept {
        num: Option<u64>,
        kind: Option<String>,
    },
}

/// A terminal's size in cells.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Size {
    pub cols: u16,
    pub rows: u16,
}

/// The most columns or rows a terminal has (a curses program allocates the grid: 1 Mi cells at most).
pub const SIZE_MAX: u16 = 1024;

/// A size is inside the bounds: 1 to [`SIZE_MAX`] columns and rows.
pub open spec fn in_bounds(z: Size) -> bool {
    1 <= z.cols && z.cols <= 1024 && 1 <= z.rows && z.rows <= 1024
}

/// Whether a job has a terminal. `No` is fixed at birth; `Open` goes to `Gone` and never back.
#[verifier::allow(autoderive_clone_without_spec)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Term {
    /// Not a terminal: every existing path, unchanged.
    No,
    /// The terminal's keeper holds its master. `applied`: the last accepted size reached the master.
    Open { size: Size, applied: bool },
    /// The keeper is gone or the job ended: final. Input and resize are refused.
    Gone { size: Size },
}

/// One job's state. Changed only by [`step`] (and built by [`State::new`]).
#[verifier::allow(autoderive_clone_without_spec)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    pub phase: Phase,
    pub claim: Claim,
    /// How much output the model has been shown.
    pub seen: u64,
    /// Taken out of the table: its pumps and timers stop. Final.
    pub removed: bool,
    /// When it started (the shell's epoch seconds).
    pub started: u64,
    /// Its terminal, if it has one.
    pub term: Term,
    /// The job has a notify target (the latest `keep`'s, or a `PATCH`'s). The target itself is the shell's.
    pub notify: bool,
    /// A stop was asked while the job was spawning: it had no group to signal, so the stop is owed and its
    /// spawn answers it with a kill (S1). Only a `Stop` of a spawning job sets it, and the spawn discharges it
    /// (`Spawned` answers `Kill` and clears it), so it is true only while spawning.
    pub stop_owed: bool,
}

/// The state a job is read in: `read` and `list` name it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Named {
    Running,
    Exited,
    Ended,
}

/// How a job counts in the host's view of what is alive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Alive {
    No,
    Yes,
    /// Alive and the endpoint's.
    Kept,
}

/// The group's number: 0 while spawning.
pub open spec fn pgid_s(s: State) -> i32 {
    match s.phase {
        Phase::Spawning => 0,
        Phase::Running { pgid } => pgid,
        Phase::Exited { pgid, .. } => pgid,
        Phase::Ended { pgid, .. } => pgid,
        Phase::Draining { pgid, .. } => pgid,
    }
}

/// The code once the shell has exited, ended or not.
pub open spec fn shell_code_s(s: State) -> Option<i32> {
    match s.phase {
        Phase::Ended { code, shell_told, .. } => if shell_told { Some(code) } else { None },
        Phase::Exited { code, .. } => Some(code),
        Phase::Draining { code, shell_told, .. } => if shell_told { Some(code) } else { None },
        Phase::Spawning => None,
        Phase::Running { .. } => None,
    }
}

impl State {
    /// A job just entered the table: spawning, kept unless its start is held (and so `background`).
    pub fn new(started: u64, hold: bool, pty: Option<Size>) -> (s: State)
        requires
            pty is Some ==> in_bounds(pty.unwrap()),
        ensures
            s.phase is Spawning,
            hold <==> s.claim is Held,
            s.seen == 0,
            !s.removed,
            s.started == started,
            pty is None <==> s.term is No,
            pty is Some ==> s.term == (Term::Open { size: pty.unwrap(), applied: true }),
            !s.notify,
            !s.stop_owed,
    {
        State {
            phase: Phase::Spawning,
            claim: if hold {
                Claim::Held
            } else {
                Claim::Kept { num: None, kind: Some("background".to_string()) }
            },
            seen: 0,
            removed: false,
            started,
            term: match pty {
                None => Term::No,
                Some(size) => Term::Open { size, applied: true },
            },
            notify: false,
            stop_owed: false,
        }
    }

    /// The group's number: 0 while spawning.
    pub fn pgid(&self) -> (r: i32)
        ensures
            r == pgid_s(*self),
    {
        match &self.phase {
            Phase::Spawning => 0,
            Phase::Running { pgid } => *pgid,
            Phase::Exited { pgid, .. } => *pgid,
            Phase::Ended { pgid, .. } => *pgid,
            Phase::Draining { pgid, .. } => *pgid,
        }
    }

    pub fn ended(&self) -> (r: bool)
        ensures
            r == (self.phase is Ended),
    {
        match &self.phase {
            Phase::Ended { .. } => true,
            _ => false,
        }
    }

    pub fn draining(&self) -> (r: bool)
        ensures
            r == (self.phase is Draining),
    {
        match &self.phase {
            Phase::Draining { .. } => true,
            _ => false,
        }
    }

    pub fn kept(&self) -> (r: bool)
        ensures
            r == (self.claim is Kept),
    {
        match &self.claim {
            Claim::Kept { .. } => true,
            Claim::Held => false,
        }
    }

    /// `(state, code)` as `read` and `list` answer it: the code once there is one.
    pub fn named(&self) -> (r: (Named, Option<i32>))
        ensures
            (self.phase is Ended) == (r.0 is Ended),
            (self.phase is Exited || (self.phase is Draining && self.phase->Draining_shell_told)) == (r.0 is Exited),
            r.1 is Some <==> (self.phase is Ended || r.0 is Exited),
    {
        match &self.phase {
            Phase::Ended { code, .. } => (Named::Ended, Some(*code)),
            Phase::Exited { code, .. } => (Named::Exited, Some(*code)),
            Phase::Draining { code, shell_told, .. } => if *shell_told {
                (Named::Exited, Some(*code))
            } else {
                (Named::Running, None)
            },
            Phase::Spawning => (Named::Running, None),
            Phase::Running { .. } => (Named::Running, None),
        }
    }

    /// The signal that killed the shell, once the job has a code.
    pub fn signal(&self) -> Option<i32> {
        match &self.phase {
            Phase::Ended { signal, .. } => *signal,
            Phase::Exited { signal, .. } => *signal,
            Phase::Draining { signal, shell_told, .. } => if *shell_told { *signal } else { None },
            Phase::Spawning => None,
            Phase::Running { .. } => None,
        }
    }

    pub fn num(&self) -> Option<u64> {
        match &self.claim {
            Claim::Kept { num, .. } => *num,
            Claim::Held => None,
        }
    }

    /// The exit code of an ended job.
    pub fn end_code(&self) -> Option<i32> {
        match &self.phase {
            Phase::Ended { code, .. } => Some(*code),
            _ => None,
        }
    }

    /// The code once the shell has exited, ended or not.
    pub fn shell_code(&self) -> (r: Option<i32>)
        ensures
            r == shell_code_s(*self),
    {
        match &self.phase {
            Phase::Ended { code, shell_told, .. } => if *shell_told { Some(*code) } else { None },
            Phase::Exited { code, .. } => Some(*code),
            Phase::Draining { code, shell_told, .. } => if *shell_told { Some(*code) } else { None },
            Phase::Spawning => None,
            Phase::Running { .. } => None,
        }
    }

    /// When it ended (the shell's epoch seconds), 0 until then.
    pub fn ended_at(&self) -> u64 {
        match &self.phase {
            Phase::Ended { at, .. } => *at,
            _ => 0,
        }
    }

    /// Whether the job counts as alive (a job with no group yet does not).
    pub fn alive(&self) -> (r: Alive)
        ensures
            (self.phase is Ended || self.removed || pgid_s(*self) == 0) ==> r is No,
            !(self.phase is Ended || self.removed || pgid_s(*self) == 0) ==> (r is Kept <==> self.claim is Kept),
            r is Yes ==> (!(self.phase is Ended) && !self.removed && pgid_s(*self) != 0 && self.claim is Held),
    {
        if self.ended() || self.removed || self.pgid() == 0 {
            Alive::No
        } else if self.kept() {
            Alive::Kept
        } else {
            Alive::Yes
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Events and `step`.
// ---------------------------------------------------------------------------------------------

/// What happened to a job.
#[verifier::allow(autoderive_clone_without_spec)]
#[derive(Clone, Debug)]
pub enum Ev {
    /// The process is spawned; its group is `pgid`.
    Spawned { pgid: i32 },
    /// A withheld end's output is all read, or declared lost: tell the end.
    Drained,
    /// The processes an accepted stop was to end are gone, none surviving: nothing is owed it.
    Stopped,
    /// A restart adopted the job: a stop accepted before it, and not carried out, is owed still.
    Resume,
    /// The shell exited and its group is not empty.
    ShellExit { code: i32, signal: Option<i32> },
    /// The group is empty and the pumps have drained: the end is observable. `now` is the shell's
    /// epoch seconds.
    GroupEmpty {
        code: i32,
        signal: Option<i32>,
        now: u64,
    },
    /// One change of a job's attributes, whole: `keep` (the job is the endpoint's), `seen` (the offset
    /// the model has been shown) and `notify` (keep, set or clear its target) land together or not at
    /// all, so a `seen` can never drop a `notify` and neither of two concurrent patches is lost. The RPC's
    /// `keep` is a patch with `Set` or `Clear`, its `seen` one with `Keep`.
    Patch {
        keep: Option<Keeping>,
        seen: Option<u64>,
        notify: Notify,
    },
    /// The table let the job go.
    Taken,
    /// A pump has bytes for the ring.
    Push,
    /// `signal` names the job.
    Signal,
    /// `kill`, `wipe` or a `DELETE` names the job. `mark_ok`: the request's mark (if it named one) is this
    /// incarnation's, decided with this job's mark under the same lock as the stop (K2).
    Stop { mark_ok: bool },
    /// `remove` (`ended_counts`) or `kill`/`wipe` with remove names the job. `empty`: its group was
    /// observed empty.
    Remove { empty: bool, ended_counts: bool },
    /// The connection of a held start (`hold`) or an attach ended before the job did.
    Disconnect { hold: bool },
    /// `resize`: the size asked for (the shell hands it over as it came; `step` refuses one outside the bounds).
    Resize { size: Size },
    /// The terminal's keeper is gone (its connection closed with no job end).
    Hangup,
}

/// What a patch does to the job's notify target: leave it (the field is absent), set it, or clear it (`null`).
#[verifier::allow(autoderive_clone_without_spec)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Notify {
    Keep,
    Set,
    Clear,
}

/// What a patch's `keep` makes of the job: the endpoint's, with its number and kind.
#[verifier::allow(autoderive_clone_without_spec)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Keeping {
    pub num: Option<u64>,
    pub kind: Option<String>,
}

/// Why a signal or a stop did nothing (K3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Unsent {
    /// The job has ended: its group's number may name another process now.
    Ended,
    /// The job has no group yet (it is spawning): there is nothing to signal.
    Absent,
}

/// What the shell does, under the job's lock.
#[verifier::allow(autoderive_clone_without_spec)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Act {
    Nothing,
    /// Put the pump's bytes in the ring.
    Store,
    /// The job is removed: the pump stops.
    Discard,
    /// Signal the job's group (and marked strays) with the signal asked for.
    Signal,
    /// Stop the job's processes (`SIGTERM`, then `SIGKILL` after the grace).
    Stop,
    /// A stop of a job still spawning: it has no group to signal, so the stop is recorded as owed
    /// ([`State::stop_owed`]) and the spawn kills the group (S1). The shell waits for the job to end.
    StopOwed,
    /// `SIGKILL` the job's group: its client left and nobody kept it. `marked`: every process that
    /// carries the job's mark goes too (a terminal's whole session), not only the first group.
    Kill {
        pgid: i32,
        marked: bool,
    },
    /// Set the terminal's size on its keeper.
    Resize {
        size: Size,
    },
    /// The job may leave the table.
    Take,
    /// Close the job's stdin; a callback is owed for the change unless the job is removed.
    Ended {
        notify: bool,
        /// Close the terminal (its keeper's connection): the job is over.
        close_term: bool,
    },
    /// The shell's own exit is observable: a callback is owed.
    Exited,
    /// Drop the job's notifier, close its stdin (and its terminal, if it was open).
    Release {
        close_term: bool,
    },
    /// A patch recorded. `feed`: it touched `notify`, so notify's kernel is fed the
    /// job's `notify` as it is now (an earlier proof in flight is abandoned or replaced).
    Patched { feed: bool },
    /// A `signal` or `stop` that reached nothing, and why. Never silent (K3).
    Refused { why: Unsent },
    /// A stop that named another incarnation's mark: nothing was stopped (K2).
    Mismatch,
}

/// How far a job is on its one way: `Spawning` 0, `Running` 1, `Exited` 2, `Ended` 3.
pub open spec fn phase_rank(p: Phase) -> int {
    match p {
        Phase::Spawning => 0,
        Phase::Running { .. } => 1,
        Phase::Exited { .. } => 2,
        Phase::Draining { .. } => 3,
        Phase::Ended { .. } => 4,
    }
}

/// `remove` may take the job: it has ended and the operation counts an ended job, or it has a group
/// observed empty (J7, L1).
pub open spec fn removable(old: State, ev: Ev) -> bool {
    ev is Remove && ((ev->Remove_ended_counts && old.phase is Ended)
        // D3: a withheld end's processes are gone, whatever its group's number names now.
        || old.phase is Draining
        // K9: an end with no group (a start a restart answered as lost) has no process to observe.
        || (old.phase is Ended && pgid_s(old) == 0)
        || (pgid_s(old) != 0 && ev->Remove_empty))
}

/// K1: a job's notify target after a patch: `Keep` leaves it, `Set` gives it, `Clear` takes it.
pub open spec fn notify_after(had: bool, n: Notify) -> bool {
    match n {
        Notify::Keep => had,
        Notify::Set => true,
        Notify::Clear => false,
    }
}

/// The job's processes are gone: its end is told, or withheld.
pub open spec fn over(p: Phase) -> bool {
    p is Ended || p is Draining
}

/// The end a withheld end tells.
pub open spec fn told(p: Phase) -> Phase {
    match p {
        Phase::Draining { pgid, code, signal, at, shell_told } => Phase::Ended { pgid, code, signal, at, shell_told },
        _ => p,
    }
}

/// D1: an end a restart found (`s` ended) with output not yet read (`unread`) is withheld; nothing else is
/// touched. What it withholds is exactly the end ([`told`]), so [`Ev::Drained`] gives the job back.
pub fn withhold_end(s: &mut State, unread: bool)
    ensures
        unread && old(s).phase is Ended ==> final(s).phase is Draining,
        !(unread && old(s).phase is Ended) ==> *final(s) == *old(s),
        told(final(s).phase) == told(old(s).phase),
        *final(s) == (State { phase: final(s).phase, ..*old(s) }),
{
    if unread && !cfg!(feature = "mut_end_told_before_output") {
        if let Phase::Ended { pgid, code, signal, at, shell_told } = s.phase {
            s.phase = Phase::Draining { pgid, code, signal, at, shell_told };
        }
    }
}

/// What `step` promises about the job's life: J4 (an ended job never changes), one way only, final
/// `removed`, `Kept` never back to `Held` (J6), and each phase change is its own event's.
pub open spec fn post_life(old: State, ev: Ev, s: State) -> bool {
    // J4: ended is final (code, signal, time and shell_told included).
    &&& (old.phase is Ended ==> s.phase == old.phase)
    // S1, S2: an accepted stop stays owed until it is carried out or the job's end is seen: the spawn of a
    // spawning job answers it, and a restart that adopts the job carries it out again. Only an accepted stop
    // owes one.
    &&& (s.stop_owed == ((old.stop_owed
        && !(ev is GroupEmpty && (old.phase is Running || old.phase is Exited))
        && !(ev is Stopped && !(old.phase is Spawning)))
        || (ev is Stop && ev->Stop_mark_ok && !over(old.phase))))
    &&& phase_rank(old.phase) <= phase_rank(s.phase)
    &&& (s.phase != old.phase ==> (ev is Spawned || ev is ShellExit || ev is GroupEmpty || ev is Drained))
    // D2: a withheld end is told only by `Drained`, and exactly as it was withheld.
    &&& (old.phase is Draining && ev is Drained ==> s.phase == told(old.phase))
    &&& (old.phase is Draining && !(ev is Drained) ==> s.phase == old.phase)
    &&& (!(old.phase is Draining) && ev is Drained ==> s.phase == old.phase)
    &&& (s.phase is Draining ==> old.phase is Draining)
    &&& (old.phase is Spawning && ev is Spawned ==> s.phase == (Phase::Running { pgid: ev->Spawned_pgid }))
    &&& (!(old.phase is Spawning) && ev is Spawned ==> s.phase == old.phase)
    &&& (old.phase is Running && ev is ShellExit ==> s.phase == (Phase::Exited {
        pgid: pgid_s(old),
        code: ev->ShellExit_code,
        signal: ev->ShellExit_signal,
    }))
    &&& (!(old.phase is Running) && ev is ShellExit ==> s.phase == old.phase)
    &&& ((old.phase is Running || old.phase is Exited) && ev is GroupEmpty ==> s.phase == (Phase::Ended {
        pgid: pgid_s(old),
        code: ev->GroupEmpty_code,
        signal: ev->GroupEmpty_signal,
        at: ev->GroupEmpty_now,
        shell_told: old.phase is Exited,
    }))
    &&& ((old.phase is Spawning) && ev is GroupEmpty ==> s.phase == old.phase)
    // removed is final, and only `Taken` sets it.
    &&& (old.removed ==> s.removed)
    &&& (s.removed != old.removed ==> ev is Taken)
    &&& (ev is Taken ==> s.removed)
    // `Kept` never goes back; only a `Patch` with a `keep` changes the claim.
    &&& (old.claim is Kept ==> s.claim is Kept)
    &&& (s.claim != old.claim ==> (ev is Patch && ev->Patch_keep is Some))
    &&& (ev is Patch && ev->Patch_keep is Some ==> s.claim == (Claim::Kept {
        num: ev->Patch_keep->Some_0.num,
        kind: ev->Patch_keep->Some_0.kind,
    }))
    // The offset moves only by a `Patch` that carries one; the start time never changes.
    &&& (ev is Patch ==> s.seen == (match ev->Patch_seen { Some(o) => o, None => old.seen }))
    &&& (!(ev is Patch) ==> s.seen == old.seen)
    &&& s.started == old.started
    // K1: the notify target changes only by a `Patch`, exactly as it says: a `Keep` leaves it (a `seen`
    // never drops it), `Set` and `Clear` give it and take it, whatever else the patch carries.
    &&& (!(ev is Patch) ==> s.notify == old.notify)
    &&& (ev is Patch ==> s.notify == notify_after(old.notify, ev->Patch_notify))
    // T: a job's terminal is fixed at birth (`No`), `Open` goes to `Gone` and never back, and it is
    // `Gone` only by a hangup, the job's end or its removal. Its size changes only by a `Resize`
    // inside the bounds, and the size of a `Gone` terminal is the one it had.
    &&& (old.term is No <==> s.term is No)
    &&& (old.term is Gone ==> s.term == old.term)
    &&& (s.term is Gone && !(old.term is Gone) ==> (ev is Hangup || ev is Taken
        || (ev is GroupEmpty && (old.phase is Running || old.phase is Exited))))
    &&& (old.term is Open && !(s.term is Gone) ==> s.term is Open)
    &&& ((old.term is Open && (ev is Hangup || ev is Taken
        || (ev is GroupEmpty && (old.phase is Running || old.phase is Exited)))) ==> s.term == (Term::Gone {
        size: old.term->Open_size,
    }))
    &&& (old.term is Open && s.term is Open && s.term->Open_size != old.term->Open_size
        ==> (ev is Resize && in_bounds(ev->Resize_size) && !(old.phase is Ended)
        && s.term->Open_size == ev->Resize_size))
    // T1-live: a resize inside the bounds of an open terminal whose job has not ended is recorded at
    // exactly the size asked, and `applied` at once if the job runs.
    &&& (ev is Resize && in_bounds(ev->Resize_size) && old.term is Open && !(old.phase is Ended)
        ==> s.term == (Term::Open { size: ev->Resize_size, applied: !(old.phase is Spawning) }))
    // The spawn applies a size recorded while spawning.
    &&& (ev is Spawned && old.phase is Spawning && old.term is Open ==> s.term == (Term::Open {
        size: old.term->Open_size,
        applied: true,
    }))
    &&& (!(ev is Resize) && !(ev is Spawned) && old.term is Open && !(s.term is Gone) ==> s.term == old.term)
}

/// What `step` tells the shell to do: J3 (a removed job's pump is discarded and its end owes no
/// callback), J6 (a kept job never dies with a client), J7 (a job leaves only with its group
/// observed empty), J8 (no signal to an ended job's group), and the completeness halves L1 (an
/// ended job can be removed) that say the refusal clears.
pub open spec fn post_act(old: State, ev: Ev, act: Act) -> bool {
    // J3: nothing is stored for a removed job, and its end owes no callback.
    &&& (ev is Push ==> ((act is Discard) <==> old.removed))
    &&& (ev is Push ==> ((act is Store) <==> !old.removed))
    &&& (ev is Taken ==> act == (Act::Release { close_term: old.term is Open }))
    &&& ((old.phase is Running || old.phase is Exited) && ev is GroupEmpty
        ==> act == (Act::Ended { notify: !old.removed, close_term: old.term is Open }))
    &&& (over(old.phase) && ev is GroupEmpty ==> act is Nothing)
    &&& (old.phase is Spawning && ev is GroupEmpty ==> act is Nothing)
    // D2: telling a withheld end owes what an end owes.
    &&& (old.phase is Draining && ev is Drained ==> act == (Act::Ended { notify: !old.removed, close_term: false }))
    &&& (!(old.phase is Draining) && ev is Drained ==> act is Nothing)
    &&& (old.phase is Running && ev is ShellExit ==> act is Exited)
    &&& (!(old.phase is Running) && ev is ShellExit ==> act is Nothing)
    // K1: a patch owes notify's kernel a feed exactly when it touched `notify`: a patch that leaves the
    // target alone leaves its proof of reach alone too (the keep of a job whose target stays is no new proof).
    &&& (ev is Patch ==> act == (Act::Patched { feed: !(ev->Patch_notify is Keep) }))
    // J6: only a held start's connection, with nobody having kept the job, and the job still
    // running, kills; a kept job never dies with a client.
    &&& (act is Kill ==> ((ev is Disconnect && ev->Disconnect_hold && old.claim is Held
        && !over(old.phase) && act->Kill_pgid == pgid_s(old))
        || (ev is Spawned && old.phase is Spawning && old.stop_owed && act->Kill_pgid == ev->Spawned_pgid)))
    // S1: the spawn of a job whose stop is owed kills its group at once, the group and every process that
    // carries its mark: the job never runs on.
    &&& (ev is Spawned && old.phase is Spawning && old.stop_owed
        ==> act == (Act::Kill { pgid: ev->Spawned_pgid, marked: true }))
    // T9: a held job nobody kept dies whole with its client: the group and every process that
    // carries its mark; a terminal's session is one such (a shell puts each command in a group of its own).
    &&& (act is Kill ==> act->Kill_marked)
    &&& (ev is Disconnect ==> ((act is Kill) <==> (ev->Disconnect_hold && old.claim is Held
        && !over(old.phase))))
    &&& (old.claim is Kept && ev is Disconnect ==> !(act is Kill))
    // J7 and L1: `Take` exactly when the job may leave; an ended job always may (when `remove`
    // counts it), whatever its group's number names now.
    &&& (act is Take ==> removable(old, ev))
    &&& (ev is Remove ==> ((act is Take) <==> removable(old, ev)))
    &&& (ev is Remove && ev->Remove_ended_counts && old.phase is Ended ==> act is Take)
    // J8: a group is signalled only while the job has one and has not ended.
    &&& (act is Signal ==> (ev is Signal && !over(old.phase) && pgid_s(old) != 0))
    &&& (ev is Signal ==> ((act is Signal) <==> (!over(old.phase) && pgid_s(old) != 0)))
    // K3: a signal that reaches nothing says why: the job ended, or it has no group yet.
    &&& (ev is Signal && !(act is Signal) ==> act == (Act::Refused {
        why: if over(old.phase) { Unsent::Ended } else { Unsent::Absent },
    }))
    // K2: a stop is of the incarnation named: another's mark stops nothing (and says so), whatever its
    // phase; this one's stops unless it has ended, and then says why.
    &&& (ev is Stop && !ev->Stop_mark_ok ==> act is Mismatch)
    // S1: a stop of a spawning job has no group to signal: it is owed, not refused and not lost.
    &&& (ev is Stop && ev->Stop_mark_ok ==> (if over(old.phase) {
        act == (Act::Refused { why: Unsent::Ended })
    } else if old.phase is Spawning {
        act is StopOwed
    } else {
        act is Stop
    }))
    &&& (act is Stop ==> ((ev is Stop && ev->Stop_mark_ok && !(old.phase is Spawning)) || ev is Resume))
    // S2: an adopted job with a stop owed is stopped, and no other is by a restart.
    &&& (ev is Resume ==> ((act is Stop) <==> (old.stop_owed && (old.phase is Running || old.phase is Exited))))
    &&& (act is StopOwed ==> (ev is Stop && ev->Stop_mark_ok && old.phase is Spawning))
    &&& (act is Mismatch ==> (ev is Stop && !ev->Stop_mark_ok))
    &&& (act is Refused ==> (ev is Signal || ev is Stop))
    // T1: a resize reaches a terminal only while its job has not ended and its terminal is open; the
    // spawn applies one recorded while spawning, and a running job's resize is applied at once.
    &&& (act is Resize ==> ((ev is Resize || ev is Spawned) && !(old.phase is Ended) && old.term is Open
        && (ev is Resize ==> (act->Resize_size == ev->Resize_size && in_bounds(ev->Resize_size)
        && !(old.phase is Spawning)))))
    &&& (ev is Resize && in_bounds(ev->Resize_size) && old.term is Open
        && (old.phase is Running || old.phase is Exited) ==> act == (Act::Resize { size: ev->Resize_size }))
    &&& (ev is Spawned && old.phase is Spawning && old.term is Open && !old.term->Open_applied && !old.stop_owed
        ==> act == (Act::Resize { size: old.term->Open_size }))
    &&& (ev is Spawned && old.phase is Spawning && old.term is Open && old.term->Open_applied && !old.stop_owed
        ==> act is Nothing)
}

/// T14: what a `resize` to `z` does to a job, as a spec: an open terminal of a job that has not ended
/// takes a size inside the bounds, applied at once if the job runs; any other resize changes nothing.
pub open spec fn resized(old: State, z: Size) -> State {
    if old.term is Open && !(old.phase is Ended) && in_bounds(z) {
        State { term: Term::Open { size: z, applied: !(old.phase is Spawning) }, ..old }
    } else {
        old
    }
}

/// T14: what the shell does for that resize: set the size on the keeper, once the job runs.
pub open spec fn resize_act(old: State, z: Size) -> Act {
    if old.term is Open && !(old.phase is Ended) && in_bounds(z) && !(old.phase is Spawning) {
        Act::Resize { size: z }
    } else {
        Act::Nothing
    }
}

/// T14, idempotence: a resize asked twice is a resize asked once: the second leaves the job exactly as
/// the first did, and tells the shell the very same thing (the size, again: it is the terminal's own
/// `TIOCSWINSZ`, so a program that changed its own window size is put back).
pub proof fn lemma_resize_idempotent(s: State, z: Size)
    ensures
        resized(resized(s, z), z) == resized(s, z),
        resize_act(resized(s, z), z) == resize_act(s, z),
{
}

/// Apply `ev` to `s` and say what to do. Total: an event that does not fit the phase changes
/// nothing. Time arrives in the event.
pub fn step(s: &mut State, ev: Ev) -> (act: Act)
    ensures
        post_life(*old(s), ev, *final(s)),
        post_act(*old(s), ev, act),
        ev is Resize ==> (*final(s) == resized(*old(s), ev->Resize_size)
            && act == resize_act(*old(s), ev->Resize_size)),
{
    match ev {
        Ev::Spawned { pgid } => {
            if let Phase::Spawning = s.phase {
                if cfg!(feature = "mut_spawn_never_runs") {
                    return Act::Nothing;
                }
                s.phase = Phase::Running { pgid };
                // S1: a stop asked while the job was spawning is answered now: kill the group, whatever else.
                let owed = s.stop_owed && !cfg!(feature = "mut_stop_owed_dropped");
                if let Term::Open { size, applied } = s.term {
                    s.term = Term::Open { size, applied: true };
                    if !applied && !owed {
                        return Act::Resize { size };
                    }
                }
                if owed {
                    return Act::Kill { pgid, marked: true };
                }
            }
            Act::Nothing
        },
        Ev::ShellExit { code, signal } => {
            if let Phase::Running { pgid } = s.phase {
                s.phase = Phase::Exited { pgid, code, signal };
                Act::Exited
            } else {
                Act::Nothing
            }
        },
        Ev::Stopped => {
            if let Phase::Spawning = s.phase {
            } else {
                s.stop_owed = false;
            }
            Act::Nothing
        },
        Ev::Resume => {
            let adopted = match s.phase {
                Phase::Running { .. } | Phase::Exited { .. } => true,
                _ => false,
            };
            if adopted && s.stop_owed && !cfg!(feature = "mut_stop_forgotten_on_restart") {
                Act::Stop
            } else {
                Act::Nothing
            }
        },
        Ev::Drained => {
            if let Phase::Draining { pgid, code, signal, at, shell_told } = s.phase {
                s.phase = Phase::Ended { pgid, code, signal, at, shell_told };
                Act::Ended { notify: !s.removed, close_term: false }
            } else {
                Act::Nothing
            }
        },
        Ev::GroupEmpty { code, signal, now } => {
            let (pgid, shell_told) = match s.phase {
                Phase::Running { pgid } => (pgid, false),
                Phase::Exited { pgid, .. } => (pgid, true),
                Phase::Ended { pgid, shell_told, .. } => {
                    if !cfg!(feature = "mut_end_rewritten") {
                        return Act::Nothing;
                    }
                    (pgid, shell_told)
                },
                Phase::Spawning => return Act::Nothing,
                Phase::Draining { .. } => return Act::Nothing,
            };
            s.phase = Phase::Ended { pgid, code, signal, at: now, shell_told };
            // The job is over: no stop is owed it.
            s.stop_owed = false;
            let mut close_term = false;
            if let Term::Open { size, .. } = s.term {
                if !cfg!(feature = "mut_end_keeps_terminal") {
                    s.term = Term::Gone { size };
                    close_term = true;
                }
            }
            Act::Ended { notify: !s.removed, close_term }
        },
        Ev::Patch { keep, seen, notify } => {
            let feed = !matches!(notify, Notify::Keep)
                || cfg!(feature = "mut_patch_feeds_a_bare_keep") && keep.is_some();
            if let Some(Keeping { num, kind }) = keep {
                s.claim = Claim::Kept { num, kind };
            }
            if let Some(o) = seen {
                s.seen = o;
            }
            s.notify = match notify {
                Notify::Keep => s.notify && !(cfg!(feature = "mut_patch_drops_notify") && seen.is_some()),
                Notify::Set => true,
                Notify::Clear => false,
            };
            Act::Patched { feed }
        },
        Ev::Taken => {
            s.removed = true;
            let mut close_term = false;
            if let Term::Open { size, .. } = s.term {
                if !cfg!(feature = "mut_end_keeps_terminal") {
                    s.term = Term::Gone { size };
                    close_term = true;
                }
            }
            Act::Release { close_term }
        },
        Ev::Push => {
            if s.removed {
                Act::Discard
            } else {
                Act::Store
            }
        },
        Ev::Signal => {
            let gone = s.ended() || s.draining();
            let running = !gone && s.pgid() != 0;
            if running || cfg!(feature = "mut_signal_ended") && s.pgid() != 0 {
                Act::Signal
            } else if gone != cfg!(feature = "mut_refusal_reason_swapped") {
                Act::Refused { why: Unsent::Ended }
            } else {
                Act::Refused { why: Unsent::Absent }
            }
        },
        Ev::Stop { mark_ok } => {
            if !mark_ok && !cfg!(feature = "mut_stop_ignores_mark") {
                Act::Mismatch
            } else if s.ended() || s.draining() {
                Act::Refused { why: Unsent::Ended }
            } else if let Phase::Spawning = s.phase {
                s.stop_owed = true;
                Act::StopOwed
            } else {
                s.stop_owed = true;
                Act::Stop
            }
        },
        Ev::Remove { empty, ended_counts } => {
            let ended = ended_counts && s.ended() && !cfg!(feature = "mut_ended_not_removable");
            let lost = s.ended() && s.pgid() == 0 && !cfg!(feature = "mut_lost_job_not_removable");
            if ended || lost || s.draining() || (s.pgid() != 0 && empty) || cfg!(feature = "mut_remove_live") {
                Act::Take
            } else {
                Act::Nothing
            }
        },
        Ev::Disconnect { hold } => {
            let kept = s.kept() && !cfg!(feature = "mut_disconnect_kills_kept");
            if hold && !kept && !s.ended() && !s.draining() {
                let terminal = match s.term {
                    Term::No => false,
                    _ => true,
                };
                Act::Kill { pgid: s.pgid(), marked: !(terminal && cfg!(feature = "mut_pty_kill_group_only")) }
            } else {
                Act::Nothing
            }
        },
        Ev::Resize { size } => {
            if cfg!(feature = "mut_resize_ended") && s.ended() {
                if let Term::Gone { .. } = s.term {
                    return Act::Resize { size };
                }
            }
            if let Term::Open { .. } = s.term {
                let ok = size.cols >= 1 && size.cols <= SIZE_MAX && size.rows >= 1 && size.rows <= SIZE_MAX;
                if (ok || cfg!(feature = "mut_size_unbounded"))
                    && (!s.ended() || cfg!(feature = "mut_resize_ended"))
                {
                    let running = match s.phase {
                        Phase::Spawning => false,
                        _ => true,
                    };
                    if cfg!(feature = "mut_resize_lost_while_spawning") && !running {
                        return Act::Nothing;
                    }
                    let again = match s.term {
                        Term::Open { size: z, applied } => applied && z.cols == size.cols && z.rows == size.rows,
                        _ => false,
                    };
                    // `mut_resize_not_idempotent`: a size the terminal already has is recorded as not applied.
                    s.term = Term::Open { size, applied: running && !(cfg!(feature = "mut_resize_not_idempotent") && again) };
                    return if running { Act::Resize { size } } else { Act::Nothing };
                }
            }
            Act::Nothing
        },
        Ev::Hangup => {
            if let Term::Open { size, .. } = s.term {
                if !cfg!(feature = "mut_hangup_keeps_terminal") {
                    s.term = Term::Gone { size };
                }
            }
            Act::Nothing
        },
    }
}

/// The ranking function of the end's progress: the fair steps a job still needs to end.
/// `Spawning` needs the spawn and the group's emptying (2), `Running` and `Exited` the emptying
/// (1), `Ended` none (0).
pub open spec fn end_rank(p: Phase) -> int {
    match p {
        Phase::Spawning => 2,
        Phase::Running { .. } => 1,
        Phase::Exited { .. } => 1,
        Phase::Draining { .. } => 1,
        Phase::Ended { .. } => 0,
    }
}

/// The fair events of a job's life, the ones its own process and supervisor deliver: the spawn
/// returning, and the group being observed empty. (F1: the supervisor always delivers them: a group
/// empties and the pumps drain, which the environment does and the kernel cannot force.)
pub open spec fn fair_end(old: State, ev: Ev) -> bool {
    (old.phase is Spawning && ev is Spawned)
    || ((old.phase is Running || old.phase is Exited) && ev is GroupEmpty)
    // F4: the read of a withheld end's output finishes: it gives up on what it cannot read (TR5).
    || (old.phase is Draining && ev is Drained)
}

/// L1, the end half: every fair step lowers `end_rank` (strictly, until zero), so a job ends in at
/// most two fair steps, and zero is exactly `Ended`; once ended, `post_act` says `remove` takes it
/// whatever the group's number names, and J4 says it stays ended until removed.
pub proof fn lemma_end_progress(old: State, ev: Ev, s: State, act: Act)
    requires
        post_life(old, ev, s),
        post_act(old, ev, act),
        fair_end(old, ev),
    ensures
        end_rank(s.phase) < end_rank(old.phase),
        end_rank(old.phase) <= 2,
        end_rank(s.phase) == 0 <==> s.phase is Ended,
{
}

/// The ranking function of a recorded resize: 1 while the last accepted size has not reached the
/// master, 0 once it has (and for a job with no open terminal).
pub open spec fn resize_rank(t: Term) -> int {
    match t {
        Term::Open { applied, .. } => if applied { 0int } else { 1int },
        _ => 0int,
    }
}

/// T1-live, progress: a size recorded while the job was spawning is applied by the spawn, the one
/// fair step (F1: the supervisor delivers `Spawned`), which lowers `resize_rank` to zero and tells the
/// shell to resize at exactly the size recorded. A job whose stop is owed is killed by that spawn instead
/// (S1): it never runs, so no size is owed to it.
pub proof fn lemma_resize_progress(old: State, ev: Ev, s: State, act: Act)
    requires
        post_life(old, ev, s),
        post_act(old, ev, act),
        old.phase is Spawning && ev is Spawned,
        old.term is Open && !old.term->Open_applied,
        !old.stop_owed,
    ensures
        resize_rank(s.term) < resize_rank(old.term),
        act == (Act::Resize { size: old.term->Open_size }),
        s.term == (Term::Open { size: old.term->Open_size, applied: true }),
{
}

// ---------------------------------------------------------------------------------------------
// A restart of execd: what each job in the saved table becomes.
// ---------------------------------------------------------------------------------------------

/// What a restarted execd does with one saved job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovery {
    /// The job is not in the table: it never had a group, or it was removed.
    Drop,
    /// The job is in the table with its group still running; a supervisor watches the group.
    Adopt,
    /// The job is in the table as it ended, with the status the kernel returned.
    Restore,
}

/// What a restart does about processes it cannot find by their group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sweep {
    /// Nothing: the job's group is known, or it never ran.
    Nothing,
    /// Signal `KILL` to every process that carries the job's mark. A keyed start's intent has no group: if its
    /// spawn happened and its group's save did not, the process can be found only by its mark.
    KillMarked,
}

/// The exit code of a job whose shell's status no one saw: the shell was reparented when execd
/// died, and a process that is not our child gives no status. The same `-1` a lost status is
/// everywhere else in execd (`Proc::wait`).
pub const LOST_CODE: i32 = -1;

/// What a restarted execd learns of a job's terminal from its keeper: not a terminal, the keeper
/// answered at `size`, or it did not (gone), with the shell's status if the keeper wrote it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keeper {
    /// The saved job has no terminal.
    NotTerminal,
    /// The keeper accepted the connection (its peer was checked) and said its size.
    Answered { size: Size },
    /// Nobody answered: the keeper is gone. `status` is the shell's `(code, signal)` if it wrote one.
    Silent { status: Option<(i32, Option<i32>)> },
}

/// The terminal a job has once recovery adopted it: open only if its keeper answered, else hung up.
pub open spec fn term_adopted(t: Term, k: Keeper) -> Term {
    match t {
        Term::No => Term::No,
        Term::Gone { size } => Term::Gone { size },
        Term::Open { size, .. } => match k {
            Keeper::Answered { size: ks } => Term::Open { size: ks, applied: true },
            _ => Term::Gone { size },
        },
    }
}

/// The terminal a job has once recovery ended it: hung up.
pub open spec fn term_closed(t: Term) -> Term {
    match t {
        Term::Open { size, .. } => Term::Gone { size },
        _ => t,
    }
}

/// The shell's status a keeper left, if it did.
pub open spec fn keeper_status(k: Keeper) -> Option<(i32, Option<i32>)> {
    match k {
        Keeper::Silent { status } => status,
        _ => None,
    }
}

/// R6: the shell status of a job this execd did not wait for: what its row saved, else what the process
/// that started it left in the job's spool, else none, and only then is it lost.
///
/// S6: a job a stop of execd killed (`stopped`) with no status anywhere has the lost one from the start: it is
/// never said to be running, even while its end is withheld for output still to be read (D1).
pub fn adopted_status(row: Option<(i32, Option<i32>)>, left: Option<(i32, Option<i32>)>, stopped: bool) -> (r: Option<(i32, Option<i32>)>)
    ensures
        row is Some ==> r == row,
        row is None && left is Some ==> r == left,
        row is None && left is None && stopped ==> r == Some((LOST_CODE, None::<i32>)),
        row is None && left is None && !stopped ==> r is None,
{
    match row {
        Some(s) => Some(s),
        None => {
            let left = if cfg!(feature = "mut_adopted_status_lost") { None } else { left };
            match left {
                Some(s) => Some(s),
                None => if stopped { Some((LOST_CODE, None)) } else { None },
            }
        },
    }
}

/// R3b: whether a saved job's processes can still be running: only if the machine is the boot that saved
/// them (`same_boot`) and the OS finds them (`os_alive`). A different boot (a sandbox woken from a memory-loss
/// sleep boots again) kills every process, and its group numbers are free to be anyone's, so the OS's answer
/// about a group of another boot is never believed.
///
/// S6: nor are the processes of a row a stop of execd wrote (`stopped`): that stop killed every group, so a
/// job whose end it did not see is lost, never running.
pub fn alive_in_boot(same_boot: bool, stopped: bool, os_alive: bool) -> (r: bool)
    ensures
        r == (same_boot && !stopped && os_alive),
        !same_boot ==> !r,
        stopped ==> !r,
{
    let stopped = stopped && !cfg!(feature = "mut_stopped_job_adopted");
    let same_boot = same_boot || cfg!(feature = "mut_recover_trusts_other_boot");
    same_boot && !stopped && os_alive
}

/// R1-R5: what a saved job (`s`, as [`step`] left it and the ledger wrote it) becomes when execd
/// starts again. `alive` is what the OS says: some process of the job's group, or carrying its
/// mark, is still running. `keeper` is what its terminal's keeper said (`NotTerminal` for a job
/// with none). `now` is the shell's epoch seconds.
///
/// - R1: an ended job comes back as it ended: its code, signal and time are exactly what was saved,
///   whatever the OS says now (the group number of an ended job may belong to another process).
/// - R2: a job whose group is alive is adopted as saved: its phase and its shell's saved status stay.
/// - R3: a job whose group is gone ends at once, with its shell's saved status, else the status its
///   keeper wrote (a terminal's), else [`LOST_CODE`]: never a status no one saw.
/// - R3b ([`alive_in_boot`]): a job saved under another boot of the machine is gone, whatever the OS says of its
///   group number: the processes did not outlive the boot, and the number may be another job's now. The caller
///   passes `alive_in_boot(..)` as `alive`; a group of another boot is never adopted nor signalled.
/// - R4: a job that never had a group, or was removed, is not in the table.
/// - R5 ([`lemma_recover_idempotent`]): recovering what recovery returned changes nothing (a
///   restart during a restart).
/// - T6: an adopted terminal is open exactly when its keeper answered, at the size the keeper says;
///   one whose keeper did not answer is hung up, and a recovered job that ended has no open terminal.
/// - K11: a saved intent with no group, a keyed start's claim or an unfenced start's row (F6), answers
///   `KillMarked`, whatever the OS saw, and nothing else does: nothing that carries the intent's mark outlives the
///   restart, so no process runs that no job names.
pub fn recover(s: State, alive: bool, keeper: Keeper, now: u64, keyed: bool) -> (r: (State, Recovery, Sweep))
    ensures
        s.phase is Ended ==> (r.1 is Restore && r.0 == State { term: term_closed(s.term), ..s }),
        // A withheld end is never saved; given one, it is the end it withholds.
        s.phase is Draining ==> (r.1 is Restore && r.0 == State { phase: told(s.phase), term: term_closed(s.term), ..s }),
        (!s.removed && (s.phase is Running || s.phase is Exited) && alive) ==> (r.1 is Adopt && r.0 == State {
            term: term_adopted(s.term, keeper),
            ..s
        }),
        (!s.removed && s.phase is Running && !alive) ==> (r.1 is Restore && r.0 == State {
            phase: Phase::Ended {
                pgid: pgid_s(s),
                code: match keeper_status(keeper) { Some((c, _)) => c, None => -1i32 },
                signal: match keeper_status(keeper) { Some((_, g)) => g, None => None },
                at: now,
                shell_told: false,
            },
            term: term_closed(s.term),
            stop_owed: false,
            ..s
        }),
        (!s.removed && s.phase is Exited && !alive) ==> (r.1 is Restore && r.0 == State {
            phase: Phase::Ended {
                pgid: pgid_s(s),
                code: s.phase->Exited_code,
                signal: s.phase->Exited_signal,
                at: now,
                shell_told: true,
            },
            term: term_closed(s.term),
            stop_owed: false,
            ..s
        }),
        ((s.phase is Spawning && !keyed) || (s.removed && !over(s.phase))) ==> r.1 is Drop,
        // K9: the saved intent of a keyed start that never got its group (a crash between the claim and the spawn's
        // save) comes back as a job that ended with the lost status: in the table, never spawning again, its key's
        // record kept (`keeps_record`). The retry replays it; no restart sequence runs the command twice.
        (s.phase is Spawning && keyed && !s.removed) ==> (r.1 is Restore && r.0 == State {
            phase: Phase::Ended { pgid: 0i32, code: -1i32, signal: None, at: now, shell_told: false },
            term: term_closed(s.term),
            ..s
        }),
        (s.phase is Spawning && !s.removed) <==> r.2 is KillMarked,
        r.1 is Drop || r.0.claim == s.claim,
        r.1 is Drop || r.0.seen == s.seen,
        r.1 is Drop || r.0.started == s.started,
        r.1 is Drop || pgid_s(r.0) == pgid_s(s),
        r.1 is Adopt ==> (r.0.phase is Running || r.0.phase is Exited),
        r.1 is Restore ==> r.0.phase is Ended,
        // T6: a terminal is never opened by recovery except by its keeper's answer; nothing recovered
        // that ended has one open; no terminal appears for a job that had none.
        r.1 is Restore ==> !(r.0.term is Open),
        r.1 is Adopt && r.0.term is Open ==> (keeper is Answered && s.term is Open),
        s.term is No ==> r.0.term is No,
{
    let State { phase, claim, seen, removed, started, term, notify, stop_owed } = s;
    // K11: the intent's process, if its spawn happened and its group's save did not, is found by its mark.
    let sweep = if !removed && matches!(phase, Phase::Spawning) && !cfg!(feature = "mut_orphan_survives") {
        Sweep::KillMarked
    } else {
        Sweep::Nothing
    };
    let adopted = match term {
        Term::No => Term::No,
        Term::Gone { size } => Term::Gone { size },
        Term::Open { size, .. } => match keeper {
            Keeper::Answered { size: ks } => {
                if cfg!(feature = "mut_recover_hangs_up_live_terminal") {
                    Term::Gone { size }
                } else {
                    Term::Open { size: ks, applied: true }
                }
            },
            Keeper::Silent { .. } => {
                if cfg!(feature = "mut_recover_opens_silent_terminal") {
                    Term::Open { size, applied: true }
                } else {
                    Term::Gone { size }
                }
            },
            Keeper::NotTerminal => Term::Gone { size },
        },
    };
    let closed = match term {
        Term::Open { size, .. } => Term::Gone { size },
        t => t,
    };
    let (lost_code, lost_signal) = match keeper {
        Keeper::Silent { status: Some((c, g)) } => {
            if cfg!(feature = "mut_recover_drops_status") { (-1i32, None) } else { (c, g) }
        },
        _ => (-1i32, None),
    };
    match phase {
        Phase::Spawning => {
            if keyed && !removed && !cfg!(feature = "mut_intent_respawns") {
                (
                    State {
                        phase: Phase::Ended { pgid: 0i32, code: -1i32, signal: None, at: now, shell_told: false },
                        claim,
                        seen,
                        removed,
                        started,
                        term: closed,
                        notify,
                        stop_owed,
                    },
                    Recovery::Restore,
                    sweep,
                )
            } else {
                (State { phase: Phase::Spawning, claim, seen, removed, started, term, notify, stop_owed }, Recovery::Drop, sweep)
            }
        },
        Phase::Ended { pgid, code, signal, at, shell_told } => (
            State { phase: Phase::Ended { pgid, code, signal, at, shell_told }, claim, seen, removed, started, term: closed, notify, stop_owed },
            if cfg!(feature = "mut_recover_reends_ended") && !alive {
                Recovery::Drop
            } else {
                Recovery::Restore
            },
            Sweep::Nothing,
        ),
        Phase::Draining { pgid, code, signal, at, shell_told } => (
            State { phase: Phase::Ended { pgid, code, signal, at, shell_told }, claim, seen, removed, started, term: closed, notify, stop_owed },
            Recovery::Restore,
            Sweep::Nothing,
        ),
        Phase::Running { pgid } => {
            if removed {
                (State { phase: Phase::Running { pgid }, claim, seen, removed, started, term, notify, stop_owed }, Recovery::Drop, Sweep::Nothing)
            } else if (alive && !cfg!(feature = "mut_recover_drops_live")) || cfg!(feature = "mut_recover_adopts_gone") {
                (State { phase: Phase::Running { pgid }, claim, seen, removed, started, term: adopted, notify, stop_owed }, Recovery::Adopt, Sweep::Nothing)
            } else {
                (
                    State {
                        phase: Phase::Ended { pgid, code: lost_code, signal: lost_signal, at: now, shell_told: false },
                        claim,
                        seen,
                        removed,
                        started,
                        term: closed,
                        notify,
                        stop_owed: false,
                    },
                    Recovery::Restore,
                    Sweep::Nothing,
                )
            }
        },
        Phase::Exited { pgid, code, signal } => {
            if removed {
                (State { phase: Phase::Exited { pgid, code, signal }, claim, seen, removed, started, term, notify, stop_owed }, Recovery::Drop, Sweep::Nothing)
            } else if (alive && !cfg!(feature = "mut_recover_drops_live")) || cfg!(feature = "mut_recover_adopts_gone") {
                (State { phase: Phase::Exited { pgid, code, signal }, claim, seen, removed, started, term: adopted, notify, stop_owed }, Recovery::Adopt, Sweep::Nothing)
            } else {
                let kept = !cfg!(feature = "mut_recover_forgets_shell_status");
                (
                    State {
                        phase: Phase::Ended {
                            pgid,
                            code: if kept { code } else { -1 },
                            signal: if kept { signal } else { None },
                            at: now,
                            shell_told: true,
                        },
                        claim,
                        seen,
                        removed,
                        started,
                        term: closed,
                        notify,
                        stop_owed: false,
                    },
                    Recovery::Restore,
                    Sweep::Nothing,
                )
            }
        },
    }
}

/// [`recover`]'s answer as a spec, for [`lemma_recover_idempotent`].
pub open spec fn recover_spec(s: State, alive: bool, keeper: Keeper, now: u64, keyed: bool) -> (State, Recovery) {
    match s.phase {
        Phase::Spawning => {
            if keyed && !s.removed {
                (State { phase: Phase::Ended { pgid: 0i32, code: -1i32, signal: None, at: now, shell_told: false }, term: term_closed(s.term), ..s }, Recovery::Restore)
            } else {
                (s, Recovery::Drop)
            }
        },
        Phase::Ended { .. } => (State { term: term_closed(s.term), ..s }, Recovery::Restore),
        Phase::Draining { .. } => (State { phase: told(s.phase), term: term_closed(s.term), ..s }, Recovery::Restore),
        Phase::Running { pgid } => {
            if s.removed {
                (s, Recovery::Drop)
            } else if alive {
                (State { term: term_adopted(s.term, keeper), ..s }, Recovery::Adopt)
            } else {
                (
                    State {
                        phase: Phase::Ended {
                            pgid,
                            code: match keeper_status(keeper) { Some((c, _)) => c, None => -1i32 },
                            signal: match keeper_status(keeper) { Some((_, g)) => g, None => None },
                            at: now,
                            shell_told: false,
                        },
                        term: term_closed(s.term),
                        stop_owed: false,
                        ..s
                    },
                    Recovery::Restore,
                )
            }
        },
        Phase::Exited { pgid, code, signal } => {
            if s.removed {
                (s, Recovery::Drop)
            } else if alive {
                (State { term: term_adopted(s.term, keeper), ..s }, Recovery::Adopt)
            } else {
                (State { phase: Phase::Ended { pgid, code, signal, at: now, shell_told: true }, term: term_closed(s.term), stop_owed: false, ..s }, Recovery::Restore)
            }
        },
    }
}

/// R5: what [`recover`] put in the table as ended recovers to itself, whatever the OS says the second
/// time and whenever it is asked: a restart during a restart changes nothing.
pub proof fn lemma_recover_idempotent(s: State, alive: bool, keeper: Keeper, now: u64, alive2: bool, keeper2: Keeper, now2: u64, keyed: bool)
    requires
        recover_spec(s, alive, keeper, now, keyed).1 is Restore,
    ensures
        recover_spec(recover_spec(s, alive, keeper, now, keyed).0, alive2, keeper2, now2, keyed) == recover_spec(s, alive, keeper, now, keyed),
{
}

/// K9: no restart sequence yields two spawns for one key. A keyed intent (a start that wrote its claim and key
/// before the spawn) that is still `Spawning` when execd stops comes back `Restore`d and not `Spawning`, so no
/// `Spawned` event can reach it, and `keeps_spec` says its key's record comes back with it (K6): the retry is a
/// replay (K1), never a `Start`. A restart during the restart changes nothing (R5). Whatever the OS said at each
/// restart, and however many there are.
pub proof fn lemma_keyed_intent_never_respawns(s: State, alive: bool, keeper: Keeper, now: u64, alive2: bool, keeper2: Keeper, now2: u64)
    requires
        s.phase is Spawning,
        !s.removed,
    ensures
        recover_spec(s, alive, keeper, now, true).1 is Restore,
        !(recover_spec(s, alive, keeper, now, true).0.phase is Spawning),
        keeps_spec(recover_spec(s, alive, keeper, now, true).1),
        recover_spec(recover_spec(s, alive, keeper, now, true).0, alive2, keeper2, now2, true) == recover_spec(s, alive, keeper, now, true),
{
}

// ---------------------------------------------------------------------------------------------
// A terminal's keeper: who may talk to it, who answered, and what a start that cannot have one says.
// ---------------------------------------------------------------------------------------------

/// A socket peer's credentials, as `SO_PEERCRED` read them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerCred {
    pub uid: u32,
    pub pid: i32,
}

/// Who a socket's peer must be: this `uid`, and this `pid` if one is expected (`None`: any process of
/// that uid; the keeper knows its execd's uid, execd knows its keeper's pid too).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Expected {
    pub uid: u32,
    pub pid: Option<i32>,
}

/// Whether to talk to a socket's peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Peer {
    Admit,
    Refuse,
}

/// The property of [`admit_peer`], as a spec.
pub open spec fn peer_ok(cred: Option<PeerCred>, e: Expected) -> bool {
    cred is Some && cred.unwrap().uid == e.uid && (e.pid is None || e.pid.unwrap() == cred.unwrap().pid)
}

/// P1: a peer is admitted exactly when its credentials were read, its uid is the expected one and, where
/// a pid is expected, it is that pid. Whatever else (a failed read, another uid, another pid) is
/// refused: fail closed. The keeper (accepting execd) and execd (connecting to its keeper) both ask.
/// P1-live (completeness, the partner of every refusal): a peer that is the expected one is always
/// admitted ([`lemma_admit_peer_complete`]), so a refusal of an impostor never turns the right peer away.
pub fn admit_peer(cred: Option<PeerCred>, expected: Expected) -> (r: Peer)
    ensures
        r is Admit <==> peer_ok(cred, expected),
{
    if cfg!(feature = "mut_admit_any_peer") {
        return Peer::Admit;
    }
    match cred {
        Some(c) => {
            if c.uid == expected.uid && match expected.pid {
                Some(p) => p == c.pid,
                None => true,
            } {
                Peer::Admit
            } else {
                Peer::Refuse
            }
        },
        None => Peer::Refuse,
    }
}

/// P1-live: the expected peer satisfies [`peer_ok`] (so [`admit_peer`] admits it).
pub proof fn lemma_admit_peer_complete(cred: PeerCred, e: Expected)
    requires
        cred.uid == e.uid,
        e.pid is None || e.pid.unwrap() == cred.pid,
    ensures
        peer_ok(Some(cred), e),
{
}

/// The keeper protocol's version, which the keeper's `Ready` says and execd knows.
pub const KEEPER_VERSION: u8 = 1;

/// What answered execd's connect to a terminal's keeper: whom it was (`peer`) and, if it was admitted
/// and spoke, its `Ready` (protocol version and size).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reply {
    pub peer: Peer,
    pub ready: Option<(u8, Size)>,
}

/// T6a: what a restarted execd learns of a saved job's terminal. A job with none is `NotTerminal`; one
/// with a terminal is `Answered` (at the size its keeper said) exactly when its keeper answered, as the
/// peer execd expected (admitted) and in a version execd knows; every other case is `Silent`, with the
/// status the dead keeper left (`status`). So [`recover`]'s T6 (an adopted terminal is open only if its
/// keeper answered) is a statement about the peer's answer, not about the shell's reading of it.
pub fn keeper_of(has_term: bool, reply: Option<Reply>, status: Option<(i32, Option<i32>)>) -> (r: Keeper)
    ensures
        !has_term ==> r is NotTerminal,
        has_term ==> (r is Answered <==> (reply is Some && reply.unwrap().peer is Admit
            && reply.unwrap().ready is Some && reply.unwrap().ready.unwrap().0 == KEEPER_VERSION)),
        r is Answered ==> r->Answered_size == reply.unwrap().ready.unwrap().1,
        has_term && !(r is Answered) ==> r == (Keeper::Silent { status }),
{
    if !has_term {
        return Keeper::NotTerminal;
    }
    if let Some(Reply { peer, ready: Some((version, size)) }) = reply {
        let admitted = match peer {
            Peer::Admit => true,
            Peer::Refuse => false,
        };
        if (admitted && version == KEEPER_VERSION) || cfg!(feature = "mut_keeper_answer_unchecked") {
            return Keeper::Answered { size };
        }
    }
    Keeper::Silent { status }
}

/// Why a start of a terminal does not go on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PtyBegin {
    /// It goes on.
    Go,
    /// No pseudo-terminal is free (503): retry once one is.
    NoPty,
    /// The terminal could not be started (500).
    Failed,
}

/// The exit status of a keeper that found no pseudo-terminal to open.
pub const NO_PTY_EXIT: i32 = 124;

/// The property of [`pty_cap`], as a spec.
pub open spec fn cap_refuses(open: u64, max: Option<u64>) -> bool {
    max is Some && open > max.unwrap()
}

/// Q1: a start is refused `NoPty` (503) exactly when a cap on open terminals is set and the terminals
/// open, the start's own included, are more than it. Never `Failed`.
pub fn pty_cap(open: u64, max: Option<u64>) -> (r: PtyBegin)
    ensures
        r is NoPty <==> cap_refuses(open, max),
        r is Go <==> !cap_refuses(open, max),
{
    match max {
        Some(m) => if open > m && !cfg!(feature = "mut_pty_cap_ignored") { PtyBegin::NoPty } else { PtyBegin::Go },
        None => PtyBegin::Go,
    }
}

/// Q1-live: each open terminal's end lowers the refusal's rank until it is zero, which is exactly no
/// refusal: a retried start is admitted once enough terminals have ended (F4: an open terminal ends,
/// by its job's end or its hangup; the ranking function is how many must).
pub open spec fn cap_rank(open: u64, max: u64) -> int {
    if open > max { open as int - max as int } else { 0int }
}

pub proof fn lemma_pty_cap_progress(open: u64, max: u64)
    requires
        cap_refuses(open, Some(max)),
    ensures
        cap_rank(open, max) > 0,
        cap_rank((open - 1) as u64, max) < cap_rank(open, max),
        cap_rank((open - 1) as u64, max) == 0 ==> !cap_refuses((open - 1) as u64, Some(max)),
{
}

/// Q1: a keeper that ended before it answered, with this exit code, is `NoPty` (503) when the code is
/// [`NO_PTY_EXIT`] (it found no pseudo-terminal to open) and `Failed` (500) otherwise; never `Go`. The
/// completeness half: the code that means "no pty" is always 503 (`code == Some(124)`).
pub fn keeper_ended(code: Option<i32>) -> (r: PtyBegin)
    ensures
        r is NoPty <==> code == Some(NO_PTY_EXIT),
        r is Failed <==> code != Some(NO_PTY_EXIT),
{
    if code == Some(NO_PTY_EXIT) && !cfg!(feature = "mut_keeper_no_pty_is_500") {
        PtyBegin::NoPty
    } else {
        PtyBegin::Failed
    }
}

// ---------------------------------------------------------------------------------------------
// Where output goes, and what a shutdown does to each group.
// ---------------------------------------------------------------------------------------------

/// What a process group belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// A one-shot or streamed command: its client's connection is its life.
    Command,
    /// A job: it outlives the request that started it, and a restart of execd.
    Job,
}

/// Where a process's standard output and error go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sink {
    /// A pipe execd reads: it dies with execd's end of it, and a write after that is `SIGPIPE`.
    Pipe,
    /// A spool file that outlives execd and that execd reads from an offset. A process that is not a
    /// terminal reaches it through a pipe the job's keeper copies (`execd::pipes`); it never holds the
    /// file, which a `>` through `/proc` would truncate.
    Spool,
}

/// S1, S2: where a group's output goes. A job's is its spool file, never a pipe whose reader is
/// execd (a job that writes after execd restarted would die of `SIGPIPE`); a command's is a pipe,
/// which ends with its client.
pub fn output_sink(kind: Kind) -> (s: Sink)
    ensures
        kind is Job ==> s is Spool,
        kind is Command ==> s is Pipe,
{
    match kind {
        Kind::Job => if cfg!(feature = "mut_job_output_pipe") { Sink::Pipe } else { Sink::Spool },
        Kind::Command => if cfg!(feature = "mut_command_output_spool") { Sink::Spool } else { Sink::Pipe },
    }
}

/// Where a job's spool files live. Both places are under the jobs directory (a disk the operator
/// chose); there is no variant for the ledger's state directory (tmpfs in a sandbox, where 8 MiB per
/// job would be RAM), so a spool cannot be put there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Root {
    /// The directory that outlives this execd, which a ledger's spools need: a restart finds a spool
    /// there by the path the ledger names.
    Stable,
    /// This execd's own directory, which goes with it.
    PerServer,
}

/// S7: where a job's spool lives. With a ledger, the stable directory (a restart finds the spool by
/// its recorded path); without one, this server's own (nothing could find a spool later).
pub fn spool_root(ledger: bool) -> (r: Root)
    ensures
        ledger ==> r is Stable,
        !ledger ==> r is PerServer,
{
    if ledger {
        if cfg!(feature = "mut_ledger_spool_per_server") { Root::PerServer } else { Root::Stable }
    } else if cfg!(feature = "mut_unledgered_spool_stable") {
        Root::Stable
    } else {
        Root::PerServer
    }
}

/// Why execd is stopping: `SIGTERM` or `SIGINT` (a stop: the sandbox is stopping, so nothing may be left
/// running), or `SIGHUP` (a restart: the next execd adopts the ledgered jobs). service-init sends
/// `SIGTERM` for a sandbox stop and `SIGHUP` for a restart of execd (`workload_signal`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    Term,
    Hup,
}

/// What execd's shutdown (a `SIGTERM`, a restart) does with one group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shutdown {
    /// Signal the group. Only an explicit `kill` or `wipe` signals a job that a restart can find.
    pub signal: bool,
    /// Keep the group's record in the ledger, so the next execd finds it.
    pub record: bool,
}

/// S6: a stop (`SIGTERM`, `SIGINT`) ends every group, a job's included, with or without a ledger. A ledgered job's
/// record is kept, so its end and output are still read after the stop; the next execd adopts none of them
/// ([`alive_in_boot`]). A restart (`SIGHUP`) is S3 to S5. The `mut_term_keeps_jobs` mutant makes a stop a
/// restart.
///
/// S3, S4, S5: what a restart of execd does to a group. `recorded` is whether execd keeps a
/// ledger (`EXECD_STATE_DIR`), so a next execd can find a job's group.
///
/// - S3: a recorded job's group is never signalled: its processes run on, and the next execd adopts
///   them ([`recover`]). An unrecorded job's group is signalled (S3b): nothing could ever find or
///   stop it again.
/// - S4: a recorded job's record is kept, and only a recorded job's.
/// - S5: a command's group is signalled, since its client's connection ends with execd; it has no
///   record.
pub fn shutdown_of(kind: Kind, recorded: bool, stop: Stop) -> (r: Shutdown)
    ensures
        // S6: a stop ends every group, with or without a ledger, and keeps exactly a ledgered job's record.
        stop is Term ==> r.signal,
        stop is Term ==> (r.record == (kind is Job && recorded)),
        // A restart keeps a ledgered job and ends an unledgered one, as a disconnect does.
        stop is Hup ==> ((kind is Job && recorded) ==> !r.signal),
        stop is Hup ==> ((kind is Job && !recorded) ==> r.signal),
        stop is Hup ==> ((kind is Job && recorded) ==> r.record),
        stop is Hup ==> (!(kind is Job && recorded) ==> !r.record),
        stop is Hup ==> (kind is Command ==> r.signal),
{
    match stop {
        Stop::Term => {
            if !cfg!(feature = "mut_term_keeps_jobs") {
                let job = match kind {
                    Kind::Job => true,
                    Kind::Command => false,
                };
                return Shutdown {
                    signal: true,
                    record: job && recorded && !cfg!(feature = "mut_shutdown_forgets_jobs"),
                };
            }
        },
        Stop::Hup => {},
    }
    match kind {
        Kind::Job => Shutdown {
            signal: if recorded { cfg!(feature = "mut_shutdown_signals_jobs") } else { !cfg!(feature = "mut_shutdown_orphans_unrecorded") },
            record: recorded && !cfg!(feature = "mut_shutdown_forgets_jobs"),
        },
        Kind::Command => Shutdown { signal: !cfg!(feature = "mut_shutdown_spares_commands"), record: false },
    }
}

// ---------------------------------------------------------------------------------------------
// Resuming a job's output after a restart of execd.
// ---------------------------------------------------------------------------------------------

/// Largest offset the resume arithmetic accepts: the sum of the two streams' offsets and a
/// journal's bytes must fit in a `u64` (16 EiB of output).
pub const OFFSET_MAX: u64 = 0x7fff_ffff_ffff_ffff;

/// Where a restarted execd reads a job's two spool files from, and where its ring ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Resume {
    /// The next byte of `out` to read.
    pub out: u64,
    /// The next byte of `err` to read.
    pub err: u64,
    /// The ring offset of the next byte: how many bytes execd had consumed.
    pub end: u64,
}

/// X1, X2, X3: where a restarted execd resumes. The ledger names the job's spool, and in it the
/// journal: the cursors (`out`, `err`) at the journal's start, and `jo` and `je` bytes of each
/// stream that execd had consumed and journalled after them, in the order it ring-ed them.
///
/// - X1: each stream resumes exactly after the last byte consumed: its cursor plus its journalled
///   bytes. A byte consumed before the crash is not read again, one not yet consumed is.
/// - X2: the ring's end is the bytes consumed, so a client's offset means the same byte before and
///   after: `end == out + err`.
/// - X3 ([`replay_skip`]): a journalled byte already in a chunk file is not put in the ring twice.
pub fn resume(out: u64, err: u64, jo: u64, je: u64) -> (r: Resume)
    requires
        out as int + err as int + jo as int + je as int <= OFFSET_MAX as int,
    ensures
        r.out == out + jo,
        r.err == err + je,
        r.end as int == r.out as int + r.err as int,
{
    let o = if cfg!(feature = "mut_resume_cursor_lags") { out } else { out + jo };
    let e = err + je;
    let end = if cfg!(feature = "mut_resume_end_drops_journal") { out + err } else { o + e };
    Resume { out: o, err: e, end }
}

/// X5, X5-live: where the recovered ring ends before the journal is replayed. `chunk_end`: where the chunk files
/// end; `from`, `total`: the journal's first ring offset and the bytes it holds. A crash between a chunk's write
/// and the journal's record leaves chunks holding bytes the journal does not: those bytes were never told to a
/// client, and are still in the spool files, which give back only what the journal holds. So the chunks from the
/// journal's first byte on are cut, the journal rebuilds them as far as it goes, and the files are read from
/// there.
///
/// - X5: the ring never goes on from past the journal's end (X2 holds after the replay).
/// - X5-live: chunks the journal covers are all kept.
pub fn chunks_kept(chunk_end: u64, from: u64, total: u64) -> (end: u64)
    requires
        from as int + total as int <= OFFSET_MAX as int,
    ensures
        end <= from + total,
        chunk_end <= from + total ==> end == chunk_end,
        chunk_end > from + total ==> end == from,
{
    if cfg!(feature = "mut_chunks_past_journal_kept") {
        return chunk_end;
    }
    if chunk_end > from + total {
        from
    } else {
        chunk_end
    }
}

/// The step a restart that starts a ring over moves to: the ring's chunk (`execd::ring::FRAME_MAX`).
pub const COLD_STEP: u64 = 65536;

/// X4, X4-live: where the ring begins when a restart cannot continue the previous one (no journal, or one that
/// disagrees with the chunks). `out_at`, `err_at`: the first byte each file still holds; `out_len`, `err_len`:
/// their lengths; `skew`: how far the previous ring's offsets were ahead of its file cursors (0 unless it was
/// itself started here). The previous ring cannot have told an offset past `skew + out_len + err_len`, as its
/// end was the bytes consumed plus `skew`.
///
/// - X4: the new ring begins on a chunk boundary strictly past that, so no offset goes back and every reader of
///   the previous ring is told a gap; except when the files replay the previous ring exactly (nothing punched,
///   one stream only, no skew), which keeps offset 0 and every offset with it.
/// - X4-live: at most one chunk past it.
pub fn cold_base(out_at: u64, err_at: u64, out_len: u64, err_len: u64, skew: u64) -> (base: u64)
    requires
        out_len as int + err_len as int + skew as int <= OFFSET_MAX as int,
    ensures
        (skew == 0 && out_at == 0 && err_at == 0 && (out_len == 0 || err_len == 0)) ==> base == 0,
        !(skew == 0 && out_at == 0 && err_at == 0 && (out_len == 0 || err_len == 0)) ==> {
            &&& base % COLD_STEP == 0
            &&& skew + out_len + err_len < base
            &&& base <= skew + out_len + err_len + COLD_STEP
        },
{
    if cfg!(feature = "mut_cold_restart_at_zero") {
        return 0;
    }
    if skew == 0 && out_at == 0 && err_at == 0 && (out_len == 0 || err_len == 0) {
        return 0;
    }
    let told = if cfg!(feature = "mut_cold_restart_forgets_skew") {
        out_len + err_len
    } else {
        skew + out_len + err_len
    };
    told - told % COLD_STEP + COLD_STEP
}

/// X3: of a journal record of `len` bytes at ring offset `at`, how many leading bytes are already in
/// the chunk files, which hold the ring below `chunk_end`. Those are skipped; the rest are replayed
/// into the ring, so every offset below `chunk_end` is served by a chunk and every offset at or
/// above it by the journal, each once.
pub fn replay_skip(chunk_end: u64, at: u64, len: u64) -> (skip: u64)
    requires
        at as int + len as int <= u64::MAX as int,
    ensures
        skip <= len,
        chunk_end > at ==> skip as int == (if chunk_end - at < len { (chunk_end - at) as int } else { len as int }),
        chunk_end <= at ==> skip == 0,
{
    if cfg!(feature = "mut_resume_replays_chunked") {
        0
    } else if chunk_end <= at {
        0
    } else if chunk_end - at < len {
        chunk_end - at
    } else {
        len
    }
}

// ---------------------------------------------------------------------------------------------
// Positional stdin (the `write` op): `written` counts the stream's bytes applied so far.
// ---------------------------------------------------------------------------------------------

/// The most writes waiting on one job's stdin (for the pipe, or for earlier bytes).
pub const WAITERS_MAX: usize = 16;

/// W1: a write may wait only while fewer than `WAITERS_MAX` others do (the 17th is refused with
/// 429). `waiters` is the count before this one. W1-live (completeness): once a waiter has left,
/// a write that asks again is admitted, so a refusal never sticks.
pub fn admit_waiter(waiters: usize) -> (r: bool)
    ensures
        r <==> waiters < WAITERS_MAX,
{
    if cfg!(feature = "mut_stdin_waiters_unbounded") {
        true
    } else if cfg!(feature = "mut_stdin_waiter_stuck") {
        waiters + 1 < WAITERS_MAX
    } else {
        waiters < WAITERS_MAX
    }
}

/// What a positional write does next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Plan {
    /// Bytes are missing before `at` and the job lives: wait for `written` to reach `at`.
    Wait,
    /// Nothing can land: the job ended or the stdin was closed (409), or a write waited for bytes
    /// that the end of the job cut off.
    Refuse,
    /// Every byte is applied already (a retry or a replay): answer with the state; close at EOF.
    Done { close: bool },
    /// Skip the first `skip` bytes (already applied), write the next `take`, then close at EOF.
    Apply { skip: u64, take: u64, close: bool },
}

/// What `stdin_plan` promises (W2 to W5).
pub open spec fn post_plan(written: u64, at: u64, len: u64, eof: bool, open: bool, ended: bool, p: Plan) -> bool {
    // W5: a write ahead of `written` waits for the bytes before it; it never applies.
    &&& (at > written ==> p == (if ended { Plan::Refuse } else { Plan::Wait }))
    // W2: bytes already applied are answered, never applied again (idempotent, whatever the state).
    &&& (at <= written && at as int + len as int <= written as int ==> p == (Plan::Done { close: eof }))
    // W3: nothing lands on an ended job; W4: nothing lands after EOF.
    &&& (at <= written && at as int + len as int > written as int && (ended || !open) ==> p == Plan::Refuse)
    // W2: what is below `written` is skipped, the rest is applied, and it starts exactly at `written`.
    &&& (at <= written && at as int + len as int > written as int && open && !ended ==> p == (Plan::Apply {
        skip: if written - at < len { (written - at) as u64 } else { len },
        take: (len - (if written - at < len { (written - at) as u64 } else { len })) as u64,
        close: eof,
    }))
    &&& (p is Apply ==> p->Apply_take > 0 && at as int + p->Apply_skip as int == written as int
        && p->Apply_skip as int + p->Apply_take as int == len as int && open && !ended)
    &&& (p is Wait ==> at > written && !ended)
}

/// The definition `stdin_plan` computes (so the progress lemma reasons over the function itself:
/// `stdin_plan` ensures `p == plan_of(..)`), with each mutation's branch in the same place.
pub open spec fn plan_of(written: u64, at: u64, len: u64, eof: bool, open: bool, ended: bool) -> Plan {
    if at > written {
        if ended {
            Plan::Refuse
        } else if cfg!(feature = "mut_stdin_applies_ahead") {
            Plan::Apply { skip: 0, take: len, close: eof }
        } else {
            Plan::Wait
        }
    } else if cfg!(feature = "mut_stdin_waits_at_written") && at == written && len > 0 && !ended {
        Plan::Wait
    } else if cfg!(feature = "mut_stdin_wait_sticks") && at < written && len > 0 && !ended {
        Plan::Wait
    } else {
        let below = (written - at) as u64;
        let skip: u64 = if cfg!(feature = "mut_stdin_replays") {
            0
        } else if cfg!(feature = "mut_stdin_apply_off_start") && below < len {
            (below + 1) as u64
        } else if below < len {
            below
        } else {
            len
        };
        if len - skip == 0 {
            Plan::Done { close: eof }
        } else if (ended && !cfg!(feature = "mut_stdin_writes_ended"))
            || (!open && !cfg!(feature = "mut_stdin_writes_after_eof")) {
            Plan::Refuse
        } else {
            Plan::Apply { skip, take: (len - skip) as u64, close: eof }
        }
    }
}

/// W2 to W5: the decision of one positional write of `len` bytes at `at`, with `written` bytes of
/// the stream applied, `open` (the pipe is not closed) and `ended` (the job ended or was removed).
/// `eof` asks to close the stdin after the bytes. The shell calls it for each wait and once with
/// the pipe held, and does only the I/O the plan names.
pub fn stdin_plan(written: u64, at: u64, len: u64, eof: bool, open: bool, ended: bool) -> (p: Plan)
    ensures
        p == plan_of(written, at, len, eof, open, ended),
        post_plan(written, at, len, eof, open, ended, p),
        // W2a: the bytes below `written` are skipped, never applied again.
        p is Apply && at <= written ==> p->Apply_skip as int >= (if written - at < len { (written - at) as int } else { len as int }),
        // W2c: an apply starts exactly at `written`: no byte is skipped that was not applied.
        p is Apply ==> at as int + p->Apply_skip as int == written as int,
        // W5-live: nothing missing, nothing waited for.
        at <= written ==> !(p is Wait),
{
    if at > written {
        if ended {
            Plan::Refuse
        } else if cfg!(feature = "mut_stdin_applies_ahead") {
            Plan::Apply { skip: 0, take: len, close: eof }
        } else {
            Plan::Wait
        }
    } else if cfg!(feature = "mut_stdin_waits_at_written") && at == written && len > 0 && !ended {
        Plan::Wait
    } else if cfg!(feature = "mut_stdin_wait_sticks") && at < written && len > 0 && !ended {
        Plan::Wait
    } else {
        let below = written - at;
        let skip = if cfg!(feature = "mut_stdin_replays") {
            0
        } else if cfg!(feature = "mut_stdin_apply_off_start") && below < len {
            below + 1
        } else if below < len {
            below
        } else {
            len
        };
        if len - skip == 0 {
            Plan::Done { close: eof }
        } else if (ended && !cfg!(feature = "mut_stdin_writes_ended"))
            || (!open && !cfg!(feature = "mut_stdin_writes_after_eof")) {
            Plan::Refuse
        } else {
            Plan::Apply { skip, take: len - skip, close: eof }
        }
    }
}

/// W2: `written` after `n` bytes landed: it only grows, by exactly what landed.
pub fn advance(written: u64, n: u64) -> (r: u64)
    ensures
        r >= written,
        written as int + n as int <= u64::MAX as int ==> r as int == written as int + n as int,
{
    if cfg!(feature = "mut_stdin_written_shrinks") {
        n
    } else if written <= u64::MAX - n { written + n } else { u64::MAX }
}

/// What of a plan's `take` bytes is still to land after `landed` did (the shell's `write(2)`s).
pub fn remaining(take: u64, landed: u64) -> (r: u64)
    ensures
        r as int == (if landed < take { take as int - landed as int } else { 0int }),
{
    if landed < take { take - landed } else { 0 }
}

/// W4: the stdin closes at EOF only once every byte of the write landed, so EOF never cuts a write
/// short (a short write answers its exact `written` and leaves the pipe open).
pub fn closes(close: bool, remaining: u64) -> (r: bool)
    ensures
        r <==> (close && remaining == 0),
{
    if cfg!(feature = "mut_stdin_closes_early") { close } else { close && remaining == 0 }
}

/// W1-live, progress: an admitted write is never stuck. The rank is the bytes of the write still
/// above `written`, plus one for the answer. Under fairness F1 (what a write waits for is filled,
/// or the job ends), F2 (the pipe takes at least one byte of a write) and F3 (the task runs); these
/// three are the property's axioms: a
/// `Wait` is left by any growth of `written` or by the job's end, and each `Apply` lowers the rank,
/// so the write is answered in at most `stdin_rank` steps. A write is `Wait` only while ahead and
/// alive, `Refuse`d only when ended or closed, and answered `Done` at rank 1.
pub open spec fn stdin_rank(written: u64, at: u64, len: u64) -> int {
    (if at as int + len as int > written as int { at as int + len as int - written as int } else { 0int }) + 1
}

pub proof fn lemma_stdin_progress(
    written: u64,
    at: u64,
    len: u64,
    eof: bool,
    open: bool,
    ended: bool,
    written2: u64,
)
    requires
        written2 > written,
    ensures
        ({
            let p = plan_of(written, at, len, eof, open, ended);
            let p2 = plan_of(written2, at, len, eof, open, ended);
            &&& stdin_rank(written, at, len) >= 1
            // a fair step (the gap fills, or bytes land) lowers the rank while the write is unanswered
            &&& (stdin_rank(written, at, len) > 1 ==> stdin_rank(written2, at, len) < stdin_rank(written, at, len))
            // F1 (the gap fills): once `written` reaches `at`, a living write is not made to wait again
            // (and is never refused while open), so it applies or is answered
            &&& (written2 >= at && !ended ==> !(p2 is Wait))
            &&& (written2 >= at && !ended && open ==> !(p2 is Refuse))
            // an apply that lands all its bytes leaves the write answered (rank 1), then it is `Done`
            &&& (p is Apply && written2 as int == written as int + p->Apply_take as int
                ==> stdin_rank(written2, at, len) == 1 && p2 == (Plan::Done { close: eof }))
        }),
{
}

// ---------------------------------------------------------------------------------------------
// Terminals: the bounds of a size, what a write or a resize of one may do, where its output goes.
// ---------------------------------------------------------------------------------------------

/// T3, T4: a terminal's size is 1 to 1024 columns and 1 to 1024 rows, and every such size is
/// accepted (the `<==>`: the completeness half, so a refusal of a size outside never sticks to one
/// inside). `cols` and `rows` arrive as the request's integers.
pub fn size_ok(cols: u64, rows: u64) -> (r: Option<Size>)
    ensures
        r is Some <==> (1 <= cols && cols <= 1024 && 1 <= rows && rows <= 1024),
        r is Some ==> (r.unwrap().cols as u64 == cols && r.unwrap().rows as u64 == rows),
        r is Some ==> in_bounds(r.unwrap()),
{
    let max: u64 = if cfg!(feature = "mut_size_unbounded") { 65535 } else if cfg!(feature = "mut_size_off_by_one") { 1023 } else { 1024 };
    if cols >= 1 && cols <= max && rows >= 1 && rows <= max {
        Some(Size { cols: cols as u16, rows: rows as u16 })
    } else {
        None
    }
}

/// What a terminal's `write` may do before the stdin path decides it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gate {
    /// The write goes on (to `stdin_plan`).
    Go,
    /// `eof` on a terminal: refused (400), nothing is written. A terminal has no end of input.
    NoEnd,
    /// The terminal hung up: refused (409), nothing is written.
    HungUp,
}

/// T10, T11, T12: a write that asks for end of input on a terminal is refused and writes nothing;
/// the same write without `eof` to an open terminal goes on (completeness); nothing goes to a
/// terminal that hung up. A job with no terminal is not decided here.
pub fn write_gate(term: Term, eof: bool) -> (r: Gate)
    ensures
        !(term is No) && eof ==> r is NoEnd,
        term is Open && !eof ==> r is Go,
        term is Gone && !eof ==> r is HungUp,
        term is No ==> r is Go,
        r is Go ==> (term is No || term is Open) && !(!(term is No) && eof),
{
    match term {
        Term::No => Gate::Go,
        Term::Open { .. } => {
            if eof && !cfg!(feature = "mut_pty_eof_closes") {
                Gate::NoEnd
            } else if cfg!(feature = "mut_gate_refuses_open") && !eof {
                Gate::HungUp
            } else {
                Gate::Go
            }
        },
        Term::Gone { .. } => {
            if eof && !cfg!(feature = "mut_pty_eof_closes") {
                Gate::NoEnd
            } else if cfg!(feature = "mut_write_after_hangup") {
                Gate::Go
            } else {
                Gate::HungUp
            }
        },
    }
}

/// Why a resize has nothing to apply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resizable {
    /// The terminal takes it (now, or at the spawn).
    Yes,
    /// The job has no terminal (409).
    NoTerminal,
    /// The job has ended (409).
    Ended,
    /// The terminal hung up (409).
    HungUp,
}

/// T1, T13: a resize is taken exactly while the job has an open terminal and has not ended; each
/// refusal is named, and clears with a new terminal (the completeness half is `step`'s T1-live).
pub fn resizable(s: &State) -> (r: Resizable)
    ensures
        r is Yes <==> (s.term is Open && !(s.phase is Ended)),
        s.term is No ==> r is NoTerminal,
        s.term is Gone ==> (r is HungUp || r is Ended),
{
    match s.term {
        Term::No => Resizable::NoTerminal,
        Term::Gone { .. } => if s.ended() { Resizable::Ended } else { Resizable::HungUp },
        Term::Open { .. } => if s.ended() { Resizable::Ended } else { Resizable::Yes },
    }
}

/// Which of a job's output streams has a writer: a terminal's output is one stream (`stdout`), and
/// its `err` has none, so nothing it prints is ever labelled stderr.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sinks {
    /// The job's `err` file has a writer.
    pub err: bool,
}

/// T3: no byte of a terminal job's output is labelled stderr: its `err` stream has no writer.
pub fn sinks(term: Term) -> (r: Sinks)
    ensures
        !(term is No) ==> !r.err,
        term is No ==> r.err,
{
    match term {
        Term::No => Sinks { err: true },
        _ => Sinks { err: cfg!(feature = "mut_pty_err_sink") },
    }
}

// ---------------------------------------------------------------------------------------------
// Output offsets.
// ---------------------------------------------------------------------------------------------

/// The job a stream may go on with: what the table holds under its key, if that is the job it
/// attached to (`same`). A removed job is gone to its streams, and a later job of the same id is
/// not its successor: the stream never reads it, and its client leaving never kills it (J9).
pub fn bound<C>(found: Option<C>, same: bool) -> (r: Option<C>)
    ensures
        same ==> r == found,
        !same ==> r is None,
{
    if same || cfg!(feature = "mut_stream_follows_key") {
        found
    } else {
        None
    }
}

/// J10: a take goes through only for the job that was checked: the table holds it under the key
/// still (`same`). Between `removable` (which awaits the group) and the take, the job may have been
/// removed and its id started again: the successor was never checked, and taking it would leave
/// its process group running with no entry.
pub fn takes(same: bool) -> (r: bool)
    ensures
        r == same,
{
    same || cfg!(feature = "mut_take_by_key")
}

// ---------------------------------------------------------------------------------------------
// The mark on the wire: which incarnation of an id a request means, and what an attach starts at.
// ---------------------------------------------------------------------------------------------

/// A job id's bytes: `[0-9a-z_-]`.
pub open spec fn id_byte(b: u8) -> bool {
    (48 <= b && b <= 57) || (97 <= b && b <= 122) || b == 45 || b == 95
}

/// I1, I2, I1-live: a start's id is 1 to 64 bytes of `[0-9a-z_-]`, and every such id is accepted.
/// (The sandbox's own clients and the cursor of `crates/job-client` take the same rule.)
pub fn id_ok(id: &[u8]) -> (r: bool)
    ensures
        r ==> (1 <= id@.len() <= 64),
        r ==> (forall|j: int| 0 <= j < id@.len() ==> id_byte(#[trigger] id@[j])),
        ((1 <= id@.len() <= 64) && (forall|j: int| 0 <= j < id@.len() ==> id_byte(#[trigger] id@[j]))) ==> r,
{
    if (id.len() < 1 || id.len() > 64) && !cfg!(feature = "mut_id_length_unbounded") {
        return false;
    }
    let mut i = 0;
    while i < id.len()
        invariant
            i <= id@.len(),
            forall|j: int| 0 <= j < i ==> id_byte(#[trigger] id@[j]),
        decreases id@.len() - i,
    {
        let b = id[i];
        let dash = b == 45 && !cfg!(feature = "mut_id_rejects_dash");
        if !((48 <= b && b <= 57) || (97 <= b && b <= 122) || dash || b == 95)
            && !cfg!(feature = "mut_id_any_byte")
        {
            return false;
        }
        i += 1;
    }
    true
}

/// M1, M1-live: a request that names a mark (`expected`) reaches the job only if it is that
/// incarnation (`actual`); a request that names none reaches whichever job holds the id. Every
/// request whose mark is the job's, or that names none, is let through.
pub fn mark_ok(expected: &Option<String>, actual: &String) -> (r: bool)
    ensures
        r ==> (expected is None || expected->Some_0@ == actual@),
        (expected is None || expected->Some_0@ == actual@) ==> r,
{
    match expected {
        None => true,
        Some(m) => {
            if cfg!(feature = "mut_mark_ignored") {
                true
            } else if cfg!(feature = "mut_mark_refuses") {
                false
            } else {
                *m == *actual
            }
        },
    }
}

/// What `remove` does with one named job it found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal {
    /// The job leaves the table.
    Take,
    /// It stays: its group is not empty. Reported to the caller (`running`).
    Running,
    /// It stays: the request named another incarnation's mark. Reported to the caller (`mismatch`).
    Mismatch,
}

/// M2, M2-live, M3: `mark_ok` is whether the request's mark matches the job's; `take` is `step`'s
/// answer to `Ev::Remove`. A mismatch removes nothing and is reported as a mismatch, whatever
/// `take` says (M2). A job the request means that may go goes, so a retry with the right mark
/// removes it (M2-live). A job the request means that may not go is reported as running (M3).
pub fn removal(mark_ok: bool, take: bool) -> (r: Removal)
    ensures
        !mark_ok ==> r is Mismatch,
        mark_ok && take ==> r is Take,
        mark_ok && !take ==> r is Running,
{
    if !mark_ok && !cfg!(feature = "mut_remove_ignores_mark") {
        Removal::Mismatch
    } else if take {
        if cfg!(feature = "mut_remove_never_takes") {
            Removal::Running
        } else {
            Removal::Take
        }
    } else if cfg!(feature = "mut_running_unreported") {
        Removal::Mismatch
    } else {
        Removal::Running
    }
}

/// What an attach does with the job it found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Attach {
    /// 404: the incarnation the request named is not the one holding the id.
    Refuse,
    /// Answer `attached{mark, from}` and stream from `from`.
    Stream { from: u64 },
}

/// Where a stream stands once it takes `output` into account: an output stream stays at `sent`; a
/// status-only one (`output: false`) is at the ring's `end`, whatever it was asked to start at: it
/// skips everything held and everything still to come (M6).
pub fn quiet_from(output: bool, sent: u64, end: u64) -> (r: u64)
    ensures
        output ==> r == sent,
        !output ==> r == end,
{
    if output || cfg!(feature = "mut_status_only_streams") {
        sent
    } else {
        end
    }
}

/// M4, M4-live, M5, M6: an attach naming another incarnation is refused (M4); one that does not is
/// answered, whatever the offset (M4-live). An attach with output starts at the offset it asked
/// for, and says so (M5); a status-only attach starts at the current end, so there is no gap (M6).
pub fn attach_plan(mark_ok: bool, output: bool, offset: u64, end: u64) -> (r: Attach)
    ensures
        !mark_ok ==> r is Refuse,
        mark_ok ==> r is Stream,
        (r is Stream && output) ==> r->Stream_from == offset,
        (r is Stream && !output) ==> r->Stream_from == end,
{
    if !mark_ok && !cfg!(feature = "mut_attach_ignores_mark") {
        Attach::Refuse
    } else if cfg!(feature = "mut_attach_refuses") {
        Attach::Refuse
    } else if output && cfg!(feature = "mut_attach_offset_shifted") {
        Attach::Stream { from: end }
    } else {
        Attach::Stream { from: quiet_from(output, offset, end) }
    }
}

/// M7: what a stream sends next, from where `quiet_from` puts it. A status-only stream (`output:
/// false`) of a ring `[base, end)` sends neither bytes nor a gap: its next frame is the shell's
/// exit, the end, or a wait. Returns the stream's position and that frame.
pub fn stream_next(output: bool, s: &State, sent: u64, base: u64, end: u64, shell_told: bool) -> (r: (u64, Follow))
    ensures
        post_follow(*s, r.0, base, end, shell_told, r.1),
        (!output && base <= end) ==> !(r.1 is Data),
        (!output && base <= end) ==> !(r.1 is Gap),
{
    let at = if !output && cfg!(feature = "mut_status_only_sends") {
        sent
    } else {
        quiet_from(output, sent, end)
    };
    let f = follow(s, at, base, end, shell_told);
    (at, f)
}

// ---------------------------------------------------------------------------------------------
// The OS boundary: process groups execd still holds.
// ---------------------------------------------------------------------------------------------

/// The process groups execd holds: spawned by it, and not yet seen gone by the reaper, each as its
/// number and the spawn's `gen` (unique per spawn). A group's number is free for any other process
/// to take the moment its last member is collected, and a later spawn of execd's own may take it:
/// so a signal by number is the job's only while the number is held *by that spawn*. The reaper takes
/// a number out (`freed`) in the same exclusion in which it collects the last member, and a signal
/// checks (`may_deliver`) inside the exclusion that keeps the reaper from collecting: between the
/// check and the `kill` the group cannot be freed, a number the reaper has freed is never signalled,
/// and neither is a successor spawn's group that took the same number.
#[verifier::allow(autoderive_clone_without_spec)]
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Held {
    live: Vec<(i32, u64)>,
}

impl Held {
    /// J11: spawn `sp` holds group `g`.
    pub closed spec fn holds(&self, g: i32, sp: u64) -> bool {
        self.live@.contains((g, sp))
    }

    pub fn new() -> (h: Held)
        ensures
            forall|g: i32, sp: u64| !h.holds(g, sp),
    {
        Held { live: Vec::new() }
    }

    /// Whether spawn `sp` holds `g`.
    pub fn has(&self, g: i32, sp: u64) -> (r: bool)
        ensures
            r == self.holds(g, sp),
    {
        let mut i: usize = 0;
        while i < self.live.len()
            invariant
                0 <= i <= self.live@.len(),
                forall|j: int| 0 <= j < i ==> self.live@[j] != (g, sp),
            decreases self.live@.len() - i,
        {
            let e = self.live[i];
            if e.0 == g && e.1 == sp {
                return true;
            }
            i += 1;
        }
        false
    }

    /// A spawn registers its group: held from then on, and nothing else changes. Idempotent.
    pub fn insert(&mut self, g: i32, sp: u64)
        ensures
            final(self).holds(g, sp),
            forall|h: i32, t: u64| (h, t) != (g, sp) ==> final(self).holds(h, t) == old(self).holds(h, t),
    {
        broadcast use vstd::seq_lib::lemma_seq_contains_after_push;
        if !self.has(g, sp) && !cfg!(feature = "mut_held_forgets") {
            self.live.push((g, sp));
        }
    }

    /// The reaper saw number `g` gone: no spawn holds it, and nothing else changes. Idempotent.
    pub fn freed(&mut self, g: i32)
        ensures
            forall|t: u64| !final(self).holds(g, t),
            forall|h: i32, t: u64| h != g ==> final(self).holds(h, t) == old(self).holds(h, t),
    {
        let mut out: Vec<(i32, u64)> = Vec::new();
        let mut i: usize = 0;
        while i < self.live.len()
            invariant
                0 <= i <= self.live@.len(),
                forall|h: (i32, u64)| out@.contains(h) <==> (h.0 != g && exists|j: int| 0 <= j < i && self.live@[j] == h),
            decreases self.live@.len() - i,
        {
            let v = self.live[i];
            let ghost before = out@;
            if v.0 != g {
                out.push(v);
            }
            i += 1;
            proof {
                assert(self.live@[(i - 1) as int] == v);
                assert forall|h: (i32, u64)| out@.contains(h) implies (h.0 != g && exists|j: int| 0 <= j < i && self.live@[j] == h) by {
                    if h == v {
                        assert(self.live@[(i - 1) as int] == h);
                    } else {
                        assert(before.contains(h));
                    }
                }
                assert forall|h: (i32, u64)| (h.0 != g && exists|j: int| 0 <= j < i && self.live@[j] == h) implies out@.contains(h) by {
                    let j = choose|j: int| 0 <= j < i && self.live@[j] == h;
                    if j == i - 1 {
                        assert(v == h);
                        assert(v.0 != g);
                        assert(out@ =~= before.push(v));
                        assert(out@[out@.len() - 1] == h);
                        assert(out@.contains(h));
                    } else {
                        assert(0 <= j < i - 1 && self.live@[j] == h);
                        assert(exists|j2: int| 0 <= j2 < i - 1 && self.live@[j2] == h);
                        assert(before.contains(h));
                        if v.0 != g {
                            assert(out@ =~= before.push(v));
                            vstd::seq_lib::lemma_seq_contains_after_push(before, v, h);
                            assert(out@.contains(h) == (v == h || before.contains(h)));
                        } else {
                            assert(out@ =~= before);
                        }
                        assert(out@.contains(h));
                    }
                }
            }
        }
        self.live = out;
    }

    /// The numbers held, for the reaper to look each up.
    pub fn numbers(&self) -> (r: Vec<i32>)
        ensures
            forall|g: i32, t: u64| self.holds(g, t) ==> r@.contains(g),
    {
        let mut r: Vec<i32> = Vec::new();
        let mut i: usize = 0;
        while i < self.live.len()
            invariant
                0 <= i <= self.live@.len(),
                forall|g: i32| r@.contains(g) <==> exists|j: int| 0 <= j < i && (self.live@[j]).0 == g,
            decreases self.live@.len() - i,
        {
            let v = self.live[i];
            r.push(v.0);
            i += 1;
            proof {
                broadcast use vstd::seq_lib::lemma_seq_contains_after_push;
                assert(self.live@[(i - 1) as int] == v);
            }
        }
        proof {
            assert forall|g: i32, t: u64| self.holds(g, t) implies r@.contains(g) by {
                let j = choose|j: int| 0 <= j < self.live@.len() && self.live@[j] == (g, t);
                assert((self.live@[j]).0 == g);
            }
        }
        r
    }
}

/// J11: a signal by number is delivered only to the group of the spawn that holds the number: never
/// to one the reaper has freed, whose number any other process may now carry, and never to a later
/// spawn's group that took the same number. (Liveness, the completeness half: a held group is
/// always deliverable, so a refusal clears only when the group is gone and there is nothing left
/// to signal.)
pub fn may_deliver(held: &Held, pgid: i32, sp: u64) -> (r: bool)
    ensures
        r == held.holds(pgid, sp),
{
    held.has(pgid, sp) || cfg!(feature = "mut_signal_after_reap")
}

/// What a stream sends next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Follow {
    /// `n` bytes were dropped before the ring's start: say so, and `sent` moves past them.
    Gap(u64),
    /// Bytes are held at `sent`.
    Data,
    /// The shell exited and its group lives: say so once.
    ShellExit(i32),
    /// The job ended and everything was sent: the final frame.
    End(i32, Option<i32>),
    /// Nothing yet.
    Wait,
}

/// A stream with everything sent (`sent` reached the ring's end and its start) of an ended job:
/// its next frame is the shell's exit (once) or the final frame (L2).
pub open spec fn post_follow(s: State, sent: u64, base: u64, end: u64, shell_told: bool, f: Follow) -> bool {
    &&& (sent < base ==> f == (Follow::Gap((base - sent) as u64)))
    &&& (f is Gap ==> sent < base)
    &&& (f is Data <==> (base <= sent && sent < end))
    &&& (f is ShellExit ==> (base <= sent && sent >= end && !shell_told
        && shell_code_s(s) == Some(f->ShellExit_0)))
    &&& (f is End ==> (base <= sent && sent >= end && s.phase is Ended
        && (shell_told || shell_code_s(s) is None)
        && f == (Follow::End(s.phase->Ended_code, s.phase->Ended_signal))))
    &&& (f is Wait ==> (base <= sent && sent >= end && !(s.phase is Ended)))
    // L2: with everything sent, an ended job's stream is told the shell's exit if it was not,
    // and then, or at once if there was none, the end.
    &&& (base <= sent && sent >= end && s.phase is Ended ==> (f is ShellExit || f is End))
    &&& (base <= sent && sent >= end && s.phase is Ended && (shell_told || shell_code_s(s) is None)
        ==> f == (Follow::End(s.phase->Ended_code, s.phase->Ended_signal)))
}

/// The next frame of a stream that has sent up to `sent`, for a job whose ring holds `[base, end)`.
pub fn follow(s: &State, sent: u64, base: u64, end: u64, shell_told: bool) -> (f: Follow)
    ensures
        post_follow(*s, sent, base, end, shell_told, f),
{
    if sent < base {
        Follow::Gap(base - sent)
    } else if sent < end {
        Follow::Data
    } else {
        match s.shell_code() {
            Some(c) => {
                if !shell_told {
                    return Follow::ShellExit(c);
                }
            },
            None => {},
        }
        match &s.phase {
            Phase::Ended { code, signal, .. } => {
                if cfg!(feature = "mut_follow_waits_after_end") {
                    Follow::Wait
                } else {
                    Follow::End(*code, *signal)
                }
            },
            _ => Follow::Wait,
        }
    }
}

/// What the shell does with a frame it sent: `sent` and `shell_told` after. (The shell's, and what
/// L2's fairness F2 assumes: a `Data` frame sends at least one byte, never past `end`.)
pub open spec fn applied(f: Follow, sent: u64, base: u64, end: u64, told: bool, sent2: u64, told2: bool) -> bool {
    match f {
        Follow::Gap(_) => sent2 == base && told2 == told,
        Follow::Data => sent < sent2 && sent2 <= end && told2 == told,
        Follow::ShellExit(_) => sent2 == sent && told2,
        Follow::End(..) => sent2 == sent && told2 == told,
        Follow::Wait => sent2 == sent && told2 == told,
    }
}

/// The ranking function of L2: the frames a stream still owes an ended job: the gap, each byte
/// (at worst one frame each), the shell's exit if it was not told, and the end.
pub open spec fn follow_rank(s: State, sent: u64, base: u64, end: u64, told: bool) -> int {
    (if sent < base { 1int } else { 0int })
    + (if end > (if sent > base { sent } else { base }) {
        end as int - (if sent > base { sent } else { base }) as int
    } else {
        0int
    })
    + (if shell_code_s(s) is Some && !told { 1int } else { 0int })
    + 1
}

/// L2, progress: for an ended job whose ring is well formed (`base <= end`), every frame but the
/// last lowers `follow_rank`, and the last (`End`) is sent at rank 1. So a stream reaches its final
/// frame in at most `follow_rank` frames, under F1 (the supervisor made the job end), F2 (each
/// `Data` frame the shell sends takes at least one byte: `execd_ring::window`'s R1 promises it can, `r.0 < end && max > 0 ==> r.1 > 0`) and F3 (the
/// stream task is always scheduled). A frame is never `Wait` for an ended job.
pub proof fn lemma_follow_progress(
    s: State,
    sent: u64,
    base: u64,
    end: u64,
    told: bool,
    f: Follow,
    sent2: u64,
    told2: bool,
)
    requires
        s.phase is Ended,
        base <= end,
        post_follow(s, sent, base, end, told, f),
        applied(f, sent, base, end, told, sent2, told2),
    ensures
        follow_rank(s, sent, base, end, told) >= 1,
        !(f is Wait),
        f is End ==> follow_rank(s, sent, base, end, told) == 1,
        !(f is End) ==> follow_rank(s, sent2, base, end, told2) < follow_rank(s, sent, base, end, told),
{
}


// ---------------------------------------------------------------------------------------------
// The table's storage: a `Vec` of `(key, job)` with the keys distinct. Verus knows `String`'s
// equality and clone (`vstd/string.rs`), so lookup, insert and take are proven here, with no
// `HashMap` (whose key model vstd axiomatizes only for integers and bools:
// `vstd/std_specs/hash.rs` 13-18, 113-215).
// ---------------------------------------------------------------------------------------------

/// `(scope, id)`: a job's address.
pub type Key = (String, String);

pub open spec fn key_eq(a: Key, b: Key) -> bool {
    a.0@ == b.0@ && a.1@ == b.1@
}

/// Two records say the same (by what they hold).
pub open spec fn same(a: Rec, b: Rec) -> bool {
    a.scope@ == b.scope@ && a.key@ == b.key@ && a.id@ == b.id@ && a.digest@ == b.digest@
}

/// One start key's record in the ledger: a keyed start's key, in its scope, names the job it started and the digest
/// of the spec it started with (a hash of command, args, cwd, env, pty, stdin_open and hold: the digest alone, never
/// the spec, because the env can hold secrets). The record is as old as its job: it is written with the job's entry,
/// saved with the job's ledger entry, restored with it, and dropped only when the job is taken (K5-K8).
#[verifier::allow(autoderive_clone_without_spec)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rec {
    pub scope: String,
    pub key: String,
    pub id: String,
    pub digest: String,
}

/// Which ids of a scope an operation names.
#[derive(Clone, Copy, Debug)]
pub enum Pick<'a> {
    /// Every job of the scope (`list`, `wipe`).
    All,
    /// The jobs whose id is one of these (`signal`, `kill`, `remove`).
    Ids(&'a [String]),
}

/// Is `id` one of `ids`?
pub open spec fn ids_name(ids: Seq<String>, id: Seq<char>) -> bool {
    exists|i: int| 0 <= i < ids.len() && (#[trigger] ids[i])@ == id
}

impl<'a> Pick<'a> {
    /// Is `id` one of the ids this names?
    pub open spec fn names(self, id: Seq<char>) -> bool {
        match self {
            Pick::All => true,
            Pick::Ids(ids) => ids_name(ids@, id),
        }
    }

    fn has(self, id: &str) -> (r: bool)
        ensures
            r == self.names(id@),
    {
        match self {
            Pick::All => true,
            Pick::Ids(ids) => {
                let mut n = 0;
                while n < ids.len()
                    invariant
                        self == Pick::Ids(ids),
                        n <= ids@.len(),
                        forall|i: int| 0 <= i < n ==> (#[trigger] ids@[i])@ != id@,
                    decreases ids@.len() - n,
                {
                    if ids[n].as_str() == id {
                        assert(ids@[n as int]@ == id@);
                        assert(ids_name(ids@, id@));
                        return true;
                    }
                    n += 1;
                }
                false
            },
        }
    }
}

/// Every job by `(scope, id)`. `C` is what the shell keeps per job (a shared cell in production, a
/// handle in the model): the kernel never looks inside it. The keys are distinct (the type
/// invariant), so a key names at most one job.
pub struct Table<C> {
    entries: Vec<(Key, C)>,
    /// The start keys of the jobs in `entries`: the ledger's records (`Rec`).
    recs: Vec<Rec>,
}

/// No two records share a key in a scope. Opaque: a loop that grows a `Vec` of records keeps it as one term, and
/// reveals it only where it uses a pair.
#[verifier::opaque]
pub open spec fn keys_distinct(s: Seq<Rec>) -> bool {
    forall|a: int, b: int|
        0 <= a < b < s.len() ==> !(
            (#[trigger] s[a]).scope@ == (#[trigger] s[b]).scope@ && s[a].key@ == s[b].key@)
}

/// K7 (the heart of `record`): the records of every other key, all of them and no other: `kept` holds a copy of
/// each record that is not the one of `key` in `scope`, none of that one, and no two of one key.
fn others(rows: &Vec<Rec>, scope: &str, key: &str) -> (kept: Vec<Rec>)
    requires
        keys_distinct(rows@),
    ensures
        forall|i: int| 0 <= i < kept@.len() ==> {
            &&& !((#[trigger] kept@[i]).scope@ == scope@ && kept@[i].key@ == key@)
            &&& exists|m: int| 0 <= m < rows@.len() && same(rows@[m], kept@[i])
        },
        forall|m: int|
            0 <= m < rows@.len() && !((#[trigger] rows@[m]).scope@ == scope@ && rows@[m].key@ == key@)
                ==> exists|i: int| 0 <= i < kept@.len() && same(kept@[i], rows@[m]),
        keys_distinct(kept@),
{
    if cfg!(feature = "mut_key_record_clears") {
        proof {
            assert(keys_distinct(Seq::<Rec>::empty())) by {
                reveal(keys_distinct);
            }
        }
        return Vec::new();
    }
    let mut kept: Vec<Rec> = Vec::new();
    // Where each kept record came from (`src`) and where each source record went (`dst`): witnesses, so no
    // quantifier here has to find one.
    let ghost mut src: Seq<int> = Seq::empty();
    let ghost mut dst: Seq<int> = Seq::empty();
    proof {
        assert(keys_distinct(kept@)) by {
            reveal(keys_distinct);
        }
    }
    let mut n = 0;
    while n < rows.len()
        invariant
            n <= rows@.len(),
            src.len() == kept@.len(),
            dst.len() == n,
            keys_distinct(kept@),
            keys_distinct(rows@),
            forall|i: int| 0 <= i < kept@.len() ==> !((#[trigger] kept@[i]).scope@ == scope@ && kept@[i].key@ == key@),
            forall|i: int| 0 <= i < kept@.len() ==> 0 <= (#[trigger] src[i]) < n,
            forall|i: int| 0 <= i < kept@.len() ==> same(rows@[(#[trigger] src[i])], kept@[i]),
            forall|m: int|
                0 <= m < n && !((#[trigger] rows@[m]).scope@ == scope@ && rows@[m].key@ == key@) ==> {
                    &&& 0 <= dst[m] < kept@.len()
                    &&& same(kept@[dst[m]], rows@[m])
                },
        decreases rows@.len() - n,
    {
        let r = &rows[n];
        let ghost old_kept = kept@;
        let ghost old_src = src;
        let ghost old_dst = dst;
        if !(r.scope.as_str() == scope && r.key.as_str() == key) {
            kept.push(Rec { scope: r.scope.clone(), key: r.key.clone(), id: r.id.clone(), digest: r.digest.clone() });
            proof {
                let k = old_kept.len() as int;
                assert(kept@.len() == k + 1);
                assert forall|i: int| 0 <= i < k implies kept@[i] == old_kept[i] by {}
                assert(same(kept@[k], rows@[n as int]));
                src = src.push(n as int);
                dst = dst.push(k);
                assert forall|i: int| 0 <= i < k implies src[i] == old_src[i] by {}
                assert(src[k] == n as int);
                assert(!(kept@[k].scope@ == scope@ && kept@[k].key@ == key@));
                assert(kept@[k].scope@ == r.scope@ && kept@[k].key@ == r.key@);
                assert forall|i: int| 0 <= i < kept@.len() implies {
                    &&& !((#[trigger] kept@[i]).scope@ == scope@ && kept@[i].key@ == key@)
                    &&& 0 <= src[i] < n + 1
                    &&& same(rows@[src[i]], kept@[i])
                } by {
                    if i < k {
                        assert(kept@[i] == old_kept[i]);
                        assert(src[i] == old_src[i]);
                    }
                }
                assert forall|m: int| 0 <= m < n implies dst[m] == old_dst[m] by {}
                assert(keys_distinct(kept@)) by {
                    reveal(keys_distinct);
                    assert forall|a: int, b: int| 0 <= a < b < kept@.len() implies !(
                        (#[trigger] kept@[a]).scope@ == (#[trigger] kept@[b]).scope@
                            && kept@[a].key@ == kept@[b].key@) by {
                        if b == k {
                            let m = src[a];
                            assert(kept@[a] == old_kept[a]);
                            assert(m < n as int);
                            assert(!(rows@[m].scope@ == rows@[n as int].scope@
                                && rows@[m].key@ == rows@[n as int].key@));
                        } else {
                            assert(kept@[a] == old_kept[a]);
                            assert(kept@[b] == old_kept[b]);
                        }
                    }
                }
            }
        } else {
            proof {
                dst = dst.push(-1);
                assert(kept@ == old_kept);
                assert forall|i: int| 0 <= i < kept@.len() implies {
                    &&& !((#[trigger] kept@[i]).scope@ == scope@ && kept@[i].key@ == key@)
                    &&& 0 <= src[i] < n + 1
                    &&& same(rows@[src[i]], kept@[i])
                } by {}
                assert forall|m: int|
                    0 <= m < n + 1 && !((#[trigger] rows@[m]).scope@ == scope@ && rows@[m].key@ == key@) implies {
                    &&& 0 <= dst[m] < kept@.len()
                    &&& same(kept@[dst[m]], rows@[m])
                } by {
                    if m < n as int {
                        assert(dst[m] == old_dst[m]);
                    }
                }
            }
        }
        n += 1;
    }
    proof {
        assert(n == rows@.len());
        assert forall|i: int| 0 <= i < kept@.len() implies ((#[trigger] kept@[i]) == kept@[i]
            && exists|m: int| 0 <= m < rows@.len() && same(rows@[m], kept@[i])) by {
            assert(0 <= src[i] < rows@.len() && same(rows@[src[i]], kept@[i]));
        }
        assert forall|m: int|
            0 <= m < rows@.len() && !((#[trigger] rows@[m]).scope@ == scope@ && rows@[m].key@ == key@)
                implies exists|i: int| 0 <= i < kept@.len() && same(kept@[i], rows@[m]) by {
            assert(0 <= dst[m] < kept@.len() && same(kept@[dst[m]], rows@[m]));
        }
    }
    kept
}

/// K8 (the heart of `forget`): the records of every other job, all of them and no other: `kept` holds a copy of each
/// record that does not name the job `id` in `scope`, none that does, and no two of one key.
fn without_job(rows: &Vec<Rec>, scope: &str, id: &str) -> (kept: Vec<Rec>)
    requires
        keys_distinct(rows@),
    ensures
        forall|i: int| 0 <= i < kept@.len() ==> {
            &&& !((#[trigger] kept@[i]).scope@ == scope@ && kept@[i].id@ == id@)
            &&& exists|m: int| 0 <= m < rows@.len() && same(rows@[m], kept@[i])
        },
        forall|m: int|
            0 <= m < rows@.len() && !((#[trigger] rows@[m]).scope@ == scope@ && rows@[m].id@ == id@)
                ==> exists|i: int| 0 <= i < kept@.len() && same(kept@[i], rows@[m]),
        keys_distinct(kept@),
{
    let mut kept: Vec<Rec> = Vec::new();
    // Where each kept record came from (`src`) and where each source record went (`dst`): witnesses, so no
    // quantifier here has to find one.
    let ghost mut src: Seq<int> = Seq::empty();
    let ghost mut dst: Seq<int> = Seq::empty();
    proof {
        assert(keys_distinct(kept@)) by {
            reveal(keys_distinct);
        }
    }
    let mut n = 0;
    while n < rows.len()
        invariant
            n <= rows@.len(),
            src.len() == kept@.len(),
            dst.len() == n,
            keys_distinct(kept@),
            keys_distinct(rows@),
            forall|i: int| 0 <= i < kept@.len() ==> !((#[trigger] kept@[i]).scope@ == scope@ && kept@[i].id@ == id@),
            forall|i: int| 0 <= i < kept@.len() ==> 0 <= (#[trigger] src[i]) < n,
            forall|i: int| 0 <= i < kept@.len() ==> same(rows@[(#[trigger] src[i])], kept@[i]),
            forall|m: int|
                0 <= m < n && !((#[trigger] rows@[m]).scope@ == scope@ && rows@[m].id@ == id@) ==> {
                    &&& 0 <= dst[m] < kept@.len()
                    &&& same(kept@[dst[m]], rows@[m])
                },
        decreases rows@.len() - n,
    {
        let r = &rows[n];
        let ghost old_kept = kept@;
        let ghost old_src = src;
        let ghost old_dst = dst;
        if !(r.scope.as_str() == scope && r.id.as_str() == id) || cfg!(feature = "mut_key_take_forgets_none") {
            kept.push(Rec { scope: r.scope.clone(), key: r.key.clone(), id: r.id.clone(), digest: r.digest.clone() });
            proof {
                let k = old_kept.len() as int;
                assert(kept@.len() == k + 1);
                assert forall|i: int| 0 <= i < k implies kept@[i] == old_kept[i] by {}
                assert(same(kept@[k], rows@[n as int]));
                src = src.push(n as int);
                dst = dst.push(k);
                assert forall|i: int| 0 <= i < k implies src[i] == old_src[i] by {}
                assert(src[k] == n as int);
                assert(!(kept@[k].scope@ == scope@ && kept@[k].id@ == id@));
                assert(kept@[k].scope@ == r.scope@ && kept@[k].key@ == r.key@);
                assert forall|i: int| 0 <= i < kept@.len() implies {
                    &&& !((#[trigger] kept@[i]).scope@ == scope@ && kept@[i].id@ == id@)
                    &&& 0 <= src[i] < n + 1
                    &&& same(rows@[src[i]], kept@[i])
                } by {
                    if i < k {
                        assert(kept@[i] == old_kept[i]);
                        assert(src[i] == old_src[i]);
                    }
                }
                assert forall|m: int| 0 <= m < n implies dst[m] == old_dst[m] by {}
                assert(keys_distinct(kept@)) by {
                    reveal(keys_distinct);
                    assert forall|a: int, b: int| 0 <= a < b < kept@.len() implies !(
                        (#[trigger] kept@[a]).scope@ == (#[trigger] kept@[b]).scope@
                            && kept@[a].key@ == kept@[b].key@) by {
                        if b == k {
                            let m = src[a];
                            assert(kept@[a] == old_kept[a]);
                            assert(m < n as int);
                            assert(!(rows@[m].scope@ == rows@[n as int].scope@
                                && rows@[m].key@ == rows@[n as int].key@));
                        } else {
                            assert(kept@[a] == old_kept[a]);
                            assert(kept@[b] == old_kept[b]);
                        }
                    }
                }
            }
        } else {
            proof {
                dst = dst.push(-1);
                assert(kept@ == old_kept);
                assert forall|i: int| 0 <= i < kept@.len() implies {
                    &&& !((#[trigger] kept@[i]).scope@ == scope@ && kept@[i].id@ == id@)
                    &&& 0 <= src[i] < n + 1
                    &&& same(rows@[src[i]], kept@[i])
                } by {}
                assert forall|m: int|
                    0 <= m < n + 1 && !((#[trigger] rows@[m]).scope@ == scope@ && rows@[m].id@ == id@) implies {
                    &&& 0 <= dst[m] < kept@.len()
                    &&& same(kept@[dst[m]], rows@[m])
                } by {
                    if m < n as int {
                        assert(dst[m] == old_dst[m]);
                    }
                }
            }
        }
        n += 1;
    }
    proof {
        assert(n == rows@.len());
        assert forall|i: int| 0 <= i < kept@.len() implies ((#[trigger] kept@[i]) == kept@[i]
            && exists|m: int| 0 <= m < rows@.len() && same(rows@[m], kept@[i])) by {
            assert(0 <= src[i] < rows@.len() && same(rows@[src[i]], kept@[i]));
        }
        assert forall|m: int|
            0 <= m < rows@.len() && !((#[trigger] rows@[m]).scope@ == scope@ && rows@[m].id@ == id@)
                implies exists|i: int| 0 <= i < kept@.len() && same(kept@[i], rows@[m]) by {
            assert(0 <= dst[m] < kept@.len() && same(kept@[dst[m]], rows@[m]));
        }
    }
    kept
}

impl<C> Table<C> {
    /// The keys are distinct. `new` makes a table that satisfies it and every method that changes
    /// the table keeps it; the field is private, so no other table exists.
    pub closed spec fn wf(self) -> bool {
        &&& forall|i: int, j: int|
            0 <= i < j < self.entries@.len() ==> !key_eq(
                (#[trigger] self.entries@[i]).0,
                (#[trigger] self.entries@[j]).0,
            )
        &&& forall|i: int, j: int|
            0 <= i < j < self.recs@.len() ==> !(
                (#[trigger] self.recs@[i]).scope@ == (#[trigger] self.recs@[j]).scope@
                    && self.recs@[i].key@ == self.recs@[j].key@)
    }

    /// The ledger's records, in order.
    pub closed spec fn recs(self) -> Seq<Rec> {
        self.recs@
    }

    /// Some job is under `(scope, id)`.
    pub closed spec fn holds_at(self, scope: Seq<char>, id: Seq<char>) -> bool {
        exists|i: int|
            0 <= i < self.entries@.len() && (#[trigger] self.entries@[i]).0.0@ == scope
                && self.entries@[i].0.1@ == id
    }

    /// The ledger has a record: `key` of `scope` names job `id`, started with `digest`.
    pub closed spec fn recorded(self, scope: Seq<char>, key: Seq<char>, id: Seq<char>, digest: Seq<char>) -> bool {
        exists|i: int|
            0 <= i < self.recs@.len() && (#[trigger] self.recs@[i]).scope@ == scope
                && self.recs@[i].key@ == key && self.recs@[i].id@ == id && self.recs@[i].digest@ == digest
    }

    /// Some job is under `k`.
    pub closed spec fn holds(self, k: Key) -> bool {
        exists|i: int| 0 <= i < self.entries@.len() && key_eq((#[trigger] self.entries@[i]).0, k)
    }

    /// The job under `k` is `v`.
    pub closed spec fn at(self, k: Key, v: C) -> bool {
        exists|i: int|
            0 <= i < self.entries@.len() && key_eq((#[trigger] self.entries@[i]).0, k)
                && self.entries@[i].1 == v
    }

    /// The entries, in order.
    pub closed spec fn rows(self) -> Seq<(Key, C)> {
        self.entries@
    }

    pub fn new() -> (r: Self)
        ensures
            r.wf(),
            forall|k: Key| !r.holds(k),
    {
        Table { entries: Vec::new(), recs: Vec::new() }
    }

    /// Where `key` is: the first (and only) entry whose scope and id both equal. (`scope_matters`
    /// is false only under the `mut_scope_ignored` mutation, which looks an id up in any scope.)
    fn locate(&self, key: &Key, scope_matters: bool) -> (r: Option<usize>)
        ensures
            scope_matters ==> (r is Some ==> r.unwrap() < self.entries@.len() && key_eq(
                self.entries@[r.unwrap() as int].0,
                *key,
            )),
            scope_matters ==> (r is None ==> !self.holds(*key)),
            r is Some ==> r.unwrap() < self.entries@.len(),
    {
        let mut n = 0;
        while n < self.entries.len()
            invariant
                n <= self.entries@.len(),
                scope_matters ==> forall|i: int|
                    0 <= i < n ==> !key_eq((#[trigger] self.entries@[i]).0, *key),
            decreases self.entries@.len() - n,
        {
            let e = &self.entries[n];
            if (!scope_matters || e.0.0 == key.0) && e.0.1 == key.1 {
                return Some(n);
            }
            n += 1;
        }
        None
    }

    fn position(&self, key: &Key) -> (r: Option<usize>)
        ensures
            r is Some ==> r.unwrap() < self.entries@.len() && key_eq(
                self.entries@[r.unwrap() as int].0,
                *key,
            ),
            r is None ==> !self.holds(*key),
    {
        self.locate(key, true)
    }

    /// J1's observation: is the key in the table.
    pub fn is_held(&self, key: &Key) -> (r: bool)
        ensures
            r == self.holds(*key),
    {
        self.position(key).is_some()
    }

    pub fn admit(&self, key: &Key) -> (r: Admit)
        ensures
            self.holds(*key) ==> r is Exists,
            !self.holds(*key) ==> r is Fresh,
    {
        admit(self.is_held(key))
    }

    fn has_id(&self, scope: &str, id: &str) -> (r: bool)
        ensures
            r == self.holds_at(scope@, id@),
    {
        let mut n = 0;
        while n < self.entries.len()
            invariant
                n <= self.entries@.len(),
                forall|i: int|
                    0 <= i < n ==> !((#[trigger] self.entries@[i]).0.0@ == scope@ && self.entries@[i].0.1@ == id@),
            decreases self.entries@.len() - n,
        {
            let e = &self.entries[n];
            if e.0.0.as_str() == scope && e.0.1.as_str() == id {
                return true;
            }
            n += 1;
        }
        false
    }

    /// The ledger's record of start key `k` in `scope`, when the job it names is still in the table: that job's id,
    /// and whether the start is the one the key was used for: its stored digest is `digest` and the job's id is `id`
    /// (a client's id is part of what it asked for).
    fn lookup(&self, scope: &str, k: &str, digest: &str, id: &str) -> (r: Option<(String, bool)>)
        requires
            self.wf(),
        ensures
            forall|j: int|
                0 <= j < self.recs@.len() && (#[trigger] self.recs@[j]).scope@ == scope@ && self.recs@[j].key@ == k@
                    && self.holds_at(scope@, self.recs@[j].id@) ==> (r is Some && r->Some_0.0@ == self.recs@[j].id@
                    && r->Some_0.1 == (self.recs@[j].digest@ == digest@ && self.recs@[j].id@ == id@)),
            r is Some ==> exists|j: int|
                0 <= j < self.recs@.len() && (#[trigger] self.recs@[j]).scope@ == scope@ && self.recs@[j].key@ == k@
                    && self.holds_at(scope@, self.recs@[j].id@),
    {
        let mut n = 0;
        while n < self.recs.len()
            invariant
                n <= self.recs@.len(),
                self.wf(),
                forall|i: int|
                    0 <= i < n ==> !((#[trigger] self.recs@[i]).scope@ == scope@ && self.recs@[i].key@ == k@),
            decreases self.recs@.len() - n,
        {
            let r = &self.recs[n];
            if r.scope.as_str() == scope && r.key.as_str() == k {
                proof {
                    assert forall|j: int|
                        0 <= j < self.recs@.len() && (#[trigger] self.recs@[j]).scope@ == scope@
                            && self.recs@[j].key@ == k@ implies j == n as int by {
                        if j < n as int {
                        } else if j > n as int {
                            assert(!(self.recs@[n as int].scope@ == self.recs@[j].scope@
                                && self.recs@[n as int].key@ == self.recs@[j].key@));
                        }
                    }
                }
                if self.has_id(scope, r.id.as_str()) {
                    return Some((
                        r.id.clone(),
                        r.digest.as_str() == digest && (r.id.as_str() == id || cfg!(feature = "mut_key_id_ignored")),
                    ));
                }
                return None;
            }
            n += 1;
        }
        None
    }

    /// K1-K5: what a start of `(scope, id)` does, with the start key `key` (`None`: no key) and the spec digest
    /// `digest`. The ledger's record for the key counts only while its job is still in the table. The decision is
    /// [`start_decision`], over what the table and the ledger hold.
    pub fn begin(&self, scope: &str, id: &str, key: Option<&str>, digest: &str) -> (r: Begin)
        requires
            self.wf(),
        ensures
            // K1: a key already used for this command, by a job still in the table, replays that job.
            forall|j: int|
                0 <= j < self.recs().len() && key is Some && (#[trigger] self.recs()[j]).scope@ == scope@
                    && self.recs()[j].key@ == key->Some_0@ && self.holds_at(scope@, self.recs()[j].id@)
                    && self.recs()[j].digest@ == digest@ && self.recs()[j].id@ == id@ ==> (r is Replay
                    && r->Replay_0@ == id@ && self.holds_at(scope@, r->Replay_0@)),
            // K2: a key already used for another command, or under another id, is refused, as that.
            forall|j: int|
                0 <= j < self.recs().len() && key is Some && (#[trigger] self.recs()[j]).scope@ == scope@
                    && self.recs()[j].key@ == key->Some_0@ && self.holds_at(scope@, self.recs()[j].id@)
                    && self.recs()[j].digest@ != digest@ ==> r == Begin::Refuse(Refusal::KeyReused),
            forall|j: int|
                0 <= j < self.recs().len() && key is Some && (#[trigger] self.recs()[j]).scope@ == scope@
                    && self.recs()[j].key@ == key->Some_0@ && self.holds_at(scope@, self.recs()[j].id@)
                    && self.recs()[j].id@ != id@ ==> r == Begin::Refuse(Refusal::KeyReused),
            // K3, K5: with no such record, a free id starts and a held one is refused.
            key is None ==> (r == (if self.holds_at(scope@, id@) { Begin::Refuse(Refusal::IdExists) } else { Begin::Start })),
            (key is Some && !(exists|j: int|
                0 <= j < self.recs().len() && (#[trigger] self.recs()[j]).scope@ == scope@
                    && self.recs()[j].key@ == key->Some_0@ && self.holds_at(scope@, self.recs()[j].id@)))
                ==> (r == (if self.holds_at(scope@, id@) { Begin::Refuse(Refusal::IdExists) } else { Begin::Start })),
            // K4: a start with no key never replays and is never `KeyReused`.
            key is None ==> (!(r is Replay) && r != Begin::Refuse(Refusal::KeyReused)),
    {
        // J1: the id is the claim; `admit` is where that decision is made.
        let id_held = match admit(self.has_id(scope, id)) {
            Admit::Exists => true,
            Admit::Fresh => false,
        };
        let by_key = match key {
            Some(k) => self.lookup(scope, k, digest, id),
            None => {
                if cfg!(feature = "mut_unkeyed_replays") && id_held {
                    Some((id.to_string(), true))
                } else {
                    None
                }
            },
        };
        proof {
            if key is Some && by_key is Some && !cfg!(feature = "mut_unkeyed_replays") {
                // The witness lookup promised, named in `recs()`'s own terms.
                let j = choose|j: int|
                    0 <= j < self.recs@.len() && (#[trigger] self.recs@[j]).scope@ == scope@
                        && self.recs@[j].key@ == key->Some_0@ && self.holds_at(scope@, self.recs@[j].id@);
                assert(self.recs()[j] == self.recs@[j]);
            }
        }
        start_decision(id_held, by_key)
    }

    /// K7: write a start key's record. A key's record is one: a second record of the same key in the same scope
    /// replaces the first (a record whose job is gone); every other key's record stays.
    #[verifier::rlimit(40)]
    pub fn record(&mut self, rec: Rec)
        requires
            old(self).wf(),
        ensures
            final(self).wf(),
            final(self).rows() == old(self).rows(),
            final(self).recorded(rec.scope@, rec.key@, rec.id@, rec.digest@),
            forall|s: Seq<char>, k: Seq<char>, j: Seq<char>, d: Seq<char>|
                !(s == rec.scope@ && k == rec.key@) ==> (final(self).recorded(s, k, j, d)
                    == old(self).recorded(s, k, j, d)),
    {
        let ghost before = self.recs@;
        proof {
            assert(keys_distinct(self.recs@)) by {
                reveal(keys_distinct);
            }
        }
        let mut kept = others(&self.recs, rec.scope.as_str(), rec.key.as_str());
        let ghost kept_before_push = kept@;
        let ghost scope = rec.scope@;
        let ghost key = rec.key@;
        let ghost id = rec.id@;
        let ghost digest = rec.digest@;
        kept.push(rec);
        self.recs = kept;
        proof {
            reveal(keys_distinct);
            let last = kept_before_push.len() as int;
            assert(self.recs@.len() == last + 1);
            assert(forall|i: int| 0 <= i < last ==> self.recs@[i] == kept_before_push[i]);
            assert(self.recs@[last].scope@ == scope && self.recs@[last].key@ == key);
            assert(self.recs@[last].id@ == id && self.recs@[last].digest@ == digest);
            assert(self.recorded(scope, key, id, digest));
            assert forall|a: int, b: int| 0 <= a < b < self.recs@.len() implies !(
                (#[trigger] self.recs@[a]).scope@ == (#[trigger] self.recs@[b]).scope@
                    && self.recs@[a].key@ == self.recs@[b].key@) by {
                assert(self.recs@[a] == kept_before_push[a]);
                if b != last {
                    assert(self.recs@[b] == kept_before_push[b]);
                }
            }
            assert forall|s: Seq<char>, k: Seq<char>, j: Seq<char>, d: Seq<char>|
                !(s == scope && k == key) implies (self.recorded(s, k, j, d)
                    == old(self).recorded(s, k, j, d)) by {
                if self.recorded(s, k, j, d) {
                    let i = choose|i: int| 0 <= i < self.recs@.len() && self.recs@[i].scope@ == s
                        && self.recs@[i].key@ == k && self.recs@[i].id@ == j && self.recs@[i].digest@ == d;
                    assert(i != last);
                    assert(self.recs@[i] == kept_before_push[i]);
                    let m = choose|m: int| 0 <= m < before.len() && same(before[m], kept_before_push[i]);
                    assert(old(self).recs@[m].scope@ == s && old(self).recs@[m].key@ == k);
                }
                if old(self).recorded(s, k, j, d) {
                    let m = choose|m: int| 0 <= m < before.len() && before[m].scope@ == s
                        && before[m].key@ == k && before[m].id@ == j && before[m].digest@ == d;
                    let i = choose|i: int| 0 <= i < kept_before_push.len() && same(kept_before_push[i], before[m]);
                    assert(self.recs@[i] == kept_before_push[i]);
                }
            }
        }
    }

    /// K8: drop the records of the job under `(scope, id)` and no other record.
    fn forget(&mut self, scope: &str, id: &str)
        requires
            old(self).wf(),
        ensures
            final(self).wf(),
            final(self).rows() == old(self).rows(),
            forall|s: Seq<char>, k: Seq<char>, j: Seq<char>, d: Seq<char>|
                final(self).recorded(s, k, j, d) ==> (old(self).recorded(s, k, j, d)
                    && !(s == scope@ && j == id@)),
            forall|s: Seq<char>, k: Seq<char>, j: Seq<char>, d: Seq<char>|
                old(self).recorded(s, k, j, d) && !(s == scope@ && j == id@) ==> final(self).recorded(s, k, j, d),
    {
        let ghost before = self.recs@;
        proof {
            assert(keys_distinct(self.recs@)) by {
                reveal(keys_distinct);
            }
        }
        let kept = without_job(&self.recs, scope, id);
        self.recs = kept;
        proof {
            reveal(keys_distinct);
            assert forall|s: Seq<char>, k: Seq<char>, j: Seq<char>, d: Seq<char>|
                self.recorded(s, k, j, d) implies (old(self).recorded(s, k, j, d) && !(s == scope@ && j == id@)) by {
                let i = choose|i: int| 0 <= i < self.recs@.len() && self.recs@[i].scope@ == s
                    && self.recs@[i].key@ == k && self.recs@[i].id@ == j && self.recs@[i].digest@ == d;
                let m = choose|m: int| 0 <= m < before.len() && same(before[m], self.recs@[i]);
                assert(old(self).recs@[m].scope@ == s);
            }
            assert forall|s: Seq<char>, k: Seq<char>, j: Seq<char>, d: Seq<char>|
                old(self).recorded(s, k, j, d) && !(s == scope@ && j == id@) implies self.recorded(s, k, j, d) by {
                let m = choose|m: int| 0 <= m < before.len() && before[m].scope@ == s
                    && before[m].key@ == k && before[m].id@ == j && before[m].digest@ == d;
                let i = choose|i: int| 0 <= i < self.recs@.len() && same(self.recs@[i], before[m]);
                assert(self.recs@[i].scope@ == s);
            }
        }
    }

    /// Put a job in its key: only after [`Table::admit`] said `Fresh`, under the same lock. An
    /// occupied key is replaced (the old job is dropped), never duplicated.
    pub fn insert(&mut self, key: Key, job: C)
        requires
            old(self).wf(),
        ensures
            final(self).wf(),
            final(self).at(key, job),
            forall|k: Key| !key_eq(k, key) ==> (final(self).holds(k) == old(self).holds(k)),
    {
        let ghost before = self.entries@;
        match self.position(&key) {
            Some(i) => {
                let ghost old_key = before[i as int].0;
                let _ = self.entries.remove(i);
                self.entries.insert(i, (key, job));
                proof {
                    assert(self.entries@ =~= before.update(i as int, (key, job)));
                    assert(key_eq(old_key, key));
                    assert(self.entries@[i as int] == (key, job));
                    assert(self.at(key, job));
                    assert forall|k: Key| !key_eq(k, key) implies (self.holds(k) == old(self).holds(k)) by {
                        if self.holds(k) {
                            let j = choose|j: int| 0 <= j < self.entries@.len() && key_eq(self.entries@[j].0, k);
                            assert(j != i as int);
                            assert(before[j] == self.entries@[j]);
                        }
                        if old(self).holds(k) {
                            let j = choose|j: int| 0 <= j < before.len() && key_eq(before[j].0, k);
                            assert(j != i as int);
                            assert(self.entries@[j] == before[j]);
                        }
                    }
                    assert forall|a: int, b: int| 0 <= a < b < self.entries@.len() implies !key_eq(
                        (#[trigger] self.entries@[a]).0,
                        (#[trigger] self.entries@[b]).0,
                    ) by {
                        if a == i as int {
                            assert(before[b] == self.entries@[b]);
                            assert(!key_eq(before[a].0, before[b].0));
                        } else if b == i as int {
                            assert(before[a] == self.entries@[a]);
                        } else {
                            assert(before[a] == self.entries@[a]);
                            assert(before[b] == self.entries@[b]);
                        }
                    }
                }
            },
            None => {
                self.entries.push((key, job));
                proof {
                    assert(self.entries@ =~= before.push((key, job)));
                    assert(self.entries@[before.len() as int] == (key, job));
                    assert(self.at(key, job));
                    assert forall|k: Key| !key_eq(k, key) implies (self.holds(k) == old(self).holds(k)) by {
                        if self.holds(k) {
                            let j = choose|j: int| 0 <= j < self.entries@.len() && key_eq(self.entries@[j].0, k);
                            assert(j < before.len());
                            assert(before[j] == self.entries@[j]);
                        }
                        if old(self).holds(k) {
                            let j = choose|j: int| 0 <= j < before.len() && key_eq(before[j].0, k);
                            assert(self.entries@[j] == before[j]);
                        }
                    }
                    assert forall|a: int, b: int| 0 <= a < b < self.entries@.len() implies !key_eq(
                        (#[trigger] self.entries@[a]).0,
                        (#[trigger] self.entries@[b]).0,
                    ) by {
                        if b == before.len() as int {
                            assert(before[a] == self.entries@[a]);
                            assert(!old(self).holds(key));
                        } else {
                            assert(before[a] == self.entries@[a]);
                            assert(before[b] == self.entries@[b]);
                        }
                    }
                }
            },
        }
    }

    /// J2 (exact key): the job at `key` and no other (`None` for a free key, and for a key whose
    /// scope or id differs).
    pub fn get(&self, key: &Key) -> (r: Option<C>)
        where
            C: Clone,
        ensures
            r is None <==> !self.holds(*key),
            r is Some ==> exists|v: C| self.at(*key, v) && cloned::<C>(v, r.unwrap()),
    {
        match self.locate(key, !cfg!(feature = "mut_scope_ignored")) {
            Some(i) => {
                let c = self.entries[i].1.clone();
                proof {
                    assert(self.at(*key, self.entries@[i as int].1));
                }
                Some(c)
            },
            None => None,
        }
    }

    /// J2: the jobs of `scope` that `pick` names, and no other scope's: each result is an entry of
    /// the table, in the scope and named; each such entry is a result.
    pub fn in_scope(&self, scope: &str, pick: Pick<'_>) -> (r: Vec<(Key, C)>)
        where
            C: Clone,
        ensures
            forall|j: int|
                0 <= j < r@.len() ==> {
                    &&& (#[trigger] r@[j]).0.0@ == scope@
                    &&& pick.names(r@[j].0.1@)
                    &&& exists|v: C| self.at(r@[j].0, v) && cloned::<C>(v, r@[j].1)
                },
            forall|i: int|
                0 <= i < self.rows().len() && (#[trigger] self.rows()[i]).0.0@ == scope@
                    && pick.names(self.rows()[i].0.1@) ==> exists|j: int|
                    0 <= j < r@.len() && key_eq((#[trigger] r@[j]).0, self.rows()[i].0),
    {
        let mut out: Vec<(Key, C)> = Vec::new();
        let mut n = 0;
        while n < self.entries.len()
            invariant
                n <= self.entries@.len(),
                forall|j: int|
                    0 <= j < out@.len() ==> {
                        &&& (#[trigger] out@[j]).0.0@ == scope@
                        &&& pick.names(out@[j].0.1@)
                        &&& exists|v: C| self.at(out@[j].0, v) && cloned::<C>(v, out@[j].1)
                    },
                forall|i: int|
                    0 <= i < n && (#[trigger] self.entries@[i]).0.0@ == scope@ && pick.names(
                        self.entries@[i].0.1@,
                    ) ==> exists|j: int|
                        0 <= j < out@.len() && key_eq((#[trigger] out@[j]).0, self.entries@[i].0),
            decreases self.entries@.len() - n,
        {
            let e = &self.entries[n];
            let ghost old_out = out@;
            if visible(e.0.0.as_str() == scope, pick.has(e.0.1.as_str())) {
                let k = (e.0.0.clone(), e.0.1.clone());
                let c = e.1.clone();
                out.push((k, c));
                proof {
                    let v = self.entries@[n as int].1;
                    assert(self.at(out@[old_out.len() as int].0, v));
                    assert(key_eq(out@[old_out.len() as int].0, self.entries@[n as int].0));
                    assert(cloned::<C>(v, out@[old_out.len() as int].1));
                    assert(out@[old_out.len() as int].0.0@ == scope@);
                    assert(pick.names(out@[old_out.len() as int].0.1@));
                    assert forall|j: int| 0 <= j < out@.len() implies {
                        &&& (#[trigger] out@[j]).0.0@ == scope@
                        &&& pick.names(out@[j].0.1@)
                        &&& exists|v: C| self.at(out@[j].0, v) && cloned::<C>(v, out@[j].1)
                    } by {
                        if j < old_out.len() {
                            assert(out@[j] == old_out[j]);
                        }
                    }
                    assert forall|i: int|
                        0 <= i < n + 1 && (#[trigger] self.entries@[i]).0.0@ == scope@ && pick.names(
                            self.entries@[i].0.1@,
                        ) implies exists|j: int|
                        0 <= j < out@.len() && key_eq((#[trigger] out@[j]).0, self.entries@[i].0) by {
                        if i < n as int {
                            let j = choose|j: int| 0 <= j < old_out.len() && key_eq(old_out[j].0, self.entries@[i].0);
                            assert(out@[j] == old_out[j]);
                        } else {
                            assert(key_eq(out@[old_out.len() as int].0, self.entries@[i].0));
                        }
                    }
                }
            }
            n += 1;
        }
        out
    }

    /// J3 and J10: take the `checked` jobs out of the table; the jobs that were taken, each with
    /// its key. An entry is taken only if the job under its key is still the one that was checked
    /// (`same`: the shell's pointer identity), so a key that is gone, or now holds a successor, is
    /// skipped (J10). A job that was taken is gone: its key resolves to nothing afterwards (J3).
    pub fn take(&mut self, checked: &[(Key, C)], same: impl Fn(&C, &C) -> bool) -> (taken: Vec<(Key, C)>)
        where
            C: Clone,
        requires
            old(self).wf(),
            forall|a: &C, b: &C| same.requires((a, b)),
        ensures
            final(self).wf(),
            forall|k: Key| final(self).holds(k) ==> old(self).holds(k),
            forall|j: int|
                0 <= j < taken@.len() ==> {
                    &&& !final(self).holds((#[trigger] taken@[j]).0)
                    &&& exists|n: int, v: C|
                        0 <= n < checked@.len() && key_eq(checked@[n].0, taken@[j].0)
                            && old(self).at(taken@[j].0, v) && cloned::<C>(v, taken@[j].1)
                            && same.ensures((&v, &checked@[n].1), true)
                },
    {
        let ghost start = *self;
        let mut taken: Vec<(Key, C)> = Vec::new();
        let mut n = 0;
        while n < checked.len()
            invariant
                n <= checked@.len(),
                self.wf(),
                forall|a: &C, b: &C| same.requires((a, b)),
                forall|k: Key| self.holds(k) ==> start.holds(k),
                forall|k: Key, v: C| self.at(k, v) ==> start.at(k, v),
                forall|j: int|
                    0 <= j < taken@.len() ==> {
                        &&& !self.holds((#[trigger] taken@[j]).0)
                        &&& exists|m: int, v: C|
                            0 <= m < n && key_eq(checked@[m].0, taken@[j].0) && start.at(
                                taken@[j].0,
                                v,
                            ) && cloned::<C>(v, taken@[j].1) && same.ensures(
                                (&v, &checked@[m].1),
                                true,
                            )
                    },
            decreases checked.len() - n,
        {
            let ghost before = *self;
            let (k, c) = &checked[n];
            if let Some(i) = self.position(k) {
                if takes(same(&self.entries[i].1, c)) {
                    if cfg!(feature = "mut_remove_keeps_entry") {
                        taken.push(((k.0.clone(), k.1.clone()), self.entries[i].1.clone()));
                    } else {
                        let (key, job) = self.entries.remove(i);
                        taken.push((key, job));
                        self.forget(k.0.as_str(), k.1.as_str());
                    }
                }
            }
            n += 1;
        }
        taken
    }

    /// Every job in the table, any scope.
    pub fn all(&self) -> (r: Vec<(Key, C)>)
        where
            C: Clone,
        ensures
            r@.len() == self.rows().len(),
    {
        let mut out = Vec::new();
        let mut n = 0;
        while n < self.entries.len()
            invariant
                n <= self.entries@.len(),
                out@.len() == n,
            decreases self.entries@.len() - n,
        {
            let e = &self.entries[n];
            out.push(((e.0.0.clone(), e.0.1.clone()), e.1.clone()));
            n += 1;
        }
        out
    }
}

} // verus!

impl Named {
    pub fn as_str(self) -> &'static str {
        match self {
            Named::Running => "running",
            Named::Exited => "exited",
            Named::Ended => "ended",
        }
    }
}

impl State {
    pub fn kind(&self) -> Option<&str> {
        match &self.claim {
            Claim::Kept { kind, .. } => kind.as_deref(),
            Claim::Held => None,
        }
    }
}

impl<C> Table<C> {
    /// The ledger's records (the model's state hashes them).
    pub fn records(&self) -> Vec<Rec> {
        self.recs.clone()
    }
}

impl<C> Default for Table<C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: Clone> Clone for Table<C> {
    fn clone(&self) -> Self {
        Self {
            entries: self.entries.clone(),
            recs: self.recs.clone(),
        }
    }
}

impl<C: std::fmt::Debug> std::fmt::Debug for Table<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map()
            .entries(self.entries.iter().map(|(k, c)| (k, c)))
            .finish()
    }
}

/// Two tables are equal when they hold the same jobs under the same keys, whatever order they came in.
impl<C: PartialEq> PartialEq for Table<C> {
    fn eq(&self, other: &Self) -> bool {
        self.entries.len() == other.entries.len()
            && self.recs.len() == other.recs.len()
            && self.recs.iter().all(|r| other.recs.contains(r))
            && self
                .entries
                .iter()
                .all(|(k, c)| other.entries.iter().any(|(k2, c2)| k == k2 && c == c2))
    }
}

impl<C: Eq> Eq for Table<C> {}

#[cfg(test)]
mod adopted_status_tests {
    use super::adopted_status;

    /// R6 (red under `mut_adopted_status_lost`): what the job's parent left is the job's status where the row
    /// has none; the row's own stands before it; with neither, none, or the lost one
    /// for a job a stop killed.
    #[test]
    fn a_status_left_in_the_spool_is_the_jobs() {
        assert_eq!(
            adopted_status(None, Some((7, None)), false),
            Some((7, None))
        );
        assert_eq!(
            adopted_status(Some((3, None)), Some((7, None)), true),
            Some((3, None))
        );
        assert_eq!(adopted_status(None, None, false), None);
        assert_eq!(
            adopted_status(None, None, true),
            Some((super::LOST_CODE, None))
        );
    }
}
