//! Stateright model of execd's job table: `jobs.rs` over `job_kernel`.
//!
//! It checks every interleaving of two scopes (`A`, `B`) that both use the ids `x` and `y`, up to
//! three jobs, two clients holding a stream, and the environment a job runs in: the shell dying
//! with its group alive or not, a descendant outliving it, `kill` leaving survivors, a pump
//! reading, the ring evicting its oldest byte, the supervisor noticing each change, a held
//! stream's connection dropping at any point.
//!
//! ## Faithfulness
//!
//! Every decision is made by the REAL kernel (`execd::job_kernel`), the functions production calls:
//! `Table::{admit, insert, get, in_scope, take}` under the table's lock, `step` under a job's, and
//! `window` and `follow` for output offsets. The model owns only the environment (processes,
//! the ring's byte counters, the clients, who spawned what) and the shell's effects the kernel's
//! actions name (a `Kill` ends the group, a `Take` removes the entry then marks the job taken).
//! Transitions match the shell one for one: the same event order, the same lookups by key (a
//! stream looks its job up by key on every frame, as `follow` does).
//!
//! Each property is judged against the environment's own facts (which scope spawned which job,
//! whether a process is alive, what the supervisor saw), never by asking the kernel what it should
//! have done.
//!
//! ## Properties
//!
//! - J1 an id is the claim on a job: a start never replaces a job that is in the table.
//!   (execd has no cap: the agent bounds its jobs; see `ARCHITECTURE.md`.)
//! - J2 scope isolation: no operation resolves a job of another scope.
//! - J3 a removed job never answers again: no operation resolves it, a stream attached to it never
//!   reads or kills a later job of the same id, and it owes no callback.
//! - J4 an ended job's code, signal, time and end offset never change (state check here; the
//!   kernel's `step` is checked over every phase and event by `ended_is_final`).
//! - J5 output: a read never starts before the oldest byte held, a stream sends each byte once and
//!   in order, and a gap is exactly what was dropped.
//! - J6 a kept job never dies with a held client's connection, and `Kept` never goes back to `Held`.
//! - J7 no orphan: a job is taken out of the table only with its group empty, so nothing is left
//!   running that the table cannot name.
//! - J10 a take removes only the job that was checked (`remove`/`wipe` await the group between the
//!   check and the take, and the key may hold a successor by then), never its key's successor.
//! - J8 no signal reaches an ended job's group (its number may be reused).
//! - L1 (bounded measure `k = 1`): an ended job can always be removed by `remove`, whatever its
//!   group number now names.
//! - L2 (`k = 1`): a stream that has sent everything of an ended job sends its final frame next.
//!   Fairness assumed: the supervisor and the stream task are always scheduled.
//! - K1 a start with a key never runs a second job for a key and spec already in the table: the retry of a
//!   start whose answer was lost (`StartKeyed` again with the same key and spec, at any later point, across
//!   a `Restart` of execd too) answers the first job.
//! - K2 a replay names the job that was started under that key and spec, and a key used for another spec
//!   never starts.
//! - K3 (`k = 1`, the liveness partner of K2's and J1's refusals): a retry of a keyed start whose job is in
//!   the table is answered with that job, and a fresh key on a free id starts, whatever came before (a
//!   restart, a removal, another key's record).
//! - K4 a start with no key never replays.
//!
//! - PT1 a `PATCH`'s fields apply exactly as the client sent them, in any order of patches: a `seen` never
//!   drops the `notify` an earlier patch set, a `notify` never moves `seen`, and each of two interleaved
//!   patches' fields lands (judged against the client's own record of what it asked, kept here).
//! - PT2 a `DELETE ?mark=` stops and removes only the incarnation the mark names: a job restarted under the
//!   same id between the decision and the take is neither stopped nor taken.
//! - PT3 a `signal` or `stop` that reaches nothing says why, and says what the world was: sent to a running
//!   job, `ended` for an ended one, `absent` for a signal to a job with no group yet (judged against the supervisor's facts).
//! - O1 every spawned job gets a supervisor, and O2 an accepted `kill` ends its job or reports a survivor,
//!   whenever the client leaves (`LEAVES`). Both are liveness under F, weak fairness on execd's own tasks: a
//!   step execd owns is taken while it stays enabled; the world may take none of its own. Every execd step
//!   uses up work (a spawn, a supervisor, a kill's escalation and answer, a reap), so F is checked as: in every
//!   state where execd has no step left (`St::execd_idle`), the property holds. A process stuck in the kernel
//!   outlives `SIGKILL` (`A::Stuck`).
//! - P1 (`CRASHES`) a process that runs belongs to a job in the table with a supervisor, and a job whose
//!   processes are gone is ended, whatever execd was doing when it died. Liveness under F, as O1.
//! - S1 a stop of a job whose process is not spawned yet is owed, never lost: the spawn kills the group at once, so the
//!   job never runs (judged against the model's own record of which stops reached a job before its spawn).
//!
//! A client that leaves (`A::LeaveStart`, `A::LeaveKill`), where a job operation's handler waits: a start
//! before its spawn (the claim's write: `ClaimGuard` takes the row) and after it (the save, before the
//! supervisor); a `kill`/`wipe` between `SIGTERM` and `SIGKILL` and before its removal. execd runs these on
//! tasks of their own (`jobs::owned`), so only a start before its spawn is called off; under
//! `mut_op_in_handler` the operation is dropped where it waits.
//!
//! Not covered of a leaving client: a `PATCH`'s ledger write (this model has no ledger to lose it); a retire's count of an operation whose client left (`inflight_model`
//! owns the gate); a `resize`, which stays with its client (its one frame to the keeper can be dropped, and
//! T1-live here assumes it lands); a client that leaves during `await_ended`, `remove`'s own wait
//! or a `write` (none changes a job after the wait in a way the model has).
//!
//! `CRASHES` is `LEAVES_DELETE` with execd dying at any step (`A::RestartAll`, `A::SpawnCrash`), so also while an
//! owned operation (`jobs::owned`) is still finishing, and with two stops of one job in flight. A stop that execd
//! died on before it signalled was never accepted: nothing is owed for it. One that signalled stays owed (S2). The
//! jobs are fenced: a restart kills the cgroup of a job the ledger does not give back (`orphan_action`). Of an
//! unfenced host only the cut between an unkeyed start's spawn and its save is checked (F6, its own test).
//! Not covered of a crash: the ledger is the table (a save that is late or fails is not modelled), and a
//! `remove` or `wipe` is one step here unless it is a kill's.
//!
//! Not modelled: bytes (the ring is two counters: its content is the fuzz target `ring`'s), stdin (its decisions, `stdin_plan` and
//! `admit_waiter`, are the kernel's and proven in Verus; this model only checks production calls them),
//! the notify kernel (`exec-notify`'s own), and time (the kernel reads none: `now` is only
//! recorded).
//!
//! ## Mutations
//!
//! `cargo test -p beyond-execd --features <mut> --test job_model the_mutation` MUST pass only when
//! the named property is red: see `crates/execd/ARCHITECTURE.md` for the feature → property table.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use execd::job_kernel::{
    self as kernel, Act, Admit, Alive, Attach, Begin, Ev, Follow, Gate, Keeping, Key, Launch,
    Notify, Persist, Phase, Pick, Rec, Recovery, Removal, Resizable, Size, State, Sweep, Term,
    Unsent,
};
use stateright::{Checker, Expectation, Model, Property};

const V_J1: u32 = 1;
const V_J2: u32 = 2;
const V_J3: u32 = 4;
const V_J5: u32 = 8;
const V_J6: u32 = 16;
const V_J7: u32 = 32;
const V_J8: u32 = 64;
const V_J9: u32 = 128;
const V_J10: u32 = 256;
const V_M1: u32 = 512;
const V_M3: u32 = 1024;
const V_M7: u32 = 2048;
const V_T1: u32 = 1 << 12;
const V_T6: u32 = 1 << 13;
const V_T7: u32 = 1 << 14;
const V_T9: u32 = 1 << 15;
const V_T10: u32 = 1 << 16;
const V_T12: u32 = 1 << 17;
const V_K1: u32 = 1 << 18;
const V_K2: u32 = 1 << 19;
const V_K4: u32 = 1 << 20;
const V_K10: u32 = 1 << 21;
const V_K16: u32 = 1 << 22;
const V_PT2: u32 = 1 << 23;
const V_PT3: u32 = 1 << 24;
const V_S1: u32 = 1 << 25;

/// The terminal's size at its start, and the sizes a client may ask for (the last is outside the bounds).
const START: Size = Size { cols: 80, rows: 24 };
const SIZES: [Size; 3] = [
    Size {
        cols: 100,
        rows: 30,
    },
    Size { cols: 80, rows: 24 },
    Size {
        cols: 0,
        rows: 1025,
    },
];

fn key(scope: u8, id: u8) -> Key {
    (format!("S{scope}"), format!("i{id}"))
}

fn scope_name(scope: u8) -> String {
    format!("S{scope}")
}

/// Where a job's supervisor task is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Sup {
    /// Not spawned yet.
    Idle,
    /// Spawned, and its start still owes it a supervisor and a tail (the save is awaited between).
    Unstarted,
    /// Waiting for the shell.
    Wait,
    /// Said the shell exited; waiting for the group to empty.
    Reported,
    /// The group is empty: the pumps are drained, the end is next.
    Reaping,
    Done,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Sim {
    scope: u8,
    id: u8,
    k: State,
    /// The shell lives.
    shell: bool,
    /// A descendant in the group lives.
    desc: bool,
    /// The pumps run.
    pumps: bool,
    sup: Sup,
    /// The ring holds `[base, end)`.
    base: u8,
    end: u8,
    /// What the job's end was when the supervisor recorded it: `(code, signal, end offset)`.
    snap: Option<(i32, Option<i32>, u8)>,
    /// A restart found the job over with its files not read to their ends: what the last read will still add.
    unread: Option<u8>,
    was_kept: bool,
    /// A terminal job (the model's `term` runs): its facts below are the environment's.
    term: bool,
    /// Its keeper holds the master.
    keeper: bool,
    /// execd holds a connection to the keeper.
    handle: bool,
    /// A foreground command of the session in a group of its own, which carries the job's mark.
    fg: bool,
    /// The size on the master, and the last size a client was told was accepted.
    applied: Option<Size>,
    asked: Option<Size>,
    /// The incarnation's mark: one per job, so two jobs of one id never share it.
    mark: String,
    /// The start's key and spec (the model's own record of what the client sent), `None` for an unkeyed start.
    idem: Option<(u8, u8)>,
    /// A restart dropped this keyed job's claim while its process may have been spawned: whatever starts for its key
    /// next would be a second spawn (K9). The model's own fact, never the kernel's.
    orphan: bool,
    /// How far a keyed start's claim step is (K10): the claim's write, then the spawn.
    claimed: Claimed,
    /// What the clients asked of the job's `notify` and `seen` (PT1): the model's own record, from each
    /// patch's own fields, never from the kernel.
    want_notify: bool,
    want_seen: u8,
    /// A stop of this job reached it while its process was not spawned yet (S1): the model's own record,
    /// from the environment's fact (the supervisor is idle), never from the kernel.
    stop_asked: bool,
    /// Its start was dropped with its client after the spawn: nothing will supervise it.
    start_dropped: bool,
    /// A process of it is stuck in the kernel: `SIGKILL` does not end it.
    stuck: bool,
    /// A `kill` of it was accepted (the model's record: the stop acted or is owed).
    kill_accepted: bool,
    /// A `kill`'s answer named it as a survivor.
    survivor: bool,
}

/// A `kill`, `wipe` or `DELETE` between its `SIGTERM` and its answer (`stop_jobs`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Killing {
    /// Signalled.
    targets: Vec<usize>,
    /// Still spawning when asked: their spawn kills them (S1), and the answer waits for that.
    owed: Vec<usize>,
    /// What its removal looks at, when it removes.
    named: Vec<(Key, usize)>,
    remove: bool,
    /// `SIGKILL` has been sent.
    escalated: bool,
    /// A REST `DELETE`, which runs in its request's handler.
    rest_delete: bool,
}

/// A keyed start's claim step, as the environment saw it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Claimed {
    /// Its claim has not been written yet: nothing may spawn.
    Pending,
    /// Its claim is on disk, or the start has no key.
    Durable,
    /// Its claim is not on disk and the start went on to spawn (the kernel said `Spawn`).
    Unsaved,
}

impl Sim {
    /// The world's fact that the job's processes are gone and execd has seen it: told, or withheld.
    fn over(&self) -> bool {
        self.snap.is_some() || self.unread.is_some()
    }

    fn alive(&self) -> bool {
        self.shell || self.desc || self.fg
    }

    /// F5: a restart's sweep of the cgroup of a job the ledger did not give back.
    fn sweep_fence(&mut self) {
        if kernel::fence::orphan_action(false) == kernel::fence::Orphan::Kill {
            self.shell = false;
            self.desc = false;
            self.fg = false;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Cl {
    Idle,
    /// A held start whose process is not yet spawned.
    Pending,
    Following,
    Done,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Client {
    st: Cl,
    scope: u8,
    id: u8,
    /// The job it was attached to (the model's handle).
    job: usize,
    hold: bool,
    sent: u8,
    told: bool,
    /// The stream carries output (`false`: a status-only attach).
    output: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct St {
    table: kernel::Table<usize>,
    sims: Vec<Sim>,
    clients: Vec<Client>,
    /// A `remove`/`wipe` that decided (`removable`) and has not yet taken: the shell awaits the
    /// group between the two, and other clients' operations run then.
    pending: Vec<(Key, usize)>,
    /// The stops in flight, sorted: which was asked first decides nothing.
    killing: Vec<Killing>,
    bad: u32,
    /// Restarts of execd so far.
    restarts: u8,
}

impl std::hash::Hash for St {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        let mut all = self.table.all();
        all.sort();
        all.hash(h);
        let mut recs: Vec<_> = self
            .table
            .records()
            .into_iter()
            .map(|r| (r.scope, r.key, r.id, r.digest))
            .collect();
        recs.sort();
        recs.hash(h);
        (
            &self.sims,
            &self.clients,
            &self.pending,
            &self.killing,
            self.bad,
            self.restarts,
        )
            .hash(h);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum A {
    Start {
        scope: u8,
        id: u8,
        client: Option<usize>,
    },
    /// A keyed start: the first send, or the retry of one whose answer was lost.
    StartKeyed {
        scope: u8,
        id: u8,
        key: u8,
        spec: u8,
    },
    /// execd restarts: its table is gone and the ledger's jobs come back as `recover` decides.
    RestartAll,
    /// A keyed job's process is spawned and execd restarts before the group's save: only the intent is on disk (K9).
    /// A keyed start's claim is written (K10).
    ClaimOk(usize),
    /// A keyed start's claim cannot be written (the disk is full, or the write fails): the kernel says what the start does.
    ClaimFail(usize),
    SpawnCrash(usize),
    SpawnOk(usize),
    SpawnFail(usize),
    ShellDies(usize),
    DescDies(usize),
    Notice(usize),
    Reap(usize),
    Push(usize),
    Evict(usize),
    Keep(u8, u8),
    Seen(u8, u8),
    /// A `PATCH`: variant `n` of the three below (PT1).
    Patch(u8, u8, u8),
    Read(u8, u8),
    Signal(u8, u8),
    Kill {
        scope: u8,
        id: u8,
        remove: bool,
    },
    Wipe {
        scope: u8,
    },
    Remove(u8, u8),
    /// `remove` naming the mark of job `target` (an incarnation of the id, maybe an earlier one).
    MarkedRemove(u8, u8, usize),
    /// `DELETE ?mark=` naming the mark of job `target`: the check, the stop and the take of that job.
    MarkedDelete(u8, u8, usize),
    /// The same, deciding now and taking later (`TakePending`).
    SlowMarkedDelete(u8, u8, usize),
    /// `remove` that decides now and takes later (`TakePending`).
    SlowRemove(u8, u8),
    /// `wipe` that decides now and takes later.
    SlowWipe {
        scope: u8,
    },
    /// The take of the slow operation in flight.
    TakePending,
    /// The handler's step after the spawn: the job gets its supervisor and its tail.
    Supervise(usize),
    /// The start's client leaves while its handler waits.
    LeaveStart(usize),
    /// A `kill` (`wipe`: all, and removes) up to its `SIGTERM`.
    TermKill {
        id: u8,
        remove: bool,
        wipe: bool,
    },
    /// A REST `DELETE` up to its `SIGTERM`.
    TermDelete(u8),
    /// The grace of stop `n` is over: `SIGKILL`.
    Escalate(usize),
    /// Stop `n`'s answer: its survivors, and its removal.
    Answer(usize),
    /// Stop `n`'s client leaves while it waits.
    LeaveKill(usize),
    /// A process of the job enters uninterruptible sleep.
    Stuck(usize),
    Attach {
        client: usize,
        scope: u8,
        id: u8,
        /// The incarnation the attach names, as a job's handle.
        mark: Option<usize>,
        output: bool,
    },
    Follow(usize),
    Disconnect(usize),
    /// A client's `resize` of a terminal, to `SIZES[n]`.
    Resize(usize, usize),
    /// A client's `write` to a terminal, asking for end of input or not.
    Write(usize, bool),
    /// The keeper process dies.
    KeeperDies(usize),
    /// execd's connection to the keeper closes: the terminal hangs up.
    Hangup(usize),
    /// The shell starts a foreground command in a group of its own.
    FgChild(usize),
    FgDies(usize),
    /// The last read of a job a restart found over is done: its end is told.
    Drain(usize),
    /// execd restarts: every live job goes through `recover`.
    Restart(usize),
}

/// The bounds of one run.
#[derive(Clone, Copy)]
struct Jobs {
    /// Scopes that use the same ids.
    scopes: u8,
    ids: u8,
    /// Jobs started in all.
    max_jobs: usize,
    clients: usize,
    /// The ring holds at most this many bytes in all.
    max_end: u8,
    /// `remove` and `wipe` may decide and take as two steps (the shell awaits the group between).
    slow: bool,
    /// Every job is a terminal.
    term: bool,
    /// Attach and remove may name a mark, and an attach may be status-only.
    marks: bool,
    /// Start keys in use (`0`: no keyed start), and the specs a key may be sent with.
    keys: u8,
    specs: u8,
    /// execd may restart.
    restart: bool,
    /// A client may leave, and `kill` and `wipe` are their steps (else one: nobody moves during the grace).
    leaves: bool,
    /// REST `DELETE`s run too.
    rest_delete: bool,
    /// The spawn and the supervisor are two steps, as in `start_job` (else one).
    split_spawn: bool,
    /// Stops in their steps at once (read with `leaves`).
    kills: usize,
    /// Jobs have a cgroup, which a restart kills when the ledger does not give its job back.
    fenced: bool,
    /// A restart may find a job's files not read to their ends, so that its end is withheld.
    drain: bool,
}

/// One scope, one id, two jobs: a key is reused after a removal.
const REUSE: Jobs = Jobs {
    scopes: 1,
    ids: 1,
    max_jobs: 2,
    clients: 1,
    max_end: 1,
    slow: false,
    term: false,
    marks: true,
    keys: 0,
    specs: 0,
    restart: false,
    leaves: false,
    rest_delete: false,
    split_spawn: true,
    kills: 1,
    fenced: false,
    drain: false,
};
/// One scope, one id, two jobs, no streams: a `remove`/`wipe` decides, other clients remove and
/// restart the id, then it takes (J10).
const SLOW: Jobs = Jobs {
    scopes: 1,
    ids: 1,
    max_jobs: 2,
    clients: 0,
    max_end: 0,
    slow: true,
    term: false,
    marks: false,
    keys: 0,
    specs: 0,
    restart: false,
    leaves: false,
    rest_delete: false,
    split_spawn: true,
    kills: 1,
    fenced: false,
    drain: false,
};
/// One scope, one id, two jobs, marks and a slow take: a `DELETE ?mark=` decides, the id is restarted, then it takes (PT2).
const DELETE: Jobs = Jobs {
    scopes: 1,
    ids: 1,
    max_jobs: 2,
    clients: 0,
    max_end: 0,
    slow: true,
    term: false,
    marks: true,
    keys: 0,
    specs: 0,
    restart: false,
    leaves: false,
    rest_delete: false,
    split_spawn: true,
    kills: 1,
    fenced: false,
    drain: false,
};
/// Two scopes that both use one id (no ring: the ring is REUSE's and STREAMS').
const SCOPES: Jobs = Jobs {
    scopes: 2,
    ids: 1,
    max_jobs: 2,
    clients: 1,
    max_end: 0,
    slow: false,
    term: false,
    marks: false,
    keys: 0,
    specs: 0,
    restart: false,
    leaves: false,
    rest_delete: false,
    split_spawn: true,
    kills: 1,
    fenced: false,
    drain: false,
};
/// One scope, two ids: `kill` of one id leaves the other (no streams, no ring).
const IDS: Jobs = Jobs {
    scopes: 1,
    ids: 2,
    max_jobs: 2,
    clients: 0,
    max_end: 0,
    slow: false,
    term: false,
    marks: false,
    keys: 0,
    specs: 0,
    restart: false,
    leaves: false,
    rest_delete: false,
    split_spawn: true,
    kills: 1,
    fenced: false,
    drain: false,
};
/// One terminal job, held and kept, two clients: resizes at any step (spawning too), a keeper that
/// dies, a foreground command in its own group, a client that leaves, and a restart of execd.
const PTY: Jobs = Jobs {
    scopes: 1,
    ids: 1,
    max_jobs: 1,
    clients: 1,
    max_end: 0,
    slow: false,
    term: true,
    marks: false,
    keys: 0,
    specs: 0,
    restart: false,
    leaves: false,
    rest_delete: false,
    split_spawn: true,
    kills: 1,
    fenced: false,
    drain: false,
};
/// One job, two clients, two bytes: streams and the ring (a gap, an eviction under a reader).
const STREAMS: Jobs = Jobs {
    scopes: 1,
    ids: 1,
    max_jobs: 1,
    clients: 2,
    max_end: 2,
    slow: false,
    term: false,
    marks: true,
    keys: 0,
    specs: 0,
    restart: false,
    leaves: false,
    rest_delete: false,
    split_spawn: true,
    kills: 1,
    fenced: false,
    drain: false,
};

/// Keys and specs: two keys, two specs, two ids, two jobs: a keyed start retried after a lost answer, after a
/// restart, after a removal, with another spec, and with another key's record beside it. Its spawn and supervisor
/// are one step: split, the states more than double (16M when measured), past CI's kill for one test. `LEAVES` has a keyed start
/// with the two apart.
const KEYED: Jobs = Jobs {
    scopes: 1,
    ids: 2,
    max_jobs: 2,
    clients: 0,
    max_end: 0,
    slow: false,
    term: false,
    marks: false,
    keys: 2,
    specs: 2,
    restart: true,
    leaves: false,
    rest_delete: false,
    split_spawn: false,
    kills: 1,
    fenced: false,
    drain: false,
};

/// One scope, one id, two jobs, keyed and unkeyed: clients that leave a start or a kill at each wait, a
/// kill in its steps, a process that will not die.
const LEAVES: Jobs = Jobs {
    scopes: 1,
    ids: 1,
    max_jobs: 2,
    clients: 0,
    max_end: 0,
    slow: false,
    term: false,
    marks: false,
    keys: 1,
    specs: 1,
    restart: false,
    leaves: true,
    rest_delete: false,
    split_spawn: true,
    kills: 1,
    fenced: false,
    drain: false,
};
/// [`LEAVES`] with REST `DELETE`s.
const LEAVES_DELETE: Jobs = Jobs {
    rest_delete: true,
    ..LEAVES
};

/// [`LEAVES_DELETE`] with execd dying at any step, and two stops at once.
const CRASHES: Jobs = Jobs {
    restart: true,
    kills: 2,
    fenced: true,
    ..LEAVES_DELETE
};

/// One job of [`LEAVES`] with execd restarting: an end found then is told once its output is read (J4), and a
/// stop it cut off is carried out (O2).
const DRAIN: Jobs = Jobs {
    max_jobs: 1,
    keys: 0,
    specs: 0,
    restart: true,
    drain: true,
    kills: 2,
    ..LEAVES
};

/// Whether a job operation's handler runs it itself, and so drops it when its client leaves. Production's rule
/// is in `jobs::owned`, which `production_calls_the_kernel` pins.
const HANDLER_OWNED: bool = cfg!(feature = "mut_op_in_handler");

fn key_name(key: u8) -> String {
    format!("k{key}")
}

fn digest(spec: u8) -> String {
    format!("d{spec}")
}

impl St {
    /// execd restarts: its table is gone; every job the ledger saved comes back as `recover` decides
    /// (`jobs::recover`): the table is rebuilt, with each job's key record when the kernel keeps it.
    fn restart(&mut self, fenced: bool, drain: bool) {
        // Every task of execd dies with it. A stop that signalled its job was accepted, and stays owed (P2); one
        // of a spawning job never reached it.
        for k in std::mem::take(&mut self.killing) {
            for h in k.owed {
                self.sims[h].kill_accepted = false;
            }
        }
        for sim in &mut self.sims {
            if sim.k.removed && sim.sup != Sup::Idle {
                sim.sup = Sup::Done;
            }
        }
        let old = self.table.all();
        self.table = kernel::Table::default();
        self.pending.clear();
        for cl in &mut self.clients {
            cl.st = Cl::Done;
        }
        for ((sc, idn), h) in old {
            let sim = &mut self.sims[h];
            if sim.idem.is_some() && sim.claimed != Claimed::Durable {
                // Its claim never reached the disk: the ledger has no entry for it, and a process it spawned (the
                // kernel let it) is one no restart can name. The next start of its key would spawn it again.
                sim.orphan = sim.alive();
                kernel::step(&mut sim.k, Ev::Taken);
                if fenced {
                    sim.sweep_fence();
                }
                continue;
            }
            // A start with no group is in the ledger only if it wrote its intent: a keyed one's claim, or an
            // unfenced one's row (F6).
            let unsaved = sim.k.phase == Phase::Spawning
                && sim.idem.is_none()
                && !kernel::fence::unnamed_intent(false, fenced);
            if unsaved {
                kernel::step(&mut sim.k, Ev::Taken);
                if fenced {
                    sim.sweep_fence();
                }
                continue;
            }
            let (mut state, how, sweep) = kernel::recover(
                sim.k.clone(),
                sim.alive(),
                kernel::keeper_of(false, None, None),
                0,
                sim.idem.is_some(),
            );
            if sweep == Sweep::KillMarked {
                // The kernel's action: the shell kills what carries the intent's mark. Whether a process of the
                // claim lives is the environment's fact (`SpawnCrash` left one); the kill is only what the kernel
                // asked for.
                sim.shell = false;
                sim.desc = false;
            }
            if how == Recovery::Drop {
                // Never saved (it was spawning): the spawn died with the process. A keyed one's process may
                // exist: the claim is gone, so the next start of its key would spawn it again.
                sim.orphan = sim.idem.is_some() && sim.alive();
                kernel::step(&mut sim.k, Ev::Taken);
                if fenced {
                    sim.sweep_fence();
                }
                continue;
            }
            if how == Recovery::Adopt {
                if kernel::step(&mut state, Ev::Resume) == Act::Stop {
                    // As any stop: what cannot die stays listed running, a survivor.
                    sim.survivor |= sim.stuck;
                    sim.shell = false;
                    sim.desc = false;
                }
                sim.sup = if sim.shell {
                    Sup::Wait
                } else if sim.desc {
                    Sup::Reported
                } else {
                    Sup::Reaping
                };
                if let Act::Kill { .. } = kernel::step(&mut state, Ev::Disconnect { hold: true }) {
                    sim.shell = false;
                    sim.desc = false;
                }
            } else {
                // A job whose pumps still ran has a byte nobody read.
                let unread = sim.unread.or((drain && sim.pumps).then_some(1));
                if how == Recovery::Restore {
                    kernel::withhold_end(&mut state, unread.is_some());
                    sim.unread = unread;
                }
                sim.pumps = false;
                sim.sup = Sup::Done;
                // Over: any stop of it is satisfied.
                sim.kill_accepted = false;
                if let Phase::Ended { code, signal, .. } = state.phase
                    && sim.snap.is_none()
                {
                    sim.snap = Some((code, signal, sim.end));
                }
            }
            sim.k = state;
            let idem = sim.idem;
            self.table.insert((sc.clone(), idn.clone()), h);
            if let Some((kk, spec)) = idem
                && kernel::keeps_record(how)
            {
                self.table.record(Rec {
                    scope: sc,
                    key: key_name(kk),
                    id: idn,
                    digest: digest(spec),
                });
            }
        }
    }

    /// The job a lookup in `scope` resolved to, judged against the facts: J2 and J3.
    fn resolved(&mut self, scope: u8, h: usize) {
        if self.sims[h].scope != scope {
            self.bad |= V_J2;
        }
        if self.sims[h].k.removed {
            self.bad |= V_J3;
        }
    }

    /// The shell's `removable` for job `h`: ask without looking at its processes, then with.
    fn removable(&mut self, h: usize, ended_counts: bool) -> bool {
        let sim = &mut self.sims[h];
        let first = kernel::step(
            &mut sim.k,
            Ev::Remove {
                empty: false,
                ended_counts,
            },
        );
        if first == Act::Take {
            return true;
        }
        let empty = sim.k.pgid() != 0 && !sim.alive();
        kernel::step(
            &mut sim.k,
            Ev::Remove {
                empty,
                ended_counts,
            },
        ) == Act::Take
    }

    /// `Jobs::remove`: out of the table, then each job taken.
    fn take(&mut self, checked: &[(Key, usize)]) {
        let handles = self.table.take(checked, |a, b| a == b);
        for (_, h) in handles {
            // J10: only a job that was checked leaves.
            if !checked.iter().any(|(_, c)| *c == h) {
                self.bad |= V_J10;
            }
            if self.sims[h].alive() {
                self.bad |= V_J7;
            }
            if let Act::Release { close_term: true } = kernel::step(&mut self.sims[h].k, Ev::Taken)
            {
                self.sims[h].handle = false;
            }
        }
    }

    /// The ids `kill`/`wipe` name in `scope`, as the shell passes them.
    fn stop(&mut self, scope: u8, ids: &[String], all: bool, remove: bool, slow: bool) {
        let pick = if all { Pick::All } else { Pick::Ids(ids) };
        let named = self.table.in_scope(&scope_name(scope), pick);
        let mut stopping = Vec::new();
        for (_, h) in &named {
            self.resolved(scope, *h);
            let ended = self.sims[*h].over();
            let spawning = self.sims[*h].sup == Sup::Idle;
            let act = kernel::step(&mut self.sims[*h].k, Ev::Stop { mark_ok: true });
            // PT3: a stop of a job that has not ended stops it; of one that has, says `ended`; of one whose
            // process is not spawned yet, owes the stop (S1).
            let want = if ended {
                Act::Refused { why: Unsent::Ended }
            } else if spawning {
                Act::StopOwed
            } else {
                Act::Stop
            };
            if act != want {
                self.bad |= V_PT3;
            }
            if act == Act::StopOwed {
                // S1: the stop waits for the spawn, which kills the group.
                self.sims[*h].stop_asked = true;
            }
            if act == Act::Stop {
                if self.sims[*h].k.ended() {
                    self.bad |= V_J8;
                }
                stopping.push(*h);
            }
        }
        // `stop_jobs`: every process of the group dies (a process that outlives its shell
        // until signalled is the environment's `DescDies`).
        for h in stopping {
            let sim = &mut self.sims[h];
            sim.shell = false;
            sim.desc = false;
            // `stop_jobs` signals the marked processes that left the group as well.
            sim.fg = false;
            if !sim.alive() {
                kernel::step(&mut sim.k, Ev::Stopped);
            }
        }
        if remove {
            let named = self.table.in_scope(&scope_name(scope), pick);
            let mut gone = Vec::new();
            for (k, h) in named {
                self.resolved(scope, h);
                if self.removable(h, false) {
                    gone.push((k, h));
                }
            }
            self.finish(gone, slow);
        }
    }

    /// The take of what was decided: now, or (slow) as a later step.
    fn finish(&mut self, gone: Vec<(Key, usize)>, slow: bool) {
        if slow {
            self.pending = gone;
        } else {
            self.take(&gone);
        }
    }

    /// Whether every job a kill owes a spawn to has ended, left, or has nothing that will ever end it (the
    /// wait's bound, `OWED_SPAWN_WAIT`).
    fn answerable(&self, k: &Killing) -> bool {
        k.owed.iter().all(|&h| {
            let x = &self.sims[h];
            x.k.ended() || x.k.removed || x.start_dropped || x.stuck
        })
    }

    /// execd has no step left to take: what F (see the module doc) leads to.
    fn execd_idle(&self) -> bool {
        let jobs = self.sims.iter().all(|x| {
            x.unread.is_none()
                && (x.k.removed || x.k.phase != Phase::Spawning)
                && match x.sup {
                    Sup::Unstarted => x.start_dropped,
                    Sup::Wait => x.shell,
                    Sup::Reported => x.desc,
                    Sup::Reaping => x.alive(),
                    Sup::Idle | Sup::Done => true,
                }
        });
        let kill = self
            .killing
            .iter()
            .all(|k| k.escalated && !self.answerable(k));
        jobs && kill && self.pending.is_empty()
    }

    /// `kill`/`wipe`/`DELETE` up to the `SIGTERM`: the kernel's stop of each job named. The processes are
    /// the world's to end until `Escalate`.
    fn term(&mut self, id: u8, all: bool, remove: bool, rest_delete: bool) {
        let ids = [format!("i{id}")];
        let pick = if all { Pick::All } else { Pick::Ids(&ids) };
        let named = self.table.in_scope(&scope_name(0), pick);
        let mut kill = Killing {
            targets: Vec::new(),
            owed: Vec::new(),
            named: named.clone(),
            remove,
            escalated: false,
            rest_delete,
        };
        for (_, h) in &named {
            self.resolved(0, *h);
            let sim = &mut self.sims[*h];
            match kernel::step(&mut sim.k, Ev::Stop { mark_ok: true }) {
                Act::Stop => kill.targets.push(*h),
                Act::StopOwed => {
                    sim.stop_asked = true;
                    kill.owed.push(*h);
                }
                _ => continue,
            }
            sim.kill_accepted = true;
        }
        if !kill.targets.is_empty() || !kill.owed.is_empty() {
            self.killing.push(kill);
            self.killing.sort();
        } else if remove {
            self.remove_named(named);
        }
    }

    /// A kill's removal: every named job whose group is empty.
    fn remove_named(&mut self, named: Vec<(Key, usize)>) {
        let mut gone = Vec::new();
        for (k, h) in named {
            // A job another stop took already is asked about again, as `stop_jobs`' removal does: the take
            // is by the job (J10), so it takes nothing.
            if self.removable(h, false) {
                gone.push((k, h));
            }
        }
        self.take(&gone);
    }

    /// The job a client's stream goes on with: the table's lookup by key, through the kernel's
    /// `bound` (the shell's `bound`).
    fn bound(&self, cl: &Client) -> Option<usize> {
        let found = self.table.get(&key(cl.scope, cl.id));
        let same = found == Some(cl.job);
        kernel::bound(found, same)
    }

    /// What a client's stream does next: the job its key names now, and the kernel's frame.
    fn follow_of(&self, c: usize) -> Option<(Option<usize>, Follow)> {
        let cl = &self.clients[c];
        match self.bound(cl) {
            None => Some((None, Follow::Wait)),
            Some(h) => {
                let sim = &self.sims[h];
                // A status-only stream is never behind the ring's end (M7).
                let (_, f) = kernel::stream_next(
                    cl.output,
                    &sim.k,
                    u64::from(cl.sent),
                    u64::from(sim.base),
                    u64::from(sim.end),
                    cl.told,
                );
                if f == Follow::Wait {
                    None
                } else {
                    Some((Some(h), f))
                }
            }
        }
    }
}

impl Model for Jobs {
    type State = St;
    type Action = A;

    fn init_states(&self) -> Vec<St> {
        vec![St {
            table: kernel::Table::default(),
            sims: Vec::new(),
            pending: Vec::new(),
            killing: Vec::new(),
            clients: vec![
                Client {
                    st: Cl::Idle,
                    scope: 0,
                    id: 0,
                    job: 0,
                    hold: false,
                    sent: 0,
                    told: false,
                    output: true,
                };
                self.clients
            ],
            bad: 0,
            restarts: 0,
        }]
    }

    fn actions(&self, s: &St, out: &mut Vec<A>) {
        if s.sims.len() < self.max_jobs {
            for scope in 0..self.scopes {
                for id in 0..self.ids {
                    out.push(A::Start {
                        scope,
                        id,
                        client: None,
                    });
                    for c in 0..self.clients {
                        if s.clients[c].st == Cl::Idle {
                            out.push(A::Start {
                                scope,
                                id,
                                client: Some(c),
                            });
                        }
                    }
                }
            }
        }
        for scope in 0..self.scopes {
            for id in 0..self.ids {
                for key in 0..self.keys {
                    for spec in 0..self.specs {
                        out.push(A::StartKeyed {
                            scope,
                            id,
                            key,
                            spec,
                        });
                    }
                }
            }
        }
        if self.restart && !s.table.all().is_empty() {
            out.push(A::RestartAll);
        }
        let stop_free = s.killing.len() < self.kills;
        for (i, sim) in s.sims.iter().enumerate() {
            // A failed spawn took the entry: nothing spawns after it.
            if sim.k.phase == Phase::Spawning && !sim.k.removed {
                if sim.claimed == Claimed::Pending {
                    out.push(A::ClaimOk(i));
                    out.push(A::ClaimFail(i));
                } else {
                    out.push(A::SpawnOk(i));
                    out.push(A::SpawnFail(i));
                    if self.restart && (self.leaves || sim.idem.is_some()) {
                        out.push(A::SpawnCrash(i));
                    }
                }
            }
            if sim.unread.is_some() {
                out.push(A::Drain(i));
            }
            if sim.shell {
                out.push(A::ShellDies(i));
            }
            if sim.desc {
                out.push(A::DescDies(i));
            }
            if sim.sup == Sup::Unstarted && !sim.start_dropped {
                out.push(A::Supervise(i));
            }
            if self.leaves {
                if !sim.k.removed
                    && (sim.k.phase == Phase::Spawning
                        || (sim.sup == Sup::Unstarted && !sim.start_dropped))
                {
                    out.push(A::LeaveStart(i));
                }
                if (sim.shell || sim.desc) && !sim.stuck {
                    out.push(A::Stuck(i));
                }
            }
            match sim.sup {
                Sup::Wait if !sim.shell => out.push(A::Notice(i)),
                Sup::Reported if !sim.desc => out.push(A::Notice(i)),
                Sup::Reaping => out.push(A::Reap(i)),
                _ => {}
            }
            if sim.pumps && sim.end < self.max_end {
                out.push(A::Push(i));
            }
            if sim.base < sim.end {
                out.push(A::Evict(i));
            }
        }
        for scope in 0..self.scopes {
            for id in 0..self.ids {
                // `LEAVES` holds the operations that wait; what these do is the other runs' to check.
                if !self.leaves {
                    out.push(A::Keep(scope, id));
                    out.push(A::Seen(scope, id));
                    for v in 0..3 {
                        out.push(A::Patch(scope, id, v));
                    }
                    out.push(A::Read(scope, id));
                }
                out.push(A::Signal(scope, id));
                out.push(A::Remove(scope, id));
                if self.slow && s.pending.is_empty() {
                    out.push(A::SlowRemove(scope, id));
                }
                for remove in [false, true] {
                    if !self.leaves {
                        out.push(A::Kill { scope, id, remove });
                    } else if stop_free {
                        out.push(A::TermKill {
                            id,
                            remove,
                            wipe: false,
                        });
                    }
                }
                if self.rest_delete && stop_free {
                    out.push(A::TermDelete(id));
                }
                if self.marks {
                    for target in 0..self.max_jobs {
                        out.push(A::MarkedRemove(scope, id, target));
                        out.push(A::MarkedDelete(scope, id, target));
                        if self.slow && s.pending.is_empty() {
                            out.push(A::SlowMarkedDelete(scope, id, target));
                        }
                    }
                }
                for client in 0..self.clients {
                    if s.clients[client].st == Cl::Idle {
                        let marks: Vec<Option<usize>> = if self.marks {
                            std::iter::once(None)
                                .chain((0..self.max_jobs).map(Some))
                                .collect()
                        } else {
                            vec![None]
                        };
                        for mark in marks {
                            for output in [true, false] {
                                if output || self.marks {
                                    out.push(A::Attach {
                                        client,
                                        scope,
                                        id,
                                        mark,
                                        output,
                                    });
                                }
                            }
                        }
                    }
                }
            }
            if !self.leaves {
                out.push(A::Wipe { scope });
            } else if stop_free {
                out.push(A::TermKill {
                    id: 0,
                    remove: true,
                    wipe: true,
                });
            }
            if self.slow && s.pending.is_empty() {
                out.push(A::SlowWipe { scope });
            }
        }
        if !s.pending.is_empty() {
            out.push(A::TakePending);
        }
        for (n, k) in s.killing.iter().enumerate() {
            if !k.escalated {
                out.push(A::Escalate(n));
            } else if s.answerable(k) {
                out.push(A::Answer(n));
            }
            out.push(A::LeaveKill(n));
        }
        if self.term {
            for (i, sim) in s.sims.iter().enumerate() {
                if sim.k.removed || !sim.term {
                    continue;
                }
                for n in 0..SIZES.len() {
                    out.push(A::Resize(i, n));
                }
                out.push(A::Write(i, false));
                out.push(A::Write(i, true));
                if sim.keeper {
                    out.push(A::KeeperDies(i));
                }
                if !sim.keeper && matches!(sim.k.term, Term::Open { .. }) && sim.handle {
                    out.push(A::Hangup(i));
                }
                if sim.shell && !sim.fg {
                    out.push(A::FgChild(i));
                }
                if sim.fg {
                    out.push(A::FgDies(i));
                }
                if s.restarts < 1
                    && matches!(sim.k.phase, Phase::Running { .. } | Phase::Exited { .. })
                {
                    out.push(A::Restart(i));
                }
            }
        }
        for c in 0..self.clients {
            match s.clients[c].st {
                Cl::Following => {
                    if s.follow_of(c).is_some() {
                        out.push(A::Follow(c));
                    }
                    out.push(A::Disconnect(c));
                }
                Cl::Pending => out.push(A::Disconnect(c)),
                _ => {}
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    fn next_state(&self, last: &St, a: A) -> Option<St> {
        let mut s = last.clone();
        match a {
            A::Start { scope, id, client } => {
                let k = key(scope, id);
                // `start_job`'s decision, with no key (K4, K5).
                match s
                    .table
                    .begin(&scope_name(scope), &format!("i{id}"), None, "")
                {
                    Begin::Refuse(_) => return None,
                    Begin::Replay(_) => {
                        s.bad |= V_K4;
                        return Some(s);
                    }
                    Begin::Start => {}
                }
                // J1: the entry is the claim; a start never replaces a job still in the table.
                if let Some(old) = s.table.get(&k)
                    && !s.sims[old].k.removed
                {
                    s.bad |= V_J1;
                }
                let h = s.sims.len();
                s.sims.push(Sim {
                    scope,
                    id,
                    k: State::new(0, client.is_some(), self.term.then_some(START)),
                    shell: false,
                    desc: false,
                    pumps: false,
                    sup: Sup::Idle,
                    base: 0,
                    end: 0,
                    snap: None,
                    unread: None,
                    was_kept: client.is_none(),
                    term: self.term,
                    keeper: false,
                    handle: false,
                    fg: false,
                    applied: None,
                    asked: None,
                    mark: format!("m{h}"),
                    idem: None,
                    orphan: false,
                    claimed: Claimed::Durable,
                    want_notify: false,
                    want_seen: 0,
                    stop_asked: false,
                    start_dropped: false,
                    stuck: false,
                    kill_accepted: false,
                    survivor: false,
                });
                s.table.insert(k, h);
                if let Some(c) = client {
                    s.clients[c] = Client {
                        st: Cl::Pending,
                        scope,
                        id,
                        job: h,
                        hold: true,
                        sent: 0,
                        told: false,
                        output: true,
                    };
                }
            }
            A::StartKeyed {
                scope,
                id,
                key: kk,
                spec,
            } => {
                let (sc, idn, kn, dg) = (
                    scope_name(scope),
                    format!("i{id}"),
                    key_name(kk),
                    digest(spec),
                );
                let in_table = |s: &St, f: &dyn Fn(&Sim) -> bool| {
                    s.table
                        .all()
                        .iter()
                        .any(|((sco, _), h)| *sco == sc && f(&s.sims[*h]))
                };
                match s.table.begin(&sc, &idn, Some(&kn), &dg) {
                    Begin::Refuse(_) => {}
                    Begin::Replay(rid) => {
                        // K2: the job it names was started under this key and spec.
                        match s.table.get(&(sc.clone(), rid)) {
                            Some(h)
                                if s.sims[h].idem == Some((kk, spec))
                                    && s.sims[h].id == id
                                    && s.sims[h].scope == scope =>
                            {
                                s.resolved(scope, h);
                            }
                            _ => s.bad |= V_K2,
                        }
                    }
                    Begin::Start => {
                        // K1: no job of this key and spec is in the table. K2: no job of this key and
                        // another spec is either (the key was used for another command).
                        if s.sims
                            .iter()
                            .any(|x| x.idem == Some((kk, spec)) && x.scope == scope && x.orphan)
                            || in_table(&s, &|x| x.idem == Some((kk, spec)))
                        {
                            s.bad |= V_K1;
                        }
                        if in_table(&s, &|x| {
                            x.idem.is_some_and(|(k2, s2)| k2 == kk && s2 != spec)
                        }) {
                            s.bad |= V_K2;
                        }
                        if s.sims.len() >= self.max_jobs {
                            return if s.bad == last.bad { None } else { Some(s) };
                        }
                        let h = s.sims.len();
                        s.sims.push(Sim {
                            scope,
                            id,
                            k: State::new(0, false, None),
                            shell: false,
                            desc: false,
                            pumps: false,
                            sup: Sup::Idle,
                            base: 0,
                            end: 0,
                            snap: None,
                            unread: None,
                            was_kept: true,
                            term: false,
                            keeper: false,
                            handle: false,
                            fg: false,
                            applied: None,
                            asked: None,
                            mark: format!("m{h}"),
                            idem: Some((kk, spec)),
                            orphan: false,
                            claimed: Claimed::Pending,
                            want_notify: false,
                            want_seen: 0,
                            stop_asked: false,
                            start_dropped: false,
                            stuck: false,
                            kill_accepted: false,
                            survivor: false,
                        });
                        if let Some(old) = s.table.get(&key(scope, id))
                            && !s.sims[old].k.removed
                        {
                            s.bad |= V_J1;
                        }
                        s.table.insert(key(scope, id), h);
                        s.table.record(Rec {
                            scope: sc,
                            key: kn,
                            id: idn,
                            digest: dg,
                        });
                    }
                }
            }
            A::RestartAll => s.restart(self.fenced, self.drain),
            A::ClaimOk(i) => {
                // `start_job`: the claim is written, then the kernel says whether to spawn.
                if kernel::launch(Some(Persist::Durable)) == Launch::Spawn {
                    s.sims[i].claimed = Claimed::Durable;
                } else {
                    // K16: a durable claim always spawns.
                    s.bad |= V_K16;
                    let k = key(s.sims[i].scope, s.sims[i].id);
                    s.take(&[(k, i)]);
                }
            }
            A::ClaimFail(i) => {
                // The claim could not be written: the kernel refuses (the entry goes, as a failed spawn's does) or,
                // under a mutation, spawns with no claim on disk.
                if kernel::launch(Some(Persist::Failed)) == Launch::Spawn {
                    s.sims[i].claimed = Claimed::Unsaved;
                } else {
                    let k = key(s.sims[i].scope, s.sims[i].id);
                    s.take(&[(k, i)]);
                }
            }
            A::SpawnCrash(i) => {
                if s.sims[i].claimed != Claimed::Durable {
                    s.bad |= V_K10;
                }
                let sim = &mut s.sims[i];
                sim.shell = true;
                sim.desc = true;
                sim.pumps = true;
                s.restart(self.fenced, self.drain);
            }
            A::SpawnOk(i) => {
                if s.sims[i].idem.is_some() && s.sims[i].claimed != Claimed::Durable {
                    s.bad |= V_K10;
                }
                let sim = &mut s.sims[i];
                let act = kernel::step(
                    &mut sim.k,
                    Ev::Spawned {
                        pgid: 100 + i as i32,
                    },
                );
                if sim.term {
                    // The keeper opened the master at the start's size; a size asked for while
                    // spawning is applied now (T1-live).
                    sim.keeper = true;
                    sim.handle = true;
                    sim.applied = Some(START);
                    if let Act::Resize { size } = act {
                        sim.applied = Some(size);
                    }
                }
                sim.shell = true;
                sim.desc = true;
                if self.split_spawn {
                    sim.sup = Sup::Unstarted;
                } else {
                    sim.sup = Sup::Wait;
                    sim.pumps = true;
                }
                if let Act::Kill { .. } = act {
                    // S1: the spawn answers the stop it owed: the group and everything carrying its mark die.
                    sim.shell = false;
                    sim.desc = false;
                    sim.fg = false;
                    // The job never ran: no size is owed to it (T1-live).
                    sim.asked = sim.applied;
                }
                // S1: the stop the spawn was owed is answered now, or never: the job is not alive after it.
                // The record ends here, so a job's history does not split its states.
                let leaked = sim.stop_asked && sim.alive();
                sim.stop_asked = false;
                if leaked {
                    s.bad |= V_S1;
                }
                for cl in &mut s.clients {
                    if cl.st == Cl::Pending && cl.job == i {
                        cl.st = Cl::Following;
                    }
                }
            }
            A::SpawnFail(i) => {
                let k = key(s.sims[i].scope, s.sims[i].id);
                s.take(&[(k, i)]);
                for cl in &mut s.clients {
                    if cl.st == Cl::Pending && cl.job == i {
                        cl.st = Cl::Idle;
                    }
                }
            }
            A::Supervise(i) => {
                s.sims[i].sup = Sup::Wait;
                s.sims[i].pumps = true;
            }
            A::LeaveStart(i) => {
                if s.sims[i].k.phase == Phase::Spawning {
                    // Not spawned: `ClaimGuard` takes the row, whoever owns the operation.
                    let k = key(s.sims[i].scope, s.sims[i].id);
                    s.take(&[(k, i)]);
                } else if HANDLER_OWNED {
                    s.sims[i].start_dropped = true;
                }
            }
            A::TermKill { id, remove, wipe } => s.term(id, wipe, remove, false),
            A::TermDelete(id) => s.term(id, false, true, true),
            A::Escalate(n) => {
                let mut k = s.killing.remove(n);
                for &h in &k.targets {
                    if !s.sims[h].stuck {
                        s.sims[h].shell = false;
                        s.sims[h].desc = false;
                        s.sims[h].fg = false;
                    }
                }
                k.escalated = true;
                s.killing.push(k);
                s.killing.sort();
            }
            A::Answer(n) => {
                let k = s.killing.remove(n);
                for &h in &k.targets {
                    if s.sims[h].alive() {
                        s.sims[h].survivor = true;
                    } else {
                        kernel::step(&mut s.sims[h].k, Ev::Stopped);
                    }
                }
                for &h in &k.owed {
                    let x = &mut s.sims[h];
                    if !x.k.ended() && !x.k.removed {
                        x.survivor = true;
                    }
                }
                if k.remove {
                    s.remove_named(k.named);
                }
            }
            A::LeaveKill(n) => {
                // `jobs::owned` runs it on; a handler's own future is dropped with the client.
                if HANDLER_OWNED {
                    s.killing.remove(n);
                }
            }
            A::Stuck(i) => s.sims[i].stuck = true,
            A::ShellDies(i) => s.sims[i].shell = false,
            A::DescDies(i) => s.sims[i].desc = false,
            A::Notice(i) => {
                let sim = &mut s.sims[i];
                if sim.desc {
                    kernel::step(
                        &mut sim.k,
                        Ev::ShellExit {
                            code: 10 + i as i32,
                            signal: None,
                        },
                    );
                    sim.sup = Sup::Reported;
                } else {
                    sim.sup = Sup::Reaping;
                }
            }
            A::Drain(i) => {
                let sim = &mut s.sims[i];
                sim.end += sim.unread.take()?;
                kernel::step(&mut sim.k, Ev::Drained);
                if let Phase::Ended { code, signal, .. } = sim.k.phase
                    && sim.snap.is_none()
                {
                    sim.snap = Some((code, signal, sim.end));
                }
            }
            A::Reap(i) => {
                let sim = &mut s.sims[i];
                if sim.alive() {
                    return None;
                }
                sim.pumps = false;
                let act = kernel::step(
                    &mut sim.k,
                    Ev::GroupEmpty {
                        code: 10 + i as i32,
                        signal: None,
                        now: 1,
                    },
                );
                sim.sup = Sup::Done;
                sim.snap = Some((10 + i as i32, None, sim.end));
                if let Act::Ended { notify, close_term } = act {
                    if notify && sim.k.removed {
                        s.bad |= V_J3;
                    }
                    if close_term {
                        sim.handle = false;
                    }
                }
            }
            A::Push(i) => {
                let sim = &mut s.sims[i];
                match kernel::step(&mut sim.k, Ev::Push) {
                    Act::Store => sim.end += 1,
                    _ => sim.pumps = false,
                }
            }
            A::Evict(i) => s.sims[i].base += 1,
            A::Keep(scope, id) => {
                let h = s.table.get(&key(scope, id))?;
                s.resolved(scope, h);
                let sim = &mut s.sims[h];
                // The RPC's `keep` with no `notify`: it clears the target.
                kernel::step(
                    &mut sim.k,
                    Ev::Patch {
                        keep: Some(Keeping {
                            num: None,
                            kind: None,
                        }),
                        seen: None,
                        notify: Notify::Clear,
                    },
                );
                sim.was_kept = true;
                sim.want_notify = false;
            }
            A::Seen(scope, id) => {
                let h = s.table.get(&key(scope, id))?;
                s.resolved(scope, h);
                kernel::step(
                    &mut s.sims[h].k,
                    Ev::Patch {
                        keep: None,
                        seen: Some(1),
                        notify: Notify::Keep,
                    },
                );
                s.sims[h].want_seen = 1;
            }
            A::Patch(scope, id, v) => {
                let h = s.table.get(&key(scope, id))?;
                s.resolved(scope, h);
                let sim = &mut s.sims[h];
                // What the client asks, and (here, in the model's own terms) what it wants of the job after.
                let (keep, seen, notify) = match v {
                    // keep it, set a target, seen 2
                    0 => (true, Some(2u8), Notify::Set),
                    // clear the target and nothing else
                    1 => (false, None, Notify::Clear),
                    // seen 2 and set a target, not kept
                    _ => (false, Some(2u8), Notify::Set),
                };
                kernel::step(
                    &mut sim.k,
                    Ev::Patch {
                        keep: keep.then_some(Keeping {
                            num: None,
                            kind: None,
                        }),
                        seen: seen.map(u64::from),
                        notify,
                    },
                );
                sim.was_kept |= keep;
                if let Some(o) = seen {
                    sim.want_seen = o;
                }
                match notify {
                    Notify::Set => sim.want_notify = true,
                    Notify::Clear => sim.want_notify = false,
                    Notify::Keep => {}
                }
            }
            A::Read(scope, id) => {
                let h = s.table.get(&key(scope, id))?;
                s.resolved(scope, h);
                let sim = &s.sims[h];
                let (from, want) =
                    execd_ring::window(0, u64::from(sim.base), u64::from(sim.end), 1 << 20);
                // J5: never before the oldest byte held, and never more than is held after it.
                if from < u64::from(sim.base) || from + want as u64 != u64::from(sim.end) {
                    s.bad |= V_J5;
                }
            }
            A::Signal(scope, id) => {
                let h = s.table.get(&key(scope, id))?;
                s.resolved(scope, h);
                let sim = &mut s.sims[h];
                let ended = sim.over();
                let spawned = sim.sup != Sup::Idle;
                let act = kernel::step(&mut sim.k, Ev::Signal);
                if act == Act::Signal && sim.k.ended() {
                    s.bad |= V_J8;
                }
                // PT3: the reason is what the world was.
                let want = if ended {
                    Act::Refused { why: Unsent::Ended }
                } else if !spawned {
                    Act::Refused {
                        why: Unsent::Absent,
                    }
                } else {
                    Act::Signal
                };
                if act != want {
                    s.bad |= V_PT3;
                }
            }
            A::Kill { scope, id, remove } => {
                s.stop(scope, &[format!("i{id}")], false, remove, false);
            }
            A::Wipe { scope } => s.stop(scope, &[], true, true, false),
            A::SlowWipe { scope } => s.stop(scope, &[], true, true, true),
            A::TakePending => {
                let checked = std::mem::take(&mut s.pending);
                s.take(&checked);
            }
            A::Remove(scope, id) | A::SlowRemove(scope, id) => {
                let slow = matches!(a, A::SlowRemove(..));
                let ids = [format!("i{id}")];
                let named = s.table.in_scope(&scope_name(scope), Pick::Ids(&ids));
                let mut gone = Vec::new();
                for (k, h) in named {
                    s.resolved(scope, h);
                    if s.removable(h, true) {
                        gone.push((k, h));
                    }
                }
                s.finish(gone, slow);
            }
            A::MarkedDelete(scope, id, target) | A::SlowMarkedDelete(scope, id, target) => {
                let slow = matches!(a, A::SlowMarkedDelete(..));
                let want = Some(s.sims.get(target)?.mark.clone());
                let k = key(scope, id);
                let h = s.table.get(&k)?;
                s.resolved(scope, h);
                // One decision: this job's mark against the mark named, then the stop of this job's group.
                let ok = kernel::mark_ok(&want, &s.sims[h].mark);
                let ended = s.sims[h].over();
                match kernel::step(&mut s.sims[h].k, Ev::Stop { mark_ok: ok }) {
                    Act::Mismatch => {
                        // PT2, live: the incarnation named is never refused for its own mark.
                        if h == target {
                            s.bad |= V_PT2;
                        }
                        return Some(s);
                    }
                    Act::Stop => {
                        // PT2: only the incarnation named is stopped.
                        if h != target || ended {
                            s.bad |= V_PT2;
                        }
                        let sim = &mut s.sims[h];
                        sim.shell = false;
                        sim.desc = false;
                        sim.fg = false;
                    }
                    Act::StopOwed => {
                        // PT2: only the incarnation named is stopped; its spawn answers the stop (S1).
                        if h != target || ended || s.sims[h].sup != Sup::Idle {
                            s.bad |= V_PT2;
                        }
                        s.sims[h].stop_asked = true;
                    }
                    Act::Refused { why: Unsent::Ended } => {
                        if h != target || !ended {
                            s.bad |= V_PT2;
                        }
                    }
                    other => {
                        panic!("a stop is made, refused as ended or a mismatch, not {other:?}")
                    }
                }
                // Its removal: the cell checked, whatever the key holds by the time of the take.
                if s.removable(h, false) {
                    s.finish(vec![(k, h)], slow);
                }
            }
            A::MarkedRemove(scope, id, target) => {
                let ids = [format!("i{id}")];
                let named = s.table.in_scope(&scope_name(scope), Pick::Ids(&ids));
                let want = Some(s.sims.get(target)?.mark.clone());
                let mut gone = Vec::new();
                for (k, h) in named {
                    s.resolved(scope, h);
                    let ok = kernel::mark_ok(&want, &s.sims[h].mark);
                    let take = s.removable(h, true);
                    match kernel::removal(ok, take) {
                        Removal::Take => {
                            // M1: a remove naming a mark takes only that incarnation.
                            if h != target {
                                s.bad |= V_M1;
                            }
                            gone.push((k, h));
                        }
                        // M3: the job named has not ended (running, or spawning): a remove cannot take it yet.
                        Removal::Running => {
                            if h != target || s.sims[h].k.ended() {
                                s.bad |= V_M3;
                            }
                        }
                        // M3: a mismatch is reported only for another incarnation.
                        Removal::Mismatch => {
                            if h == target {
                                s.bad |= V_M3;
                            }
                        }
                    }
                }
                s.finish(gone, false);
            }
            A::Attach {
                client,
                scope,
                id,
                mark,
                output,
            } => {
                let h = s.table.get(&key(scope, id))?;
                s.resolved(scope, h);
                let want = match mark {
                    Some(t) => Some(s.sims.get(t)?.mark.clone()),
                    None => None,
                };
                let ok = kernel::mark_ok(&want, &s.sims[h].mark);
                // A refused attach is the shell's 404: no stream.
                let Attach::Stream { from } =
                    kernel::attach_plan(ok, output, 0, u64::from(s.sims[h].end))
                else {
                    return None;
                };
                // M1: an attach naming a mark streams only that incarnation.
                if mark.is_some_and(|t| t != h) {
                    s.bad |= V_M1;
                }
                s.clients[client] = Client {
                    st: Cl::Following,
                    scope,
                    id,
                    job: h,
                    hold: false,
                    sent: u8::try_from(from).unwrap_or(u8::MAX),
                    told: false,
                    output,
                };
            }
            A::Follow(c) => {
                let (h, f) = s.follow_of(c)?;
                let Some(h) = h else {
                    // The job is gone: the final frame ends the stream.
                    s.clients[c].st = Cl::Done;
                    return Some(s);
                };
                let scope = s.clients[c].scope;
                s.resolved(scope, h);
                // J9: a stream reads the job it attached to, never a later job of the same id.
                if h != s.clients[c].job {
                    s.bad |= V_J9;
                    s.clients[c].st = Cl::Done;
                    return Some(s);
                }
                let (base, end) = (s.sims[h].base, s.sims[h].end);
                let cl = &mut s.clients[c];
                // The stream's position after the kernel's `quiet_from`, as the shell sets it.
                cl.sent = u8::try_from(kernel::quiet_from(
                    cl.output,
                    u64::from(cl.sent),
                    u64::from(end),
                ))
                .unwrap_or(u8::MAX);
                // M7: a status-only stream sends no bytes and no gap.
                if !cl.output && matches!(f, Follow::Data | Follow::Gap(_)) {
                    s.bad |= V_M7;
                }
                match f {
                    Follow::Gap(n) => {
                        // A gap is exactly the bytes dropped before the ring's start.
                        if u64::from(cl.sent) + n != u64::from(base) {
                            s.bad |= V_J5;
                        }
                        cl.sent = base;
                    }
                    Follow::Data => {
                        if cl.sent < base || cl.sent >= end {
                            s.bad |= V_J5;
                        }
                        cl.sent += 1;
                    }
                    Follow::ShellExit(_) => cl.told = true,
                    Follow::End(code, _) => {
                        cl.st = Cl::Done;
                        if s.sims[h].snap.map(|x| x.0) != Some(code) {
                            s.bad |= V_J5;
                        }
                    }
                    Follow::Wait => return None,
                }
            }
            A::Resize(i, n) => {
                let size = SIZES[n];
                let sim = &mut s.sims[i];
                let (answer, before) = (kernel::resizable(&sim.k), sim.k.clone());
                let act = kernel::step(&mut sim.k, Ev::Resize { size });
                let in_bounds = (1..=1024).contains(&size.cols) && (1..=1024).contains(&size.rows);
                // The client is told yes only when the terminal takes it (T1): it is open and the job runs on.
                if answer == Resizable::Yes && in_bounds {
                    sim.asked = Some(size);
                }
                if let Act::Resize { size } = act {
                    // T1: a resize reaches only an open terminal of a job that has not ended, at a size inside the bounds.
                    if before.ended() || !matches!(before.term, Term::Open { .. }) || !in_bounds {
                        s.bad |= V_T1;
                    }
                    if sim.keeper {
                        sim.applied = Some(size);
                    }
                }
            }
            A::Write(i, eof) => {
                let sim = &s.sims[i];
                let gate = kernel::write_gate(sim.k.term, eof);
                // T10: a terminal never takes end of input. T12: nothing goes to a hung-up terminal.
                if gate == Gate::Go && eof && !matches!(sim.k.term, Term::No) {
                    s.bad |= V_T10;
                }
                if gate == Gate::Go && matches!(sim.k.term, Term::Gone { .. }) {
                    s.bad |= V_T12;
                }
            }
            A::KeeperDies(i) => s.sims[i].keeper = false,
            A::Hangup(i) => {
                let sim = &mut s.sims[i];
                kernel::step(&mut sim.k, Ev::Hangup);
                sim.handle = false;
            }
            A::FgChild(i) => s.sims[i].fg = true,
            A::FgDies(i) => s.sims[i].fg = false,
            A::Restart(i) => {
                s.restarts += 1;
                let sim = &mut s.sims[i];
                let alive = sim.alive();
                let answered =
                    sim.term && sim.keeper && alive && matches!(sim.k.term, Term::Open { .. });
                // The kernel reads what answered (the production adoption's own function): a keeper
                // that is up answers as the peer execd expects, in the version it knows.
                let reply = answered.then(|| kernel::Reply {
                    peer: kernel::Peer::Admit,
                    ready: Some((kernel::KEEPER_VERSION, sim.applied.unwrap_or(START))),
                });
                let keeper = kernel::keeper_of(sim.term, reply, None);
                let before = sim.k.clone();
                let (after, how, _) = kernel::recover(before.clone(), alive, keeper, 2, false);
                sim.k = after;
                // T7: a recovered terminal is open only if its keeper answered. T6: one whose
                // keeper answered stays open.
                if matches!(sim.k.term, Term::Open { .. }) && !answered {
                    s.bad |= V_T7;
                }
                if how == Recovery::Adopt && answered && !matches!(sim.k.term, Term::Open { .. }) {
                    s.bad |= V_T6;
                }
                if how == Recovery::Restore {
                    // Ended by the restart: its old supervisor is gone with execd.
                    sim.sup = Sup::Done;
                    if let Phase::Ended { code, signal, .. } = sim.k.phase {
                        sim.snap = Some((code, signal, sim.end));
                    }
                    sim.handle = false;
                    sim.pumps = false;
                } else if !matches!(sim.k.term, Term::Open { .. }) {
                    sim.handle = false;
                }
                if how == Recovery::Adopt && sim.sup == Sup::Unstarted {
                    sim.sup = Sup::Wait;
                    sim.pumps = true;
                }
            }
            A::Disconnect(c) => {
                let cl = s.clients[c].clone();
                s.clients[c].st = Cl::Done;
                if cl.st != Cl::Following {
                    // Still spawning: the stream task does not exist yet; the held job is
                    // reaped by the spawn's outcome, not by a connection that never ran.
                    return Some(s);
                }
                if cl.hold
                    && let Some(h) = s.bound(&cl)
                {
                    s.resolved(cl.scope, h);
                    if h != cl.job {
                        s.bad |= V_J9;
                    }
                    let kept_before = s.sims[h].k.kept();
                    if let Act::Kill { marked, .. } =
                        kernel::step(&mut s.sims[h].k, Ev::Disconnect { hold: true })
                    {
                        if kept_before {
                            s.bad |= V_J6;
                        }
                        s.sims[h].shell = false;
                        s.sims[h].desc = false;
                        // The shell signals the group and every marked process, or the group alone.
                        if marked {
                            s.sims[h].fg = false;
                        }
                        // T9: a held terminal's whole session dies with its client.
                        if s.sims[h].term && s.sims[h].fg {
                            s.bad |= V_T9;
                        }
                    }
                }
            }
        }
        Some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let mut all = vec![
            Property::always("O1: every spawned job gets a supervisor", |_, s: &St| {
                !s.execd_idle()
                    || s.sims
                        .iter()
                        .all(|x| x.k.removed || x.sup != Sup::Unstarted)
            }),
            Property::always(
                "O2: an accepted kill ends its job or reports a survivor",
                |_, s: &St| {
                    !s.execd_idle()
                        || s.sims
                            .iter()
                            .all(|x| !x.kill_accepted || x.k.removed || x.k.ended() || x.survivor)
                },
            ),
            Property::always(
                "J1: a start never replaces a job in the table",
                |_, s: &St| s.bad & V_J1 == 0,
            ),
            Property::always(
                "J2: no operation resolves a job of another scope",
                |_, s: &St| s.bad & V_J2 == 0,
            ),
            Property::always("J3: a removed job never answers again", |_, s: &St| {
                s.bad & V_J3 == 0
            }),
            Property::always(
                "J9: a stream follows the job it attached to, not a later job of its id",
                |_, s: &St| s.bad & V_J9 == 0,
            ),
            Property::always("J4: an ended job's end never changes", |_, s: &St| {
                s.sims.iter().all(|x| match (&x.snap, &x.k.phase) {
                    (
                        Some((code, signal, end)),
                        Phase::Ended {
                            code: c, signal: g, ..
                        },
                    ) => code == c && signal == g && *end == x.end,
                    (Some(_), _) => false,
                    (None, p) => !matches!(p, Phase::Ended { .. }),
                })
            }),
            Property::always(
                "J5: output offsets only move forward over what is held",
                |_, s: &St| s.bad & V_J5 == 0,
            ),
            Property::always(
                "J6: a kept job never dies with a held client",
                |_, s: &St| s.bad & V_J6 == 0 && s.sims.iter().all(|x| !x.was_kept || x.k.kept()),
            ),
            Property::always(
                "J7: a job leaves the table only with its group empty",
                |_, s: &St| s.bad & V_J7 == 0 && s.sims.iter().all(|x| !(x.k.removed && x.alive())),
            ),
            Property::always(
                "J10: a take removes only the job that was checked, not its key's successor",
                |_, s: &St| s.bad & V_J10 == 0,
            ),
            Property::always("J8: no signal reaches an ended job", |_, s: &St| {
                s.bad & V_J8 == 0
            }),
            Property::always(
                "M1: a request naming a mark never reaches another incarnation",
                |_, s: &St| s.bad & V_M1 == 0,
            ),
            Property::always(
                "M3: remove reports a running job as running and a mismatch as one",
                |_, s: &St| s.bad & V_M3 == 0,
            ),
            Property::always(
                "M7: a status-only stream sends no bytes and no gap",
                |_, s: &St| s.bad & V_M7 == 0,
            ),
            Property::always("L1: an ended job can always be removed", |_, s: &St| {
                s.table.all().iter().all(|(_, h)| {
                    let mut k = s.sims[*h].k.clone();
                    !k.ended()
                        || kernel::step(
                            &mut k,
                            Ev::Remove {
                                empty: false,
                                ended_counts: true,
                            },
                        ) == Act::Take
                })
            }),
            Property::always(
                "L2: an ended job's stream sends its final frame",
                |_, s: &St| {
                    s.clients.iter().all(|cl| {
                        if cl.st != Cl::Following {
                            return true;
                        }
                        let Some(h) = s.bound(cl) else {
                            return true;
                        };
                        let sim = &s.sims[h];
                        let sent =
                            kernel::quiet_from(cl.output, u64::from(cl.sent), u64::from(sim.end));
                        // Everything sent, the shell's exit told (or never owed): the end is next.
                        !(sim.k.ended()
                            && sent >= u64::from(sim.end)
                            && (cl.told || sim.k.shell_code().is_none())
                            && kernel::follow(
                                &sim.k,
                                sent,
                                u64::from(sim.base),
                                u64::from(sim.end),
                                cl.told,
                            ) == Follow::Wait)
                    })
                },
            ),
            Property::always(
                "T1: a resize reaches only an open terminal of a job that has not ended",
                |_, s: &St| s.bad & V_T1 == 0,
            ),
            Property::always(
                "T1-live: a resize a client was told was taken is on the terminal once the job runs",
                |_, s: &St| {
                    // A job whose stop was owed never runs: its spawn kills it (S1), and the model owes it no size.
                    s.sims.iter().all(|x| {
                        !(x.term
                            && x.keeper
                            && matches!(x.k.term, Term::Open { .. })
                            && !matches!(x.k.phase, Phase::Spawning)
                            && x.asked.is_some())
                            || x.applied == x.asked
                    })
                },
            ),
            Property::always(
                "T6: a terminal whose keeper answered stays open across a restart",
                |_, s: &St| s.bad & V_T6 == 0,
            ),
            Property::always(
                "T7: a recovered terminal is open only if its keeper answered",
                |_, s: &St| s.bad & V_T7 == 0,
            ),
            Property::always(
                "T8: no terminal handle outlives its job's end or removal",
                |_, s: &St| {
                    s.sims
                        .iter()
                        .all(|x| !(x.handle && (x.k.ended() || x.k.removed)))
                },
            ),
            Property::always(
                "T9: a held terminal nobody kept dies whole with its client",
                |_, s: &St| s.bad & V_T9 == 0,
            ),
            Property::always("T10: a terminal never takes end of input", |_, s: &St| {
                s.bad & V_T10 == 0
            }),
            Property::always(
                "T12: nothing is written to a terminal that hung up",
                |_, s: &St| s.bad & V_T12 == 0,
            ),
            Property::always(
                "K1: a keyed start never runs a second job for its key and spec",
                |_, s: &St| s.bad & V_K1 == 0,
            ),
            Property::always(
                "K2: a replay names the job started under its key and spec; another spec never starts",
                |_, s: &St| s.bad & V_K2 == 0,
            ),
            Property::always(
                "K3: a retry of a keyed start whose job is in the table answers it, and a fresh key on a free id starts",
                |m: &Jobs, s: &St| {
                    let retry = s.table.all().iter().all(|((sc, idn), h)| {
                        s.sims[*h].idem.is_none_or(|(kk, spec)| {
                            s.table.begin(sc, idn, Some(&key_name(kk)), &digest(spec))
                                == Begin::Replay(idn.clone())
                        })
                    });
                    let fresh = (0..m.scopes).all(|scope| {
                        (0..m.ids).all(|id| {
                            s.table.get(&key(scope, id)).is_some()
                                || s.table.begin(
                                    &scope_name(scope),
                                    &format!("i{id}"),
                                    Some("fresh"),
                                    "d",
                                ) == Begin::Start
                        })
                    });
                    retry && fresh
                },
            ),
            Property::always("K4: a start with no key never replays", |_, s: &St| {
                s.bad & V_K4 == 0
            }),
            Property::always(
                "K10: no process of a keyed start runs without its claim durable",
                |_, s: &St| s.bad & V_K10 == 0,
            ),
            Property::always(
                "K11: a restart leaves no process running for a claim it answers as lost",
                |_, s: &St| {
                    s.sims.iter().all(|x| {
                        !(x.idem.is_some()
                            && matches!(x.k.phase, Phase::Ended { pgid: 0, .. })
                            && x.alive())
                    })
                },
            ),
            Property::always(
                "K16: a keyed start whose claim is durable spawns",
                |_, s: &St| s.bad & V_K16 == 0,
            ),
            Property::always(
                "PT1: a patch's fields apply as sent: seen never drops notify, notify never moves seen",
                |_, s: &St| {
                    s.sims
                        .iter()
                        .all(|x| x.k.notify == x.want_notify && x.k.seen == u64::from(x.want_seen))
                },
            ),
            Property::always(
                "PT2: a delete naming a mark stops and takes only that incarnation",
                |_, s: &St| s.bad & V_PT2 == 0,
            ),
            Property::always(
                "PT3: a signal or stop that reaches nothing says why, as the world was",
                |_, s: &St| s.bad & V_PT3 == 0,
            ),
            Property::always(
                "S1: a stop asked while a job's process was not spawned yet is never lost: the job never runs",
                |_, s: &St| s.bad & V_S1 == 0,
            ),
            Property::always(
                "alive: a job counts as alive only with a group",
                |_, s: &St| {
                    s.sims
                        .iter()
                        .all(|x| x.k.alive() == Alive::No || x.k.pgid() != 0)
                },
            ),
        ];
        if self.leaves {
            // O1 and O2 judge states where execd is idle: these show such states are reached with a kill done.
            all.push(Property::sometimes(
                "reach: a killed job ends and execd is idle",
                |_, s: &St| s.execd_idle() && s.sims.iter().any(|x| x.kill_accepted && x.k.ended()),
            ));
            all.push(Property::sometimes(
                "reach: a kill reports a survivor",
                |_, s: &St| s.sims.iter().any(|x| x.survivor),
            ));
        }
        if self.leaves && self.restart {
            all.push(Property::always(
                "P1: a process that runs is a supervised job's, and a job with none has ended",
                |_, s: &St| {
                    !s.execd_idle()
                        || s.sims.iter().all(|x| {
                            let supervised =
                                matches!(x.sup, Sup::Wait | Sup::Reported | Sup::Reaping);
                            if x.alive() {
                                !x.k.removed && supervised
                            } else {
                                x.k.removed || x.k.ended()
                            }
                        })
                },
            ));
            // P1 is judged where execd is idle: a job adopted by a restart reaches it alive.
            all.push(Property::sometimes(
                "reach: a restart adopts a running job",
                |_, s: &St| {
                    s.execd_idle() && s.sims.iter().any(|x| x.alive() && x.sup == Sup::Wait)
                },
            ));
            all.push(Property::sometimes(
                "reach: two stops of one job are in flight",
                |_, s: &St| {
                    let of = |k: &Killing| k.targets.iter().chain(&k.owed).copied().next();
                    matches!(&s.killing[..], [a, b] if of(a).is_some() && of(a) == of(b))
                },
            ));
        }
        all
    }
}

fn check(m: Jobs) {
    let checker = m.checker().spawn_bfs().join();
    println!(
        "{} states, {} unique",
        checker.state_count(),
        checker.unique_state_count()
    );
    for p in m.properties() {
        match (p.expectation, checker.discovery(p.name)) {
            (Expectation::Sometimes, None) => panic!("`{}` is never reached", p.name),
            (Expectation::Sometimes, Some(_)) | (_, None) => {}
            (_, Some(path)) => panic!("`{}` is red:\n{:#?}", p.name, path.into_actions()),
        }
    }
}

/// Every property holds with clients that leave: execd's job operations are not the handler's to drop.
#[test]
fn faithful_leaves() {
    check(LEAVES);
}

/// ... and with REST `DELETE`s, which ran in their handlers until O2 went red for them.
#[test]
fn faithful_leaves_delete() {
    check(LEAVES_DELETE);
}

/// ... and with execd dying at any step, an owned operation still finishing included, and two stops at once.
#[test]
fn faithful_crashes() {
    check(CRASHES);
}

/// `CRASHES` is red for each of these, by the property named. P1 is its own: a cgroup the ledger does not name
/// must die at a restart. No mutation is red only with two stops at once (`mut_take_by_key` needs any second
/// removal); the `reach` property shows the two are visited.
#[cfg(any(
    feature = "mut_fence_orphan_survives",
    feature = "mut_take_by_key",
    feature = "mut_orphan_survives",
    feature = "mut_intent_respawns"
))]
#[test]
fn the_mutation_turns_crashes_red() {
    let prefix = if cfg!(feature = "mut_fence_orphan_survives") {
        "P1: "
    } else if cfg!(feature = "mut_take_by_key") {
        "J10: "
    } else if cfg!(feature = "mut_orphan_survives") {
        "K11: "
    } else {
        "K1: "
    };
    let name = CRASHES
        .properties()
        .into_iter()
        .find(|p| p.name.starts_with(prefix))
        .unwrap()
        .name;
    let checker = CRASHES
        .checker()
        .finish_when(stateright::HasDiscoveries::AnyOf([name].into()))
        .spawn_bfs()
        .join();
    let path = checker
        .discovery(name)
        .unwrap_or_else(|| panic!("`{name}` did not go red"));
    println!("red: `{name}` {:?}", path.into_actions());
}

/// F6, K11: on a host where no cgroup can be made, execd dying between an unkeyed job's spawn and its save kills
/// the process at the restart: the intent row names it. Red under `mut_unfenced_start_unnamed`.
#[test]
fn an_unfenced_unkeyed_start_cut_off_is_killed_at_the_restart() {
    let unfenced = Jobs {
        fenced: false,
        ..CRASHES
    };
    let mut s = unfenced.init_states().remove(0);
    for a in [
        A::Start {
            scope: 0,
            id: 0,
            client: None,
        },
        A::SpawnCrash(0),
    ] {
        let mut actions = Vec::new();
        unfenced.actions(&s, &mut actions);
        assert!(actions.contains(&a), "{a:?} is not a step the model takes");
        s = unfenced.next_state(&s, a).unwrap();
    }
    let p1 = unfenced
        .properties()
        .into_iter()
        .find(|p| p.name.starts_with("P1: "))
        .unwrap();
    assert!(s.table.all().is_empty());
    assert_eq!(
        (p1.condition)(&unfenced, &s),
        !cfg!(feature = "mut_unfenced_start_unnamed")
    );
}

/// Every property holds over every interleaving: one scope reusing its id after a removal ...
#[test]
fn faithful_reuse() {
    check(REUSE);
}

/// ... and with a `remove`/`wipe` that takes after the others moved.
#[test]
fn faithful_slow_remove() {
    check(SLOW);
}

/// ... and with two scopes.
#[test]
fn faithful_delete() {
    check(DELETE);
}

#[test]
fn faithful_scopes() {
    check(SCOPES);
}

/// ... and with two ids per scope.
#[test]
fn faithful_ids() {
    check(IDS);
}

/// ... and with start keys: retried after a lost answer, a restart and a removal, with another spec, and
/// beside another key's record.
#[test]
fn faithful_keyed() {
    check(KEYED);
}

/// ... and with a restart that finds output unread.
#[test]
fn faithful_drain() {
    check(DRAIN);
}

/// ... and with two clients.
#[test]
fn faithful_streams() {
    check(STREAMS);
}

/// ... and with a terminal: a resize at any step, a keeper that dies, a foreground command in a group of
/// its own, a client that leaves, and a restart of execd.
#[test]
fn faithful_terminal() {
    check(PTY);
}

/// Regression (J9, found by this model in the code before it): a stream looked its job up by
/// `(scope, id)` on every frame, so a stream attached to a removed job went on with a later job
/// of the same id and its disconnect killed that job. It now goes on only with the job it attached
/// to: after a removal and a restart of its id, the REUSE run has no such state.
#[test]
fn a_stream_never_follows_a_successor() {
    let checker = REUSE.checker().spawn_bfs().join();
    let name = "J9: a stream follows the job it attached to, not a later job of its id";
    assert!(checker.discovery(name).is_none(), "J9 is red");
    // The kernel's rule, on its own: a lookup that finds another job finds nothing.
    assert_eq!(
        kernel::bound(Some(2usize), false).filter(|_| !cfg!(feature = "mut_stream_follows_key")),
        None
    );
    assert_eq!(kernel::bound(Some(1usize), true), Some(1));
    assert_eq!(kernel::bound::<usize>(None, false), None);
}

/// J4 for the kernel itself: over every phase and every event, an ended job's code, signal and time
/// do not change, a removed job stays removed, and a kept job stays kept. The model reaches only
/// the events the supervisor sends; this checks the whole function.
#[test]
fn ended_is_final() {
    let ended = Phase::Ended {
        pgid: 5,
        code: 3,
        signal: Some(9),
        at: 7,
        shell_told: true,
    };
    let phases = [
        Phase::Spawning,
        Phase::Running { pgid: 5 },
        Phase::Exited {
            pgid: 5,
            code: 3,
            signal: None,
        },
        ended.clone(),
        Phase::Draining {
            pgid: 5,
            code: 3,
            signal: Some(9),
            at: 7,
            shell_told: true,
        },
    ];
    let events = || {
        [
            Ev::Spawned { pgid: 9 },
            Ev::Drained,
            Ev::Resume,
            Ev::Stopped,
            Ev::ShellExit {
                code: 1,
                signal: None,
            },
            Ev::GroupEmpty {
                code: 1,
                signal: None,
                now: 99,
            },
            Ev::Patch {
                keep: Some(Keeping {
                    num: None,
                    kind: None,
                }),
                seen: None,
                notify: Notify::Clear,
            },
            Ev::Patch {
                keep: None,
                seen: Some(4),
                notify: Notify::Keep,
            },
            Ev::Patch {
                keep: None,
                seen: None,
                notify: Notify::Set,
            },
            Ev::Taken,
            Ev::Push,
            Ev::Signal,
            Ev::Stop { mark_ok: true },
            Ev::Stop { mark_ok: false },
            Ev::Remove {
                empty: true,
                ended_counts: true,
            },
            Ev::Remove {
                empty: false,
                ended_counts: false,
            },
            Ev::Disconnect { hold: true },
            Ev::Hangup,
            Ev::Resize {
                size: Size { cols: 9, rows: 9 },
            },
        ]
    };
    for phase in phases {
        for claim in [
            kernel::Claim::Held,
            kernel::Claim::Kept {
                num: None,
                kind: None,
            },
        ] {
            for removed in [false, true] {
                for ev in events() {
                    let mut s = State {
                        phase: phase.clone(),
                        claim: claim.clone(),
                        seen: 0,
                        removed,
                        started: 0,
                        term: Term::No,
                        notify: false,
                        stop_owed: false,
                    };
                    let before = s.clone();
                    kernel::step(&mut s, ev.clone());
                    if let Phase::Ended { .. } = before.phase {
                        assert_eq!(s.phase, before.phase, "J4: {ev:?} changed an ended job");
                    }
                    if let Phase::Draining { .. } = before.phase {
                        let want = if matches!(ev, Ev::Drained) {
                            &ended
                        } else {
                            &before.phase
                        };
                        assert_eq!(&s.phase, want, "D2: {ev:?} over a withheld end");
                    }
                    assert!(!before.removed || s.removed, "J3: {ev:?} revived a job");
                    assert!(!before.kept() || s.kept(), "J6: {ev:?} un-kept a job");
                }
            }
        }
    }
}

/// K1-K3 over every phase, calling the real kernel (the model's counterpart over interleavings): a patch
/// applies each field as sent and nothing else, a stop of another mark stops nothing, and a refusal
/// says why. Red under `mut_patch_drops_notify`, `mut_stop_ignores_mark`, `mut_refusal_reason_swapped`.
#[test]
fn patch_signal_and_stop_say_what_they_did() {
    let phases = [
        (Phase::Spawning, Unsent::Absent),
        (Phase::Running { pgid: 7 }, Unsent::Absent),
        (
            Phase::Exited {
                pgid: 7,
                code: 1,
                signal: None,
            },
            Unsent::Absent,
        ),
        (
            Phase::Ended {
                pgid: 7,
                code: 1,
                signal: None,
                at: 5,
                shell_told: false,
            },
            Unsent::Ended,
        ),
    ];
    for (phase, refusal) in phases {
        for notify in [false, true] {
            let mut base = State::new(0, true, None);
            base.phase = phase.clone();
            base.notify = notify;
            base.seen = 3;
            // K1: each field as sent; `Keep` and an absent `seen` leave theirs.
            for n in [Notify::Keep, Notify::Set, Notify::Clear] {
                for seen in [None, Some(9)] {
                    for keep in [false, true] {
                        let mut s = base.clone();
                        let act = kernel::step(
                            &mut s,
                            Ev::Patch {
                                keep: keep.then_some(Keeping {
                                    num: Some(1),
                                    kind: None,
                                }),
                                seen,
                                notify: n,
                            },
                        );
                        let want = match n {
                            Notify::Keep => notify,
                            Notify::Set => true,
                            Notify::Clear => false,
                        };
                        assert_eq!(s.notify, want, "K1: notify {n:?} over {notify}");
                        assert_eq!(s.seen, seen.unwrap_or(3), "K1: seen {seen:?}");
                        assert_eq!(s.kept(), keep, "K1: keep {keep}");
                        assert_eq!(
                            act,
                            Act::Patched {
                                feed: n != Notify::Keep
                            },
                            "K1: feed"
                        );
                    }
                }
            }
            // K3: a signal is sent to a job with a group that has not ended, and refused with the reason otherwise.
            let mut s = base.clone();
            let act = kernel::step(&mut s, Ev::Signal);
            let running = matches!(base.phase, Phase::Running { .. } | Phase::Exited { .. });
            let want = if running {
                Act::Signal
            } else {
                Act::Refused { why: refusal }
            };
            assert_eq!(act, want, "K3: signal over {:?}", base.phase);
            // K2/K3: a stop of this incarnation stops what runs and says `ended` for what ended; another's mark stops nothing.
            let mut s = base.clone();
            let act = kernel::step(&mut s, Ev::Stop { mark_ok: true });
            let want = match base.phase {
                Phase::Ended { .. } => Act::Refused { why: Unsent::Ended },
                // S1: nothing to signal yet: the stop is owed.
                Phase::Spawning => Act::StopOwed,
                _ => Act::Stop,
            };
            assert_eq!(act, want, "K3: stop over {:?}", base.phase);
            assert_eq!(
                s.stop_owed,
                !matches!(base.phase, Phase::Ended { .. }),
                "S1: a stop of a job that is not over is owed"
            );
            if let Phase::Spawning = base.phase {
                // S1: the spawn answers the debt and discharges it.
                assert_eq!(
                    kernel::step(&mut s, Ev::Spawned { pgid: 7 }),
                    Act::Kill {
                        pgid: 7,
                        marked: true
                    },
                    "S1: the spawn of a stopped job kills"
                );
            }
            let mut s = base.clone();
            assert_eq!(
                kernel::step(&mut s, Ev::Stop { mark_ok: false }),
                Act::Mismatch,
                "K2: a stop naming another mark over {:?}",
                base.phase
            );
            assert_eq!(s, base, "K2: a mismatch changes nothing");
        }
    }
}

/// With a `mut_*` feature on, the property that MUST be red for it.
#[cfg(any(
    feature = "mut_start_overwrites",
    feature = "mut_scope_ignored",
    feature = "mut_remove_keeps_entry",
    feature = "mut_end_rewritten",
    feature = "mut_end_told_before_output",
    feature = "mut_disconnect_kills_kept",
    feature = "mut_stream_follows_key",
    feature = "mut_remove_live",
    feature = "mut_signal_ended",
    feature = "mut_ended_not_removable",
    feature = "mut_take_by_key",
    feature = "mut_follow_waits_after_end",
    feature = "mut_resize_ended",
    feature = "mut_resize_lost_while_spawning",
    feature = "mut_pty_kill_group_only",
    feature = "mut_pty_eof_closes",
    feature = "mut_write_after_hangup",
    feature = "mut_end_keeps_terminal",
    feature = "mut_recover_hangs_up_live_terminal",
    feature = "mut_recover_opens_silent_terminal",
    feature = "mut_mark_ignored",
    feature = "mut_remove_ignores_mark",
    feature = "mut_attach_ignores_mark",
    feature = "mut_running_unreported",
    feature = "mut_status_only_streams",
    feature = "mut_status_only_sends",
    feature = "mut_key_replay_starts",
    feature = "mut_key_digest_ignored",
    feature = "mut_key_fresh_refused",
    feature = "mut_unkeyed_replays",
    feature = "mut_key_forgotten_on_restart",
    feature = "mut_key_record_clears",
    feature = "mut_key_take_forgets_none",
    feature = "mut_intent_respawns",
    feature = "mut_key_id_ignored",
    feature = "mut_key_held_starts",
    feature = "mut_spawn_without_claim",
    feature = "mut_durable_claim_refused",
    feature = "mut_orphan_survives",
    feature = "mut_patch_drops_notify",
    feature = "mut_stop_ignores_mark",
    feature = "mut_refusal_reason_swapped",
    feature = "mut_stop_owed_dropped",
    feature = "mut_stop_forgotten_on_restart",
    feature = "mut_op_in_handler"
))]
#[test]
fn the_mutation_turns_its_property_red() {
    if cfg!(feature = "mut_op_in_handler") {
        // Two properties of one path: each must be red on its own.
        for name in ["O1: ", "O2: "] {
            let p = LEAVES
                .properties()
                .into_iter()
                .find(|p| p.name.starts_with(name))
                .unwrap()
                .name;
            let checker = LEAVES
                .checker()
                .finish_when(stateright::HasDiscoveries::AnyOf([p].into()))
                .spawn_bfs()
                .join();
            let path = checker
                .discovery(p)
                .unwrap_or_else(|| panic!("`{p}` did not go red"));
            println!("red: `{p}` {:?}", path.into_actions());
        }
        return;
    }
    let property =
        if cfg!(feature = "mut_start_overwrites") || cfg!(feature = "mut_key_held_starts") {
            "J1: "
        } else if cfg!(feature = "mut_scope_ignored") {
            "J2: "
        } else if cfg!(feature = "mut_remove_keeps_entry") {
            "J3: "
        } else if cfg!(feature = "mut_end_told_before_output") {
            "J4: "
        } else if cfg!(feature = "mut_end_rewritten") {
            // The model's supervisor sends one end; the kernel check names this one.
            let r = std::panic::catch_unwind(ended_is_final);
            println!("red: [\"J4\"] kernel check failed: {}", r.is_err());
            assert!(r.is_err(), "no property `J4` went red");
            return;
        } else if cfg!(feature = "mut_stream_follows_key") {
            "J9: "
        } else if cfg!(feature = "mut_disconnect_kills_kept") {
            "J6: "
        } else if cfg!(feature = "mut_remove_live") {
            "J7: "
        } else if cfg!(feature = "mut_signal_ended") {
            "J8: "
        } else if cfg!(feature = "mut_take_by_key") {
            "J10: "
        } else if cfg!(feature = "mut_ended_not_removable") {
            "L1: "
        } else if cfg!(feature = "mut_resize_ended") {
            "T1: "
        } else if cfg!(feature = "mut_resize_lost_while_spawning") {
            "T1-live: "
        } else if cfg!(feature = "mut_pty_kill_group_only") {
            "T9: "
        } else if cfg!(feature = "mut_pty_eof_closes") {
            "T10: "
        } else if cfg!(feature = "mut_write_after_hangup") {
            "T12: "
        } else if cfg!(feature = "mut_end_keeps_terminal") {
            "T8: "
        } else if cfg!(feature = "mut_recover_hangs_up_live_terminal") {
            "T6: "
        } else if cfg!(feature = "mut_recover_opens_silent_terminal") {
            "T7: "
        } else if cfg!(any(
            feature = "mut_mark_ignored",
            feature = "mut_remove_ignores_mark",
            feature = "mut_attach_ignores_mark"
        )) {
            "M1: "
        } else if cfg!(feature = "mut_running_unreported") {
            "M3: "
        } else if cfg!(any(
            feature = "mut_status_only_streams",
            feature = "mut_status_only_sends"
        )) {
            "M7: "
        } else if cfg!(feature = "mut_key_replay_starts") || cfg!(feature = "mut_intent_respawns") {
            "K1: "
        } else if cfg!(feature = "mut_key_digest_ignored")
            || cfg!(feature = "mut_key_take_forgets_none")
            || cfg!(feature = "mut_key_id_ignored")
        {
            "K2: "
        } else if cfg!(feature = "mut_key_fresh_refused")
            || cfg!(feature = "mut_key_forgotten_on_restart")
            || cfg!(feature = "mut_key_record_clears")
        {
            "K3: "
        } else if cfg!(feature = "mut_unkeyed_replays") {
            "K4: "
        } else if cfg!(feature = "mut_spawn_without_claim") {
            "K10: "
        } else if cfg!(feature = "mut_orphan_survives") {
            "K11: "
        } else if cfg!(feature = "mut_durable_claim_refused") {
            "K16: "
        } else if cfg!(feature = "mut_follow_waits_after_end") {
            "L2: "
        } else if cfg!(feature = "mut_patch_drops_notify") {
            "PT1: "
        } else if cfg!(feature = "mut_stop_ignores_mark") {
            "PT2: "
        } else if cfg!(feature = "mut_refusal_reason_swapped") {
            "PT3: "
        } else if cfg!(feature = "mut_stop_forgotten_on_restart") {
            "O2: "
        } else if cfg!(feature = "mut_stop_owed_dropped") {
            "S1: "
        } else {
            unreachable!("a mutation with no property")
        };
    let mut red: Vec<&str> = Vec::new();
    // A restart's mutations are red where ends are withheld; the others take no restart to show.
    let configs: &[Jobs] = if cfg!(any(
        feature = "mut_end_told_before_output",
        feature = "mut_stop_forgotten_on_restart"
    )) {
        &[DRAIN]
    } else {
        &[DELETE, SLOW, REUSE, SCOPES, IDS, STREAMS, PTY, KEYED]
    };
    for &m in configs {
        // A red run stops when the named property fails: the counterexample is the evidence.
        let named: std::collections::BTreeSet<&'static str> = m
            .properties()
            .iter()
            .map(|p| p.name)
            .filter(|n| n.starts_with(property))
            .collect();
        let checker = m
            .checker()
            .finish_when(stateright::HasDiscoveries::AnyOf(named))
            .spawn_bfs()
            .join();
        red.extend(
            m.properties()
                .iter()
                .filter(|p| p.name.starts_with(property) && checker.discovery(p.name).is_some())
                .map(|p| p.name),
        );
        if !red.is_empty() {
            break;
        }
    }
    println!("red: {red:?}");
    assert!(!red.is_empty(), "no property `{property}` went red");
}

/// Production makes the job table's decisions through the kernel: a source-text check (the shell is
/// async code with no other seam). Each call below is one decision, and nothing else writes the
/// kernel's state.
#[test]
fn production_calls_the_kernel() {
    // The job shell, and the output ring that holds a stream's window (`kernel::window(`, now
    // `execd_ring::window`); each without its test module.
    let strip = |src: &'static str| {
        src.find("#[cfg(test)]\n#[allow(")
            .map_or(src, |i| &src[..i])
    };
    let prod = format!(
        "{}{}",
        strip(include_str!("../src/jobs.rs")),
        strip(include_str!("../src/ring.rs"))
    );
    for needle in [
        "admit(&key)",
        ".begin(",
        "kernel::key_valid(",
        "kernel::replay_poll(",
        "kernel::recover(",
        "Sweep::KillMarked",
        ".record(Rec {",
        "kernel::keeps_record(",
        "kernel::State::new(",
        "Ev::Spawned {",
        "Ev::ShellExit {",
        "Ev::GroupEmpty {",
        "Ev::Drained",
        "Ev::Resume",
        "Ev::Stopped",
        "kernel::withhold_end(",
        "Ev::Patch {",
        "Ev::Taken",
        "Ev::Push",
        "Ev::Signal",
        "Ev::Stop { mark_ok",
        "Ev::Remove {",
        "Ev::Disconnect {",
        "kernel::window(",
        "match kernel::spool_root(ctx.jobs.ledger.enabled())",
        "kernel::Root::Stable => ctx.spool.stable()",
        "kernel::Root::PerServer => ctx.spool.server()",
        "kernel::bound(",
        "kernel::stream_next(",
        "kernel::mark_ok(",
        "kernel::removal(",
        "kernel::attach_plan(",
        "kernel::id_ok(",
        "kernel::stdin_plan(",
        "kernel::admit_waiter(",
        "kernel::advance(",
        "kernel::remaining(",
        "kernel::closes(",
        "kernel::write_gate(",
        "kernel::fence::is_fenced(",
        "kernel::fence::unnamed_intent(",
        "kernel::resizable(",
        "kernel::size_ok(",
        "kernel::sinks(",
        "kernel::keeper_of(",
        "kernel::pty_cap(",
        "kernel::keeper_ended(",
        "Ev::Resize {",
        "Ev::Hangup",
        "Pick::",
        ".take(checked, Arc::ptr_eq)",
        "table: kernel::Table<JobCell>,",
        "kernel::logs::demoted_by(",
        ".in_scope(scope, pick)",
        ".alive()",
    ] {
        assert!(prod.contains(needle), "jobs.rs no longer calls {needle}");
    }
    // The cgroup fence's decisions (F2 to F5) are the kernel's too: the process shell and the fence's I/O call them.
    let strip_tests = |src: &'static str| {
        src.find("#[cfg(test)]\n#[allow(")
            .map_or(src, |i| &src[..i])
            .to_string()
    };
    let proc_src = strip_tests(include_str!("../src/proc.rs"));
    for needle in [
        "job_kernel::fence::members_source(",
        "job_kernel::fence::kill_plan(",
        "job_kernel::fence::job_ended(",
    ] {
        assert!(
            proc_src.contains(needle),
            "proc.rs no longer calls {needle}"
        );
    }
    assert!(
        strip_tests(include_str!("../src/fence.rs")).contains("kernel::orphan_action("),
        "fence.rs no longer calls the kernel's orphan_action"
    );
    // K9, K10: a keyed start's claim is durable before anything is spawned, and the kernel says whether to spawn.
    // The claim is written off the runtime and awaited (`Ctx::claim_jobs`, `Ledger::claim`), then given to the kernel's
    // `launch`: the three steps stay in this order, and a claim nobody wrote still refuses the start.
    let claim = prod
        .find("Some(ctx.claim_jobs().await)")
        .expect("a keyed start's claim is written");
    let intent = prod
        .find("kernel::launch(claim)")
        .expect("the keyed start's claim goes through the kernel's launch");
    let spawn = prod.find("proc::spawn(&mut cmd, join)").expect("the spawn");
    assert!(
        claim < intent,
        "the claim is given to the kernel before it is written"
    );
    assert!(intent < spawn, "the claim is saved after the spawn");
    // LEAVES assumes: a job operation runs on a task of its own, and a start can be called off only before
    // its spawn.
    assert!(
        prod.contains("owned_op(ctx, req, job).await")
            && prod.contains("delete_one(&theirs, &key, mark, grace).await")
            && prod.contains("patch_job(&theirs, key, mark.as_deref(), patch, true).await")
            && !include_str!("../src/rest/jobs.rs").contains("jobs::patch_job("),
        "job operations no longer run on tasks of their own"
    );
    let commit = prod
        .find("committed.store(true")
        .expect("a start's point of no return");
    assert!(
        commit > intent && commit < spawn,
        "a start is committed somewhere other than just before its spawn"
    );
    // The table is the kernel's verified storage, not a map of the shell's.
    assert!(!prod.contains("HashMap<Key"), "jobs.rs keeps its own map");
    // No decision of the job's life is made outside the kernel: its state is only written there.
    for banned in [
        "*w += ",
        ".removed =",
        ".kept =",
        ".seen =",
        ".phase =",
        ".claim =",
        ".end =",
        ".shell_exit =",
        ".pgid =",
        ".signal =",
        ".ended =",
        "removed: bool",
        "kept: bool",
        "map: Mutex<HashMap",
        "map.contains_key",
        "map.remove(",
        "map.insert(",
    ] {
        assert!(
            !prod.contains(banned) || banned == "map.insert(",
            "jobs.rs writes the job table's state outside the kernel: {banned}"
        );
    }
    // The only insert is the kernel table's, after `admit` said fresh, under the same lock.
    let at = prod.find("map.insert(").expect("the table insert");
    assert!(
        prod[..at].rfind(".begin(").is_some_and(|a| at - a < 3200),
        "the insert is no longer behind `begin` (admit, with the key's replay)"
    );
}

/// J10 on the table itself: `remove` checked job 1 under a key, then job 1 was removed and a client
/// started the same id again (job 2). Taking what was checked must leave job 2.
#[test]
fn a_take_removes_the_job_it_checked_not_its_keys_successor() {
    let k = key(0, 0);
    let mut t = kernel::Table::<usize>::default();
    assert_eq!(t.admit(&k), Admit::Fresh);
    t.insert(k.clone(), 1);
    let checked = vec![(k.clone(), 1usize)];
    // Another client removes job 1 and starts job 2 under the key.
    t.take(&checked, |a, b| a == b);
    assert_eq!(t.admit(&k), Admit::Fresh);
    t.insert(k.clone(), 2);
    // The slow take of what was checked.
    t.take(&checked, |a, b| a == b);
    assert_eq!(
        t.get(&k),
        Some(2),
        "J10: the take removed job 2, which was never checked"
    );
    // The job that was checked and is still there goes.
    t.take(&[(k.clone(), 2usize)], |a, b| a == b);
    assert_eq!(t.get(&k), None);
    // The decision on its own.
    assert!(kernel::takes(true));
    assert!(!kernel::takes(false) || cfg!(feature = "mut_take_by_key"));
}
