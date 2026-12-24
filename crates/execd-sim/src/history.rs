//! A history: one append-only sequence of what was sent, answered, done to execd and seen by a
//! witness. An event's place in the sequence is its time.
//!
//! A **run** is the label of one command: unique per command, written by the command itself, and
//! the same on a retry of the same start. Jobs are told apart by it, never by their id.

use serde::{Deserialize, Serialize};

use crate::{LoadError, VERSION};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct History {
    pub version: u32,
    /// How long a probe may take (P7).
    pub probe_bound_ms: u64,
    /// The jobs ledger is on a disk (`EXECD_STATE_DIR`), not in memory: what a power loss keeps.
    pub ledger_durable: bool,
    pub events: Vec<Event>,
}

/// The point where a change to files has asked for its paths' lock, and where it was given it.
pub const QUEUED: &str = "path.queued";
pub const GRANTED: &str = "path.granted";
/// The point where a pass that syncs the ledger begins, and where it has ended with what there was when
/// it began on the disk.
pub const SYNCING: &str = "ledger.sync";
pub const SYNCED: &str = "ledger.synced";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Event {
    Sent {
        id: u32,
        scope: String,
        op: Op,
    },
    Answered {
        id: u32,
        answer: Answer,
    },
    /// The client went away before the answer: the operation may or may not happen.
    Left {
        id: u32,
    },
    Point {
        name: String,
        id: Option<u32>,
    },
    /// The fault was applied to operation `id` at `point`.
    Injected {
        id: u32,
        point: String,
        fault: PointFault,
    },
    Fault(Fault),
    Witness(Witness),
    /// Faults are released and the clients of the storm are gone.
    Calm,
    /// The settle bound has passed since [`Event::Calm`].
    Settled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    Start {
        job: String,
        run: String,
        key: Option<String>,
        /// The job runs on a terminal.
        #[serde(default)]
        pty: bool,
        /// The command writes past its share of the running jobs' output, so its oldest is deleted as it runs.
        #[serde(default)]
        overflow: bool,
    },
    /// A command that lives no longer than its request: one-shot, or streamed.
    Exec {
        run: String,
        stream: bool,
    },
    Stop {
        run: String,
        remove: bool,
    },
    Remove {
        run: String,
    },
    /// Stop and remove every job of the scope.
    Wipe,
    /// Ask to be called back when the job ends.
    Keep {
        run: String,
        notify: bool,
    },
    /// Say how far the job's output has been read.
    Seen {
        run: String,
        offset: u64,
    },
    List,
    /// One job's row.
    Get {
        run: String,
    },
    /// Bytes for the job's standard input.
    Input {
        run: String,
        data: String,
    },
    /// The end of the job's standard input.
    CloseInput {
        run: String,
    },
    /// Send the signal named, `SIGKILL` and the like.
    Signal {
        run: String,
        signal: String,
    },
    /// Set the size of the job's terminal.
    Resize {
        run: String,
        cols: u16,
        rows: u16,
    },
    /// The job's output from offset `from`.
    Output {
        run: String,
        from: u64,
    },
    /// The same, streamed until the job ends.
    Attach {
        run: String,
        from: u64,
    },
    /// The output of the scope's jobs as lines; `tail`: only the newest this many; `query`: only those it takes.
    Logs {
        tail: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        query: Option<String>,
        /// Go on from the cursor the logs call of this id was answered with.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from: Option<u32>,
        /// The most lines an answer may hold.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
        /// The page before the one the logs call of this id was answered with.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        before: Option<u32>,
        /// Wait this long for something to say.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        follow_ms: Option<u32>,
    },
    /// `over`: only if the file still holds this value (`If-Match` of its tag).
    Write {
        path: String,
        value: String,
        over: Option<String>,
    },
    Delete {
        path: String,
    },
    /// Several files at once (an archive upload): `(path, value)`.
    Upload {
        files: Vec<(String, String)>,
    },
    Read {
        path: String,
    },
    Stat {
        path: String,
    },
    /// Every file at any depth under `path`.
    ListDir {
        path: String,
    },
    /// The files under `path` that hold `query`.
    Search {
        path: String,
        query: String,
    },
    /// The files under `path`, with what they hold (an archive download).
    ReadArchive {
        path: String,
    },
    /// Shut intake if nothing is under way.
    Retire,
    /// Keep intake shut for good, with the token the last retire answered.
    Commit,
    /// Open intake again, with that token.
    Reopen,
}

/// What execd said. `Ok`, `Started` and `Stopped` say the run named was acted on: a request that
/// matched nothing (an unknown id or mark) is an [`Answer::Error`] that changed nothing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Answer {
    Ok,
    /// A change to a job that the jobs ledger does not hold yet: a restart may lose it.
    Unsaved,
    /// A start: the run of the job it names (the first one's, on a replay).
    Started {
        run: String,
        /// The answer said the job is not on disk yet: a restart may lose it.
        #[serde(default)]
        unsaved: bool,
    },
    Stopped {
        survivors: Vec<u32>,
    },
    Rows(Vec<Row>),
    /// Output from offset `from`; past what was asked is a declared gap. `done`: the job has ended
    /// and nothing follows these bytes.
    Output {
        from: u64,
        chunks: Vec<Chunk>,
        done: bool,
    },
    /// A read: the file's value, `None` for no file.
    Value(Option<String>),
    /// A command's output, per stream in order; `code` once it has finished, `None` when the client
    /// stopped listening first.
    Ran {
        code: Option<i32>,
        chunks: Vec<Chunk>,
    },
    Lines {
        lines: Vec<Line>,
        /// The gaps said: the run, and the bytes missing where execd knows.
        #[serde(default)]
        gaps: Vec<(String, Option<u64>)>,
        /// The runs the answer says exited.
        #[serde(default)]
        exited: Vec<String>,
        /// The answer was cut short and says there is more.
        #[serde(default)]
        more: bool,
        /// The answer says there is a page before it.
        #[serde(default)]
        older: bool,
    },
    /// A stat: the file's size, `None` for no file.
    Size(Option<u64>),
    /// The paths a list or a search gave, each whole: nothing cut off by a limit.
    Paths(Vec<String>),
    /// An archive: `(path, value)`.
    Files(Vec<(String, String)>),
    Retired {
        idle: bool,
        /// The lease asked for.
        #[serde(default)]
        lease_ms: u64,
    },
    /// Refused or failed, saying which paths it changed all the same, and which it still will. An
    /// error that says nothing claims both are empty.
    Error {
        code: u16,
        changed: Vec<String>,
        later: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Row {
    pub run: String,
    /// `None` while it runs; `Some(-1)` says the status was lost.
    pub ended: Option<i32>,
    /// The row says the callback the job owed was lost.
    #[serde(default)]
    pub notify_lost: bool,
}

/// A line of a job's output, without its newline.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Line {
    pub run: String,
    pub stderr: bool,
    pub text: String,
    /// The same answer had already said the run exited.
    pub after_exit: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Chunk {
    pub stderr: bool,
    pub data: String,
}

/// A fault from outside, at no particular point of execd.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Fault {
    KillExecd,
    RestartExecd,
    /// execd is killed, its ledger's files are overwritten with what does not parse, and it is started again.
    DamageLedger,
    /// Stopped and continued, as a sleeping machine.
    PauseExecd {
        ms: u64,
    },
    PowerLoss,
    /// A power loss that keeps what was synced and, by the seed, any part of the rest of execd's own files.
    PowerCut {
        seed: u64,
        /// The files that lose part of what was appended to them, by name; everything else reached the disk.
        /// Empty: the seed chooses for every file and name.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        short: Vec<String>,
    },
    StepClock {
        secs: i64,
    },
}

impl Fault {
    /// Whether the machine goes down with everything on it.
    pub fn loses_power(&self) -> bool {
        matches!(self, Self::PowerLoss | Self::PowerCut { .. })
    }

    /// Whether execd ends.
    pub fn ends_execd(&self) -> bool {
        matches!(self, Self::KillExecd) || self.loses_power()
    }
}

/// What goes wrong at one point an operation reaches.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PointFault {
    /// Held there until released: a stalled effect.
    Hold,
    /// The effect fails.
    Fail,
    /// The effect finds the disk full.
    Full,
    /// The effect lands partly.
    Partial,
    /// The effect fails at that point from then on, whoever does it, until calm: a disk that stays broken.
    FailStays,
    /// The disk stays full.
    FullStays,
    /// execd dies there.
    Die,
    /// The operation's client goes away.
    Leave,
}

/// What was seen without asking execd.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Witness {
    /// The director held a thread that serves requests, at this point: `/livez`, a list and a stat were not
    /// timed while it did.
    Unprobed { point: String },
    /// After a damaged ledger and the start that followed: the spools that were there before and are not now.
    Spools { lost: Vec<String> },
    /// At a power cut, before what was not synced was lost: the runs whose ended row the syncs had put on
    /// the disk.
    DurableEnded { runs: Vec<String> },
    /// The command of `run` began, as process `pid`: once per spawn.
    Ran { run: String, pid: u32 },
    /// The command's own record of what it writes, made before the write, in order per stream.
    Wrote {
        run: String,
        stderr: bool,
        data: String,
    },
    /// The command of `run` received the signal a stop sends first.
    Signalled { run: String },
    /// The command of `run` caught another signal, by name.
    Caught { run: String, signal: String },
    /// The command of `run` read the end of its standard input.
    InputEnded { run: String },
    /// The command finished by itself with `code`: its record of its output is whole.
    Exited { run: String, code: i32 },
    /// The processes of `run` that are alive (`/proc`, cgroups).
    Processes { run: String, alive: Vec<u32> },
    /// The callback for `run`'s end arrived.
    Called { run: String },
    /// What waits on nothing, and how long it took; `None`: not in time. A request (`/livez`, a list, a
    /// stat), or what a stop or a signal does to its command while a disk point is held (`stop <run>`,
    /// `signal <run>`).
    Probe { what: String, took_ms: Option<u64> },
    /// execd exited with no fault asking it to.
    ExecdDied,
    /// What is there now and was not before the run.
    Leftovers(Vec<Leftover>),
    /// A file as a plain read of the disk gives it.
    File { path: String, value: Option<String> },
    /// Operation `id` sent `path`, and it names `file` on the disk.
    Resolved { id: u32, path: String, file: String },
    /// What `file` is, apart from its bytes.
    Meta { file: String, meta: Meta },
    /// What the command of `run` read from its standard input, in order.
    Received { run: String, data: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Meta {
    pub owner: u32,
    pub group: u32,
    pub mode: u32,
    pub kind: FileKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    File,
    Directory,
    Fifo,
    Socket,
    Device,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Leftover {
    /// `contained: false`: it left a command that execd documents it cannot contain (a streamed
    /// command, or a job on a host with no cgroup).
    Process {
        pid: u32,
        contained: bool,
    },
    Cgroup(String),
    Descriptor(String),
    Thread(String),
    File(String),
    InFlight(u64),
}

impl History {
    pub fn new(probe_bound_ms: u64, events: Vec<Event>) -> Self {
        Self {
            version: VERSION,
            probe_bound_ms,
            ledger_durable: true,
            events,
        }
    }

    pub fn from_json(json: &str) -> Result<Self, LoadError> {
        crate::load(json)
    }

    pub fn to_json(&self) -> Result<String, LoadError> {
        Ok(serde_json::to_string_pretty(self)?)
    }
}
