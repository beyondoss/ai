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
    pub events: Vec<Event>,
}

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
    },
    Stop {
        run: String,
        remove: bool,
    },
    Remove {
        run: String,
    },
    /// Ask to be called back when the job ends.
    Keep {
        run: String,
        notify: bool,
    },
    List,
    /// The job's output from offset `from`.
    Output {
        run: String,
        from: u64,
    },
    Write {
        path: String,
        value: String,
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
}

/// What execd said. `Ok`, `Started` and `Stopped` say the run named was acted on: a request that
/// matched nothing (an unknown id or mark) is an [`Answer::Error`] that changed nothing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Answer {
    Ok,
    /// A start: the run of the job it names (the first one's, on a replay).
    Started {
        run: String,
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
    /// Refused or failed, saying which paths it changed all the same, and which it still will (an
    /// archive on a full disk is finished at the next start, and its `507` says so). An error that
    /// says nothing claims both are empty.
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
    /// Stopped and continued, as a sleeping machine.
    PauseExecd {
        ms: u64,
    },
    PowerLoss,
    StepClock {
        secs: i64,
    },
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
    /// execd dies there.
    Die,
    /// The operation's client goes away.
    Leave,
}

/// What was seen without asking execd.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Witness {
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
    /// The command finished by itself with `code`: its record of its output is whole.
    Exited { run: String, code: i32 },
    /// The processes of `run` that are alive (`/proc`, cgroups).
    Processes { run: String, alive: Vec<u32> },
    /// The callback for `run`'s end arrived.
    Called { run: String },
    /// A request that waits on nothing (`/livez`, a stat) and how long it took; `None`: no answer.
    Probe { what: String, took_ms: Option<u64> },
    /// execd exited with no fault asking it to.
    ExecdDied,
    /// What is there now and was not before the run.
    Leftovers(Vec<Leftover>),
    /// A file as it is on disk.
    File { path: String, value: Option<String> },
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
