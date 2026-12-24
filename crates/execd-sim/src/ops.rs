//! The list of execd's operations, and how execd's own names map to it.

use serde::{Deserialize, Serialize};

use crate::history::Op;

macro_rules! op_kinds {
    ($($kind:ident = $name:literal),+ $(,)?) => {
        /// One operation a plan can ask for: what a sweep and the pair coverage count by.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub enum OpKind {
            $(#[serde(rename = $name)] $kind),+
        }

        impl OpKind {
            /// Every operation, in the order a sweep takes them.
            pub const ALL: &'static [Self] = &[$(Self::$kind),+];

            pub fn name(self) -> &'static str {
                match self {
                    $(Self::$kind => $name),+
                }
            }
        }
    };
}

op_kinds!(
    Exec = "exec",
    ExecStream = "exec_stream",
    Start = "start",
    StartKeyed = "start_keyed",
    StartOverflow = "start_overflow",
    Stop = "stop",
    StopRemove = "stop_remove",
    Remove = "remove",
    Wipe = "wipe",
    Keep = "keep",
    Seen = "seen",
    List = "list",
    Get = "get",
    Input = "input",
    CloseInput = "close_input",
    Signal = "signal",
    Resize = "resize",
    Output = "output",
    Attach = "attach",
    Logs = "logs",
    Write = "write",
    Delete = "delete",
    Upload = "upload",
    Read = "read",
    Stat = "stat",
    ListDir = "list_dir",
    Search = "search",
    ReadArchive = "read_archive",
    Retire = "retire",
    Commit = "commit",
    Reopen = "reopen",
);

/// What a plan does about an operation execd names.
#[derive(Clone, Copy, Debug)]
pub enum Covers {
    By(&'static [OpKind]),
    /// Not an operation a plan sends, and why.
    Excluded(&'static str),
}
use Covers::{By, Excluded};
use OpKind as K;

/// Every `operationId` of execd's OpenAPI document.
pub const REST: &[(&str, Covers)] = &[
    ("exec", By(&[K::Exec, K::ExecStream])),
    ("startJob", By(&[K::Start, K::StartKeyed, K::StartOverflow])),
    ("listJobs", By(&[K::List])),
    ("wipeJobs", By(&[K::Wipe])),
    ("getJob", By(&[K::Get])),
    ("patchJob", By(&[K::Keep])),
    ("deleteJob", By(&[K::StopRemove])),
    ("readJobOutput", By(&[K::Output, K::Attach])),
    ("writeJobStdin", By(&[K::Input, K::CloseInput])),
    ("signalJob", By(&[K::Signal])),
    ("stopJob", By(&[K::Stop])),
    ("readLogs", By(&[K::Logs])),
    ("readLogsByBody", By(&[K::Logs])),
    (
        "readLogFields",
        Excluded("counts what `readLogs`' own reader gives; what fails under it, `readLogs` meets"),
    ),
    (
        "readLogFieldsByBody",
        Excluded("counts what `readLogs`' own reader gives; what fails under it, `readLogs` meets"),
    ),
    (
        "aggregateLogs",
        Excluded("counts what `readLogs`' own reader gives; what fails under it, `readLogs` meets"),
    ),
    ("readFile", By(&[K::Read])),
    ("writeFile", By(&[K::Write])),
    ("deleteFile", By(&[K::Delete])),
    ("statFile", By(&[K::Stat])),
    ("listFiles", By(&[K::ListDir])),
    ("searchFiles", By(&[K::Search])),
    ("readArchive", By(&[K::ReadArchive])),
    ("writeArchive", By(&[K::Upload])),
    (
        "rpc",
        Excluded("the envelope of the job ops and of exec, listed by their own names"),
    ),
    ("openapi", Excluded("a constant document")),
    ("livez", Excluded("what the director probes (P7)")),
    ("healthz", Excluded("what the director probes (P7)")),
];

/// Every `op` of the RPC's `job` object.
pub const JOB_OPS: &[(&str, Covers)] = &[
    ("start", By(&[K::Start, K::StartKeyed, K::StartOverflow])),
    ("attach", By(&[K::Attach])),
    ("read", By(&[K::Output])),
    ("write", By(&[K::Input, K::CloseInput])),
    ("logs", By(&[K::Logs])),
    ("signal", By(&[K::Signal])),
    ("resize", By(&[K::Resize])),
    ("keep", By(&[K::Keep])),
    ("seen", By(&[K::Seen])),
    ("kill", By(&[K::Stop, K::StopRemove])),
    ("wipe", By(&[K::Wipe])),
    ("remove", By(&[K::Remove])),
    ("list", By(&[K::List])),
    ("retire", By(&[K::Retire])),
    ("commit", By(&[K::Commit])),
    ("reopen", By(&[K::Reopen])),
];

impl Op {
    pub fn kind(&self) -> OpKind {
        match self {
            Self::Exec { stream: false, .. } => K::Exec,
            Self::Exec { stream: true, .. } => K::ExecStream,
            Self::Start { overflow: true, .. } => K::StartOverflow,
            Self::Start { key: None, .. } => K::Start,
            Self::Start { key: Some(_), .. } => K::StartKeyed,
            Self::Stop { remove: false, .. } => K::Stop,
            Self::Stop { remove: true, .. } => K::StopRemove,
            Self::Remove { .. } => K::Remove,
            Self::Wipe => K::Wipe,
            Self::Keep { .. } => K::Keep,
            Self::Seen { .. } => K::Seen,
            Self::List => K::List,
            Self::Get { .. } => K::Get,
            Self::Input { .. } => K::Input,
            Self::CloseInput { .. } => K::CloseInput,
            Self::Signal { .. } => K::Signal,
            Self::Resize { .. } => K::Resize,
            Self::Output { .. } => K::Output,
            Self::Attach { .. } => K::Attach,
            Self::Logs { .. } => K::Logs,
            Self::Write { .. } => K::Write,
            Self::Delete { .. } => K::Delete,
            Self::Upload { .. } => K::Upload,
            Self::Read { .. } => K::Read,
            Self::Stat { .. } => K::Stat,
            Self::ListDir { .. } => K::ListDir,
            Self::Search { .. } => K::Search,
            Self::ReadArchive { .. } => K::ReadArchive,
            Self::Retire => K::Retire,
            Self::Commit => K::Commit,
            Self::Reopen => K::Reopen,
        }
    }

    /// The run it names, if it is about one command.
    pub fn run(&self) -> Option<&str> {
        match self {
            Self::Start { run, .. }
            | Self::Exec { run, .. }
            | Self::Stop { run, .. }
            | Self::Remove { run }
            | Self::Keep { run, .. }
            | Self::Seen { run, .. }
            | Self::Get { run }
            | Self::Input { run, .. }
            | Self::CloseInput { run }
            | Self::Signal { run, .. }
            | Self::Resize { run, .. }
            | Self::Output { run, .. }
            | Self::Attach { run, .. } => Some(run),
            _ => None,
        }
    }

    /// Whether it starts the command of [`Op::run`].
    pub fn starts(&self) -> bool {
        matches!(self, Self::Start { .. } | Self::Exec { .. })
    }

    /// Whether its answer waits for the command to end.
    pub fn lasts(&self) -> bool {
        matches!(self, Self::Exec { .. } | Self::Attach { .. })
    }
}
