#![doc = include_str!("../README.md")]
// `.unwrap()` *is* the assertion in a unit test.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod bulk;
pub mod error;
pub mod exec;
pub mod exec_endpoint;
pub mod fs;
pub mod job;
pub mod procgroup;
mod sandbox;
#[cfg(test)]
mod testing;
mod tls;
mod token;

pub use bulk::{BulkError, SkippedLink, Sources, Transfer};
pub use error::{ErrorKind, SandboxError};
pub use exec::{CommandRunner as Exec, ExecOutput, ExecResult};
pub use exec_endpoint::HttpExecRunner as HttpExec;
pub use fs::FsBackend;
pub use fs::shell::ShellFs as Files;
pub use job::{Chunk, Collected, Job, PtyJob, signal_name};
pub use sandbox::{Command, Jobs, OnTerminal, Plain, Sandbox, StartJob};
pub use token::TokenSource;
