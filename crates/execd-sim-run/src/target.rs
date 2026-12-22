//! How execd is started. The plain binary is the one way today; an embedder's (`sandbox-exec`) is another
//! implementation.

use std::path::PathBuf;
use std::process::{Command, Stdio};

use crate::machine::Machine;

pub trait Target: Send + Sync {
    /// The command that starts execd on `machine`, listening on a port it picks. The director adds the
    /// points socket and the simulation's marker.
    fn command(&self, machine: &Machine) -> Command;
}

pub struct Plain {
    pub bin: PathBuf,
}

impl Target for Plain {
    fn command(&self, m: &Machine) -> Command {
        let mut c = Command::new(&self.bin);
        c.env("EXECD_LISTEN", beyond_test_support::ports::CHILD_LISTEN)
            .env("EXECD_ROOT", m.root())
            .env("EXECD_STATE_DIR", m.disk().join("state"))
            .env("EXECD_JOBS_DIR", m.disk().join("jobs"))
            .env_remove("EXECD_BEARER")
            .env_remove("EXECD_BEARER_FILE")
            .env_remove("EXECD_TEST_FAULT")
            .stdin(Stdio::null())
            .stdout(Stdio::null());
        if let Some(parent) = m.cgroup() {
            c.env("EXECD_CGROUP_PARENT", parent);
        }
        c
    }
}
