//! How execd is started. The plain binary is the one way today; an embedder's (`sandbox-exec`) is another
//! implementation.

use std::path::PathBuf;
use std::process::{Command, Stdio};

use crate::machine::Machine;

pub trait Target: Send + Sync {
    /// The command that starts execd on `machine`, listening on a port it picks. The director adds the
    /// points socket and the simulation's marker.
    fn command(&self, machine: &Machine) -> Command;

    /// Whether its jobs are each in a cgroup, where the host has them.
    fn fences(&self) -> bool {
        true
    }
}

pub struct Plain {
    pub bin: PathBuf,
}

/// The plain binary where it can make no cgroup: its mount of them is read-only, in a namespace of its
/// own. Its jobs are their group and their mark. Needs root.
pub struct Unfenced {
    pub bin: PathBuf,
}

impl Target for Unfenced {
    fn command(&self, m: &Machine) -> Command {
        let plain = Plain {
            bin: "unshare".into(),
        }
        .command(m);
        let mut c = Command::new("unshare");
        c.args([
            "-m",
            "sh",
            "-c",
            "mount -o remount,bind,ro /sys/fs/cgroup && exec \"$0\"",
        ])
        .arg(&self.bin)
        .stdin(Stdio::null())
        .stdout(Stdio::null());
        for (name, value) in plain.get_envs() {
            match value {
                Some(value) => c.env(name, value),
                None => c.env_remove(name),
            };
        }
        c.env_remove("EXECD_CGROUP_PARENT");
        c
    }

    fn fences(&self) -> bool {
        false
    }
}

/// The running jobs' output budget in every run.
const RUNNING_BYTES: &str = "98304";

impl Target for Plain {
    fn command(&self, m: &Machine) -> Command {
        let mut c = Command::new(&self.bin);
        c.env("EXECD_LISTEN", beyond_test_support::ports::CHILD_LISTEN)
            .env("EXECD_ROOT", m.root())
            .env("EXECD_STATE_DIR", m.disk().join("state"))
            .env("EXECD_JOBS_DIR", m.disk().join("jobs"))
            // Under what a flooding command writes, so that its oldest output goes, and a second job's start
            // lowers a running one's limit.
            .env("EXECD_JOBS_RUNNING_BYTES", RUNNING_BYTES)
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
