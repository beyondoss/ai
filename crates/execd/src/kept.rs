//! A job the output keeper starts, so that the job's parent outlives execd and its status is never
//! lost to a restart: what execd sends to start one, how the keeper starts it, and the status the
//! keeper leaves in the job's spool.
//!
//! Only with a ledger: without one no job outlives its execd, and execd starts it itself.

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Read as _, Seek as _, Write as _};
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};
use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};
use std::os::unix::process::CommandExt as _;
use std::path::PathBuf;
use std::process::{Command, Stdio};

use rustix::fs::{Mode, OFlags};

use crate::fault::{self, At, Who};
use crate::term::STATUS;

/// The longest spec the keeper reads: more than any `execve` takes.
const SPEC_MAX: u64 = 32 << 20;

/// Everything about a command that execd decided: the program, its arguments, its whole environment,
/// its directory and whether its OOM score goes back to 0.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Spec {
    pub program: OsString,
    pub args: Vec<OsString>,
    pub env: Vec<(OsString, OsString)>,
    pub cwd: PathBuf,
    pub reset_oom: bool,
    /// The owner of the job's pipes: `/dev/stderr` is opened through `/proc`, with their owner and
    /// mode.
    pub run_as: Option<(u32, u32)>,
    /// Start it before this, on [`now`]'s clock, or not at all: past it execd has stopped waiting.
    pub by: u64,
}

/// Nanoseconds on the monotonic clock, which execd and its keepers share.
pub(crate) fn now() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
    t.tv_sec.unsigned_abs() * 1_000_000_000 + t.tv_nsec.unsigned_abs()
}

impl Spec {
    /// What `cmd` would start if this process spawned it now.
    pub fn of(cmd: &Command, reset_oom: bool, run_as: Option<(u32, u32)>) -> io::Result<Self> {
        let mut env: BTreeMap<OsString, OsString> = std::env::vars_os().collect();
        for (k, v) in cmd.get_envs() {
            match v {
                Some(v) => env.insert(k.to_owned(), v.to_owned()),
                None => env.remove(k),
            };
        }
        // The keeper's directory is `/`: a relative one is relative to execd's.
        let here = std::env::current_dir()?;
        let cwd = cmd
            .get_current_dir()
            .map_or_else(|| here.clone(), |d| here.join(d));
        Ok(Self {
            program: cmd.get_program().to_owned(),
            args: cmd.get_args().map(OsStr::to_owned).collect(),
            env: env.into_iter().collect(),
            cwd,
            reset_oom,
            run_as,
            by: u64::MAX,
        })
    }

    /// An anonymous file holding the spec: an `execve`'s worth of arguments does not fit a datagram.
    pub fn to_file(&self) -> io::Result<OwnedFd> {
        let mut out = vec![u8::from(self.reset_oom)];
        let mut put = |b: &[u8]| {
            out.extend_from_slice(&(b.len() as u64).to_le_bytes());
            out.extend_from_slice(b);
        };
        let owner = self
            .run_as
            .map(|(u, g)| [u.to_le_bytes(), g.to_le_bytes()].concat());
        put(&owner.unwrap_or_default());
        put(&self.by.to_le_bytes());
        put(self.program.as_bytes());
        put(self.cwd.as_os_str().as_bytes());
        put(&(self.args.len() as u64).to_le_bytes());
        for a in &self.args {
            put(a.as_bytes());
        }
        for (k, v) in &self.env {
            put(k.as_bytes());
            put(v.as_bytes());
        }
        let fd = rustix::fs::memfd_create("execd-spawn", rustix::fs::MemfdFlags::CLOEXEC)?;
        let mut f = File::from(fd);
        f.write_all(&out)?;
        Ok(f.into())
    }

    pub fn from_file(fd: OwnedFd) -> io::Result<Self> {
        let mut f = File::from(fd);
        f.rewind()?;
        let mut all = Vec::new();
        f.take(SPEC_MAX).read_to_end(&mut all)?;
        let bad = || io::Error::from(io::ErrorKind::InvalidData);
        let (&reset_oom, mut rest) = all.split_first().ok_or_else(bad)?;
        let mut next = || -> Option<Vec<u8>> {
            let (n, tail) = rest.split_first_chunk::<8>()?;
            let (b, tail) = tail.split_at_checked(usize::try_from(u64::from_le_bytes(*n)).ok()?)?;
            rest = tail;
            Some(b.to_vec())
        };
        let owner = next().ok_or_else(bad)?;
        let run_as = owner.split_first_chunk::<4>().and_then(|(u, g)| {
            Some((
                u32::from_le_bytes(*u),
                u32::from_le_bytes(g.try_into().ok()?),
            ))
        });
        let by = next().and_then(|b| b.try_into().ok()).ok_or_else(bad)?;
        let program = OsString::from_vec(next().ok_or_else(bad)?);
        let cwd = PathBuf::from(OsString::from_vec(next().ok_or_else(bad)?));
        let n = next().and_then(|b| b.try_into().ok()).ok_or_else(bad)?;
        let mut args = Vec::new();
        for _ in 0..u64::from_le_bytes(n) {
            args.push(OsString::from_vec(next().ok_or_else(bad)?));
        }
        let mut env = Vec::new();
        while let Some(k) = next() {
            let v = next().ok_or_else(bad)?;
            env.push((OsString::from_vec(k), OsString::from_vec(v)));
        }
        Ok(Self {
            program,
            args,
            env,
            cwd,
            reset_oom: reset_oom != 0,
            run_as,
            by: u64::from_le_bytes(by),
        })
    }

    /// Start it as the leader of a new process group, on `stdio`, in the cgroup whose `cgroup.procs`
    /// is `procs`, with the soft open file limit `nofile` where that is not this process's. Its pid; the
    /// caller reaps it.
    pub fn spawn(
        self,
        stdio: [OwnedFd; 3],
        procs: Option<OwnedFd>,
        nofile: Option<u64>,
    ) -> io::Result<u32> {
        let [stdin, stdout, stderr] = stdio;
        let mut cmd = Command::new(&self.program);
        cmd.args(&self.args)
            .current_dir(&self.cwd)
            .stdin(Stdio::from(stdin))
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr))
            .process_group(0);
        set_env(&mut cmd, &self.env);
        if procs.is_some() || self.reset_oom || nofile.is_some() {
            execd_cgroup::enter_on_spawn(&mut cmd, procs.map(File::from), self.reset_oom, nofile);
        }
        cmd.spawn().map(|c| c.id())
    }
}

/// Give `cmd` the environment `env` and nothing of this process's. `PATH` is not touched when it is
/// this process's already (the keeper is started with execd's): std then spawns as execd itself would,
/// with `posix_spawn`, where naming `PATH` costs a `fork`.
fn set_env(cmd: &mut Command, env: &[(OsString, OsString)]) {
    let path = OsStr::new("PATH");
    for (k, _) in std::env::vars_os() {
        if !env.iter().any(|(theirs, _)| *theirs == k) {
            cmd.env_remove(k);
        }
    }
    let ours = std::env::var_os(path);
    for (k, v) in env {
        if !(k == path && ours.as_ref() == Some(v)) {
            cmd.env(k, v);
        }
    }
}

/// Leave the shell's status in the spool open at `dir`, aside and renamed ([`crate::term::read_status`]).
pub(crate) fn leave_status(dir: BorrowedFd<'_>, code: i32, signal: Option<i32>) -> io::Result<()> {
    let tmp = "status.tmp";
    let body = format!("{code} {}\n", signal.unwrap_or(0));
    fault::io(At::TermStatus, Who::Execd, || {
        let fd = rustix::fs::openat(
            dir,
            tmp,
            OFlags::WRONLY | OFlags::CREATE | OFlags::TRUNC | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        )?;
        File::from(fd).write_all(body.as_bytes())?;
        rustix::fs::renameat(dir.as_fd(), tmp, dir.as_fd(), STATUS)?;
        Ok(())
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_spec_reads_back_as_it_was_written() {
        let spec = Spec {
            program: "sh".into(),
            args: vec![
                "-c".into(),
                String::new().into(),
                OsString::from_vec(vec![0xff, b'\n']),
            ],
            env: vec![("A".into(), "1=2".into()), ("EMPTY".into(), "".into())],
            cwd: "/tmp".into(),
            reset_oom: true,
            run_as: Some((1000, 7)),
            by: 7,
        };
        assert_eq!(Spec::from_file(spec.to_file().unwrap()).unwrap(), spec);
    }
}
