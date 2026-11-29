//! A child born into a cgroup: the child, between `fork` and `exec`, writes `0` (itself) to the
//! cgroup's `cgroup.procs`, so every process it ever starts is a member and none escapes in the
//! window a parent-side move would leave. This is what `clone3`'s `CLONE_INTO_CGROUP` gives, which
//! `std::process` cannot ask for; `pre_exec` is the way `std` offers, and it is `unsafe`.
//!
//! The closure runs in the forked child, where only async-signal-safe calls are allowed: it makes
//! one `write(2)` on a descriptor the parent opened before the fork (no allocation, no lock, no
//! path lookup). If the write fails the spawn fails with that error, so a job is never started
//! half-fenced.

#![allow(unsafe_code)]

use std::fs::File;
use std::io::Write as _;
use std::os::unix::process::CommandExt as _;
use std::process::Command;

/// Make `cmd`'s child enter the cgroup whose open `cgroup.procs` is `procs` before it execs.
pub fn enter_on_spawn(cmd: &mut Command, procs: File) {
    // SAFETY: the closure makes one `write` on an open descriptor and returns; it allocates
    // nothing and takes no lock, as `pre_exec` requires of code run between fork and exec.
    unsafe {
        cmd.pre_exec(move || (&procs).write_all(b"0"));
    }
}
