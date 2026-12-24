//! A child born into a cgroup: it writes `0` (itself) to the cgroup's `cgroup.procs` before it
//! execs, so every process it ever starts is a member and none escapes in the window a parent-side
//! move would leave. This is what `clone3`'s `CLONE_INTO_CGROUP` gives, which `std::process` cannot
//! ask for.
//!
//! Two ways in, both one `write(2)` on a descriptor the parent opened before the clone (no
//! allocation, no lock, no path lookup), and both fail the spawn if the write fails, so nothing is
//! ever started half-fenced:
//!
//! - [`enter_on_spawn`], a `pre_exec` closure on a `Command` (a job's child).
//! - [`spawn_joined`], a one-shot's. `pre_exec` makes `std` `fork`, a copy of execd's page tables
//!   (0.13 ms in a kernel trace) where it would otherwise `posix_spawn`. So this is what
//!   `posix_spawn` itself does, with the write as the child's first step: the libc's `clone` with
//!   `CLONE_VM | CLONE_VFORK`, a child that shares execd's memory, runs on a stack of its own and
//!   holds its parent until it execs or exits.
//!
//! # Why the libc's `clone` may be used this way
//!
//! - musl 1.2.3 (`src/linux/clone.c`) passes flags, stack and function straight to `__clone`, whose
//!   child calls the function on the new stack (`src/thread/{x86_64,aarch64}/clone.s`). 1.2.5 adds
//!   "if (flags & CLONE_VM) ... the caller is content with an extremely restrictive execution
//!   context like the one vfork() would provide" and refuses only `CLONE_THREAD`, `CLONE_SETTLS` and
//!   `CLONE_CHILD_CLEARTID`. Its `posix_spawn` is this call (`CLONE_VM|CLONE_VFORK|SIGCHLD`).
//! - glibc (`sysdeps/unix/sysv/linux/{x86_64,aarch64}/clone.S`) exports `clone` as that same
//!   assembly; its `posix_spawn` (`spawni.c`) clones with `CLONE_VM | CLONE_VFORK`.
//!
//! The "extremely restrictive context" is kept: the child makes system calls on what the parent
//! prepared, allocates nothing, takes no lock, and writes no memory but its stack and one `errno`
//! word. Signals are what `posix_spawn` does about them: all are blocked across the clone (the
//! mask is set by the kernel's own call, so it covers the libc's internal ones), the child, which
//! has its own copy of the handler table (no `CLONE_SIGHAND`), takes every handled signal back to
//! the default, and only then is the mask lifted. So no handler of execd's ever runs in the child,
//! on execd's memory.

#![allow(unsafe_code)]

use std::cell::Cell;
use std::collections::HashMap;
use std::ffi::{CString, OsStr, OsString};
use std::fs::File;
use std::io::{self, Write as _};
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};
use std::os::unix::process::CommandExt as _;
use std::process::{ChildStderr, ChildStdin, ChildStdout, Command};
use std::sync::atomic::{AtomicI32, Ordering};

/// Make `cmd`'s child enter the cgroup whose open `cgroup.procs` is `procs` (if any) before it
/// execs and, with `reset_oom`, put its `oom_score_adj` back to 0: a protected parent's children
/// must not inherit its protection from the OOM killer. `nofile` is the soft open file limit it gets, where
/// the parent raised its own for itself. Any step failing fails the spawn.
pub fn enter_on_spawn(
    cmd: &mut Command,
    procs: Option<File>,
    reset_oom: bool,
    nofile: Option<u64>,
) {
    // SAFETY: the closure makes `write`, `open`, `close`, `getrlimit` and `setrlimit` system calls and returns;
    // it allocates nothing and takes no lock, as `pre_exec` requires of code run between fork and exec.
    unsafe {
        cmd.pre_exec(move || {
            if let Some(mut p) = procs.as_ref() {
                p.write_all(b"0")?;
            }
            if reset_oom {
                reset_oom_score()?;
            }
            if let Some(soft) = nofile {
                set_soft_nofile(soft)?;
            }
            Ok(())
        });
    }
}

/// This process's soft open file limit to `soft`; the hard one is left.
///
/// # Safety
/// Async-signal-safe.
unsafe fn set_soft_nofile(soft: u64) -> io::Result<()> {
    // SAFETY: both calls are given a `rlimit` of this frame's own.
    unsafe {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        cvt(libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit))?;
        limit.rlim_cur = soft as libc::rlim_t;
        cvt(libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit))?;
    }
    Ok(())
}

/// Where [`sigchld_pipe`]'s handler writes.
static SIGCHLD_PIPE: AtomicI32 = AtomicI32::new(-1);

extern "C" fn on_sigchld(_: libc::c_int) {
    // SAFETY: `write` is async-signal-safe, the byte is a static, and `errno` is put back. A full
    // pipe already says what one more byte would.
    unsafe {
        let errno = *libc::__errno_location();
        libc::write(
            SIGCHLD_PIPE.load(Ordering::Relaxed),
            b"c".as_ptr().cast(),
            1,
        );
        *libc::__errno_location() = errno;
    }
}

/// A descriptor that is readable after a child of this process has exited: a `SIGCHLD` handler
/// writing to a pipe, so a single-threaded loop can wait for children beside its descriptors. A
/// handler, not a blocked signal: `exec` resets it, so a child inherits nothing and its spawn needs
/// no `pre_exec` for it. Once per process.
pub fn sigchld_pipe() -> io::Result<OwnedFd> {
    let mut fds = [0; 2];
    // SAFETY: `pipe2` fills the two descriptors it is given room for.
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: both are open and owned by no one else. The write end lives as long as the process,
    // for the handler.
    let read = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    SIGCHLD_PIPE.store(fds[1], Ordering::Relaxed);
    // SAFETY: a zeroed `sigaction` is a valid one; the handler is async-signal-safe.
    let set = unsafe {
        let mut action = std::mem::zeroed::<libc::sigaction>();
        action.sa_sigaction = on_sigchld as extern "C" fn(libc::c_int) as usize;
        action.sa_flags = libc::SA_RESTART | libc::SA_NOCLDSTOP;
        libc::sigemptyset(&mut action.sa_mask);
        libc::sigaction(libc::SIGCHLD, &action, std::ptr::null_mut())
    };
    if set != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(read)
}

/// This process's `oom_score_adj` back to 0, by system calls alone. Allowed without privilege: it
/// only raises the score. With privilege it also raises the floor a later write may lower it to.
///
/// Safe in a `CLONE_VFORK` child: the kernel spreads a write to the other processes sharing the
/// memory only for a `CLONE_VM` clone without `CLONE_VFORK` (`copy_oom_score_adj`), so the parent
/// keeps its own (a test reads it).
///
/// # Safety
/// Async-signal-safe.
unsafe fn reset_oom_score() -> io::Result<()> {
    // SAFETY: a constant NUL-terminated path and a one byte buffer.
    unsafe {
        let fd = libc::open(
            c"/proc/self/oom_score_adj".as_ptr(),
            libc::O_WRONLY | libc::O_CLOEXEC,
        );
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let n = libc::write(fd, c"0".as_ptr().cast(), 1);
        let e = io::Error::last_os_error();
        libc::close(fd);
        if n != 1 {
            return Err(e);
        }
    }
    Ok(())
}

/// A child made by [`spawn_joined`], with the parent's ends of its pipes.
pub struct Spawned {
    pub pid: u32,
    pub stdin: Option<ChildStdin>,
    pub stdout: ChildStdout,
    pub stderr: ChildStderr,
}

/// How much stack the child has, above its guard page: a few libc calls, nothing recursive.
const CHILD_STACK: usize = 32 * 1024;

/// The child's stack: a mapping whose lowest page is `PROT_NONE`, so running off the end of it is a
/// fault in the child, not a write into execd's memory. Kept by the thread that spawns (one spawn
/// at a time per thread: the clone holds it).
struct Stack {
    base: *mut libc::c_void,
    len: usize,
}

impl Stack {
    fn new() -> io::Result<Self> {
        // SAFETY: a query with a constant argument.
        let page = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) })
            .map_err(|_| io::Error::last_os_error())?;
        let len = page + CHILD_STACK.next_multiple_of(page);
        // SAFETY: a fresh anonymous mapping, at an address the kernel picks.
        let base = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_STACK,
                -1,
                0,
            )
        };
        if base == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let stack = Self { base, len };
        // SAFETY: the first page of the mapping just made.
        cvt(unsafe { libc::mprotect(base, page, libc::PROT_NONE) })?;
        Ok(stack)
    }

    /// One past the highest byte: where a downward stack starts (page aligned).
    fn top(&self) -> *mut libc::c_void {
        // SAFETY: the end of the mapping.
        unsafe { self.base.byte_add(self.len) }
    }
}

impl Drop for Stack {
    fn drop(&mut self) {
        // SAFETY: the mapping this owns, which no child runs on any more (the clone that used it
        // has returned).
        unsafe { libc::munmap(self.base, self.len) };
    }
}

thread_local! {
    static STACK: Cell<Option<Stack>> = const { Cell::new(None) };
}

fn cvt(r: libc::c_int) -> io::Result<libc::c_int> {
    if r < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(r)
    }
}

fn cstring(s: &[u8]) -> io::Result<CString> {
    CString::new(s).map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))
}

/// A pipe whose ends are both at descriptor 3 or above, so no `dup2` in the child lands on one.
fn pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as libc::c_int; 2];
    // SAFETY: `fds` is two ints, as `pipe2` writes.
    cvt(unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) })?;
    // SAFETY: `pipe2` returned two fresh descriptors that nothing else owns.
    let ends = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    Ok((above_stdio(ends.0)?, above_stdio(ends.1)?))
}

fn above_stdio(fd: OwnedFd) -> io::Result<OwnedFd> {
    if fd.as_raw_fd() > 2 {
        return Ok(fd);
    }
    // SAFETY: `F_DUPFD_CLOEXEC` on an open descriptor; the result is a fresh one.
    let n = cvt(unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 3) })?;
    // SAFETY: `fcntl` returned a fresh descriptor that nothing else owns.
    Ok(unsafe { OwnedFd::from_raw_fd(n) })
}

/// The kernel's `struct sigaction` on x86-64 and arm64: handler, flags, restorer, mask. Asked of
/// the kernel directly, so no libc lock is taken and the libc's internal signals are not refused.
type KernelSigaction = [usize; 4];

/// The bytes of the kernel's signal set.
const SIGSET: usize = 8;

/// Set the calling thread's signal mask by the system call (every signal, the libc's own
/// included), returning the old one.
///
/// # Safety
/// Async-signal-safe; changes only the calling thread's mask.
unsafe fn set_mask(mask: u64) -> u64 {
    let mut old = 0u64;
    // SAFETY: both pointers are to eight live bytes, as `SIGSET` says.
    unsafe {
        libc::syscall(
            libc::SYS_rt_sigprocmask,
            libc::SIG_SETMASK,
            &raw const mask,
            &raw mut old,
            SIGSET,
        );
    }
    old
}

/// Every signal execd handles goes back to the default in this process (the child, whose handler
/// table is its own); ignored ones stay ignored, but for `SIGPIPE`, which the runtime ignores and
/// `std` gives a command the default of. So a command's signals are those `std`'s `posix_spawn`
/// leaves it (a test compares them).
///
/// # Safety
/// Async-signal-safe; only for a child with its own handler table.
unsafe fn default_handlers(rtmin: libc::c_int) {
    for sig in 1..=64 {
        if sig == libc::SIGKILL || sig == libc::SIGSTOP {
            continue;
        }
        let mut old: KernelSigaction = [0; 4];
        // SAFETY: `old` is the kernel's struct; the set size is the kernel's.
        let r = unsafe {
            libc::syscall(
                libc::SYS_rt_sigaction,
                sig,
                std::ptr::null::<KernelSigaction>(),
                &raw mut old,
                SIGSET,
            )
        };
        let handler = old[0];
        let handled = r == 0 && handler != libc::SIG_DFL && handler != libc::SIG_IGN;
        if handled || sig == libc::SIGPIPE {
            // musl's `posix_spawn` ignores its own (32 to 34); glibc's resets them with the rest.
            let internal = cfg!(target_env = "musl") && sig >= 32 && sig < rtmin;
            let new: KernelSigaction = [
                if internal {
                    libc::SIG_IGN
                } else {
                    libc::SIG_DFL
                },
                0,
                0,
                0,
            ];
            // SAFETY: as above; no handler is named, so no restorer is needed.
            unsafe {
                libc::syscall(
                    libc::SYS_rt_sigaction,
                    sig,
                    &raw const new,
                    std::ptr::null_mut::<KernelSigaction>(),
                    SIGSET,
                );
            }
        }
    }
}

/// What the child does, all of it prepared by the parent: the child allocates nothing.
struct Plan {
    /// The cgroup's `cgroup.procs`, open.
    procs: RawFd,
    /// Put the child's `oom_score_adj` back to 0 (see [`enter_on_spawn`]).
    reset_oom: bool,
    stdin: RawFd,
    stdout: RawFd,
    stderr: RawFd,
    /// The child's `errno` if it did not exec (0 until then): memory it shares with the parent,
    /// which reads it once the clone returns, that is, once the child has exec'd or exited.
    err: AtomicI32,
    cwd: Option<CString>,
    /// Each place the program may be (`execvp`'s search, done once), in order.
    paths: Vec<CString>,
    argv: Vec<*const libc::c_char>,
    envp: Vec<*const libc::c_char>,
    rtmin: libc::c_int,
}

fn errno() -> i32 {
    io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(libc::EIO)
}

/// The child's end when it cannot exec: its `errno` where the parent reads it, and out.
///
/// # Safety
/// Only in the child.
unsafe fn fail(plan: &Plan, code: i32) -> ! {
    plan.err.store(code, Ordering::Relaxed);
    // SAFETY: ends this process only, running nothing.
    unsafe { libc::_exit(127) }
}

/// The child after the clone: the cgroup first, then signals, stdio, group, directory, `execve`.
/// It never returns; a failure leaves its `errno` in `plan.err` and exits.
///
/// It runs on its own stack, in the parent's memory, with the parent held: only system calls,
/// nothing that allocates, and it writes nothing but `plan.err` and what the kernel keeps per
/// process.
extern "C" fn child(plan: *mut libc::c_void) -> libc::c_int {
    // SAFETY: `plan` is the parent's `Plan`, alive and unchanged until this child execs or exits
    // (the parent is held until then); the descriptors and pointers in it are open and valid.
    unsafe {
        let plan = &*plan.cast::<Plan>();
        // Into the cgroup before anything else: what follows, and all it starts, is in it.
        if libc::syscall(libc::SYS_write, plan.procs, c"0".as_ptr(), 1usize) != 1 {
            fail(plan, errno());
        }
        if plan.reset_oom && reset_oom_score().is_err() {
            fail(plan, errno());
        }
        #[cfg(test)]
        tests::in_child();
        // Before the mask is lifted: a handler must never run here, on execd's memory.
        default_handlers(plan.rtmin);
        if libc::dup2(plan.stdin, 0) < 0
            || libc::dup2(plan.stdout, 1) < 0
            || libc::dup2(plan.stderr, 2) < 0
            || libc::setpgid(0, 0) < 0
            || plan
                .cwd
                .as_ref()
                .is_some_and(|d| libc::chdir(d.as_ptr()) < 0)
        {
            fail(plan, errno());
        }
        // A command starts with no signal blocked, as `std` starts one.
        set_mask(0);
        // `execvp`: a missing or not-a-directory path component moves on; a permission refusal is
        // remembered and reported if nothing else is found.
        let mut denied = false;
        for p in &plan.paths {
            libc::execve(p.as_ptr(), plan.argv.as_ptr(), plan.envp.as_ptr());
            match errno() {
                libc::ENOENT | libc::ENOTDIR | libc::ESTALE | libc::ENODEV | libc::ETIMEDOUT => {}
                libc::EACCES => denied = true,
                e => fail(plan, e),
            }
        }
        fail(plan, if denied { libc::EACCES } else { libc::ENOENT })
    }
}

/// Start `cmd`'s program as a one-shot command's child, in the cgroup whose open `cgroup.procs` is
/// `procs` before it runs anything (and, with `reset_oom`, its `oom_score_adj` back to 0):
/// standard input is `/dev/null` or a pipe (`stdin_piped`),
/// standard output and error are pipes, the child leads a process group of its own, and the
/// environment is the parent's with `cmd`'s changes. Everything else of `cmd` that `Command` could
/// hold (`uid`, `pre_exec`, `env_clear`, `arg0`) is not honoured: a one-shot's command is built
/// without them.
///
/// Like `Command::spawn` it returns once the child has exec'd, or with why it did not.
pub fn spawn_joined(
    cmd: &Command,
    procs: &File,
    reset_oom: bool,
    stdin_piped: bool,
) -> io::Result<Spawned> {
    let program = cmd.get_program();
    let mut env: HashMap<OsString, OsString> = std::env::vars_os().collect();
    for (k, v) in cmd.get_envs() {
        match v {
            Some(v) => env.insert(k.to_os_string(), v.to_os_string()),
            None => env.remove(k),
        };
    }
    let paths = search(
        program,
        env.get(OsStr::new("PATH")).map(OsString::as_os_str),
    )?;
    let mut argv = vec![cstring(program.as_bytes())?];
    for a in cmd.get_args() {
        argv.push(cstring(a.as_bytes())?);
    }
    let mut envv = Vec::with_capacity(env.len());
    for (k, v) in env {
        let mut kv = k.into_vec();
        kv.push(b'=');
        kv.extend(v.into_vec());
        envv.push(cstring(&kv)?);
    }
    let cwd = cmd
        .get_current_dir()
        .map(|d| cstring(d.as_os_str().as_bytes()))
        .transpose()?;
    let (in_r, in_w) = if stdin_piped {
        let (r, w) = pipe()?;
        (r, Some(w))
    } else {
        (above_stdio(File::open("/dev/null")?.into())?, None)
    };
    let (out_r, out_w) = pipe()?;
    let (err_r, err_w) = pipe()?;
    let plan = Plan {
        procs: procs.as_raw_fd(),
        reset_oom,
        stdin: in_r.as_raw_fd(),
        stdout: out_w.as_raw_fd(),
        stderr: err_w.as_raw_fd(),
        err: AtomicI32::new(0),
        cwd,
        paths,
        // `argv` and `envv` own what these point into, and outlive the clone.
        argv: argv
            .iter()
            .map(|c| c.as_ptr())
            .chain([std::ptr::null()])
            .collect(),
        envp: envv
            .iter()
            .map(|c| c.as_ptr())
            .chain([std::ptr::null()])
            .collect(),
        rtmin: libc::SIGRTMIN(),
    };

    let stack = match STACK.take() {
        Some(s) => s,
        None => Stack::new()?,
    };
    // Every signal is held across the clone, so no handler runs in the child before it resets them.
    // SAFETY: `child` runs on `stack`, which is its own, never returns, and reads `plan`; with
    // `CLONE_VFORK` the call returns only when the child has exec'd or exited, so both outlive it.
    let (pid, failure) = unsafe {
        let old = set_mask(u64::MAX);
        let pid = libc::clone(
            child,
            stack.top(),
            libc::CLONE_VM | libc::CLONE_VFORK | libc::SIGCHLD,
            (&raw const plan).cast_mut().cast(),
        );
        let failure = io::Error::last_os_error();
        set_mask(old);
        (pid, failure)
    };
    STACK.set(Some(stack));
    if pid < 0 {
        return Err(failure);
    }
    let code = plan.err.load(Ordering::Relaxed);
    if code != 0 {
        // The child did not exec: collect it (it has exited), report its error.
        loop {
            // SAFETY: `pid` is our own child, not yet collected by anyone.
            let r = unsafe { libc::waitpid(pid, std::ptr::null_mut(), 0) };
            if r >= 0 || errno() != libc::EINTR {
                break;
            }
        }
        return Err(io::Error::from_raw_os_error(code));
    }
    // The child's ends of the pipes are the child's now (and closed in it at the exec).
    drop((in_r, out_w, err_w));
    Ok(Spawned {
        pid: u32::try_from(pid).map_err(io::Error::other)?,
        stdin: in_w.map(ChildStdin::from),
        stdout: ChildStdout::from(out_r),
        stderr: ChildStderr::from(err_r),
    })
}

/// Where `program` may be, in the order `execvp` tries: itself if it holds a `/`, else `program`
/// in each directory of `PATH` (an empty entry is the current directory).
fn search(program: &OsStr, path: Option<&OsStr>) -> io::Result<Vec<CString>> {
    let p = program.as_bytes();
    if p.is_empty() {
        return Err(io::Error::from_raw_os_error(libc::ENOENT));
    }
    if p.contains(&b'/') {
        return Ok(vec![cstring(p)?]);
    }
    let path = path.map_or(&b"/usr/local/bin:/bin:/usr/bin"[..], OsStr::as_bytes);
    path.split(|&b| b == b':')
        .map(|d| {
            let mut full = if d.is_empty() {
                b".".to_vec()
            } else {
                d.to_vec()
            };
            full.push(b'/');
            full.extend_from_slice(p);
            cstring(&full)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;
    use std::io::Read as _;
    use std::os::unix::process::ExitStatusExt as _;
    use std::sync::atomic::AtomicBool;

    thread_local! {
        /// Read by the child, which shares the spawning thread's memory and thread-local block.
        static SIGNAL_IN_CHILD: Cell<bool> = const { Cell::new(false) };
    }

    /// In the child, between the clone and the exec: a signal lands.
    pub(super) fn in_child() {
        if SIGNAL_IN_CHILD.get() {
            // SAFETY: system calls only; the signal is sent to the child itself.
            unsafe {
                let me = libc::syscall(libc::SYS_getpid);
                let thread = libc::syscall(libc::SYS_gettid);
                libc::syscall(libc::SYS_tgkill, me, thread, libc::SIGUSR1);
            }
        }
    }

    static RAN: AtomicBool = AtomicBool::new(false);

    extern "C" fn handler(_: libc::c_int) {
        RAN.store(true, Ordering::SeqCst);
    }

    /// Anything writable stands for `cgroup.procs`: the write is what is made.
    fn procs(path: &str) -> File {
        File::options().write(true).open(path).unwrap()
    }

    fn wait(pid: u32) -> std::process::ExitStatus {
        let mut status = 0;
        // SAFETY: our own child.
        let r = unsafe { libc::waitpid(i32::try_from(pid).unwrap(), &raw mut status, 0) };
        assert!(r > 0);
        std::process::ExitStatus::from_raw(status)
    }

    fn output(cmd: &Command) -> String {
        let mut c = spawn_joined(cmd, &procs("/dev/null"), false, false).unwrap();
        let mut out = String::new();
        c.stdout.read_to_string(&mut out).unwrap();
        assert!(wait(c.pid).success(), "{out}");
        out
    }

    /// A handler execd has installed never runs in the child, which shares execd's memory: a signal
    /// that lands between the clone and the exec takes its default action instead. Red without
    /// `default_handlers`.
    #[test]
    fn a_signal_before_exec_runs_no_handler_of_the_parents() {
        // SAFETY: a handler that only stores to an atomic.
        unsafe { libc::signal(libc::SIGUSR1, handler as *const () as libc::sighandler_t) };
        SIGNAL_IN_CHILD.set(true);
        let c = spawn_joined(&Command::new("true"), &procs("/dev/null"), false, false);
        SIGNAL_IN_CHILD.set(false);
        let status = wait(c.unwrap().pid);
        assert!(!RAN.load(Ordering::SeqCst), "the handler ran in the child");
        assert_eq!(status.signal(), Some(libc::SIGUSR1), "{status:?}");
    }

    /// A command's signals are what `std` gives one: the same ignored (but `SIGPIPE`), none
    /// blocked, none caught.
    #[test]
    fn a_commands_signals_are_those_std_gives() {
        // SAFETY: ignoring a signal nothing here sends.
        unsafe { libc::signal(libc::SIGUSR2, libc::SIG_IGN) };
        let mut cmd = Command::new("grep");
        cmd.args(["^Sig[BIC]", "/proc/self/status"]);
        let std = String::from_utf8(cmd.output().unwrap().stdout).unwrap();
        let ours = output(&cmd);
        assert!(ours == std, "ours:\n{ours}std:\n{std}");
    }

    /// A write to `cgroup.procs` that fails fails the spawn: nothing runs outside its cgroup.
    #[test]
    fn a_failed_join_starts_nothing() {
        let e = spawn_joined(&Command::new("true"), &procs("/dev/full"), false, false)
            .err()
            .unwrap();
        assert_eq!(e.raw_os_error(), Some(libc::ENOSPC), "{e}");
    }

    #[test]
    fn a_program_that_is_not_there_is_not_found() {
        let e = spawn_joined(
            &Command::new("no-such-program-joined"),
            &procs("/dev/null"),
            false,
            false,
        )
        .err()
        .unwrap();
        assert_eq!(e.kind(), io::ErrorKind::NotFound);
    }
}
