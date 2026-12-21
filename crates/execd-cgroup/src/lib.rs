//! A child born into a cgroup: the child, between `fork` and `exec`, writes `0` (itself) to the
//! cgroup's `cgroup.procs`, so every process it ever starts is a member and none escapes in the
//! window a parent-side move would leave. This is what `clone3`'s `CLONE_INTO_CGROUP` gives, which
//! `std::process` cannot ask for; `pre_exec` is the way `std` offers, and it is `unsafe`.
//!
//! The closure runs in the forked child, where only async-signal-safe calls are allowed: it makes
//! one `write(2)` on a descriptor the parent opened before the fork (no allocation, no lock, no
//! path lookup). If the write fails the spawn fails with that error, so a job is never started
//! half-fenced.
//!
//! That write is the slow part of a fenced one-shot (it takes the kernel's cgroup threadgroup lock
//! for writing, measured at 0.14 ms on a kernel-7.0 box), so a one-shot is born with
//! [`spawn_into`] instead: `clone3` with `CLONE_INTO_CGROUP`, which places the child in the cgroup
//! as it is created, with no write and no window. `std::process` cannot ask for that, so the child
//! side of the spawn (descriptors, process group, working directory, signals, `execve` over the
//! `PATH`) is done here for the one shape a one-shot has.
//!
//! The write was the smaller part of the cost. `pre_exec` makes `std` `fork` (a copy of execd's page
//! tables, 0.13 ms in a measured run) where it would otherwise `posix_spawn` (a `CLONE_VM |
//! CLONE_VFORK` clone that copies nothing). So [`spawn_into`] is that clone too: the child shares
//! execd's memory and runs on a stack of its own until it execs, exactly what `posix_spawn` does,
//! with `CLONE_INTO_CGROUP` added. That needs the clone made in assembly, so the child's first
//! instruction is already on its own stack; it is done for x86-64, and elsewhere [`spawn_into`]
//! says `Refused` and the caller falls back to [`enter_on_spawn`].

#![allow(unsafe_code)]
// Off x86-64 `spawn_into` refuses at once, and what it would use is not used.
#![cfg_attr(not(target_arch = "x86_64"), allow(dead_code, unused_imports))]

use std::collections::HashMap;
use std::ffi::{CString, OsStr, OsString};
use std::fs::File;
use std::io::{self, Write as _};
use std::os::fd::{AsRawFd as _, BorrowedFd, FromRawFd as _, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};
use std::os::unix::process::CommandExt as _;
use std::process::{ChildStderr, ChildStdin, ChildStdout, Command};
use std::sync::atomic::{AtomicI32, Ordering};

/// Make `cmd`'s child enter the cgroup whose open `cgroup.procs` is `procs` before it execs.
pub fn enter_on_spawn(cmd: &mut Command, procs: File) {
    // SAFETY: the closure makes one `write` on an open descriptor and returns; it allocates
    // nothing and takes no lock, as `pre_exec` requires of code run between fork and exec.
    unsafe {
        cmd.pre_exec(move || (&procs).write_all(b"0"));
    }
}

/// A child made by [`spawn_into`], with the parent's ends of its pipes.
pub struct Spawned {
    pub pid: u32,
    pub stdin: Option<ChildStdin>,
    pub stdout: ChildStdout,
    pub stderr: ChildStderr,
}

/// Why [`spawn_into`] made no child.
#[derive(Debug)]
pub enum SpawnError {
    /// The kernel (or a seccomp filter) refuses `clone3`: nothing was started, and the caller may
    /// fence the child another way ([`enter_on_spawn`]) or run it unfenced.
    Refused(io::Error),
    /// A child could not be made or could not exec (`ENOENT`, `E2BIG`, ...): what `Command::spawn`
    /// would have returned.
    Failed(io::Error),
}

/// The flags of the clone: share memory (the child copies nothing), hold the parent until the child
/// has exec'd or exited, and start in the cgroup.
const CLONE_FLAGS: u64 = 0x100 /* CLONE_VM */ | 0x4000 /* CLONE_VFORK */ | (1 << 33) /* CLONE_INTO_CGROUP */;

/// How much stack the child has: its few libc calls, nothing recursive.
const CHILD_STACK: usize = 32 * 1024;

/// `struct clone_args` at `CLONE_ARGS_SIZE_VER2`.
#[repr(C)]
#[derive(Default)]
struct CloneArgs {
    flags: u64,
    pidfd: u64,
    child_tid: u64,
    parent_tid: u64,
    exit_signal: u64,
    stack: u64,
    stack_size: u64,
    tls: u64,
    set_tid: u64,
    set_tid_size: u64,
    cgroup: u64,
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

/// What the child does, all of it prepared by the parent: the child allocates nothing.
struct Plan {
    stdin: RawFd,
    stdout: RawFd,
    stderr: RawFd,
    /// The child's `errno` if it could not exec (0 until then): memory it shares with the parent,
    /// which reads it once the clone returns, that is, once the child has exec'd or exited.
    err: AtomicI32,
    cwd: Option<CString>,
    /// Each place the program may be (`execvp`'s search, done once), in order.
    paths: Vec<CString>,
    argv: Vec<*const libc::c_char>,
    envp: Vec<*const libc::c_char>,
}

/// The child after the clone: stdio, group, directory, signals, `execve`. It never returns; a
/// failure leaves its `errno` in `plan.err` and exits.
///
/// It runs on its own stack, in the parent's memory, with the parent held: only async-signal-safe
/// calls, nothing that allocates, and it writes nothing but `plan.err` and what the kernel keeps
/// per process.
extern "C" fn child(plan: *const Plan) -> ! {
    // SAFETY: `plan` is the parent's, alive and unchanged until this child execs or exits (the
    // parent is held until then); the descriptors and pointers in it are open and valid.
    unsafe {
        let plan = &*plan;
        let mut err = 0;
        if libc::dup2(plan.stdin, 0) < 0
            || libc::dup2(plan.stdout, 1) < 0
            || libc::dup2(plan.stderr, 2) < 0
            || libc::setpgid(0, 0) < 0
            || plan
                .cwd
                .as_ref()
                .is_some_and(|d| libc::chdir(d.as_ptr()) < 0)
        {
            err = io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EIO);
        } else {
            // The runtime ignores `SIGPIPE`, which `exec` would pass on; and it blocked every
            // signal around the clone. (The child's dispositions and mask are its own.)
            libc::signal(libc::SIGPIPE, libc::SIG_DFL);
            let mut set: libc::sigset_t = std::mem::zeroed();
            libc::sigemptyset(&mut set);
            libc::sigprocmask(libc::SIG_SETMASK, &set, std::ptr::null_mut());
            // `execvp`: a missing or not-a-directory path component moves on; a permission
            // refusal is remembered and reported if nothing else is found.
            let mut denied = false;
            for p in &plan.paths {
                libc::execve(p.as_ptr(), plan.argv.as_ptr(), plan.envp.as_ptr());
                match io::Error::last_os_error()
                    .raw_os_error()
                    .unwrap_or(libc::EIO)
                {
                    libc::ENOENT
                    | libc::ENOTDIR
                    | libc::ESTALE
                    | libc::ENODEV
                    | libc::ETIMEDOUT => {}
                    libc::EACCES => denied = true,
                    e => {
                        err = e;
                        break;
                    }
                }
            }
            if err == 0 {
                err = if denied { libc::EACCES } else { libc::ENOENT };
            }
        }
        plan.err.store(err, Ordering::Relaxed);
        libc::_exit(127)
    }
}

/// `clone3(args)`, whose child runs `entry(plan)` on the stack `args` names and never returns.
/// Returns what the syscall returns in the parent: the child's pid, or `-errno`.
///
/// The child starts on a stack that is not the parent's, so the instruction after the `syscall`
/// cannot be compiled code that expects the parent's frame: the child calls `entry` straight from
/// the assembly.
///
/// # Safety
/// `args` must name a stack of its own for a child that shares memory (`CLONE_VM`), `entry` must
/// not return, and `plan` must outlive the child's use of it.
#[cfg(target_arch = "x86_64")]
unsafe fn clone3_run(
    args: &CloneArgs,
    entry: extern "C" fn(*const Plan) -> !,
    plan: *const Plan,
) -> i64 {
    let ret: i64;
    // SAFETY: the syscall's registers are declared; in the child (`rax == 0`) the stack pointer is
    // the new stack, aligned by the caller, and `entry` does not return.
    unsafe {
        std::arch::asm!(
            "syscall",
            "test rax, rax",
            "jnz 2f",
            "mov rdi, r12",
            "xor ebp, ebp",
            "call r13",
            "ud2",
            "2:",
            inlateout("rax") libc::SYS_clone3 => ret,
            in("rdi") std::ptr::from_ref(args),
            in("rsi") std::mem::size_of::<CloneArgs>(),
            in("r12") plan,
            in("r13") entry,
            lateout("rcx") _,
            lateout("r11") _,
            options(nostack),
        );
    }
    ret
}

/// Start `cmd`'s program as a one-shot command's child, born in the cgroup `cgroup` (an open
/// directory of it): standard input is `/dev/null` or a pipe (`stdin_piped`), standard output and
/// error are pipes, the child leads a process group of its own, and the environment is the parent's
/// with `cmd`'s changes. Everything else of `cmd` that `Command` could hold (`uid`, `pre_exec`,
/// `env_clear`, `arg0`) is not honoured: a one-shot's command is built without them.
///
/// Like `Command::spawn` it returns once the child has exec'd, or failed to.
pub fn spawn_into(
    cmd: &Command,
    cgroup: BorrowedFd<'_>,
    stdin_piped: bool,
) -> Result<Spawned, SpawnError> {
    #[cfg(not(target_arch = "x86_64"))]
    {
        let _ = (cmd, cgroup, stdin_piped);
        Err(SpawnError::Refused(io::Error::from_raw_os_error(
            libc::ENOSYS,
        )))
    }
    #[cfg(target_arch = "x86_64")]
    {
        spawn_into_x86_64(cmd, cgroup, stdin_piped)
    }
}

#[cfg(target_arch = "x86_64")]
fn spawn_into_x86_64(
    cmd: &Command,
    cgroup: BorrowedFd<'_>,
    stdin_piped: bool,
) -> Result<Spawned, SpawnError> {
    use SpawnError::Failed;
    let prepared = || -> io::Result<_> {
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
            // SAFETY: `open` of a constant path.
            let n = cvt(unsafe {
                libc::open(c"/dev/null".as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC)
            })?;
            // SAFETY: `open` returned a fresh descriptor that nothing else owns.
            (above_stdio(unsafe { OwnedFd::from_raw_fd(n) })?, None)
        };
        let (out_r, out_w) = pipe()?;
        let (err_r, err_w) = pipe()?;
        let plan = Plan {
            stdin: in_r.as_raw_fd(),
            stdout: out_w.as_raw_fd(),
            stderr: err_w.as_raw_fd(),
            err: AtomicI32::new(0),
            cwd,
            paths,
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
        };
        // `argv` and `envv` own what the plan's pointers point into.
        Ok((
            plan,
            (argv, envv),
            in_r,
            in_w,
            (out_r, out_w),
            (err_r, err_w),
        ))
    };
    let (plan, _owned, in_r, in_w, (out_r, out_w), (err_r, err_w)) = prepared().map_err(Failed)?;

    // The child's stack: 16-byte aligned at its top, which is where the kernel starts it.
    let mut stack: Vec<u8> = Vec::with_capacity(CHILD_STACK + 16);
    let top = (stack.as_mut_ptr() as usize + CHILD_STACK) & !15;
    let base = top - CHILD_STACK;
    let args = CloneArgs {
        flags: CLONE_FLAGS,
        exit_signal: libc::SIGCHLD as u64,
        stack: base as u64,
        stack_size: CHILD_STACK as u64,
        cgroup: u64::try_from(cgroup.as_raw_fd())
            .map_err(|_| Failed(io::Error::from_raw_os_error(libc::EBADF)))?,
        ..CloneArgs::default()
    };
    // Every signal is held across the clone, so no handler runs in the child before it resets them.
    // SAFETY: plain libc calls on locals; `args` names a stack of the child's own and shares memory
    // with it, `child` never returns, and `plan` and `stack` outlive the clone, which returns only
    // when the child has exec'd or exited.
    let (ret, e) = unsafe {
        let mut all: libc::sigset_t = std::mem::zeroed();
        let mut old: libc::sigset_t = std::mem::zeroed();
        libc::sigfillset(&mut all);
        libc::pthread_sigmask(libc::SIG_SETMASK, &all, &mut old);
        let ret = clone3_run(&args, child, &raw const plan);
        libc::pthread_sigmask(libc::SIG_SETMASK, &old, std::ptr::null_mut());
        (
            ret,
            io::Error::from_raw_os_error(i32::try_from(-ret).unwrap_or(libc::EIO)),
        )
    };
    drop(stack);
    if ret < 0 {
        return Err(match e.raw_os_error() {
            Some(libc::ENOSYS | libc::EPERM) => SpawnError::Refused(e),
            _ => Failed(e),
        });
    }
    let pid = ret as libc::pid_t;
    let errno = plan.err.load(Ordering::Relaxed);
    if errno != 0 {
        // The child did not exec: collect it (it has exited), report its error.
        // SAFETY: `pid` is our own child, not yet collected by anyone.
        unsafe { libc::waitpid(pid, std::ptr::null_mut(), 0) };
        return Err(Failed(io::Error::from_raw_os_error(errno)));
    }
    // The child's ends of the pipes are the child's now (and closed in it at the exec).
    drop((in_r, out_w, err_w));
    Ok(Spawned {
        pid: pid as u32,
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
