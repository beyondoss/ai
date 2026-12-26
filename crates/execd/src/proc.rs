//! Processes: spawning into their own group, reaping every child ourselves, group liveness and kills
//! by syscall.
//!
//! Everything here is a syscall; nothing spawns `kill`, and nothing reads `/proc` except the one
//! scan that decides a group's emptiness on the slow tick (see [`group_gone`]).
//!
//! **Reaping.** execd reaps its children itself, like an init: on each `SIGCHLD` the reaper task
//! ([`start_reaper`]) calls `waitpid` until nothing is left to collect. tokio's own child
//! handling is never used, so nothing else reaps behind it: a command is spawned with std's
//! `Command` (std never waits for a child, not even on drop), its pipes are handed to tokio as
//! plain async descriptors, and its exit status reaches the one waiting for it through a oneshot
//! channel the reaper fills. Where execd is the subreaper (the binary) the reaper takes
//! `waitpid(-1)`, so an orphaned grandchild is collected the moment it exits and no zombie
//! outlives the instant between its death and the next pass; elsewhere (a host that embeds
//! `execd::serve` and owns other children) it collects only the pids execd spawned, so it never
//! steals another's exit status. Either way the cost is a few `waitpid` calls per pass, whatever
//! the host's process count, and no pass reads `/proc`.
//!
//! **Bounds.** [`CHILDREN`] holds one entry per child execd spawned and has not yet seen exit:
//! freed by the reaper when the child is collected. N concurrent cold callers means N entries,
//! plus the children themselves, which the OS bounds (`pids.max`, `RLIMIT_NPROC`). [`Groups`] is
//! the same idea per server, for the shutdown sweep.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::os::fd::AsFd;
use std::os::unix::process::ExitStatusExt as _;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, mpsc};
use std::time::Duration;

use nix::errno::Errno;
use nix::sys::signal::{Signal, killpg};
use nix::sys::wait::{Id, WaitPidFlag, WaitStatus, waitid, waitpid};
use nix::unistd::Pid;
use tokio::sync::{oneshot, watch};

use crate::fault::{self, At, Who};
use crate::fence::{self, Join};
use crate::job_kernel;
use crate::wire_kernel as wire;

/// The children execd spawned and has not yet collected, each with the channel its exit status
/// goes down.
static CHILDREN: Mutex<Option<HashMap<u32, oneshot::Sender<ExitStatus>>>> = Mutex::new(None);

/// Held exclusively by a pass of the reaper while it collects and frees groups, and shared by whoever
/// signals by number, so what it names cannot be freed under it. Never held across a spawn: a spawn
/// takes as long as its `exec`, which reads the program from disk.
static REAPING: RwLock<()> = RwLock::new(());

/// Held shared by every spawn, from before the child exists until its starter has it back; exclusively
/// by a pass that collects children it does not know (`waitpid(-1)`). Async, so that no thread that
/// serves waits on it, and fair, so that a pass asking for it gets it.
///
/// **Why a child's status is never lost.** A pass collects a pid it does not know only while it holds
/// this exclusively, when every child of a spawn is in [`CHILDREN`]; meanwhile it collects only pids
/// it finds there. It holds [`CHILDREN`] from the `waitpid` to the delivery, because a pid is reused
/// as soon as it is collected: a later spawn may register the same number, and must not be handed this
/// status.
static BIRTHS: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

/// A spawn has ended: its child is in [`CHILDREN`], and may have exited before it was.
static BORN: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// The spawns at once, each on a thread of its own that ends with it. A spawn waits on a disk more than
/// on a CPU, so a few run together; more wait, which bounds the threads.
const SPAWNS_AT_ONCE: usize = 8;
static SPAWNERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(SPAWNS_AT_ONCE);

/// How long a thread that made a spawn waits for the next one before it ends. A run of spawns pays for
/// one thread, and an execd with nothing to spawn has none.
const SPAWNER_IDLE: Duration = Duration::from_millis(100);

/// The threads that make spawns, and the spawns waiting for one.
struct Spawners {
    queue: std::collections::VecDeque<Work>,
    threads: usize,
    idle: usize,
}

type Work = Box<dyn FnOnce() + Send>;

/// The threads kept from the start of the server ([`start_spares`]) for what must not run on a thread that serves.
/// Each runs its work in the order it came. Work on one never waits for work on another.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Spare {
    /// Always: the making and removing of cgroups (`crate::fence`), which wait on the kernel's cgroup lock.
    Cgroup,
    /// Where no thread can be made: signals and `/proc` scans, which wait on the kernel alone. Apart from
    /// [`Spare::Cgroup`], so a held removal keeps no stop from its signals.
    Kernel,
    /// Where no thread can be made: what may wait on a disk or on another process, for as long as they take.
    Wait,
}

static SPARES: [OnceLock<mpsc::Sender<Work>>; 3] =
    [OnceLock::new(), OnceLock::new(), OnceLock::new()];

fn spare(which: Spare) -> io::Result<&'static mpsc::Sender<Work>> {
    let cell = &SPARES[which as usize];
    if let Some(tx) = cell.get() {
        return Ok(tx);
    }
    let (tx, rx) = mpsc::channel::<Work>();
    let name = match which {
        Spare::Cgroup => "execd-cgroup",
        Spare::Kernel => "execd-kernel",
        Spare::Wait => "execd-wait",
    };
    fault::io(At::SpareThread, Who::Execd, || {
        std::thread::Builder::new()
            .name(name.into())
            .stack_size(256 << 10)
            .spawn(move || {
                for work in rx {
                    // A panic drops the caller's channel, which tells it; the thread goes on.
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
                }
            })
    })?;
    // A second server that raced to here leaves its thread with no sender, and it ends.
    Ok(cell.get_or_init(|| tx))
}

/// Start the spares. A server that cannot have them does not start: at its process limit it would have only the
/// threads that serve to run on. Idempotent.
pub(crate) fn start_spares() -> io::Result<()> {
    spare(Spare::Cgroup)?;
    spare(Spare::Kernel)?;
    spare(Spare::Wait).map(drop)
}

/// Queue `work` on a spare. It never runs here.
pub(crate) fn on_spare(which: Spare, work: Work) {
    match spare(which) {
        // The thread holds its receiver for as long as the process runs.
        Ok(tx) => drop(tx.send(work)),
        // Only before [`start_spares`]. Dropped, the work's channel tells its caller.
        Err(e) => crate::log_error!("no thread to run on: {e}"),
    }
}

static SPAWNER_THREADS: (Mutex<Spawners>, std::sync::Condvar) = (
    Mutex::new(Spawners {
        queue: std::collections::VecDeque::new(),
        threads: 0,
        idle: 0,
    }),
    std::sync::Condvar::new(),
);

/// The other calls a spawner thread may be in at once ([`on_disk`]): the rest are left to spawns, which a hung jobs
/// directory must not stop.
static DISK: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(SPAWNS_AT_ONCE / 2);

/// The reaper has left something for when no spawn is under way: a spawn's end wakes it.
static OWED: AtomicBool = AtomicBool::new(false);

/// Run `work` on a thread that makes spawns: one that waits, else a new one, [`SPAWNS_AT_ONCE`] at most.
/// Where there is none and none can be made (the process limit), a spare does ([`Spare::Wait`]: a spawn reads its
/// program from disk).
fn on_spawner(work: Work) {
    let (spawners, more) = &SPAWNER_THREADS;
    let mut s = locked(spawners);
    s.queue.push_back(work);
    if s.queue.len() <= s.idle || s.threads == SPAWNS_AT_ONCE {
        more.notify_one();
        return;
    }
    s.threads += 1;
    drop(s);
    let made = fault::io(At::ProcThread, Who::Execd, || {
        std::thread::Builder::new()
            .name("execd-spawn".into())
            .stack_size(256 << 10)
            .spawn(spawner)
    });
    if made.is_err() {
        let mut s = locked(spawners);
        s.threads -= 1;
        if s.threads == 0 {
            let left = std::mem::take(&mut s.queue);
            drop(s);
            left.into_iter()
                .for_each(|work| on_spare(Spare::Wait, work));
        }
    }
}

fn spawner() {
    let (spawners, more) = &SPAWNER_THREADS;
    let mut s = locked(spawners);
    loop {
        if let Some(work) = s.queue.pop_front() {
            drop(s);
            // A panic drops the caller's channel, which tells it; the thread and its count go on.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
            s = locked(spawners);
            continue;
        }
        s.idle += 1;
        let (back, waited) = more
            .wait_timeout(s, SPAWNER_IDLE)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        s = back;
        s.idle -= 1;
        if waited.timed_out() && s.queue.is_empty() {
            s.threads -= 1;
            return;
        }
    }
}

/// How long the orphans wait for a moment with no spawn under way before the reaper asks for one.
const ORPHANS_WAIT: Duration = Duration::from_millis(200);

/// The groups execd holds (J11): inserted by a spawn under [`REAPING`] shared, taken out by the
/// reaper in the pass that collected the group's last member (under [`REAPING`] exclusive). A
/// signal by number reads it under [`REAPING`] shared, so the group cannot be freed between the
/// check and the `kill`, and a freed number (any process may carry it now) is never signalled.
static OWNED_GROUPS: Mutex<Option<job_kernel::Held>> = Mutex::new(None);

fn held_groups() -> std::sync::MutexGuard<'static, Option<job_kernel::Held>> {
    let mut g = locked(&OWNED_GROUPS);
    g.get_or_insert_with(job_kernel::Held::new);
    g
}

/// The spawns execd has made, counted: each group's identity in [`OWNED_GROUPS`], so a number the
/// OS hands to a later spawn is not taken for the earlier one's.
static SPAWNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// One spawn's process group: its number and which spawn it belongs to (J11).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Pg {
    pub id: i32,
    pub sp: u64,
}

/// Whether this process is its descendants' subreaper, so every orphaned group member becomes its
/// own child (see [`group_gone`]). Set by [`become_subreaper`].
static SUBREAPER: AtomicBool = AtomicBool::new(false);

fn children() -> std::sync::MutexGuard<'static, Option<HashMap<u32, oneshot::Sender<ExitStatus>>>> {
    let mut g = locked(&CHILDREN);
    g.get_or_insert_with(HashMap::new);
    g
}

/// The signals whose dispositions [`release_signals`] takes out of a command's hands to execd's.
const RELEASED: [tokio::signal::unix::SignalKind; 7] = [
    tokio::signal::unix::SignalKind::hangup(),
    tokio::signal::unix::SignalKind::interrupt(),
    tokio::signal::unix::SignalKind::quit(),
    tokio::signal::unix::SignalKind::terminate(),
    tokio::signal::unix::SignalKind::user_defined1(),
    tokio::signal::unix::SignalKind::user_defined2(),
    tokio::signal::unix::SignalKind::alarm(),
];

static HELD: Mutex<Vec<tokio::signal::unix::Signal>> = Mutex::new(Vec::new());

/// Give every command the default disposition of the signals a user sends a job (`Ctrl-C` is
/// `SIGINT`). A process the launcher started with `cmd &` or `nohup` has `SIGINT`, `SIGQUIT` or
/// `SIGHUP` set to `SIG_IGN`, and an ignored disposition survives `exec`: every command and job
/// would inherit it, a shell could not even `trap` it, and a signal sent to the job would do nothing.
/// A disposition that is a *handler* is reset to the default by `exec`, so installing one here (the
/// safe way: tokio's signal driver) is what hands the children `SIG_DFL`. The handlers do nothing:
/// execd itself no longer dies of a stray `SIGHUP`/`SIGUSR1`/`SIGQUIT` (it stops on `SIGTERM` and
/// `SIGINT` where it waits for them, as before). Call inside a runtime; idempotent.
pub(crate) fn release_signals() {
    let mut held = locked(&HELD);
    if !held.is_empty() {
        return;
    }
    for kind in RELEASED {
        if let Ok(sig) = tokio::signal::unix::signal(kind) {
            held.push(sig);
        }
    }
}

/// A spawned command, leading a process group of its own.
pub(crate) struct Proc {
    pub stdin: Option<tokio::process::ChildStdin>,
    pub stdout: Option<tokio::process::ChildStdout>,
    pub stderr: Option<tokio::process::ChildStderr>,
    /// The group's id, which is also the leader's pid.
    pub pgid: i32,
    /// Which spawn it was.
    pub sp: u64,
    exit: oneshot::Receiver<ExitStatus>,
    /// What `wait` answered, kept so that it can answer again: a oneshot receiver must not be
    /// polled after it completes.
    done: Option<Result<ExitStatus, ()>>,
}

impl Proc {
    /// The group, as a signal names it.
    pub fn pg(&self) -> Pg {
        Pg {
            id: self.pgid,
            sp: self.sp,
        }
    }

    /// The command's exit status, once the reaper has collected it. Cancel-safe, and callable again
    /// after it has answered.
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        let answer = match self.done {
            Some(a) => a,
            None => {
                let a = (&mut self.exit).await.map_err(|_| ());
                self.done = Some(a);
                a
            }
        };
        answer.map_err(|()| io::Error::other("the command's exit status was lost"))
    }
}

/// The child `pid`, leading group `pgid`, is execd's: its status goes down the returned channel, and
/// its group is held. Called with [`BIRTHS`] held shared.
fn register(pid: u32, pgid: i32) -> (oneshot::Receiver<ExitStatus>, u64) {
    let (tx, exit) = oneshot::channel();
    children().as_mut().map(|m| m.insert(pid, tx));
    let sp = SPAWNS.fetch_add(1, Ordering::Relaxed);
    if let Some(h) = held_groups().as_mut() {
        h.insert(pgid, sp);
    }
    (exit, sp)
}

/// Whether a child can move into `join`'s cgroup: one is started on a program that is not there, so
/// "not found" says the move was made and anything else is why it was not.
pub(crate) fn probe_join(join: &Join) -> io::Result<()> {
    let Some(procs) = &join.procs else {
        return Ok(());
    };
    let none = std::process::Command::new("/proc/self/execd-no-such-program");
    match fault::io(At::ProcSpawnOneshot, Who::Execd, || {
        execd_cgroup::spawn_joined(&none, procs, false, false)
    }) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
        Ok(_) => Err(io::Error::other("the probe's program ran")),
    }
}

/// A child that is in [`CHILDREN`] and whose starter does not have it yet. Dropped as it is (the request
/// that asked for it is gone), its group is killed, and the reaper collects it.
struct Born {
    pg: Pg,
    stdin: Option<std::process::ChildStdin>,
    stdout: Option<std::process::ChildStdout>,
    stderr: Option<std::process::ChildStderr>,
    /// Taken by the [`Proc`] made of it.
    exit: Option<oneshot::Receiver<ExitStatus>>,
}

impl Drop for Born {
    fn drop(&mut self) {
        if self.exit.is_some() {
            kill_group(self.pg);
        }
    }
}

impl Born {
    /// On the runtime, whose reactor the pipes join. A failure drops `self`, which kills the child.
    fn into_proc(mut self) -> io::Result<Proc> {
        let stdin = self
            .stdin
            .take()
            .map(tokio::process::ChildStdin::from_std)
            .transpose()?;
        let stdout = self
            .stdout
            .take()
            .map(tokio::process::ChildStdout::from_std)
            .transpose()?;
        let stderr = self
            .stderr
            .take()
            .map(tokio::process::ChildStderr::from_std)
            .transpose()?;
        let exit = self
            .exit
            .take()
            .ok_or_else(|| io::Error::other("a child taken twice"))?;
        Ok(Proc {
            stdin,
            stdout,
            stderr,
            pgid: self.pg.id,
            sp: self.pg.sp,
            exit,
            done: None,
        })
    }
}

/// One spawn's share of [`BIRTHS`].
struct Birth(Option<tokio::sync::RwLockReadGuard<'static, ()>>);

impl Drop for Birth {
    fn drop(&mut self) {
        self.0 = None;
        if OWED.load(Ordering::SeqCst) {
            BORN.notify_one();
        }
    }
}

/// `f`, a start's calls on the jobs directory, on a thread that makes spawns: its disk can hang, and no thread that
/// serves waits on it. Not begun for a caller that has left. A caller that leaves later drops the answer, here or
/// there, so `T`'s drop must neither block nor leave anything behind. `None`: it panicked.
pub(crate) async fn on_disk<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    // Never closed: the permit is there. It goes with the thread, which may outlive the caller.
    let permit = DISK.acquire().await;
    let f = crate::fault::context::carried_fn(f);
    let (tx, rx) = oneshot::channel();
    on_spawner(Box::new(move || {
        let _permit = permit;
        if !tx.is_closed() {
            drop(tx.send(f()));
        }
    }));
    rx.await.ok()
}

/// `make`, a spawn, on a thread that is not one that serves ([`on_spawner`]): the caller waits for the
/// child's `exec` and nobody else does. `hold` is what must outlive the child's birth (the lease of the
/// cgroup it is born into): a caller that is gone by then leaves it to the thread, which drops it after
/// the child is killed.
async fn born<K: Send + 'static>(
    hold: K,
    make: impl FnOnce() -> io::Result<Born> + Send + 'static,
) -> io::Result<(Proc, K)> {
    // Never closed: the permit is there. It goes with the thread, which may outlive the caller.
    let permit = SPAWNERS.acquire().await;
    let birth = Birth(Some(BIRTHS.read().await));
    let work = crate::fault::context::carried_fn(move || (make(), hold, birth, permit));
    let (tx, rx) = oneshot::channel();
    // Unsent (the caller is gone), it drops on the thread, its fields in order: the child (killed),
    // what it was born into, its share of the births.
    on_spawner(Box::new(move || drop(tx.send(work()))));
    let (made, hold, _birth, _permit) = rx
        .await
        .map_err(|_| io::Error::other("the spawn did not finish"))?;
    Ok((made?.into_proc()?, hold))
}

/// Wait until every spawn under way has handed its child over: what a shutdown does before it decides
/// each group's fate.
pub(crate) async fn births_over() {
    drop(BIRTHS.write().await);
}

/// Spawn `cmd`'s program as a one-shot's child, leading a new process group, in `join`'s cgroup
/// before it runs anything ([`execd_cgroup::spawn_joined`], which unlike [`spawn`] copies no page
/// tables). `cmd`'s stdout and stderr are pipes and its stdin is one with `stdin_piped`, else
/// `/dev/null`: `cmd` must say the same, for the case with no cgroup, which is [`spawn`].
pub(crate) async fn spawn_oneshot<K: Send + 'static>(
    cmd: &mut std::process::Command,
    join: Join,
    stdin_piped: bool,
    hold: K,
) -> io::Result<(Proc, K)> {
    let mut cmd = take(cmd);
    born(hold, move || match &join.procs {
        None => fork_exec(&mut cmd, join),
        Some(procs) => vfork_joined(&cmd, procs, join.reset_oom, stdin_piped),
    })
    .await
}

fn vfork_joined(
    cmd: &std::process::Command,
    procs: &std::fs::File,
    reset_oom: bool,
    stdin_piped: bool,
) -> io::Result<Born> {
    let c = fault::io(At::ProcSpawnOneshot, Who::Execd, || {
        execd_cgroup::spawn_joined(cmd, procs, reset_oom, stdin_piped)
    })?;
    // Pids are below 2^22: this holds. If it did not, the child is in a cgroup that is killed
    // when the lease is given back, and the caller is told.
    let Ok(pgid) = i32::try_from(c.pid) else {
        return Err(io::Error::other(format!("pid {} is out of range", c.pid)));
    };
    let (exit, sp) = register(c.pid, pgid);
    Ok(Born {
        pg: Pg { id: pgid, sp },
        stdin: c.stdin,
        stdout: Some(c.stdout),
        stderr: Some(c.stderr),
        exit: Some(exit),
    })
}

/// The command in `cmd`, which is left empty: its descriptors (a job's pipes) go with it, and close
/// where the spawn ends.
fn take(cmd: &mut std::process::Command) -> std::process::Command {
    std::mem::replace(cmd, std::process::Command::new(""))
}

/// Whether `e` says that this process or the machine has no descriptor left.
pub(crate) fn out_of_fds(e: &io::Error) -> bool {
    [Errno::EMFILE, Errno::ENFILE]
        .iter()
        .any(|&n| e.raw_os_error() == Some(n as i32))
}

/// Spawn `cmd` as the leader of a new process group, in `join`'s cgroup before it runs anything.
/// With [`spawn_oneshot`], the only way execd starts a process for a caller (`tests/spawn_sites.rs`
/// holds that), and both take the [`Join`] that says where it is born.
pub(crate) async fn spawn(cmd: &mut std::process::Command, join: Join) -> io::Result<Proc> {
    let mut cmd = take(cmd);
    let (proc, ()) = born((), move || fork_exec(&mut cmd, join)).await?;
    Ok(proc)
}

fn fork_exec(cmd: &mut std::process::Command, join: Join) -> io::Result<Born> {
    use std::os::unix::process::CommandExt as _;
    cmd.process_group(0);
    if join.procs.is_some() || join.reset_oom {
        execd_cgroup::enter_on_spawn(cmd, join.procs, join.reset_oom, None);
    }
    let mut child = fault::io(At::ProcSpawn, Who::Execd, || cmd.spawn())?;
    let pid = child.id();
    // A pid that is not an i32 cannot name a group; 0 would mean our own. Not registered, so
    // nothing else will reap it: kill and collect it here.
    let Ok(pgid) = i32::try_from(pid) else {
        let _ = child.kill();
        let _ = child.wait();
        return Err(io::Error::other(format!("pid {pid} is out of range")));
    };
    let (exit, sp) = register(pid, pgid);
    Ok(Born {
        pg: Pg { id: pgid, sp },
        stdin: child.stdin.take(),
        stdout: child.stdout.take(),
        stderr: child.stderr.take(),
        exit: Some(exit),
    })
}

/// Take hold of a group a previous execd started (a restart's adoption), as a spawn of this one's:
/// a signal by number reaches it while it is held, and the reaper lets it go once it is gone (J11).
pub(crate) fn adopt_group(pgid: i32) -> Pg {
    let sp = SPAWNS.fetch_add(1, Ordering::Relaxed);
    if let Some(h) = held_groups().as_mut() {
        h.insert(pgid, sp);
    }
    Pg { id: pgid, sp }
}

/// SIGKILL every member of group `pgid`. A group that is already gone is not an error.
pub(crate) fn kill_group(pg: Pg) {
    signal_held_group(&no_reaping(), pg, Signal::SIGKILL);
}

type NoReaping = std::sync::RwLockReadGuard<'static, ()>;

/// Keep the reaper from collecting anything until the guard drops (a pass takes [`REAPING`]
/// exclusively): a group that is held now cannot be freed, and a pid found now cannot be reused.
fn no_reaping() -> NoReaping {
    REAPING
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// `sig` to group `pgid` if execd still holds it (J11), under [`no_reaping`]. A group
/// that was freed is not ours any more: nothing is sent, and there is nothing of ours to send to.
fn signal_held_group(_: &NoReaping, pg: Pg, sig: Signal) {
    let ours = held_groups()
        .as_ref()
        .is_some_and(|h| job_kernel::may_deliver(h, pg.id, pg.sp));
    if ours && pg.id > 1 {
        let _ = killpg(Pid::from_raw(pg.id), sig);
    }
}

/// Whether any process, zombie or not, is in group `pgid`: `kill(-pgid, 0)`.
pub(crate) fn group_exists(pgid: i32) -> bool {
    pgid > 1 && !matches!(killpg(Pid::from_raw(pgid), None), Err(Errno::ESRCH))
}

/// A look for processes that could not be completed: no descriptor or memory, or `/proc` (or a cgroup's
/// list) unreadable. Never "there are none". `found` is what it saw before it failed.
#[derive(Debug, Default)]
pub(crate) struct Unseen {
    pub found: Vec<u32>,
}

/// What a look for a job's processes came to.
pub(crate) type Look = Result<Vec<u32>, Unseen>;

/// The processes a caller must take to be left: `None` only when a look saw them all and there are none.
pub(crate) fn left_of(look: Look) -> Option<Vec<u32>> {
    match look {
        Ok(pids) => (!pids.is_empty()).then_some(pids),
        Err(unseen) => Some(unseen.found),
    }
}

fn unseen(found: Vec<u32>, why: &io::Error) -> Look {
    crate::log_error!("cannot look for a job's processes: {why}");
    Err(Unseen { found })
}

/// The live (non-zombie) members of group `pgid`, by reading `/proc`: the pids, for an operation
/// that reports them. A zombie never counts: the spec says a group of zombies is empty.
#[cfg(test)]
pub(crate) fn live_members(pgid: i32) -> Vec<u32> {
    if !group_exists(pgid) {
        return Vec::new();
    }
    live_members_scan(pgid).unwrap_or_default()
}

fn is_live(state: char) -> bool {
    state != 'Z' && state != 'X'
}

/// [`live_members`] by reading every process in `/proc`.
fn live_members_scan(pgid: i32) -> Look {
    scan(pgid, None, false)
}

/// The one `/proc` scan: every live process that belongs to the job — for `mark` its group's members
/// and everything carrying it, for `None` the group's members alone. `strays_only` keeps just the
/// marked processes the group signal does not reach.
///
/// One [`Scratch`] serves the whole scan, so the work here is one `openat` and one `read` per
/// process and nothing per process on the heap: a box with two processes allocates what a box with
/// two thousand does (`benches/proc_scan.py` counts both).
fn scan(pgid: i32, mark: Option<&str>, strays_only: bool) -> Look {
    let mut out = Vec::new();
    let who = mark.map_or(Who::Execd, Who::Mark);
    let dir = match fault::io(At::ProcList, who, || std::fs::read_dir("/proc")) {
        Ok(dir) => dir,
        Err(why) => return unseen(out, &why),
    };
    let me = std::process::id();
    let mut scratch = Scratch::new(mark);
    for e in dir {
        let e = match e {
            Ok(e) => e,
            Err(why) => return unseen(out, &why),
        };
        let Some(pid) = e.file_name().to_str().and_then(|s| s.parse::<u32>().ok()) else {
            continue;
        };
        if pid == me {
            continue;
        }
        // Membership is the kernel's (W3). The mark is read from `/proc` only for a process the
        // group does not already reach: for one it reaches the answer does not depend on it.
        if let Some((state, _, pg)) = scratch.stat(pid)
            && is_live(state)
            && wire::is_member(
                pgid,
                pg,
                mark.is_some() && !wire::group_reaches(pgid, pg) && scratch.has_mark(pid),
                strays_only,
            )
        {
            out.push(pid);
        }
    }
    match scratch.starved {
        Some(why) => unseen(out, &why),
        None => Ok(out),
    }
}

/// The buffers one `/proc` scan reuses: the path it opened last, the mark it looks for, and the file
/// it read last. None of them is per process, so a scan costs the same handful of allocations
/// whatever the box's process table holds — where a `format!` and an `fs::read` per process made the
/// cycle's allocations grow with it (`benches/proc_scan.py --assert-flat` measures that they do not).
struct Scratch {
    path: String,
    /// `EXECD_JOB_MARK=<mark>`, built once per scan; empty for a scan that only reads `stat`.
    want: Vec<u8>,
    buf: Vec<u8>,
    /// A read refused for want of a descriptor or of memory: the process it was of may well be there.
    starved: Option<io::Error>,
}

impl Scratch {
    fn new(mark: Option<&str>) -> Self {
        let mut want = Vec::with_capacity(mark.map_or(0, |m| JOB_MARK_ENV.len() + m.len() + 1));
        if let Some(mark) = mark {
            want.extend_from_slice(JOB_MARK_ENV.as_bytes());
            want.push(b'=');
            want.extend_from_slice(mark.as_bytes());
        }
        Self {
            path: String::with_capacity(32),
            want,
            // A process's `environ` is a few KiB: the first read grows the buffer, and every later
            // process's fits in it.
            buf: Vec::with_capacity(4 << 10),
            starved: None,
        }
    }

    /// Read `/proc/<pid>/<file>` into [`Self::buf`], which is reused. `false` when it cannot be
    /// read: the process exited between the directory read and this open, or its `environ` belongs
    /// to another uid (execd reads it only as root).
    fn read(&mut self, pid: u32, file: &str) -> bool {
        use std::fmt::Write as _;
        use std::io::Read as _;
        self.path.clear();
        // Writing to a `String` cannot fail.
        let _ = write!(self.path, "/proc/{pid}/{file}");
        self.buf.clear();
        let read = std::fs::File::open(&self.path).and_then(|mut f| f.read_to_end(&mut self.buf));
        match read {
            Ok(_) => true,
            Err(why) => {
                let want = [Errno::EMFILE, Errno::ENFILE, Errno::ENOMEM];
                if want.iter().any(|&e| why.raw_os_error() == Some(e as i32)) {
                    self.starved = Some(why);
                }
                false
            }
        }
    }

    /// `(state, ppid, pgrp)` of `pid`, from `/proc/<pid>/stat`.
    fn stat(&mut self, pid: u32) -> Option<(char, i32, i32)> {
        // Bytes, not a `String`: the command name inside the parentheses is a raw `comm` and need
        // not be UTF-8. A name that failed to decode would otherwise vanish from the scan, and a
        // precise check would call a still-live group empty.
        self.read(pid, "stat")
            .then(|| parse_stat(&self.buf))
            .flatten()
    }

    /// Whether `pid`'s environment, as it was at exec, holds `EXECD_JOB_MARK=<mark>`.
    fn has_mark(&mut self, pid: u32) -> bool {
        self.read(pid, "environ")
            && self
                .buf
                .split(|&b| b == 0)
                .any(|kv| kv == self.want.as_slice())
    }
}

/// Whether group `pgid` has no live member, as cheaply as is right.
///
/// `kill(-pgid, 0)` answers a gone group at once. A group that exists is alive, unless every
/// member is a zombie. Where execd is the subreaper it collects every zombie at once, so a zombie
/// can outlast an instant only while its parent is alive; if that parent is in the group the
/// group is alive, and the rare case left is a parent outside it. That case, and any host without
/// the subreaper (whose orphans go to init, and may sit as zombies there for good), is decided by
/// reading `/proc`, which `precise` asks for: it is asked on the slow tick, never per `SIGCHLD`.
pub(crate) async fn group_gone(pgid: i32, precise: bool) -> bool {
    if !group_exists(pgid) {
        return true;
    }
    if SUBREAPER.load(Ordering::Relaxed) && !precise {
        return false;
    }
    off_runtime(Spare::Kernel, move || {
        left_of(live_members_scan(pgid)).is_none()
    })
    .await
}

/// Run `f`, which blocks, on a thread of its own, never on a thread that serves. Where the process cannot make one
/// (its process limit is reached), `f` waits its turn on the spare `which`: what `f` may wait on says which. A caller
/// with a time limit keeps it by its own timeout. `T::default()` if `f` panics: a default must never read as
/// "no process is left".
pub(crate) async fn off_runtime<T: Default + Send + 'static>(
    which: Spare,
    f: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (tx, rx) = oneshot::channel();
    let slot = std::sync::Arc::new(Mutex::new(Some((crate::fault::context::carried_fn(f), tx))));
    let theirs = slot.clone();
    let spawned = fault::io(At::ProcThread, Who::Execd, || {
        std::thread::Builder::new()
            .name("execd-scan".into())
            .stack_size(256 << 10)
            .spawn(move || {
                let taken = locked(&theirs).take();
                if let Some((f, tx)) = taken {
                    let _ = tx.send(f());
                }
            })
    });
    if spawned.is_err()
        && let Some((f, tx)) = locked(&slot).take()
    {
        on_spare(
            which,
            Box::new(move || {
                // Work that may hang is not begun for a caller that has left: behind a hung disk it would pile up.
                // A signal is carried out whoever stays to hear.
                if which != Spare::Wait || !tx.is_closed() {
                    let _ = tx.send(f());
                }
            }),
        );
    }
    rx.await.unwrap_or_default()
}

/// The variable every job's processes carry (a job's `mark`, unique to it), so that what leaves
/// the job's process group still belongs to the job: `timeout` and `setsid` put themselves and
/// their child in groups and sessions of their own, and a daemon double-forks away. The
/// environment is inherited by all of them. What clears it (`env -i`, a wrapper that sanitizes)
/// or is another uid's (`/proc/<pid>/environ` is unreadable to execd unless it is root) is not
/// found.
pub(crate) const JOB_MARK_ENV: &str = "EXECD_JOB_MARK";

/// A fresh mark: unguessable enough that one job cannot name another's by accident.
pub(crate) fn new_job_mark(seq: u64) -> String {
    use std::hash::{BuildHasher as _, Hasher as _};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(seq);
    format!("{:016x}{seq:x}", h.finish())
}

/// The live (non-zombie) processes of a job. A fenced job's are what its cgroup holds, wherever
/// they have gone and whatever they did to their environment; an unfenced job's are its process
/// group's members and everything that carries its mark, by reading `/proc` (F3: the kernel says
/// which).
pub(crate) fn job_members(pgid: i32, mark: &str) -> Look {
    let fence = fence::of(mark);
    match job_kernel::fence::members_source(fence.is_some()) {
        job_kernel::fence::Source::Cgroup => {
            fence.map_or_else(|| Ok(Vec::new()), |f| fenced_members(&f))
        }
        job_kernel::fence::Source::Scan => members(pgid, mark, false),
    }
}

/// What a fenced job's cgroup holds. Where its list cannot be read, its other file may still say none.
fn fenced_members(f: &fence::Fence) -> Look {
    match f.members() {
        Ok(pids) => Ok(pids),
        Err(_) if f.empty() => Ok(Vec::new()),
        Err(why) => unseen(Vec::new(), &why),
    }
}

/// The scan behind [`job_members`]; `strays_only` keeps just the marked processes that have left
/// the job's group.
fn members(pgid: i32, mark: &str, strays_only: bool) -> Look {
    scan(pgid, Some(mark), strays_only)
}

/// [`job_members`] without holding up the runtime for the `/proc` scan.
pub(crate) async fn job_members_async(pgid: i32, mark: &str) -> Look {
    let mark = mark.to_string();
    off_runtime(Spare::Kernel, move || Some(job_members(pgid, &mark)))
        .await
        .unwrap_or_else(|| Err(Unseen::default()))
}

/// Whether a job has no live process, for a caller that is already off the runtime. A fenced job
/// asks its cgroup. Where execd is the subreaper a group that exists is alive (a zombie is
/// collected at once). `false` when it cannot be seen.
pub(crate) fn job_empty(pgid: i32, mark: &str) -> bool {
    if let Some(f) = fence::of(mark) {
        // The leader has exited once its group is gone (a zombie is still in it, until reaped).
        return job_kernel::fence::job_ended(true, !group_exists(pgid), f.empty());
    }
    if group_exists(pgid) && SUBREAPER.load(Ordering::Relaxed) {
        return false;
    }
    left_of(job_members(pgid, mark)).is_none()
}

/// Whether execd has no child at all, as the kernel answers it: `waitid` with `WNOWAIT` reports a
/// zombie without collecting it (a `waitpid` with `WNOWAIT` is `EINVAL`), so nothing is taken out of
/// the reaper's hands, and `ECHILD` — no child to wait for — is the answer this asks for. A child
/// that is merely running, or stopped, is not `ECHILD`.
fn no_children() -> bool {
    matches!(
        waitid(
            Id::All,
            WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT
        ),
        Err(Errno::ECHILD)
    )
}

/// Whether the job's group's own number already says it is alive. `kill(-pgid, 0)` finds a group
/// that exists, zombies included, and where execd is the subreaper every zombie is collected at
/// once: so a group that exists is alive until its last member is gone. `precise` asks for the slow
/// tick, whose `/proc` read settles the one case left (a zombie whose live parent is outside the
/// group).
fn group_alive(pgid: i32, precise: bool) -> bool {
    group_exists(pgid) && SUBREAPER.load(Ordering::Relaxed) && !precise
}

/// Whether a job has no live process, as cheaply as is right: [`group_alive`], plus whatever left
/// the group with the job's mark (found by a scan, which a group that is already empty still needs).
///
/// This is the answer for a job this server did **not** spawn — a restart's adoption — whose
/// processes are not its descendants. A job this server spawned asks [`job_gone_owned`] instead.
pub(crate) async fn job_gone(pgid: i32, mark: &str, precise: bool) -> bool {
    if let Some(f) = fence::of(mark) {
        // The leader is a member of the cgroup, so an empty cgroup says it has gone too.
        return fenced_gone(&f, leader_gone(pgid)).await;
    }
    if group_alive(pgid, precise) {
        return false;
    }
    job_gone_by_scan(pgid, mark).await
}

/// F4 for a fenced job: its leader has exited and its cgroup is empty. The cgroup is read off the
/// runtime's threads (a file in a cgroupfs may be slow under pressure).
async fn fenced_gone(f: &Arc<fence::Fence>, leader_exited: bool) -> bool {
    let f = f.clone();
    off_runtime(Spare::Kernel, move || {
        job_kernel::fence::job_ended(true, leader_exited, f.empty())
    })
    .await
}

/// Whether the leader `pid` is gone: no such process, or a zombie.
fn leader_gone(pid: i32) -> bool {
    let Ok(pid) = u32::try_from(pid) else {
        return true;
    };
    let mut scratch = Scratch::new(None);
    match scratch.stat(pid) {
        Some((state, _, _)) => !is_live(state),
        // Not there to be read, unless it was the read that was refused.
        None => scratch.starved.is_none(),
    }
}

/// [`job_gone`] for a job this server spawned: its processes are this process's descendants, so a
/// child list the kernel reports empty answers the common end without reading `/proc` — one
/// `waitid` instead of an `openat` and a `read` per process on the box, which was the whole cost of
/// a job-life cycle on a busy sandbox (`benches/proc_scan.py`).
///
/// That is the whole argument, and it needs all three of its parts:
///
/// 1. every process carrying the job's mark inherited it from the child this server spawned, so it
///    descends from execd;
/// 2. a live process's ancestors are live, so the topmost of that chain is a live child of execd —
///    or one of them died, and the survivors were adopted by the nearest subreaper ancestor, which
///    is execd again (it is the subreaper for everything it spawned);
/// 3. so `ECHILD` — no child of execd at all, a zombie included — means nothing of this job (or of
///    any other) is running, and the group's own number has already said its group is gone.
///
/// The converse is what keeps this a fast path and not a replacement: another job's child, a
/// terminal's keeper, or a process execd adopted keeps a child list non-empty, and then the answer
/// is the scan's, as before. A job a restart adopted is not this process's descendant at all, so
/// it never takes this path (`jobs::supervise_adopted` calls [`job_gone`]).
///
pub(crate) async fn job_gone_owned(pgid: i32, mark: &str, precise: bool) -> bool {
    if let Some(f) = fence::of(mark) {
        // This server reaped the leader before it asked (`supervise`).
        return fenced_gone(&f, true).await;
    }
    if group_alive(pgid, precise) {
        return false;
    }
    if !cfg!(feature = "mut_end_scan_always") && SUBREAPER.load(Ordering::Relaxed) && no_children()
    {
        crate::log_debug!("a job has no process left: execd has no child at all pgid={pgid}");
        return true;
    }
    job_gone_by_scan(pgid, mark).await
}

/// The scan's answer, off the runtime: no live process of the job is left.
///
/// **One reader of `/proc` for all who ask.** Jobs end together (a build's steps, a sandbox's thousand programs at a
/// gate), and a scan each reads the whole table once per job: a thousand at once took every CPU and held up
/// everything else execd serves. So a job asks, and the one scan thread answers all who have asked by the time it
/// begins a pass; who asks during a pass waits for the next, which began after it asked, as its own scan would have.
async fn job_gone_by_scan(pgid: i32, mark: &str) -> bool {
    if cfg!(feature = "mut_end_group_only") {
        return true;
    }
    let (tx, rx) = oneshot::channel();
    let first = {
        let mut queue = locked(&ENDING);
        let idle = queue.is_none();
        queue.get_or_insert_default().push(Ending {
            pgid,
            mark: mark.to_string(),
            tx,
        });
        idle
    };
    if first {
        // A task of its own: the passes go on for the others when this caller leaves.
        tokio::spawn(scan_endings());
    }
    // Never "gone" when no scan answered: the caller asks again.
    rx.await.unwrap_or_default()
}

/// A job waiting to hear whether it has a live process.
struct Ending {
    pgid: i32,
    mark: String,
    tx: oneshot::Sender<bool>,
}

/// Those waiting for the next pass. `None`: no one is answering, so whoever asks starts it.
static ENDING: Mutex<Option<Vec<Ending>>> = Mutex::new(None);

/// Answer every [`Ending`], a batch at a time, until none is left. A turn of its own for each, so that what waits
/// for the same spare thread (a signal) gets it between two.
async fn scan_endings() {
    /// Dropped before the queue is drained (a scan that panics, a runtime that ends): those waiting are let go,
    /// who then ask again, and the next asker starts anew.
    struct Unstaffed(bool);
    impl Drop for Unstaffed {
        fn drop(&mut self) {
            if self.0 {
                *locked(&ENDING) = None;
            }
        }
    }
    let mut unstaffed = Unstaffed(true);
    let mut rest = LOOK_EVERY;
    while let Some(next) = off_runtime(Spare::Kernel, answer_endings).await {
        match next {
            Pass::Idle => {
                unstaffed.0 = false;
                return;
            }
            Pass::More => rest = LOOK_EVERY,
            Pass::Unread => {
                tokio::time::sleep(rest).await;
                rest = (rest * 2).min(LOOK_REST_MAX);
            }
        }
    }
}

/// The longest rest between two passes that could not read `/proc`: how late an end is seen once it can be read.
const LOOK_REST_MAX: Duration = Duration::from_millis(500);

/// What a pass leaves.
enum Pass {
    /// No one waits, and the queue is closed.
    Idle,
    /// More have asked since.
    More,
    /// `/proc` could not be read: who asked still waits.
    Unread,
}

/// Answer those waiting now.
fn answer_endings() -> Option<Pass> {
    let mut asked = locked(&ENDING)
        .as_mut()
        .map(std::mem::take)
        .unwrap_or_default();
    // `/proc` is read directory batch by batch, not at one instant, so a scan that runs while the job forks can
    // miss a process: the batch listed its parent, which has exited by the time it is read, and the child was
    // born after the listing. A daemon that double-forked is exactly that chain (the arm64 flake of
    // `a_job_is_not_ended_while_its_double_forked_daemon_runs`: the scan read "empty" while the daemon's `sleep`
    // ran). A process the first pass missed was born during it, so it is alive when the second one starts and is
    // found; an empty answer is believed only when a pass that began after the first one ended agrees.
    for last in [false, true] {
        // Who has left is not scanned for.
        asked.retain(|a| !a.tx.is_closed());
        let Some(live) = with_live("/proc", &asked) else {
            // Not known to be gone, nor to be alive: an answer now would have the job wait for the slow tick.
            if let Some(queue) = locked(&ENDING).as_mut() {
                queue.append(&mut asked);
            }
            return Some(Pass::Unread);
        };
        let mut empty = Vec::new();
        for (ending, live) in asked.into_iter().zip(live) {
            if live || last {
                let gone = job_kernel::fence::job_ended(false, true, !live);
                let _ = ending.tx.send(gone);
            } else {
                empty.push(ending);
            }
        }
        asked = empty;
        if asked.is_empty() {
            break;
        }
    }
    let mut queue = locked(&ENDING);
    if queue.as_ref().is_some_and(|q| !q.is_empty()) {
        return Some(Pass::More);
    }
    *queue = None;
    Some(Pass::Idle)
}

/// One pass over `/proc`: which of `asked` has a live process, in its group or carrying its mark
/// ([`wire::is_member`], as [`scan`] has it for one job). `None`: not all of `/proc` could be read.
fn with_live(proc: &str, asked: &[Ending]) -> Option<Vec<bool>> {
    let mut live = vec![false; asked.len()];
    // Every asker of a job, and every job under a number a later one was given.
    let mut by_group: HashMap<i32, Vec<usize>> = HashMap::new();
    let mut by_mark: HashMap<&[u8], Vec<usize>> = HashMap::new();
    for (i, a) in asked.iter().enumerate() {
        by_group.entry(a.pgid).or_default().push(i);
        by_mark.entry(a.mark.as_bytes()).or_default().push(i);
    }
    let unread = |why: &io::Error| {
        crate::log_error!("cannot read the process table, so no job is ended by it: {why}");
        None
    };
    let dir = match fault::io(At::ProcList, Who::Execd, || std::fs::read_dir(proc)) {
        Ok(dir) => dir,
        Err(why) => return unread(&why),
    };
    let me = std::process::id();
    let mut scratch = Scratch::new(None);
    for e in dir {
        let e = match e {
            Ok(e) => e,
            Err(why) => return unread(&why),
        };
        let Some(pid) = e.file_name().to_str().and_then(|s| s.parse::<u32>().ok()) else {
            continue;
        };
        if pid == me {
            continue;
        }
        let Some((state, _, pg)) = scratch.stat(pid) else {
            continue;
        };
        if !is_live(state) {
            continue;
        }
        for &i in by_group.get(&pg).into_iter().flatten() {
            live[i] |= wire::is_member(asked[i].pgid, pg, false, false);
        }
        if !scratch.read(pid, "environ") {
            continue;
        }
        for kv in scratch.buf.split(|&b| b == 0) {
            let mark = kv
                .strip_prefix(JOB_MARK_ENV.as_bytes())
                .and_then(|v| v.strip_prefix(b"="));
            for &i in mark.and_then(|m| by_mark.get(m)).into_iter().flatten() {
                live[i] |= wire::is_member(asked[i].pgid, pg, true, false);
            }
        }
    }
    if let Some(why) = &scratch.starved {
        return unread(why);
    }
    Some(live)
}

/// `sig` to the job's group, and to every other process of the job: every process of the job hears
/// it exactly once (a `SIGINT` handler counts deliveries). A fenced job's others are the cgroup's
/// members outside the group, and a `SIGKILL` is followed by `cgroup.kill`, which leaves the cgroup
/// empty whatever forked meanwhile (F2); an unfenced job's are what carries its mark.
///
/// `false`: what has left the group could not all be seen. A `SIGKILL` went to those that were; any
/// other signal to none of them, so that sending to them again ([`signal_strays`]) reaches each once.
#[must_use]
pub(crate) fn signal_job(pg: Pg, mark: &str, sig: Signal) -> bool {
    signal_held_group(&no_reaping(), pg, sig);
    signal_beyond_group(pg, mark, sig)
}

/// The jobs a signal could not look beyond the group of.
pub(crate) type Missed = Vec<(Pg, String)>;

/// How long a signal that could not look keeps looking, as long as a stop waits after its `SIGKILL`.
const LOOK_WAIT: Duration = Duration::from_secs(1);
const LOOK_EVERY: Duration = Duration::from_millis(20);

/// [`signal_job`] for each, the finding of what is outside their groups not on a thread that serves. Each group hears it
/// here, first: `kill(2)` waits on nothing, so neither a thread that cannot be made nor a spare that is held keeps a
/// signal from a job's group.
#[must_use]
pub(crate) async fn signal_jobs(jobs: Vec<(Pg, String)>, sig: Signal) -> Missed {
    {
        let held = no_reaping();
        for (pg, _) in &jobs {
            signal_held_group(&held, *pg, sig);
        }
    }
    signal_strays(jobs, sig).await
}

/// The half of [`signal_jobs`] beyond the groups: once more for those it missed.
#[must_use]
pub(crate) async fn signal_strays(jobs: Missed, sig: Signal) -> Missed {
    if jobs.is_empty() {
        return jobs;
    }
    let jobs = Arc::new(jobs);
    let theirs = jobs.clone();
    off_runtime(Spare::Kernel, move || {
        let missed = theirs
            .iter()
            .filter(|(pg, mark)| !signal_beyond_group(*pg, mark, sig));
        Some(missed.cloned().collect())
    })
    .await
    .unwrap_or_else(|| jobs.to_vec())
}

/// [`signal_jobs`], looking again for [`LOOK_WAIT`] for those it missed. What it returns was never seen.
#[must_use]
pub(crate) async fn signal_jobs_through(jobs: Vec<(Pg, String)>, sig: Signal) -> Missed {
    let mut missed = signal_jobs(jobs, sig).await;
    let by = tokio::time::Instant::now() + LOOK_WAIT;
    while !missed.is_empty() && tokio::time::Instant::now() < by {
        tokio::time::sleep(LOOK_EVERY).await;
        missed = signal_strays(missed, sig).await;
    }
    for (pg, _) in &missed {
        crate::log_error!(
            "{sig} did not reach what left a job's process group: it could not be looked for pgid={}",
            pg.id
        );
    }
    missed
}

/// The half of [`signal_job`] that reaches what has left the group.
fn signal_beyond_group(pg: Pg, mark: &str, sig: Signal) -> bool {
    fault::point_blocking(At::ProcSignal, Who::Mark(mark));
    let reaping = no_reaping();
    let fence = fence::of(mark);
    let plan = job_kernel::fence::kill_plan(fence.is_some(), sig == Signal::SIGKILL);
    let look = match (&fence, plan.from_cgroup) {
        (Some(f), true) => fenced_members(f).and_then(|pids| {
            let mut scratch = Scratch::new(None);
            let others = pids
                .into_iter()
                .filter(|&pid| {
                    // A terminal's keeper is execd's, not the job's: a signal that killed it would
                    // lose the shell's status.
                    Some(pid) != f.keeper()
                })
                .filter(|&pid| {
                    // In the group: the group signal has it.
                    scratch
                        .stat(pid)
                        .is_some_and(|(_, _, pgrp)| wire::is_member(pg.id, pgrp, true, true))
                })
                .collect();
            match scratch.starved {
                Some(why) => unseen(others, &why),
                None => Ok(others),
            }
        }),
        _ => members(pg.id, mark, true),
    };
    let seen = look.is_ok();
    let others = match look {
        Ok(pids) => pids,
        // A second SIGKILL does no harm; a second of another signal would be counted.
        Err(unseen) if sig == Signal::SIGKILL => unseen.found,
        Err(_) => Vec::new(),
    };
    // Test-only mutant: a fenced job's kill reaches its group alone, as before the fence.
    let others = if cfg!(feature = "mut_fence_kill_group_only") && fence.is_some() {
        Vec::new()
    } else {
        others
    };
    for pid in others {
        // 0 is a process outside our pid namespace, and `kill(0)` is our own group.
        if let Ok(raw @ 1..) = i32::try_from(pid) {
            let _ = nix::sys::signal::kill(Pid::from_raw(raw), sig);
        }
    }
    // Not held over `cgroup.kill`, which waits on the kernel's cgroup lock: the reaper takes this exclusively on a
    // thread that serves.
    drop(reaping);
    if let (Some(f), true) = (
        &fence,
        plan.cgroup_kill && !cfg!(feature = "mut_fence_kill_group_only"),
    ) {
        f.kill();
        // The whole cgroup, seen or not.
        return true;
    }
    seen
}

/// `(state, ppid, pgrp)` of `pid`, from `/proc/<pid>/stat`, for the tests below.
#[cfg(test)]
fn stat(pid: u32) -> Option<(char, i32, i32)> {
    Scratch::new(None).stat(pid)
}

/// The fields after the last `)` of a `/proc/<pid>/stat` line. The command name may itself hold
/// spaces, parentheses, and bytes that are not UTF-8, so the split is on that last parenthesis.
fn parse_stat(text: &[u8]) -> Option<(char, i32, i32)> {
    let close = text.iter().rposition(|&b| b == b')')?;
    let mut fields = text[close + 1..]
        .split(|b| b.is_ascii_whitespace())
        .filter(|f| !f.is_empty());
    let state = *fields.next()?.first()?;
    if !state.is_ascii() {
        return None;
    }
    let ppid = std::str::from_utf8(fields.next()?).ok()?.parse().ok()?;
    let pgrp = std::str::from_utf8(fields.next()?).ok()?.parse().ok()?;
    Some((state as char, ppid, pgrp))
}

/// How many bytes a pipe holds before its writer blocks: the pipe's own capacity
/// (`F_GETPIPE_SZ`, 64 KiB unless the command raised it), read from the kernel.
pub(crate) fn pipe_capacity<F: AsFd>(pipe: &F) -> usize {
    use nix::fcntl::{FcntlArg, fcntl};
    fcntl(pipe, FcntlArg::F_GETPIPE_SZ)
        .ok()
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n > 0)
        .unwrap_or(64 * 1024)
}

/// Lock `m`, whatever a panicking holder left: the data these locks guard stays valid after a
/// panic (plain inserts and removes), and a poisoned lock must never stop a kill or a shutdown.
pub(crate) fn locked<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The process groups a server has running, so a shutdown can decide what to do with each.
///
/// Bounded by the number of running commands and jobs; each entry is freed when its command or
/// job ends ([`GroupSlot`] drops, or the job's supervisor finishes). Once [`Self::shutdown`] has
/// run the set is closed: a group registered after it (a spawn that raced the shutdown) gets the
/// same decision at once instead of escaping it.
pub(crate) struct Groups {
    set: Mutex<GroupSet>,
    /// Whether a ledger keeps the jobs across this server ([`crate::Options::state_dir`]): the
    /// kernel's `recorded`.
    recorded: bool,
}

#[derive(Default)]
struct GroupSet {
    live: BTreeMap<Pg, job_kernel::Kind>,
    /// Set once the shutdown has begun: why.
    closed: Option<job_kernel::Stop>,
}

impl Groups {
    pub fn new(recorded: bool) -> Self {
        Self {
            set: Mutex::default(),
            recorded,
        }
    }

    /// What a shutdown for `stop` does to a group of this kind (S3 to S6).
    pub fn at_shutdown(
        &self,
        kind: job_kernel::Kind,
        stop: job_kernel::Stop,
    ) -> job_kernel::Shutdown {
        job_kernel::shutdown_of(kind, self.recorded, stop)
    }

    pub fn insert(&self, pg: Pg, kind: job_kernel::Kind) {
        let mut g = locked(&self.set);
        if let Some(stop) = g.closed {
            drop(g);
            if self.at_shutdown(kind, stop).signal {
                kill_group(pg);
            }
        } else {
            g.live.insert(pg, kind);
        }
    }

    pub fn remove(&self, pg: Pg) {
        locked(&self.set).live.remove(&pg);
    }

    /// Decide each registered group's fate ([`job_kernel::shutdown_of`]): SIGKILL the ones it says
    /// to, leave the rest running (a recorded job: the next execd adopts it), forget them all, and
    /// close the set. How many it killed.
    pub fn shutdown(&self, stop: job_kernel::Stop) -> usize {
        let all = {
            let mut g = locked(&self.set);
            g.closed = Some(stop);
            std::mem::take(&mut g.live)
        };
        let mut killed = 0;
        for (&pg, &kind) in &all {
            if self.at_shutdown(kind, stop).signal {
                kill_group(pg);
                killed += 1;
            }
        }
        killed
    }
}

/// Run `f`, which starts a process and waits for that one to end, while this process adopts no
/// orphan, so what the process left is adopted by whoever is above. Only before any command has been
/// started: an orphan of one would be lost to execd.
pub(crate) fn without_subreaping(f: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    if !SUBREAPER.load(Ordering::Relaxed) {
        return f();
    }
    nix::sys::prctl::set_child_subreaper(false).map_err(io::Error::from)?;
    let r = f();
    let back = nix::sys::prctl::set_child_subreaper(true).map_err(io::Error::from);
    r.and(back)
}

/// Make this process the subreaper of its descendants: a process that loses its parent is adopted
/// by execd rather than by the host's init, and the reaper collects it. Meant for the binary; an
/// embedding test harness has no business changing its process's reaping.
pub fn become_subreaper() -> io::Result<()> {
    nix::sys::prctl::set_child_subreaper(true).map_err(io::Error::from)?;
    SUBREAPER.store(true, Ordering::Relaxed);
    Ok(())
}

/// Tells waiters that a pass collected something. A counter, so a waiter that subscribed before the
/// pass sees it whenever it next looks.
fn reaped() -> &'static watch::Sender<u64> {
    static TX: OnceLock<watch::Sender<u64>> = OnceLock::new();
    TX.get_or_init(|| watch::channel(0).0)
}

/// An orphan was collected by a process that is not this one (the output keeper, for a job it
/// started): wake who waits for a group to empty.
pub(crate) fn orphan_reaped() {
    reaped().send_modify(|v| *v += 1);
}

/// Stop holding `pg` if it is gone: its last member was collected by another process than this one,
/// so no pass of the reaper may come to free it (J11).
pub(crate) fn free_if_gone(pg: Pg) {
    let _exclusive = REAPING
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !group_exists(pg.id)
        && let Some(h) = held_groups().as_mut()
    {
        h.freed(pg.id);
    }
}

/// One pass of the reaper: collect what has exited and hand each status to its waiter. How many
/// children it collected.
/// `orphans`: no spawn is under way ([`BIRTHS`]), so a child that is not in [`CHILDREN`] is nobody's.
fn sweep(orphans: bool) -> usize {
    let mut delivered = Vec::new();
    let mut n = 0;
    {
        let _exclusive = REAPING
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut table = children();
        let table = table.as_mut();
        let Some(table) = table else { return 0 };
        let owned: Vec<u32> = table.keys().copied().collect();
        let mut take = |status: WaitStatus| {
            let (pid, st) = match status {
                WaitStatus::Exited(pid, code) => (pid, ExitStatus::from_raw((code & 0xff) << 8)),
                WaitStatus::Signaled(pid, sig, core) => (
                    pid,
                    ExitStatus::from_raw(sig as i32 | if core { 0x80 } else { 0 }),
                ),
                _ => return false,
            };
            n += 1;
            if let Some(tx) = u32::try_from(pid.as_raw())
                .ok()
                .and_then(|p| table.remove(&p))
            {
                delivered.push((tx, st));
            }
            true
        };
        if orphans && SUBREAPER.load(Ordering::Relaxed) {
            // Every child, execd's commands and the orphans it adopted alike.
            loop {
                match waitpid(None, Some(WaitPidFlag::WNOHANG)) {
                    Ok(WaitStatus::StillAlive) | Err(Errno::ECHILD) => break,
                    Err(Errno::EINTR) => {}
                    Ok(st) => {
                        take(st);
                    }
                    Err(_) => break,
                }
            }
        } else {
            // Only what execd spawned: the host may own other children.
            for pid in owned {
                // A pid that is not an i32 cannot be one of ours; 0 would wait on any child.
                let Ok(raw) = i32::try_from(pid) else {
                    continue;
                };
                if let Ok(st) = waitpid(Pid::from_raw(raw), Some(WaitPidFlag::WNOHANG)) {
                    take(st);
                }
            }
        }
        if n > 0 {
            // A group's number is free once its last member is collected: stop holding every group
            // that is gone, before the exclusion ends, so no signal can name it afterwards (J11).
            if let Some(h) = held_groups().as_mut() {
                for g in h.numbers() {
                    if !group_exists(g) {
                        h.freed(g);
                    }
                }
            }
        }
    }
    for (tx, st) in delivered {
        let _ = tx.send(st);
    }
    if n > 0 {
        reaped().send_modify(|v| *v += 1);
    }
    n
}

/// Start the reaper: one pass now and one after every `SIGCHLD`, until `stop`. The signal is
/// registered before this returns, so no exit that follows it is missed; signals that arrive during
/// a pass coalesce into the next one.
pub(crate) fn start_reaper(
    stop: tokio_util::sync::CancellationToken,
) -> io::Result<tokio::task::JoinHandle<()>> {
    let mut sigchld = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::child())?;
    Ok(tokio::spawn(async move {
        // Since when a pass has left the orphans for later.
        let mut owed: Option<tokio::time::Instant> = None;
        loop {
            // Said before the second look: a spawn that ends after it sees it, and wakes this task.
            let quiet = BIRTHS.try_write().or_else(|_| {
                OWED.store(true, Ordering::SeqCst);
                BIRTHS.try_write()
            });
            if quiet.is_ok() {
                OWED.store(false, Ordering::SeqCst);
            }
            match quiet {
                Ok(_quiet) => {
                    sweep(true);
                    owed = None;
                }
                Err(_) => {
                    sweep(false);
                    let since = owed.get_or_insert_with(tokio::time::Instant::now);
                    if since.elapsed() >= ORPHANS_WAIT {
                        // Spawns have overlapped all along: hold new ones back until those under way
                        // are over. Given up on if one of them is stuck.
                        if let Ok(_quiet) = tokio::time::timeout(ORPHANS_WAIT, BIRTHS.write()).await
                        {
                            sweep(true);
                        }
                        owed = None;
                    }
                }
            }
            tokio::select! {
                _ = sigchld.recv() => {}
                () = BORN.notified() => {}
                () = stop.cancelled() => return,
            }
        }
    }))
}

/// Why a waiter woke.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Wake {
    /// The reaper collected something.
    Exit,
    /// The slow tick: look even though nothing was collected.
    Tick,
}

/// Wake-ups for a task that waits for a process group to empty.
///
/// When the last member of a group exits, execd collects it (it is its child, or its adopted
/// orphan), and the reaper says so; a waiter sleeps until then and re-checks, with no timer running.
/// The case no collection covers is a last member that is a zombie whose live parent is neither
/// execd nor in the group; for that there is the slow tick, [`GROUP_FALLBACK`], at which the
/// waiter reads `/proc`. A host without the subreaper gets the tick every 50 ms, because its
/// orphans go to init and nothing tells execd that they exited. Create one before the first check,
/// so an exit that races the check is kept.
pub(crate) struct ChildEvents {
    collected: watch::Receiver<u64>,
    /// When the next look is due whatever is collected. Kept between waits: a waiter that also wakes for output or a
    /// heartbeat drops its wait each time, and would otherwise put the look off for ever.
    tick: tokio::time::Instant,
}

/// How long a waiter sleeps without a collection before it looks anyway: as long as a heartbeat,
/// the delay the protocol already tolerates for a silent stream, and rare enough to cost nothing.
pub(crate) const GROUP_FALLBACK: Duration = Duration::from_secs(5);

/// What a job's supervisor waits on between looks: a fenced job's cgroup events (the kernel says
/// when it empties; nothing is scanned), else the reaper's collections.
pub(crate) enum Waiter {
    Children(ChildEvents),
    Cgroup(fence::Watch),
}

impl Waiter {
    /// Create one before the first check, so a change that races the check is kept.
    pub fn new(hub: &Arc<crate::watch::Hub>, mark: &str) -> Self {
        match fence::of(mark) {
            Some(f) => Self::Cgroup(fence::Watch::new(hub, f)),
            None => Self::Children(ChildEvents::new()),
        }
    }

    pub async fn next(&mut self) -> Wake {
        match self {
            Self::Children(c) => c.next().await,
            Self::Cgroup(w) => w.next().await,
        }
    }
}

impl ChildEvents {
    pub fn new() -> Self {
        Self {
            collected: reaped().subscribe(),
            tick: tokio::time::Instant::now() + Self::every(),
        }
    }

    fn every() -> Duration {
        if SUBREAPER.load(Ordering::Relaxed) {
            GROUP_FALLBACK
        } else {
            Duration::from_millis(50)
        }
    }

    pub async fn next(&mut self) -> Wake {
        tokio::select! {
            biased;
            () = tokio::time::sleep_until(self.tick) => {}
            Ok(()) = self.collected.changed(), if SUBREAPER.load(Ordering::Relaxed) => return Wake::Exit,
        }
        self.tick = tokio::time::Instant::now() + Self::every();
        Wake::Tick
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    /// One test forks at a time: a script written for another test's exec is still open for writing
    /// in a forked child until it execs (`ETXTBSY`).
    static FORKS: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn forking() -> std::sync::MutexGuard<'static, ()> {
        FORKS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    use super::*;
    use std::os::unix::process::CommandExt as _;

    /// The reaper sees the `SIGCHLD` of a child it does not know yet, and leaves it: the end of its
    /// spawn, which registers it, wakes the reaper again.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // One thread, and `forking` is for other tests' threads.
    #[allow(clippy::zombie_processes)] // The reaper collects it: that is the test.
    async fn a_child_that_exits_before_it_is_registered_is_collected_at_once() {
        let _forking = forking();
        let stop = tokio_util::sync::CancellationToken::new();
        let reaper = start_reaper(stop.clone()).unwrap();
        let birth = Birth(Some(BIRTHS.read().await));
        let child = std::process::Command::new("true")
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = child.id();
        while stat(pid).map(|(s, _, _)| s) != Some('Z') {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // The pass for its signal is over.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (exit, _) = register(pid, i32::try_from(pid).unwrap());
        drop(birth);
        let status = tokio::time::timeout(Duration::from_secs(2), exit).await;
        assert!(status.expect("not collected").unwrap().success());
        stop.cancel();
        reaper.await.unwrap();
    }

    /// A zombie is in the group for `kill(-pgid, 0)` and not for the spec: its group is empty.
    #[test]
    fn a_zombie_is_not_a_live_member() {
        let _forking = forking();
        let mut leader = std::process::Command::new("true");
        leader.process_group(0);
        let mut child = leader.spawn().unwrap();
        let pgid = child.id() as i32;
        // Exited, not yet waited for: a zombie.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while stat(child.id()).map(|(s, _, _)| s) != Some('Z') {
            assert!(
                std::time::Instant::now() < deadline,
                "never became a zombie"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            group_exists(pgid),
            "the zombie still holds the group for kill(2)"
        );
        assert!(live_members(pgid).is_empty());
        child.wait().unwrap();
        assert!(!group_exists(pgid));
    }

    #[test]
    fn a_live_process_is_a_member_and_a_kill_removes_it() {
        let _forking = forking();
        let mut sleeper = std::process::Command::new("sleep");
        sleeper.arg("30").process_group(0);
        let mut child = sleeper.spawn().unwrap();
        let pgid = child.id() as i32;
        // Not through `spawn`, so held by hand, as a spawn would.
        let pg = Pg { id: pgid, sp: 0 };
        if let Some(h) = held_groups().as_mut() {
            h.insert(pgid, 0);
        }
        assert_eq!(live_members(pgid), vec![child.id()]);
        kill_group(pg);
        child.wait().unwrap();
        assert!(live_members(pgid).is_empty());
        // A group that is gone is not an error, and nothing outside a real group is ever signalled.
        // The reaper has not run in this test, so the number is still held: free it as a pass does.
        if let Some(h) = held_groups().as_mut() {
            h.freed(pgid);
        }
        kill_group(pg);
        for id in [0, 1] {
            kill_group(Pg { id, sp: 0 });
        }
    }

    /// J11 on the real reaper: a group is held from its spawn until the pass that collects its last
    /// member, and a signal by number after that pass reaches nothing (its number is any process's).
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // One thread, and `forking` is for other tests' threads.
    async fn a_group_is_held_until_the_reaper_collects_it_and_never_signalled_after() {
        let _forking = forking();
        let held_now = |pg: Pg| {
            // Under the exclusion that keeps the reaper out, as a signal checks it.
            let _no_reaping = no_reaping();
            held_groups()
                .as_ref()
                .is_some_and(|h| job_kernel::may_deliver(h, pg.id, pg.sp))
        };
        let mut cmd = std::process::Command::new("sleep");
        cmd.arg("30");
        let proc = spawn(
            &mut cmd,
            fence::Base::open(None, false).unwrap().join(None).unwrap(),
        )
        .await
        .unwrap();
        let pgid = proc.pgid;
        let pg = proc.pg();
        assert!(held_now(pg), "a spawned group is held");
        kill_group(pg);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while held_now(pg) {
            sweep(true);
            assert!(
                std::time::Instant::now() < deadline,
                "the group was never freed"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!group_exists(pgid), "freed means the number is free");
        // A signal now names a number that is not ours: refused, whatever the number holds.
        assert!(signal_job(pg, "no-such-mark", Signal::SIGKILL));
        kill_group(pg);
        // The number taken by a later spawn is not the earlier one's group: its signal is refused.
        if let Some(h) = held_groups().as_mut() {
            h.insert(pgid, pg.sp + 1_000_000);
        }
        assert!(!held_now(pg));
        if let Some(h) = held_groups().as_mut() {
            h.freed(pgid);
        }
        // A live group at a number this spawn does not hold (a reused one): neither sender reaches it.
        let mut other = std::process::Command::new("sleep");
        other.arg("30").process_group(0);
        let mut other = other.spawn().unwrap();
        let stale = Pg {
            id: other.id() as i32,
            sp: pg.sp,
        };
        kill_group(stale);
        assert!(signal_job(stale, "no-such-mark", Signal::SIGKILL));
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            other.try_wait().unwrap().is_none(),
            "a group not held was signalled"
        );
        other.kill().unwrap();
        other.wait().unwrap();
    }

    #[test]
    fn the_pipe_capacity_is_the_kernels_number() {
        let _forking = forking();
        let mut c = std::process::Command::new("true");
        c.stdout(std::process::Stdio::piped());
        let mut child = c.spawn().unwrap();
        let out = child.stdout.take().unwrap();
        // Whatever the kernel gave this pipe (64 KiB, or one page once the user's pipes exceed
        // `pipe-user-pages-soft`), never a constant.
        let given = nix::fcntl::fcntl(&out, nix::fcntl::FcntlArg::F_GETPIPE_SZ).unwrap();
        assert_eq!(pipe_capacity(&out), usize::try_from(given).unwrap());
        // And after the size is changed, the new number.
        if nix::fcntl::fcntl(&out, nix::fcntl::FcntlArg::F_SETPIPE_SZ(128 * 1024)).is_ok() {
            assert_eq!(pipe_capacity(&out), 128 * 1024);
        }
        child.wait().unwrap();
    }

    #[test]
    fn a_comm_that_is_not_text_still_parses() {
        // `pid (comm) state ppid pgrp`. The name holds a raw byte, a space, and a parenthesis;
        // the split is the last `)`.
        let mut text = b"12 (".to_vec();
        text.push(0xff);
        text.extend_from_slice(b" a)b) R 7 99 1");
        assert!(std::str::from_utf8(&text).is_err());
        assert_eq!(parse_stat(&text), Some(('R', 7, 99)));
        assert_eq!(parse_stat(b"no parenthesis here"), None);
    }

    /// A live member whose `comm` is a raw byte still shows up in the scan. A parent cannot write
    /// another process's `comm`, so the byte is the executable's own name.
    #[test]
    fn a_comm_that_is_not_text_is_still_a_live_member() {
        let _forking = forking();
        use std::os::unix::ffi::OsStringExt as _;
        use std::os::unix::fs::PermissionsExt as _;
        // A script named by the raw byte. The kernel takes `comm` from the file name, and the shell
        // stays alive as the process: it runs `sleep` as a child rather than in its place. Copying
        // `/bin/sleep` would not do: a multi-call binary (busybox, uutils) picks its applet from
        // this name and exits.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(std::ffi::OsString::from_vec(vec![0xff]));
        std::fs::write(&path, "#!/bin/sh\nsleep 30\nexit 0\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut cmd = std::process::Command::new(&path);
        cmd.process_group(0);
        let mut child = cmd.spawn().unwrap();
        let pid = child.id();
        let kill = KillOnDrop(&mut child);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let stat_path = format!("/proc/{pid}/stat");
        loop {
            let text = std::fs::read(&stat_path).unwrap_or_default();
            if text.contains(&0xff) {
                assert!(std::str::from_utf8(&text).is_err());
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the raw comm never appeared: {text:?}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            live_members(pid as i32).contains(&pid),
            "a non-text comm was skipped"
        );
        drop(kill);
    }

    /// Kill the group and wait, including when the assertion above fails.
    struct KillOnDrop<'a>(&'a mut std::process::Child);

    impl Drop for KillOnDrop<'_> {
        fn drop(&mut self) {
            // The group, not only the child: the script's `sleep` is still running in it.
            let _ = killpg(Pid::from_raw(self.0.id() as i32), Signal::SIGKILL);
            let _ = self.0.wait();
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod pass_tests {
    use super::{Ending, JOB_MARK_ENV, with_live};
    use std::os::unix::process::CommandExt as _;

    /// `sleep` leading a group of its own with `mark`, once its environment can be read: `spawn` returns when
    /// the child lets go of this process's memory, a moment before its own environment is in place.
    fn marked(mark: &str) -> std::process::Child {
        let child = std::process::Command::new("sleep")
            .arg("30")
            .env(JOB_MARK_ENV, mark)
            .process_group(0)
            .spawn()
            .unwrap();
        let environ = format!("/proc/{}/environ", child.id());
        while !std::fs::read(&environ)
            .unwrap()
            .windows(mark.len())
            .any(|w| w == mark.as_bytes())
        {
            std::thread::yield_now();
        }
        child
    }

    /// One pass answers each job by its own group and its own mark, and no other job's.
    #[test]
    fn one_pass_answers_every_job_asked() {
        let mut children = [marked("pass-by-group"), marked("pass-by-mark")];
        let asked = |pgid, mark: &str| Ending {
            pgid,
            mark: mark.to_string(),
            tx: tokio::sync::oneshot::channel().0,
        };
        // Groups no process is in: above the kernel's highest pid.
        let group = i32::try_from(children[0].id()).unwrap();
        let live = with_live(
            "/proc",
            &[
                asked(group, "pass-nobody-1"),
                asked(i32::MAX, "pass-by-mark"),
                asked(i32::MAX - 1, "pass-nobody-2"),
            ],
        );
        for child in &mut children {
            child.kill().unwrap();
            child.wait().unwrap();
        }
        assert_eq!(live.unwrap(), [true, true, false]);
    }

    /// Two who ask about one live job (its supervisor and a stop, or a caller that asked again) are both told.
    #[test]
    fn every_asker_of_a_job_is_answered() {
        let mut child = marked("pass-twice");
        let group = i32::try_from(child.id()).unwrap();
        let asked = |pgid, mark: &str| Ending {
            pgid,
            mark: mark.to_string(),
            tx: tokio::sync::oneshot::channel().0,
        };
        // By group, then by mark.
        let by_group = with_live(
            "/proc",
            &[asked(group, "pass-nobody-3"), asked(group, "pass-nobody-3")],
        );
        let by_mark = with_live(
            "/proc",
            &[asked(i32::MAX, "pass-twice"), asked(i32::MAX, "pass-twice")],
        );
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(by_group.unwrap(), [true; 2]);
        assert_eq!(by_mark.unwrap(), [true; 2]);
    }

    /// A process table that cannot be read ends no job.
    #[test]
    fn an_unread_process_table_ends_no_job() {
        let asked = Ending {
            pgid: i32::MAX,
            mark: "pass-unread".to_string(),
            tx: tokio::sync::oneshot::channel().0,
        };
        assert_eq!(with_live("/proc/no-such", &[asked]), None);
    }
}

#[cfg(test)]
mod mark_tests {
    use super::new_job_mark;

    /// A mark ends in its server's job counter, so one server makes no mark twice. What is kept by a
    /// mark's name rests on it (`fence.rs`, the cgroups still to remove).
    #[test]
    fn a_mark_ends_in_its_counter() {
        for seq in [0, 1, 0x10, u64::MAX] {
            assert_eq!(new_job_mark(seq)[16..], format!("{seq:x}"));
        }
    }
}
