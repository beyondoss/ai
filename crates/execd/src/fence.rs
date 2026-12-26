//! A job's cgroup: the fence that makes every process the job starts the job's, wherever it goes.
//!
//! A job used to be its process group plus every process whose environment carried its mark; what
//! left the group and cleared its environment (`setsid env -i cmd`, `sudo`) was invisible to a
//! kill, to the survivors a kill reports and to the job's end. A cgroup does not depend on what a
//! process does: the child is born in it ([`execd_cgroup::enter_on_spawn`]), and its descendants
//! stay in it.
//!
//! **Layout.** Each job gets `<base>/job-<owner>-<mark>`, with `<base>` the cgroup execd was told to
//! start everything under (`Options::cgroup_parent`), else its own (`/proc/self/cgroup`), and `<owner>` the server's ledger (so a restart finds its own, and no
//! other execd's). The fence needs no controller on these children: membership, `cgroup.kill` and
//! `cgroup.events` are core files. The limits of the cgroup above (the sandbox's workload cgroup)
//! cover every job.
//!
//! **Out of memory.** Where `memory` is on for the children of `<base>` ([`Base::open`]), each has a
//! `memory.events`, and what the kernel killed in it is told of its job ([`oom_killed`]). A cgroup whose
//! children have that controller can hold no process itself, so under a named parent what has no cgroup
//! of its own goes in one that execd makes there ([`SHARED`]), never in the parent.
//!
//! **What decides** is `job_kernel::fence` (Verus, F1 to F7); this module reads and writes the
//! files and reports what it saw.
//!
//! **Everything execd starts** takes a [`Join`] from [`Base::join`]: its job's cgroup, else the
//! named parent's [`SHARED`]. A terminal's keeper belongs in its job's cgroup: the job's kill must reach it and
//! the session it starts, and it is the job's work, not execd's.
//!
//! **Not fenced.** Where a cgroup cannot be made (a read-only or missing cgroupfs, no delegation,
//! a kernel without `cgroup.kill`), the job is unfenced, says so (`fenced: false`), and keeps the
//! group-plus-mark membership; the reason is logged once per process.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use crate::watch::Wake;
use nix::sys::inotify::WatchDescriptor;
use tokio::sync::oneshot;

use crate::fault::{self, At, Who};
use crate::job_kernel::fence as kernel;
use crate::proc::{self, Spare, locked};

/// Where cgroupfs is mounted.
const ROOT: &str = "/sys/fs/cgroup";

/// One job's cgroup.
pub(crate) struct Fence {
    dir: PathBuf,
    /// Woken when `cgroup.events` changes.
    changed: Arc<Wake>,
    /// The pid of a terminal's keeper, which is born in the cgroup (so a kill reaches it) but is execd's,
    /// not a process of the job: a signal to the job's processes skips it (0: none). The keeper is what
    /// tells execd how the shell ended, so a `SIGINT` that killed it would end the job with no status.
    keeper: std::sync::atomic::AtomicI32,
    /// The kills the kernel had counted in it when it was given to its job: a kept one has had others.
    oom_before: AtomicU64,
}

fn registry() -> &'static Mutex<HashMap<String, Arc<Fence>>> {
    static R: OnceLock<Mutex<HashMap<String, Arc<Fence>>>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The `cgroup2` filesystem's magic (`statfs`).
const CGROUP2: i64 = 0x6367_7270;

/// Where a server puts everything it starts: the cgroup it was told to
/// ([`crate::Options::cgroup_parent`]), else its own. Jobs' cgroups are made under it, and what has
/// none of its own joins [`SHARED`] in the named one. The only maker of a [`Join`], which every spawn takes
/// (`crate::proc`), so no process execd starts can be left out.
pub(crate) struct Base {
    dir: Result<PathBuf, String>,
    named: bool,
    /// execd's `oom_score_adj` is below 0 (its deployment protects it): every child's goes back to 0.
    reset_oom: bool,
    /// Empty cgroups of finished one-shot commands, kept to be lent again: making and removing a
    /// cgroup per command costs more than the command (`mkdir` and `rmdir` of a cgroup are the slow
    /// calls).
    pool: Mutex<Vec<Arc<Fence>>>,
}

/// What a child does before it execs: write itself into a `cgroup.procs`, and give up the OOM
/// protection it inherited. Made by [`Base::join`], and by the probe of a named parent.
pub(crate) struct Join {
    pub(crate) procs: Option<fs::File>,
    pub(crate) reset_oom: bool,
}

impl Base {
    /// `named`: the cgroup everything is started under. It must be a `cgroup2` directory that this
    /// process can make cgroups under and move a child into those, or this is an error: execd never runs a
    /// command outside a cgroup it was told to use. `None`: execd's own, read from
    /// `/proc/self/cgroup`, where a failure leaves jobs unfenced.
    ///
    /// `memory`: have the kernel count memory for each cgroup made under `named`
    /// ([`crate::Options::cgroup_memory`]). A parent that refuses it is used without.
    pub fn open(named: Option<&Path>, memory: bool) -> io::Result<Self> {
        let dir = match named {
            Some(d) => {
                probe(d).map_err(|why| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("cannot use the cgroup {}: {why}", d.display()),
                    )
                })?;
                if memory
                    && let Err(e) = fault::io(At::CgroupMemory, Who::Path(d), || {
                        fs::write(d.join("cgroup.subtree_control"), "+memory")
                    })
                {
                    crate::log_warn!(
                        "commands and jobs do not say whether they ran out of memory: cannot turn on the memory controller under {}: {e}",
                        d.display()
                    );
                }
                Ok(d.to_path_buf())
            }
            None => own(),
        };
        let reset_oom = !cfg!(feature = "mut_oom_score_inherited")
            && fs::read_to_string("/proc/self/oom_score_adj")
                .ok()
                .and_then(|t| t.trim().parse::<i32>().ok())
                .is_some_and(|v| v < 0);
        Ok(Self {
            dir,
            named: named.is_some(),
            reset_oom,
            pool: Mutex::new(Vec::new()),
        })
    }

    /// What a child is to join: `fence`'s cgroup, else the named parent's [`SHARED`], else nothing. An error is a
    /// spawn that must not happen.
    pub fn join(&self, fence: Option<&Fence>) -> io::Result<Join> {
        let procs = match (fence, &self.dir) {
            (Some(f), _) => Some(procs_of(&f.dir)?),
            (None, Ok(dir)) if self.named && !cfg!(feature = "mut_unfenced_left_outside") => {
                Some(procs_of(&dir.join(SHARED))?)
            }
            _ => None,
        };
        Ok(Join {
            procs,
            reset_oom: self.reset_oom,
        })
    }
}

/// `cgroup.procs` of `dir`, open for a child to write itself into.
fn procs_of(dir: &Path) -> io::Result<fs::File> {
    fs::OpenOptions::new()
        .write(true)
        .open(dir.join("cgroup.procs"))
}

/// execd's own cgroup directory.
fn own() -> Result<PathBuf, String> {
    let text = fs::read_to_string("/proc/self/cgroup")
        .map_err(|e| format!("cannot read /proc/self/cgroup: {e}"))?;
    let rel = text
        .lines()
        .find_map(|l| l.strip_prefix("0::"))
        .ok_or_else(|| "no cgroup v2 hierarchy".to_string())?;
    let rel = rel.trim_end_matches(" (deleted)").trim_start_matches('/');
    Ok(Path::new(ROOT).join(rel))
}

/// The cgroup under a named parent for what has none of its own: the file and archive helpers, and a command
/// or a job that could not be fenced. Made once ([`probe`]) and left there, for the next execd too.
const SHARED: &str = "execd-shared";

/// The name of a probe's cgroup, before its execd's pid.
const PROBE: &str = "execd-probe-";

/// Remove the probes of execds that are gone: one that could not remove its own stopped there, and
/// nothing else would.
fn sweep_probes(dir: &Path) {
    if cfg!(feature = "mut_probe_left_behind") {
        return;
    }
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let gone = entry
            .file_name()
            .to_str()
            .and_then(|n| n.strip_prefix(PROBE)?.parse::<u32>().ok())
            .is_some_and(|pid| !Path::new("/proc").join(pid.to_string()).exists());
        let path = entry.path();
        if gone
            && let Err(e) = fault::io(At::CgroupRmdir, Who::Path(&path), || fs::remove_dir(&path))
        {
            crate::log_warn!("cannot remove a stale cgroup {}: {e}", path.display());
        }
    }
}

/// Whether the named parent can be used: a `cgroup2` directory, where a cgroup with the files a
/// fence needs can be made, and [`SHARED`], which a child can move into.
fn probe(dir: &Path) -> Result<(), String> {
    if !dir.is_absolute() {
        return Err("not an absolute path".into());
    }
    let kind = nix::sys::statfs::statfs(dir)
        .map_err(|e| format!("statfs: {e}"))?
        .filesystem_type();
    #[allow(clippy::unnecessary_cast)] // `f_type`'s width differs by target and libc.
    if kind.0 as i64 != CGROUP2 {
        return Err("not on a cgroup2 filesystem".into());
    }
    sweep_probes(dir);
    let child = dir.join(format!("{PROBE}{}", std::process::id()));
    match fault::io(At::CgroupMkdir, Who::Path(&child), || {
        fs::create_dir(&child)
    }) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(format!("cannot make a cgroup under it: {e}")),
    }
    let missing = ["cgroup.procs", "cgroup.kill", "cgroup.events"]
        .into_iter()
        .find(|f| !child.join(f).exists());
    if let Err(e) = fault::io(At::CgroupRmdir, Who::Path(&child), || {
        fs::remove_dir(&child)
    }) {
        return Err(format!("cannot remove a cgroup under it: {e}"));
    }
    if let Some(f) = missing {
        return Err(format!("{f} is missing from a cgroup under it"));
    }
    let shared = dir.join(SHARED);
    match fault::io(At::CgroupMkdir, Who::Path(&shared), || {
        fs::create_dir(&shared)
    }) {
        Err(e) if e.kind() != io::ErrorKind::AlreadyExists => {
            return Err(format!("cannot make {SHARED} under it: {e}"));
        }
        _ => {}
    }
    let procs = procs_of(&shared).map_err(|e| format!("cannot open cgroup.procs: {e}"))?;
    crate::proc::probe_join(&Join {
        procs: Some(procs),
        reset_oom: false,
    })
    .map_err(|e| format!("a process cannot move into a cgroup under it: {e}"))
}

/// Who a server's job cgroups belong to: a hash of its state directory, so a restarted execd finds
/// its own (and sweeps only its own), and a server with no ledger names nothing a restart looks for.
pub(crate) fn owner(state_dir: Option<&Path>) -> String {
    let Some(dir) = state_dir else {
        return "n".to_string();
    };
    // FNV-1a: stable across runs and builds, which `DefaultHasher` is not promised to be.
    let h = dir
        .as_os_str()
        .as_encoded_bytes()
        .iter()
        .fold(0xcbf2_9ce4_8422_2325_u64, |h, &b| {
            (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
        });
    format!("{h:016x}")
}

/// The directory name of a job's cgroup.
fn name(owner: &str, mark: &str) -> String {
    format!("job-{owner}-{mark}")
}

/// Why a job could not be fenced, logged once per process: a box that cannot make cgroups says so
/// at its first job, not at every one.
fn note_unfenced(why: &str) {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        crate::log_warn!("jobs are not fenced by a cgroup: {why}; a job is its group and the processes carrying its mark");
    });
}

fn io_why(what: &str, e: &io::Error) -> String {
    format!("{what}: {e}")
}

impl Base {
    /// Make the cgroup of the job `mark` and register it. `Err`: why there is none, and the job runs
    /// unfenced.
    pub fn create(&self, owner: &str, mark: &str) -> Result<Arc<Fence>, String> {
        let made = (|| {
            let base = self.dir.as_ref().map_err(String::clone)?;
            let dir = base.join(name(owner, mark));
            match fault::io(At::CgroupMkdir, Who::Path(&dir), || fs::create_dir(&dir)) {
                Ok(()) => {}
                // A retry of a start whose cgroup is there: the same job's.
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(io_why(&format!("cannot make {}", dir.display()), &e)),
            }
            for f in ["cgroup.procs", "cgroup.kill", "cgroup.events"] {
                if !dir.join(f).exists() {
                    let _ = fault::io(At::CgroupRmdir, Who::Path(&dir), || fs::remove_dir(&dir));
                    return Err(format!("{f} is missing from {}", dir.display()));
                }
            }
            Ok(Arc::new(Fence {
                dir,
                changed: Arc::new(Wake::default()),
                keeper: std::sync::atomic::AtomicI32::new(0),
                oom_before: AtomicU64::new(0),
            }))
        })();
        match made {
            Ok(f) => {
                locked(registry()).insert(mark.to_string(), f.clone());
                Ok(f)
            }
            Err(why) => {
                note_unfenced(&why);
                Err(why)
            }
        }
    }

    /// A kept empty cgroup for the one-shot command `mark`, if there is one; else it is made
    /// ([`Base::create_aside`]).
    pub fn kept(&self, mark: &str) -> Option<Arc<Fence>> {
        let f = locked(&self.pool).pop()?;
        locked(registry()).insert(mark.to_string(), f.clone());
        Some(f)
    }

    /// [`Base::create`] on the cgroup thread ([`Spare::Cgroup`]): `mkdir` waits on the kernel's cgroup lock. A
    /// caller that has left by the time it is made looked for it to release and found none: it is removed here.
    /// `None`: none was made.
    pub async fn create_aside(self: &Arc<Self>, owner: String, mark: String) -> Option<Arc<Fence>> {
        let (tx, rx) = oneshot::channel();
        let base = self.clone();
        let work = fault::context::carried_fn(move || {
            if tx.send(base.create(&owner, &mark).ok()).is_err() {
                release_now(&mark);
            }
        });
        proc::on_spare(Spare::Cgroup, Box::new(work));
        rx.await.ok().flatten()
    }

    /// The one-shot command `mark` is over. A cgroup the kernel says is empty goes back to the pool, with the
    /// kills counted in it so far; one that is not, or whose count cannot be read, has its members killed and
    /// is removed, so nothing a command left, nor a kill of it, is ever lent on.
    pub fn give_back(&self, mark: &str) {
        let f = locked(registry()).remove(mark);
        let Some(f) = f else { return };
        if f.empty()
            && let Ok(kills) = f.oom_kills()
        {
            f.oom_before.store(kills.unwrap_or(0), Ordering::Relaxed);
            let mut pool = locked(&self.pool);
            if pool.len() < POOL_MAX {
                pool.push(f);
                return;
            }
        }
        drop(f.retire(mark));
    }
}

/// How many empty cgroups a server keeps: the commands it runs at once, in the common case.
const POOL_MAX: usize = 16;

/// The job's cgroup, if it has one that is up.
pub(crate) fn of(mark: &str) -> Option<Arc<Fence>> {
    locked(registry()).get(mark).cloned()
}

/// Whether the job `mark` ran out of memory so far: the kernel killed a process in its cgroup. Asked at its end,
/// before its cgroup is let go. `None`: that is not known (unfenced, or no memory controller there).
pub(crate) fn oom_killed(mark: &str) -> Option<bool> {
    let f = of(mark)?;
    let now = f.oom_kills().ok().flatten();
    kernel::oom_killed(f.oom_before.load(Ordering::Relaxed), now)
}

impl Base {
    /// Take hold of the cgroup a previous execd made for `mark` (a restart's adoption): `path` is what
    /// the ledger recorded. `None`: it is gone, or not one of ours, and the job is unfenced from here.
    pub fn adopt(&self, mark: &str, path: &str) -> Option<Arc<Fence>> {
        let dir = PathBuf::from(path);
        let ours = self
            .dir
            .as_ref()
            .ok()
            .is_some_and(|b| dir.parent() == Some(b.as_path()))
            && dir
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("job-") && n.ends_with(mark));
        if !ours || !dir.join("cgroup.procs").exists() {
            return None;
        }
        let f = Arc::new(Fence {
            dir,
            changed: Arc::new(Wake::default()),
            keeper: std::sync::atomic::AtomicI32::new(0),
            oom_before: AtomicU64::new(0),
        });
        locked(registry()).insert(mark.to_string(), f.clone());
        Some(f)
    }

    /// F5: at a restart, every job cgroup of this owner that the ledger did not give back (`adopted`:
    /// the marks that did come back) belongs to a job nobody can find. Its processes are killed and the
    /// directory removed.
    pub fn sweep_orphans(&self, owner: &str, adopted: &dyn Fn(&str) -> bool) -> usize {
        let Ok(base) = &self.dir else { return 0 };
        let Ok(rd) = fs::read_dir(base) else { return 0 };
        let prefix = format!("job-{owner}-");
        let mut killed = 0;
        for e in rd.flatten() {
            let fname = e.file_name();
            let Some(mark) = fname.to_str().and_then(|n| n.strip_prefix(&prefix)) else {
                continue;
            };
            if kernel::orphan_action(adopted(mark)) == kernel::Orphan::Kill {
                let f = Fence {
                    dir: e.path(),
                    changed: Arc::new(Wake::default()),
                    keeper: std::sync::atomic::AtomicI32::new(0),
                    oom_before: AtomicU64::new(0),
                };
                f.kill_and_remove(mark);
                killed += 1;
            }
        }
        killed
    }
}

impl Fence {
    /// Name the terminal keeper that rides this cgroup (see [`Fence::keeper`]).
    pub fn set_keeper(&self, pid: i32) {
        self.keeper.store(pid, std::sync::atomic::Ordering::Relaxed);
    }

    /// The keeper's pid, if the job is a terminal.
    pub fn keeper(&self) -> Option<u32> {
        u32::try_from(self.keeper.load(std::sync::atomic::Ordering::Relaxed))
            .ok()
            .filter(|&p| p > 0)
    }

    pub fn path(&self) -> String {
        self.dir.to_string_lossy().into_owned()
    }

    /// The pids in the cgroup now: zombies are not (a process leaves at its exit). `Err`: the list cannot be
    /// read, which says nothing of what is in it.
    pub fn members(&self) -> io::Result<Vec<u32>> {
        match fault::io(At::CgroupProcs, Who::Path(&self.dir), || {
            fs::read_to_string(self.dir.join("cgroup.procs"))
        }) {
            Ok(t) => Ok(t.lines().filter_map(|l| l.trim().parse().ok()).collect()),
            // A directory that is gone holds nothing.
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e),
        }
    }

    /// Whether the kernel says nothing lives in the cgroup (`populated 0`).
    pub fn empty(&self) -> bool {
        match fs::read_to_string(self.dir.join("cgroup.events")) {
            Ok(t) => t.lines().any(|l| l.trim() == "populated 0"),
            // A directory that is gone holds nothing.
            Err(e) => e.kind() == io::ErrorKind::NotFound,
        }
    }

    /// The processes the kernel has killed in the cgroup for want of memory, those of cgroups below it
    /// included. `None`: it does not count here (no memory controller).
    fn oom_kills(&self) -> io::Result<Option<u64>> {
        match fs::read_to_string(self.dir.join("memory.events")) {
            Ok(t) => Ok(t
                .lines()
                .find_map(|l| l.strip_prefix("oom_kill ")?.trim().parse().ok())),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// `SIGKILL` every process in the cgroup at once, and any that forks while it does.
    pub fn kill(&self) {
        match fault::io(At::CgroupKill, Who::Path(&self.dir), || {
            fs::write(self.dir.join("cgroup.kill"), b"1")
        }) {
            Ok(()) => {}
            // A cgroup that is gone holds nothing.
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => {
                crate::log_error!(
                    "cannot kill what runs in a job's cgroup dir={} error={e}",
                    self.dir.display()
                );
                self.kill_each();
            }
        }
    }

    /// Where the kernel refuses the cgroup's own kill: each member by its pid, and again for what forked
    /// meanwhile. An orphaned cgroup is nobody's to kill by any other road.
    fn kill_each(&self) {
        for _ in 0..KILL_PASSES {
            // A list that cannot be read is read again on the next pass.
            let Ok(members) = self.members() else {
                continue;
            };
            if members.is_empty() {
                return;
            }
            // 0 is a process outside our pid namespace: `kill(0)` would signal our own group. It stays a
            // member, so the cgroup is not taken for empty.
            for pid in members
                .into_iter()
                .filter_map(|p| i32::try_from(p).ok())
                .filter(|&p| p > 0)
            {
                // Already gone is as good.
                let _ = nix::sys::signal::kill(
                    nix::unistd::Pid::from_raw(pid),
                    nix::sys::signal::Signal::SIGKILL,
                );
            }
        }
    }

    /// [`Fence::kill_and_remove`] on the cgroup thread, after what was queued there before: both calls wait on the
    /// kernel's cgroup lock. The receiver answers when it is done.
    fn retire(self: Arc<Self>, mark: &str) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();
        let mark = mark.to_string();
        REMOVING.fetch_add(1, Ordering::SeqCst);
        let work = fault::context::carried_fn(move || {
            self.kill_and_remove(&mark);
            REMOVING.fetch_sub(1, Ordering::SeqCst);
            let _ = tx.send(());
        });
        proc::on_spare(Spare::Cgroup, Box::new(work));
        rx
    }

    /// Kill what is in the cgroup and remove it. Not on a thread that serves: [`Fence::retire`], or before anything
    /// is served. A busy one is waited for on a thread of its own, so the cgroup thread is not held by it.
    fn kill_and_remove(&self, mark: &str) {
        self.kill();
        // Gone at once, the usual case.
        if remove(&self.dir).is_ok() {
            LEFT.retry_aside();
            return;
        }
        // The kill is asynchronous: a directory with a dying member is busy for a moment.
        let (dir, owned) = (self.dir.clone(), mark.to_string());
        REMOVING.fetch_add(1, Ordering::SeqCst);
        let spawned = fault::io(At::CgroupThread, Who::Mark(mark), || {
            std::thread::Builder::new()
                .name("execd-rmdir".into())
                .stack_size(256 << 10)
                .spawn(move || {
                    wait_removed(&dir, &owned);
                    REMOVING.fetch_sub(1, Ordering::SeqCst);
                })
        });
        if let Err(e) = spawned {
            REMOVING.fetch_sub(1, Ordering::SeqCst);
            crate::log_warn!(
                "a job's cgroup is left for the next start: no thread to remove it mark={mark} dir={}: {e}",
                self.dir.display()
            );
        }
    }
}

/// How often [`Fence::kill_each`] reads the members again: a bound on a program that forks as fast as it is
/// killed.
const KILL_PASSES: u32 = 16;

/// Removals still waiting on their own threads.
static REMOVING: AtomicUsize = AtomicUsize::new(0);

/// How often, and how many times, a busy cgroup is retried: a second in all.
const REMOVE_EVERY: Duration = Duration::from_millis(5);
const REMOVE_TRIES: u32 = 200;

/// Cgroups that could not be removed, oldest first, each once. A few are tried again whenever another is
/// removed, so an execd that lives for weeks does not keep what one refused `rmdir` left. A path here is
/// never a later job's cgroup: the name ends in the job's mark, which holds its server's job counter
/// (`crate::proc::new_job_mark`), and the list ends with the process. The lock is never held across an
/// `rmdir`.
struct Left(Mutex<VecDeque<PathBuf>>);

/// The most kept. Past it the oldest is forgotten, and is found by the next start's [`Base::sweep_orphans`].
const LEFT_MAX: usize = 1024;

/// The most tried again at one removal.
const LEFT_TRIES: usize = 4;

static LEFT: Left = Left(Mutex::new(VecDeque::new()));

impl Left {
    fn put(&self, dir: PathBuf) {
        let forgotten = {
            let mut q = locked(&self.0);
            if q.contains(&dir) {
                return;
            }
            let full = (q.len() >= LEFT_MAX).then(|| q.pop_front()).flatten();
            q.push_back(dir);
            full
        };
        if let Some(old) = forgotten {
            static ONCE: std::sync::Once = std::sync::Once::new();
            ONCE.call_once(|| {
                crate::log_warn!(
                    "over {LEFT_MAX} cgroups could not be removed; the oldest, {}, and those after it wait for the next start",
                    old.display()
                );
            });
        }
    }

    /// The oldest few, taken off the list to be tried.
    fn take(&self) -> Vec<PathBuf> {
        if cfg!(feature = "mut_cgroup_left_for_good") {
            return Vec::new();
        }
        let mut q = locked(&self.0);
        let n = q.len().min(LEFT_TRIES);
        q.drain(..n).collect()
    }

    /// `rmdir` each, and put back what is refused again.
    fn retry(&self, batch: Vec<PathBuf>) {
        for dir in batch {
            if remove(&dir).is_err() {
                self.put(dir);
            }
        }
    }

    /// [`Left::retry`] on a thread of its own: the caller may be the runtime's only one.
    fn retry_aside(&'static self) {
        let batch = self.take();
        let Some(first) = batch.first() else {
            return;
        };
        let taken = batch.clone();
        REMOVING.fetch_add(1, Ordering::SeqCst);
        let spawned = fault::io(At::CgroupThread, Who::Path(first), || {
            std::thread::Builder::new()
                .name("execd-rmdir".into())
                .stack_size(256 << 10)
                .spawn(move || {
                    self.retry(taken);
                    REMOVING.fetch_sub(1, Ordering::SeqCst);
                })
        });
        if spawned.is_err() {
            REMOVING.fetch_sub(1, Ordering::SeqCst);
            batch.into_iter().for_each(|dir| self.put(dir));
        }
    }
}

/// `rmdir`; a directory that is gone is removed.
fn remove(dir: &Path) -> io::Result<()> {
    match fault::io(At::CgroupRmdir, Who::Path(dir), || fs::remove_dir(dir)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Retry until the cgroup is gone, or give up and say so. What is left is found again by the next
/// start's [`sweep_orphans`].
fn wait_removed(dir: &Path, mark: &str) {
    let mut tries = 0;
    while let Err(e) = remove(dir) {
        tries += 1;
        if tries == REMOVE_TRIES {
            if cfg!(feature = "mut_cgroup_leak_silent") {
                return;
            }
            LEFT.put(dir.to_path_buf());
            crate::log_warn!(
                "cannot remove a job's cgroup; left for the next start mark={mark} dir={}: {e}",
                dir.display()
            );
            return;
        }
        std::thread::sleep(REMOVE_EVERY);
    }
    LEFT.retry(LEFT.take());
}

/// Until no removal is waiting (each ends within about a second): a stop of execd, whose threads
/// would otherwise die with the process and leave their cgroups.
pub(crate) async fn removed() {
    while REMOVING.load(Ordering::SeqCst) > 0 {
        tokio::time::sleep(REMOVE_EVERY).await;
    }
}

/// A waiter on one cgroup's `cgroup.events`: woken by the kernel's notification through the server's
/// one `inotify` instance, not by a scan. Dropping it removes the watch.
pub(crate) struct Watch {
    fence: Arc<Fence>,
    hub: Arc<crate::watch::Hub>,
    wd: Option<WatchDescriptor>,
}

impl Watch {
    pub fn new(hub: &Arc<crate::watch::Hub>, fence: Arc<Fence>) -> Self {
        let wd = hub
            .watch(&fence.dir.join("cgroup.events"), &fence.changed)
            .ok();
        Self {
            fence,
            hub: hub.clone(),
            wd,
        }
    }

    /// Until `cgroup.events` may have changed. A change before this call keeps its permit, so none is
    /// lost between the caller's look and this wait; the tick is the backstop for a watch that could
    /// not be made or an event the kernel dropped.
    pub async fn next(&mut self) -> crate::proc::Wake {
        tokio::select! {
            () = self.fence.changed.notified() => crate::proc::Wake::Exit,
            () = tokio::time::sleep(crate::proc::GROUP_FALLBACK) => crate::proc::Wake::Tick,
        }
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        if let Some(wd) = self.wd.take() {
            self.hub.unwatch(wd);
        }
    }
}

/// The job is over: kill what is left (nothing, for a job that ended), remove its cgroup and forget
/// it. Idempotent: a cgroup that is gone is released. It is forgotten and queued at this call; await it for the
/// cgroup to have been killed and removed (or left to be waited for).
pub(crate) fn release(mark: &str) -> impl Future<Output = ()> + use<> {
    let done = locked(registry()).remove(mark).map(|f| f.retire(mark));
    async {
        if let Some(done) = done {
            let _ = done.await;
        }
    }
}

/// [`release`] on this thread, which is the cgroup thread's own or recovery's, before anything is served.
pub(crate) fn release_now(mark: &str) {
    let f = locked(registry()).remove(mark);
    if let Some(f) = f {
        f.kill_and_remove(mark);
    }
}

/// The cgroups of these jobs are released: a stop of execd.
pub(crate) fn release_all<'a>(marks: impl Iterator<Item = &'a str>) {
    for m in marks {
        drop(release(m));
    }
}

/// Guards a start: the cgroup is released unless the start went through.
pub(crate) struct Guard<'a> {
    pub mark: &'a str,
    pub keep: bool,
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        if !self.keep {
            drop(release(self.mark));
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// The list of what could not be removed: each path once, the oldest tried first and forgotten first,
    /// and what is refused again goes to the back.
    #[test]
    fn what_could_not_be_removed_is_kept_once_bounded_and_tried_oldest_first() {
        let list = Left(Mutex::new(VecDeque::new()));
        let at = |n: usize| PathBuf::from(format!("/nowhere/{n}"));
        for n in (0..LEFT_MAX).chain([0, 1]) {
            list.put(at(n));
        }
        assert_eq!(locked(&list.0).len(), LEFT_MAX);
        list.put(at(LEFT_MAX));
        assert_eq!(locked(&list.0).len(), LEFT_MAX);
        assert_eq!(list.take(), [at(1), at(2), at(3), at(4)]);
        // A directory with something in it is refused and goes back; one that is gone is done.
        let tmp = tempfile::tempdir().unwrap();
        let full = tmp.path().join("full");
        fs::create_dir(&full).unwrap();
        fs::write(full.join("member"), "").unwrap();
        list.retry(vec![full.clone(), at(1)]);
        assert_eq!(locked(&list.0).back(), Some(&full));
        assert_eq!(locked(&list.0).len(), LEFT_MAX - 3);
    }

    #[test]
    fn a_name_carries_the_owner_and_the_mark() {
        assert_eq!(name("ab", "cd"), "job-ab-cd");
    }
}
