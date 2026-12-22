//! A job's cgroup: the fence that makes every process the job starts the job's, wherever it goes.
//!
//! A job used to be its process group plus every process whose environment carried its mark; what
//! left the group and cleared its environment (`setsid env -i cmd`, `sudo`) was invisible to a
//! kill, to the survivors a kill reports and to the job's end. A cgroup does not depend on what a
//! process does: the child is born in it ([`execd_cgroup::enter_on_spawn`]), and its descendants
//! stay in it.
//!
//! **Layout.** Each job gets `<base>/job-<owner>-<mark>`, with `<base>` execd's own cgroup (read
//! from `/proc/self/cgroup`) and `<owner>` the server's ledger (so a restart finds its own, and no
//! other execd's). No controller is enabled on these children: membership, `cgroup.kill` and
//! `cgroup.events` are core files, and the no-internal-processes rule does not apply, so the memory
//! limits of the cgroup above (the sandbox's workload cgroup) still cover every job.
//!
//! **What decides** is `job_kernel::fence` (Verus, F1 to F5); this module reads and writes the
//! files and reports what it saw.
//!
//! **Not fenced.** Where a cgroup cannot be made (a read-only or missing cgroupfs, no delegation,
//! a kernel without `cgroup.kill`), the job is unfenced, says so (`fenced: false`), and keeps the
//! group-plus-mark membership; the reason is logged once per process.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use crate::tail::Wake;
use nix::sys::inotify::WatchDescriptor;

use crate::job_kernel::fence as kernel;
use crate::proc::locked;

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
}

fn registry() -> &'static Mutex<HashMap<String, Arc<Fence>>> {
    static R: OnceLock<Mutex<HashMap<String, Arc<Fence>>>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(HashMap::new()))
}

/// execd's own cgroup directory, read once: the parent of every job's.
fn base() -> Result<&'static Path, &'static str> {
    static B: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    B.get_or_init(|| {
        let text = fs::read_to_string("/proc/self/cgroup")
            .map_err(|e| format!("cannot read /proc/self/cgroup: {e}"))?;
        let rel = text
            .lines()
            .find_map(|l| l.strip_prefix("0::"))
            .ok_or_else(|| "no cgroup v2 hierarchy".to_string())?;
        let rel = rel.trim_end_matches(" (deleted)").trim_start_matches('/');
        Ok(Path::new(ROOT).join(rel))
    })
    .as_ref()
    .map(PathBuf::as_path)
    .map_err(String::as_str)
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

/// Make the cgroup of the job `mark` and register it. `Err`: why there is none, and the job runs
/// unfenced.
pub(crate) fn create(owner: &str, mark: &str) -> Result<Arc<Fence>, String> {
    let made = (|| {
        let base = base().map_err(str::to_string)?;
        let dir = base.join(name(owner, mark));
        match fs::create_dir(&dir) {
            Ok(()) => {}
            // A retry of a start whose cgroup is there: the same job's.
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(io_why(&format!("cannot make {}", dir.display()), &e)),
        }
        for f in ["cgroup.procs", "cgroup.kill", "cgroup.events"] {
            if !dir.join(f).exists() {
                let _ = fs::remove_dir(&dir);
                return Err(format!("{f} is missing from {}", dir.display()));
            }
        }
        Ok(Arc::new(Fence {
            dir,
            changed: Arc::new(Wake::default()),
            keeper: std::sync::atomic::AtomicI32::new(0),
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

/// Empty cgroups of finished one-shot commands, kept to be lent again: making and removing a cgroup
/// per command costs more than the command (`mkdir` and `rmdir` of a cgroup are the slow calls).
fn pool() -> &'static Mutex<Vec<Arc<Fence>>> {
    static POOL: OnceLock<Mutex<Vec<Arc<Fence>>>> = OnceLock::new();
    POOL.get_or_init(|| Mutex::new(Vec::new()))
}

/// How many empty cgroups a server keeps: the commands it runs at once, in the common case.
const POOL_MAX: usize = 16;

/// A cgroup for the one-shot command `mark`: a kept empty one, else a new one ([`create`]).
pub(crate) fn lease(owner: &str, mark: &str) -> Result<Arc<Fence>, String> {
    let kept = locked(pool()).pop();
    match kept {
        Some(f) => {
            locked(registry()).insert(mark.to_string(), f.clone());
            Ok(f)
        }
        None => create(owner, mark),
    }
}

/// The one-shot command `mark` is over. A cgroup the kernel says is empty goes back to the pool;
/// one that is not has its members killed and is removed, so nothing a command left is ever lent on.
pub(crate) fn give_back(mark: &str) {
    let f = locked(registry()).remove(mark);
    let Some(f) = f else { return };
    if f.empty() && locked(pool()).len() < POOL_MAX {
        locked(pool()).push(f);
    } else {
        f.kill_and_remove(mark);
    }
}

/// Guards a one-shot's lease: given back on every way out.
pub(crate) struct Lease<'a>(pub &'a str);

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        give_back(self.0);
    }
}

/// The job's cgroup, if it has one that is up.
pub(crate) fn of(mark: &str) -> Option<Arc<Fence>> {
    locked(registry()).get(mark).cloned()
}

/// Take hold of the cgroup a previous execd made for `mark` (a restart's adoption): `path` is what
/// the ledger recorded. `None`: it is gone, or not one of ours, and the job is unfenced from here.
pub(crate) fn adopt(mark: &str, path: &str) -> Option<Arc<Fence>> {
    let dir = PathBuf::from(path);
    let ours = base().ok().is_some_and(|b| dir.parent() == Some(b))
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
    });
    locked(registry()).insert(mark.to_string(), f.clone());
    Some(f)
}

/// F5: at a restart, every job cgroup of this owner that the ledger did not give back (`adopted`:
/// the marks that did come back) belongs to a job nobody can find. Its processes are killed and the
/// directory removed.
pub(crate) fn sweep_orphans(owner: &str, adopted: &dyn Fn(&str) -> bool) -> usize {
    let Ok(base) = base() else { return 0 };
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
            };
            f.kill_and_remove(mark);
            killed += 1;
        }
    }
    killed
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

    /// `cgroup.procs`, open for the child to write itself into.
    pub fn procs_for_child(&self) -> io::Result<fs::File> {
        fs::OpenOptions::new()
            .write(true)
            .open(self.dir.join("cgroup.procs"))
    }

    /// The pids in the cgroup now: zombies are not (a process leaves at its exit).
    pub fn members(&self) -> Vec<u32> {
        fs::read_to_string(self.dir.join("cgroup.procs")).map_or_else(
            |_| Vec::new(),
            |t| t.lines().filter_map(|l| l.trim().parse().ok()).collect(),
        )
    }

    /// Whether the kernel says nothing lives in the cgroup (`populated 0`).
    pub fn empty(&self) -> bool {
        match fs::read_to_string(self.dir.join("cgroup.events")) {
            Ok(t) => t.lines().any(|l| l.trim() == "populated 0"),
            // A directory that is gone holds nothing.
            Err(e) => e.kind() == io::ErrorKind::NotFound,
        }
    }

    /// `SIGKILL` every process in the cgroup at once, and any that forks while it does.
    pub fn kill(&self) {
        match fs::write(self.dir.join("cgroup.kill"), b"1") {
            Ok(()) => {}
            // A cgroup that is gone holds nothing.
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => crate::log_error!(
                "cannot kill what runs in a job's cgroup dir={} error={e}",
                self.dir.display()
            ),
        }
    }

    /// Kill what is in the cgroup and remove it. Never waits on the caller's thread: a one-shot's
    /// lease is dropped on the runtime's only thread, where a wait would stop every request.
    fn kill_and_remove(&self, mark: &str) {
        self.kill();
        // Gone at once, the usual case.
        if remove(&self.dir).is_ok() {
            return;
        }
        // The kill is asynchronous: a directory with a dying member is busy for a moment.
        let (dir, owned) = (self.dir.clone(), mark.to_string());
        if cfg!(feature = "mut_rmdir_on_caller") {
            return wait_removed(&dir, &owned);
        }
        REMOVING.fetch_add(1, Ordering::SeqCst);
        let spawned = std::thread::Builder::new()
            .name("execd-rmdir".into())
            .stack_size(256 << 10)
            .spawn(move || {
                wait_removed(&dir, &owned);
                REMOVING.fetch_sub(1, Ordering::SeqCst);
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

/// Removals still waiting on their own threads.
static REMOVING: AtomicUsize = AtomicUsize::new(0);

/// How often, and how many times, a busy cgroup is retried: a second in all.
const REMOVE_EVERY: Duration = Duration::from_millis(5);
const REMOVE_TRIES: u32 = 200;

/// `rmdir`; a directory that is gone is removed.
fn remove(dir: &Path) -> io::Result<()> {
    match fs::remove_dir(dir) {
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
            crate::log_warn!(
                "cannot remove a job's cgroup; left for the next start mark={mark} dir={}: {e}",
                dir.display()
            );
            return;
        }
        std::thread::sleep(REMOVE_EVERY);
    }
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
    hub: Arc<crate::tail::Hub>,
    wd: Option<WatchDescriptor>,
}

impl Watch {
    pub fn new(hub: &Arc<crate::tail::Hub>, fence: Arc<Fence>) -> Self {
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
/// it. Idempotent: a cgroup that is gone is released.
pub(crate) fn release(mark: &str) {
    let f = locked(registry()).remove(mark);
    if let Some(f) = f {
        f.kill_and_remove(mark);
    }
}

/// The cgroups of these jobs are released: a stop of execd.
pub(crate) fn release_all<'a>(marks: impl Iterator<Item = &'a str>) {
    for m in marks {
        release(m);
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
            release(self.mark);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// A one-shot's lease over a cgroup that stays busy (a file in the directory stands for a
    /// member that will not leave): the drop, which runs on the runtime's only thread, returns at
    /// once, and the removal goes on without it. Red under `mut_rmdir_on_caller`.
    #[test]
    fn dropping_a_lease_on_a_busy_cgroup_does_not_wait_for_it() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("job-x-busy");
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("cgroup.events"), "populated 1\n").unwrap();
        locked(registry()).insert(
            "busy".to_string(),
            Arc::new(Fence {
                dir: dir.clone(),
                changed: Arc::new(Wake::default()),
                keeper: std::sync::atomic::AtomicI32::new(0),
            }),
        );
        let t = std::time::Instant::now();
        drop(Lease("busy"));
        let held = t.elapsed();
        assert!(held < Duration::from_millis(500), "the drop took {held:?}");
        // It is still being removed: once it can go, it goes.
        fs::remove_file(dir.join("cgroup.events")).unwrap();
        fs::remove_file(dir.join("cgroup.kill")).unwrap();
        while dir.exists() {
            assert!(t.elapsed() < Duration::from_secs(1), "never removed");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn a_name_carries_the_owner_and_the_mark() {
        assert_eq!(name("ab", "cd"), "job-ab-cd");
    }
}
