//! The machine one run has to itself: a disk, a cgroup, and what can be seen of execd and of the runs'
//! commands without asking execd.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::io;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};

use execd_sim::history::{FileKind, Leftover, Meta};
use execd_sim::plan::Thing;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;

use crate::job::{LABEL, RUN};

const CGROUPS: &str = "/sys/fs/cgroup/execd-sim";

pub struct Machine {
    /// The run's own directory: the disk, what was synced of it, and the sockets.
    pub dir: PathBuf,
    /// Unique among runs on this host.
    pub sim: String,
    cgroup: Option<PathBuf>,
}

/// Where a path of a plan is on `root`'s disk.
pub fn on(root: &Path, path: &str) -> PathBuf {
    if path.is_empty() {
        root.to_path_buf()
    } else {
        root.join(path)
    }
}

impl Machine {
    pub fn new(base: &Path, sim: &str, fenced: bool) -> io::Result<Self> {
        let dir = base.join(sim);
        let m = Self {
            dir,
            sim: sim.to_string(),
            cgroup: None,
        };
        for d in [
            m.root(),
            m.disk().join("state"),
            m.disk().join("jobs"),
            m.shadow(),
        ] {
            fs::create_dir_all(d)?;
        }
        let parent = Path::new(CGROUPS).join(sim);
        // Only root can make one here; without it, jobs are unfenced and the report says so.
        let cgroup = (fenced && fs::create_dir_all(&parent).is_ok()).then_some(parent);
        Ok(Self { cgroup, ..m })
    }

    pub fn disk(&self) -> PathBuf {
        self.dir.join("disk")
    }

    pub fn root(&self) -> PathBuf {
        self.disk().join("root")
    }

    pub fn shadow(&self) -> PathBuf {
        self.dir.join("shadow")
    }

    pub fn cgroup(&self) -> Option<&Path> {
        self.cgroup.as_deref()
    }

    pub fn log(&self) -> PathBuf {
        self.dir.join("execd.log")
    }

    /// Put at `path` what execd's own operations cannot make.
    pub fn place(&self, path: &str, what: &Thing) -> io::Result<()> {
        off_the_runtime(|| {
            // A plan may place one thing twice.
            if fs::symlink_metadata(on(&self.root(), path)).is_ok() {
                return Ok(());
            }
            let at = on(&self.root(), path);
            if let Some(parent) = at.parent() {
                fs::create_dir_all(parent)?;
            }
            match what {
                Thing::Fifo => {
                    nix::unistd::mkfifo(&at, nix::sys::stat::Mode::from_bits_truncate(0o644))?
                }
                Thing::Link { to } => std::os::unix::fs::symlink(to, &at)?,
                Thing::Tree { depth } => tree(&at, *depth)?,
                Thing::Owned { owner, group, mode } => {
                    fs::write(&at, b"")?;
                    fs::set_permissions(&at, fs::Permissions::from_mode(*mode))?;
                    std::os::unix::fs::chown(&at, Some(*owner), Some(*group))?;
                }
            }
            Ok(())
        })
    }

    /// Record the whole disk as durable: what the director made, and what a power loss left.
    pub fn record(&self) -> io::Result<()> {
        off_the_runtime(|| record(&self.disk(), &self.shadow()))
    }

    /// The disk as the syncs left it, and nothing else. Call with every process of the run gone.
    pub fn power_loss(&self) -> io::Result<()> {
        off_the_runtime(|| {
            let to = self.dir.join("survived");
            fs::create_dir_all(&to)?;
            rebuild(
                &self.shadow(),
                &shadow_key(&fs::metadata(self.disk())?),
                &to,
            )?;
            for e in fs::read_dir(self.disk())?.flatten() {
                discard(&e.path())?;
            }
            for e in fs::read_dir(&to)?.flatten() {
                fs::rename(e.path(), self.disk().join(e.file_name()))?;
            }
            fs::remove_dir(&to)?;
            fs::remove_dir_all(self.shadow())?;
            fs::create_dir_all(self.shadow())?;
            // The directories execd is told of were there before it first started.
            for d in [
                self.root(),
                self.disk().join("state"),
                self.disk().join("jobs"),
            ] {
                fs::create_dir_all(d)?;
            }
            self.record()
        })
    }

    /// Every process of this run but the director: its pid and environment.
    pub fn processes(&self) -> Vec<(u32, BTreeMap<String, String>)> {
        let marker = format!("{RUN}={}", self.sim);
        let mut out = Vec::new();
        for e in fs::read_dir("/proc").into_iter().flatten().flatten() {
            let Some(pid) = e.file_name().to_str().and_then(|n| n.parse::<u32>().ok()) else {
                continue;
            };
            let Ok(environ) = fs::read(e.path().join("environ")) else {
                continue;
            };
            if !environ.split(|b| *b == 0).any(|v| v == marker.as_bytes()) || !alive(pid) {
                continue;
            }
            let env = environ
                .split(|b| *b == 0)
                .filter_map(|v| std::str::from_utf8(v).ok()?.split_once('='))
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            out.push((pid, env));
        }
        out
    }

    /// The live processes of the command `run`.
    pub fn of_run(&self, run: &str) -> Vec<u32> {
        self.processes()
            .into_iter()
            .filter(|(_, env)| env.get(LABEL).is_some_and(|l| l == run))
            .map(|(pid, _)| pid)
            .collect()
    }

    /// Kill everything of this run.
    pub fn kill_all(&self) {
        if let Some(c) = &self.cgroup {
            for d in cgroups_under(c) {
                let _ = fs::write(d.join("cgroup.kill"), "1");
            }
            let _ = fs::write(c.join("cgroup.kill"), "1");
        }
        loop {
            let left = self.processes();
            if left.is_empty() {
                return;
            }
            for (pid, _) in left {
                if let Ok(pid) = i32::try_from(pid) {
                    let _ = kill(Pid::from_raw(pid), Signal::SIGKILL);
                }
            }
            std::thread::yield_now();
        }
    }

    /// The cgroups under the run's parent.
    pub fn cgroups(&self) -> BTreeSet<String> {
        self.cgroup
            .iter()
            .flat_map(|c| {
                cgroups_under(c)
                    .into_iter()
                    .filter_map(move |d| Some(d.strip_prefix(c).ok()?.display().to_string()))
            })
            .collect()
    }

    /// Whether nothing is in the cgroup `name`.
    pub fn empty(&self, name: &str) -> bool {
        self.cgroup.as_ref().is_some_and(|c| {
            fs::read_to_string(c.join(name).join("cgroup.events"))
                .is_ok_and(|e| e.contains("populated 0"))
        })
    }

    /// Files in the jobs directory, below execd's own directories.
    pub fn job_files(&self) -> Vec<String> {
        let mut out = Vec::new();
        for d in fs::read_dir(self.disk().join("jobs"))
            .into_iter()
            .flatten()
            .flatten()
        {
            for e in fs::read_dir(d.path()).into_iter().flatten().flatten() {
                out.push(format!(
                    "jobs/{}/{}",
                    d.file_name().to_string_lossy(),
                    e.file_name().to_string_lossy()
                ));
            }
        }
        out
    }

    /// Remove what the run made. Its processes are gone by then.
    pub fn remove(&self) {
        self.kill_all();
        if let Some(c) = &self.cgroup {
            let mut dirs = cgroups_under(c);
            dirs.reverse();
            dirs.push(c.clone());
            for d in dirs {
                // Busy for a moment after its last process.
                for _ in 0..1000 {
                    match fs::remove_dir(&d) {
                        Err(e) if e.raw_os_error() == Some(nix::libc::EBUSY) => {
                            std::thread::yield_now();
                        }
                        _ => break,
                    }
                }
            }
        }
        let _ = discard(&self.dir);
    }
}

/// Remove a tree. By `rm`: a plan makes trees deeper than this process's stack.
fn discard(path: &Path) -> io::Result<()> {
    let status = std::process::Command::new("rm")
        .arg("-rf")
        .arg(path)
        .status()?;
    status
        .success()
        .then_some(())
        .ok_or_else(|| io::Error::other("rm failed"))
}

/// Parents before children.
fn cgroups_under(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for e in fs::read_dir(&d).into_iter().flatten().flatten() {
            if e.file_type().is_ok_and(|t| t.is_dir()) {
                out.push(e.path());
                todo.push(e.path());
            }
        }
    }
    out
}

/// Work on the disk that can take seconds (a tree twenty thousand deep, a copy of the whole disk), and
/// that must not stop the runtime's other runs: their execds were judged to never have listened because
/// every worker was in here.
fn off_the_runtime<T>(work: impl FnOnce() -> T) -> T {
    tokio::task::block_in_place(work)
}

/// `depth` directories one inside another, made a step at a time: the whole path is too long to name.
fn tree(at: &Path, depth: u32) -> io::Result<()> {
    use rustix::fs::{Mode, OFlags, mkdirat, openat};
    fs::create_dir_all(at)?;
    // Closed on exec: an execd started meanwhile must not inherit it.
    let flags = OFlags::DIRECTORY | OFlags::CLOEXEC;
    let mut here = rustix::fs::open(at, flags, Mode::empty())?;
    for _ in 0..depth {
        mkdirat(&here, "d", Mode::from_raw_mode(0o755))?;
        here = openat(&here, "d", flags, Mode::empty())?;
    }
    Ok(())
}

/// The value of `name` in `pid`'s environment.
pub fn environ(pid: u32, name: &str) -> Option<String> {
    let environ = fs::read(format!("/proc/{pid}/environ")).ok()?;
    environ.split(|b| *b == 0).find_map(|v| {
        let (k, v) = std::str::from_utf8(v).ok()?.split_once('=')?;
        (k == name).then(|| v.to_string())
    })
}

/// Not a zombie.
pub fn alive(pid: u32) -> bool {
    fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| {
        s.rsplit_once(')')
            .is_some_and(|(_, rest)| !rest.trim_start().starts_with(['Z', 'X']))
    })
}

/// The key of a synced file or directory, as execd writes its records (`fault.rs`).
fn shadow_key(m: &fs::Metadata) -> String {
    let born = m
        .created()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos());
    format!("{}-{born}", m.ino())
}

fn record(dir: &Path, shadow: &Path) -> io::Result<()> {
    let mut lines = String::new();
    for e in fs::read_dir(dir)?.flatten() {
        let m = e.metadata()?;
        let kind = if m.is_dir() {
            // A tree a plan placed is deeper than this can follow; a power loss takes it.
            if e.path().as_os_str().len() > 1000 {
                continue;
            }
            record(&e.path(), shadow)?;
            "d"
        } else if m.is_file() {
            fs::write(
                shadow.join(format!("f-{}", shadow_key(&m))),
                fs::read(e.path())?,
            )?;
            "f"
        } else {
            continue;
        };
        lines.push_str(&format!(
            "{kind} {} {} {}\n",
            m.permissions().mode() & 0o7777,
            shadow_key(&m),
            e.file_name().to_string_lossy()
        ));
    }
    fs::write(
        shadow.join(format!("d-{}", shadow_key(&fs::metadata(dir)?))),
        lines,
    )
}

/// The tree under the directory `key` as the syncs left it, written into `to`: a name no directory sync
/// recorded is not there, and a file no sync recorded is empty.
fn rebuild(shadow: &Path, key: &str, to: &Path) -> io::Result<()> {
    let listing = fs::read_to_string(shadow.join(format!("d-{key}"))).unwrap_or_default();
    for line in listing.lines() {
        let mut p = line.splitn(4, ' ');
        let (Some(kind), Some(mode), Some(child), Some(name)) =
            (p.next(), p.next(), p.next(), p.next())
        else {
            continue;
        };
        let at = to.join(name);
        if kind == "d" {
            fs::create_dir(&at)?;
            rebuild(shadow, child, &at)?;
        } else {
            let bytes = fs::read(shadow.join(format!("f-{child}"))).unwrap_or_default();
            fs::write(&at, bytes)?;
        }
        fs::set_permissions(
            &at,
            fs::Permissions::from_mode(mode.parse().unwrap_or(0o600)),
        )?;
    }
    Ok(())
}

/// What a plain read of `path` gives; `None` for no file. Never a FIFO, which has nothing to read.
pub fn read(path: &Path) -> Option<String> {
    if !fs::metadata(path).is_ok_and(|m| m.is_file()) {
        return None;
    }
    fs::read(path)
        .ok()
        .map(|b| String::from_utf8_lossy(&b).into_owned())
}

pub fn meta(path: &Path) -> Option<Meta> {
    use std::os::unix::fs::FileTypeExt as _;
    let m = fs::metadata(path).ok()?;
    let t = m.file_type();
    let kind = match () {
        () if t.is_dir() => FileKind::Directory,
        () if t.is_fifo() => FileKind::Fifo,
        () if t.is_socket() => FileKind::Socket,
        () if t.is_char_device() || t.is_block_device() => FileKind::Device,
        () => FileKind::File,
    };
    Some(Meta {
        owner: m.uid(),
        group: m.gid(),
        mode: m.mode() & 0o7777,
        kind,
    })
}

/// The file `path` names under `root`, where that is not the path as spelled: each link followed where
/// it stands, whether or not what it names is there yet, and `..` applied after it.
pub fn resolve(root: &Path, path: &str) -> Option<String> {
    let mut left: VecDeque<_> = on(root, path)
        .components()
        .map(|c| c.as_os_str().to_os_string())
        .collect();
    let mut real = PathBuf::new();
    let mut hops = 0;
    while let Some(name) = left.pop_front() {
        if name == ".." {
            real.pop();
            continue;
        }
        real.push(&name);
        if hops < 40
            && let Ok(to) = fs::read_link(&real)
        {
            hops += 1;
            real.pop();
            let mut next: VecDeque<_> = to
                .components()
                .map(|c| c.as_os_str().to_os_string())
                .collect();
            next.append(&mut left);
            left = next;
        }
    }
    let root = fs::canonicalize(root).ok()?;
    let named = real
        .strip_prefix(&root)
        .map_or_else(|_| real.display().to_string(), |p| p.display().to_string());
    (named != path).then_some(named)
}

/// Temporary files and upload stages under `dir`, which no write leaves behind.
pub fn strays(dir: &Path) -> Vec<String> {
    off_the_runtime(|| {
        let mut out = Vec::new();
        let mut todo = vec![dir.to_path_buf()];
        while let Some(d) = todo.pop() {
            for e in fs::read_dir(&d).into_iter().flatten().flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                if name.starts_with(".upload-") || name.starts_with(".execd-") {
                    out.push(e.path().display().to_string());
                } else if e.file_type().is_ok_and(|t| t.is_dir())
                    && e.path().as_os_str().len() < 1000
                {
                    todo.push(e.path());
                }
            }
        }
        out
    })
}

/// What an idle execd holds, to compare a later one with.
#[derive(Default)]
pub struct Held {
    /// Each descriptor's target, numbers left out, and how many there are of it.
    fds: BTreeMap<String, usize>,
}

/// execd's descriptors.
pub fn held(pid: u32) -> Held {
    let mut fds = BTreeMap::new();
    for e in fs::read_dir(format!("/proc/{pid}/fd"))
        .into_iter()
        .flatten()
        .flatten()
    {
        let Ok(target) = fs::read_link(e.path()) else {
            continue;
        };
        let target = target.display().to_string();
        // The ledger's files, opened at the first change and held for good.
        if target.contains("/disk/state/") && !target.ends_with(" (deleted)") {
            continue;
        }
        // A directory of the jobs spool held open for good.
        if target.contains("/disk/jobs/") && Path::new(&target).is_dir() {
            continue;
        }
        let kind = match target.split_once(":[") {
            Some((kind, _)) => kind.to_string(),
            None => target,
        };
        *fds.entry(kind).or_default() += 1;
    }
    Held { fds }
}

impl Held {
    /// What `now` holds that this did not.
    pub fn grown(&self, now: &Held) -> Vec<Leftover> {
        now.fds
            .iter()
            .filter(|(kind, n)| **n > self.fds.get(*kind).copied().unwrap_or(0))
            .map(|(kind, n)| {
                let was = self.fds.get(kind).copied().unwrap_or(0);
                Leftover::Descriptor(format!("{kind}: {n}, was {was}"))
            })
            .collect()
    }
}

/// Threads of `pid` blocked for good in the open of a FIFO.
pub fn stuck_threads(pid: u32) -> Vec<Leftover> {
    fs::read_dir(format!("/proc/{pid}/task"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|t| {
            let wchan = fs::read_to_string(t.path().join("wchan")).ok()?;
            ["wait_for_partner", "fifo_open"]
                .contains(&wchan.as_str())
                .then(|| Leftover::Thread(format!("blocked in {wchan}")))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use execd_sim::plan::Thing;

    use super::Machine;

    /// A tree twenty thousand deep takes long to make. Made on a runtime worker, no other run's task ran
    /// meanwhile: the merge queue's "execd never listened", from execds that had long been listening.
    #[test]
    fn placing_a_deep_tree_leaves_the_runtime_running() {
        let dir = tempfile::tempdir().expect("a directory");
        let machine = Machine::new(dir.path(), "t", false).expect("a machine");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .expect("a runtime");
        let ticks = Arc::new(AtomicU64::new(0));
        let seen = ticks.clone();
        let during = runtime.block_on(async move {
            tokio::spawn(async move {
                loop {
                    seen.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            });
            let placing = tokio::spawn(async move {
                let before = ticks.load(Ordering::Relaxed);
                machine
                    .place("deep", &Thing::Tree { depth: 20_000 })
                    .expect("the tree");
                let during = ticks.load(Ordering::Relaxed) - before;
                machine.remove();
                during
            });
            placing.await.expect("the placing task")
        });
        assert!(during > 0, "nothing else ran while the tree was made");
    }
}
