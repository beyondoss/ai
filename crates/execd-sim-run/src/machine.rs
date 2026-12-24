//! The machine one run has to itself: a disk, a cgroup, and what can be seen of execd and of the runs'
//! commands without asking execd.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::io;
use std::os::unix::fs::{FileExt as _, MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};

use execd_sim::history::{FileKind, Leftover, Meta};
use execd_sim::plan::Thing;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;

use serde_json::Value;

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

    /// Record the whole disk as durable: what the director made before execd first started, and what a power
    /// loss left. While execd runs, only its own syncs add to what is recorded: every `fsync` it and its keepers
    /// make goes through `fault::sync` (`durable.rs`'s two, and the upload journal's), which copies the file's
    /// bytes or the directory's names there.
    pub fn record(&self) -> io::Result<()> {
        off_the_runtime(|| record(&self.disk(), &self.shadow()))
    }

    /// The disk as the syncs left it, and nothing else. Call with every process of the run gone.
    ///
    /// With `torn`, a seed and the files to shorten ([`Cut::short`]), execd's own directories keep more: any part of what was not synced ([`Cut`]). The
    /// files commands and clients write are still left as the syncs left them: none of them is execd's to keep.
    pub fn power_loss(&self, torn: Option<(u64, &[String])>) -> io::Result<()> {
        off_the_runtime(|| {
            let torn_dir =
                |name: &std::ffi::OsStr| torn.is_some() && (name == "state" || name == "jobs");
            if let Some((seed, short)) = torn {
                let cut = Cut {
                    seed,
                    short,
                    shadow: self.shadow(),
                };
                for d in ["state", "jobs"] {
                    let dir = self.disk().join(d);
                    let key = shadow_key(&fs::metadata(&dir)?);
                    cut.dir(&dir, &key, d)?;
                }
            }
            let to = self.dir.join("survived");
            fs::create_dir_all(&to)?;
            rebuild(
                &self.shadow(),
                &shadow_key(&fs::metadata(self.disk())?),
                &to,
            )?;
            for e in fs::read_dir(self.disk())?.flatten() {
                if !torn_dir(&e.file_name()) {
                    discard(&e.path())?;
                }
            }
            for e in fs::read_dir(&to)?.flatten() {
                if torn_dir(&e.file_name()) {
                    discard(&e.path())?;
                    continue;
                }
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

    /// The scope, id and mark of every job whose row says `ended` in the ledger as the syncs left it: the
    /// table and, where it sits on that table, its log (`ledger.rs`).
    pub fn synced_ended(&self) -> Vec<(String, String, String)> {
        let Ok(state) = fs::metadata(self.disk().join("state")) else {
            return Vec::new();
        };
        let cut = Cut {
            seed: 0,
            short: &[],
            shadow: self.shadow(),
        };
        let listing = cut.listing(&shadow_key(&state));
        let bytes = |name: &str| {
            listing
                .get(name)
                .map_or_else(Vec::new, |s| cut.bytes(&s.key))
        };
        ended_rows(&bytes("execd-jobs.json"), &bytes("execd-jobs.log"))
    }

    /// Every job's spool directory, by its path under the jobs directory.
    pub fn spools(&self) -> BTreeSet<String> {
        let jobs = self.disk().join("jobs");
        let mut out = BTreeSet::new();
        for server in fs::read_dir(&jobs).into_iter().flatten().flatten() {
            for job in fs::read_dir(server.path()).into_iter().flatten().flatten() {
                if job.path().join("log").is_dir() {
                    out.insert(format!(
                        "{}/{}",
                        server.file_name().to_string_lossy(),
                        job.file_name().to_string_lossy()
                    ));
                }
            }
        }
        out
    }

    /// Overwrite every file of execd's state directory with what parses as nothing.
    pub fn damage_ledger(&self) -> io::Result<()> {
        for e in fs::read_dir(self.disk().join("state"))? {
            let path = e?.path();
            if path.is_file() {
                fs::write(path, b"\0not a ledger\n")?;
            }
        }
        Ok(())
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

/// A thread of it still runs. The leader alone says too little: it is a zombie while the others are still
/// exiting, and one of them may still be in a write.
pub fn alive(pid: u32) -> bool {
    let runs = |stat: String| {
        stat.rsplit_once(')')
            .is_some_and(|(_, rest)| !rest.trim_start().starts_with(['Z', 'X']))
    };
    fs::read_dir(format!("/proc/{pid}/task")).is_ok_and(|threads| {
        threads
            .flatten()
            .any(|t| fs::read_to_string(t.path().join("stat")).is_ok_and(runs))
    })
}

fn ended_rows(table: &[u8], log: &[u8]) -> Vec<(String, String, String)> {
    let mut rows: BTreeMap<(String, String), Value> = BTreeMap::new();
    let key = |row: &Value| {
        let text = |k: &str| row[k].as_str().unwrap_or_default().to_string();
        (text("scope"), text("id"))
    };
    let saved: Value = serde_json::from_slice(table).unwrap_or(Value::Null);
    for row in saved["jobs"].as_array().into_iter().flatten() {
        rows.insert(key(row), row.clone());
    }
    let mut lines = log.splitn(2, |b| *b == b'\n');
    let head: Value =
        serde_json::from_slice(lines.next().unwrap_or_default()).unwrap_or(Value::Null);
    let mut rest = lines.next().unwrap_or_default();
    // The log is of this table only if it names its number too: two tables of the same rows are one length.
    if head["len"].as_u64() != Some(table.len() as u64) || head["table"] != saved["table"] {
        rest = &[];
    }
    // Each record: its length and checksum, four bytes each, then its JSON.
    while let Some((len, after)) = rest.split_first_chunk::<4>() {
        let len = u32::from_le_bytes(*len) as usize;
        let Some(body) = after.get(4..4 + len) else {
            break;
        };
        rest = &after[4 + len..];
        let Ok(Value::Object(record)) = serde_json::from_slice(body) else {
            break;
        };
        for (kind, row) in record {
            if kind.eq_ignore_ascii_case("put") {
                rows.insert(key(&row), row);
            } else {
                rows.remove(&key(&row));
            }
        }
    }
    rows.into_iter()
        .filter(|(_, row)| row["phase"] == "ended")
        .map(|((scope, id), row)| {
            let mark = row["mark"].as_str().unwrap_or_default().to_string();
            (scope, id, mark)
        })
        .collect()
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

const PAGE: usize = 4096;

/// `bytes` as the file at `at`, a page of zeros left a hole, as the disk has one it never wrote.
fn sparse(at: &Path, bytes: &[u8]) -> io::Result<()> {
    let file = fs::File::create(at)?;
    file.set_len(bytes.len() as u64)?;
    for (i, page) in bytes.chunks(PAGE).enumerate() {
        if page.iter().any(|b| *b != 0) {
            file.write_all_at(page, (i * PAGE) as u64)?;
        }
    }
    Ok(())
}

/// What a directory sync recorded of one name.
struct Synced {
    dir: bool,
    mode: u32,
    key: String,
}

/// A power cut that keeps what was synced and, by its seed, any part of the rest: a name made since its
/// directory's last sync lost or kept, one removed since gone or back, one renamed over either file; a file cut
/// short, empty, or as the last sync had it, and a log's segment with a page of zeros. It is harsher than ext4 on
/// purpose.
///
/// A choice is by the seed and the whole path, so two jobs' files, and two segments, have fates of their own,
/// and a plan's cut repeats. A job's directory is named at random, so a directory stands in the path as its
/// place among its siblings by when it was made.
struct Cut<'a> {
    seed: u64,
    /// Not empty: only these files lose anything, each cut short; every other change reached the disk.
    short: &'a [String],
    shadow: PathBuf,
}

impl Cut<'_> {
    fn roll(&self, path: &str, what: &str) -> u64 {
        let mut h = 0xcbf2_9ce4_8422_2325_u64 ^ self.seed;
        for b in path.bytes().chain([0]).chain(what.bytes()) {
            h = (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3);
        }
        // splitmix64's last step: the low bits of the sum above follow the seed's too closely.
        h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        h ^ (h >> 31)
    }

    fn listing(&self, key: &str) -> BTreeMap<String, Synced> {
        let listing = fs::read_to_string(self.shadow.join(format!("d-{key}"))).unwrap_or_default();
        listing
            .lines()
            .filter_map(|line| {
                let mut p = line.splitn(4, ' ');
                let (kind, mode, key, name) = (p.next()?, p.next()?, p.next()?, p.next()?);
                let synced = Synced {
                    dir: kind == "d",
                    mode: mode.parse().ok()?,
                    key: key.to_string(),
                };
                Some((name.to_string(), synced))
            })
            .collect()
    }

    fn bytes(&self, key: &str) -> Vec<u8> {
        fs::read(self.shadow.join(format!("f-{key}"))).unwrap_or_default()
    }

    /// Tear the live directory `at`, whose last sync is recorded under `key`.
    fn dir(&self, at: &Path, key: &str, stable: &str) -> io::Result<()> {
        let synced = self.listing(key);
        let mut live = BTreeMap::new();
        for e in fs::read_dir(at)? {
            let e = e?;
            let m = e.metadata()?;
            // A socket or a pipe is nothing after a power cut.
            if m.is_dir() || m.is_file() {
                live.insert(e.file_name().to_string_lossy().into_owned(), m);
            } else {
                fs::remove_file(e.path())?;
            }
        }
        let names: BTreeSet<String> = synced.keys().chain(live.keys()).cloned().collect();
        let mut made: Vec<(u128, &String)> = names
            .iter()
            .filter_map(|name| {
                let now = live.get(name).filter(|m| m.is_dir()).map(shadow_key);
                let was = synced.get(name).filter(|w| w.dir).map(|w| w.key.clone());
                let born = |key: String| key.rsplit('-').next()?.parse::<u128>().ok();
                Some((was.into_iter().chain(now).filter_map(born).min()?, name))
            })
            .collect();
        made.sort();
        let places: BTreeMap<String, String> = made
            .into_iter()
            .enumerate()
            .map(|(i, (_, name))| (name.clone(), format!("{stable}/{i}")))
            .collect();
        for name in names {
            let own = places
                .get(&name)
                .cloned()
                .unwrap_or_else(|| format!("{stable}/{name}"));
            let path = at.join(&name);
            let now = live.get(&name).map(|m| (m.is_dir(), shadow_key(m)));
            let was = synced.get(&name);
            if self.short.is_empty() && was.map(|w| &w.key) != now.as_ref().map(|n| &n.1) {
                // Not what the directory's last sync named: that reached the disk, or the change did.
                if self.roll(&own, "name").is_multiple_of(2) {
                    if now.is_some() {
                        discard(&path)?;
                    }
                    if let Some(was) = was {
                        self.restore(&path, was)?;
                    }
                    continue;
                }
            }
            match now {
                Some((true, key)) => self.dir(&path, &key, &own)?,
                Some((false, key)) => self.file(&path, &self.bytes(&key), &own, &name)?,
                None => {}
            }
        }
        Ok(())
    }

    /// A removed or renamed name, back as the last syncs had it.
    fn restore(&self, at: &Path, was: &Synced) -> io::Result<()> {
        if was.dir {
            fs::create_dir(at)?;
            rebuild(&self.shadow, &was.key, at)?;
        } else {
            sparse(at, &self.bytes(&was.key))?;
        }
        fs::set_permissions(at, fs::Permissions::from_mode(was.mode))
    }

    /// A file whose name survived: what was synced of it is `synced`.
    fn file(&self, at: &Path, synced: &[u8], own: &str, name: &str) -> io::Result<()> {
        let live = fs::read(at)?;
        if live == synced {
            return Ok(());
        }
        let common = live.iter().zip(synced).take_while(|(a, b)| a == b).count();
        // Every byte of the file as it is may have reached the disk.
        let fate = match self.short {
            [] => self.roll(own, "data") % 8,
            short if short.iter().any(|s| s == name) => 2,
            _ => return Ok(()),
        };
        match fate {
            0 | 1 => {
                let mode = fs::metadata(at)?.permissions();
                fs::remove_file(at)?;
                sparse(at, synced)?;
                fs::set_permissions(at, mode)?;
            }
            // Cut short: no shorter than what it shares with the synced one. A file made shorter since its
            // sync is one or the other.
            2 | 3 if live.len() >= synced.len() => {
                let rest = (live.len() - common) as u64;
                let len = common as u64 + self.roll(own, "len") % (rest + 1);
                fs::OpenOptions::new().write(true).open(at)?.set_len(len)?;
            }
            // A page of zeros only where a checksum can tell: the one log's segments. Elsewhere the rule of
            // ext4 `data=ordered` holds: a file's size is never on the disk ahead of its appended data.
            4 if name.starts_with("seg.") => {
                let changed: Vec<usize> = (0..live.len().div_ceil(PAGE))
                    .filter(|i| {
                        let end = |b: &[u8]| ((i + 1) * PAGE).min(b.len());
                        live.get(i * PAGE..end(&live)) != synced.get(i * PAGE..end(synced))
                    })
                    .collect();
                let Some(&page) =
                    changed.get((self.roll(own, "page") % changed.len().max(1) as u64) as usize)
                else {
                    return Ok(());
                };
                // What this page shares with the synced file from its start is kept.
                let from = (page * PAGE).max(common);
                let to = ((page + 1) * PAGE).min(live.len());
                if from < to {
                    let file = fs::OpenOptions::new().write(true).open(at)?;
                    rustix::fs::fallocate(
                        &file,
                        rustix::fs::FallocateFlags::PUNCH_HOLE
                            | rustix::fs::FallocateFlags::KEEP_SIZE,
                        from as u64,
                        (to - from) as u64,
                    )?;
                }
            }
            _ => {}
        }
        Ok(())
    }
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
            sparse(&at, &bytes)?;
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
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use super::*;

    /// Every seed keeps a synced file under its synced name, and the synced start of one appended to since;
    /// what was never synced has a fate of its own in each job's directory.
    #[test]
    fn what_was_synced_survives_every_cut() {
        let top = std::env::temp_dir().join(format!("execd-sim-cut-{}", std::process::id()));
        let (mut lost, mut mixed) = (false, false);
        for seed in 0..200 {
            let (disk, shadow) = (top.join("disk"), top.join("shadow"));
            let _ = fs::remove_dir_all(&top);
            fs::create_dir_all(&shadow).unwrap();
            let jobs = [disk.join("jobs/b7"), disk.join("jobs/2f")];
            for job in &jobs {
                fs::create_dir_all(job).unwrap();
                fs::write(job.join("saved"), b"whole").unwrap();
                fs::write(job.join("seg.0"), b"synced").unwrap();
            }
            record(&disk, &shadow).unwrap();
            for job in &jobs {
                fs::write(job.join("seg.0"), b"synced and more").unwrap();
                fs::write(job.join("seg.1"), b"never synced").unwrap();
            }
            let cut = Cut {
                seed,
                short: &[],
                shadow,
            };
            let key = shadow_key(&fs::metadata(&disk).unwrap());
            cut.dir(&disk, &key, "").unwrap();
            for job in &jobs {
                assert_eq!(fs::read(job.join("saved")).unwrap(), b"whole", "{seed}");
                let seg = fs::read(job.join("seg.0")).unwrap();
                assert!(seg.starts_with(b"synced"), "{seed}: {seg:?}");
            }
            let [a, b] = jobs.map(|job| fs::read(job.join("seg.1")).ok());
            lost |= a.is_none();
            mixed |= a != b;
        }
        fs::remove_dir_all(&top).unwrap();
        assert!(lost && mixed);
    }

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
