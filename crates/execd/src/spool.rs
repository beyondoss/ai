//! Where a job's retained output lives: chunk files under a directory only execd can enter.
//!
//! A kept job's last 8 MiB of output would be anonymous memory, which cannot be reclaimed without
//! swap; as files in a disk-backed directory it is page cache, which can. The layout is
//! `<base>/execd-jobs-<uid>-<pid>-<random>/<job number>/<chunk index>`, where a chunk is the 64 KiB
//! at offset `index * 64 KiB` of the job's output.
//!
//! **Bounds.** On disk, at most the job's retention plus one chunk per job; each chunk file is
//! deleted when its bytes are evicted, a job's directory when the job is dropped, and the whole
//! directory when the server shuts down or is dropped. With a ledger the spools are not here but in
//! `<base>/execd-spool-<tag>/<mark>/`, which outlives the server so a restart finds them. In memory, a job holds a path and at most
//! one unfinished chunk.
//!
//! **Safety.** The directories are created `0700` and the files `0600`, each with `create_new`
//! (`O_EXCL`) and `O_NOFOLLOW`, and a job's directory is named by a counter, never by anything a
//! client sends, so a command cannot plant a symlink that redirects a write nor name its way out.
//! Without `EXECD_RUN_AS` a command runs as execd's own uid and can read what execd can; with it the
//! commands run as another uid and the `0700` directory is closed to them.
//!
//! **Stale directories.** At startup, a directory in the base that is named like this, is a real
//! directory (not a link), belongs to the same uid, and names a pid that no longer exists is
//! removed. Nothing else is touched.
//!
//! **Punching.** Two things return what execd has read to the filesystem: the tail punches a spool
//! file's read prefix, and the ring punches an evicted chunk's stride in the pack
//! ([`punch`]). A filesystem without `FALLOC_FL_PUNCH_HOLE` (NFS, SMB, some FUSE) must not be given
//! the pack at all — its eviction would free nothing and the file would grow with the job's whole
//! output — so the capability is probed once per directory ([`punch_hole_supported`]) and a server
//! whose jobs directory cannot punch keeps one file per chunk.

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io;
use std::os::fd::{AsFd as _, AsRawFd as _, OwnedFd};
use std::sync::Arc;

use crate::fault::{self, At, Who};
use nix::fcntl::{OFlag, open, openat};
use nix::sys::stat::{Mode, fstat, mkdirat};
use std::os::unix::fs::{DirBuilderExt as _, FileExt as _, MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const PREFIX: &str = "execd-jobs-";

/// The directory, beside the per-server ones, that holds the spools of a server with a ledger:
/// `execd-spool-<hash of the ledger's directory>`, so two servers with their own ledgers in one jobs
/// directory never clean up each other's spools. It is not named like the per-server ones, so the
/// stale-directory cleanup never reads it, and no server removes it when it stops: a restart finds
/// there the spools the ledger names.
const STABLE: &str = "execd-spool-";

/// A directory execd holds open: spools are made and removed relative to the descriptor, so a link
/// swapped in at the directory's name after it was checked is never followed.
#[derive(Clone, Debug)]
pub(crate) struct Base {
    /// The name the ledger records for what is made here.
    path: PathBuf,
    fd: Arc<OwnedFd>,
}

impl Base {
    /// Open `dir` (a real directory, never through a link: `O_NOFOLLOW`) and check it from the
    /// descriptor, not the name: ours, mode `0700`.
    fn open(dir: &Path, uid: u32) -> io::Result<Self> {
        let bad = |why: &str| {
            Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("{} {why}", dir.display()),
            ))
        };
        let fd = match open(
            dir,
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => fd,
            Err(nix::errno::Errno::ELOOP | nix::errno::Errno::ENOTDIR) => {
                return bad("is not a real directory");
            }
            Err(e) => return Err(e.into()),
        };
        let st = fstat(&fd)?;
        if st.st_uid != uid {
            return bad("is owned by another user");
        }
        if st.st_mode & 0o7777 != 0o700 {
            return bad("is not mode 0700");
        }
        Ok(Self {
            path: dir.to_path_buf(),
            fd: Arc::new(fd),
        })
    }

    /// The descriptor itself, shared: held by whatever stores a path made by [`Self::access`].
    pub fn guard(&self) -> Arc<OwnedFd> {
        self.fd.clone()
    }

    /// The name spools made here are recorded under.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// A path that names this directory itself, whatever its name now names: for the opens that
    /// are path-based (`/proc/self/fd/N/...`), and for nothing the ledger records.
    pub fn access(&self) -> PathBuf {
        PathBuf::from(format!("/proc/self/fd/{}", self.fd.as_raw_fd()))
    }

    /// Make the directory `name` here, `0700`, and open it. The name is never followed.
    pub fn make_dir(&self, name: &str) -> io::Result<OwnedFd> {
        fault::io(At::SpoolMkdir, Who::Mark(name), || {
            mkdirat(&self.fd, name, Mode::from_bits_truncate(0o700))
        })?;
        self.open_dir(name).map_err(io::Error::from)
    }

    /// Open the directory `name` here (a real directory, never a link).
    pub fn open_dir(&self, name: &str) -> nix::Result<OwnedFd> {
        openat(
            &self.fd,
            name,
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
    }

    /// Remove the directory `name` (a job's mark) here and all it holds. Idempotent. It goes by
    /// way of the descriptor's own path, whose last component is not followed. `false`: something
    /// is left, under the same name, for the next start's sweep (`Spool::retain`).
    pub fn remove_dir_all(&self, name: &str) -> bool {
        remove_tree(&self.access().join(name), name)
    }

    /// The names of the real directories here.
    pub fn dirs(&self) -> Vec<String> {
        let rd = match fs::read_dir(self.access()) {
            Ok(rd) => rd,
            Err(e) => {
                crate::log_warn!("cannot list the spools dir={}: {e}", self.path.display());
                return Vec::new();
            }
        };
        rd.flatten()
            .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
            .filter_map(|e| e.file_name().into_string().ok())
            .collect()
    }
}
/// Remove `path` and all it holds. Gone already is done. Any other failure is logged under `whose`
/// (a job's mark, `-` for a whole server's directory) and answered `false`: what is left stays.
pub(crate) fn remove_tree(path: &Path, whose: &str) -> bool {
    match fault::io(At::SpoolRemove, Who::Path(path), || {
        crate::rmtree::remove_dir_all(path)
    }) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => {
            if cfg!(feature = "mut_spool_leak_silent") {
                return false;
            }
            crate::log_warn!(
                "cannot remove job output mark={whose} path={}: {e}",
                path.display()
            );
            false
        }
        _ => true,
    }
}

/// FNV-1a of a path's bytes: a name that is the same for every execd, of any version, that is given
/// the same ledger directory (`DefaultHasher` makes no such promise).
fn ledger_tag(state: &Path) -> String {
    use std::os::unix::ffi::OsStrExt as _;
    let h = state
        .as_os_str()
        .as_bytes()
        .iter()
        .fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
            (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
        });
    format!("{h:016x}")
}

/// execd's directory for job output.
pub(crate) struct JobsDir {
    path: PathBuf,
    /// This server's directory, held open.
    server: Base,
    /// The ledger's spools' directory, held open (with a ledger only).
    stable: Option<Base>,
    /// Whether a job's chunks go in one file (`ring::Layout::Pack`): asked for, and the filesystem
    /// here can punch a hole.
    pack: bool,
    next: AtomicU64,
}

impl JobsDir {
    /// Create this server's directory under `base` (default `$TMPDIR`, else `/tmp`).
    pub fn open(base: Option<&Path>, state: Option<&Path>) -> io::Result<Self> {
        let base = base_dir(base);
        // The owner of /proc/self is the process's effective uid.
        let uid = fs::metadata("/proc/self")?.uid();
        let me = std::process::id();
        let mut rnd = [0u8; 6];
        getrandom::fill(&mut rnd).map_err(io::Error::other)?;
        let tag: String = rnd.iter().map(|b| format!("{b:02x}")).collect();
        let path = base.join(format!("{PREFIX}{uid}-{me}-{tag}"));
        fault::io(At::SpoolMkdir, Who::Path(&path), || {
            DirBuilder::new().mode(0o700).create(&path)
        })?;
        let server = Base::open(&path, uid).inspect_err(|_| {
            remove_tree(&path, "-");
        })?;
        // With a ledger: made non-recursively (`0700`) unless it exists, then opened once, never
        // through a link, and checked from the descriptor. It is the only handle used from here on.
        let stable = match state {
            None => None,
            Some(state) => {
                let dir = base.join(format!("{STABLE}{}", ledger_tag(state)));
                debug_assert_eq!(dir, stable_dir(Some(&base), state));
                match make_job_dir(&dir).and_then(|()| Base::open(&dir, uid)) {
                    Ok(b) => Some(b),
                    Err(e) => {
                        crate::log_error!(
                            "refusing to start: the spool directory {} is not ours alone ({e}); \
                             a process that can write {} may have planted it",
                            dir.display(),
                            base.display()
                        );
                        remove_tree(&path, "-");
                        return Err(e);
                    }
                }
            }
        };
        // The pack's eviction is a punch. A filesystem that cannot punch would let a job's pack
        // grow with its whole output, so it keeps one file per chunk: asked once, here, of the
        // directory every spool of this server hangs under.
        let pack = punch_hole_supported(&path);
        if !pack {
            crate::log_warn!(
                "the jobs directory {} cannot punch a hole (FALLOC_FL_PUNCH_HOLE): a job's chunks \
                 stay one file each, and an evicted chunk is freed by unlinking it",
                path.display()
            );
        }
        let dir = Self {
            path,
            server,
            stable,
            pack,
            next: AtomicU64::new(0),
        };
        dir.log_filesystem();
        Ok(dir)
    }

    /// Whether a job's chunks go in one file here (see [`JobsDir::open`]).
    pub fn pack(&self) -> bool {
        self.pack
    }

    /// The path a new job will use (nothing is created until it writes a full chunk).
    pub fn new_job(&self) -> PathBuf {
        self.path
            .join(self.next.fetch_add(1, Ordering::Relaxed).to_string())
    }

    /// The directory a ledger's spools live in (S7): in the jobs directory's base, not the ledger's.
    pub fn stable(&self) -> &Base {
        self.stable.as_ref().unwrap_or(&self.server)
    }

    /// This server's own directory, held open.
    pub fn server(&self) -> &Base {
        &self.server
    }

    /// Say what the directory is on, and warn where retained output would be RAM.
    #[allow(clippy::unnecessary_cast)] // `f_type` is signed on glibc and unsigned on musl
    fn log_filesystem(&self) {
        use nix::sys::statfs::{TMPFS_MAGIC, statfs};
        const RAMFS_MAGIC: u64 = 0x8584_58f6;
        let Ok(st) = statfs(&self.path) else { return };
        let kind = st.filesystem_type();
        if kind == TMPFS_MAGIC || (kind.0 as u64) & 0xffff_ffff == RAMFS_MAGIC {
            crate::log_warn!(
                "the jobs directory {} is on tmpfs, so retained job output (up to 8 MiB per job) \
                 is RAM here; point EXECD_JOBS_DIR at a disk-backed directory",
                self.path.display()
            );
        } else if let Some(name) = network_fs(kind.0 as u64 & 0xffff_ffff) {
            crate::log_warn!(
                "the jobs directory {} is on {name}; spool writes and unlinks run on the one event \
                 thread, so a stall there stalls every connection; set EXECD_JOBS_DIR to a local \
                 disk",
                self.path.display()
            );
        } else {
            crate::log_info!(
                "jobs directory {} fs_type={:#x}",
                self.path.display(),
                kind.0
            );
        }
    }

    /// Remove the directory and everything under it.
    pub fn clean(&self) {
        remove_tree(&self.path, "-");
    }
}

impl Drop for JobsDir {
    fn drop(&mut self) {
        self.clean();
    }
}

/// The name of a network or FUSE filesystem given its `f_type` (low 32 bits), else `None`.
fn network_fs(kind: u64) -> Option<&'static str> {
    Some(match kind {
        0x6969 => "NFS",
        0x517B => "SMB",
        0xFF53_4D42 => "CIFS",
        0xFE53_4D42 => "SMB2",
        0x6573_5546 => "FUSE",
        0x0102_1997 => "9p",
        0x00C3_6400 => "Ceph",
        0x5346_414F => "AFS",
        0x0BD0_0BD0 => "Lustre",
        _ => return None,
    })
}

fn base_dir(base: Option<&Path>) -> PathBuf {
    match base {
        Some(b) => b.to_path_buf(),
        None => std::env::var_os("TMPDIR")
            .filter(|v| !v.is_empty())
            .map_or_else(|| PathBuf::from("/tmp"), PathBuf::from),
    }
}

/// Where the spools of the ledger in `state` are ([`JobsDir::open`]).
pub(crate) fn stable_dir(base: Option<&Path>, state: &Path) -> PathBuf {
    base_dir(base).join(format!("{STABLE}{}", ledger_tag(state)))
}

/// Remove the jobs directories of execds that are gone (see the module doc). A binary calls this
/// once, off its serving path; it reads the whole of the base directory.
pub fn remove_stale_jobs_dirs(base: Option<&Path>) {
    if let Ok(meta) = fs::metadata("/proc/self") {
        remove_stale(&base_dir(base), meta.uid(), std::process::id());
    }
}

/// Remove the directories of execds that are gone: `execd-jobs-<our uid>-<pid>-<hex>`, a real
/// directory owned by us, whose pid is not running and is not ours.
fn remove_stale(base: &Path, uid: u32, me: u32) {
    let Ok(entries) = fs::read_dir(base) else {
        return;
    };
    for e in entries.flatten() {
        let name = e.file_name();
        let Some(rest) = name.to_str().and_then(|n| n.strip_prefix(PREFIX)) else {
            continue;
        };
        let mut parts = rest.splitn(3, '-');
        let (Some(u), Some(p), Some(_)) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        let (Ok(u), Ok(p)) = (u.parse::<u32>(), p.parse::<u32>()) else {
            continue;
        };
        if u != uid || p == me {
            continue;
        }
        let Ok(meta) = fs::symlink_metadata(e.path()) else {
            continue;
        };
        if !meta.is_dir() || meta.uid() != uid {
            continue;
        }
        // Gone means `kill(pid, 0)` says there is no such process; a process we may not signal
        // exists, and so does a pid that is alive for any other reason.
        let gone = matches!(
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(p as i32), None),
            Err(nix::errno::Errno::ESRCH)
        );
        if gone {
            remove_tree(&e.path(), "-");
        }
    }
}

/// Create the directory `dir` (mode `0700`) unless it exists.
pub(crate) fn make_job_dir(dir: &Path) -> io::Result<()> {
    match fault::io(At::SpoolMkdir, Who::Path(dir), || {
        DirBuilder::new().mode(0o700).create(dir)
    }) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        r => r,
    }
}

/// Write a new chunk file: `0600`, never through a link, never over an existing file.
pub(crate) fn write_chunk(path: &Path, data: &[u8]) -> io::Result<()> {
    use std::io::Write as _;
    let mut f = fault::io(At::RingCreate, Who::Path(path), || {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(nix::fcntl::OFlag::O_NOFOLLOW.bits())
            .open(path)
    })?;
    let wrote = fault::write_all(At::RingWrite, Who::Path(path), data, |b| f.write_all(b));
    if wrote.is_err() {
        // A refused write (the disk is full) leaves a short or empty file; left alone, one would
        // pile up per chunk the job produces for as long as the disk stays full.
        drop(f);
        let _ = fault::io(At::RingUnlink, Who::Path(path), || fs::remove_file(path));
    }
    wrote
}

/// Read up to `buf.len()` bytes of a chunk file from `pos`.
pub(crate) fn read_chunk(path: &Path, pos: u64, buf: &mut [u8]) -> io::Result<usize> {
    let f: File = OpenOptions::new()
        .read(true)
        .custom_flags(nix::fcntl::OFlag::O_NOFOLLOW.bits())
        .open(path)?;
    f.read_at(buf, pos)
}

/// Open (or make) the one file a job's chunks live in: `0600`, never through a link, read and
/// write (`read` is what serves a byte and `write` is what eviction punches).
pub(crate) fn open_pack(path: &Path) -> io::Result<File> {
    fault::io(At::RingCreate, Who::Path(path), || {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .mode(0o600)
            .custom_flags(nix::fcntl::OFlag::O_NOFOLLOW.bits())
            .open(path)
    })
}

/// Open a pack file a previous execd wrote, to read it: never through a link. Nothing is created:
/// a pack that is not there is not this job's.
pub(crate) fn open_pack_ro(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(nix::fcntl::OFlag::O_NOFOLLOW.bits())
        .open(path)
}

/// Write `data` at `at`, all of it. A short write is an error: the caller treats a chunk it could
/// not write whole as one the disk refused, which reads back as a gap.
pub(crate) fn write_at(f: &File, at: u64, data: &[u8]) -> io::Result<()> {
    fault::write_all(At::RingWrite, Who::Execd, data, |b| f.write_all_at(b, at))
}

/// Read up to `buf.len()` bytes of `f` from `at`.
pub(crate) fn read_at(f: &File, at: u64, buf: &mut [u8]) -> io::Result<usize> {
    f.read_at(buf, at)
}

/// Return `[at, at+len)` of `f` to the filesystem as a hole, its length unchanged: the bytes read
/// back as zeros, and the blocks are free.
pub(crate) fn punch(f: &File, at: u64, len: u64) -> io::Result<()> {
    if len == 0 {
        return Ok(());
    }
    nix::fcntl::fallocate(
        f.as_fd(),
        nix::fcntl::FallocateFlags::FALLOC_FL_PUNCH_HOLE
            | nix::fcntl::FallocateFlags::FALLOC_FL_KEEP_SIZE,
        i64::try_from(at).map_err(io::Error::other)?,
        i64::try_from(len).map_err(io::Error::other)?,
    )
    .map_err(io::Error::from)
}

/// Whether the filesystem under `dir` can punch a hole, asked once per directory and remembered.
///
/// A ring's pack lives in a directory of its own, one level under a jobs directory
/// ([`JobsDir`]), so the answer a server asks for its own directory speaks for every job it
/// writes: the filesystem is a property of where the directory is, and the probe writes nothing
/// that outlives it.
pub(crate) fn punch_hole_supported(dir: &Path) -> bool {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    static SEEN: OnceLock<Mutex<HashMap<PathBuf, bool>>> = OnceLock::new();
    let seen = SEEN.get_or_init(|| Mutex::new(HashMap::new()));
    if let Some(&ok) = crate::proc::locked(seen).get(dir) {
        return ok;
    }
    let ok = punch_probe(dir);
    crate::proc::locked(seen).insert(dir.to_path_buf(), ok);
    ok
}

/// [`punch_hole_supported`] asked of the filesystem itself: a scratch file two pages long, one
/// page of it punched, then removed. No fault file, no cache.
fn punch_probe(dir: &Path) -> bool {
    if cfg!(feature = "mut_pack_ignores_punch_probe") {
        // The mutant: the answer is not asked, and the pack is used on a filesystem that cannot
        // punch, whose eviction frees nothing. `tests/pack.rs` goes red.
        return true;
    }
    static N: AtomicU64 = AtomicU64::new(0);
    let path = dir.join(format!(
        ".punch-probe-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let probe = || -> io::Result<()> {
        let f = fault::io(At::SpoolProbe, Who::Path(&path), || {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(nix::fcntl::OFlag::O_NOFOLLOW.bits())
                .open(&path)
        })?;
        let page = 4096;
        fault::io(At::SpoolProbe, Who::Path(&path), || f.set_len(2 * page))?;
        // A test's way to stand on a filesystem that cannot punch, where mounting one is not: fail this.
        fault::io(At::SpoolPunchProbe, Who::Path(&path), || {
            punch(&f, page, page)
        })
    };
    let ok = probe().is_ok();
    let _ = fault::io(At::SpoolProbe, Who::Path(&path), || fs::remove_file(&path));
    ok
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    #[test]
    fn network_filesystems_are_named() {
        use super::network_fs;
        assert_eq!(network_fs(0xEF53), None); // ext4
        assert_eq!(network_fs(0x0102_1994), None); // tmpfs
        assert_eq!(network_fs(0x6969), Some("NFS"));
        assert_eq!(network_fs(0xFF53_4D42), Some("CIFS"));
        assert_eq!(network_fs(0x6573_5546), Some("FUSE"));
        assert_eq!(network_fs(0x0102_1997), Some("9p"));
    }

    use super::*;

    /// A spool that cannot be removed (a directory in it that may not be written; not as root,
    /// who may write any) is reported, stays under its mark, and goes at the next try.
    #[test]
    fn a_removal_that_fails_says_so_and_leaves_the_spool_findable() {
        use std::os::unix::fs::PermissionsExt as _;
        let tmp = tempfile::tempdir().unwrap();
        let jobs = JobsDir::open(Some(tmp.path()), None).unwrap();
        let base = jobs.stable();
        base.make_dir("m1").unwrap();
        let held = base.path().join("m1/held");
        fs::create_dir(&held).unwrap();
        fs::write(held.join("f"), b"x").unwrap();
        fs::set_permissions(&held, fs::Permissions::from_mode(0o500)).unwrap();
        assert!(!base.remove_dir_all("m1"), "a failed removal read as done");
        assert_eq!(base.dirs(), ["m1"]);
        fs::set_permissions(&held, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(base.remove_dir_all("m1"));
        assert!(base.remove_dir_all("m1"), "gone already is done");
        assert!(base.dirs().is_empty());
    }

    fn dead_pid() -> u32 {
        let mut c = std::process::Command::new("true").spawn().unwrap();
        let pid = c.id();
        c.wait().unwrap();
        pid
    }

    #[test]
    fn stale_removal_takes_only_its_own_dead_directories() {
        let base = tempfile::tempdir().unwrap();
        let uid = fs::metadata("/proc/self").unwrap().uid();
        let me = std::process::id();
        let dead = dead_pid();
        let mk = |name: String| {
            let p = base.path().join(name);
            fs::create_dir(&p).unwrap();
            fs::write(p.join("f"), b"x").unwrap();
            p
        };
        let stale = mk(format!("{PREFIX}{uid}-{dead}-aa"));
        let alive = mk(format!("{PREFIX}{uid}-{me}-bb"));
        let other_uid = mk(format!("{PREFIX}{}-{dead}-cc", uid + 1));
        let other_name = mk(format!("not-{PREFIX}{uid}-{dead}-dd"));
        let malformed = mk(format!("{PREFIX}x-y"));
        // A link with the right name is not a directory of ours, and its target is never followed.
        let target = mk("target".into());
        let link = base.path().join(format!("{PREFIX}{uid}-{dead}-ee"));
        std::os::unix::fs::symlink(&target, &link).unwrap();
        remove_stale(base.path(), uid, me);
        assert!(!stale.exists());
        for kept in [&alive, &other_uid, &other_name, &malformed, &target] {
            assert!(kept.join("f").exists(), "{kept:?} was removed");
        }
        assert!(link.symlink_metadata().is_ok());
    }

    #[test]
    fn a_jobs_directory_is_private_and_goes_away_with_its_server() {
        use std::os::unix::fs::PermissionsExt as _;
        let base = tempfile::tempdir().unwrap();
        let dir = JobsDir::open(Some(base.path()), None).unwrap();
        let path = dir.path.clone();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o700
        );
        fs::write(path.join("x"), b"y").unwrap();
        drop(dir);
        assert!(!path.exists());
    }

    #[test]
    fn the_stable_directory_is_refused_when_it_is_a_link_or_not_private() {
        use std::os::unix::fs::PermissionsExt as _;
        let base = tempfile::tempdir().unwrap();
        let state = Path::new("/state");
        let outside = tempfile::tempdir().unwrap();
        fs::create_dir(outside.path().join("victim")).unwrap();
        let stable = base.path().join(format!("{STABLE}{}", ledger_tag(state)));
        // A planted link: refused, and what it names is untouched.
        std::os::unix::fs::symlink(outside.path(), &stable).unwrap();
        assert!(JobsDir::open(Some(base.path()), Some(state)).is_err());
        assert!(outside.path().join("victim").is_dir());
        fs::remove_file(&stable).unwrap();
        // A directory too open: refused.
        fs::create_dir(&stable).unwrap();
        fs::set_permissions(&stable, fs::Permissions::from_mode(0o777)).unwrap();
        assert!(JobsDir::open(Some(base.path()), Some(state)).is_err());
        // Ours and private: taken, again and again (idempotent).
        fs::set_permissions(&stable, fs::Permissions::from_mode(0o700)).unwrap();
        for _ in 0..2 {
            let d = JobsDir::open(Some(base.path()), Some(state)).unwrap();
            assert_eq!(d.stable().path(), stable);
        }
        // No leftover per-server directory from the refusals.
        let left: Vec<_> = fs::read_dir(base.path())
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with(PREFIX))
            .collect();
        assert!(left.is_empty(), "{left:?}");
    }

    #[test]
    fn a_stable_directory_of_another_owner_is_refused() {
        let base = tempfile::tempdir().unwrap();
        let me = fs::metadata("/proc/self").unwrap().uid();
        // `/` is root's: when we are not root it is not ours; as root, any other uid will do.
        let d = base.path().join("d");
        fs::create_dir(&d).unwrap();
        assert!(Base::open(&d, me.wrapping_add(1)).is_err());
    }
}
