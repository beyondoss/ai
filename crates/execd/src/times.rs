//! A job's time index: for the reads its tail made, the ring offset of the first byte and the unix time in
//! nanoseconds (ADR 0005, L3). A line's time is the time of the read that delivered its first byte, which is the
//! entry with the greatest offset at or below the line's ([`Times::time_at`]).
//!
//! **Where it lives.** In the job's spool, beside the journal: a file `times` of 16-byte records
//! (`offset`, `ns`, little-endian), appended by the same call that appends the journal's piece, under the same
//! lock, with no fsync (a machine crash costs the page cache the journal's own writes cost; a process crash
//! costs nothing). In memory it is a sorted `Vec` the ring's window bounds: the entries below the ring's base
//! are dropped (all but the one that covers it), and the file is folded to the same when it is twice that.
//!
//! **Order of writes.** A read's entry is written *before* the ring takes its bytes and the journal its piece,
//! so every byte on disk anywhere (a chunk, the journal) has its entry on disk, or is covered by the entry
//! before it (a read soon after the last and few bytes on shares its entry, [`index_push`]). A crash between the entry and the
//! bytes leaves an entry the ring did not get back; [`Times::load`] cuts it.
//!
//! **What is decided where.** Whether a read takes an entry, and that the index stays sorted (offsets strictly
//! increasing, times never decreasing) whatever was read before or after a restart, is `execd_jobs::logs`
//! ([`index_push`], [`index_load`], [`index_cover`]; Verus). This file is the I/O around them.
//!
//! **Failing loud.** A write the disk refuses is logged once and stops the file (an append after a short write
//! would misalign every record after it); the memory index goes on, so a reader of the running job still sees
//! its times. The file is removed, so a restart knows the times are lost ([`Times::stopped`]) and a log cursor
//! never resumes such a job by time (LG21).

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write as _};
use std::os::fd::OwnedFd;
use std::os::unix::fs::OpenOptionsExt as _;

use crate::fault::{self, At, Who};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use execd_jobs::logs::{index_cover, index_load, index_push};
use nix::fcntl::OFlag;

const FILE: &str = "times";
const RECORD: usize = 16;
/// A fold when the file holds this many records more than twice the index: a small index never rewrites itself.
const SLACK: usize = 256;

/// The unix time now, in nanoseconds.
pub(crate) fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// `ns` unix nanoseconds as RFC 3339 UTC with nine fractional digits (a log line's `t`).
pub(crate) fn rfc3339(ns: u64) -> String {
    crate::rest::fsops::rfc3339(
        i64::try_from(ns / 1_000_000_000).unwrap_or(0),
        i64::try_from(ns % 1_000_000_000).unwrap_or(0),
    )
}

struct Disk {
    dir: PathBuf,
    /// Keeps the descriptor `dir` names open (see `tail::Spool::guard`).
    _hold: Arc<OwnedFd>,
    file: File,
    /// A write failed: the file is left as it is.
    stopped: bool,
}

/// One job's index.
pub(crate) struct Times {
    entries: Vec<(u64, u64)>,
    /// Records in the file.
    on_disk: usize,
    disk: Option<Disk>,
    /// A record could not be written, so the file is gone: after a restart these times are not the ones the
    /// running server gave.
    lost: bool,
}

impl Times {
    /// An index with no file: a job with no spool keeps its times in memory only.
    pub fn memory() -> Self {
        Self {
            entries: Vec::new(),
            on_disk: 0,
            disk: None,
            lost: false,
        }
    }

    /// A new job's: an empty file in `dir`.
    pub fn create(dir: &Path, hold: Arc<OwnedFd>) -> io::Result<Self> {
        Self::at(dir, hold, &[])
    }

    /// A restarted job's: what the file held, sorted and cut at `end` (the ring's end after its recovery), written
    /// back so the file is what the index is (a stale tail or a torn record would misorder what is appended
    /// after it).
    ///
    /// It never fails: an index costs a line its time, and no failure of it may cost a line. A file that
    /// cannot be read or written back is removed and the times are lost ([`Times::stopped`]).
    pub fn load(dir: &Path, hold: Arc<OwnedFd>, end: u64) -> Self {
        let gone = |entries: Vec<(u64, u64)>| Self {
            entries,
            lost: true,
            ..Self::memory()
        };
        let raw: Vec<(u64, u64)> = match fs::read(dir.join(FILE)) {
            Ok(bytes) => bytes
                .chunks_exact(RECORD)
                .map(|r| {
                    (
                        u64::from_le_bytes(r[..8].try_into().unwrap_or([0; 8])),
                        u64::from_le_bytes(r[8..].try_into().unwrap_or([0; 8])),
                    )
                })
                .collect(),
            // A refused write takes the file away ([`Disk::fail`]): these times are lost, and stay so (no file
            // is made again).
            Err(e) if e.kind() == io::ErrorKind::NotFound => return gone(Vec::new()),
            Err(e) => {
                crate::log_warn!("cannot read a job's time index; its lines' times are lost: {e}");
                unlink(&dir.join(FILE));
                return gone(Vec::new());
            }
        };
        let entries = index_load(&raw, end);
        Self::at(dir, hold, &entries).unwrap_or_else(|e| {
            crate::log_warn!(
                "cannot write a job's time index back; its lines keep their times until the next restart: {e}"
            );
            // Short of what is read from here on, the old file would time those lines earlier, unsaid.
            unlink(&dir.join("times.new"));
            unlink(&dir.join(FILE));
            gone(entries)
        })
    }

    fn at(dir: &Path, hold: Arc<OwnedFd>, entries: &[(u64, u64)]) -> io::Result<Self> {
        let file = write_aside(dir, entries)?;
        Ok(Self {
            entries: entries.to_vec(),
            on_disk: entries.len(),
            lost: false,
            disk: Some(Disk {
                dir: dir.to_path_buf(),
                _hold: hold,
                file,
                stopped: false,
            }),
        })
    }

    /// The tail is about to give the ring the bytes from `at` (its end), read at `ns`.
    pub fn record(&mut self, at: u64, ns: u64) {
        if !index_push(&mut self.entries, at, ns) {
            return;
        }
        let Some(d) = self.disk.as_mut().filter(|d| !d.stopped) else {
            return;
        };
        let mut rec = [0u8; RECORD];
        rec[..8].copy_from_slice(&at.to_le_bytes());
        rec[8..].copy_from_slice(&ns.to_le_bytes());
        match fault::write_all(At::TimesAppend, Who::Path(&d.dir), &rec, |b| {
            d.file.write_all(b)
        }) {
            Ok(()) => self.on_disk += 1,
            Err(e) => {
                d.fail("append", &e);
                self.lost = true;
            }
        }
    }

    /// The ring now starts at `base`: forget what no offset it holds needs, and fold the file when it has
    /// outgrown the index.
    pub fn trim(&mut self, base: u64) {
        let k = index_cover(&self.entries, base);
        if k > 0 {
            self.entries.drain(..k);
        }
        if self.on_disk > 2 * self.entries.len() + SLACK
            && let Some(d) = self.disk.as_mut().filter(|d| !d.stopped)
        {
            match write_aside(&d.dir, &self.entries) {
                Ok(file) => {
                    d.file = file;
                    self.on_disk = self.entries.len();
                }
                Err(e) => {
                    d.fail("fold", &e);
                    self.lost = true;
                }
            }
        }
    }

    /// The job ended: nothing is read again, so the file's handle goes (an ended job holds no descriptor, as the
    /// ring's chunks do not). The index stays for readers.
    pub fn close(&mut self) {
        self.disk = None;
    }

    /// The output was dropped (the retention): nothing is held, and the file goes with the spool.
    pub fn drop_all(&mut self) {
        self.entries.clear();
        self.on_disk = 0;
        self.disk = None;
    }

    /// When the read that delivered the byte at `off` happened: the entry with the greatest offset at or
    /// below it. An offset before the first entry (the output before the index began, after a restart that
    /// lost the journal) answers the first entry's time, never an earlier one than was recorded. `None`: no
    /// read was recorded.
    pub fn time_at(&self, off: u64) -> Option<u64> {
        let i = self.entries.partition_point(|e| e.0 <= off);
        self.entries.get(i.saturating_sub(1)).map(|e| e.1)
    }

    /// The time of the last read recorded; 0 for none.
    pub fn last(&self) -> u64 {
        self.entries.last().map_or(0, |e| e.1)
    }

    /// The index is not on disk whole: a write was refused, now or before a restart.
    pub fn stopped(&self) -> bool {
        self.lost
    }

    #[cfg(test)]
    pub fn entries(&self) -> &[(u64, u64)] {
        &self.entries
    }
}

impl Disk {
    fn fail(&mut self, what: &str, e: &io::Error) {
        if !self.stopped {
            self.stopped = true;
            // A file short of the index would time later lines earlier after a restart, unsaid: it goes, and
            // its absence says so. An unlink needs no space.
            unlink(&self.dir.join(FILE));
            crate::log_warn!(
                "cannot write a job's time index ({what}); its lines read after a restart take the last recorded time: {e}"
            );
        }
    }
}

/// Remove a short or unreadable index, or a rewrite's leftover.
fn unlink(file: &Path) {
    if let Err(e) = fault::io(At::TimesUnlink, Who::Path(file), || fs::remove_file(file))
        && e.kind() != io::ErrorKind::NotFound
    {
        crate::log_error!("cannot remove a job's short time index: {e}");
    }
}

/// Replace the file with `entries`, atomically, and open it for appending.
fn write_aside(dir: &Path, entries: &[(u64, u64)]) -> io::Result<File> {
    let tmp = dir.join("times.new");
    let _ = fault::io(At::TimesUnlink, Who::Path(&tmp), || fs::remove_file(&tmp));
    let mut f = fault::io(At::TimesCreate, Who::Path(&tmp), || {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(OFlag::O_NOFOLLOW.bits())
            .open(&tmp)
    })?;
    let mut out = Vec::with_capacity(entries.len() * RECORD);
    for (off, ns) in entries {
        out.extend_from_slice(&off.to_le_bytes());
        out.extend_from_slice(&ns.to_le_bytes());
    }
    fault::write_all(At::TimesWrite, Who::Path(&tmp), &out, |b| f.write_all(b))?;
    drop(f);
    fault::io(At::TimesRename, Who::Path(&tmp), || {
        fs::rename(&tmp, dir.join(FILE))
    })?;
    OpenOptions::new()
        .append(true)
        .custom_flags(OFlag::O_NOFOLLOW.bits())
        .open(dir.join(FILE))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::spool::JobsDir;
    use crate::tail::Spool;
    use execd_jobs::logs::INDEX_GAP_NS;

    const MS: u64 = INDEX_GAP_NS;

    fn spool() -> (tempfile::TempDir, JobsDir, Spool) {
        let base = tempfile::tempdir().unwrap();
        let jobs = JobsDir::open(Some(base.path()), Some(Path::new("/state"))).unwrap();
        let (sp, _w) = Spool::create(jobs.stable(), "j").unwrap();
        (base, jobs, sp)
    }

    fn file(sp: &Spool) -> Vec<(u64, u64)> {
        fs::read(sp.access().join(FILE))
            .unwrap()
            .chunks_exact(RECORD)
            .map(|r| {
                (
                    u64::from_le_bytes(r[..8].try_into().unwrap()),
                    u64::from_le_bytes(r[8..].try_into().unwrap()),
                )
            })
            .collect()
    }

    /// A line's time is the read that delivered its first byte; reads within a millisecond share an entry.
    #[test]
    fn a_lines_time_is_the_read_that_delivered_its_first_byte() {
        let (_b, _j, sp) = spool();
        let mut t = Times::create(&sp.access(), sp.guard()).unwrap();
        t.record(0, 10 * MS);
        t.record(100, 10 * MS + 1);
        t.record(200, 20 * MS);
        t.record(300, 40 * MS);
        assert_eq!(t.entries(), &[(0, 10 * MS), (200, 20 * MS), (300, 40 * MS)]);
        assert_eq!(t.time_at(0), Some(10 * MS));
        assert_eq!(t.time_at(150), Some(10 * MS));
        assert_eq!(t.time_at(200), Some(20 * MS));
        assert_eq!(t.time_at(299), Some(20 * MS));
        assert_eq!(t.time_at(10_000), Some(40 * MS));
        assert_eq!(Times::memory().time_at(5), None);
    }

    /// The file is the index: a restart reads back what was recorded, and what is recorded after it is in order
    /// with it, so a second restart reads all of it (X1 to X3 for the index).
    #[test]
    fn a_restart_reads_back_the_index_and_continues_it() {
        let (_b, _j, sp) = spool();
        let mut t = Times::create(&sp.access(), sp.guard()).unwrap();
        for i in 0..50u64 {
            t.record(i * 100, (i + 1) * 10 * MS);
        }
        let before = t.entries().to_vec();
        assert_eq!(file(&sp), before);
        drop(t);
        let mut t = Times::load(&sp.access(), sp.guard(), 5000).unwrap();
        assert_eq!(t.entries(), before);
        // The clock after the restart is later; offsets continue.
        t.record(5000, 1_000 * MS);
        t.record(5100, 1_000 * MS + 5);
        t.record(5200, 1_002 * MS);
        drop(t);
        let t = Times::load(&sp.access(), sp.guard(), 6000).unwrap();
        assert_eq!(t.entries().len(), 52);
        assert_eq!(t.time_at(5150), Some(1_000 * MS));
        assert_eq!(t.time_at(5200), Some(1_002 * MS));
        assert!(
            t.entries()
                .windows(2)
                .all(|w| w[0].0 < w[1].0 && w[0].1 <= w[1].1)
        );
    }

    /// An entry whose bytes the ring did not get back is cut, and so is a torn record, and the file is rewritten
    /// so what is appended after it stays in order.
    #[test]
    fn a_restart_cuts_what_the_ring_did_not_get_back() {
        let (_b, _j, sp) = spool();
        let mut t = Times::create(&sp.access(), sp.guard()).unwrap();
        for i in 0..10u64 {
            t.record(i * 100, (i + 1) * 10 * MS);
        }
        drop(t);
        // A torn record at the end.
        let mut f = OpenOptions::new()
            .append(true)
            .open(sp.access().join(FILE))
            .unwrap();
        f.write_all(&[7; 9]).unwrap();
        drop(f);
        let mut t = Times::load(&sp.access(), sp.guard(), 450).unwrap();
        assert_eq!(t.entries().len(), 5);
        assert_eq!(file(&sp), t.entries());
        t.record(450, 500 * MS);
        drop(t);
        let t = Times::load(&sp.access(), sp.guard(), 10_000).unwrap();
        assert_eq!(t.entries().len(), 6);
        assert_eq!(t.time_at(450), Some(500 * MS));
    }

    /// The index follows the ring's window: entries below the base go (all but the covering one), and the file
    /// is folded when it is much larger than the index.
    #[test]
    fn the_index_follows_the_rings_window_and_the_file_is_folded() {
        let (_b, _j, sp) = spool();
        let mut t = Times::create(&sp.access(), sp.guard()).unwrap();
        for i in 0..2000u64 {
            t.record(i * 10, (i + 1) * 2 * MS);
        }
        assert_eq!(t.entries().len(), 2000);
        assert_eq!(file(&sp).len(), 2000);
        t.trim(10_005);
        // The entry at 10_000 covers the base.
        assert_eq!(t.entries()[0].0, 10_000);
        assert_eq!(t.entries().len(), 1000);
        assert_eq!(t.time_at(10_005), Some(1001 * 2 * MS));
        // 1000 records for an index of 1000: no fold yet; once the window has moved on, the file folds.
        assert_eq!(file(&sp).len(), 2000);
        t.trim(19_900);
        assert_eq!(t.entries().len(), 10);
        assert_eq!(file(&sp), t.entries());
        // Appending after a fold goes to the new file.
        t.record(20_000, 5000 * MS);
        assert_eq!(file(&sp).len(), 11);
    }

    /// A job whose output was dropped keeps nothing.
    #[test]
    fn dropped_output_drops_its_index() {
        let (_b, _j, sp) = spool();
        let mut t = Times::create(&sp.access(), sp.guard()).unwrap();
        t.record(0, MS);
        t.drop_all();
        t.record(10, 5 * MS);
        assert_eq!(t.time_at(10), Some(5 * MS));
        assert_eq!(file(&sp), vec![(0, MS)]);
    }

    /// A job whose index the disk refused is known as such after every restart, not only the first.
    #[test]
    fn a_refused_index_stays_known_across_restarts() {
        let (_b, _j, sp) = spool();
        let mut t = Times::create(&sp.access(), sp.guard()).unwrap();
        t.record(0, MS);
        assert!(!t.stopped());
        t.disk
            .as_mut()
            .unwrap()
            .fail("append", &io::Error::other("no space"));
        t.lost = true;
        drop(t);
        for _ in 0..2 {
            assert!(
                Times::load(&sp.access(), sp.guard(), 100)
                    .unwrap()
                    .stopped()
            );
        }
    }
}
