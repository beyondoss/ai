//! A job's output spool: the files its standard output and error are kept in, and how execd reads them.
//!
//! Two files, `out` and `err`, opened by execd with `O_APPEND` ([`execd_jobs::output_sink`], S1). The
//! job never holds them: it writes to two pipes, which the keeper (`pipes.rs`) copies into them, so
//! nothing it does to fd 1 or 2 can erase a byte, and execd can be stopped, restarted or replaced
//! while the job writes on. (A terminal's keeper writes `out` itself.) execd reads each file from its
//! own offset ([`Tail`]) into the job's ring, which is where the offsets, the stderr labels and the
//! retention live (`ring.rs`); a restarted execd opens the same files again and reads what they hold.
//!
//! **Wakeups.** A file gives no readiness, so one `inotify` instance ([`Hub`]) watches every job's
//! files for `IN_MODIFY` and wakes the job's tail: a write reaches the ring as fast as it reached
//! it through a pipe, with no polling. A tail always reads to the end before it waits, and a wake
//! that finds nothing to read is harmless, so a lost or doubled event costs nothing; a queue
//! overflow wakes every tail.
//!
//! **Bounds.** Bytes execd has read are returned to the filesystem (`FALLOC_FL_PUNCH_HOLE`, in
//! 64 KiB steps), so a spool holds what execd has not yet read plus under one step per stream. The
//! file's length is the stream's byte count; its blocks are the backlog. A spool that cannot be
//! punched (a filesystem without it) keeps everything until the job is removed; that is logged
//! once.
//!
//! **Where.** With `EXECD_STATE_DIR`, `<state>/spool/<mark>/`: it outlives the process, and
//! recovery finds it by the job's mark. Without, under the jobs directory, which dies with execd
//! (nothing could adopt the job anyway). The directory is `0700`, the files `0600`, created
//! `O_EXCL` and opened `O_NOFOLLOW`, and it is deleted when the job is removed.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write as _};
use std::os::fd::AsFd;

pub(crate) use crate::spool::Spool;
use crate::watch::{Hub, Wake};
use std::os::unix::fs::{FileExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nix::fcntl::{FallocateFlags, OFlag, fallocate};
use nix::sys::inotify::WatchDescriptor;
use nix::unistd::{Whence, lseek};

use crate::fault::{self, At, Who};

/// Bytes read at once, and the step in which read bytes are returned to the filesystem.
const STEP: usize = 64 * 1024;

fn open_flags() -> i32 {
    OFlag::O_NOFOLLOW.bits()
}

/// Where a tail starts reading.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Start {
    /// A new job.
    Zero,
    /// A job a previous execd left without a journal.
    Data,
    /// The cursors of `out` and `err` ([`execd_jobs::resume`]).
    At([u64; 2]),
}

/// One stream's read side.
struct Stream {
    file: File,
    /// The next byte to read.
    off: u64,
    /// Everything before this is returned to the filesystem.
    punched: u64,
    /// Everything before this is in the ring and the journal: it may be returned.
    held: u64,
    /// The last read was refused: what the file holds from `off` is not in the ring.
    failed: Option<io::ErrorKind>,
}

impl Stream {
    fn open(path: &Path, start: Start, which: usize) -> io::Result<Self> {
        // Read and write: the write is for `fallocate`, which punches what has been read.
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(open_flags())
            .open(path)?;
        let off = match start {
            Start::Zero => 0,
            // The journal is gone: what is not a hole is what the last execd had not yet read (or
            // read in the step it had not yet returned). Bytes may repeat; none is lost.
            Start::Data => match lseek(file.as_fd(), 0, Whence::SeekData) {
                Ok(o) => u64::try_from(o).unwrap_or(0),
                // Nothing but a hole: everything was read.
                Err(nix::errno::Errno::ENXIO) => file.metadata()?.len(),
                // Anything else says nothing about what was read: not an end.
                Err(e) => return Err(e.into()),
            },
            // The kernel's `resume`: exactly after the last byte consumed.
            Start::At(c) => c[which],
        };
        Ok(Self {
            file,
            off,
            // From the start of the file: what a crash left read and not yet returned goes with the next punch.
            punched: 0,
            held: off,
            failed: None,
        })
    }

    /// Return what is held elsewhere, up to the last whole step, to the filesystem.
    fn punch(&mut self, warned: &mut bool) {
        let upto = self.held - self.held % STEP as u64;
        if upto < self.punched + STEP as u64 {
            return;
        }
        let r = fault::io(At::TailPunch, Who::Execd, || {
            fallocate(
                self.file.as_fd(),
                FallocateFlags::FALLOC_FL_PUNCH_HOLE | FallocateFlags::FALLOC_FL_KEEP_SIZE,
                self.punched as i64,
                (upto - self.punched) as i64,
            )
        });
        match r {
            Ok(()) => self.punched = upto,
            Err(e) => {
                if !*warned {
                    *warned = true;
                    crate::log_warn!("cannot return read job output to the filesystem: {e}");
                }
                // Not retried at every read: the next attempt starts a step on.
                self.punched = upto;
            }
        }
    }
}

/// The read side of a job's spool: both files, each from its own offset.
pub(crate) struct Tail {
    streams: [Stream; 2],
    buf: Vec<u8>,
    warned: bool,
    error: Option<io::Error>,
    /// Woken when a file of this job is written.
    pub wake: Arc<Wake>,
    hub: Arc<Hub>,
    wds: [WatchDescriptor; 2],
}

impl Tail {
    /// Open the job's files for reading and start watching them.
    pub fn open(hub: &Arc<Hub>, spool: &Spool, start: Start) -> io::Result<Self> {
        let streams = [
            Stream::open(&spool.access().join("out"), start, 0)?,
            Stream::open(&spool.access().join("err"), start, 1)?,
        ];
        let wake = Arc::new(Wake::default());
        let wds = [
            hub.watch(&spool.access().join("out"), &wake)?,
            hub.watch(&spool.access().join("err"), &wake)?,
        ];
        Ok(Self {
            streams,
            buf: vec![0u8; STEP],
            warned: false,
            error: None,
            wake,
            hub: hub.clone(),
            wds,
        })
    }

    /// Whether a file holds bytes past what was read, or cannot say.
    pub fn behind(&self) -> bool {
        self.streams
            .iter()
            .any(|s| s.file.metadata().map_or(true, |m| m.len() > s.off))
    }

    /// Whether a file has a hole where its next read starts: bytes that were there and are gone.
    pub fn holed(&self) -> bool {
        self.streams.iter().any(|s| {
            s.file.metadata().is_ok_and(|m| m.len() > s.off)
                && match lseek(s.file.as_fd(), s.off as i64, Whence::SeekData) {
                    Ok(data) => data as u64 > s.off,
                    Err(nix::errno::Errno::ENXIO) => true,
                    Err(e) => {
                        crate::log_warn!("cannot check a job's output for a hole: {e}");
                        false
                    }
                }
        })
    }

    /// The next byte of `out` and of `err` to read.
    pub fn offsets(&self) -> [u64; 2] {
        [self.streams[0].off, self.streams[1].off]
    }

    /// Read both files, a buffer from each in turn so neither starves the other, and hand each
    /// piece to `sink` (`stderr` for the `err` file). `sink` answers [`Took::Gone`] to stop (the job
    /// is gone); then so does this. A piece is returned to the filesystem only when `sink` says
    /// the ring and journal hold it ([`Took::Held`]): at the batch's end, or with `eager` (the kernel's
    /// [`reclaim_now`](crate::job_kernel::tail::reclaim_now) on a nearly full disk) at once. At most `rounds` rounds per call, so a job writing flat out gives
    /// the caller a turn between batches.
    /// Blocking: the sink writes the ring's chunks and journal,
    /// and this punches the files.
    pub fn drain_batch(
        &mut self,
        rounds: usize,
        eager: bool,
        sink: impl FnMut(&[u8], bool) -> Took,
    ) -> Drained {
        let drained = self.read_rounds(rounds, eager, sink);
        if crate::job_kernel::tail::reclaim_now(true, None) {
            for s in &mut self.streams {
                s.punch(&mut self.warned);
            }
        }
        drained
    }

    /// Whether read bytes are to be returned a piece at a time: the spool's filesystem is nearly full.
    pub fn eager(&self) -> bool {
        let free = nix::sys::statvfs::fstatvfs(&self.streams[0].file)
            .ok()
            .map(|v| v.blocks_available().saturating_mul(v.fragment_size()));
        crate::job_kernel::tail::reclaim_now(false, free)
    }

    fn read_rounds(
        &mut self,
        rounds: usize,
        eager: bool,
        mut sink: impl FnMut(&[u8], bool) -> Took,
    ) -> Drained {
        for _ in 0..rounds {
            // A read that filled its buffer may have left bytes behind; one that did not reached the
            // end of its file. A round with no full read has therefore read both files to their ends
            // (a byte written after is a new event for the hub), so the batch is idle without one more
            // round of empty reads.
            let mut full = false;
            for (i, s) in self.streams.iter_mut().enumerate() {
                let n = match read_spool(&s.file, &mut self.buf, s.off) {
                    Ok(n) => n,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                        full = true;
                        continue;
                    }
                    Err(e) => {
                        // Never the end of the file: the offset stays, and the caller tries again.
                        s.failed = Some(e.kind());
                        self.error = Some(e);
                        continue;
                    }
                };
                s.failed = None;
                if n == 0 {
                    continue;
                }
                full |= n == self.buf.len();
                s.off += n as u64;
                match sink(&self.buf[..n], i == 1) {
                    Took::Held => {
                        s.held = s.off;
                        if eager {
                            s.punch(&mut self.warned);
                        }
                    }
                    // The journal does not hold it: the spool file stays the byte's home until a
                    // rewrite does, and the next piece it takes punches up to here.
                    Took::Unheld => {}
                    Took::Gone => return Drained::Stopped,
                }
            }
            if !full {
                return if self.streams.iter().any(|s| s.failed.is_some()) {
                    Drained::Unread
                } else {
                    Drained::Idle
                };
            }
        }
        Drained::More
    }

    /// Why a read was last refused, once: for the log.
    pub fn take_error(&mut self) -> Option<io::Error> {
        self.error.take()
    }

    /// The bytes not read of the streams whose last read was refused (`execd_jobs::tail::lost_bytes`);
    /// of every stream when `torn`, a batch having panicked with no say which it was reading.
    pub fn unread(&self, torn: bool) -> u64 {
        self.streams
            .iter()
            .filter(|s| torn || s.failed.is_some())
            .map(|s| {
                let len = s.file.metadata().ok().map(|m| m.len());
                crate::job_kernel::tail::lost_bytes(len, s.off)
            })
            .fold(0, u64::saturating_add)
    }
}

/// One read of a spool file, a point a test can fail: what it cannot read is a declared gap.
fn read_spool(file: &File, buf: &mut [u8], off: u64) -> io::Result<usize> {
    fault::io(At::SpoolRead, Who::Execd, || file.read_at(buf, off))
}

/// What [`Tail::drain_batch`]'s sink did with a piece.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Took {
    /// The ring and the journal hold it: the spool may give its bytes back.
    Held,
    /// The ring holds it and the journal does not: the spool keeps its bytes.
    Unheld,
    /// The job is gone: stop.
    Gone,
}

/// How [`Tail::drain_batch`] ended. `Stopped` is also what a panicking batch counts as.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum Drained {
    /// The sink refused a piece: the job is gone.
    #[default]
    Stopped,
    /// Both files are read to their ends.
    Idle,
    /// The batch used its rounds up; there may be more.
    More,
    /// A read was refused: the files are not read to their ends.
    Unread,
}

/// Rounds of reading per [`Tail::drain_batch`] call off the runtime: at most 2 x 16 x 64 KiB.
pub const ROUNDS: usize = 16;

impl Drop for Tail {
    fn drop(&mut self) {
        for wd in self.wds {
            self.hub.unwatch(wd);
        }
    }
}

const JOURNAL: &str = "journal";
/// How far the job's ring offsets are ahead of its two file cursors: 8 bytes, written by a restart that could
/// not continue the journal ([`execd_jobs::cold_base`]). No file: 0.
const SKEW: &str = "skew";
/// Bytes of the journal's header: the two cursors at its start.
const HEADER: usize = 16;

/// The unfinished chunk of a job's ring, kept on disk beside it: what execd consumed from the two
/// files and has not yet written to a chunk, in the order it ring-ed it, with the cursors of the two
/// files at its start. A restarted execd rebuilds the ring from the chunk files and this
/// ([`execd_jobs::resume`], [`execd_jobs::replay_skip`]), so a client's offset names the same byte
/// before and after. Appended before the bytes read are returned to the filesystem, so a byte is
/// always in a spool file or in the journal. Replaced whole (written aside and renamed) whenever
/// the ring flushes a chunk, so it never holds more than the unfinished chunk plus one piece.
pub(crate) struct Journal {
    dir: PathBuf,
    /// Keeps the descriptor `dir` names open (see [`Spool::guard`]).
    _hold: Arc<std::os::fd::OwnedFd>,
    file: File,
    /// The cursors of `out` and `err` at the first byte held.
    start: [u64; 2],
    /// What the file holds after the header, as it was ring-ed.
    pieces: std::collections::VecDeque<(bool, Vec<u8>)>,
    held: usize,
    warned: bool,
    /// A write failed: the file may end in a fragment, or lack pieces, so it is rewritten whole
    /// before anything is appended to it.
    broken: bool,
    buf: Vec<u8>,
}

impl Journal {
    /// A journal in `dir` holding the last `ring_tail` bytes of `pieces`, which follow `start`
    /// (a new job's: nothing, from zero).
    pub fn create(
        dir: &Path,
        hold: Arc<std::os::fd::OwnedFd>,
        start: [u64; 2],
        pieces: Vec<(bool, Vec<u8>)>,
        ring_tail: usize,
    ) -> io::Result<Self> {
        let mut j = Self::held(dir, hold, start, pieces, ring_tail)?;
        j.rewrite()?;
        Ok(j)
    }

    /// [`Self::create`] for a journal a restart continues. A disk with no room for the rewrite is not a
    /// journal that cannot be continued: the old file stays as it is (a rewrite is aside and renamed),
    /// this one is broken until a write succeeds, and meanwhile the spool gives no byte back.
    pub fn resume(
        dir: &Path,
        hold: Arc<std::os::fd::OwnedFd>,
        start: [u64; 2],
        pieces: Vec<(bool, Vec<u8>)>,
        ring_tail: usize,
    ) -> io::Result<Self> {
        let mut j = Self::held(dir, hold, start, pieces, ring_tail)?;
        match j.rewrite() {
            Ok(()) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
                ) && !cfg!(feature = "mut_resume_needs_room") =>
            {
                j.broken = true;
                crate::log_warn!("no room to rewrite a job's journal; the old one is kept: {e}");
            }
            Err(e) => return Err(e),
        }
        Ok(j)
    }

    fn held(
        dir: &Path,
        hold: Arc<std::os::fd::OwnedFd>,
        start: [u64; 2],
        pieces: Vec<(bool, Vec<u8>)>,
        ring_tail: usize,
    ) -> io::Result<Self> {
        let held = pieces.iter().map(|p| p.1.len()).sum();
        let mut j = Self {
            dir: dir.to_path_buf(),
            _hold: hold,
            // Replaced by `rewrite`.
            file: File::open("/dev/null")?,
            start,
            pieces: pieces.into(),
            held,
            warned: false,
            broken: false,
            buf: Vec::new(),
        };
        j.trim_to(ring_tail);
        Ok(j)
    }

    /// Drop the front until `ring_tail` bytes are held: those went to a chunk, so they are behind
    /// the cursors now.
    fn trim_to(&mut self, ring_tail: usize) {
        let mut drop_n = self.held.saturating_sub(ring_tail);
        self.held -= drop_n;
        while drop_n > 0 {
            let Some((e, p)) = self.pieces.front_mut() else {
                break;
            };
            let n = drop_n.min(p.len());
            self.start[usize::from(*e)] += n as u64;
            p.drain(..n);
            drop_n -= n;
            if p.is_empty() {
                self.pieces.pop_front();
            }
        }
    }

    /// `data` was ring-ed (from stderr when `stderr`) and the ring's unfinished chunk is now
    /// `ring_tail` bytes: append it, or, when the ring flushed a chunk or the last write failed,
    /// replace the journal with the unfinished chunk's last `ring_tail` bytes. `false`: the file
    /// does not hold what was recorded (logged once), so the spool must keep the bytes.
    pub fn record(&mut self, stderr: bool, data: &[u8], ring_tail: usize) -> bool {
        self.pieces.push_back((stderr, data.to_vec()));
        self.held += data.len();
        let append = ring_tail == self.held
            && (!self.broken || cfg!(feature = "mut_journal_appends_behind_fragment"));
        let r = if append {
            self.buf.clear();
            self.buf.push(u8::from(stderr));
            self.buf
                .extend_from_slice(&(data.len() as u32).to_le_bytes());
            self.buf.extend_from_slice(data);
            self.append()
        } else {
            self.trim_to(ring_tail);
            self.rewrite()
        };
        self.broken = r.is_err();
        if let Err(e) = r
            && !self.warned
        {
            self.warned = true;
            crate::log_warn!("cannot journal a job's output; a crash may lose its offsets: {e}");
        }
        !self.broken || cfg!(feature = "mut_journal_punches_while_broken")
    }

    /// Append the record in `buf`.
    fn append(&mut self) -> io::Result<()> {
        fault::write_all(At::JournalAppend, Who::Path(&self.dir), &self.buf, |b| {
            self.file.write_all(b)
        })
    }

    /// Replace the file with the header and the pieces, atomically.
    fn rewrite(&mut self) -> io::Result<()> {
        fault::io(At::JournalRewrite, Who::Path(&self.dir), || {
            Ok::<_, io::Error>(())
        })?;
        let tmp = self.dir.join("journal.new");
        let _ = fault::io(At::JournalUnlink, Who::Path(&tmp), || fs::remove_file(&tmp));
        let mut f = fault::io(At::JournalCreate, Who::Path(&tmp), || {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(open_flags())
                .open(&tmp)
        })?;
        let mut out = Vec::with_capacity(HEADER + self.held + 5 * self.pieces.len());
        out.extend_from_slice(&self.start[0].to_le_bytes());
        out.extend_from_slice(&self.start[1].to_le_bytes());
        for (e, p) in &self.pieces {
            out.push(u8::from(*e));
            out.extend_from_slice(&(p.len() as u32).to_le_bytes());
            out.extend_from_slice(p);
        }
        fault::write_all(At::JournalWrite, Who::Path(&tmp), &out, |b| f.write_all(b))?;
        drop(f);
        fault::io(At::JournalRename, Who::Path(&tmp), || {
            fs::rename(&tmp, self.dir.join(JOURNAL))
        })?;
        self.file = OpenOptions::new()
            .append(true)
            .custom_flags(open_flags())
            .open(self.dir.join(JOURNAL))?;
        Ok(())
    }

    /// The skew of the job in `dir` ([`SKEW`]). `None`: there is one and it cannot be read.
    pub fn skew(dir: &Path) -> Option<u64> {
        match fs::read(dir.join(SKEW)) {
            Ok(b) => Some(u64::from_le_bytes(b.try_into().ok()?)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Some(0),
            Err(_) => None,
        }
    }

    pub fn set_skew(dir: &Path, skew: u64) -> io::Result<()> {
        let tmp = dir.join("skew.new");
        let _ = fault::io(At::JournalUnlink, Who::Path(&tmp), || fs::remove_file(&tmp));
        let mut f = fault::io(At::JournalCreate, Who::Path(&tmp), || {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(open_flags())
                .open(&tmp)
        })?;
        let bytes = skew.to_le_bytes();
        fault::write_all(At::JournalWrite, Who::Path(&tmp), &bytes, |b| {
            f.write_all(b)
        })?;
        drop(f);
        fault::io(At::JournalRename, Who::Path(&tmp), || {
            fs::rename(&tmp, dir.join(SKEW))
        })
    }

    /// Remove the journal of `dir`: one a restart cannot continue is not to be read again.
    pub fn remove(dir: &Path) -> io::Result<()> {
        let file = dir.join(JOURNAL);
        match fault::io(At::JournalUnlink, Who::Path(&file), || {
            fs::remove_file(&file)
        }) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }

    /// What a previous execd journalled in `dir`: the cursors at its start and its pieces. A piece
    /// the crash cut short is not there (its bytes are still in the spool files). `None`: no
    /// journal, or not one of ours.
    pub fn load(dir: &Path) -> Option<Saved> {
        let bytes = fs::read(dir.join(JOURNAL)).ok()?;
        let head = bytes.get(..HEADER)?;
        let start = [
            u64::from_le_bytes(head[..8].try_into().ok()?),
            u64::from_le_bytes(head[8..].try_into().ok()?),
        ];
        let mut at = HEADER;
        let mut pieces = Vec::new();
        while let Some(h) = bytes.get(at..at + 5) {
            let len = u32::from_le_bytes(h[1..].try_into().ok()?) as usize;
            let Some(data) = bytes.get(at + 5..at + 5 + len) else {
                break;
            };
            pieces.push((h[0] == 1, data.to_vec()));
            at += 5 + len;
        }
        Some((start, pieces))
    }
}

/// A journal as read back: the cursors at its start and its pieces (`true`: stderr).
pub(crate) type Saved = ([u64; 2], Vec<(bool, Vec<u8>)>);
