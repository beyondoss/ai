//! The one log's writer: the output keeper's, one a job. Create, append, start the next segment, delete the
//! oldest, take a new limit. A write the disk refuses or cuts short keeps its rest and goes on when asked.
//! Which segments go is the kernel's (`execd_log::retire`); a new one starts by the format's rule, and never
//! while anything of the last record is unwritten.

use std::fs::File;
use std::io;
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};
use std::time::{Duration, Instant};

use rustix::fs::{AtFlags, Mode, OFlags};
use rustix::io::Errno;

use super::format::{self, HEADER, RECORD, RECORD_MAX, SEGMENT, Stream};
use crate::fault::{self, At, Who};

/// The log's directory in a job's spool.
pub const DIR: &str = "log";
/// The microseconds after its segment's base that a record header cannot say: 40 bits of them.
const DELTA_END: u64 = 1 << 40;
/// The first wait before a refused delete is asked again, and the longest.
const AGAIN: Duration = Duration::from_millis(50);
const AGAIN_MAX: Duration = Duration::from_secs(5);

/// What an append or a retry did besides taking the bytes.
#[derive(Debug, Default)]
pub struct Appended {
    /// The disk took not all of it: the rest is held. Read neither pipe of this job, and [`Writer::retry`].
    pub blocked: Option<io::Error>,
    /// A segment could not be deleted, said once until one goes. It is tried again before any newer one is,
    /// and the writer is [`Writer::owes`] a delete until then.
    pub unlink: Option<io::Error>,
}

/// The record not yet whole on disk.
#[derive(Clone, Copy)]
struct Pending {
    stream: Stream,
    len: usize,
    ends_mid: bool,
}

pub struct Writer {
    dir: OwnedFd,
    mark: String,
    size: u64,
    limit: u64,
    /// The segment being written, its length and its base time.
    seg: Option<File>,
    len: u64,
    base: u64,
    /// The next segment's number.
    next: u64,
    /// The last record's time, the text bytes written, and whether each stream is mid-line.
    time: u64,
    end: u64,
    mid: [bool; 2],
    /// The text offset of every segment still there, oldest first: numbers `next - starts.len()..next`.
    starts: Vec<u64>,
    /// A segment to make, or whose header is not whole, and how much of the header is written.
    head: Option<([u8; HEADER], usize)>,
    pending: Option<Pending>,
    /// The unwritten rest of the pending record; empty, and unallocated, unless the disk refused it.
    held: Vec<u8>,
    /// The last [`Writer::retire`] was refused, so what is kept is over the limit: when it is next asked on
    /// the clock, and how long that was after the one before.
    owed: Option<(Instant, Duration)>,
}

impl Writer {
    /// Make the log's directory in `spool`. `limit` is the bytes of text to keep.
    pub fn create(spool: BorrowedFd<'_>, mark: &str, limit: u64) -> io::Result<Self> {
        let size = fault::knob(At::LogSegment, Who::Mark(mark)).and_then(|v| v.parse().ok());
        Self::sized(spool, mark, limit, size.unwrap_or(SEGMENT))
    }

    /// [`Self::create`] with another segment size: for tests and measurement.
    pub fn sized(spool: BorrowedFd<'_>, mark: &str, limit: u64, size: u64) -> io::Result<Self> {
        if size == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let made = fault::io(At::LogCreate, Who::Mark(mark), || {
            rustix::fs::mkdirat(spool, DIR, Mode::RWXU)
        });
        // Refused when it is there: a second writer would write what no reader sees.
        made?;
        let dir = rustix::fs::openat(
            spool,
            DIR,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        Ok(Self {
            dir,
            mark: mark.to_owned(),
            size,
            limit,
            seg: None,
            len: 0,
            base: 0,
            next: 0,
            time: 0,
            end: 0,
            mid: [false; 2],
            starts: Vec::new(),
            head: None,
            pending: None,
            held: Vec::new(),
            owed: None,
        })
    }

    /// Bytes of text written whole.
    pub fn end(&self) -> u64 {
        self.end
    }

    /// Whether a record is not whole on disk yet: no other may be appended.
    pub fn blocked(&self) -> bool {
        self.pending.is_some()
    }

    /// The leave to append, which only a writer that is not [`Self::blocked`] gives. **Ask before reading a
    /// pipe**: what is read and then refused is lost.
    pub fn ready(&mut self) -> Option<Ready<'_>> {
        (!self.blocked()).then_some(Ready(self))
    }

    fn append(&mut self, stream: Stream, frame: &mut [u8], now: u64) -> io::Result<Appended> {
        let len = frame.len().saturating_sub(RECORD);
        if len == 0 || len > RECORD_MAX {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let time = now.max(self.time);
        if self.seg.is_none() || self.len >= self.size || time - self.base >= DELTA_END {
            self.seg = None;
            self.head = Some((format::header(self.next, self.end, time, self.mid), 0));
            self.base = time;
        }
        let number = match self.head {
            Some(_) => self.next,
            None => self.next - 1,
        };
        format::record(frame, number, self.end, self.base, time, stream);
        self.time = time;
        self.pending = Some(Pending {
            stream,
            len,
            ends_mid: frame.last() != Some(&b'\n'),
        });
        let mut done = 0;
        Ok(match self.write(frame, &mut done) {
            Ok(()) => self.whole(),
            Err(e) => {
                self.held = frame[done..].to_vec();
                Appended {
                    blocked: Some(e),
                    unlink: None,
                }
            }
        })
    }

    /// The write the disk refused, again. Nothing to do when not [`Self::blocked`].
    pub fn retry(&mut self) -> Appended {
        if !self.blocked() {
            return Appended::default();
        }
        let mut held = std::mem::take(&mut self.held);
        let mut done = 0;
        match self.write(&held, &mut done) {
            Ok(()) => self.whole(),
            Err(e) => {
                held.drain(..done);
                self.held = held;
                Appended {
                    blocked: Some(e),
                    unlink: None,
                }
            }
        }
    }

    /// At a job's end, stop trying: the bytes of text that were not written. The end the ledger saves is
    /// [`Self::end`] and these, what the program wrote, so that a reader tells a gap of this size. Nothing is
    /// written after: the writer is gone.
    pub fn give_up(self) -> u64 {
        self.pending.map_or(0, |p| p.len as u64)
    }

    /// A new limit, whether or not the job writes.
    pub fn set_limit(&mut self, limit: u64) -> io::Result<()> {
        fault::point_blocking(At::LogLimit, Who::Mark(&self.mark));
        self.limit = limit;
        self.retire()
    }

    /// Delete the oldest segments the limit does not need, oldest first, stopping at one that will not go.
    pub fn retire(&mut self) -> io::Result<()> {
        let done = self.delete();
        self.owed = match done {
            Ok(()) => None,
            // An append's refusal does not move the clock's next try.
            Err(_) => self.owed.or_else(|| Some((Instant::now() + AGAIN, AGAIN))),
        };
        done
    }

    /// When the keeper is to call [`Self::retire_due`], if a delete was refused and none has gone since: a
    /// job that writes nothing would otherwise stay over its limit for as long as it is quiet.
    pub fn owes(&self) -> Option<Instant> {
        self.owed.map(|(at, _)| at)
    }

    /// Ask the refused delete again if its time has come. Each refusal doubles the wait, to [`AGAIN_MAX`]: a
    /// disk that never deletes is asked seldom. One that goes ends the wait.
    pub fn retire_due(&mut self) {
        let Some((at, waited)) = self.owed else {
            return;
        };
        let now = Instant::now();
        // Said when it was first refused.
        if now >= at && self.retire().is_err() {
            let next = (waited * 2).min(AGAIN_MAX);
            self.owed = Some((now + next, next));
        }
    }

    fn delete(&mut self) -> io::Result<()> {
        if self.starts.is_empty() {
            return Ok(());
        }
        let gone = execd_log::retire(&self.starts, self.end, self.limit, self.cap());
        let first = self.next - self.starts.len() as u64;
        for i in 0..gone {
            let name = format::name(first + i as u64);
            let unlinked = fault::io(At::LogUnlink, Who::Mark(&self.mark), || {
                rustix::fs::unlinkat(&self.dir, name.as_str(), AtFlags::empty())
            });
            if let Err(e) = unlinked
                && e != Errno::NOENT
            {
                self.starts.drain(..i);
                return Err(e.into());
            }
        }
        self.starts.drain(..gone);
        Ok(())
    }

    fn cap(&self) -> usize {
        usize::try_from(self.limit.saturating_mul(2) / self.size)
            .unwrap_or(usize::MAX)
            .saturating_add(2)
    }

    /// The pending record is on disk: count it, and retire.
    fn whole(&mut self) -> Appended {
        if let Some(p) = self.pending.take() {
            self.end += p.len as u64;
            self.mid[p.stream as usize] = p.ends_mid;
        }
        self.held = Vec::new();
        let owed = self.owed.is_some();
        Appended {
            blocked: None,
            unlink: self.retire().err().filter(|_| !owed),
        }
    }

    /// Make the segment if one is due, then write what is left of `record` from `done` on.
    fn write(&mut self, record: &[u8], done: &mut usize) -> io::Result<()> {
        if let Some((head, mut at)) = self.head {
            if self.seg.is_none() {
                let name = format::name(self.next);
                let file = fault::io(At::LogCreate, Who::Mark(&self.mark), || {
                    rustix::fs::openat(
                        &self.dir,
                        name.as_str(),
                        OFlags::WRONLY
                            | OFlags::APPEND
                            | OFlags::CREATE
                            | OFlags::EXCL
                            | OFlags::NOFOLLOW
                            | OFlags::CLOEXEC,
                        Mode::RUSR | Mode::WUSR,
                    )
                })?;
                self.seg = Some(File::from(file));
                self.next += 1;
                self.starts.push(self.end);
                self.len = 0;
            }
            while at < HEADER {
                at += self.write_some(true, &head[at..])?;
                self.head = Some((head, at));
            }
            self.head = None;
        }
        while *done < record.len() {
            *done += self.write_some(false, &record[*done..])?;
        }
        Ok(())
    }

    /// One `write` to the open segment, of its header or a record, which may take less than all of `buf`.
    fn write_some(&mut self, header: bool, buf: &[u8]) -> io::Result<usize> {
        let Some(seg) = &self.seg else {
            return Err(io::Error::other("no segment is open"));
        };
        loop {
            let who = Who::Mark(&self.mark);
            let wrote = if header {
                fault::write(At::LogHeader, who, buf, |b| {
                    rustix::io::write(seg.as_fd(), b)
                })
            } else {
                fault::write(At::LogAppend, who, buf, |b| {
                    rustix::io::write(seg.as_fd(), b)
                })
            };
            match wrote {
                Ok(0) => return Err(Errno::NOSPC.into()),
                Ok(n) => {
                    self.len += n as u64;
                    return Ok(n);
                }
                Err(Errno::INTR) => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
}

/// A writer that is not blocked, for one append.
pub struct Ready<'a>(&'a mut Writer);

impl Ready<'_> {
    /// Append one read of a pipe: `frame[RECORD..]` are its bytes (1 to `RECORD_MAX`), `frame[..RECORD]` is
    /// room for the record's header, and `now` is unix microseconds. One write. An error is a wrong length.
    pub fn append(self, stream: Stream, frame: &mut [u8], now: u64) -> io::Result<Appended> {
        self.0.append(stream, frame, now)
    }
}

/// A read of fewer bytes than this is a small one.
const GATHER_BELOW: usize = 4 << 10;
/// A small read this soon after the last of the same pipe is one of a run.
const GATHER_WITHIN: Duration = Duration::from_micros(400);
/// How long the keeper then leaves that pipe.
const GATHER_FOR: Duration = Duration::from_micros(200);

/// One pipe's gathering: a program writing a little at a time is left to write more before it is read again.
/// What the keeper owes it: a stop or a job's end reads at once; the poll's timeout includes the wait; and a
/// waiting pipe is read before its sibling, or the order between stdout and stderr is lost.
#[derive(Clone, Copy, Default)]
pub struct Gather(Option<Instant>);

impl Gather {
    /// After a read of `n` bytes at `now`: how long to leave the pipe.
    pub fn read(&mut self, n: usize, now: Instant) -> Option<Duration> {
        let last = self.0.replace(now)?;
        (n < GATHER_BELOW && now.duration_since(last) < GATHER_WITHIN).then_some(GATHER_FOR)
    }
}
