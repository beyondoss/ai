//! The one log's reader: execd's. List once, open by name, judge checksums, and hand what was seen to
//! `execd_log::read` a slice at a time; what it answers is the output and its gaps. A failure to look is an
//! error, never an empty answer. A segment is read a buffer at a time: a reader holds one record's room and
//! one slice, never a segment.

use std::fs::File;
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use execd_log::{Block, LISTINGS, Listed, Look, Newest, Piece, Step};
use rustix::fs::{Dir, Mode, OFlags};
use rustix::io::Errno;

use super::format::{self, HEADER, Head, RECORD, RECORD_MAX, Stream};
use crate::fault::{self, At, Who};

/// Records handed to the kernel in one call.
const SLICE: usize = 256;
/// The bytes of a segment held at once: one record of the longest kind.
const BUF: usize = RECORD + RECORD_MAX;

/// One part of the output.
#[derive(Debug, PartialEq, Eq)]
pub enum Item<'a> {
    /// The bytes `[from, to)` are not there, or (only by [`Cursor::lines`]) are the rest of a line whose
    /// start is not.
    Gap { from: u64, to: u64 },
    /// Bytes of one record, from text offset `off`.
    Data {
        off: u64,
        stream: Stream,
        /// Unix microseconds the record was read from its pipe.
        time: u64,
        /// Whether the first of `bytes` starts a line of its stream.
        line_start: bool,
        bytes: &'a [u8],
    },
}

/// Where a read is, to go on from: all a client's cursor keeps of one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Place {
    /// The text offset.
    pub off: u64,
    /// Nothing has been read from here yet.
    fresh: bool,
    /// The last thing given was a gap: the header output resumes at has not been seen.
    gap: bool,
    /// For [`Cursor::lines`], each stream's `execd_log::fragment`: what the header where output resumed said,
    /// until the stream's next bytes, and whether those of a cut line are still being dropped.
    resumed: [Option<bool>; 2],
    skipping: [bool; 2],
    /// Where in which segment `off` was reached, so that the next read goes on there.
    at: Option<Hint>,
}

/// A record's place: its segment and byte in the file, and what reading from there needs of what is before.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Hint {
    pub(crate) number: u64,
    file: u64,
    pub(crate) off: u64,
    base: u64,
    mid: [bool; 2],
}

impl Place {
    /// The record this place was reached at, to begin a later read from.
    pub(crate) fn hint(&self) -> Option<Hint> {
        self.at
    }

    /// A read from `off` that begins at `hint`, a record at or before it, and not at its segment's start. A
    /// segment is never written over, so a hint holds for as long as its segment is there.
    pub(crate) fn seeded(off: u64, hint: Hint) -> Self {
        Self {
            at: Some(hint),
            ..Self::from(off)
        }
    }
}

/// A segment of a log, the newest or the one last read, held open: a read of what is in it opens and lists nothing, and takes only what
/// the page cache holds, so it may be made on the runtime.
#[derive(Clone)]
pub(crate) struct Held {
    path: Arc<PathBuf>,
    pub(crate) number: u64,
    file: Arc<File>,
}

impl From<u64> for Place {
    fn from(off: u64) -> Self {
        Self {
            off,
            fresh: true,
            ..Self::default()
        }
    }
}

#[derive(Clone, Copy)]
struct Rec {
    /// Where its bytes are in the buffer, and their text offset.
    at: usize,
    off: u64,
    time: u64,
    stream: Stream,
    mid_before: bool,
}

/// A reader's memory, kept from one read to the next: [`Self::held_bytes`] is all of it, whatever it reads.
#[derive(Default)]
pub struct Reader {
    /// A piece of the segment being read.
    buf: Vec<u8>,
    recs: Vec<Rec>,
    /// The one block the kernel is shown.
    blocks: Vec<Block>,
    pieces: Vec<Piece>,
}

/// The log's directory, and its path for a director to know it by.
struct LogDir {
    /// `None`: of a [`Held`] read, which opens nothing.
    fd: Option<OwnedFd>,
    path: Arc<PathBuf>,
    /// Read only what the page cache holds: an error of kind `WouldBlock` otherwise.
    nowait: bool,
}

/// One listing of a log: what one read request reads. It holds the newest segment open, so drop it before
/// waiting for a client.
pub struct Log<'r> {
    reader: &'r mut Reader,
    dir: Option<LogDir>,
    /// The first and last segment numbers. `None`: no segment, which says nothing about the output's end.
    range: Option<(u64, u64)>,
    /// The last one, opened before any other is read; `None` also when it was refused.
    newest: Option<(u64, Arc<File>)>,
    /// An ended job's last offset, from its ledger row.
    ended: Option<u64>,
    torn: bool,
}

/// The segment a cursor is in.
struct Segment {
    number: u64,
    /// `None`: the newest, which the [`Log`] holds.
    file: Option<Arc<File>>,
    base: u64,
    /// The text offset of the next record.
    off: u64,
    mid: [bool; 2],
    /// The unparsed bytes of the buffer, and where in the file it goes on.
    start: usize,
    filled: usize,
    read: u64,
    eof: bool,
}

impl Segment {
    /// Where its next record is.
    fn hint(&self) -> Hint {
        Hint {
            number: self.number,
            file: self.read - (self.filled - self.start) as u64,
            off: self.off,
            base: self.base,
            mid: self.mid,
        }
    }
}

/// A read from a [`Place`] on. It holds a segment open: drop it before waiting for a client.
pub struct Cursor<'a> {
    reader: &'a mut Reader,
    dir: Option<&'a LogDir>,
    newest: Option<&'a (u64, Arc<File>)>,
    /// Whether the rest of a line a gap cut is dropped.
    lines: bool,
    /// Segments still to open.
    next: u64,
    hi: u64,
    /// The end the ledger saved, still to be shown after `hi`.
    ended: Option<u64>,
    /// Where the kernel's answers end, which is past what was given while pieces are left.
    pos: u64,
    place: Place,
    seg: Option<Segment>,
    /// The next piece, and how much of it has been given.
    piece: usize,
    done: u64,
    /// Where the records of the pieces end, the place's once they are all given.
    after: Option<Hint>,
    failed: Option<io::Error>,
    /// The last segment opened that is not the newest.
    older: Option<Held>,
}

impl LogDir {
    fn on(fd: OwnedFd, path: &Path) -> Self {
        Self {
            fd: Some(fd),
            path: Arc::new(path.to_owned()),
            nowait: false,
        }
    }

    /// Open segment `number`; `None` when it is not there.
    fn open(&self, number: u64) -> io::Result<Option<File>> {
        let Some(dir) = &self.fd else {
            return Ok(None);
        };
        let name = format::name(number);
        let opened = fault::io(At::LogOpen, Who::Path(&self.path), || {
            rustix::fs::openat(
                dir,
                name.as_str(),
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            )
        });
        match opened {
            Ok(fd) => Ok(Some(File::from(fd))),
            Err(Errno::NOENT) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Fill `buf` from byte `from` of `file`; how much there was, less than `buf` only at its end.
    fn fill(&self, file: &File, buf: &mut [u8], from: u64) -> io::Result<usize> {
        let mut got = 0;
        while got < buf.len() {
            let read = if self.nowait {
                // Its own point: a director holds `log.read` where a read may block, and this one must not.
                fault::io(At::LogNowait, Who::Path(&self.path), || {
                    let mut into = [io::IoSliceMut::new(&mut buf[got..])];
                    rustix::io::preadv2(
                        file,
                        &mut into,
                        from + got as u64,
                        rustix::io::ReadWriteFlags::NOWAIT,
                    )
                    .map_err(io::Error::from)
                })
            } else {
                fault::io(At::LogRead, Who::Path(&self.path), || {
                    file.read_at(&mut buf[got..], from + got as u64)
                })
            };
            match read {
                Ok(0) => break,
                Ok(n) => got += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(got)
    }

    fn listable(&self) -> rustix::io::Result<&OwnedFd> {
        self.fd.as_ref().ok_or(Errno::BADF)
    }

    /// The header of segment `number`; `None` when the segment is not there or has none that checks.
    fn head(&self, number: u64) -> io::Result<Option<Head>> {
        let Some(file) = self.open(number)? else {
            return Ok(None);
        };
        let mut h = [0; HEADER];
        let got = self.fill(&file, &mut h, 0)?;
        Ok(format::judge_header(&h[..got], number))
    }

    /// The lowest and highest segment numbers listed, and those below them that open by name.
    fn range(&self) -> io::Result<Option<(u64, u64)>> {
        let mut range: Option<(u64, u64)> = None;
        let entries = fault::io(At::LogList, Who::Path(&self.path), || {
            Dir::read_from(self.listable()?)
        })?;
        for entry in entries {
            if let Some(n) = format::number(entry?.file_name().to_bytes()) {
                let (lo, hi) = range.unwrap_or((n, n));
                range = Some((lo.min(n), hi.max(n)));
            }
        }
        if let Some((lo, _)) = &mut range {
            while *lo > 0 && self.open(*lo - 1)?.is_some() {
                *lo -= 1;
            }
        }
        Ok(range)
    }

    /// Whether a segment numbered above `number` is listed.
    fn newer_than(&self, number: u64) -> io::Result<bool> {
        let entries = fault::io(At::LogList, Who::Path(&self.path), || {
            Dir::read_from(self.listable()?)
        })?;
        for entry in entries {
            if format::number(entry?.file_name().to_bytes()).is_some_and(|n| n > number) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// What segment `number` says to a search for the newest, and the file when it says something.
    fn look(&self, number: u64) -> (Newest, Option<File>) {
        let mut h = [0; HEADER];
        match self.open(number) {
            Ok(Some(file)) => match self.fill(&file, &mut h, 0) {
                Ok(got) if format::judge_header(&h[..got], number).is_none() => {
                    (Newest::Silent, None)
                }
                Ok(_) => (Newest::Says, Some(file)),
                Err(_) => (Newest::Failed, None),
            },
            Ok(None) => (Newest::Absent, None),
            // The cursor that reaches it says what comes before, then the error.
            Err(_) => (Newest::Failed, None),
        }
    }

    /// List, and open the newest segment listed before anything else is read. One that says nothing (no header
    /// yet, or one a power cut left) is stepped down from, past the numbers that are not there, to the newest with
    /// a header or the start of the log. The newest listed gone at its open, or a number below it that the writer
    /// deleted, is the writer outrunning the listing: the log is listed again. `None`: that happened too often.
    fn list(&self) -> io::Result<Option<Found>> {
        let mut listed = 0;
        loop {
            listed += 1;
            let Some((lo, top)) = self.range()? else {
                return Ok(Some(Found::default()));
            };
            let mut hi = top;
            loop {
                let (seen, file) = self.look(hi);
                let mut step = execd_log::newest_step(hi, lo, top, seen);
                if step == Step::AskTop {
                    step = execd_log::past_hole(hi, lo, self.look(top).0);
                }
                match step {
                    Step::Take => return Ok(Some(Found::of(lo, top, hi, file))),
                    Step::Below => hi -= 1,
                    // `past_hole` never asks again.
                    Step::ListAgain | Step::AskTop => break,
                    Step::Nothing => {
                        return Ok(Some(Found {
                            range: Some((lo, top)),
                            newest: None,
                            torn: true,
                        }));
                    }
                }
            }
            if !execd_log::list_again(listed, LISTINGS) {
                return Ok(None);
            }
        }
    }
}

/// What a listing found.
#[derive(Default)]
struct Found {
    range: Option<(u64, u64)>,
    newest: Option<(u64, Arc<File>)>,
    /// Segments listed above the newest with a header say nothing.
    torn: bool,
}

impl Found {
    fn of(lo: u64, top: u64, at: u64, file: Option<File>) -> Self {
        Self {
            range: Some((lo, top)),
            newest: file.map(|f| (at, Arc::new(f))),
            torn: at < top,
        }
    }
}

/// The kernel's answer to a listing that gave no segments to read, as an error that keeps the position.
fn refuse(listed: &Listed, why: io::Error) -> io::Result<Found> {
    match execd_log::read_log(listed, 0).refused {
        true => Err(why),
        false => Ok(Found::default()),
    }
}

fn outrun() -> io::Error {
    io::Error::other("the log is deleted as fast as it is listed")
}

/// The log's lowest segment and the text offset of its first byte, given the lowest it was last (`had`):
/// `None` while that one is still there, or while there is none. Segments go oldest first, so it only rises.
pub fn lowest(dir: &Path, had: Option<u64>) -> io::Result<Option<(u64, u64)>> {
    let opened = fault::io(At::LogList, Who::Path(dir), || {
        rustix::fs::open(
            dir,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
    });
    let at = match opened {
        Ok(fd) => LogDir::on(fd, dir),
        Err(Errno::NOENT) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if let Some(n) = had
        && at.open(n)?.is_some()
    {
        return Ok(None);
    }
    let Some((lo, hi)) = at.range()? else {
        return Ok(None);
    };
    for n in lo..=hi {
        if let Some(head) = at.head(n)? {
            return Ok(Some((n, head.off)));
        }
    }
    Ok(None)
}

impl Reader {
    pub fn new() -> Self {
        Self::default()
    }

    /// List the log in `dir`. `ended` reads the last offset an ended job's ledger row saved, `None` for a
    /// running one; it is asked **before** the listing, so it never speaks of segments the listing missed. No
    /// directory is no output; one that cannot be listed is an error.
    pub fn open<'r>(
        &'r mut self,
        dir: &Path,
        ended: impl FnOnce() -> io::Result<Option<u64>>,
    ) -> io::Result<Log<'r>> {
        let ended = ended()?;
        let opened = fault::io(At::LogList, Who::Path(dir), || {
            rustix::fs::open(
                dir,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
        });
        let dir = match opened {
            Ok(fd) => Some(LogDir::on(fd, dir)),
            Err(Errno::NOENT) => None,
            Err(e) => {
                refuse(&Listed::Failed, e.into())?;
                None
            }
        };
        let found = match &dir {
            Some(at) => match at.list() {
                Ok(Some(found)) => found,
                Ok(None) => refuse(&Listed::Outrun, outrun())?,
                Err(e) => refuse(&Listed::Failed, e)?,
            },
            None => Found::default(),
        };
        Ok(Log {
            reader: self,
            dir,
            range: found.range,
            newest: found.newest,
            ended,
            torn: found.torn,
        })
    }

    /// The log as a follower of a running job needs it: no listing while the segment `place` is in is still
    /// the newest, so that one new record costs one small read. Otherwise [`Self::open`].
    pub fn follow<'r>(&'r mut self, dir: &Path, place: Place) -> io::Result<Log<'r>> {
        if let Some(hint) = place.at {
            let opened = fault::io(At::LogList, Who::Path(dir), || {
                rustix::fs::open(
                    dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
            });
            if let Ok(fd) = opened {
                let at = LogDir::on(fd, dir);
                // Looked first: once a newer one is there this one is finished. Any newer one, so that a
                // next segment whose name is lost is listed again and told as a gap.
                if !at.newer_than(hint.number)?
                    && let Some(file) = at.open(hint.number)?
                {
                    return Ok(Log {
                        reader: self,
                        dir: Some(at),
                        range: Some((hint.number, hint.number)),
                        newest: Some((hint.number, Arc::new(file))),
                        ended: None,
                        torn: false,
                    });
                }
            }
        }
        self.open(dir, || Ok(None))
    }

    /// A read of the segment `held` alone: nothing is listed or opened, and nothing waits for the disk. For a
    /// read from a [`Place::seeded`] in it, whose answer stops where the segment does.
    pub(crate) fn held<'r>(&'r mut self, held: &Held) -> Log<'r> {
        Log {
            reader: self,
            dir: Some(LogDir {
                fd: None,
                path: held.path.clone(),
                nowait: true,
            }),
            range: Some((held.number, held.number)),
            newest: Some((held.number, held.file.clone())),
            ended: None,
            torn: false,
        }
    }

    /// Bytes this reader holds.
    pub fn held_bytes(&self) -> usize {
        self.buf.capacity()
            + self.recs.capacity() * size_of::<Rec>()
            + self.blocks.iter().map(|b| b.recs.capacity()).sum::<usize>() * size_of::<Look>()
            + self.pieces.capacity() * size_of::<Piece>()
    }
}

impl Log<'_> {
    /// Read from a text offset, or from where another read was.
    pub fn read(&mut self, from: impl Into<Place>) -> Cursor<'_> {
        let from = from.into();
        // Past 0 there was output: a log that shows none of it was deleted under the listing, or wholly.
        let mut failed = None;
        if self.range.is_none() && self.ended.is_none() && from.off > 0 {
            failed = self.look_again().err();
        }
        let (next, hi) = match self.range {
            // A place in the newest segment says where it is: no header is read to find it.
            Some((_, hi)) if from.at.is_some_and(|h| h.number == hi && h.off <= from.off) => {
                (hi, hi)
            }
            Some((lo, hi)) => (self.last_before(lo, hi, |h| h.off <= from.off), hi),
            None => (1, 0),
        };
        let mut cursor = self.cursor(next, hi, from);
        cursor.failed = failed;
        cursor
    }

    /// The newest segment this listing opened, to hold on to.
    pub(crate) fn newest_held(&self) -> Option<Held> {
        let (number, file) = self.newest.as_ref()?;
        Some(Held {
            path: self.dir.as_ref()?.path.clone(),
            number: *number,
            file: file.clone(),
        })
    }

    fn look_again(&mut self) -> io::Result<()> {
        let mut listed = 1;
        while execd_log::list_again(listed, LISTINGS) {
            listed += 1;
            let found = match &self.dir {
                Some(dir) => dir.list()?,
                None => None,
            };
            if let Some(found) = found.filter(|f| f.range.is_some()) {
                (self.range, self.newest, self.torn) = (found.range, found.newest, found.torn);
                return Ok(());
            }
        }
        refuse(&Listed::Outrun, outrun()).map(drop)
    }

    fn cursor(&mut self, next: u64, hi: u64, place: Place) -> Cursor<'_> {
        if self.reader.blocks.is_empty() {
            self.reader.buf = vec![0; BUF];
            self.reader.recs.reserve_exact(SLICE);
            self.reader.blocks.push(Block {
                head: Look::Nothing,
                recs: Vec::with_capacity(SLICE + 1),
            });
        }
        self.reader.pieces.clear();
        Cursor {
            reader: self.reader,
            dir: self.dir.as_ref(),
            newest: self.newest.as_ref(),
            lines: false,
            next,
            hi,
            ended: self.ended,
            pos: place.off,
            place,
            seg: None,
            piece: 0,
            done: 0,
            after: None,
            failed: None,
            older: None,
        }
    }

    /// The highest segment in `lo..=hi` whose header `holds` (true of a prefix of the log), or `lo`: where
    /// to start reading. By their headers, so that what is before it is not read. One that cannot be looked
    /// at only starts the read lower: the cursor that reaches it says the error.
    fn last_before(&self, lo: u64, hi: u64, holds: impl Fn(&Head) -> bool) -> u64 {
        let Some(dir) = &self.dir else { return lo };
        if lo == hi {
            return lo;
        }
        let (mut a, mut b, mut found) = (lo, hi, lo);
        while a <= b {
            let mid = a + (b - a) / 2;
            // The nearest segment at or below `mid` that says where it is.
            let mut at = mid;
            let head = loop {
                match dir.head(at).ok().flatten() {
                    Some(h) => break Some(h),
                    None if at > a => at -= 1,
                    None => break None,
                }
            };
            match head {
                Some(h) if !holds(&h) => match at.checked_sub(1) {
                    Some(below) => b = below,
                    None => break,
                },
                head => {
                    if head.is_some() {
                        found = at;
                    }
                    match mid.checked_add(1) {
                        Some(above) => a = above,
                        None => break,
                    }
                }
            }
        }
        found
    }

    /// Whether the newest segments listed say nothing: one being made, or, of a log nothing writes any more,
    /// output that was lost.
    pub fn torn(&self) -> bool {
        self.torn
    }

    /// Where a follower that has read nothing yet begins: the newest segment's first byte, so that what is
    /// before it is not read. The start, where there is no segment.
    pub fn newest(&self) -> io::Result<Place> {
        let (Some((lo, mut at)), Some(dir)) = (self.range, &self.dir) else {
            return Ok(Place::from(0));
        };
        loop {
            if let Some(head) = dir.head(at)? {
                return Ok(Place::from(head.off));
            }
            if at == lo {
                return Ok(Place::from(0));
            }
            at -= 1;
        }
    }

    /// For each stream, whether its first byte at or after `off` starts a line: what the header of the segment
    /// `off` is in says, and the records of it before `off`. `None`: the byte at `off` is gone, and nothing
    /// left says.
    pub fn line_starts(&mut self, off: u64) -> io::Result<Option<[bool; 2]>> {
        self.line_starts_near(off, None)
    }

    /// [`Self::line_starts`], walking from `near`, a record at or before `off`, where its segment is there.
    pub(crate) fn line_starts_near(
        &mut self,
        off: u64,
        near: Option<Hint>,
    ) -> io::Result<Option<[bool; 2]>> {
        let Some((lo, hi)) = self.range else {
            return Ok(Some([true; 2]));
        };
        if let Some(h) = near.filter(|h| h.off <= off && (lo..=hi).contains(&h.number))
            && self.there(h.number)?
        {
            let walked = self.walk_line_starts(h.number, hi, h.mid, Place::seeded(h.off, h), off);
            return walked.map(|(starts, _)| starts);
        }
        let number = self.last_before(lo, hi, |h| h.off <= off);
        let head = self.dir.as_ref().map(|d| d.head(number)).transpose()?;
        match head.flatten() {
            // Retention took the segment `off` was in: the oldest left speaks of a later byte.
            Some(head) if head.off > off => Ok(None),
            Some(head) => {
                let walked = self.walk_line_starts(number, hi, head.mid, head.off.into(), off);
                walked.map(|(starts, _)| starts)
            }
            // Deleted since the listing, or one that says nothing: no line is known to start here.
            None => Ok(self.there(number)?.then_some([false; 2])),
        }
    }

    /// [`Self::line_starts_near`] on a segment held alone ([`Reader::held`]): `None` when `off` is past what
    /// that segment holds, which says nothing of the segments after it.
    pub(crate) fn line_starts_held(
        &mut self,
        off: u64,
        near: Hint,
    ) -> io::Result<Option<[bool; 2]>> {
        let from = Place::seeded(near.off, near);
        let (starts, reached) =
            self.walk_line_starts(near.number, near.number, near.mid, from, off)?;
        Ok(starts.filter(|_| reached >= off))
    }

    /// Whether segment `number` can still be read: held, or not deleted.
    fn there(&self, number: u64) -> io::Result<bool> {
        if self.newest.as_ref().is_some_and(|n| n.0 == number) {
            return Ok(true);
        }
        let open = self.dir.as_ref().map(|d| d.open(number)).transpose()?;
        Ok(open.flatten().is_some())
    }

    fn walk_line_starts(
        &mut self,
        number: u64,
        hi: u64,
        mut mid: [bool; 2],
        from: Place,
        off: u64,
    ) -> io::Result<(Option<[bool; 2]>, u64)> {
        let mut reached = from.off;
        let mut read = self.cursor(number, hi, from);
        while let Some(item) = read.next()? {
            let Item::Data {
                off: at,
                stream,
                bytes,
                ..
            } = item
            else {
                break;
            };
            let before = usize::try_from(off.saturating_sub(at)).unwrap_or(usize::MAX);
            let before = &bytes[..bytes.len().min(before)];
            let Some(last) = before.last() else {
                break;
            };
            mid[stream as usize] = *last != b'\n';
            reached = at + before.len() as u64;
        }
        // Short of `off` for a segment retention took under the walk, unless the output just ends there.
        if reached < off && !self.there(number)? {
            return Ok((None, reached));
        }
        Ok((Some(mid.map(|m| !m)), reached))
    }

    /// The offset of the first byte a read from 0 gives; `None` when it gives none.
    pub fn base(&mut self) -> io::Result<Option<u64>> {
        let mut read = self.read(0);
        while let Some(item) = read.next()? {
            if let Item::Data { off, .. } = item {
                return Ok(Some(off));
            }
        }
        Ok(None)
    }

    /// Where the output ends; `None` when nothing says.
    pub fn end(&mut self) -> io::Result<Option<u64>> {
        // An ended job's saved end decides. Otherwise the newest segment whose header holds, and its records.
        if let Some(end) = self.ended {
            return Ok(Some(end));
        }
        let (Some((lo, mut at)), Some(dir)) = (self.range, &self.dir) else {
            return Ok(None);
        };
        loop {
            if let Some(head) = dir.head(at)? {
                let mut read = self.cursor(at, at, head.off.into());
                while read.next()?.is_some() {}
                return Ok(Some(read.place.off));
            }
            if at == lo {
                return Ok(None);
            }
            at -= 1;
        }
    }

    /// The time of the record that holds the byte at `off`; `None` when it is not there.
    pub fn time_at(&mut self, off: u64) -> io::Result<Option<u64>> {
        Ok(match self.read(off).next()? {
            Some(Item::Data { time, .. }) => Some(time),
            _ => None,
        })
    }

    /// The offset of the first line of `stream` kept at or after `from`.
    pub fn line_start(&mut self, stream: Stream, from: u64) -> io::Result<Option<u64>> {
        let mut read = self.read(from);
        while let Some(item) = read.next()? {
            if let Item::Data {
                off,
                stream: of,
                line_start,
                bytes,
                ..
            } = item
                && of == stream
            {
                if line_start {
                    return Ok(Some(off));
                }
                // A newline at the end leaves the start to the stream's next record.
                if let Some(i) = memchr::memchr(b'\n', bytes)
                    && i + 1 < bytes.len()
                {
                    return Ok(Some(off + i as u64 + 1));
                }
            }
        }
        Ok(None)
    }

    /// The offset of the first byte kept whose record is at or after `time`; `None` when there is none yet.
    pub fn first_at(&mut self, time: u64) -> io::Result<Option<u64>> {
        let Some((lo, hi)) = self.range else {
            return Ok(None);
        };
        // Times never go back: every record before a segment whose base is under `time` is under it too.
        let start = self.last_before(lo, hi, |h| h.base < time);
        // What is before `start` is no gap of this read: begin where its header says.
        let head = self.dir.as_ref().and_then(|d| d.head(start).ok().flatten());
        let mut read = self.cursor(start, hi, head.map_or(0, |h| h.off).into());
        while let Some(item) = read.next()? {
            if let Item::Data { off, time: at, .. } = item
                && at >= time
            {
                return Ok(Some(off));
            }
        }
        Ok(None)
    }

    /// The stderr ranges of `[from, to)`, at most `max`, and how far they are complete to.
    pub fn stderr_ranges(
        &mut self,
        from: u64,
        to: u64,
        max: usize,
    ) -> io::Result<(Vec<(u64, u64)>, u64)> {
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        let mut read = self.read(from);
        let mut seen = from;
        while seen < to {
            let (start, end, err) = match read.next()? {
                Some(Item::Gap { from, to }) => (from, to, false),
                Some(Item::Data {
                    off, stream, bytes, ..
                }) => (off, off + bytes.len() as u64, stream == Stream::Stderr),
                None => break,
            };
            let end = end.min(to);
            if err && start < end {
                let full = ranges.len() == max;
                match ranges.last_mut() {
                    Some(last) if last.1 == start => last.1 = end,
                    _ if full => return Ok((ranges, start)),
                    _ => ranges.push((start, end)),
                }
            }
            seen = end.max(seen);
        }
        Ok((ranges, seen))
    }
}

impl Cursor<'_> {
    /// The last segment this read opened that is not the newest ([`Log::newest_held`]), to hold on to.
    pub(crate) fn older_held(&mut self) -> Option<Held> {
        self.older.take()
    }

    /// Read by lines: after a gap, drop each stream's rest of the line the gap cut.
    pub fn lines(mut self) -> Self {
        self.lines = true;
        self
    }

    /// Where the next read goes on from: after the last item given.
    pub fn place(&self) -> Place {
        self.place
    }

    /// The next part, or `None` at the end for now. An error stops the read at [`Self::place`].
    #[allow(clippy::should_implement_trait, reason = "it lends its buffer")]
    pub fn next(&mut self) -> io::Result<Option<Item<'_>>> {
        loop {
            if self.piece < self.reader.pieces.len() {
                return Ok(Some(self.give()));
            }
            if let Some(after) = self.after.take() {
                self.place.at = Some(after);
            }
            if let Some(e) = self.failed.take() {
                (self.next, self.hi, self.seg, self.ended) = (1, 0, None, None);
                return Err(e);
            }
            if self.seg.is_some() {
                self.slice(false);
            } else if self.next <= self.hi {
                let number = self.next;
                match number.checked_add(1) {
                    Some(after) => self.next = after,
                    None => (self.next, self.hi) = (1, 0),
                }
                self.open(number);
            } else if let Some(end) = self.ended.take() {
                self.show(Look::Gone(end), None);
            } else {
                return Ok(None);
            }
        }
    }

    /// Whether going on would read the segment again: all that the buffer holds has been given. The place is then
    /// the record to read next, so that a read from it takes nothing twice.
    pub(crate) fn drained(&mut self) -> bool {
        if self.piece < self.reader.pieces.len() {
            return false;
        }
        if let Some(seg) = &self.seg {
            let have = &self.reader.buf[seg.start..seg.filled];
            if !seg.eof && format::record_size(have).is_some_and(|n| have.len() >= n) {
                return false;
            }
        }
        if let Some(after) = self.after.take() {
            self.place.at = Some(after);
        }
        true
    }

    /// The next of the kernel's pieces, less the rest of a line a gap cut.
    fn give(&mut self) -> Item<'_> {
        let (rec, off, len) = match self.reader.pieces[self.piece] {
            Piece::Gap { from, to } => {
                self.piece += 1;
                (self.place.off, self.place.gap) = (to, true);
                return Item::Gap { from, to };
            }
            Piece::Data { rec, off, len, .. } => (rec, off, len),
        };
        let r = self.reader.recs[rec];
        let (off, len) = (off + self.done, len - self.done);
        let at = r.at + (off - r.off) as usize;
        let bytes = &self.reader.buf[at..at + len as usize];
        self.place.gap = false;
        let stream = r.stream as usize;
        let resumed = self.place.resumed[stream].take();
        if self.lines {
            let skipping = self.place.skipping[stream];
            let (cut, still) = execd_log::fragment(resumed, skipping, bytes);
            self.place.skipping[stream] = still;
            if cut > 0 {
                let cut = cut as u64;
                if cut == len {
                    (self.piece, self.done) = (self.piece + 1, 0);
                } else {
                    self.done += cut;
                }
                self.place.off = off + cut;
                return Item::Gap {
                    from: off,
                    to: off + cut,
                };
            }
        }
        (self.piece, self.done) = (self.piece + 1, 0);
        self.place.off = off + len;
        Item::Data {
            off,
            stream: r.stream,
            time: r.time,
            line_start: match at == r.at {
                true => !r.mid_before,
                false => self.reader.buf[at - 1] == b'\n',
            },
            bytes,
        }
    }

    /// Fill the buffer behind what is left of it.
    fn refill(&mut self, seg: &mut Segment) -> io::Result<()> {
        let Some(dir) = self.dir else { return Ok(()) };
        let Some(file) = seg.file.as_ref().or(self.newest.map(|(_, f)| f)) else {
            return Ok(());
        };
        let buf = &mut self.reader.buf;
        buf.copy_within(seg.start..seg.filled, 0);
        seg.filled -= seg.start;
        seg.start = 0;
        let got = dir.fill(file, &mut buf[seg.filled..], seg.read)?;
        seg.eof = got < buf.len() - seg.filled;
        seg.filled += got;
        seg.read += got as u64;
        Ok(())
    }

    /// Open segment `number` and judge its header.
    fn open(&mut self, number: u64) {
        let Some(dir) = self.dir else { return };
        let held = self.newest.is_some_and(|&(n, _)| n == number);
        let file = match held {
            true => None,
            false => match dir.open(number) {
                Ok(Some(file)) => Some(Arc::new(file)),
                Ok(None) => return self.show(Look::Nothing, None),
                Err(e) => return self.fail(e),
            },
        };
        if let Some(file) = &file {
            self.older = Some(Held {
                path: dir.path.clone(),
                number,
                file: file.clone(),
            });
        }
        let mut seg = Segment {
            number,
            file,
            base: 0,
            off: 0,
            mid: [false; 2],
            start: 0,
            filled: 0,
            read: 0,
            eof: false,
        };
        // A read that was here goes on from there. A segment is never written over.
        if let Some(h) = self.place.at
            && h.number == number
            && h.off <= self.pos
        {
            (seg.base, seg.off, seg.mid, seg.read) = (h.base, h.off, h.mid, h.file);
            if let Err(e) = self.refill(&mut seg) {
                return self.fail(e);
            }
            self.seg = Some(seg);
            return self.slice(false);
        }
        if let Err(e) = self.refill(&mut seg) {
            return self.fail(e);
        }
        match format::judge_header(&self.reader.buf[..seg.filled], number) {
            Some(head) => {
                (seg.base, seg.off, seg.mid) = (head.base, head.off, head.mid);
                seg.start = HEADER;
                self.seg = Some(seg);
                self.slice(true);
            }
            None => self.show(Look::Nothing, None),
        }
    }

    fn fail(&mut self, e: io::Error) {
        self.failed = Some(e);
        self.show(Look::Failed, None);
    }

    /// The next records of the segment, and what the kernel takes of them. `first`: its header is new.
    fn slice(&mut self, first: bool) {
        let Some(mut seg) = self.seg.take() else {
            return;
        };
        let (head, mid) = (seg.off, seg.mid);
        // Until these records are given, a place is where they start.
        self.place.at = Some(seg.hint());
        self.reader.recs.clear();
        self.reader.blocks[0].recs.clear();
        let mut more = true;
        while self.reader.recs.len() < SLICE {
            let have = &self.reader.buf[seg.start..seg.filled];
            if format::record_size(have).is_none_or(|n| have.len() < n) {
                // The kernel's pieces point into the buffer: it is filled again only once they are given.
                if !self.reader.recs.is_empty() {
                    break;
                }
                if !seg.eof {
                    match self.refill(&mut seg) {
                        Ok(()) => continue,
                        Err(e) => {
                            self.failed = Some(e);
                            self.reader.blocks[0].recs.push(Look::Failed);
                        }
                    }
                } else if !have.is_empty() {
                    self.reader.blocks[0].recs.push(Look::Nothing);
                }
                more = false;
                break;
            }
            let found = format::judge_record(have, seg.number, seg.off, seg.base)
                .and_then(|r| Some((r, seg.off.checked_add(r.len as u64)?)));
            let Some((r, after)) = found else {
                self.reader.blocks[0].recs.push(Look::Nothing);
                more = false;
                break;
            };
            let at = seg.start + RECORD;
            self.reader.recs.push(Rec {
                at,
                off: seg.off,
                time: r.time,
                stream: r.stream,
                mid_before: seg.mid[r.stream as usize],
            });
            self.reader.blocks[0].recs.push(Look::Seen(r.len as u64));
            seg.start = at + r.len;
            seg.off = after;
            seg.mid[r.stream as usize] = self.reader.buf[seg.start - 1] != b'\n';
        }
        self.after = Some(seg.hint());
        if more && let Look::Seen(next) = execd_log::next_head(head, &self.reader.blocks[0].recs) {
            seg.off = next;
            self.seg = Some(seg);
        }
        self.show(Look::Seen(head), first.then_some(mid));
    }

    /// Hand the kernel the one block, its header as `head`, from where its last answer ended. `resumes`: the
    /// header's mid-line flags, the first time a segment with one is shown.
    fn show(&mut self, head: Look, resumes: Option<[bool; 2]>) {
        let block = &mut self.reader.blocks[0];
        block.head = head;
        if !matches!(head, Look::Seen(_)) {
            block.recs.clear();
        }
        let answer = execd_log::read(&self.reader.blocks, self.pos);
        self.pos = answer.end;
        self.reader.pieces = answer.pieces;
        (self.piece, self.done) = (0, 0);
        if !answer.refused {
            self.failed = None;
        }
        // A header at or past where the read is speaks of what comes next: after a gap, and to a read with
        // nothing behind it, whether each stream resumes mid-line.
        let Look::Seen(at) = head else { return };
        let Some(mid) = resumes else { return };
        let place = &mut self.place;
        let after = place.gap
            || self
                .reader
                .pieces
                .iter()
                .any(|p| matches!(p, Piece::Gap { .. }));
        if at >= place.off && (after || place.fresh) {
            place.resumed = mid.map(Some);
            place.skipping = [false; 2];
        }
        place.fresh = false;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::os::fd::AsFd as _;

    use super::*;
    use crate::log::format::{RECORD, Stream};
    use crate::log::write::Writer;

    /// A segment held may not be the last one: of a byte past its end it says nothing.
    #[test]
    fn a_held_segment_answers_for_no_byte_past_it() {
        let spool = tempfile::tempdir().unwrap();
        let dir = File::open(spool.path()).unwrap();
        // Every record in a segment of its own.
        let mut writer = Writer::sized(dir.as_fd(), "job", 1 << 20, 1).unwrap();
        for data in [&b"ab\n"[..], b"cd", b"ef"] {
            let mut frame = vec![0; RECORD];
            frame.extend_from_slice(data);
            let ready = writer.ready().unwrap();
            ready.append(Stream::Stdout, &mut frame, 1).unwrap();
        }
        let mut reader = Reader::new();
        let log_dir = spool.path().join("log");
        let mut log = reader.open(&log_dir, || Ok(None)).unwrap();
        let mut cursor = log.read(0);
        cursor.next().unwrap().unwrap();
        let near = cursor.place().hint().unwrap();
        let held = cursor.older_held().unwrap();
        let mut other = Reader::new();
        let mut first = other.held(&held);
        assert_eq!(
            first.line_starts_held(2, near).unwrap(),
            Some([false, true])
        );
        assert_eq!(first.line_starts_held(3, near).unwrap(), Some([true, true]));
        // Byte 5 is in the next segment, after `cd`: the first cannot say.
        assert_eq!(first.line_starts_held(5, near).unwrap(), None);
    }
}
