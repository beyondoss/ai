//! The one log's reader: execd's. List once, open by name, judge checksums, and hand what was seen to
//! `execd_log::read` a slice at a time; what it answers is the output and its gaps. A failure to look is an
//! error, never an empty answer. No file is held between two calls.

use std::fs::File;
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};

use execd_log::{Block, Listed, Look, Piece};
use rustix::fs::{Dir, Mode, OFlags};
use rustix::io::Errno;

use super::format::{self, HEADER, Head, RECORD, RECORD_MAX, SEGMENT_MAX, Stream};
use crate::fault::{self, At, Who};

/// Records handed to the kernel in one call.
const SLICE: usize = 1024;
/// The longest segment a writer makes.
const FILE_MAX: u64 = SEGMENT_MAX + (RECORD + RECORD_MAX) as u64;

/// One part of the output.
#[derive(Debug, PartialEq, Eq)]
pub enum Item<'a> {
    /// The bytes `[from, to)` are not there.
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

#[derive(Clone, Copy)]
struct Rec {
    /// Where its bytes are in the buffer, and their text offset.
    at: usize,
    off: u64,
    time: u64,
    stream: Stream,
    mid_before: bool,
}

/// A reader's memory, kept from one read to the next.
#[derive(Default)]
pub struct Reader {
    /// The segment being read.
    buf: Vec<u8>,
    recs: Vec<Rec>,
    /// The one block the kernel is shown.
    blocks: Vec<Block>,
    pieces: Vec<Piece>,
}

/// The log's directory, and its path for a director to know it by.
struct LogDir {
    fd: OwnedFd,
    path: PathBuf,
}

/// One listing of a log: what one read request reads.
pub struct Log<'r> {
    reader: &'r mut Reader,
    dir: Option<LogDir>,
    /// The first and last segment numbers. `None`: no segment, which says nothing about the output's end.
    range: Option<(u64, u64)>,
}

/// A read from an offset on.
pub struct Cursor<'a> {
    reader: &'a mut Reader,
    dir: Option<&'a LogDir>,
    /// Segments still to open.
    next: u64,
    hi: u64,
    pos: u64,
    /// The segment in the buffer while records of it are left: its number, its base time, where in the
    /// buffer the next record is, its text offset, and whether each stream is mid-line there.
    seg: Option<(u64, u64, usize, u64, [bool; 2])>,
    piece: usize,
    failed: Option<io::Error>,
}

impl LogDir {
    /// Open segment `number`; `None` when it is not there.
    fn open(&self, number: u64) -> io::Result<Option<File>> {
        let name = format::name(number);
        let opened = fault::io(At::LogOpen, Who::Path(&self.path), || {
            rustix::fs::openat(
                &self.fd,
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

    /// Fill `buf` from the start of `file`; how much there was.
    fn fill(&self, file: &File, buf: &mut [u8]) -> io::Result<usize> {
        let mut got = 0;
        while got < buf.len() {
            match fault::io(At::LogRead, Who::Path(&self.path), || {
                file.read_at(&mut buf[got..], got as u64)
            }) {
                Ok(0) => break,
                Ok(n) => got += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(got)
    }

    /// The header of segment `number`; `None` when the segment is not there or has none that checks.
    fn head(&self, number: u64) -> io::Result<Option<Head>> {
        let Some(file) = self.open(number)? else {
            return Ok(None);
        };
        let mut h = [0; HEADER];
        let got = self.fill(&file, &mut h)?;
        Ok(format::judge_header(&h[..got], number))
    }

    /// Read segment `number` whole into `buf`, which is left empty when it is not there.
    fn load(&self, number: u64, buf: &mut Vec<u8>) -> io::Result<()> {
        buf.clear();
        let Some(file) = self.open(number)? else {
            return Ok(());
        };
        let len = file.metadata()?.len();
        if len > FILE_MAX {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "a log segment is longer than any the writer makes",
            ));
        }
        buf.resize(len as usize, 0);
        let got = self.fill(&file, buf)?;
        buf.truncate(got);
        Ok(())
    }

    /// The lowest and highest segment numbers listed, and those below them that open by name.
    fn range(&self) -> io::Result<Option<(u64, u64)>> {
        let mut range: Option<(u64, u64)> = None;
        let entries = fault::io(At::LogList, Who::Path(&self.path), || {
            Dir::read_from(&self.fd)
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
}

impl Reader {
    pub fn new() -> Self {
        Self::default()
    }

    /// List the log in `dir`, once. No directory is no output; one that cannot be listed is an error.
    pub fn open<'r>(&'r mut self, dir: &Path) -> io::Result<Log<'r>> {
        let listed = fault::io(At::LogList, Who::Path(dir), || {
            rustix::fs::open(
                dir,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
        });
        let listed = match listed {
            Ok(fd) => {
                let at = LogDir {
                    fd,
                    path: dir.to_owned(),
                };
                at.range().map(|range| (Some(at), range))
            }
            Err(Errno::NOENT) => Ok((None, None)),
            Err(e) => Err(e.into()),
        };
        let (dir, range) = match listed {
            Ok(found) => found,
            Err(e) => {
                if execd_log::read_log(&Listed::Failed, 0).refused {
                    return Err(e);
                }
                (None, None)
            }
        };
        Ok(Log {
            reader: self,
            dir,
            range,
        })
    }

    /// Bytes this reader holds between reads.
    pub fn held_bytes(&self) -> usize {
        self.buf.capacity()
            + self.recs.capacity() * size_of::<Rec>()
            + self.blocks.iter().map(|b| b.recs.capacity()).sum::<usize>() * size_of::<Look>()
            + self.pieces.capacity() * size_of::<Piece>()
    }
}

impl Log<'_> {
    /// Read from text offset `from`.
    pub fn read(&mut self, from: u64) -> io::Result<Cursor<'_>> {
        let (next, hi) = match self.range {
            Some((lo, hi)) => (self.last_before(lo, hi, |h| h.off <= from), hi),
            None => (1, 0),
        };
        Ok(self.cursor(next, hi, from))
    }

    fn cursor(&mut self, next: u64, hi: u64, from: u64) -> Cursor<'_> {
        self.reader.pieces.clear();
        Cursor {
            reader: self.reader,
            dir: self.dir.as_ref(),
            next,
            hi,
            pos: from,
            seg: None,
            piece: 0,
            failed: None,
        }
    }

    /// The highest segment in `lo..=hi` whose header `holds` (true of a prefix of the log), or `lo`: where
    /// to start reading. By their headers, so that what is before it is not read. One that cannot be looked
    /// at only starts the read lower: the cursor that reaches it says the error.
    fn last_before(&self, lo: u64, hi: u64, holds: impl Fn(&Head) -> bool) -> u64 {
        let Some(dir) = &self.dir else { return lo };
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

    /// The offset of the first byte a read from 0 gives; `None` when it gives none.
    pub fn base(&mut self) -> io::Result<Option<u64>> {
        let mut read = self.read(0)?;
        while let Some(item) = read.next()? {
            if let Item::Data { off, .. } = item {
                return Ok(Some(off));
            }
        }
        Ok(None)
    }

    /// Where the output ends; `None` when nothing says.
    pub fn end(&mut self) -> io::Result<Option<u64>> {
        let (Some((lo, mut at)), Some(dir)) = (self.range, &self.dir) else {
            return Ok(None);
        };
        loop {
            if let Some(head) = dir.head(at)? {
                let mut read = self.cursor(at, at, head.off);
                while read.next()?.is_some() {}
                return Ok(Some(read.pos));
            }
            if at == lo {
                return Ok(None);
            }
            at -= 1;
        }
    }

    /// The time of the record that holds the byte at `off`; `None` when it is not there.
    pub fn time_at(&mut self, off: u64) -> io::Result<Option<u64>> {
        Ok(match self.read(off)?.next()? {
            Some(Item::Data { time, .. }) => Some(time),
            _ => None,
        })
    }

    /// The offset of the first line of `stream` kept at or after `from`.
    pub fn line_start(&mut self, stream: Stream, from: u64) -> io::Result<Option<u64>> {
        let mut read = self.read(from)?;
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
        let mut read = self.cursor(start, hi, head.map_or(0, |h| h.off));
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
        let mut read = self.read(from)?;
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
    /// Where the next read goes on from.
    pub fn pos(&self) -> u64 {
        self.pos
    }

    /// The next part, or `None` at the end for now. An error stops the read at [`Self::pos`].
    #[allow(clippy::should_implement_trait, reason = "it lends its buffer")]
    pub fn next(&mut self) -> io::Result<Option<Item<'_>>> {
        loop {
            if let Some(&piece) = self.reader.pieces.get(self.piece) {
                self.piece += 1;
                return Ok(Some(match piece {
                    Piece::Gap { from, to } => Item::Gap { from, to },
                    Piece::Data { rec, off, len, .. } => {
                        let r = self.reader.recs[rec];
                        let skip = (off - r.off) as usize;
                        let at = r.at + skip;
                        Item::Data {
                            off,
                            stream: r.stream,
                            time: r.time,
                            line_start: match skip {
                                0 => !r.mid_before,
                                _ => self.reader.buf[at - 1] == b'\n',
                            },
                            bytes: &self.reader.buf[at..at + len as usize],
                        }
                    }
                }));
            }
            if let Some(e) = self.failed.take() {
                (self.next, self.hi) = (1, 0);
                return Err(e);
            }
            if self.seg.is_some() {
                self.slice();
            } else if self.next <= self.hi {
                let number = self.next;
                match number.checked_add(1) {
                    Some(after) => self.next = after,
                    None => (self.next, self.hi) = (1, 0),
                }
                self.open(number);
            } else {
                return Ok(None);
            }
        }
    }

    /// Read segment `number` and judge its header.
    fn open(&mut self, number: u64) {
        let Some(dir) = self.dir else { return };
        let look = match dir.load(number, &mut self.reader.buf) {
            Ok(()) => match format::judge_header(&self.reader.buf, number) {
                Some(head) => {
                    self.seg = Some((number, head.base, HEADER, head.off, head.mid));
                    return self.slice();
                }
                None => Look::Nothing,
            },
            Err(e) => {
                self.failed = Some(e);
                Look::Failed
            }
        };
        self.show(look);
    }

    /// The next records of the segment in the buffer, and what the kernel takes of them.
    fn slice(&mut self) {
        let Some((number, base, mut at, mut off, mut mid)) = self.seg.take() else {
            return;
        };
        let head = off;
        let Reader {
            buf, recs, blocks, ..
        } = &mut *self.reader;
        if blocks.is_empty() {
            blocks.push(Block {
                head: Look::Nothing,
                recs: Vec::with_capacity(SLICE + 1),
            });
            recs.reserve_exact(SLICE);
        }
        let looks = &mut blocks[0].recs;
        looks.clear();
        recs.clear();
        let mut more = true;
        while more && recs.len() < SLICE && at < buf.len() {
            let found = format::judge_record(&buf[at..], number, off, base)
                .and_then(|r| Some((r, off.checked_add(r.len as u64)?)));
            let Some((r, after)) = found else {
                looks.push(Look::Nothing);
                more = false;
                continue;
            };
            let from = at + RECORD;
            recs.push(Rec {
                at: from,
                off,
                time: r.time,
                stream: r.stream,
                mid_before: mid[r.stream as usize],
            });
            looks.push(Look::Seen(r.len as u64));
            at = from + r.len;
            off = after;
            mid[r.stream as usize] = buf[at - 1] != b'\n';
        }
        if more && at < buf.len() {
            self.seg = Some((number, base, at, off, mid));
        }
        self.show(Look::Seen(head));
    }

    /// Hand the kernel the one block, its header as `head`, from where the answer now ends.
    fn show(&mut self, head: Look) {
        let blocks = &mut self.reader.blocks;
        if blocks.is_empty() {
            blocks.push(Block {
                head,
                recs: Vec::new(),
            });
        }
        blocks[0].head = head;
        if !matches!(head, Look::Seen(_)) {
            blocks[0].recs.clear();
        }
        let answer = execd_log::read(blocks, self.pos);
        self.pos = answer.end;
        self.reader.pieces = answer.pieces;
        self.piece = 0;
        if !answer.refused {
            self.failed = None;
        }
    }
}
