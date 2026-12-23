//! The one log (`execd::log`), not yet wired into the product: its writer and reader on a real directory,
//! against a plain model of what was written.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[allow(dead_code)]
#[path = "support/points.rs"]
mod points;

use std::fs::{self, File};
use std::io::Write as _;
use std::os::fd::AsFd as _;
use std::os::unix::fs::FileExt as _;
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

use execd::log::format::{RECORD, RECORD_MAX, Stream};
use execd::log::read::{Item, Place, Reader};
use execd::log::write::{Gather, Writer};

/// The ledger's answer for a job still running.
fn running() -> std::io::Result<Option<u64>> {
    Ok(None)
}

/// One record as written.
struct Rec {
    off: u64,
    stream: Stream,
    time: u64,
    data: Vec<u8>,
}

/// A writer on a real directory, and everything it was given.
struct Job {
    spool: tempfile::TempDir,
    /// `None` once given up.
    writer: Option<Writer>,
    recs: Vec<Rec>,
    now: u64,
}

impl Job {
    fn new(limit: u64, segment: u64) -> Self {
        Self::within(tempfile::tempdir().unwrap(), limit, segment)
    }

    fn within(spool: tempfile::TempDir, limit: u64, segment: u64) -> Self {
        let dir = File::open(spool.path()).unwrap();
        let writer = Writer::sized(dir.as_fd(), "job", limit, segment).unwrap();
        Self {
            spool,
            writer: Some(writer),
            recs: Vec::new(),
            now: 1_000,
        }
    }

    fn dir(&self) -> PathBuf {
        self.spool.path().join("log")
    }

    fn writer(&mut self) -> &mut Writer {
        self.writer.as_mut().unwrap()
    }

    fn put(&mut self, stream: Stream, data: &[u8]) -> execd::log::write::Appended {
        self.now += 7;
        let off = self.recs.last().map_or(0, |r| r.off + r.data.len() as u64);
        let mut frame = vec![0; RECORD];
        frame.extend_from_slice(data);
        let ready = self.writer.as_mut().unwrap().ready().unwrap();
        let appended = ready.append(stream, &mut frame, self.now).unwrap();
        self.recs.push(Rec {
            off,
            stream,
            time: self.now,
            data: data.to_vec(),
        });
        appended
    }

    fn write(&mut self, stream: Stream, data: &[u8]) {
        let appended = self.put(stream, data);
        assert!(
            appended.blocked.is_none() && appended.unlink.is_none(),
            "{appended:?}"
        );
    }

    fn end(&self) -> u64 {
        self.recs.last().map_or(0, |r| r.off + r.data.len() as u64)
    }

    /// The segments on disk, oldest first: name and the text offset its header says.
    fn segments(&self) -> Vec<(PathBuf, u64)> {
        let mut all: Vec<PathBuf> = fs::read_dir(self.dir())
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        all.sort();
        all.into_iter()
            .map(|p| {
                let h = fs::read(&p).unwrap();
                let off = u64::from_le_bytes(h[16..24].try_into().unwrap());
                (p, off)
            })
            .collect()
    }

    /// Check a read from `from` against what was written, and answer its gaps (those that touch, as one) and
    /// where it ended.
    fn check(&self, from: u64) -> (Vec<(u64, u64)>, u64) {
        self.check_read(from, None, false)
    }

    fn check_read(&self, from: u64, ended: Option<u64>, lines: bool) -> (Vec<(u64, u64)>, u64) {
        let mut reader = Reader::new();
        let mut log = reader.open(&self.dir(), || Ok(ended)).unwrap();
        let mut read = log.read(from);
        if lines {
            read = read.lines();
        }
        let (mut at, mut gaps) = (from, Vec::new());
        while let Some(item) = read.next().unwrap() {
            match item {
                Item::Gap { from, to } => {
                    assert!(from == at && to > from, "gap {from}..{to} at {at}");
                    gaps.push((from, to));
                    at = to;
                }
                Item::Data {
                    off,
                    stream,
                    time,
                    line_start,
                    bytes,
                } => {
                    assert_eq!(off, at);
                    let i = self.recs.partition_point(|r| r.off <= off) - 1;
                    let r = &self.recs[i];
                    let skip = (off - r.off) as usize;
                    assert_eq!((stream, time), (r.stream, r.time), "record at {off}");
                    assert!(bytes == &r.data[skip..], "bytes at {off}");
                    let before = match skip {
                        0 => self.recs[..i]
                            .iter()
                            .rev()
                            .find(|p| p.stream == stream)
                            .map(|p| *p.data.last().unwrap()),
                        _ => Some(r.data[skip - 1]),
                    };
                    assert_eq!(line_start, before.is_none_or(|b| b == b'\n'), "at {off}");
                    at += bytes.len() as u64;
                }
            }
        }
        assert_eq!(read.place().off, at);
        (merged(gaps), at)
    }

    /// The gaps a read by lines from 0 must say when `lost` is not there: it, and after it the rest of each line it cut.
    fn line_gaps(&self, lost: &[(u64, u64)]) -> Vec<(u64, u64)> {
        let mut gaps = lost.to_vec();
        for &(_, to) in lost {
            for stream in [Stream::Stdout, Stream::Stderr] {
                let mut mid = false;
                for r in self.recs.iter().filter(|r| r.stream == stream) {
                    let end = r.off + r.data.len() as u64;
                    if end <= to {
                        mid = r.data.last() != Some(&b'\n');
                        continue;
                    }
                    if !mid {
                        break;
                    }
                    let at = r.off.max(to);
                    let rest = &r.data[(at - r.off) as usize..];
                    match rest.iter().position(|&b| b == b'\n') {
                        Some(i) => {
                            gaps.push((at, at + i as u64 + 1));
                            break;
                        }
                        None => gaps.push((at, end)),
                    }
                }
            }
        }
        merged(gaps)
    }
}

fn merged(mut gaps: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    gaps.sort_unstable();
    let mut out: Vec<(u64, u64)> = Vec::new();
    for (from, to) in gaps {
        match out.last_mut() {
            Some(last) if last.1 >= from => last.1 = last.1.max(to),
            _ => out.push((from, to)),
        }
    }
    out
}

/// The most a reader holds: 64 KiB of a segment, and 256 records with what the kernel says of them.
const HELD_MAX: usize = 96 << 10;

/// A small fixed generator: the runs are the same every time.
struct Rand(u64);

impl Rand {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }

    fn stream(&mut self) -> Stream {
        if self.below(3) == 0 {
            Stream::Stderr
        } else {
            Stream::Stdout
        }
    }

    /// Bytes with a newline now and then.
    fn text(&mut self, len: usize) -> Vec<u8> {
        (0..len)
            .map(|_| {
                if self.below(40) == 0 {
                    b'\n'
                } else {
                    b'a' + self.below(26) as u8
                }
            })
            .collect()
    }
}

// Promises 1, 3, 4, 6, 8, 20.
#[test]
fn what_is_read_is_what_was_written() {
    // Limit, segment, records, and the longest of the middling ones. The second has segments of thousands of
    // records, which the reader takes in several slices.
    for (seed, (limit, segment, records, long)) in [
        (1 << 20, 4096, 600, 300),
        (64 << 10, 128 << 10, 30_000, 4),
        (100_000, 16 << 10, 400, 100),
        (3 << 20, 256 << 10, 300, 70_000),
    ]
    .into_iter()
    .enumerate()
    {
        let mut rand = Rand(seed as u64 + 11);
        let mut job = Job::new(limit, segment);
        for _ in 0..records {
            let len = match rand.below(20) {
                0 if long > 4 => RECORD_MAX,
                1 => 100.min(long),
                _ => RECORD_MAX.min(1 + rand.below(long as u64) as usize),
            };
            let data = rand.text(len);
            job.write(rand.stream(), &data);
        }
        let end = job.end();

        // The oldest segment kept, and what a read from 0 does not give.
        let raw = job.segments()[0].1;
        let all = if raw > 0 { vec![(0, raw)] } else { vec![] };
        let mut reader = Reader::new();
        let mut log = reader.open(&job.dir(), running).unwrap();
        let base = log.base().unwrap().unwrap();
        assert_eq!(base, raw);
        assert_eq!(log.end().unwrap(), Some(end));
        // At least the limit is kept, unless the records are tiny; less than a segment and a record more.
        if long > 4 {
            assert!(end - raw >= limit.min(end), "{end} - {raw} < {limit}");
        }
        assert!(end - raw < limit + segment + RECORD_MAX as u64);
        assert_eq!(job.check(0), (all, end));
        let by_lines = if raw > 0 {
            job.line_gaps(&[(0, raw)])
        } else {
            vec![]
        };
        assert_eq!(job.check_read(0, None, true), (by_lines, end));
        for _ in 0..20 {
            let from = base + rand.below(end - base);
            assert_eq!(job.check(from), (vec![], end), "from {from}");

            let r = &job.recs[job.recs.partition_point(|r| r.off <= from) - 1];
            let (at, time) = (r.off, r.time);
            assert_eq!(log.time_at(from).unwrap(), Some(time));
            assert_eq!(log.first_at(time).unwrap(), Some(at.max(raw)));
            assert_eq!(log.first_at(time - 1).unwrap(), Some(at.max(raw)));

            let stream = rand.stream();
            let mut mid = false;
            let mut first = None;
            for r in job.recs.iter().filter(|r| r.stream == stream) {
                for (i, b) in r.data.iter().enumerate() {
                    let off = r.off + i as u64;
                    if !mid && off >= from && first.is_none() {
                        first = Some(off);
                    }
                    mid = *b != b'\n';
                }
            }
            assert_eq!(log.line_start(stream, from).unwrap(), first, "from {from}");

            let to = from + rand.below(end - from) + 1;
            let mut ranges: Vec<(u64, u64)> = Vec::new();
            for r in job.recs.iter().filter(|r| r.stream == Stream::Stderr) {
                let (a, b) = (r.off.max(from), (r.off + r.data.len() as u64).min(to));
                if a < b {
                    match ranges.last_mut() {
                        Some(last) if last.1 == a => last.1 = b,
                        _ => ranges.push((a, b)),
                    }
                }
            }
            let (got, upto) = log.stderr_ranges(from, to, usize::MAX).unwrap();
            assert_eq!((&got, upto >= to), (&ranges, true));
            if ranges.len() > 1 {
                let cut = log.stderr_ranges(from, to, 1).unwrap();
                assert_eq!(cut, (ranges[..1].to_vec(), ranges[1].0));
            }
        }
        assert_eq!(log.first_at(job.now + 1).unwrap(), None);
        // Whatever was read: one record's room, and a slice of the kernel's.
        assert!(reader.held_bytes() <= HELD_MAX, "{}", reader.held_bytes());
    }
}

// Promise 19: a record a byte costs its header, and the cap on segments then bites, as a stated gap.
#[test]
fn one_byte_records_keep_what_the_cap_allows_and_no_more_disk() {
    let (limit, segment) = (64 << 10, 4096);
    let mut job = Job::new(limit, segment);
    for i in 0..100_000 {
        job.write(Stream::Stdout, if i % 80 == 79 { b"\n" } else { b"x" });
    }
    let raw = job.segments()[0].1;
    assert_eq!(job.check(0), (vec![(0, raw)], 100_000));
    assert_eq!(
        job.check_read(0, None, true),
        (job.line_gaps(&[(0, raw)]), 100_000)
    );
    let kept = 100_000 - raw;
    assert!(kept >= 2 * limit / 13 && kept < limit, "{kept}");
    let disk: u64 = job
        .segments()
        .iter()
        .map(|(p, _)| fs::metadata(p).unwrap().len())
        .sum();
    assert!(disk <= (2 * limit / segment + 2) * (segment + 13), "{disk}");
}

/// The byte at `off` of the flat-out writer's output, with its stream in the high bit.
fn patterned(off: u64, stream: Stream) -> u8 {
    (off.wrapping_mul(7) % 127) as u8 | (stream as u8) << 7
}

const FLAT: u64 = 64 << 20;

/// The other process of `a_reader_keeps_up_with_a_writer_in_another_process`.
#[test]
#[ignore = "run by a_reader_keeps_up_with_a_writer_in_another_process"]
fn flat_out_writer() {
    let spool = std::env::var_os("ONELOG_SPOOL").expect("ONELOG_SPOOL");
    let dir = File::open(spool).unwrap();
    let mut writer = Writer::sized(dir.as_fd(), "job", 256 << 10, 16 << 10).unwrap();
    let mut rand = Rand(5);
    let mut frame = Vec::new();
    while writer.end() < FLAT {
        let (off, stream) = (writer.end(), rand.stream());
        let most = if rand.below(8) == 0 { 8000 } else { 200 };
        let len = 1 + rand.below(most);
        frame.clear();
        frame.resize(RECORD, 0);
        frame.extend((off..off + len).map(|o| patterned(o, stream)));
        let ready = writer.ready().unwrap();
        let appended = ready.append(stream, &mut frame, off).unwrap();
        assert!(appended.blocked.is_none() && appended.unlink.is_none());
    }
}

// Promise 15: eviction never gives a reader a wrong byte or stops it.
#[test]
fn a_reader_keeps_up_with_a_writer_in_another_process() {
    let spool = tempfile::tempdir().unwrap();
    let mut writer = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "flat_out_writer"])
        .env("ONELOG_SPOOL", spool.path())
        .spawn()
        .unwrap();
    let dir = spool.path().join("log");
    let mut reader = Reader::new();
    let (mut place, mut given, mut reads) = (Place::default(), 0, 0u64);
    let started = Instant::now();
    loop {
        let done = writer.try_wait().unwrap();
        let mut log = reader.open(&dir, running).unwrap();
        let mut read = log.read(place);
        let mut at = place.off;
        let mut time = 0;
        while let Some(item) = read.next().unwrap() {
            match item {
                Item::Gap { from, to } => {
                    assert!(from == at && to > from);
                    at = to;
                }
                Item::Data {
                    off,
                    stream,
                    time: t,
                    bytes,
                    ..
                } => {
                    assert!(off == at && t >= time);
                    time = t;
                    for (o, b) in (off..).zip(bytes) {
                        assert_eq!(*b, patterned(o, stream), "at {o}");
                    }
                    at += bytes.len() as u64;
                    given += bytes.len() as u64;
                }
            }
        }
        place = read.place();
        assert_eq!(place.off, at);
        reads += 1;
        if let Some(status) = done {
            assert!(status.success());
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "at {}",
            place.off
        );
    }
    assert!(place.off >= FLAT, "{}", place.off);
    assert!(
        given > 64 << 10 && reads > 2,
        "{given} bytes in {reads} reads"
    );
}

/// Records of 1000 bytes, nine to a segment.
fn thousands(records: u64) -> Job {
    let mut job = Job::new(1 << 30, 8192);
    for i in 0..records {
        let mut data = vec![b'a' + (i % 26) as u8; 999];
        data.push(b'\n');
        job.write(Stream::Stdout, &data);
    }
    job
}

// Promise 1: a torn last segment reads as the records that are whole in it.
#[test]
fn every_cut_of_the_last_segment_ends_the_log_before_it() {
    let job = thousands(12);
    let (last, off) = job.segments().pop().unwrap();
    let len = fs::metadata(&last).unwrap().len();
    assert_eq!((off, len), (9000, 40 + 3 * 1012));
    let file = File::options().write(true).open(&last).unwrap();
    for cut in (0..=len).rev() {
        file.set_len(cut).unwrap();
        let whole = cut.saturating_sub(40) / 1012;
        assert_eq!(job.check(0), (vec![], off + whole * 1000), "cut {cut}");
    }
}

// Promises 1 and 25: what is lost between good segments is a gap of exactly its size.
#[test]
fn what_is_lost_in_the_middle_is_a_gap_of_its_size() {
    let job = thousands(45);
    let segments = job.segments();
    assert_eq!(segments.len(), 5);
    let original: Vec<Vec<u8>> = segments.iter().map(|(p, _)| fs::read(p).unwrap()).collect();
    let restore = || {
        for ((p, _), bytes) in segments.iter().zip(&original) {
            fs::write(p, bytes).unwrap();
        }
    };
    let open = |i: usize| File::options().write(true).open(&segments[i].0).unwrap();

    // A zeroed page, bytes 4096 to 8192: the records before the one it starts in are kept.
    open(2).write_all_at(&[0; 4096], 4096).unwrap();
    assert_eq!(job.check(0), (vec![(22_000, 27_000)], 45_000));
    restore();
    // A damaged byte in the third record's bytes, and one in a header.
    open(1).write_all_at(b"?", 40 + 2 * 1012 + 500).unwrap();
    open(3).write_all_at(b"?", 17).unwrap();
    assert_eq!(
        job.check(0),
        (vec![(11_000, 18_000), (27_000, 36_000)], 45_000)
    );
    restore();
    // A missing segment, then the oldest two as well; the newest gone claims nothing.
    fs::remove_file(&segments[2].0).unwrap();
    assert_eq!(job.check(0), (vec![(18_000, 27_000)], 45_000));
    assert_eq!(job.check(20_000), (vec![(20_000, 27_000)], 45_000));
    fs::remove_file(&segments[0].0).unwrap();
    fs::remove_file(&segments[1].0).unwrap();
    assert_eq!(job.check(0), (vec![(0, 27_000)], 45_000));
    fs::remove_file(&segments[4].0).unwrap();
    assert_eq!(job.check(27_000), (vec![], 36_000));
    // Unless the job ended and its ledger row says where.
    assert_eq!(
        job.check_read(27_000, Some(45_000), false),
        (vec![(36_000, 45_000)], 45_000)
    );
}

// A power cut can keep the newest segment's name and lose its data, and the name of the one before it: the log
// ends at the newest segment that says something, never an error for ever, and a saved end sizes the loss.
#[test]
fn a_newest_segment_that_says_nothing_above_a_missing_one_ends_the_log_below() {
    let job = thousands(45);
    let segments = job.segments();
    File::options()
        .write(true)
        .open(&segments[4].0)
        .unwrap()
        .set_len(0)
        .unwrap();
    fs::remove_file(&segments[3].0).unwrap();
    assert_eq!(job.check(0), (vec![], 27_000));
    assert_eq!(job.check(27_000), (vec![], 27_000));
    assert_eq!(
        job.check_read(0, Some(45_000), false),
        (vec![(27_000, 45_000)], 45_000)
    );
    // Nothing below it says anything either.
    for (path, _) in &segments[..3] {
        fs::remove_file(path).unwrap();
    }
    let mut reader = Reader::new();
    let mut log = reader.open(&job.dir(), running).unwrap();
    assert!(log.torn());
    assert!(log.read(27_000).next().unwrap().is_none());
}

// Promises 16 and 24: a failure to look is an error that keeps the position, never an end or a gap.
#[test]
fn what_cannot_be_looked_at_is_an_error_and_never_empty() {
    let job = thousands(30);
    let segments = job.segments();
    let second = &segments[1].0;
    let aside = job.spool.path().join("aside");
    fs::rename(second, &aside).unwrap();
    // A link is refused at the open (`O_NOFOLLOW`), a directory at the read, to root as well.
    for refused in ["open", "read"] {
        match refused {
            "open" => std::os::unix::fs::symlink(&aside, second).unwrap(),
            _ => fs::create_dir(second).unwrap(),
        }
        let mut reader = Reader::new();
        let mut log = reader.open(&job.dir(), running).unwrap();
        let mut read = log.read(0);
        let mut got = 0;
        let error = loop {
            match read.next() {
                Ok(Some(Item::Data { bytes, .. })) => got += bytes.len(),
                Ok(other) => panic!("{refused}: {other:?} after {got}"),
                Err(e) => break e,
            }
        };
        assert_eq!((got, read.place().off), (9000, 9000), "{refused}: {error}");
        assert!(log.base().is_ok_and(|b| b == Some(0)));
        match refused {
            "open" => fs::remove_file(second).unwrap(),
            _ => fs::remove_dir(second).unwrap(),
        }
    }
    fs::rename(&aside, second).unwrap();
    assert_eq!(job.check(9000), (vec![], 30_000));

    let mut reader = Reader::new();
    let not_a_directory = job.spool.path().join("file");
    fs::write(&not_a_directory, b"").unwrap();
    assert!(reader.open(&not_a_directory, running).is_err());
    for nothing in ["absent", "empty"] {
        let dir = job.spool.path().join(nothing);
        if nothing == "empty" {
            fs::create_dir(&dir).unwrap();
        }
        let mut log = reader.open(&dir, running).unwrap();
        assert_eq!((log.base().unwrap(), log.end().unwrap()), (None, None));
        assert!(log.read(0).next().unwrap().is_none());
    }
}

// Promise 6: a new limit, and a segment that will not go.
#[test]
fn a_segment_that_will_not_go_is_tried_again_before_a_newer_one() {
    let mut job = thousands(30);
    let oldest = job.segments()[0].0.clone();
    let aside = job.spool.path().join("aside");
    fs::rename(&oldest, &aside).unwrap();
    fs::create_dir(&oldest).unwrap();
    let spool = File::open(job.spool.path()).unwrap();
    assert!(
        Writer::create(spool.as_fd(), "job", 1).is_err(),
        "a second writer"
    );
    assert!(job.writer().set_limit(3000).is_err());
    let appended = job.put(Stream::Stdout, b"more\n");
    assert!(appended.blocked.is_none() && appended.unlink.is_some());
    assert_eq!(fs::read_dir(job.dir()).unwrap().count(), 4);
    fs::remove_dir(&oldest).unwrap();
    fs::rename(&aside, &oldest).unwrap();
    // With no write at all.
    job.writer().set_limit(3000).unwrap();
    assert_eq!(job.segments().len(), 1);
    assert_eq!(job.check(0), (vec![(0, 27_000)], 30_005));
}

// A gap cuts lines: each stream drops the rest of its own, though it says nothing until much later, and a
// read that stopped at the gap goes on dropping.
#[test]
fn after_a_gap_each_stream_starts_at_a_line() {
    let mut job = Job::new(1 << 30, 100);
    let writes: [(Stream, &[u8]); 8] = [
        (Stream::Stderr, b"err begins "),
        (Stream::Stdout, &[b'a'; 100]),
        (Stream::Stdout, &[b'b'; 100]),
        (Stream::Stdout, b"end of a line\nwhole\n"),
        (Stream::Stdout, &[b'c'; 100]),
        (Stream::Stdout, b"\n"),
        (Stream::Stderr, b"and ends\nerr whole\n"),
        (Stream::Stdout, b"last\n"),
    ];
    for (stream, data) in writes {
        job.write(stream, data);
    }
    let segments = job.segments();
    // The second segment holds the second record of `a`s and `b`s.
    let (second, from) = &segments[1];
    let to = segments[2].1;
    fs::remove_file(second).unwrap();
    let lost = vec![(*from, to)];
    let gaps = job.line_gaps(&lost);
    assert!(
        gaps.len() == 2,
        "stdout's rest and, apart, stderr's: {gaps:?}"
    );
    // Every kept byte, unless the caller reads by lines.
    assert_eq!(job.check(0), (lost, job.end()));
    assert_eq!(job.check_read(0, None, true), (gaps, job.end()));

    let mut reader = Reader::new();
    let mut log = reader.open(&job.dir(), running).unwrap();
    let mut read = log.read(0).lines();
    while !matches!(read.next().unwrap(), Some(Item::Gap { .. }) | None) {}
    let place = read.place();
    let mut read = log.read(place).lines();
    let mut rest = Vec::new();
    while let Some(item) = read.next().unwrap() {
        if let Item::Data { bytes, .. } = item {
            rest.extend_from_slice(bytes);
        }
    }
    assert!(
        rest.starts_with(b"whole\n"),
        "{:?}",
        String::from_utf8_lossy(&rest)
    );
    assert!(rest.ends_with(b"\nerr whole\nlast\n"));
}

// The newest segment with no header adds nothing and takes nothing: the end is the one before's.
#[test]
fn a_newest_segment_with_no_header_does_not_shorten_the_end() {
    let job = thousands(12);
    let (newest, _) = job.segments().pop().unwrap();
    let file = File::options().write(true).open(newest).unwrap();
    file.set_len(10).unwrap();
    let mut reader = Reader::new();
    let mut log = reader.open(&job.dir(), running).unwrap();
    assert_eq!(log.end().unwrap(), Some(9000));
    let mut log = reader.open(&job.dir(), || Ok(Some(12_000))).unwrap();
    assert_eq!(log.end().unwrap(), Some(12_000));
}

// A saved end read after the listing would cover segments the listing missed, and call them a gap.
#[test]
fn the_saved_end_is_read_before_the_listing() {
    let mut job = thousands(3);
    let dir = job.dir();
    let mut reader = Reader::new();
    let mut log = reader
        .open(&dir, || {
            // The job writes on and ends while its row is being read.
            for _ in 0..20 {
                job.write(Stream::Stdout, &[b'z'; 1000]);
            }
            Ok(Some(job.end()))
        })
        .unwrap();
    let mut read = log.read(0);
    let mut got = 0;
    while let Some(item) = read.next().unwrap() {
        match item {
            Item::Data { bytes, .. } => got += bytes.len(),
            Item::Gap { from, to } => panic!("gap {from}..{to} over bytes that are there"),
        }
    }
    assert_eq!(got, 23_000);
    // A row that cannot be read is an error, not a running job.
    let refused = || Err(std::io::ErrorKind::Other.into());
    assert!(reader.open(&dir, refused).is_err());
}

// Past 0 there was output: a log that shows none of it is never an empty answer.
#[test]
fn a_log_with_nothing_left_past_the_start_is_an_error() {
    let job = thousands(12);
    for (p, _) in job.segments() {
        fs::remove_file(p).unwrap();
    }
    let mut reader = Reader::new();
    let mut log = reader.open(&job.dir(), running).unwrap();
    let mut read = log.read(5000);
    assert!(read.next().is_err());
    assert_eq!(read.place().off, 5000);
    assert!(log.read(0).next().unwrap().is_none());
}

// A follower goes on from its place, one line at a time, over new segments, deleted ones and a torn line.
#[test]
fn a_follower_is_given_each_new_line_once() {
    let mut job = Job::new(20_000, 4096);
    let mut reader = Reader::new();
    let (mut place, mut at) = (Place::default(), 0);
    let mut rand = Rand(9);
    for turn in 0..600 {
        // Now and then it falls behind by more than is kept.
        let lines = if turn % 200 == 199 { 400 } else { turn % 3 };
        for _ in 0..lines {
            let len = 1 + rand.below(100) as usize;
            let mut data = rand.text(len);
            data.push(b'\n');
            job.write(rand.stream(), &data);
        }
        let mut log = reader.follow(&job.dir(), place).unwrap();
        let mut read = log.read(place);
        while let Some(item) = read.next().unwrap() {
            match item {
                Item::Gap { from, to } => {
                    assert!(
                        from == at && to > from && lines == 400,
                        "{from}..{to} at {at}"
                    );
                    at = to;
                }
                Item::Data { off, bytes, .. } => {
                    assert_eq!(off, at);
                    let r = &job.recs[job.recs.partition_point(|r| r.off <= off) - 1];
                    assert!(bytes == &r.data[(off - r.off) as usize..], "bytes at {off}");
                    at += bytes.len() as u64;
                }
            }
        }
        place = read.place();
        assert_eq!((place.off, at), (job.end(), job.end()), "turn {turn}");
    }
}

// The next segment's name is lost while a newer one is there: the follower lists again, and tells the gap.
#[test]
fn a_follower_does_not_stall_at_a_lost_segment() {
    let mut job = thousands(3);
    let mut reader = Reader::new();
    let mut log = reader.follow(&job.dir(), Place::default()).unwrap();
    let mut read = log.read(0);
    while read.next().unwrap().is_some() {}
    let place = read.place();
    for _ in 0..20 {
        job.write(Stream::Stdout, &[b'z'; 1000]);
    }
    fs::remove_file(&job.segments()[1].0).unwrap();
    let mut log = reader.follow(&job.dir(), place).unwrap();
    let mut read = log.read(place);
    let mut gaps = Vec::new();
    while let Some(item) = read.next().unwrap() {
        if let Item::Gap { from, to } = item {
            gaps.push((from, to));
        }
    }
    assert_eq!((gaps, read.place().off), (vec![(9000, 18_000)], 23_000));
}

/// The reader of `a_log_whose_newest_segment_is_always_gone_is_an_error`, under a director.
#[test]
#[ignore = "run by a_log_whose_newest_segment_is_always_gone_is_an_error"]
fn newest_gone_reader() {
    let spool = PathBuf::from(std::env::var_os("ONELOG_SPOOL").expect("ONELOG_SPOOL"));
    let mut reader = Reader::new();
    assert!(reader.open(&spool.join("log"), running).is_err());
}

// Listed and gone by the open, every time: never an empty answer.
#[test]
fn a_log_whose_newest_segment_is_always_gone_is_an_error() {
    let job = thousands(3);
    let points = points::Points::new();
    points.fail("log.open", nix::libc::ENOENT);
    let (name, socket) = points.env();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "newest_gone_reader"])
        .env("ONELOG_SPOOL", job.spool.path())
        .env(name, socket)
        .status()
        .unwrap();
    assert!(status.success());
}

/// A tmpfs of `kib` KiB, unmounted when dropped.
struct SmallDisk {
    at: PathBuf,
    _dir: tempfile::TempDir,
}

impl SmallDisk {
    fn mount(kib: u32) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let at = dir.path().to_owned();
        let status = Command::new("sudo")
            .args(["-n", "mount", "-t", "tmpfs", "-o"])
            .arg(format!("size={kib}k,mode=1777"))
            .arg("tmpfs")
            .arg(&at)
            .status()
            .unwrap();
        assert!(status.success(), "this test needs `sudo -n mount -t tmpfs`");
        Self { at, _dir: dir }
    }

    /// Fill all but `free` bytes.
    fn fill(&self, free: u64) -> PathBuf {
        let filler = self.at.join("filler");
        let mut f = File::create(&filler).unwrap();
        while f.write_all(&[1; 4096]).is_ok() {}
        let len = f.metadata().unwrap().len();
        f.set_len(len - free).unwrap();
        filler
    }
}

impl Drop for SmallDisk {
    fn drop(&mut self) {
        let _ = Command::new("sudo")
            .args(["-n", "umount", "-l"])
            .arg(&self.at)
            .status();
    }
}

// Promise 13: a full disk holds the job, loses nothing and lets it go on.
#[test]
fn a_full_disk_holds_the_rest_and_goes_on() {
    // A refused header: the segment is made, and no other until its header and record are whole.
    let disk = SmallDisk::mount(512);
    let spool = tempfile::tempdir_in(&disk.at).unwrap();
    let mut job = Job::within(spool, 1 << 30, 4096);
    job.write(Stream::Stdout, &[b'a'; 5000]);
    let filler = disk.fill(0);
    let files = |job: &Job| fs::read_dir(job.dir()).unwrap().count();
    assert!(job.put(Stream::Stdout, b"next\n").blocked.is_some());
    assert_eq!(files(&job), 2);
    assert!(job.writer().retry().blocked.is_some());
    job.writer().set_limit(1 << 20).unwrap();
    assert!(job.writer().ready().is_none());
    assert_eq!((files(&job), job.check(0)), (2, (vec![], 5000)));
    fs::remove_file(&filler).unwrap();
    assert!(job.writer().retry().blocked.is_none());
    assert_eq!((files(&job), job.check(0)), (2, (vec![], 5005)));
    drop(job);

    let spool = tempfile::tempdir_in(&disk.at).unwrap();
    let mut job = Job::within(spool, 1 << 30, 128 << 10);
    job.write(Stream::Stdout, &[b'a'; 100]);
    let filler = disk.fill(8192);
    // A record longer than the room: a short write, then none.
    let appended = job.put(Stream::Stderr, &[b'b'; 40_000]);
    assert!(appended.blocked.is_some() && job.writer().ready().is_none());
    assert!(job.writer().retry().blocked.is_some());
    assert_eq!(job.writer().end(), 100);
    assert_eq!(job.check(0), (vec![], 100), "a torn record is not output");
    fs::remove_file(&filler).unwrap();
    assert!(job.writer().retry().blocked.is_none());
    assert_eq!(job.check(0), (vec![], 40_100));

    // At the job's end it gives up: what was not written is counted, and the saved end says a gap of it.
    let filler = disk.fill(0);
    assert!(job.put(Stream::Stdout, &[b'c'; 40_000]).blocked.is_some());
    let writer = job.writer.take().unwrap();
    let ended = writer.end() + writer.give_up();
    assert_eq!(ended, 80_100);
    assert_eq!(
        job.check_read(0, Some(ended), false),
        (vec![(40_100, 80_100)], ended)
    );
    fs::remove_file(&filler).unwrap();
}

#[test]
fn a_run_of_small_reads_is_gathered() {
    let start = Instant::now();
    let us = |n| start + Duration::from_micros(n);
    let mut gather = Gather::default();
    assert_eq!(gather.read(1, us(0)), None, "the first");
    assert_eq!(gather.read(4095, us(399)), Some(Duration::from_micros(200)));
    assert_eq!(gather.read(4096, us(400)), None, "not small");
    assert_eq!(gather.read(1, us(800)), None, "not soon");
}

// A power cut: the newest segment has a name and no data, and the one below it lost its name. Where the log ends
// is where the segment below them begins, never the error of a writer outrunning its listing.
#[test]
fn a_headerless_newest_over_a_lost_name_still_reads() {
    let mut job = Job::new(1 << 20, 64);
    for _ in 0..6 {
        job.write(Stream::Stdout, &[b'a'; 64]);
    }
    let segments = job.segments();
    let n = segments.len();
    File::options()
        .write(true)
        .open(&segments[n - 1].0)
        .unwrap()
        .set_len(0)
        .unwrap();
    fs::remove_file(&segments[n - 2].0).unwrap();
    let mut reader = Reader::new();
    let mut log = reader.open(&job.dir(), running).unwrap();
    assert_eq!(log.end().unwrap(), Some(segments[n - 2].1));
}

/// What a read gives first says, for both streams, whether they start a line there: from any byte, and from
/// where the output goes on when retention took the byte asked for. A tail of a line is never said to start one.
#[test]
fn a_reads_first_bytes_say_whether_each_stream_starts_a_line_there() {
    // Every record in a segment of its own.
    let mut job = Job::new(1 << 20, 1);
    let writes = [
        (Stream::Stdout, &b"ab"[..]),
        (Stream::Stderr, b"e\nf"),
        (Stream::Stdout, b"cd\ng"),
        (Stream::Stderr, b"h\n"),
        (Stream::Stdout, b"i\n"),
    ];
    for (stream, data) in writes {
        job.put(stream, data);
    }
    let all: Vec<(Stream, u8)> = writes
        .iter()
        .flat_map(|&(s, data)| data.iter().map(move |&b| (s, b)))
        .collect();
    let starts = |off: u64| {
        [Stream::Stdout, Stream::Stderr].map(|of| {
            let before = &all[..off as usize];
            let last = before.iter().rev().find(|b| b.0 == of);
            last.is_none_or(|b| b.1 == b'\n')
        })
    };
    let dir = job.dir();
    let mut reader = Reader::new();
    let mut check = |from: u64| {
        let mut log = reader.open(&dir, running).unwrap();
        let mut read = log.read(from);
        loop {
            match read.next().unwrap().expect("data") {
                Item::Gap { .. } => {}
                Item::Data { off, .. } => {
                    assert_eq!(read.starts(), starts(off), "from {from}, data at {off}");
                    return off;
                }
            }
        }
    };
    for off in 0..all.len() as u64 {
        assert_eq!(check(off), off);
    }
    for number in [0u64, 1, 2] {
        fs::remove_file(dir.join(format!("seg.{number:016x}"))).unwrap();
        for off in 0..all.len() as u64 {
            check(off);
        }
    }
}
