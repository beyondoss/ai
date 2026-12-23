//! The one log (`execd::log`), not yet wired into the product: its writer and reader on a real directory,
//! against a plain model of what was written.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::fs::{self, File};
use std::io::Write as _;
use std::os::fd::AsFd as _;
use std::os::unix::fs::FileExt as _;
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

use execd::log::format::{RECORD, RECORD_MAX, Stream};
use execd::log::read::{Item, Reader};
use execd::log::write::{Gather, Writer};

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
    writer: Writer,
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
            writer,
            recs: Vec::new(),
            now: 1_000,
        }
    }

    fn dir(&self) -> PathBuf {
        self.spool.path().join("log")
    }

    fn put(&mut self, stream: Stream, data: &[u8]) -> execd::log::write::Appended {
        self.now += 7;
        let off = self.recs.last().map_or(0, |r| r.off + r.data.len() as u64);
        let mut frame = vec![0; RECORD];
        frame.extend_from_slice(data);
        let appended = self.writer.append(stream, &mut frame, self.now).unwrap();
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

    /// Check a read from `from` against what was written, and answer its gaps and where it ended.
    fn check(&self, from: u64) -> (Vec<(u64, u64)>, u64) {
        let mut reader = Reader::new();
        let mut log = reader.open(&self.dir()).unwrap();
        let mut read = log.read(from).unwrap();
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
        assert_eq!(read.pos(), at);
        (gaps, at)
    }
}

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
        (3 << 20, 128 << 10, 300, 70_000),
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

        let mut reader = Reader::new();
        let mut log = reader.open(&job.dir()).unwrap();
        let base = log.base().unwrap().unwrap();
        assert_eq!(log.end().unwrap(), Some(end));
        // At least the limit is kept, unless the records are tiny; less than a segment and a record more.
        if long > 4 {
            assert!(end - base >= limit.min(end), "{end} - {base} < {limit}");
        }
        assert!(end - base < limit + segment + RECORD_MAX as u64);

        let all = if base > 0 { vec![(0, base)] } else { vec![] };
        assert_eq!(job.check(0), (all, end));
        for _ in 0..20 {
            let from = base + rand.below(end - base);
            assert_eq!(job.check(from), (vec![], end), "from {from}");

            let r = &job.recs[job.recs.partition_point(|r| r.off <= from) - 1];
            let (at, time) = (r.off, r.time);
            assert_eq!(log.time_at(from).unwrap(), Some(time));
            assert_eq!(log.first_at(time).unwrap(), Some(at.max(base)));
            assert_eq!(log.first_at(time - 1).unwrap(), Some(at.max(base)));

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
    let (gaps, end) = job.check(0);
    let kept = end - gaps[0].1;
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
        let appended = writer.append(stream, &mut frame, off).unwrap();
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
    let (mut pos, mut given, mut reads) = (0, 0, 0u64);
    let started = Instant::now();
    loop {
        let done = writer.try_wait().unwrap();
        let mut log = reader.open(&dir).unwrap();
        let mut read = log.read(pos).unwrap();
        let mut at = pos;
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
        pos = at;
        reads += 1;
        if let Some(status) = done {
            assert!(status.success());
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(120), "at {pos}");
    }
    assert!(pos >= FLAT, "{pos}");
    assert!(
        given > 1 << 20 && reads > 2,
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
        let mut log = reader.open(&job.dir()).unwrap();
        let mut read = log.read(0).unwrap();
        let mut got = 0;
        let error = loop {
            match read.next() {
                Ok(Some(Item::Data { bytes, .. })) => got += bytes.len(),
                Ok(other) => panic!("{refused}: {other:?} after {got}"),
                Err(e) => break e,
            }
        };
        assert_eq!((got, read.pos()), (9000, 9000), "{refused}: {error}");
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
    assert!(reader.open(&not_a_directory).is_err());
    for nothing in ["absent", "empty"] {
        let dir = job.spool.path().join(nothing);
        if nothing == "empty" {
            fs::create_dir(&dir).unwrap();
        }
        let mut log = reader.open(&dir).unwrap();
        assert_eq!((log.base().unwrap(), log.end().unwrap()), (None, None));
        assert!(log.read(5).unwrap().next().unwrap().is_none());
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
    assert!(job.writer.set_limit(3000).is_err());
    let appended = job.put(Stream::Stdout, b"more\n");
    assert!(appended.blocked.is_none() && appended.unlink.is_some());
    assert_eq!(fs::read_dir(job.dir()).unwrap().count(), 4);
    fs::remove_dir(&oldest).unwrap();
    fs::rename(&aside, &oldest).unwrap();
    // With no write at all.
    job.writer.set_limit(3000).unwrap();
    assert_eq!(job.segments().len(), 1);
    assert_eq!(job.check(0), (vec![(0, 27_000)], 30_005));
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
    let disk = SmallDisk::mount(512);
    let spool = tempfile::tempdir_in(&disk.at).unwrap();
    let mut job = Job::within(spool, 1 << 30, 128 << 10);
    job.write(Stream::Stdout, &[b'a'; 100]);
    let filler = disk.fill(8192);
    // A record longer than the room: a short write, then none.
    let appended = job.put(Stream::Stderr, &[b'b'; 40_000]);
    assert!(appended.blocked.is_some() && job.writer.blocked());
    assert!(job.writer.retry().blocked.is_some());
    assert!(job.writer.append(Stream::Stdout, &mut [0; 13], 0).is_err());
    assert_eq!(job.writer.end(), 100);
    assert_eq!(job.check(0), (vec![], 100), "a torn record is not output");
    fs::remove_file(&filler).unwrap();
    assert!(job.writer.retry().blocked.is_none());
    assert_eq!(job.check(0), (vec![], 40_100));

    // At the job's end it gives up: what was lost is counted, and what follows is still read.
    let filler = disk.fill(0);
    assert!(job.put(Stream::Stdout, &[b'c'; 40_000]).blocked.is_some());
    assert_eq!(job.writer.give_up(), 40_000);
    job.recs.pop();
    assert_eq!(job.check(0), (vec![], 40_100));
    fs::remove_file(&filler).unwrap();
    job.write(Stream::Stdout, b"after\n");
    assert_eq!(job.check(0), (vec![], 40_106));
}

#[test]
fn a_run_of_small_reads_is_gathered() {
    let start = Instant::now();
    let us = |n| start + Duration::from_micros(n);
    let mut gather = Gather::default();
    assert_eq!(gather.read(1, us(0)), None, "the first");
    assert_eq!(gather.read(63, us(399)), Some(Duration::from_micros(200)));
    assert_eq!(gather.read(64, us(400)), None, "not small");
    assert_eq!(gather.read(1, us(800)), None, "not soon");
}
