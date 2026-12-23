//! The one log's writer and reader alone, on a real directory: `cargo bench -p beyond-execd --bench onelog`.
//! Write MB/s and CPU seconds a GB, read MB/s, finding and reading the last 100 lines, and a reader's memory.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::fs::File;
use std::os::fd::AsFd as _;
use std::path::Path;
use std::time::Instant;

use execd::log::format::{RECORD, Stream};
use execd::log::read::{Item, Place, Reader};
use execd::log::write::Writer;
use nix::time::{ClockId, clock_gettime};

const RUNS: usize = 30;
const LIMIT: u64 = 8 << 20;

fn cpu() -> f64 {
    let t = clock_gettime(ClockId::CLOCK_PROCESS_CPUTIME_ID).unwrap();
    t.tv_sec() as f64 + t.tv_nsec() as f64 / 1e9
}

fn report(name: &str, mut samples: Vec<f64>) {
    samples.sort_by(f64::total_cmp);
    let at = |q: f64| samples[((samples.len() - 1) as f64 * q).round() as usize];
    println!(
        "{name}: p50 {:.3} p95 {:.3} n {}",
        at(0.5),
        at(0.95),
        samples.len()
    );
}

/// Write `total` bytes in records of `size` (lines of 100 bytes).
fn write(spool: &Path, total: u64, size: usize) {
    let dir = File::open(spool).unwrap();
    let mut writer = Writer::create(dir.as_fd(), "bench", LIMIT).unwrap();
    let mut frame = vec![b'x'; RECORD + size];
    for (i, b) in frame[RECORD..].iter_mut().enumerate() {
        if i % 100 == 99 {
            *b = b'\n';
        }
    }
    let mut now = 0;
    while writer.end() < total {
        now += 1;
        let ready = writer.ready().unwrap();
        let appended = ready.append(Stream::Stdout, &mut frame, now).unwrap();
        assert!(appended.blocked.is_none() && appended.unlink.is_none());
    }
}

/// Every byte from `from`; how many, and the newlines in them.
fn read(reader: &mut Reader, dir: &Path, from: u64) -> (u64, usize) {
    let mut log = reader.open(dir, || Ok(None)).unwrap();
    let mut cursor = log.read(from);
    let (mut bytes_read, mut lines) = (0, 0);
    while let Some(item) = cursor.next().unwrap() {
        if let Item::Data { bytes, .. } = item {
            bytes_read += bytes.len() as u64;
            lines += bytes.iter().filter(|&&b| b == b'\n').count();
        }
    }
    (bytes_read, lines)
}

/// 64 followers of a job that printed one more line of 100 bytes: microseconds each takes to be given it,
/// going on from its place, and listing afresh.
fn follow() {
    const FOLLOWERS: usize = 64;
    let spool = tempfile::tempdir_in(".").unwrap();
    let file = File::open(spool.path()).unwrap();
    let mut writer = Writer::create(file.as_fd(), "bench", LIMIT).unwrap();
    let dir = spool.path().join("log");
    let mut frame = vec![b'x'; RECORD + 100];
    frame[RECORD + 99] = b'\n';
    let mut put = |writer: &mut Writer, now| {
        let ready = writer.ready().unwrap();
        ready.append(Stream::Stdout, &mut frame, now).unwrap();
    };
    // Some history, so that a listing has something to list.
    while writer.end() < LIMIT {
        put(&mut writer, 1);
    }
    let start = Place::from(writer.end());
    let mut followers: Vec<(Reader, Place)> =
        (0..FOLLOWERS).map(|_| (Reader::new(), start)).collect();
    let (mut going_on, mut listing, mut used) = (Vec::new(), Vec::new(), 0.0);
    // 30 s of a job that prints 10 lines a second.
    for line in 0..300 {
        put(&mut writer, line + 2);
        let before = cpu();
        for (reader, place) in &mut followers {
            let wall = Instant::now();
            let mut log = reader.follow(&dir, *place).unwrap();
            let mut read = log.read(*place);
            while read.next().unwrap().is_some() {}
            *place = read.place();
            going_on.push(wall.elapsed().as_secs_f64() * 1e6);
            assert_eq!(place.off, writer.end());
        }
        used += cpu() - before;
        let from = writer.end() - 100;
        for (reader, _) in &mut followers {
            let wall = Instant::now();
            let mut log = reader.open(&dir, || Ok(None)).unwrap();
            let mut read = log.read(from);
            while read.next().unwrap().is_some() {}
            listing.push(wall.elapsed().as_secs_f64() * 1e6);
        }
    }
    report("follow one new line, us", going_on);
    report("the same by a listing, us", listing);
    println!(
        "64 followers at 10 lines/s: {:.2} ms CPU a second; each holds {} KiB",
        used / 30.0 * 1e3,
        followers[0].0.held_bytes() >> 10
    );
}

fn main() {
    follow();
    for size in [100, 4096] {
        let total: u64 = 256 << 20;
        let (mut rate, mut cpu_gb) = (Vec::new(), Vec::new());
        for _ in 0..RUNS {
            let spool = tempfile::tempdir_in(".").unwrap();
            let (wall, used) = (Instant::now(), cpu());
            write(spool.path(), total, size);
            rate.push(total as f64 / 1e6 / wall.elapsed().as_secs_f64());
            cpu_gb.push((cpu() - used) / (total as f64 / 1e9));
        }
        report(&format!("write {size} B records, MB/s"), rate);
        report(&format!("write {size} B records, CPU s/GB"), cpu_gb);

        let spool = tempfile::tempdir_in(".").unwrap();
        write(spool.path(), 32 << 20, size);
        let dir = spool.path().join("log");
        let mut reader = Reader::new();
        let end = reader
            .open(&dir, || Ok(None))
            .unwrap()
            .end()
            .unwrap()
            .unwrap();
        let (mut rate, mut tail) = (Vec::new(), Vec::new());
        for _ in 0..RUNS {
            let wall = Instant::now();
            let (bytes, _) = read(&mut reader, &dir, 0);
            rate.push(bytes as f64 / 1e6 / wall.elapsed().as_secs_f64());
            let wall = Instant::now();
            let mut window = 8 << 10;
            while read(&mut reader, &dir, end - window).1 < 100 {
                window *= 2;
            }
            tail.push(wall.elapsed().as_secs_f64() * 1e3);
        }
        report(&format!("read {size} B records, MB/s"), rate);
        report(&format!("last 100 lines, {size} B records, ms"), tail);
        println!(
            "reader holds {} KiB ({size} B records)",
            reader.held_bytes() >> 10
        );
    }
}
