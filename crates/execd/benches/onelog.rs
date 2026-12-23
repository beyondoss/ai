//! The one log's writer and reader alone, on a real directory: `cargo bench -p beyond-execd --bench onelog`.
//! Write MB/s and CPU seconds a GB, read MB/s, finding and reading the last 100 lines, and a reader's memory.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::fs::File;
use std::os::fd::AsFd as _;
use std::path::Path;
use std::time::Instant;

use execd::log::format::{RECORD, Stream};
use execd::log::read::{Item, Reader};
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
        let appended = writer.append(Stream::Stdout, &mut frame, now).unwrap();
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

fn main() {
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
