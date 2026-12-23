//! MB/s of `Query::matches` on one core: `cargo bench -p beyond-logs-query`.
#![allow(clippy::unwrap_used, clippy::print_stdout)]

use std::hint::black_box;
use std::time::Instant;

use logs_query::{Meta, parse};

fn main() {
    // Lines as a service prints them, about 200 bytes each, one in a hundred an error.
    let lines: Vec<String> = (0..100_000u32)
        .map(|i| {
            let (level, status) = if i % 100 == 0 { ("error", 502) } else { ("info", 200) };
            format!(
                r#"{{"time":"2026-12-22T03:02:{:02}.000Z","level":"{level}","msg":"request completed","method":"GET","path":"/api/items/{i}","status":{status},"duration_ms":{},"request_id":"req-{i:08x}"}}"#,
                i % 60,
                i % 900
            )
        })
        .collect();
    let bytes: usize = lines.iter().map(|l| l.len() + 1).sum();
    let meta = Meta {
        job: "api",
        run: 1,
        stream: "stdout",
        time_ms: 0,
    };
    for (what, query) in [
        ("a word", "timeout"),
        ("a level", "level:error"),
        ("a pattern, any case", "/(?i)err-[0-9]+/"),
        ("a number, every line read", "status:>=500"),
        ("a field value", "method:post"),
        ("a fuzzy word", "compelted~1"),
        ("words near each other", "\"request completed\"~3"),
        ("words near, not found", "\"completed request\"~1"),
        ("a fuzzy field value", "msg:compelted~"),
    ] {
        let q = parse(query).unwrap();
        let mut best = f64::MAX;
        let mut hits = 0;
        for _ in 0..5 {
            let from = Instant::now();
            hits = lines
                .iter()
                .filter(|l| q.matches(black_box(l.as_bytes()), &meta))
                .count();
            best = best.min(from.elapsed().as_secs_f64());
        }
        println!(
            "{what:28} {query:20} {:8.0} MB/s  {hits} hits",
            bytes as f64 / 1e6 / best
        );
    }
}
