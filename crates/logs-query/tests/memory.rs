//! What counting holds, by the process's resident memory: a chart or a field list at every cap at once stays under 8 MiB,
//! its result included. execd counts one at a time, so this is the bound of all its counting.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use logs_query::{
    AggRequest, Aggregator, Calculation, FieldCatalog, MAX_FIELDS, MAX_GROUPS, MAX_VALUES, Meta,
    Op, VALUE_BYTES,
};

/// The bound counting is held to, in KiB.
const MOST: u64 = 8 << 10;
/// Names the one count a process of this test is to make.
const CASE: &str = "LOGS_QUERY_MEMORY_CASE";
/// Each case: how many of a chart's calculations are distinct counts, and how many percentiles; `None`, the
/// field list.
const CASES: [Option<(usize, usize)>; 8] = [
    Some((0, 0)),
    Some((8, 0)),
    Some((0, 8)),
    Some((4, 4)),
    Some((1, 1)),
    Some((1, 7)),
    Some((7, 1)),
    None,
];

fn status(field: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|l| l.starts_with(field)).unwrap();
    line.split_whitespace().nth(1).unwrap().parse().unwrap()
}

/// How far this process's resident memory rose while `count` ran, in KiB.
fn peak(count: impl FnOnce()) -> u64 {
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let before = status("VmRSS:");
    count();
    status("VmHWM:").saturating_sub(before)
}

/// A chart of every bucket and group there is room for, with `distinct` distinct counts and `percentiles`
/// percentiles among its eight calculations, fed until each is at its cap.
fn chart(distinct: usize, percentiles: usize) {
    let calculations = (0..8)
        .map(|i| {
            let op = if i < distinct {
                Op::CountDistinct
            } else if i < distinct + percentiles {
                Op::P99
            } else {
                Op::Sum
            };
            Calculation {
                op,
                field: Some(format!("f{i}")),
            }
        })
        .collect();
    let mut agg = Aggregator::new(AggRequest {
        start_ms: 0,
        end_ms: 250 * 60_000,
        granularity_s: Some(60),
        calculations,
        breakdowns: vec!["a".into(), "b".into(), "c".into(), "d".into()],
    })
    .unwrap();
    let long = "g".repeat(300);
    let mut line = String::new();
    for i in 0..150_000_u64 {
        use std::fmt::Write as _;
        line.clear();
        let group = i % MAX_GROUPS as u64;
        write!(
            line,
            r#"{{"a":"{long}","b":"{long}","c":"{long}","d":"{group}""#
        )
        .unwrap();
        for f in 0..8 {
            write!(line, r#","f{f}":{}"#, 1 + i % 90_000).unwrap();
        }
        line.push('}');
        let meta = Meta {
            job: "web",
            run: 0,
            stream: "stdout",
            time_ms: (i / MAX_GROUPS as u64 % 250) as i64 * 60_000,
        };
        agg.add(line.as_bytes(), &meta);
    }
    let out = agg.finish();
    assert_eq!(out.capped.entries, distinct + percentiles > 0);
}

/// Every field there is room for, each with every value there is room for, all as long as they may be.
fn fields() {
    let mut catalog = FieldCatalog::default();
    for v in 0..MAX_VALUES + 1 {
        let members: Vec<_> = (0..MAX_FIELDS)
            .map(|f| format!(r#""{f:0>w$}":"{v:0>w$}""#, w = VALUE_BYTES))
            .collect();
        catalog.add(format!("{{{}}}", members.join(",")).as_bytes());
    }
    assert_eq!(catalog.finish().fields.len(), MAX_FIELDS);
}

/// Each case in a process of its own: what an earlier one left to the allocator would hide what the next takes.
#[cfg(target_os = "linux")]
#[test]
fn counting_at_every_cap_holds_under_the_bound() {
    if let Ok(case) = std::env::var(CASE) {
        let held = match CASES[case.parse::<usize>().unwrap()] {
            Some((distinct, percentiles)) => peak(|| chart(distinct, percentiles)),
            None => peak(fields),
        };
        println!("held {held}");
        return;
    }
    for (i, case) in CASES.iter().enumerate() {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "counting_at_every_cap_holds_under_the_bound",
                "--nocapture",
            ])
            .env(CASE, i.to_string())
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success(), "{case:?}: {said}");
        let held: u64 = said
            .split("held ")
            .nth(1)
            .and_then(|s| s.split_whitespace().next())
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("{case:?}: {said}"));
        eprintln!("{case:?} (distinct, percentiles; None: fields): {held} KiB");
        assert!(held <= MOST, "{case:?} held {held} KiB");
    }
}
