//! The log kernels (`execd_jobs::logs`), called as production calls them. Each test is red under the
//! `mut_*` feature named on it (`cargo test -p beyond-execd-jobs --features <mut> --test logs`), and Verus
//! proves the same properties for every input (`mise run verify:kernels`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use execd_jobs::logs::{
    Cursor, INDEX_GAP_NS, Key, NameStart, claim_needed, cursor_resume, demoted_by,
    floor_unreadable, floored_start, gap_cuts, index_cover, index_load, index_push, ledger_lost,
    mark_floor, mark_raise, mark_restore, mark_take, merge_lt, merge_pick, name_start,
    retain_admit,
};

/// `mut_name_bad_accepted`, `mut_name_held_admitted`, `mut_name_run_reused`.
#[test]
fn a_name_is_refused_while_held_and_runs_count_up() {
    assert_eq!(name_start(false, false, 0), NameStart::Bad);
    assert_eq!(name_start(false, true, 3), NameStart::Bad);
    assert_eq!(name_start(true, true, 1), NameStart::Taken);
    assert_eq!(name_start(true, false, 0), NameStart::Run(1));
    assert_eq!(name_start(true, false, 1), NameStart::Run(2));
    assert_eq!(name_start(true, false, 41), NameStart::Run(42));
    // The liveness partner: a name nobody holds is never refused.
    assert_eq!(name_start(true, false, 7), NameStart::Run(8));
    assert_eq!(name_start(true, false, u64::MAX), NameStart::Taken);
}

/// `mut_mark_take_lowers`, `mut_mark_restart_forgets`, `mut_name_run_reused`: the mark of a name's runs only
/// rises, so a run a name was given once is never given again, whatever was taken or restarted in between.
#[test]
fn the_mark_of_a_name_never_falls() {
    let mut mark = 0;
    let mut issued = Vec::new();
    for _ in 0..3 {
        let NameStart::Run(run) = name_start(true, false, mark) else {
            panic!("a free name was refused");
        };
        issued.push(run);
        mark = mark_raise(mark, run);
        // Every run of the name leaves the table: the mark stays.
        assert_eq!(mark_take(mark, 0), mark);
        mark = mark_take(mark, 0);
        // A restart finds no row of the name, only the mark the ledger kept.
        assert_eq!(mark_restore(mark, 0), mark);
        mark = mark_restore(mark, 0);
    }
    assert_eq!(issued, [1, 2, 3]);
    // A take with runs still held, and a restart that sees a row ahead of the saved mark.
    assert_eq!(mark_take(5, 2), 5);
    assert_eq!(mark_restore(5, 7), 7);
    assert_eq!(mark_restore(0, 0), 0);
    assert_eq!(mark_raise(5, 3), 5);
}

/// `mut_claim_skips_named`: a start with a name, a key or both claims before it spawns; one with neither does not.
#[test]
fn a_named_or_keyed_start_claims_before_it_spawns() {
    assert!(claim_needed(false, true));
    assert!(claim_needed(true, false));
    assert!(claim_needed(true, true));
    assert!(!claim_needed(false, false));
}

/// `mut_ledger_bad_record_silent`, `mut_ledger_log_no_file_silent`: what counts as a loss.
#[test]
fn a_ledger_is_lost_by_any_of_its_four_ways_and_not_when_fresh() {
    assert!(!ledger_lost(false, true, false, false, false));
    assert!(!ledger_lost(false, false, true, false, false));
    assert!(ledger_lost(true, false, false, false, false));
    assert!(ledger_lost(false, true, true, false, false));
    assert!(ledger_lost(false, false, true, true, false));
    assert!(ledger_lost(false, false, true, false, true));
}

/// `mut_corrupt_ledger_lowers`, `mut_floor_ignored`: a ledger that cannot be read raises the floor to the wall clock
/// and never lowers it, and a run is strictly above the name's mark and the floor.
#[test]
fn a_lost_ledger_raises_the_floor_and_a_run_stays_above_it() {
    assert_eq!(floor_unreadable(0, 1_800_000_000), 1_800_000_000);
    assert_eq!(
        floor_unreadable(1_900_000_000, 1_800_000_000),
        1_900_000_000
    );
    assert_eq!(mark_floor(3, 1_800_000_000), 1_800_000_000);
    assert_eq!(mark_floor(2_000_000_000, 1_800_000_000), 2_000_000_000);
    // The mark the loss forgot (0) counts from the floor; the run is above both, and strictly above anything issued
    // before the loss (any run below the wall clock).
    let NameStart::Run(run) = floored_start(true, false, 0, floor_unreadable(0, 1_800_000_000))
    else {
        panic!("a free name was refused");
    };
    assert_eq!(run, 1_800_000_001);
    let NameStart::Run(next) = floored_start(true, false, mark_raise(0, run), 1_800_000_000) else {
        panic!("a free name was refused");
    };
    assert_eq!(next, run + 1);
    assert_eq!(floored_start(true, true, 0, 5), NameStart::Taken);
    assert_eq!(floored_start(false, false, 0, 5), NameStart::Bad);
}

/// `mut_retain_below_floor`, `mut_retain_over_cap`.
#[test]
fn a_retention_is_between_the_floor_and_the_cap() {
    let (floor, cap) = (8 << 20, 256 << 20);
    assert!(!retain_admit(floor - 1, floor, cap));
    assert!(retain_admit(floor, floor, cap));
    assert!(retain_admit(cap, floor, cap));
    assert!(!retain_admit(cap + 1, floor, cap));
    assert!(!retain_admit(0, floor, cap));
}

fn sorted(v: &[(u64, u64)]) -> bool {
    v.windows(2).all(|w| w[0].0 < w[1].0 && w[0].1 <= w[1].1)
}

/// `mut_index_offsets_not_strict`, `mut_index_time_may_decrease`: whatever the tail offers, in whatever
/// order, the index stays sorted, and a read a millisecond on is never dropped.
#[test]
fn the_index_stays_sorted_whatever_is_offered() {
    let mut e = Vec::new();
    assert!(index_push(&mut e, 0, 1_000));
    // The same offset again (a replay): not taken.
    assert!(!index_push(&mut e, 0, 5_000_000));
    // A clock stepped back: not taken.
    assert!(!index_push(&mut e, 64, 500));
    // Within the gap: shares the last entry.
    assert!(!index_push(&mut e, 64, 1_000 + INDEX_GAP_NS - 1));
    // Exactly the gap on: taken (the liveness half).
    assert!(index_push(&mut e, 64, 1_000 + INDEX_GAP_NS));
    assert!(index_push(&mut e, 65, 1_000 + 2 * INDEX_GAP_NS));
    assert!(!index_push(&mut e, 65, 1_000 + 9 * INDEX_GAP_NS));
    assert!(!index_push(&mut e, 10, 1_000 + 9 * INDEX_GAP_NS));
    assert_eq!(e.len(), 3);
    assert!(sorted(&e));
    // A pseudo-random walk: sorted at every step.
    let mut x = 0x9e37_79b9_7f4a_7c15_u64;
    let mut e = Vec::new();
    for _ in 0..4000 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        index_push(&mut e, x % 5000, (x >> 20) % 50_000_000);
        assert!(sorted(&e), "{e:?}");
    }
}

/// `mut_index_load_keeps_past_end`: a restart indexes only what the ring got back, in order, however the
/// file was torn or repeated.
#[test]
fn a_restart_keeps_the_index_sorted_and_inside_the_ring() {
    let raw = [
        (0, 10),
        (100, 10 + INDEX_GAP_NS),
        // A repeated record and one that went backwards (a crash between a write and its fold).
        (100, 10 + 2 * INDEX_GAP_NS),
        (50, 10 + 3 * INDEX_GAP_NS),
        (200, 10 + 4 * INDEX_GAP_NS),
        // The read whose bytes the ring did not get back.
        (300, 10 + 5 * INDEX_GAP_NS),
    ];
    let got = index_load(&raw, 250);
    assert_eq!(
        got,
        vec![
            (0, 10),
            (100, 10 + INDEX_GAP_NS),
            (200, 10 + 4 * INDEX_GAP_NS)
        ]
    );
    assert!(index_load(&raw, 0).is_empty());
}

#[test]
fn the_cover_keeps_the_entry_that_names_the_base() {
    let e = [(0, 1), (100, 2), (200, 3), (300, 4)];
    assert_eq!(index_cover(&e, 0), 0);
    assert_eq!(index_cover(&e, 99), 0);
    assert_eq!(index_cover(&e, 100), 1);
    assert_eq!(index_cover(&e, 250), 2);
    assert_eq!(index_cover(&e, 10_000), 3);
    assert_eq!(index_cover(&[], 5), 0);
}

/// `mut_gap_drops_line_at_base`, `mut_gap_serves_fragment`.
#[test]
fn a_gap_skips_a_fragment_only_when_the_first_byte_held_begins_no_line() {
    // Bytes were evicted and the first byte held begins no line: its fragment is dropped.
    assert!(gap_cuts(10, 100, false));
    // It begins a line (the evicted bytes ended on a newline): the line is served.
    assert!(!gap_cuts(10, 100, true));
    // The liveness partner: nothing evicted, nothing skipped.
    assert!(!gap_cuts(100, 100, false));
    assert!(!gap_cuts(150, 100, false));
}

/// `mut_cursor_duplicates`, `mut_cursor_skips_silently`, `mut_cursor_gap_off_by_one`.
#[test]
fn a_cursor_resumes_at_its_byte_or_says_what_was_lost() {
    // A ring holding [1000, 5000).
    let (base, end) = (1000, 5000);
    assert_eq!(cursor_resume(1000, base, end), Cursor::Next(1000));
    assert_eq!(cursor_resume(1001, base, end), Cursor::Next(1001));
    assert_eq!(cursor_resume(5000, base, end), Cursor::Next(5000));
    assert_eq!(
        cursor_resume(400, base, end),
        Cursor::Gap {
            lost: 600,
            next: 1000
        }
    );
    assert_eq!(
        cursor_resume(999, base, end),
        Cursor::Gap {
            lost: 1,
            next: 1000
        }
    );
    assert_eq!(
        cursor_resume(0, base, end),
        Cursor::Gap {
            lost: 1000,
            next: 1000
        }
    );
    assert_eq!(cursor_resume(5001, base, end), Cursor::Ahead);
    // A follower that resumes from what it was given loses and repeats nothing: every byte once.
    let mut at = 0;
    let mut seen = 0;
    let mut lost = 0;
    while at < end {
        match cursor_resume(at, base, end) {
            Cursor::Next(n) => {
                assert_eq!(n, at);
                let take = (end - n).min(700);
                seen += take;
                at = n + take;
            }
            Cursor::Gap { lost: l, next } => {
                lost += l;
                at = next;
            }
            Cursor::Ahead => panic!("a cursor inside the job's output was refused"),
        }
    }
    assert_eq!(seen + lost, end);
    assert_eq!(lost, base);
}

fn key<'a>(time: u64, name: &'a str, run: u64, offset: u64) -> Key<'a> {
    Key {
        time,
        name: name.as_bytes(),
        run,
        offset,
    }
}

/// `mut_merge_time_descending`, `mut_merge_ignores_run`.
#[test]
fn the_merge_orders_by_time_then_name_then_run_then_offset() {
    assert!(merge_lt(&key(1, "z", 9, 9), &key(2, "a", 1, 1)));
    assert!(!merge_lt(&key(2, "a", 1, 1), &key(1, "z", 9, 9)));
    assert!(merge_lt(&key(5, "api", 1, 9), &key(5, "web", 1, 0)));
    assert!(merge_lt(&key(5, "ap", 1, 9), &key(5, "api", 1, 0)));
    assert!(merge_lt(&key(5, "api", 1, 9), &key(5, "api", 2, 0)));
    assert!(!merge_lt(&key(5, "api", 2, 0), &key(5, "api", 1, 9)));
    assert!(merge_lt(&key(5, "api", 2, 0), &key(5, "api", 2, 1)));
    let k = key(5, "api", 2, 3);
    assert!(!merge_lt(&k, &k));
}

/// `mut_merge_pick_last`: a merge of four jobs' sorted lines emits all of them once, in the order, and
/// each job's own lines in its own order.
#[test]
fn a_merge_emits_every_line_once_in_order() {
    let names = ["api", "web", "api2", "db"];
    // Each job: lines at offsets 0, 10, 20... with non-decreasing times.
    let mut lines: Vec<Vec<(u64, u64)>> = Vec::new();
    let mut x = 12345u64;
    for _ in 0..names.len() {
        let mut t = 0;
        let mut v = Vec::new();
        for i in 0..50u64 {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            t += (x >> 33) % 3;
            v.push((t, i * 10));
        }
        lines.push(v);
    }
    let mut at = vec![0usize; names.len()];
    let mut out: Vec<(u64, usize, u64)> = Vec::new();
    loop {
        let live: Vec<usize> = (0..names.len())
            .filter(|&i| at[i] < lines[i].len())
            .collect();
        if live.is_empty() {
            break;
        }
        let heads: Vec<Key> = live
            .iter()
            .map(|&i| key(lines[i][at[i]].0, names[i], 1, lines[i][at[i]].1))
            .collect();
        let pick = live[merge_pick(&heads)];
        out.push((lines[pick][at[pick]].0, pick, lines[pick][at[pick]].1));
        at[pick] += 1;
    }
    assert_eq!(out.len(), names.len() * 50);
    // Sorted by (time, name): the order is the kernel's.
    for w in out.windows(2) {
        let a = key(w[0].0, names[w[0].1], 1, w[0].2);
        let b = key(w[1].0, names[w[1].1], 1, w[1].2);
        assert!(!merge_lt(&b, &a), "{w:?}");
    }
    // Each job's lines kept their own order.
    for (i, l) in lines.iter().enumerate() {
        let mine: Vec<u64> = out.iter().filter(|o| o.1 == i).map(|o| o.2).collect();
        let want: Vec<u64> = l.iter().map(|x| x.1).collect();
        assert_eq!(mine, want);
    }
}

/// LG10, `mut_last_demoted_unstarted`: a later run that never started demotes nothing; one that did demotes
/// exactly the runs before it.
#[test]
fn a_run_is_demoted_only_by_a_later_run_that_started() {
    assert!(!demoted_by(1, 2, false));
    assert!(demoted_by(1, 2, true));
    assert!(!demoted_by(2, 2, true));
    assert!(!demoted_by(3, 2, true));
}
