//! The log kernels (`execd_jobs::logs`), called as production calls them. Each test is red under the
//! `mut_*` feature named on it (`cargo test -p beyond-execd-jobs --features <mut> --test logs`), and Verus
//! proves the same properties for every input (`mise run verify:kernels`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use execd_jobs::logs::{
    AnswerEnd, CONTEXT_BYTES, CURSOR_BYTES, CURSOR_CHARS, ContextStep, Cursor, EXITED, GAP,
    INDEX_BYTES, INDEX_DENSE, INDEX_GAP_NS, INDEX_WAIT_NS, InsightStep, Key, LINE, LINE_MAX,
    LOADED_MAX, LOADED_POOL, LineIs, LongPart, NameStart, PIECE_MAX, PIECE_MIN, STARTED,
    TAIL_BYTES, after_read, answer_more, by_mark, context_keeps, context_step, cursor_before_loss,
    cursor_lists, cursor_resume, demoted_by, fragment_resume, gap_cuts, gap_upto, given, in_span,
    index_cover, index_from, index_load, index_push, insight_step, item_time, judged_mark, line_is,
    log_stamp, long_part, mark_advance, mark_raise, mark_restore, mark_take, may_omit, merge_lt,
    name_start, older_page, over_budget, page_ceil, page_cuts, page_holds, page_reads, part_end,
    read_piece, retain_admit, rewind_owes, search_stops, tail_holds, tail_reads, tail_start,
    time_ceil, time_floor, to_come, vanished_owes, window_owes,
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
    // Exactly the gap on: taken, however few the bytes (the liveness half; `mut_index_sparse_from_start`).
    assert!(index_push(&mut e, 1, 1_000 + INDEX_GAP_NS));
    assert!(index_push(&mut e, 2, 1_000 + 2 * INDEX_GAP_NS));
    assert!(!index_push(&mut e, 2, 1_000 + 9 * INDEX_GAP_NS));
    assert!(!index_push(&mut e, 1, 1_000 + 9 * INDEX_GAP_NS));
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

/// `mut_index_every_gap`, `mut_index_forgets_the_second`: a program printing two bytes every millisecond keeps
/// its index under the bound, a full index still times a slow trickle, and every read is indexed again once
/// eviction has emptied it.
#[test]
fn a_full_index_takes_fewer_entries_until_it_is_trimmed() {
    let window = (8 << 20) + (64 << 10);
    let step = 64 << 10;
    let bound = INDEX_DENSE as u64 + (window + step) / INDEX_BYTES + 1;
    let mut e = Vec::new();
    for i in 0..6_000_000u64 {
        index_push(&mut e, 2 * i, i * INDEX_GAP_NS);
        if (2 * i).is_multiple_of(step) {
            let k = index_cover(&e, (2 * i).saturating_sub(window));
            e.drain(..k);
            assert!(e.len() as u64 <= bound, "{} entries at read {i}", e.len());
        }
    }
    assert!(e.len() >= INDEX_DENSE);
    let (off, t) = e[e.len() - 1];
    assert!(!index_push(
        &mut e,
        off + INDEX_BYTES - 1,
        t + INDEX_WAIT_NS - 1
    ));
    assert!(index_push(&mut e, off + 1, t + INDEX_WAIT_NS));
    let (off, t) = e[e.len() - 1];
    assert!(index_push(&mut e, off + INDEX_BYTES, t + INDEX_GAP_NS));
    let (off, t) = e[e.len() - 1];
    let k = index_cover(&e, off);
    e.drain(..k);
    assert!(index_push(&mut e, off + 1, t + INDEX_GAP_NS));
}

/// `mut_index_load_thins`: a restart keeps every record the running server kept, however close together.
#[test]
fn a_restart_keeps_every_record_of_a_sorted_index() {
    let raw: Vec<(u64, u64)> = (0..100).map(|i| (i, 10 + i)).collect();
    assert_eq!(index_load(&raw, 100), raw);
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

fn key(time: u64, job: u64, pos: u64, rank: u8) -> Key {
    Key {
        time,
        job,
        pos,
        rank,
    }
}

/// `mut_merge_time_descending`, `mut_merge_ignores_run`.
#[test]
fn the_order_is_by_time_then_run_then_place_then_rank() {
    assert!(merge_lt(&key(1, 9, 9, EXITED), &key(2, 1, 1, STARTED)));
    assert!(!merge_lt(&key(2, 1, 1, STARTED), &key(1, 9, 9, EXITED)));
    assert!(merge_lt(&key(5, 1, 9, LINE), &key(5, 2, 0, LINE)));
    assert!(!merge_lt(&key(5, 2, 0, LINE), &key(5, 1, 9, LINE)));
    assert!(merge_lt(&key(5, 2, 0, LINE), &key(5, 2, 1, LINE)));
    assert!(merge_lt(&key(5, 2, 1, GAP), &key(5, 2, 1, LINE)));
    let k = key(5, 2, 3, LINE);
    assert!(!merge_lt(&k, &k));
}

/// LG13, LG14, `mut_log_stamp_follows_clock`, `mut_item_time_before_start`: stamps only rise whatever the clock
/// does, and no line is timed before its run was born.
#[test]
fn stamps_only_rise_and_no_line_precedes_its_run() {
    assert_eq!(log_stamp(100, 0), 100);
    assert_eq!(log_stamp(100, 100), 101);
    assert_eq!(log_stamp(50, 100), 101);
    assert_eq!(item_time(7, 10), 10);
    assert_eq!(item_time(12, 10), 12);
}

/// LG15, LG16, `mut_mark_follows_last`, `mut_cursor_omits_unsealed`, `mut_cursor_omits_pending`: a run left out
/// of a cursor resumes exactly, so "given" and "at or before the mark" are the same entries.
#[test]
fn p1_a_cursor_leaves_out_only_what_the_mark_answers_for() {
    let mark = key(10, 2, 40, LINE);
    assert!(given(&key(10, 2, 40, LINE), &mark));
    assert!(!given(&key(10, 2, 41, LINE), &mark));
    // A late entry does not take the mark back.
    assert_eq!(mark_advance(mark, key(9, 1, 0, LINE)), mark);
    assert_eq!(mark_advance(mark, key(11, 1, 0, LINE)), key(11, 1, 0, LINE));
    let (past, before) = (key(11, 1, 0, LINE), key(9, 1, 0, LINE));
    assert!(may_omit(true, true, None, mark));
    assert!(may_omit(true, true, Some(past), mark));
    assert!(!may_omit(true, true, Some(before), mark));
    assert!(!may_omit(false, true, None, mark));
    assert!(!may_omit(false, true, Some(past), mark));
}

/// LG17, `mut_cursor_lists_done`: of a thousand finished runs read to the end none is named, and of a thousand
/// read part of the way only as many as fit under `CURSOR_CHARS` (`mut_cursor_hints_unbounded`).
#[test]
fn p11_a_cursor_names_a_bounded_number_of_finished_runs() {
    let mark = key(10, 0, 0, LINE);
    let named = |next: Option<Key>, partial: bool, cost: u64| {
        let mut used = 100;
        let n = (0..1000)
            .filter(|_| {
                let l = cursor_lists(true, true, next, mark, partial, used, cost);
                used += if l { cost } else { 0 };
                l
            })
            .count() as u64;
        (n, used)
    };
    assert_eq!(named(None, true, 100).0, 0);
    assert_eq!(named(Some(key(11, 1, 0, LINE)), false, 100).0, 0);
    for cost in [1, 45, 150, 2000] {
        let (n, used) = named(Some(key(11, 1, 0, LINE)), true, cost);
        assert_eq!(n, ((CURSOR_BYTES - 100) / cost).min(1000), "as many as fit");
        assert!((4 * used).div_ceil(3) < CURSOR_CHARS);
    }
}

/// LG28, `mut_page_takes_open_line`, `mut_page_forgets_open_line`.
#[test]
fn p5_a_page_leaves_a_line_still_open_to_the_cursor() {
    assert!(page_holds(9, 10));
    assert!(!page_holds(10, 10));
    assert!(page_cuts(true, 0, u64::MAX));
    assert!(page_cuts(false, 100, 100 + INDEX_GAP_NS - 1));
    assert!(!page_cuts(false, 100, 100 + INDEX_GAP_NS));
}

/// LG18, LG19, `mut_tail_stops_when_full`, `mut_tail_start_past_oldest`.
#[test]
fn p4_a_tail_reads_every_run_that_could_be_newer_and_starts_at_its_oldest_line() {
    let oldest = key(10, 2, 40, LINE);
    assert!(tail_reads(false, oldest, key(1, 1, 0, LINE)));
    assert!(tail_reads(true, oldest, key(11, 1, 0, LINE)));
    assert!(!tail_reads(true, oldest, key(9, 1, 0, LINE)));
    let mark = tail_start(oldest);
    assert!(!given(&oldest, &mark));
    assert!(!given(&key(10, 2, 40, GAP), &mark));
    assert!(given(&key(10, 2, 39, LINE), &mark));
}

/// LG22, `mut_page_loses_the_gap`: every entry is either in the page back from a line or in the read from it.
#[test]
fn p5_a_page_back_and_the_read_from_it_partition_the_entries() {
    let oldest = key(10, 2, 40, LINE);
    let (mark, ceil) = (tail_start(oldest), page_ceil(oldest));
    for k in [
        key(10, 2, 39, LINE),
        key(10, 2, 40, STARTED),
        key(10, 2, 40, GAP),
        oldest,
        key(10, 2, 40, EXITED),
        key(10, 3, 0, STARTED),
    ] {
        assert_eq!(
            in_span(&k, &key(0, 0, 0, STARTED), Some(ceil)),
            given(&k, &mark),
            "{k:?}"
        );
    }
}

/// LG23, `mut_page_older_when_full`, `mut_page_never_older`.
#[test]
fn p5_a_page_says_there_is_an_older_one_only_when_there_is() {
    assert!(!older_page(0, 5, false));
    assert!(!older_page(5, 5, false));
    assert!(older_page(6, 5, false));
    assert!(older_page(2, 5, true));
}

/// LG24, `mut_since_excludes_its_time`, `mut_until_includes_its_time`, `mut_span_ignores_ceil`: the edges.
#[test]
fn p6_since_is_in_a_range_and_until_is_not() {
    let (a, b, c) = (100, 200, 300);
    let holds = |k: &Key, since, until| in_span(k, &time_floor(since), Some(time_ceil(until)));
    for k in [
        key(99, u64::MAX, u64::MAX, EXITED),
        key(100, 0, 0, STARTED),
        key(199, u64::MAX, u64::MAX, EXITED),
        key(200, 0, 0, STARTED),
        key(299, 1, 0, LINE),
        key(300, 0, 0, STARTED),
    ] {
        assert_eq!(holds(&k, a, b), (a..b).contains(&k.time), "{k:?}");
        assert_eq!(holds(&k, b, c), (b..c).contains(&k.time), "{k:?}");
    }
}

/// LG25, `mut_since_jumps_too_far`: nothing read at or after the time is before the offset.
#[test]
fn p6_a_read_since_a_time_begins_at_or_before_it() {
    let entries = [(0, 10), (50, 20), (90, 30), (120, 40)];
    assert_eq!(index_from(&entries, 5), 0);
    assert_eq!(index_from(&entries, 10), 0);
    assert_eq!(index_from(&entries, 11), 50);
    assert_eq!(index_from(&entries, 30), 90);
    assert_eq!(index_from(&entries, 41), u64::MAX);
    assert_eq!(index_from(&[], 1), u64::MAX);
}

/// LG26, LG27, `mut_vanished_run_silent`, `mut_rewind_always_gaps`.
#[test]
fn p3_a_gap_of_unknown_size_is_owed_only_when_something_was_lost() {
    assert!(vanished_owes(false));
    assert!(!vanished_owes(true));
    assert!(rewind_owes(1));
    assert!(!rewind_owes(0));
}

/// LG20, `mut_read_holds_every_run`.
#[test]
fn p23_a_read_holds_a_bounded_number_of_runs() {
    assert!(!over_budget(LOADED_MAX - 1));
    assert!(over_budget(LOADED_MAX));
}

/// LG41, `mut_read_piece_whole`: a read alone takes whole pieces; many reads of many runs share the pool; none
/// goes below the least.
#[test]
fn p23_what_all_reads_load_is_bounded() {
    let piece = |readers, runs| read_piece(LOADED_POOL, readers, runs);
    assert_eq!(piece(1, 1), PIECE_MAX);
    assert_eq!(piece(1, 32), PIECE_MAX);
    assert_eq!(piece(64, 16), PIECE_MIN);
    assert_eq!(piece(8, 16), 32 << 10);
    assert_eq!(piece(2, 1000), 64 << 10);
    assert_eq!(piece(u64::MAX, u64::MAX), PIECE_MIN);
    assert_eq!(piece(0, 0), PIECE_MAX);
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

/// LG12, `mut_tail_keeps_one_more`, `mut_tail_keeps_one_less`: of a merge, pushed through a queue that drops
/// its oldest while the kernel does not hold it, exactly the newest `n` are left (all of fewer).
#[test]
fn a_tail_keeps_exactly_the_newest_n() {
    for n in 1..6u64 {
        for total in 0..12u64 {
            let mut q = std::collections::VecDeque::new();
            for i in 0..total {
                q.push_back(i);
                while !q.is_empty() && !tail_holds(q.len() as u64 - 1, 0, n) {
                    q.pop_front();
                }
            }
            let want: Vec<u64> = (total.saturating_sub(n)..total).collect();
            assert_eq!(Vec::from(q), want, "n={n} total={total}");
        }
    }
    assert!(tail_holds(0, 0, u64::MAX));
    assert!(!tail_holds(u64::MAX, 0, u64::MAX));
}

/// LG12, `mut_tail_ignores_bytes`: the byte bound.
#[test]
fn a_tail_is_bounded_in_bytes() {
    assert!(tail_holds(3, TAIL_BYTES, 10));
    assert!(!tail_holds(3, TAIL_BYTES + 1, 10));
}

/// LG21, `mut_cursor_trusts_lost_times`: a run whose time index was refused is neither left out of a cursor nor
/// resumed by the mark when a cursor does not name it.
#[test]
fn p1_a_run_with_no_trusted_times_is_never_resumed_by_time() {
    let mark = key(10, 2, 40, LINE);
    assert!(by_mark(5, 5, true));
    assert!(!by_mark(6, 5, true));
    assert!(!by_mark(5, 5, false));
    assert!(!may_omit(true, false, None, mark));
    assert!(!may_omit(true, false, Some(key(11, 1, 0, LINE)), mark));
}

#[test]
fn a_search_stops_only_when_its_cursor_is_later() {
    assert!(search_stops(true, true));
    assert!(!search_stops(false, true));
    assert!(!search_stops(true, false), "asking on would not end");
}

/// `mut_mark_passes_the_unread`, `mut_logs_names_a_skipped_run`.
#[test]
fn the_mark_stays_under_what_may_still_come() {
    let mark = key(10, 2, 5, LINE);
    assert_eq!(judged_mark(mark, None), mark);
    assert_eq!(judged_mark(mark, Some(key(9, 1, 0, LINE))), mark);
    for f in [
        key(11, 1, 7, LINE),
        key(11, 1, 7, STARTED),
        key(11, 1, 0, STARTED),
        key(11, 0, 0, STARTED),
    ] {
        let r = judged_mark(mark, Some(f));
        assert!(merge_lt(&mark, &r) && merge_lt(&r, &f), "{r:?} for {f:?}");
    }
    assert!(!to_come(mark, Some(mark)));
    assert!(to_come(key(10, 2, 6, LINE), Some(mark)));
    assert!(to_come(mark, None));
    assert!(merge_lt(&mark, &after_read(mark)));
    assert!(merge_lt(&after_read(mark), &key(10, 2, 6, STARTED)));
}

#[test]
fn every_answer_ended_early_says_more() {
    assert!(!answer_more(AnswerEnd::Drained));
    for end in [AnswerEnd::Limit, AnswerEnd::Budget, AnswerEnd::Bytes] {
        assert!(answer_more(end), "{end:?}");
    }
}

/// The lines `context_step` gives over `matches`, the held ones cut by `context_keeps`.
fn with_context(matches: &[bool], n: u64) -> Vec<usize> {
    let (mut held, mut given, mut owed) = (Vec::new(), Vec::new(), 0);
    for (i, &m) in matches.iter().enumerate() {
        let (step, after) = context_step(m, owed, n);
        owed = after;
        match step {
            ContextStep::Open => {
                given.append(&mut held);
                given.push(i);
            }
            ContextStep::Give => given.push(i),
            ContextStep::Hold => {
                held.push(i);
                while !held.is_empty() && !context_keeps(held.len() as u64 - 1, 1, n) {
                    held.remove(0);
                }
            }
        }
    }
    given
}

/// Every stream of up to 10 lines and every context up to 3: exactly the lines near a match, each once.
#[test]
fn context_gives_the_lines_near_a_match_once_each() {
    for len in 0..=10usize {
        for bits in 0..1u32 << len {
            let m: Vec<bool> = (0..len).map(|i| bits >> i & 1 == 1).collect();
            for n in 0..=3usize {
                let want: Vec<usize> = (0..len)
                    .filter(|&i| (0..len).any(|j| m[j] && i.abs_diff(j) <= n))
                    .collect();
                assert_eq!(with_context(&m, n as u64), want, "{m:?} context {n}");
            }
        }
    }
}

#[test]
fn held_lines_are_bounded_in_bytes() {
    assert!(context_keeps(0, CONTEXT_BYTES, 50));
    assert!(!context_keeps(0, CONTEXT_BYTES + 1, 50));
}

/// `mut_page_drops_context`.
#[test]
fn a_page_reads_past_its_end_only_for_context_it_owes() {
    assert!(page_reads(false, 0));
    assert!(page_reads(true, 1));
    assert!(!page_reads(true, 0));
}

/// `mut_context_lead_by_own_place`.
#[test]
fn a_line_before_a_match_is_owed_with_the_match() {
    assert!(window_owes(true, false, true));
    assert!(!window_owes(true, true, false));
    assert!(window_owes(false, false, false));
    assert!(!window_owes(false, false, true));
}

/// `mut_part_cuts_a_character`.
#[test]
fn a_part_ends_between_characters() {
    let text = "ab\u{20ac}cd".as_bytes();
    assert_eq!(part_end(text, 4), 2, "the euro sign is at 2..5");
    assert_eq!(part_end(text, 5), 5);
    assert_eq!(part_end(&[0x80; 9], 6), 6, "no character to keep whole");
}

/// `mut_long_line_unbounded`, `mut_long_line_judged_early`.
#[test]
fn a_long_line_is_judged_whole_up_to_its_cap() {
    assert_eq!(line_is(LINE_MAX, true), LineIs::Whole);
    assert_eq!(line_is(LINE_MAX + 1, true), LineIs::TooLong);
    assert_eq!(line_is(LINE_MAX, false), LineIs::Unfinished);
}

/// `mut_cursor_passes_an_untold_gap`.
#[test]
fn a_cursor_stops_before_a_loss_it_has_not_told() {
    assert_eq!(cursor_before_loss(500, Some(100)), 100);
    assert_eq!(cursor_before_loss(50, Some(100)), 50);
    assert_eq!(cursor_before_loss(500, None), 500);
}

/// LG42, `mut_long_line_silent`.
#[test]
fn p10_a_search_counts_each_line_it_leaves_out_once() {
    assert_eq!(long_part(true, true, true), LongPart::Count);
    assert_eq!(long_part(true, true, false), LongPart::Drop);
    assert_eq!(long_part(false, true, true), LongPart::Read);
    assert_eq!(long_part(true, false, true), LongPart::Read);
}

/// `mut_gap_at_the_first_line_closed`.
#[test]
fn a_gap_ends_at_the_first_line_begun_after_it() {
    assert_eq!(gap_upto(100, None, Some(90)), 90);
    assert_eq!(gap_upto(100, Some(95), Some(90)), 90);
    assert_eq!(gap_upto(100, None, Some(120)), 100);
    assert_eq!(gap_upto(100, None, None), 100);
}

/// `mut_fragment_read_again`, `mut_fragment_forgets_seen`.
#[test]
fn the_rest_of_a_cut_line_is_read_once_and_remembered() {
    assert_eq!(fragment_resume(100, 900, true), (900, true));
    assert_eq!(fragment_resume(900, 100, false), (900, false));
}

/// LG43, `mut_insight_partial_looks_whole`.
#[test]
fn a_count_cut_short_is_never_called_whole() {
    assert_eq!(insight_step(true, false), InsightStep::Complete);
    assert_eq!(insight_step(true, true), InsightStep::Partial);
    assert_eq!(insight_step(false, false), InsightStep::Broken);
    assert_eq!(insight_step(false, true), InsightStep::Broken);
}
