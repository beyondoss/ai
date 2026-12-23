//! What a job's output needs to be read as a log (ADR 0005, L3, L7, L10): a name and a run, a time for every
//! read, a cursor that resumes exactly, and one order for the lines of several jobs. Pure functions, proven in
//! Verus; `execd::jobs` (the start), `execd::times` (the index) and the `logs` op call them, so no second copy
//! of a decision exists. What the properties say is in `README.md` (LG1 to LG9).
//!
//! | decision | what it fixes |
//! |---|---|
//! | [`name_start`] | a name is a job id's grammar; a running job already holds it (`409`); else one more than the name's high-water mark |
//! | [`mark_raise`], [`mark_take`], [`mark_restore`] | the high-water mark of a name's runs only rises: an issued run raises it, a take never lowers it, a restart restores it |
//! | [`retain_admit`] | a job's own retention is between the floor and the budget, or the start is refused |
//! | [`demoted_by`] | a name's last run stops being the last only once a later run has started |
//! | [`index_push`], [`index_load`], [`index_cover`] | the time index: offsets strictly increase, times never decrease, whatever was read before or after a restart |
//! | [`cursor_resume`] | where a read from a cursor starts: the next byte, a gap of exactly the evicted bytes, or a refusal |
//! | [`gap_cuts`] | a read after a gap skips a cut fragment only when the first byte held begins no line |
//! | [`merge_lt`] | one total order over `(time, run, place, rank)` for every entry, each run's own order kept |
//! | [`log_stamp`], [`item_time`] | runs' stamps only rise; no line is timed before its run was born |
//! | [`given`], [`mark_advance`], [`may_omit`], [`cursor_lists`] | what a cursor says was given, which runs it must name, and how many it names |
//! | [`by_mark`] | a run whose time index was refused is never resumed by time |
//! | [`tail_holds`], [`tail_reads`], [`tail_start`] | the newest `n` lines (at most [`TAIL_BYTES`] of text), which runs are read for them, and where a read of them starts |
//! | [`page_ceil`], [`older_page`] | a page back: the entries it holds, and whether there is an older one |
//! | [`time_floor`], [`time_ceil`], [`in_span`], [`index_from`] | the edges of a time range, and the offset a read of one begins at |
//! | [`page_holds`], [`page_cuts`] | what of a run still writing is left to the cursor, not to a page back |
//! | [`vanished_owes`], [`rewind_owes`] | when a gap of unknown size is owed: a run that is gone, a reader past a run's end |
//! | [`over_budget`] | how many runs' output a read holds at once |
//! | [`insight_step`] | whether a chart or a list of fields counted every line, or says it did not |
//! | [`long_part`] | a search leaves out a line over the cap and counts it once |
//! | [`read_piece`] | how much of a run one ring read takes, so that all reads together load a bounded amount |
//! | [`search_stops`], [`answer_more`] | when a search whose time budget is spent may end its answer, and that every answer ended early says so |
//! | [`context_step`], [`context_keeps`] | which lines around a match are given, each once, and what the held lines may take |
//! | [`page_reads`] | what a page back reads past its end: only the context of its own matches |

use vstd::prelude::*;

verus! {

// ---------------------------------------------------------------------------------------------
// A job's name and run.
// ---------------------------------------------------------------------------------------------

/// What a start that carries a `name` is told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NameStart {
    /// The name is not 1 to 64 bytes of `[0-9a-z_-]` (`400`).
    Bad,
    /// A running job of the scope holds the name (`409`).
    Taken,
    /// The job is this run of the name: 1 for a first, then one more than the last.
    Run(u64),
}

/// LG1, LG2, LG2-live: a start's `name`, given whether it is a valid name, whether a running job of the same
/// scope holds it, and the name's high-water mark in the scope: the greatest run ever issued for it, held or
/// not (0: none), which only [`mark_raise`], [`mark_take`] and [`mark_restore`] move, and only upward.
///
/// - LG1: an invalid name is `Bad`, a held name is `Taken`, and neither ever becomes a run.
/// - LG2: the run is exactly one more than the high-water mark, so a `(scope, name, run)` is never issued
///   twice, whatever was removed, swept or restarted since (LG2-mark: the mark is monotonic).
/// - LG2-live (the completeness half of LG1): a valid name no running job holds always gets its run, so a
///   refusal clears once the holder has ended.
pub fn name_start(valid: bool, held: bool, mark: u64) -> (r: NameStart)
    ensures
        !valid ==> r == NameStart::Bad,
        valid && (held || mark == u64::MAX) ==> r == NameStart::Taken,
        valid && !held && mark < u64::MAX ==> r == NameStart::Run((mark + 1) as u64),
{
    if !valid && !cfg!(feature = "mut_name_bad_accepted") {
        return NameStart::Bad;
    }
    if (held && !cfg!(feature = "mut_name_held_admitted")) || mark == u64::MAX {
        return NameStart::Taken;
    }
    if cfg!(feature = "mut_name_run_reused") {
        return NameStart::Run(if mark == 0 { 1 } else { mark });
    }
    NameStart::Run(mark + 1)
}

/// LG2-mark: a run of the name exists (it was issued, or a restart found it): the mark is the greater of the
/// two, so it never falls and never trails a run that exists.
pub fn mark_raise(mark: u64, run: u64) -> (r: u64)
    ensures
        r >= mark,
        r >= run,
        r == mark || r == run,
{
    if run > mark { run } else { mark }
}

/// LG2-mark: a run of the name leaves the table (a client's remove, the retention sweep), `held_last` being
/// the greatest run the table still holds (0: none). The mark is what it was: a take never lowers it, so the
/// name's next run is not one that was issued before.
pub fn mark_take(mark: u64, held_last: u64) -> (r: u64)
    ensures
        r == mark,
{
    if cfg!(feature = "mut_mark_take_lowers") {
        return held_last;
    }
    mark
}

/// LG2-mark: a restart reads the mark the ledger kept (`saved`, which outlives the rows of removed jobs) and the
/// greatest run of the name among the rows it holds. The mark it continues from is at least both, so a restart
/// never forgets a run that was removed before it.
pub fn mark_restore(saved: u64, row_run: u64) -> (r: u64)
    ensures
        r >= saved,
        r >= row_run,
        r == saved || r == row_run,
{
    if cfg!(feature = "mut_mark_restart_forgets") {
        return row_run;
    }
    if row_run > saved { row_run } else { saved }
}

/// LG3, LG3-live: whether a start's `retain_bytes` is taken: at least the floor (the server's own retention) and
/// at most the cap (the ended-jobs byte budget), and every such value is.
pub fn retain_admit(want: u64, floor: u64, cap: u64) -> (r: bool)
    ensures
        r <==> (floor <= want && want <= cap),
{
    if cfg!(feature = "mut_retain_below_floor") {
        return want <= cap;
    }
    if cfg!(feature = "mut_retain_over_cap") {
        return floor <= want;
    }
    floor <= want && want <= cap
}

/// LG10: whether a run of a name stops being the name's last (ADR 0005, L10) when a later run `new_run` is
/// admitted: only once that run has really started (`new_started`: its process exists), and only a run before it.
/// A start that fails after admission never started, so the run before it stays the last and keeps its output.
pub fn demoted_by(old_run: u64, new_run: u64, new_started: bool) -> (r: bool)
    ensures
        r <==> (new_started && old_run < new_run),
{
    if cfg!(feature = "mut_last_demoted_unstarted") {
        return old_run < new_run;
    }
    new_started && old_run < new_run
}

// ---------------------------------------------------------------------------------------------
// The time index: (ring offset, unix ns) for the reads the tail made.
// ---------------------------------------------------------------------------------------------

/// A read within this many ns of the last indexed one shares its entry.
pub const INDEX_GAP_NS: u64 = 1_000_000;

/// The entries (1 MiB of them) an index holds before it takes fewer: below this, every read [`INDEX_GAP_NS`] on.
pub const INDEX_DENSE: usize = 65_536;

/// At [`INDEX_DENSE`] entries and over, a later read takes one only once this many bytes have been read since
/// the last ...
pub const INDEX_BYTES: u64 = 64;

/// ... or this many ns have passed.
pub const INDEX_WAIT_NS: u64 = 1_000_000_000;

/// The index is sorted: offsets strictly increase and times never decrease.
pub open spec fn index_wf(s: Seq<(u64, u64)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < s.len() ==> (#[trigger] s[i]).0 < (#[trigger] s[j]).0 && s[i].1 <= s[j].1
}

/// Whether a read at `off` at time `ns` takes a new entry after `last`, the last of `len`.
pub open spec fn index_takes(len: int, last: (u64, u64), off: u64, ns: u64) -> bool {
    off > last.0 && ns >= last.1 && ns - last.1 >= INDEX_GAP_NS && (len < INDEX_DENSE || off - last.0 >= INDEX_BYTES
        || ns - last.1 >= INDEX_WAIT_NS)
}

/// LG4, LG4-live: the tail read the bytes at ring offset `off` at time `ns`. The entry is appended exactly when
/// the index is empty or the read is a later offset, no earlier in time, at least [`INDEX_GAP_NS`] after the
/// last entry, and, once the index holds [`INDEX_DENSE`] entries, [`INDEX_BYTES`] of output or
/// [`INDEX_WAIT_NS`] on from it (LG4-live: such a read is never dropped). So a line's time, that of the entry
/// that covers it, is early by under [`INDEX_GAP_NS`] while the index is under [`INDEX_DENSE`] entries and by
/// under [`INDEX_WAIT_NS`] otherwise. Every entry taken past [`INDEX_DENSE`] is [`INDEX_BYTES`] or
/// [`INDEX_WAIT_NS`] on from the one before, so an index trimmed to a window of `w` bytes holds at most
/// `INDEX_DENSE + w / INDEX_BYTES` entries and one for each second in which fewer than [`INDEX_BYTES`] were
/// read. The index stays sorted whatever `off` and `ns` are, so a replay after a restart (an offset already
/// indexed) and a clock stepped back are both no-ops, never an entry out of order.
pub fn index_push(entries: &mut Vec<(u64, u64)>, off: u64, ns: u64) -> (pushed: bool)
    requires
        index_wf(old(entries)@),
    ensures
        index_wf(final(entries)@),
        pushed ==> final(entries)@ == old(entries)@.push((off, ns)),
        !pushed ==> final(entries)@ == old(entries)@,
        pushed <==> (old(entries)@.len() == 0 || index_takes(old(entries)@.len() as int,
            old(entries)@[old(entries)@.len() - 1], off, ns)),
        // Bounded: past the dense entries, only a read well on from the last takes one.
        pushed && old(entries)@.len() >= INDEX_DENSE ==> off - old(entries)@[old(entries)@.len() - 1].0 >= INDEX_BYTES
            || ns - old(entries)@[old(entries)@.len() - 1].1 >= INDEX_WAIT_NS,
        // Precise: a later read that takes none is this close to the entry that covers it.
        !pushed && off > old(entries)@[old(entries)@.len() - 1].0 && ns >= old(entries)@[old(entries)@.len() - 1].1
            ==> ns - old(entries)@[old(entries)@.len() - 1].1 < (if old(entries)@.len() < INDEX_DENSE {
            INDEX_GAP_NS
        } else {
            INDEX_WAIT_NS
        }),
{
    let n = entries.len();
    let take = if n == 0 {
        true
    } else {
        let last = entries[n - 1];
        if cfg!(feature = "mut_index_offsets_not_strict") {
            off >= last.0 && ns >= last.1 && ns - last.1 >= INDEX_GAP_NS
        } else if cfg!(feature = "mut_index_time_may_decrease") {
            off > last.0
        } else if cfg!(feature = "mut_index_every_gap") {
            off > last.0 && ns >= last.1 && ns - last.1 >= INDEX_GAP_NS
        } else if cfg!(feature = "mut_index_sparse_from_start") {
            off > last.0 && ns >= last.1 && ns - last.1 >= INDEX_GAP_NS && (off - last.0 >= INDEX_BYTES || ns
                - last.1 >= INDEX_WAIT_NS)
        } else if cfg!(feature = "mut_index_forgets_the_second") {
            off > last.0 && ns >= last.1 && ns - last.1 >= INDEX_GAP_NS && (n < INDEX_DENSE || off - last.0
                >= INDEX_BYTES)
        } else {
            off > last.0 && ns >= last.1 && ns - last.1 >= INDEX_GAP_NS && (n < INDEX_DENSE || off - last.0
                >= INDEX_BYTES || ns - last.1 >= INDEX_WAIT_NS)
        }
    };
    if take {
        entries.push((off, ns));
        proof {
            assert forall|i: int, j: int| 0 <= i < j < entries@.len() implies (#[trigger] entries@[i]).0 < (#[trigger] entries@[j]).0
                && entries@[i].1 <= entries@[j].1 by {
                if j == n as int && i < n as int - 1 {
                    assert(old(entries)@[i].0 < old(entries)@[n as int - 1].0);
                }
            }
        }
    }
    take
}

/// LG5, LG5-live: the index a restarted execd continues is the file's records that keep it sorted, cut at
/// `end`, the ring's end after recovery (a record of a read whose bytes were not recovered names an offset the
/// ring has not got, and the read that returns them indexes it again). Sorted, whatever the file held (a torn
/// tail, a repeated record, a clock that stepped back), and nothing at or past `end`; and a file that is sorted
/// and inside the ring comes back whole, so no line's time changes at a restart.
pub fn index_load(raw: &[(u64, u64)], end: u64) -> (r: Vec<(u64, u64)>)
    ensures
        index_wf(r@),
        forall|i: int| 0 <= i < r@.len() ==> (#[trigger] r@[i]).0 < end,
        index_wf(raw@) && (forall|i: int| 0 <= i < raw@.len() ==> (#[trigger] raw@[i]).0 < end) ==> r@ == raw@,
{
    let mut r: Vec<(u64, u64)> = Vec::new();
    let mut i = 0;
    let ghost whole = index_wf(raw@) && (forall|i: int| 0 <= i < raw@.len() ==> (#[trigger] raw@[i]).0 < end);
    while i < raw.len()
        invariant
            i <= raw@.len(),
            index_wf(r@),
            forall|k: int| 0 <= k < r@.len() ==> (#[trigger] r@[k]).0 < end,
            whole == (index_wf(raw@) && (forall|i: int| 0 <= i < raw@.len() ==> (#[trigger] raw@[i]).0 < end)),
            whole ==> r@ == raw@.subrange(0, i as int),
        decreases raw@.len() - i,
    {
        let e = raw[i];
        proof {
            if whole && i > 0 {
                assert(raw@[i - 1].0 < raw@[i as int].0);
            }
        }
        if cfg!(feature = "mut_index_load_thins") {
            if e.0 < end {
                index_push(&mut r, e.0, e.1);
            }
        } else if (e.0 < end || cfg!(feature = "mut_index_load_keeps_past_end")) && (r.len() == 0 || (e.0 > r[r.len()
            - 1].0 && e.1 >= r[r.len() - 1].1)) {
            let ghost before = r@;
            r.push(e);
            proof {
                assert forall|a: int, b: int| 0 <= a < b < r@.len() implies (#[trigger] r@[a]).0 < (#[trigger] r@[b]).0
                    && r@[a].1 <= r@[b].1 by {
                    if b == before.len() && a < before.len() - 1 {
                        assert(before[a].0 < before[before.len() - 1].0);
                    }
                }
            }
        }
        i += 1;
        proof {
            if whole {
                assert(r@ =~= raw@.subrange(0, i as int));
            }
        }
    }
    proof {
        if whole {
            assert(raw@.subrange(0, raw@.len() as int) =~= raw@);
        }
    }
    r
}

/// LG6: how many leading entries a ring that now starts at `base` no longer needs: all but the one that
/// covers `base` (the last entry at or below it), so every offset the ring holds still has its entry.
pub fn index_cover(entries: &[(u64, u64)], base: u64) -> (k: usize)
    requires
        index_wf(entries@),
    ensures
        k == 0 || k < entries@.len(),
        forall|i: int| 0 <= i < k ==> (#[trigger] entries@[i + 1]).0 <= base,
        k + 1 >= entries@.len() || entries@[k as int + 1].0 > base,
{
    let mut k: usize = 0;
    while entries.len() - k > 1
        && (entries[k + 1].0 <= base || (cfg!(feature = "mut_index_cover_overdrops") && entries[k + 1].0 <= base.saturating_add(1)))
        invariant
            k <= entries@.len(),
            k == 0 || k < entries@.len(),
            index_wf(entries@),
            forall|i: int| 0 <= i < k ==> (#[trigger] entries@[i + 1]).0 <= base,
        decreases entries@.len() - k,
    {
        k += 1;
    }
    k
}

// ---------------------------------------------------------------------------------------------
// The cursor: where a read that names an offset resumes.
// ---------------------------------------------------------------------------------------------

/// Where a read from a cursor starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cursor {
    /// The cursor's byte is held: read from it.
    Next(u64),
    /// The ring evicted `lost` bytes the cursor had not read: say so, then read from `next`.
    Gap { lost: u64, next: u64 },
    /// The cursor is past the end of what the job wrote: not a position of this job (`409`).
    Ahead,
}

/// LG7, LG7-live: a cursor at `at`, for a ring holding `[base, end)`.
///
/// - LG7: a cursor in the window answers its own byte (no byte skipped, none repeated); one below `base`
///   answers a gap of exactly the bytes between it and the oldest byte held (never silent, never larger or
///   smaller) and then that oldest byte; one past `end` is refused.
/// - LG7-live (the completeness half of the refusal): a cursor at or below `end` is never refused, so a reader
///   that resumes from where it stopped always gets bytes or a gap.
pub fn cursor_resume(at: u64, base: u64, end: u64) -> (c: Cursor)
    requires
        base <= end,
    ensures
        at < base ==> c == (Cursor::Gap { lost: (base - at) as u64, next: base }),
        base <= at <= end ==> c == Cursor::Next(at),
        at > end ==> c == Cursor::Ahead,
{
    if at > end {
        return Cursor::Ahead;
    }
    if at >= base {
        if cfg!(feature = "mut_cursor_duplicates") && at > base {
            return Cursor::Next(at - 1);
        }
        return Cursor::Next(at);
    }
    if cfg!(feature = "mut_cursor_skips_silently") {
        return Cursor::Next(base);
    }
    if cfg!(feature = "mut_cursor_gap_off_by_one") {
        return Cursor::Gap { lost: base - at + 1, next: base };
    }
    Cursor::Gap { lost: base - at, next: base }
}

/// LG11, LG11-live: a stream's reader was at `at` and the ring now begins at `next` (`at < next`: bytes of it
/// were evicted). `starts_line`: the ring knows the first byte it holds of the stream begins a line (the
/// evicted bytes of the stream ended on a newline, or it had none). The reader skips to the next newline
/// exactly when bytes were evicted and the first byte held does not begin a line: the fragment of the line that
/// was cut is dropped and nothing else is.
///
/// - LG11: a line that begins at the first byte held is served (never dropped), and a fragment is never served
///   as a line.
/// - LG11-live (the completeness half): a reader that lost no bytes, or whose first byte held begins a line,
///   never skips.
pub fn gap_cuts(at: u64, next: u64, starts_line: bool) -> (r: bool)
    ensures
        r <==> (at < next && !starts_line),
{
    if cfg!(feature = "mut_gap_drops_line_at_base") {
        return at < next;
    }
    if cfg!(feature = "mut_gap_serves_fragment") {
        return false;
    }
    at < next && !starts_line
}

// ---------------------------------------------------------------------------------------------
// The one order: every entry of a read has a key, and a read is the entries in key order.
// ---------------------------------------------------------------------------------------------

/// A key's rank among entries at one time, job and place: a run's start, a gap before the line it was lost
/// before, the line, the run's end.
pub const STARTED: u8 = 0;

pub const GAP: u8 = 1;

pub const LINE: u8 = 2;

pub const EXITED: u8 = 3;

/// An entry's place: when (`t`), which run (`job`: the stamp it was born with, unique), where in the run's
/// output (`pos`) and what it is (`rank`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Key {
    pub time: u64,
    pub job: u64,
    pub pos: u64,
    pub rank: u8,
}

pub open spec fn key_lt(a: Key, b: Key) -> bool {
    a.time < b.time || (a.time == b.time && (a.job < b.job || (a.job == b.job && (a.pos < b.pos
        || (a.pos == b.pos && a.rank < b.rank)))))
}

/// LG8: the order is total and strict.
pub proof fn lemma_key_order(a: Key, b: Key, c: Key)
    ensures
        !key_lt(a, a),
        key_lt(a, b) ==> !key_lt(b, a),
        key_lt(a, b) && key_lt(b, c) ==> key_lt(a, c),
        a == b || key_lt(a, b) || key_lt(b, a),
{
}

/// LG9: one run's lines in the order it wrote them (place up, time not down, which LG4 and [`item_time`]
/// guarantee) are in the order: a read never reorders a run's own output.
pub proof fn lemma_job_order(a: Key, b: Key)
    requires
        a.job == b.job,
        a.pos < b.pos,
        a.time <= b.time,
    ensures
        key_lt(a, b),
{
}

/// LG8: whether `a` sorts before `b`.
pub fn merge_lt(a: &Key, b: &Key) -> (r: bool)
    ensures
        r == key_lt(*a, *b),
{
    if cfg!(feature = "mut_merge_time_descending") && a.time != b.time {
        return a.time > b.time;
    }
    if a.time != b.time {
        return a.time < b.time;
    }
    if a.job != b.job && !cfg!(feature = "mut_merge_ignores_run") {
        return a.job < b.job;
    }
    if a.pos != b.pos {
        return a.pos < b.pos;
    }
    a.rank < b.rank
}

// ---------------------------------------------------------------------------------------------
// The stamps: when a run was born and ended, and when a line happened.
// ---------------------------------------------------------------------------------------------

/// LG13: the stamp of a run born or ended at `now`, after `last`: never at or before an earlier stamp, so two
/// runs never share one and a clock stepped back does not put a restart before the crash it follows.
pub fn log_stamp(now: u64, last: u64) -> (r: u64)
    ensures
        r >= now,
        last < u64::MAX ==> r > last,
        r == now || r == last + 1 || (last == u64::MAX && r == last),
{
    if cfg!(feature = "mut_log_stamp_follows_clock") {
        return now;
    }
    let next = last.saturating_add(1);
    if now > next { now } else { next }
}

/// LG14: a line's time: when its bytes were read, and never before its run was born, so a run's start sorts
/// before its lines.
pub fn item_time(read: u64, born: u64) -> (r: u64)
    ensures
        r >= born,
        r >= read,
        r == read || r == born,
{
    if cfg!(feature = "mut_item_time_before_start") {
        return read;
    }
    if read > born { read } else { born }
}

// ---------------------------------------------------------------------------------------------
// The cursor: "every entry up to `mark` was given", and an entry only for a run that differs from that.
// ---------------------------------------------------------------------------------------------

/// LG15: whether an entry at `k` is one a cursor with `mark` says was given.
pub fn given(k: &Key, mark: &Key) -> (r: bool)
    ensures
        r <==> !key_lt(*mark, *k),
{
    !merge_lt(mark, k)
}

/// LG15: the mark once an entry at `k` was given: the greater of the two. It never goes back, so an entry
/// given late (a line that ended after later ones were read) gives nothing back.
pub fn mark_advance(mark: Key, k: Key) -> (r: Key)
    ensures
        r == mark || r == k,
        !key_lt(r, mark),
        !key_lt(r, k),
{
    if cfg!(feature = "mut_mark_follows_last") {
        return k;
    }
    if merge_lt(&mark, &k) { k } else { mark }
}

/// LG21: whether a run the cursor does not name is resumed from the mark: it was born by `seen`, and its times
/// can be trusted against the mark (`timed`). A run whose time index the disk refused is timed otherwise after a
/// restart, so what is "at or before the mark" of it is not what was given: it is read from the start of its
/// ring, which may repeat entries and never skips one. (The read that does so names it, so it repeats once.)
pub fn by_mark(born: u64, seen: u64, timed: bool) -> (r: bool)
    ensures
        r <==> (born <= seen && timed),
{
    if cfg!(feature = "mut_cursor_trusts_lost_times") {
        return born <= seen;
    }
    born <= seen && timed
}

pub open spec fn omits(sealed: bool, timed: bool, next: Option<Key>, mark: Key) -> bool {
    sealed && timed && match next {
        Some(k) => key_lt(mark, k),
        None => true,
    }
}

/// LG43: the mark a cursor carries, `mark` being that of the last entry given: every entry at or before it was
/// judged, given or rejected. It passes a rejected line by the rule of a given one, only when every run in the
/// merge is past it: it stays under `frontier`, the first key any run may still have an entry at (`None`: no
/// run has one to come), and never goes back.
pub fn judged_mark(mark: Key, frontier: Option<Key>) -> (r: Key)
    ensures
        !key_lt(r, mark),
        match frontier {
            Some(f) => if key_lt(mark, f) {
                key_lt(r, f)
            } else {
                r == mark
            },
            None => r == mark,
        },
{
    let Some(f) = frontier else {
        return mark;
    };
    if !merge_lt(&mark, &f) {
        return mark;
    }
    if cfg!(feature = "mut_mark_passes_the_unread") {
        return f;
    }
    // The key just before `f`: nothing lies between them, so it is at or after `mark`.
    if f.rank > 0 {
        Key { rank: f.rank - 1, ..f }
    } else if f.pos > 0 {
        Key { pos: f.pos - 1, rank: u8::MAX, ..f }
    } else if f.job > 0 {
        Key { time: f.time, job: f.job - 1, pos: u64::MAX, rank: u8::MAX }
    } else {
        Key { time: f.time - 1, job: u64::MAX, pos: u64::MAX, rank: u8::MAX }
    }
}

/// LG43: whether a line at `k` of a run resumed by the mark `after` (`None`: not resumed by it) is still to
/// come. One at or before the mark was judged: it is read again and holds nothing.
pub fn to_come(k: Key, after: Option<Key>) -> (r: bool)
    ensures
        r <==> match after {
            Some(m) => key_lt(m, k),
            None => true,
        },
{
    if cfg!(feature = "mut_logs_names_a_skipped_run") {
        return true;
    }
    match after {
        Some(m) => merge_lt(&m, &k),
        None => true,
    }
}

/// A key after `bound` and at or before every key after it that an unread entry can have: what a run that has
/// been read to `bound` can still give sorts from here. (Entries differ in `pos` at least, so the raised rank
/// stays below all of them.)
pub fn after_read(bound: Key) -> (r: Key)
    ensures
        bound.rank < u8::MAX ==> key_lt(bound, r) && r == (Key { rank: (bound.rank + 1) as u8, ..bound }),
        bound.rank == u8::MAX ==> r == bound,
{
    if bound.rank < u8::MAX { Key { rank: bound.rank + 1, ..bound } } else { bound }
}

/// LG16: whether a cursor may leave a run out: the run can write nothing more (`sealed`), its times can be
/// trusted (`timed`, LG21), and the first entry of it not yet given (`next`, or none) is past the mark.
pub fn may_omit(sealed: bool, timed: bool, next: Option<Key>, mark: Key) -> (r: bool)
    ensures
        r <==> omits(sealed, timed, next, mark),
{
    if cfg!(feature = "mut_cursor_omits_unsealed") {
        return match next {
            Some(k) => merge_lt(&mark, &k),
            None => true,
        };
    }
    if cfg!(feature = "mut_cursor_omits_pending") {
        return sealed;
    }
    sealed && (timed || cfg!(feature = "mut_cursor_trusts_lost_times")) && match next {
        Some(k) => merge_lt(&mark, &k),
        None => true,
    }
}

/// LG16: a run a cursor leaves out resumes exactly. `items` are the keys of its entries in the run's own
/// order, `given_set` those the reader was given, `next` the first it was not. All given are at or before the
/// mark and the run may be omitted, so "given" and "at or before the mark" are the same entries: the next read
/// gives each of the others once and none of these again.
pub proof fn lemma_omitted_run_resumes_exactly(items: Seq<Key>, given_set: Set<int>, next: int, mark: Key)
    requires
        forall|i: int, j: int| 0 <= i < j < items.len() ==> key_lt(#[trigger] items[i], #[trigger] items[j]),
        forall|i: int| given_set.contains(i) ==> 0 <= i < items.len() && !key_lt(mark, #[trigger] items[i]),
        0 <= next <= items.len(),
        forall|i: int| 0 <= i < next ==> given_set.contains(i),
        next < items.len() ==> !given_set.contains(next) && key_lt(mark, items[next]),
    ensures
        forall|i: int| 0 <= i < items.len() ==> (given_set.contains(i) <==> !key_lt(mark, #[trigger] items[i])),
{
    assert forall|i: int| 0 <= i < items.len() implies (given_set.contains(i) <==> !key_lt(mark, #[trigger] items[i])) by {
        if i > next {
            lemma_key_order(mark, items[next], items[i]);
            assert(key_lt(items[next], items[i]));
        }
    }
}

/// A cursor's text is under this many characters, unless the runs it may not leave out alone are more.
pub const CURSOR_CHARS: u64 = 2048;

/// The most bytes of a cursor's JSON: its base64 is under [`CURSOR_CHARS`].
pub const CURSOR_BYTES: u64 = 1535;

pub open spec fn lists(sealed: bool, timed: bool, next: Option<Key>, mark: Key, partial: bool, used: u64, cost: u64) -> bool {
    !omits(sealed, timed, next, mark) || (partial && next is Some && used + cost <= CURSOR_BYTES)
}

/// LG17: whether a cursor names a run: one it may not leave out, or a finished run read part of the way
/// (`partial`), whose offsets save reading its output from the start, when its entry (`cost` bytes) still fits
/// after the `used` ones. The runs that may not be left out are counted into `used` first.
pub fn cursor_lists(sealed: bool, timed: bool, next: Option<Key>, mark: Key, partial: bool, used: u64, cost: u64) -> (r: bool)
    ensures
        r <==> lists(sealed, timed, next, mark, partial, used, cost),
{
    if cfg!(feature = "mut_cursor_lists_done") {
        return true;
    }
    let fits = used <= CURSOR_BYTES && cost <= CURSOR_BYTES - used;
    !may_omit(sealed, timed, next, mark) || (partial && next.is_some()
        && (fits || cfg!(feature = "mut_cursor_hints_unbounded")))
}

/// The bytes a cursor holds after `used` ones, hints of `costs` offered in order and taken while they fit.
pub open spec fn hinted(used: int, costs: Seq<u64>) -> int
    decreases costs.len(),
{
    if costs.len() == 0 {
        used
    } else {
        let u = hinted(used, costs.drop_last());
        if u + costs.last() <= CURSOR_BYTES {
            u + costs.last()
        } else {
            u
        }
    }
}

/// LG17: however many finished runs are offered, hints never take a cursor past [`CURSOR_BYTES`], so its text
/// stays under [`CURSOR_CHARS`] whenever the runs it must name do: its size is bounded by the runs still open.
pub proof fn lemma_cursor_bounded(used: int, costs: Seq<u64>)
    requires
        0 <= used,
    ensures
        used <= hinted(used, costs),
        used <= CURSOR_BYTES ==> hinted(used, costs) <= CURSOR_BYTES && (4 * hinted(used, costs) + 2) / 3 < CURSOR_CHARS,
        used > CURSOR_BYTES ==> hinted(used, costs) == used,
    decreases costs.len(),
{
    if costs.len() > 0 {
        lemma_cursor_bounded(used, costs.drop_last());
    }
}

// ---------------------------------------------------------------------------------------------
// The tail: where a read of the newest lines starts.
// ---------------------------------------------------------------------------------------------

/// The most a tail's entries take, in bytes as they are written. Far above a part of a long line, even one written
/// as escapes (six bytes a byte), so the newest line is always kept.
pub const TAIL_BYTES: u64 = 1_048_576;

/// LG12, LG12-live: whether a tail of `n` holds a line that `after` newer lines follow, `bytes` being its text
/// and theirs: fewer than `n` lines are newer and the text is within [`TAIL_BYTES`].
pub fn tail_holds(after: u64, bytes: u64, n: u64) -> (r: bool)
    ensures
        r <==> (after < n && bytes <= TAIL_BYTES),
{
    if cfg!(feature = "mut_tail_keeps_one_more") {
        return after <= n && bytes <= TAIL_BYTES;
    }
    if cfg!(feature = "mut_tail_keeps_one_less") {
        return n > 0 && after < n - 1 && bytes <= TAIL_BYTES;
    }
    if cfg!(feature = "mut_tail_ignores_bytes") {
        return after < n;
    }
    after < n && bytes <= TAIL_BYTES
}

/// LG18, LG18-live: whether a tail still reads a run whose unread lines are all below `bound`: it does while it
/// has room (`!full`), and after that only when such a line could be newer than the oldest one it holds.
pub fn tail_reads(full: bool, oldest: Key, bound: Key) -> (r: bool)
    ensures
        r <==> (!full || key_lt(oldest, bound)),
{
    if cfg!(feature = "mut_tail_stops_when_full") {
        return !full;
    }
    !full || merge_lt(&oldest, &bound)
}

/// LG19: the mark a full tail reads on from: given exactly what sorts before its oldest line's start, so the
/// line and a gap just before it are still to give.
pub fn tail_start(oldest: Key) -> (r: Key)
    requires
        oldest.rank == LINE,
    ensures
        r == (Key { rank: STARTED, ..oldest }),
{
    if cfg!(feature = "mut_tail_start_past_oldest") {
        return oldest;
    }
    Key { rank: STARTED, ..oldest }
}

// ---------------------------------------------------------------------------------------------
// Scrolling back and time ranges: a read of the entries between two keys.
// ---------------------------------------------------------------------------------------------

/// LG22: where the page that begins at the line `oldest` ends for the page before it (`before`): an entry is in
/// the older page exactly when the read from [`tail_start`] does not give it. So the two share no entry and miss
/// none, and a gap lost just before the oldest line stays with the line.
pub fn page_ceil(oldest: Key) -> (r: Key)
    requires
        oldest.rank == LINE,
    ensures
        forall|k: Key| #[trigger] key_lt(k, r) <==> !key_lt(Key { rank: STARTED, ..oldest }, k),
{
    if cfg!(feature = "mut_page_loses_the_gap") {
        return Key { rank: STARTED, ..oldest };
    }
    Key { rank: GAP, ..oldest }
}

/// LG23, LG23-live: whether there are lines older than a page of at most `n`: the search for `n + 1` of them
/// found that many, or the byte bound cut it (`cut`). `false` says the page reaches the oldest line kept, and
/// every entry down to there is in it (`before` is null).
pub fn older_page(found: u64, n: u64, cut: bool) -> (r: bool)
    ensures
        r <==> (cut || found > n),
{
    if cfg!(feature = "mut_page_older_when_full") {
        return cut || found >= n;
    }
    if cfg!(feature = "mut_page_never_older") {
        return cut;
    }
    cut || found > n
}

/// LG24: the mark of a read `since` a time: it says every entry before that time was given, so the time itself
/// is included.
pub fn time_floor(since: u64) -> (r: Key)
    requires
        since > 0,
    ensures
        forall|k: Key| !(#[trigger] key_lt(r, k)) <==> k.time < since,
{
    if cfg!(feature = "mut_since_excludes_its_time") {
        return Key { time: since, job: u64::MAX, pos: u64::MAX, rank: u8::MAX };
    }
    Key { time: since - 1, job: u64::MAX, pos: u64::MAX, rank: u8::MAX }
}

/// LG24: the key a read `until` a time stops at: it gives what sorts before it, so the time itself is excluded.
pub fn time_ceil(until: u64) -> (r: Key)
    ensures
        forall|k: Key| #[trigger] key_lt(k, r) <==> k.time < until,
{
    if cfg!(feature = "mut_until_includes_its_time") {
        return Key { time: until, job: u64::MAX, pos: u64::MAX, rank: u8::MAX };
    }
    Key { time: until, job: 0, pos: 0, rank: STARTED }
}

/// LG24, LG22: whether a read gives an entry at `k`: it is past `floor` ([`time_floor`]; everything is past the
/// zero key) and before `ceil` ([`time_ceil`], [`page_ceil`]), when there is one.
pub fn in_span(k: &Key, floor: &Key, ceil: Option<Key>) -> (r: bool)
    ensures
        r <==> (key_lt(*floor, *k) && (ceil matches Some(c) ==> key_lt(*k, c))),
{
    if !merge_lt(floor, k) {
        return false;
    }
    match ceil {
        Some(c) => merge_lt(k, &c) || cfg!(feature = "mut_span_ignores_ceil"),
        None => true,
    }
}

/// `r` is where a read since `ns` begins, `i` being the first entry at or after `ns` (or the count).
pub open spec fn index_first(s: Seq<(u64, u64)>, ns: u64, i: int, r: u64) -> bool {
    &&& 0 <= i <= s.len()
    &&& forall|j: int| 0 <= j < i ==> (#[trigger] s[j]).1 < ns
    &&& i < s.len() ==> s[i].1 >= ns
    &&& r == (if i == s.len() {
        u64::MAX
    } else if i == 0 {
        0u64
    } else {
        s[i].0
    })
}

/// LG25: where in a run's output a read `since` a time begins, from its time index: the offset of the first
/// entry at or after `ns`. Every byte before it was read before `ns`, so none of it is scanned. 0 when the first
/// entry is already at or after `ns` (nothing is skipped), `u64::MAX` when none is (only the run's end can be).
pub fn index_from(entries: &[(u64, u64)], ns: u64) -> (r: u64)
    requires
        index_wf(entries@),
    ensures
        exists|i: int| #[trigger] index_first(entries@, ns, i, r),
{
    let mut i: usize = 0;
    while i < entries.len() && entries[i].1 < ns
        invariant
            i <= entries@.len(),
            forall|j: int| 0 <= j < i ==> (#[trigger] entries@[j]).1 < ns,
        decreases entries@.len() - i,
    {
        i += 1;
    }
    if cfg!(feature = "mut_since_jumps_too_far") && i < entries.len() && i + 1 < entries.len() {
        return entries[i + 1].0;
    }
    let r = if i == entries.len() {
        u64::MAX
    } else if i == 0 {
        0
    } else {
        entries[i].0
    };
    assert(index_first(entries@, ns, i as int, r));
    r
}

// ---------------------------------------------------------------------------------------------
// Output a reader can no longer be given, its size unknown.
// ---------------------------------------------------------------------------------------------

/// LG28: whether a page back may give the line that begins at `start` of a stream whose run was still writing
/// at the first answer, `cut` being where that answer's cursor reads on: what starts there or later is the
/// cursor's, so no line comes both ways.
pub fn page_holds(start: u64, cut: u64) -> (r: bool)
    ensures
        r <==> start < cut,
{
    if cfg!(feature = "mut_page_takes_open_line") {
        return true;
    }
    start < cut
}

/// LG28: whether `before` must carry a run's offsets: a byte of it was not given (`pending`: a line still
/// open), or it was read so lately that its next bytes may be timed as that read ([`INDEX_GAP_NS`]).
pub fn page_cuts(pending: bool, last_read: u64, now: u64) -> (r: bool)
    ensures
        r <==> (pending || now - last_read < INDEX_GAP_NS),
{
    if cfg!(feature = "mut_page_forgets_open_line") {
        return false;
    }
    pending || (now >= last_read && now - last_read < INDEX_GAP_NS) || now < last_read
}

/// LG26, LG26-live: whether a reader is owed a gap for a run that is gone (removed, or dropped by the
/// retention): it was not done with it, having never given its end. One whose end was given had all of it.
pub fn vanished_owes(exit_given: bool) -> (r: bool)
    ensures
        r <==> !exit_given,
{
    if cfg!(feature = "mut_vanished_run_silent") {
        return false;
    }
    !exit_given
}

/// LG27: a reader past the end of a run's output begins again at the oldest byte held, `base`. It is owed a gap
/// exactly when bytes were dropped before that; with `base` 0 it reads everything there is.
pub fn rewind_owes(base: u64) -> (r: bool)
    ensures
        r <==> base > 0,
{
    if cfg!(feature = "mut_rewind_always_gaps") {
        return true;
    }
    base > 0
}

/// The most runs a read holds a chunk of output of at once.
pub const LOADED_MAX: usize = 32;

/// LG20: whether a read about to hold one more run's output must first let another go.
pub fn over_budget(loaded: usize) -> (r: bool)
    ensures
        r <==> loaded >= LOADED_MAX,
{
    if cfg!(feature = "mut_read_holds_every_run") {
        return false;
    }
    loaded >= LOADED_MAX
}

/// What all the reads of the process share, to load output with.
pub const LOADED_POOL: u64 = 4_194_304;

/// The least and the most one ring read takes.
pub const PIECE_MIN: u64 = 4_096;
pub const PIECE_MAX: u64 = 65_536;

/// The runs a read of `runs` runs may hold output of at once.
pub open spec fn holders(runs: u64) -> int {
    if runs == 0 { 1 } else if runs > LOADED_MAX { LOADED_MAX as int } else { runs as int }
}

/// The pieces `readers` reads over `runs` runs may hold at once.
pub open spec fn pieces_held(readers: u64, runs: u64) -> int {
    (if readers == 0 { 1 } else { readers as int }) * holders(runs)
}

/// LG41: how much one ring read takes, for one of `readers` reads (at least one) over `runs` runs. A read alone
/// over up to `LOADED_POOL / PIECE_MAX` runs takes [`PIECE_MAX`].
///
/// - LG41: what every reader may hold at once, `readers` times its runs times a piece, is within the pool, or,
///   where the pool cannot give each the least piece, `readers` times runs times [`PIECE_MIN`]: 8 MiB for 64 reads
///   of 32 runs.
/// - LG41-live: it is never less than [`PIECE_MIN`], so every read gets on.
pub fn read_piece(pool: u64, readers: u64, runs: u64) -> (r: u64)
    ensures
        PIECE_MIN <= r <= PIECE_MAX,
        r as int * pieces_held(readers, runs) <= pool || r as int * pieces_held(readers, runs)
            == PIECE_MIN as int * pieces_held(readers, runs),
{
    if cfg!(feature = "mut_read_piece_whole") {
        return PIECE_MAX;
    }
    let held: u64 = if runs == 0 { 1 } else if runs > LOADED_MAX as u64 { LOADED_MAX as u64 } else { runs };
    let readers: u64 = if readers == 0 { 1 } else { readers };
    let pieces: u64 = match readers.checked_mul(held) {
        Some(n) => n,
        None => return PIECE_MIN,
    };
    assert(pieces == readers as int * holders(runs));
    assert(pieces >= 1) by (nonlinear_arith)
        requires
            readers >= 1,
            held >= 1,
            pieces == readers * held,
    ;
    let share = pool / pieces;
    assert(share as int * pieces as int <= pool) by (nonlinear_arith)
        requires
            share == pool as int / pieces as int,
            pieces >= 1,
    ;
    if share < PIECE_MIN {
        PIECE_MIN
    } else if share > PIECE_MAX {
        assert(PIECE_MAX * pieces <= pool) by (nonlinear_arith)
            requires
                share > PIECE_MAX,
                share * pieces <= pool,
                pieces >= 1,
        ;
        PIECE_MAX
    } else {
        share
    }
}

// ---------------------------------------------------------------------------------------------
// The rest of a cut line.
// ---------------------------------------------------------------------------------------------

/// LG39, LG39-live: what a cursor keeps of a stream inside the rest of a cut line, `began` being where it began
/// to skip, `read` how far the reader has read, and `seen` whether a byte of the rest was met: a place, and
/// `seen`. Every byte of the stream before `read` was looked at and ends no line, so none is read again. A
/// reader that goes on from there meets none of those bytes, so it must be told there is a rest: one that has
/// met none and is caught up takes what comes next for a whole line.
pub fn fragment_resume(began: u64, read: u64, seen: bool) -> (r: (u64, bool))
    ensures
        r.0 >= began && r.0 >= read,
        r.0 == began || r.0 == read,
        r.1 == seen,
{
    let at = if cfg!(feature = "mut_fragment_read_again") || began > read { began } else { read };
    let seen = !cfg!(feature = "mut_fragment_forgets_seen") && seen;
    (at, seen)
}

// ---------------------------------------------------------------------------------------------
// A loss not yet told.
// ---------------------------------------------------------------------------------------------

/// LG37, LG37-live: where a cursor leaves a stream that would next give the line at `at`, `lost` being where
/// output the reader has not yet said was lost begins. Never past it: a cursor past a gap not given would
/// skip those bytes in silence; a resume from before it meets the loss again and says it.
pub fn cursor_before_loss(at: u64, lost: Option<u64>) -> (r: u64)
    ensures
        r <= at,
        lost matches Some(from) ==> r <= from && (r == at || r == from),
        lost is None ==> r == at,
{
    if cfg!(feature = "mut_cursor_passes_an_untold_gap") {
        return at;
    }
    match lost {
        Some(from) if from < at => from,
        _ => at,
    }
}

/// LG38, LG38-live: where a loss ends for a reader: the first byte after it of any line it has seen, `closed`
/// being the line that ended first and `out` and `err` the lines of each stream still open. A line that began
/// earlier may end later; were the gap entered at the one that ended, the earlier one would sort before it
/// and be given ahead of its gap.
pub fn gap_upto(closed: u64, out: Option<u64>, err: Option<u64>) -> (r: u64)
    ensures
        r <= closed,
        out matches Some(o) ==> r <= o,
        err matches Some(e) ==> r <= e,
        r == closed || out == Some(r) || err == Some(r),
{
    if cfg!(feature = "mut_gap_at_the_first_line_closed") {
        return closed;
    }
    let mut r = closed;
    match out {
        Some(o) if o < r => r = o,
        _ => {},
    }
    match err {
        Some(e) if e < r => r = e,
        _ => {},
    }
    r
}

// ---------------------------------------------------------------------------------------------
// Lines longer than a part.
// ---------------------------------------------------------------------------------------------

pub open spec fn continues(b: u8) -> bool {
    0x80 <= b && b < 0xC0
}

/// The bytes of the UTF-8 character `b` begins.
pub open spec fn width(b: u8) -> int {
    if b >= 0xF0 { 4 } else if b >= 0xE0 { 3 } else if b >= 0xC0 { 2 } else { 1 }
}

/// `text[at..max]` is the start of a character that goes on past `max`.
pub open spec fn splits(text: Seq<u8>, at: int, max: int) -> bool {
    &&& !continues(text[at])
    &&& width(text[at]) > max - at
    &&& forall|i: int| at < i <= max ==> #[trigger] continues(text[i])
}

/// LG35: where the first part of `text`, which is longer than `max`, ends: before a character `max` would
/// split (at most three bytes back), else at `max`, as bytes that are no character are cut.
pub fn part_end(text: &[u8], max: usize) -> (r: usize)
    requires
        4 <= max < text@.len(),
    ensures
        max - 3 <= r <= max,
        r < max ==> splits(text@, r as int, max as int),
        r == max ==> forall|at: int| max - 3 <= at < max ==> !#[trigger] splits(text@, at, max as int),
{
    if cfg!(feature = "mut_part_cuts_a_character") {
        return max;
    }
    let mut at = max;
    while at > max - 3 && text[at] >= 0x80 && text[at] < 0xC0
        invariant
            max - 3 <= at <= max,
            4 <= max < text@.len(),
            forall|i: int| at < i <= max ==> #[trigger] continues(text@[i]),
        decreases at,
    {
        at -= 1;
    }
    let lead = text[at];
    let wide: usize = if lead >= 0xF0 { 4 } else if lead >= 0xE0 { 3 } else if lead >= 0xC0 { 2 } else { 1 };
    if at < max && !(lead >= 0x80 && lead < 0xC0) && wide > max - at {
        at
    } else {
        proof {
            assert forall|p: int| max - 3 <= p < max implies !#[trigger] splits(text@, p, max as int) by {
                if splits(text@, p, max as int) {
                    if p < at {
                        assert(continues(text@[at as int]));
                    } else if p > at {
                        assert(continues(text@[p]));
                    }
                }
            }
        }
        max
    }
}

/// The longest line judged whole: matched by a query, and read for its level and message.
pub const LINE_MAX: u64 = 1048576;

/// What a line longer than a part is to a reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LineIs {
    /// All of it is there: it is judged, and every part goes by that.
    Whole,
    /// It may still grow: a search gives none of it yet.
    Unfinished,
    /// Past [`LINE_MAX`]: not searched ([`long_part`]).
    TooLong,
}

/// LG36, LG36-live: what a line is, `len` being its bytes so far and `ended` whether no more can come (its
/// newline was read, or its job ended).
pub fn line_is(len: u64, ended: bool) -> (r: LineIs)
    ensures
        r == LineIs::TooLong <==> len > LINE_MAX,
        r == LineIs::Whole <==> (len <= LINE_MAX && ended),
        r == LineIs::Unfinished <==> (len <= LINE_MAX && !ended),
{
    if len > LINE_MAX && !cfg!(feature = "mut_long_line_unbounded") {
        return LineIs::TooLong;
    }
    if ended || cfg!(feature = "mut_long_line_judged_early") {
        LineIs::Whole
    } else {
        LineIs::Unfinished
    }
}

/// What a read does with a part of a line longer than a part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LongPart {
    /// It goes on as any part does.
    Read,
    /// The line is over the cap and searched for: this part stands for it, and the line is counted.
    Count,
    /// The rest of a line already counted.
    Drop,
}

/// LG42: what a read does with a part of a long line. `searching`: it has a query. `too_long`: the line is past
/// [`LINE_MAX`]. `first`: the part begins the line.
///
/// - LG42: a read with no query leaves nothing out.
/// - LG42: a search leaves out a line over the cap, and counts it at its first part only, so at most once.
/// - LG42-live: and does count it there: nothing is left out uncounted.
pub fn long_part(searching: bool, too_long: bool, first: bool) -> (r: LongPart)
    ensures
        r == LongPart::Read <==> !(searching && too_long),
        r == LongPart::Count <==> (searching && too_long && first),
        r == LongPart::Drop <==> (searching && too_long && !first),
{
    if !(searching && too_long) {
        LongPart::Read
    } else if first && !cfg!(feature = "mut_long_line_silent") {
        LongPart::Count
    } else {
        LongPart::Drop
    }
}

// ---------------------------------------------------------------------------------------------
// A search's time budget.
// ---------------------------------------------------------------------------------------------

/// LG29, LG29-live: whether a search ends its answer here. `spent`: its time budget is used up. `later`: the
/// cursor it would give is past the one it was given (its mark is later, or a run it names is further on), so an
/// answer that says `more` always comes with a cursor that is different and later.
///
/// A tail's backwards scan passes whether the `before` it would give is below where it began.
///
/// - LG29: it never ends on the cursor it was given, so repeating always ends.
/// - LG29-live: with the budget spent and a later cursor, it stops.
pub fn search_stops(spent: bool, later: bool) -> (r: bool)
    ensures
        r <==> (spent && later),
{
    if cfg!(feature = "mut_search_stops_unprogressed") {
        return spent;
    }
    if cfg!(feature = "mut_search_never_stops") {
        return false;
    }
    spent && later
}

/// Why an answer ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AnswerEnd {
    /// Everything there is to give was given.
    Drained,
    /// It holds as many lines as were asked for.
    Limit,
    /// The search's time budget ran out.
    Budget,
    /// It holds as many bytes as one answer may.
    Bytes,
}

/// LG30: whether an answer says there is more (and its cursor is where to go on from): every one that did not
/// give everything there is, whatever it holds, none of its entries being a line included.
pub fn answer_more(end: AnswerEnd) -> (r: bool)
    ensures
        r <==> end != AnswerEnd::Drained,
{
    match end {
        AnswerEnd::Drained => false,
        AnswerEnd::Budget => !cfg!(feature = "mut_search_stop_not_more"),
        AnswerEnd::Limit | AnswerEnd::Bytes => true,
    }
}

// ---------------------------------------------------------------------------------------------
// A page back with context.
// ---------------------------------------------------------------------------------------------

/// LG33, LG33-live: whether a line is read for a page back. One before the page's end always is; one `past` it
/// is no match of this page, and is read only while context is `owed` to one. So a page's matches come with
/// all their context, and nothing else of the newer pages does.
pub fn page_reads(past: bool, owed: u64) -> (r: bool)
    ensures
        r <==> (!past || owed > 0),
{
    if cfg!(feature = "mut_page_drops_context") {
        return !past;
    }
    !past || owed > 0
}

// ---------------------------------------------------------------------------------------------
// Context: the lines around a match, of its own run and stream.
// ---------------------------------------------------------------------------------------------

/// What is done with a line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContextStep {
    /// A match: the held lines are given, then it.
    Open,
    /// It follows a match closely enough: given now.
    Give,
    /// Held, as one that may come to precede a match.
    Hold,
}

pub open spec fn context_spec(opens: bool, owed: u64, n: u64) -> (ContextStep, u64) {
    if opens {
        (ContextStep::Open, n)
    } else if owed > 0 {
        (ContextStep::Give, (owed - 1) as u64)
    } else {
        (ContextStep::Hold, 0)
    }
}

/// LG31: the next line of a stream, `opens` when it matches, `owed` the lines still to give after the last
/// match, `n` the context asked for. It answers what to do with the line and what is owed after it. Over a
/// whole stream this gives exactly the lines within `n` of a match, each once, in order
/// ([`lemma_context_exact`]).
pub fn context_step(opens: bool, owed: u64, n: u64) -> (r: (ContextStep, u64))
    ensures
        r == context_spec(opens, owed, n),
{
    if opens {
        if cfg!(feature = "mut_context_after_one_more") && n < u64::MAX {
            return (ContextStep::Open, n + 1);
        }
        return (ContextStep::Open, n);
    }
    if owed > 0 {
        if cfg!(feature = "mut_context_drops_after") {
            return (ContextStep::Hold, owed - 1);
        }
        return (ContextStep::Give, owed - 1);
    }
    (ContextStep::Hold, 0)
}

/// LG34, LG34-live: whether a line a match brings is still to give. `own`: the cursor's mark says an entry at
/// its place was given; `brought`: the same of the line that brought it (the match, or the line itself after
/// one). `by_tail`: the mark is where a tail begins, not what a reader was given, so a match it has not given
/// brings every line, those before the mark too. Else the mark is what was given, and each line goes by its own
/// place: a run read again from its start gives exactly what it had not.
pub fn window_owes(by_tail: bool, brought: bool, own: bool) -> (r: bool)
    ensures
        r <==> (if by_tail { !brought } else { !own }),
{
    if cfg!(feature = "mut_context_lead_by_own_place") {
        return !own;
    }
    if by_tail { !brought } else { !own }
}

/// The most text of held lines of one stream of one run, in bytes. Above a part of a long line, so the line
/// just before a match is always held.
pub const CONTEXT_BYTES: u64 = 262144;

/// LG32, LG32-live: whether a held line that `newer` held lines follow stays, `bytes` being its text and
/// theirs: fewer than `n` lines are newer and the text is within [`CONTEXT_BYTES`].
pub fn context_keeps(newer: u64, bytes: u64, n: u64) -> (r: bool)
    ensures
        r <==> (newer < n && bytes <= CONTEXT_BYTES),
{
    if cfg!(feature = "mut_context_keeps_one_less") {
        return n > 0 && newer < n - 1 && bytes <= CONTEXT_BYTES;
    }
    if cfg!(feature = "mut_context_ignores_bytes") {
        return newer < n;
    }
    newer < n && bytes <= CONTEXT_BYTES
}

/// A stream of matches and misses read through [`context_step`], the held lines cut to `n` (bytes aside), as
/// line numbers: the lines still owed, those held and those given.
pub struct ContextState {
    pub owed: u64,
    pub held: Seq<int>,
    pub given: Seq<int>,
}

/// The state after lines `[from, len)` of `m`, read with `owed` lines still to give and nothing held: a read
/// from the start of the stream (`from` 0, `owed` 0), or one resumed from a cursor.
pub open spec fn context_run(m: Seq<bool>, from: int, len: int, n: u64, owed: u64) -> ContextState
    decreases len - from,
{
    if len <= from {
        ContextState { owed, held: Seq::empty(), given: Seq::empty() }
    } else {
        let s = context_run(m, from, len - 1, n, owed);
        let i = len - 1;
        let (step, after) = context_spec(m[i], s.owed, n);
        match step {
            ContextStep::Open => ContextState { owed: after, held: Seq::empty(), given: (s.given + s.held).push(i) },
            ContextStep::Give => ContextState { owed: after, held: s.held, given: s.given.push(i) },
            ContextStep::Hold => {
                let h = s.held.push(i);
                let cut = if h.len() > n { h.len() - n } else { 0 };
                ContextState { owed: after, held: h.subrange(cut, h.len() as int), given: s.given }
            },
        }
    }
}

/// `owed` is what the matches before line `at` leave to give.
pub open spec fn owed_right(m: Seq<bool>, at: int, n: u64, owed: u64) -> bool {
    &&& owed <= n
    &&& forall|j: int| 0 <= j < at && #[trigger] m[j] ==> at - j >= n + 1 - owed
    &&& owed > 0 ==> at - (n + 1 - owed) >= 0 && m[at - (n + 1 - owed)]
}

/// Whether line `i` is within `n` of a match among the first `len` lines.
pub open spec fn context_wants(m: Seq<bool>, len: int, n: u64, i: int) -> bool {
    exists|j: int| 0 <= j < len && #[trigger] m[j] && i - j <= n && j - i <= n
}

pub open spec fn context_inv(m: Seq<bool>, from: int, len: int, n: u64, s: ContextState) -> bool {
    let h = s.held.len() as int;
    &&& owed_right(m, len, n, s.owed)
    // The held lines are the newest, and there are none while lines are owed.
    &&& h <= n && h <= len - from
    &&& forall|k: int| 0 <= k < h ==> #[trigger] s.held[k] == len - h + k
    &&& s.owed > 0 ==> h == 0
    // Given lines rise, so none twice, and none of them is held.
    &&& forall|a: int| 0 <= a < s.given.len() ==> from <= #[trigger] s.given[a] < len - h
    &&& forall|a: int, b: int| 0 <= a < b < s.given.len() ==> #[trigger] s.given[a] < #[trigger] s.given[b]
    // Given are exactly the lines a match reaches, so none is skipped.
    &&& forall|i: int| from <= i < len ==> (#[trigger] s.given.contains(i) <==> context_wants(m, len, n, i))
    // A line let go of is too old for any later match.
    &&& forall|i: int| from <= i < len - h && !#[trigger] s.given.contains(i) ==> len - i > n
}

/// LG31: from the start of a stream, or resumed at any line with what is owed there, the lines given are exactly
/// those within `n` of a match, each once, in order; and the lines held are the newest, not yet given.
pub proof fn lemma_context_exact(m: Seq<bool>, from: int, len: int, n: u64, owed: u64)
    requires
        0 <= from <= len <= m.len(),
        owed_right(m, from, n, owed),
    ensures
        context_inv(m, from, len, n, context_run(m, from, len, n, owed)),
    decreases len - from,
{
    if len > from {
        lemma_context_exact(m, from, len - 1, n, owed);
        let s = context_run(m, from, len - 1, n, owed);
        let r = context_run(m, from, len, n, owed);
        let i = len - 1;
        let h = s.held.len() as int;
        // A new match adds the lines within `n` before it, and itself; anything else adds none but itself
        // where it is owed.
        assert forall|k: int| from <= k < len implies (context_wants(m, len, n, k) <==> (context_wants(m, len - 1, n, k)
            || (m[i] && i - k <= n) || (k == i && s.owed > 0))) by {
            if context_wants(m, len - 1, n, k) {
                let j = choose|j: int| 0 <= j < len - 1 && #[trigger] m[j] && k - j <= n && j - k <= n;
                assert(m[j]);
            }
            if m[i] && i - k <= n {
                assert(m[i]);
            }
            if k == i && s.owed > 0 {
                assert(m[len - 1 - (n + 1 - s.owed)]);
            }
            if context_wants(m, len, n, k) {
                let j = choose|j: int| 0 <= j < len && #[trigger] m[j] && k - j <= n && j - k <= n;
                if j < len - 1 {
                    assert(m[j]);
                }
            }
        }
        let (step, after) = context_spec(m[i], s.owed, n);
        match step {
            ContextStep::Open => {
                let joined = s.given + s.held;
                assert forall|a: int| 0 <= a < r.given.len() implies #[trigger] r.given[a] == (if a < s.given.len() {
                    s.given[a]
                } else if a < joined.len() {
                    len - 1 - h + (a - s.given.len())
                } else {
                    i
                }) by {
                    if s.given.len() <= a < joined.len() {
                        assert(s.held[a - s.given.len()] == len - 1 - h + (a - s.given.len()));
                    }
                }
                assert forall|k: int| #[trigger] r.given.contains(k) <==> (s.given.contains(k) || (len - 1 - h <= k < len)) by {
                    if r.given.contains(k) {
                        let a = choose|a: int| 0 <= a < r.given.len() && r.given[a] == k;
                        if a < s.given.len() {
                            assert(s.given[a] == k);
                        }
                    }
                    if s.given.contains(k) {
                        let a = choose|a: int| 0 <= a < s.given.len() && s.given[a] == k;
                        assert(r.given[a] == k);
                    }
                    if len - 1 - h <= k < len {
                        assert(r.given[s.given.len() + (k - (len - 1 - h))] == k);
                    }
                }
            },
            ContextStep::Give => {
                assert forall|k: int| #[trigger] r.given.contains(k) <==> (s.given.contains(k) || k == i) by {
                    if r.given.contains(k) {
                        let a = choose|a: int| 0 <= a < r.given.len() && r.given[a] == k;
                        if a < s.given.len() {
                            assert(s.given[a] == k);
                        }
                    }
                    if s.given.contains(k) {
                        let a = choose|a: int| 0 <= a < s.given.len() && s.given[a] == k;
                        assert(r.given[a] == k);
                    }
                    if k == i {
                        assert(r.given[s.given.len() as int] == k);
                    }
                }
            },
            ContextStep::Hold => {
                assert(r.given =~= s.given);
            },
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Charts and fields: when an answer made by counting a read is whole.
// ---------------------------------------------------------------------------------------------

/// What an answer counted from a read may say of itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Structural)]
pub enum InsightStep {
    /// Every line was counted.
    Complete,
    /// The read stopped early: what was counted is answered, and said not to be all.
    Partial,
    /// The read ended with no cursor after its last line: nothing counted can be vouched for.
    Broken,
}

/// LG43: `placed`: a cursor followed the last line of the read; `more`: it said the read stopped early.
///
/// - LG43: a count is called whole exactly when its read ran to the end.
/// - LG43-live: a read that ended with its cursor is always answered.
pub fn insight_step(placed: bool, more: bool) -> (r: InsightStep)
    ensures
        r == InsightStep::Complete <==> (placed && !more),
        r == InsightStep::Partial <==> (placed && more),
        r == InsightStep::Broken <==> !placed,
{
    if !placed {
        InsightStep::Broken
    } else if !more || cfg!(feature = "mut_insight_partial_looks_whole") {
        InsightStep::Complete
    } else {
        InsightStep::Partial
    }
}

} // verus!
