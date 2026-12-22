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
//! | [`over_budget`] | how many runs' output a read holds at once |
//! | [`search_stops`], [`answer_more`] | when a search whose time budget is spent may end its answer, and that every answer ended early says so |
//! | [`context_step`], [`context_keeps`] | which lines around a match are given, each once, and what the held lines may take |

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

/// A read within this many ns of the last indexed one shares its entry: the index costs a record per
/// millisecond of output, not per read, and a line's time is out by less than this.
pub const INDEX_GAP_NS: u64 = 1_000_000;

/// The index is sorted: offsets strictly increase and times never decrease.
pub open spec fn index_wf(s: Seq<(u64, u64)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < s.len() ==> (#[trigger] s[i]).0 < (#[trigger] s[j]).0 && s[i].1 <= s[j].1
}

/// Whether a read at `off` at time `ns` takes a new entry after the last one.
pub open spec fn index_takes(last: (u64, u64), off: u64, ns: u64) -> bool {
    off > last.0 && ns >= last.1 && ns - last.1 >= INDEX_GAP_NS
}

/// LG4, LG4-live: the tail read the bytes at ring offset `off` at time `ns`. The entry is appended exactly when
/// the index is empty or the read is a later offset, no earlier in time, at least [`INDEX_GAP_NS`] after the
/// last entry (LG4-live: such a read is never dropped). The index stays sorted whatever `off` and `ns` are, so
/// a replay after a restart (an offset already indexed) and a clock stepped back are both no-ops, never an
/// entry out of order.
pub fn index_push(entries: &mut Vec<(u64, u64)>, off: u64, ns: u64) -> (pushed: bool)
    requires
        index_wf(old(entries)@),
    ensures
        index_wf(final(entries)@),
        pushed ==> final(entries)@ == old(entries)@.push((off, ns)),
        !pushed ==> final(entries)@ == old(entries)@,
        pushed <==> (old(entries)@.len() == 0 || index_takes(old(entries)@[old(entries)@.len() - 1], off, ns)),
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
        } else {
            off > last.0 && ns >= last.1 && ns - last.1 >= INDEX_GAP_NS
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

/// LG5: the index a restarted execd continues is what the file held, taken in order through [`index_push`]
/// and cut at `end`, the ring's end after recovery (a record of a read whose bytes were not recovered names an
/// offset the ring has not got, and the read that returns them indexes it again). Sorted, whatever the file
/// held (a torn tail, a repeated record, a clock that stepped back), and nothing at or past `end`.
pub fn index_load(raw: &[(u64, u64)], end: u64) -> (r: Vec<(u64, u64)>)
    ensures
        index_wf(r@),
        forall|i: int| 0 <= i < r@.len() ==> (#[trigger] r@[i]).0 < end,
{
    let mut r: Vec<(u64, u64)> = Vec::new();
    let mut i = 0;
    while i < raw.len()
        invariant
            i <= raw@.len(),
            index_wf(r@),
            forall|k: int| 0 <= k < r@.len() ==> (#[trigger] r@[k]).0 < end,
        decreases raw@.len() - i,
    {
        let e = raw[i];
        if e.0 < end || cfg!(feature = "mut_index_load_keeps_past_end") {
            index_push(&mut r, e.0, e.1);
        }
        i += 1;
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

/// The most finished runs a cursor names only to spare the next read a rescan: runs read part of the way.
pub const HINTS: u64 = 16;

pub open spec fn lists(sealed: bool, timed: bool, next: Option<Key>, mark: Key, partial: bool, hints: u64) -> bool {
    !omits(sealed, timed, next, mark) || (partial && next is Some && hints < HINTS)
}

/// LG17: whether a cursor names a run: one it may not leave out, or (at most [`HINTS`] of them) a finished run
/// read part of the way (`partial`), whose offsets save reading its output from the start.
pub fn cursor_lists(sealed: bool, timed: bool, next: Option<Key>, mark: Key, partial: bool, hints: u64) -> (r: bool)
    ensures
        r <==> lists(sealed, timed, next, mark, partial, hints),
{
    if cfg!(feature = "mut_cursor_lists_done") {
        return true;
    }
    !may_omit(sealed, timed, next, mark) || (partial && next.is_some() && hints < HINTS)
}

/// A run as a cursor sees it: whether it is sealed and timed, its next entry, whether it was read part of the
/// way.
pub struct RunAt {
    pub sealed: bool,
    pub timed: bool,
    pub next: Option<Key>,
    pub partial: bool,
}

/// The entries a cursor holds after naming `runs` in order, and of them the hints.
pub open spec fn listed(runs: Seq<RunAt>, mark: Key) -> (nat, nat)
    decreases runs.len(),
{
    if runs.len() == 0 {
        (0, 0)
    } else {
        let (n, h) = listed(runs.drop_last(), mark);
        let r = runs.last();
        if !omits(r.sealed, r.timed, r.next, mark) {
            (n + 1, h)
        } else if lists(r.sealed, r.timed, r.next, mark, r.partial, h as u64) {
            (n + 1, h + 1)
        } else {
            (n, h)
        }
    }
}

/// The runs a cursor may not leave out: still writing, untimed, or with an entry at or before the mark still to
/// give.
pub open spec fn open_runs(runs: Seq<RunAt>, mark: Key) -> nat
    decreases runs.len(),
{
    if runs.len() == 0 {
        0
    } else {
        let r = runs.last();
        open_runs(runs.drop_last(), mark) + if omits(r.sealed, r.timed, r.next, mark) { 0nat } else { 1nat }
    }
}

/// LG17: a cursor's size is bounded by the runs still open, not by the runs there have been.
pub proof fn lemma_cursor_bounded(runs: Seq<RunAt>, mark: Key)
    ensures
        listed(runs, mark).0 <= open_runs(runs, mark) + HINTS,
        listed(runs, mark).0 == open_runs(runs, mark) + listed(runs, mark).1,
        listed(runs, mark).1 <= HINTS,
    decreases runs.len(),
{
    if runs.len() > 0 {
        lemma_cursor_bounded(runs.drop_last(), mark);
    }
}

// ---------------------------------------------------------------------------------------------
// The tail: where a read of the newest lines starts.
// ---------------------------------------------------------------------------------------------

/// The most line text a tail answers, in bytes. Far above a part of a long line, so the newest line is always
/// kept.
pub const TAIL_BYTES: u64 = 4194304;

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

/// LG19: the mark a full tail reads on from: given exactly what sorts before its oldest line.
pub fn tail_start(oldest: Key) -> (r: Key)
    requires
        oldest.rank == LINE,
    ensures
        forall|k: Key| #[trigger] key_lt(k, oldest) <==> !key_lt(r, k),
{
    if cfg!(feature = "mut_tail_start_past_oldest") {
        return oldest;
    }
    Key { rank: GAP, ..oldest }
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

// ---------------------------------------------------------------------------------------------
// A search's time budget.
// ---------------------------------------------------------------------------------------------

/// LG22, LG22-live: whether a search ends its answer here. `spent`: its time budget is used up. `progressed`:
/// the cursor it would give is past the one it was given (an entry was given, or a run's offset moved), so
/// asking again does not do the same work again. `unsaved`: the finished runs read part of the way, which a
/// cursor names only up to [`HINTS`]; past that one would be read from its start again. `rescanning`: a run
/// resumed from the mark is still in the part the mark says was given, which no cursor can name.
///
/// - LG22: it never stops without progress or over progress a cursor cannot keep, so repeating always ends.
/// - LG22-live: with the budget spent and none of those in the way, it stops.
pub fn search_stops(spent: bool, progressed: bool, unsaved: u64, rescanning: bool) -> (r: bool)
    ensures
        r <==> (spent && progressed && unsaved <= HINTS && !rescanning),
{
    if cfg!(feature = "mut_search_stops_unprogressed") {
        return spent && unsaved <= HINTS && !rescanning;
    }
    if cfg!(feature = "mut_search_stop_drops_runs") {
        return spent && progressed && !rescanning;
    }
    if cfg!(feature = "mut_search_stop_mid_rescan") {
        return spent && progressed && unsaved <= HINTS;
    }
    if cfg!(feature = "mut_search_never_stops") {
        return false;
    }
    spent && progressed && unsaved <= HINTS && !rescanning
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

/// LG23: whether an answer says there is more (and its cursor is where to go on from): every one that did not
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

/// LG24: the next line of a stream, `opens` when it matches, `owed` the lines still to give after the last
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

/// The most text of held lines of one stream of one run, in bytes. Above a part of a long line, so the line
/// just before a match is always held.
pub const CONTEXT_BYTES: u64 = 262144;

/// LG25, LG25-live: whether a held line that `newer` held lines follow stays, `bytes` being its text and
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

/// LG24: from the start of a stream, or resumed at any line with what is owed there, the lines given are exactly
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

} // verus!
