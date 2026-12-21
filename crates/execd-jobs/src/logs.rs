//! What a job's output needs to be read as a log (ADR 0005, L3, L7, L10): a name and a run, a time for every
//! read, a cursor that resumes exactly, and one order for the lines of several jobs. Pure functions, proven in
//! Verus; `execd::jobs` (the start), `execd::times` (the index) and the `logs` op call them, so no second copy
//! of a decision exists. What the properties say is in `README.md` (LG1 to LG9).
//!
//! | decision | what it fixes |
//! |---|---|
//! | [`name_start`] | a name is a job id's grammar; a running job already holds it (`409`); else one more than the name's high-water mark |
//! | [`mark_raise`], [`mark_take`], [`mark_restore`] | the high-water mark of a name's runs only rises: an issued run raises it, a take never lowers it, a restart restores it |
//! | [`claim_needed`], [`mark_floor`], [`ledger_lost`], [`floor_unreadable`], [`floored_start`] | a named start's run is durable before the spawn; a ledger that cannot be read raises a floor, and a run is strictly above the mark and the floor |
//! | [`retain_admit`] | a job's own retention is between the floor and the budget, or the start is refused |
//! | [`demoted_by`] | a name's last run stops being the last only once a later run has started |
//! | [`index_push`], [`index_load`], [`index_cover`] | the time index: offsets strictly increase, times never decrease, whatever was read before or after a restart |
//! | [`cursor_resume`] | where a read from a cursor starts: the next byte, a gap of exactly the evicted bytes, or a refusal |
//! | [`gap_cuts`] | a read after a gap skips a cut fragment only when the first byte held begins no line |
//! | [`merge_lt`], [`merge_pick`] | one total order over `(time, name, run, offset)` for lines of several jobs, each job's own order kept |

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

/// LG2-claim: whether a start makes its claim durable before it spawns anything. A start with a key claims its
/// intent (K10); a start with a name claims its run, so a crash from the spawn on can never let a restart issue the
/// run again, and the claim is on disk before any client can see the run. Neither: nothing to claim.
pub fn claim_needed(keyed: bool, named: bool) -> (r: bool)
    ensures
        r <==> (keyed || named),
{
    if cfg!(feature = "mut_claim_skips_named") {
        return keyed;
    }
    keyed || named
}

/// LG2-floor: the mark a name's next run counts from, given the name's own mark and the ledger's floor (the
/// least a name's mark may be, raised when the ledger could not be read). Never below either.
pub fn mark_floor(mark: u64, floor: u64) -> (r: u64)
    ensures
        r >= mark,
        r >= floor,
        r == mark || r == floor,
{
    if cfg!(feature = "mut_floor_ignored") {
        return mark;
    }
    if floor > mark { floor } else { mark }
}

/// LG2-floor: whether a ledger's marks may be gone, so the floor is raised and the loss counted and logged: its table
/// file is unreadable or does not parse (`file_bad`), its log cannot be read (`log_unreadable`), a record of its log
/// that was not a cut-off last one did not hold together (`bad_record`: the acked marks after it are dropped), or the
/// log exists with no table file (`file_missing && log_present`: the state was lost). A fresh start, no file and no
/// log, is not a loss.
pub fn ledger_lost(
    file_bad: bool,
    file_missing: bool,
    log_present: bool,
    log_unreadable: bool,
    bad_record: bool,
) -> (r: bool)
    ensures
        r <==> (file_bad || (file_missing && log_present) || log_unreadable || bad_record),
        (!file_bad && !log_unreadable && !bad_record && !(file_missing && log_present)) ==> !r,
{
    if cfg!(feature = "mut_ledger_bad_record_silent") {
        return file_bad || (file_missing && log_present) || log_unreadable;
    }
    if cfg!(feature = "mut_ledger_log_no_file_silent") {
        return file_bad || log_unreadable || bad_record;
    }
    file_bad || (file_missing && log_present) || log_unreadable || bad_record
}

/// LG2-floor: the floor a ledger that cannot be read leaves: at least the floor it had and at least the wall clock
/// `now_ms` (milliseconds since the epoch). A name's runs are serialized (a running name is held) and each named
/// start costs at least one fsync, so a name issues fewer than one run per millisecond, and its runs stay below a
/// millisecond clock. This holds as long as the guest wall clock does not move backwards across the loss; that
/// is the assumption uniqueness after a loss relies on, and the one this proof does not discharge. A name whose mark
/// was lost counts on from above every run it ever had. Never lowered: a corrupt ledger raises the floor and never
/// lowers a mark.
pub fn floor_unreadable(prev: u64, now_ms: u64) -> (r: u64)
    ensures
        r >= prev,
        r >= now_ms,
        r == prev || r == now_ms,
{
    if cfg!(feature = "mut_corrupt_ledger_lowers") {
        return prev;
    }
    if now_ms > prev { now_ms } else { prev }
}

/// LG2, LG2-floor: [`name_start`] over the floored mark. A run it issues is strictly above the name's mark and the
/// floor, so a `(scope, name, run)` is not issued twice, whatever the ledger lost.
pub fn floored_start(valid: bool, held: bool, mark: u64, floor: u64) -> (r: NameStart)
    ensures
        r is Run ==> r->Run_0 > mark && r->Run_0 > floor,
        !valid ==> r == NameStart::Bad,
{
    name_start(valid, held, mark_floor(mark, floor))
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
// The merge: one order for the lines of many jobs.
// ---------------------------------------------------------------------------------------------

/// `a` sorts before `b` as bytes (a prefix before what extends it).
pub open spec fn lex_lt(a: Seq<u8>, b: Seq<u8>) -> bool
    decreases a.len(),
{
    if a.len() == 0 {
        b.len() > 0
    } else if b.len() == 0 {
        false
    } else if a[0] != b[0] {
        a[0] < b[0]
    } else {
        lex_lt(a.subrange(1, a.len() as int), b.subrange(1, b.len() as int))
    }
}

proof fn lemma_lex_irrefl(a: Seq<u8>)
    ensures
        !lex_lt(a, a),
    decreases a.len(),
{
    if a.len() > 0 {
        lemma_lex_irrefl(a.subrange(1, a.len() as int));
    }
}

proof fn lemma_lex_trans(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires
        lex_lt(a, b),
        lex_lt(b, c),
    ensures
        lex_lt(a, c),
    decreases a.len(),
{
    if a.len() > 0 && b.len() > 0 && c.len() > 0 && a[0] == b[0] && b[0] == c[0] {
        lemma_lex_trans(
            a.subrange(1, a.len() as int),
            b.subrange(1, b.len() as int),
            c.subrange(1, c.len() as int),
        );
    }
}

proof fn lemma_lex_total(a: Seq<u8>, b: Seq<u8>)
    ensures
        a == b || lex_lt(a, b) || lex_lt(b, a),
    decreases a.len(),
{
    if a.len() > 0 && b.len() > 0 && a[0] == b[0] {
        let at = a.subrange(1, a.len() as int);
        let bt = b.subrange(1, b.len() as int);
        lemma_lex_total(at, bt);
        if at == bt {
            assert(a =~= b) by {
                assert(a.len() == b.len());
                assert forall|i: int| 0 <= i < a.len() implies a[i] == b[i] by {
                    if i > 0 {
                        assert(at[i - 1] == bt[i - 1]);
                    }
                }
            }
        }
    }
}

/// A line's place in a merge: when it was read, which job (`name`, `run`), where in that job's output.
#[derive(Clone, Copy, Debug)]
pub struct Key<'a> {
    pub time: u64,
    pub name: &'a [u8],
    pub run: u64,
    pub offset: u64,
}

/// The order: by time, then name, then run, then offset.
pub open spec fn key_lt(a: Key, b: Key) -> bool {
    a.time < b.time || (a.time == b.time && (lex_lt(a.name@, b.name@) || (a.name@ == b.name@ && (a.run < b.run || (a.run == b.run && a.offset < b.offset)))))
}

/// LG8: the order is total and strict: no key sorts before itself, two distinct keys are ordered one way and
/// never both, and it is transitive, so a merge of sorted inputs by it has one answer.
pub proof fn lemma_key_order(a: Key, b: Key, c: Key)
    ensures
        !key_lt(a, a),
        key_lt(a, b) ==> !key_lt(b, a),
        key_lt(a, b) && key_lt(b, c) ==> key_lt(a, c),
        (a.time == b.time && a.name@ == b.name@ && a.run == b.run && a.offset == b.offset) || key_lt(a, b) || key_lt(b, a),
{
    lemma_lex_irrefl(a.name@);
    lemma_lex_irrefl(b.name@);
    lemma_lex_total(a.name@, b.name@);
    if key_lt(a, b) && key_lt(b, c) && a.time == b.time && b.time == c.time {
        if lex_lt(a.name@, b.name@) && lex_lt(b.name@, c.name@) {
            lemma_lex_trans(a.name@, b.name@, c.name@);
        }
    }
    if key_lt(a, b) && key_lt(b, a) && lex_lt(a.name@, b.name@) && lex_lt(b.name@, a.name@) {
        lemma_lex_trans(a.name@, b.name@, a.name@);
    }
}

/// LG9: one job's lines, in the order the job wrote them (offset up), are in the merge's order whenever their
/// times do not decrease, which is what the time index guarantees ([`index_push`]): a merge never reorders a
/// job's own output.
pub proof fn lemma_job_order(a: Key, b: Key)
    requires
        a.name@ == b.name@,
        a.run == b.run,
        a.offset < b.offset,
        a.time <= b.time,
    ensures
        key_lt(a, b),
{
    lemma_lex_irrefl(a.name@);
}

/// How two byte strings compare.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cmp {
    Lt,
    Eq,
    Gt,
}

fn bytes_cmp(a: &[u8], b: &[u8]) -> (c: Cmp)
    ensures
        c == Cmp::Lt <==> lex_lt(a@, b@),
        c == Cmp::Eq <==> a@ == b@,
        c == Cmp::Gt <==> lex_lt(b@, a@),
{
    let mut i: usize = 0;
    while i < a.len() && i < b.len()
        invariant
            i <= a@.len(),
            i <= b@.len(),
            a@.subrange(0, i as int) == b@.subrange(0, i as int),
        decreases a@.len() - i,
    {
        if a[i] != b[i] {
            proof {
                lemma_lex_prefix(a@, b@, i as int);
            }
            return if a[i] < b[i] { Cmp::Lt } else { Cmp::Gt };
        }
        i += 1;
    }
    proof {
        lemma_lex_prefix_end(a@, b@, i as int);
    }
    if a.len() == b.len() {
        Cmp::Eq
    } else if a.len() < b.len() {
        Cmp::Lt
    } else {
        Cmp::Gt
    }
}

/// The first `i` bytes agree and byte `i` differs: the order is that byte's.
proof fn lemma_lex_prefix(a: Seq<u8>, b: Seq<u8>, i: int)
    requires
        0 <= i < a.len(),
        i < b.len(),
        a.subrange(0, i) == b.subrange(0, i),
        a[i] != b[i],
    ensures
        lex_lt(a, b) <==> a[i] < b[i],
        lex_lt(b, a) <==> b[i] < a[i],
        a != b,
    decreases i,
{
    if i > 0 {
        assert(a.subrange(0, i)[0] == a[0]);
        assert(b.subrange(0, i)[0] == b[0]);
        assert(a[0] == b[0]);
        let at = a.subrange(1, a.len() as int);
        let bt = b.subrange(1, b.len() as int);
        assert(at.subrange(0, i - 1) == bt.subrange(0, i - 1)) by {
            assert(at.subrange(0, i - 1) =~= a.subrange(0, i).subrange(1, i));
            assert(bt.subrange(0, i - 1) =~= b.subrange(0, i).subrange(1, i));
        }
        assert(at[i - 1] == a[i]);
        assert(bt[i - 1] == b[i]);
        lemma_lex_prefix(at, bt, i - 1);
    }
}

/// The first `i` bytes agree and one string ended at `i` (or both did): the shorter sorts first, equal strings
/// are equal.
proof fn lemma_lex_prefix_end(a: Seq<u8>, b: Seq<u8>, i: int)
    requires
        0 <= i <= a.len(),
        i <= b.len(),
        a.subrange(0, i) == b.subrange(0, i),
        i == a.len() || i == b.len(),
    ensures
        lex_lt(a, b) <==> a.len() < b.len(),
        lex_lt(b, a) <==> b.len() < a.len(),
        a == b <==> a.len() == b.len(),
    decreases i,
{
    if i > 0 {
        assert(a.subrange(0, i)[0] == a[0]);
        assert(b.subrange(0, i)[0] == b[0]);
        assert(a[0] == b[0]);
        let at = a.subrange(1, a.len() as int);
        let bt = b.subrange(1, b.len() as int);
        assert(at.subrange(0, i - 1) == bt.subrange(0, i - 1)) by {
            assert(at.subrange(0, i - 1) =~= a.subrange(0, i).subrange(1, i));
            assert(bt.subrange(0, i - 1) =~= b.subrange(0, i).subrange(1, i));
        }
        lemma_lex_prefix_end(at, bt, i - 1);
        if a.len() == b.len() && at == bt {
            assert(a =~= b) by {
                assert forall|k: int| 0 <= k < a.len() implies a[k] == b[k] by {
                    if k > 0 {
                        assert(at[k - 1] == bt[k - 1]);
                    }
                }
            }
        }
    } else {
        if a.len() == 0 && b.len() == 0 {
            assert(a =~= b);
        }
    }
}

/// LG8: whether `a` sorts before `b` in the merge.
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
    let c = bytes_cmp(a.name, b.name);
    match c {
        Cmp::Lt => return true,
        Cmp::Gt => return false,
        Cmp::Eq => {},
    }
    if cfg!(feature = "mut_merge_ignores_run") {
        return a.offset < b.offset;
    }
    if a.run != b.run {
        return a.run < b.run;
    }
    a.offset < b.offset
}

/// LG8, LG9: which of the heads (the next line of each job being merged) comes first: one no other sorts
/// before. A merge that takes it and then the next line of that job emits every line once, in the order, and
/// each job's lines in its own.
pub fn merge_pick(heads: &[Key]) -> (i: usize)
    requires
        heads@.len() > 0,
    ensures
        i < heads@.len(),
        forall|j: int| 0 <= j < heads@.len() ==> !key_lt(heads@[j], heads@[i as int]),
{
    let mut best: usize = 0;
    let mut j: usize = 1;
    proof {
        lemma_key_order(heads@[0], heads@[0], heads@[0]);
    }
    while j < heads.len()
        invariant
            1 <= j <= heads@.len(),
            best < j,
            forall|k: int| 0 <= k < j ==> !key_lt(heads@[k], heads@[best as int]),
        decreases heads@.len() - j,
    {
        let lt = merge_lt(&heads[j], &heads[best]);
        let take = if cfg!(feature = "mut_merge_pick_last") { true } else { lt };
        if take {
            proof {
                // `heads[j]` sorts before the best so far, so nothing before `j` sorts before it either.
                assert forall|k: int| 0 <= k < j + 1 implies !key_lt(heads@[k], heads@[j as int]) by {
                    if k < j {
                        lemma_key_order(heads@[k], heads@[best as int], heads@[j as int]);
                        lemma_key_order(heads@[k], heads@[j as int], heads@[best as int]);
                    } else {
                        lemma_key_order(heads@[j as int], heads@[j as int], heads@[j as int]);
                    }
                }
            }
            best = j;
        }
        j += 1;
    }
    best
}

} // verus!
