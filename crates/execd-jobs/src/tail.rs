//! Where a job's tail runs its batch: on the runtime thread for a small first round with a reader waiting, on a
//! writer thread for everything else. The decision is a pure function; `execd::jobs` (`JobTail::flush`) calls
//! it and the structure test pins that it does. What the properties say is in `README.md` (TR1 to TR3).

use vstd::prelude::*;

verus! {

/// Rounds of a tail's flush that may run on the runtime thread (see [`tail_inline`]).
pub const INLINE_ROUNDS: u32 = 1;

/// Bytes one inline round reads from each stream: a keystroke's echo, a prompt, a log line; a burst is the
/// off-runtime path's.
pub const INLINE_BYTES: usize = 4096;

/// A batch that ran inline for longer than this (microseconds) was on a slow disk.
pub const INLINE_SLOW_US: u64 = 1000;

/// TR1, TR2: whether a tail's next batch runs inline, on the runtime thread. `false`: on a writer thread, holding a
/// disk-writer permit, so a stalled disk stalls this job's tail and nobody else. `attached` is whether a stream is
/// open on the job (someone is waiting for the bytes), `slow` whether an inline batch of this job ever took longer
/// than [`INLINE_SLOW_US`] (see [`tail_slow`]), `inline_done` how many rounds this flush already ran inline.
///
/// - TR1: a batch runs on the runtime only for a job with a stream open, whose inline batches were never slow, and
///   only the first [`INLINE_ROUNDS`] rounds of a flush: every other batch holds a permit and runs off the runtime,
///   so a job nobody waits on, a slow disk and a burst never occupy the runtime.
/// - TR2 (the completeness half, TR1's liveness partner): a job with a stream open, no slow batch seen and no round
///   done yet always runs inline, and every other state takes the off-runtime path, which always exists: a batch
///   always has a route, and a flush's runtime time is bounded (the ranking function `INLINE_ROUNDS - inline_done`
///   falls with each inline round until the batch goes off the runtime).
pub fn tail_inline(attached: bool, slow: bool, inline_done: u32) -> (inline: bool)
    ensures
        inline ==> attached && !slow && inline_done < INLINE_ROUNDS,
        (attached && !slow && inline_done < INLINE_ROUNDS) ==> inline,
{
    if cfg!(feature = "mut_tail_inline_unattached") {
        return !slow && inline_done < INLINE_ROUNDS;
    }
    if cfg!(feature = "mut_tail_inline_after_slow") {
        return attached && inline_done < INLINE_ROUNDS;
    }
    if cfg!(feature = "mut_tail_inline_unbounded") {
        return attached && !slow;
    }
    if cfg!(feature = "mut_tail_never_inline") {
        return false;
    }
    attached && !slow && inline_done < INLINE_ROUNDS
}

/// TR3: whether a job's inline batches are slow, after one that took `elapsed_us`: once slow, always slow, so
/// a disk that stalled the runtime once never does it again for this job, and a batch over
/// [`INLINE_SLOW_US`] makes it slow.
pub fn tail_slow(slow: bool, elapsed_us: u64) -> (s: bool)
    ensures
        s == (slow || elapsed_us > INLINE_SLOW_US),
{
    if cfg!(feature = "mut_tail_slow_forgets") {
        return elapsed_us > INLINE_SLOW_US;
    }
    if cfg!(feature = "mut_tail_slow_never") {
        return slow;
    }
    slow || elapsed_us > INLINE_SLOW_US
}

} // verus!
