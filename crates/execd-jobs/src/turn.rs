//! How long the keeper reads one pipe before it goes to the next.
//!
//! A program that writes flat out has filled its pipe again by the time the keeper has written what it took. Read
//! on, it is done and out of the way; read once a round, every loud program takes as long as all of them. So a
//! pipe that came back full is read again, up to [`TURN_READS`] times. Every listed pipe gets one turn a round, so
//! a turn's bound is what no pipe starves by ([`no_pipe_starves`]).

use vstd::prelude::*;

verus! {

/// The most reads of a turn, both of a program's streams counted.
pub const TURN_READS: u32 = 8;

/// A turn that has taken this long, in nanoseconds, ends: on a slow disk a turn is one read, as long as the next
/// pipe waited before turns.
pub const TURN_NS: u64 = 1_000_000;

/// What a turn does next.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// The turn is over: the next listed pipe.
    End,
    /// The program's other stream, if it holds anything, and then the same pipe again. The other goes first so
    /// that a turn never carries a program's stdout past its stderr.
    OtherThenSame,
    /// The same pipe alone: never in a turn (`mut_turn_passes_sibling`).
    Same,
}

/// After a read of a turn, `reads` made so far in it, of either stream. `full`: the last read of the pipe whose
/// turn it is filled the buffer. `took_ns`: how long the turn has run.
pub fn turn_next(reads: u32, full: bool, took_ns: u64) -> (r: Next)
    ensures
        r != Next::End <==> reads < TURN_READS && full && took_ns < TURN_NS,
        r != Next::Same,
{
    #[cfg(feature = "mut_turn_unbounded")]
    let more = true;
    #[cfg(not(feature = "mut_turn_unbounded"))]
    let more = reads < TURN_READS;
    #[cfg(feature = "mut_turn_outlasts")]
    let in_time = true;
    #[cfg(not(feature = "mut_turn_outlasts"))]
    let in_time = took_ns < TURN_NS;
    if !(more && full && in_time) {
        return Next::End;
    }
    #[cfg(feature = "mut_turn_passes_sibling")]
    let next = Next::Same;
    #[cfg(not(feature = "mut_turn_passes_sibling"))]
    let next = Next::OtherThenSame;
    next
}

/// The reads made in turns of these lengths.
pub open spec fn reads_in(turns: Seq<nat>) -> nat
    decreases turns.len(),
{
    if turns.len() == 0 {
        0
    } else {
        reads_in(turns.drop_last()) + turns.last()
    }
}

/// A listed pipe waits, at most, for [`TURN_READS`] reads and one more of each turn before it, however loud
/// they are (the one more: the pipe's own read after the other stream's was the last the turn had room for).
pub proof fn no_pipe_starves(before: Seq<nat>)
    requires
        forall|i: int| 0 <= i < before.len() ==> #[trigger] before[i] <= TURN_READS + 1,
    ensures
        reads_in(before) <= before.len() * (TURN_READS + 1),
    decreases before.len(),
{
    if before.len() > 0 {
        no_pipe_starves(before.drop_last());
        assert((before.len() - 1) * (TURN_READS + 1) + (TURN_READS + 1) == before.len() * (TURN_READS + 1))
            by (nonlinear_arith);
    }
}

} // verus!
