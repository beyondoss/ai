//! The stdin fence's decisions, and the proof that no older writer's bytes follow a newer one's. A module of
//! its own so that its facts stay out of the other proofs' context.

use vstd::prelude::*;

verus! {

// ---------------------------------------------------------------------------------------------
// The stdin fence: a writer takes the stream and is given a number above every one before it; only a
// write naming the current number is let in. `None` is a write with no fence, or a stdin never taken.
// ---------------------------------------------------------------------------------------------

/// The order of fences: none is below every number.
pub open spec fn fence_le(a: Option<u64>, b: Option<u64>) -> bool {
    a is None || (b is Some && a->0 <= b->0)
}

pub open spec fn fence_lt(a: Option<u64>, b: Option<u64>) -> bool {
    fence_le(a, b) && a != b
}

/// F1: the number a take is given: strictly above the current one, so it is nobody else's. `None`, and
/// only then, once every number was given.
pub fn fence_take(current: Option<u64>) -> (r: Option<u64>)
    ensures
        r is None <==> current == Some(u64::MAX),
        r is Some ==> fence_lt(current, r),
{
    if cfg!(feature = "mut_stdin_fence_take_same") && current.is_some() {
        return current;
    }
    match current {
        None => Some(1),
        Some(c) => if c < u64::MAX {
            Some(c + 1)
        } else {
            None
        },
    }
}

/// F1, F2: whether a write naming `asked` may start, take the pipe, wait, or go on: it names the current
/// number, or none where none was ever given. The shell asks at the door, at every wait and before every
/// byte it hands to the pipe. The `<==>` is the completeness half: the writer of the last take is never
/// refused.
pub fn fence_admit(current: Option<u64>, asked: Option<u64>) -> (r: bool)
    ensures
        r <==> asked == current,
{
    match (current, asked) {
        (None, None) => true,
        (Some(_), None) => cfg!(feature = "mut_stdin_fence_unfenced_admitted"),
        (None, Some(_)) => cfg!(feature = "mut_stdin_fence_unknown_admitted"),
        (Some(c), Some(a)) => {
            a == c || (a < c && cfg!(feature = "mut_stdin_fence_lower_admitted")) || (a > c && cfg!(
                feature = "mut_stdin_fence_unknown_admitted"
            ))
        },
    }
}

/// One job's stdin as the fence sees it: the number of the last take, the fence of the writer that has the
/// pipe (the shell's mutex: one at a time), and the fence of the last byte that landed.
pub struct Door {
    pub current: Option<u64>,
    pub holder: Option<Option<u64>>,
    pub landed: Option<u64>,
}

pub open spec fn door_inv(d: Door) -> bool {
    &&& fence_le(d.landed, d.current)
    &&& (d.holder is Some ==> fence_le(d.landed, d.holder->0) && fence_le(d.holder->0, d.current))
}

/// F3: two writers of different fences never interleave, and an older one never lands after a newer one.
/// Over the shell's four steps on one stdin, from any state reached (`door_inv`, true of a new stdin): a
/// take gets a number (`fence_take`), a write takes the free pipe while it is admitted (`fence_admit`), lands
/// bytes while it has the pipe (whatever was taken since), and leaves. The fence of what lands never goes
/// down, and every take that is given a number raises the current one (F1: with `lemma_takes_differ`).
pub fn door_step(d: &mut Door, mine: Option<u64>, step: u8)
    requires
        door_inv(*old(d)),
        // A writer that takes the pipe was admitted, so its fence is not above the current one.
        fence_le(mine, old(d).current),
    ensures
        door_inv(*final(d)),
        fence_le(old(d).landed, final(d).landed),
        fence_le(old(d).current, final(d).current),
        step == 0 && old(d).current != Some(u64::MAX) ==> fence_lt(old(d).current, final(d).current),
        old(d).holder is Some && step < 3 ==> final(d).holder == old(d).holder,
{
    if step == 0 {
        if let Some(given) = fence_take(d.current) {
            d.current = Some(given);
        }
    } else if step == 1 {
        if d.holder.is_none() && fence_admit(d.current, mine) {
            d.holder = Some(mine);
        }
    } else if step == 2 {
        if let Some(h) = d.holder {
            d.landed = h;
        }
    } else {
        d.holder = None;
    }
}

/// F1: two takes are never given the same number. `later` is the current one at the second take: the first
/// take's number or above (`door_step`: it never goes down), and the second is strictly above it
/// (`fence_take`).
pub proof fn lemma_takes_differ(first: Option<u64>, later: Option<u64>, second: Option<u64>)
    requires
        fence_le(first, later),
        fence_lt(later, second),
    ensures
        fence_lt(first, second),
{
}

/// F4 (liveness): an older waiting write always ends. Once a take came `fence_admit` says no to it, and
/// after every later one it still does; under F3 of `lemma_stdin_progress` (the task runs when the fence
/// changes) the write is answered.
pub proof fn lemma_superseded_for_good(current: Option<u64>, mine: Option<u64>, later: Option<u64>)
    requires
        fence_le(mine, current),
        current != mine,
        fence_le(current, later),
    ensures
        later != mine,
        fence_le(mine, later),
{
}

} // verus!
