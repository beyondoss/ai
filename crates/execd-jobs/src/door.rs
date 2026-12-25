//! The stdin fence's decisions, and the proof that no lower writer's bytes follow a higher one's. A module of
//! its own so that its facts stay out of the other proofs' context.

use vstd::prelude::*;

verus! {

// ---------------------------------------------------------------------------------------------
// The stdin fence: a write may name one, and a higher one takes the stream from every lower one.
// `None` is a write with no fence, or a stdin that never saw one.
// ---------------------------------------------------------------------------------------------

/// The order of fences: none is below every number.
pub open spec fn fence_le(a: Option<u64>, b: Option<u64>) -> bool {
    a is None || (b is Some && a->0 <= b->0)
}

/// F1: whether a write naming `asked` may start on a stdin whose highest fence is `current`. It is then
/// the highest (`asked`), so the fence never goes down. The `<==>` is the completeness half: the writer
/// with the highest fence, and any higher one, is never refused. A write with no fence goes only where
/// none was ever named.
pub fn fence_admit(current: Option<u64>, asked: Option<u64>) -> (r: bool)
    ensures
        r <==> (if asked is None { current is None } else { fence_le(current, asked) }),
        r ==> fence_le(current, asked),
{
    match (current, asked) {
        (None, None) => true,
        (Some(_), None) => cfg!(feature = "mut_stdin_fence_unfenced_admitted"),
        (None, Some(_)) => true,
        (Some(c), Some(a)) => {
            if cfg!(feature = "mut_stdin_fence_newest_refused") {
                c < a
            } else {
                c <= a || cfg!(feature = "mut_stdin_fence_lower_admitted")
            }
        },
    }
}

/// F2: whether an admitted writer of `mine` may still take the pipe, wait, or go on: no other fence came.
/// The shell asks at every wait and before every byte it hands to the pipe.
pub fn fence_holds(current: Option<u64>, mine: Option<u64>) -> (r: bool)
    ensures
        r <==> current == mine,
{
    if cfg!(feature = "mut_stdin_fence_waiter_stays") {
        return true;
    }
    match (current, mine) {
        (None, None) => true,
        (Some(c), Some(m)) => c == m,
        _ => false,
    }
}

/// One job's stdin as the fence sees it: the highest fence named, the fence of the writer that has the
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

/// F3: two writers of different fences never interleave, and a lower one never lands after a higher one.
/// Over the shell's four steps on one stdin, from any state reached (`door_inv`, true of a new stdin): a
/// write asks (`fence_admit`), takes the free pipe while it holds (`fence_holds`), lands bytes while it
/// has the pipe (whatever has been asked since), and leaves. The fence of what lands never goes down.
pub fn door_step(d: &mut Door, ask: Option<u64>, mine: Option<u64>, step: u8)
    requires
        door_inv(*old(d)),
        // A writer that takes the pipe was admitted, so its fence is not above the highest one.
        fence_le(mine, old(d).current),
    ensures
        door_inv(*final(d)),
        fence_le(old(d).landed, final(d).landed),
        fence_le(old(d).current, final(d).current),
        old(d).holder is Some && step < 3 ==> final(d).holder == old(d).holder,
{
    if step == 0 {
        if fence_admit(d.current, ask) {
            d.current = ask;
        }
    } else if step == 1 {
        if d.holder.is_none() && fence_holds(d.current, mine) {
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

/// F4 (liveness): an older waiting write always ends. Once a higher fence is admitted `fence_holds` says
/// no to it, and after every later admission it still does; under F3 of `lemma_stdin_progress` (the task
/// runs when the fence changes) the write is answered.
pub proof fn lemma_superseded_for_good(current: Option<u64>, mine: Option<u64>, asked: Option<u64>)
    requires
        fence_le(mine, current),
        current != mine,
        asked is Some ==> fence_le(current, asked),
        asked is None ==> current is None,
    ensures
        asked != mine,
        fence_le(mine, asked),
{
}

} // verus!
