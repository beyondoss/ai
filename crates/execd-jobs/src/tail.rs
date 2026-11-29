//! Where a job's tail drains: on the shared writer pool, or on a hot lane, a thread of its own that holds a
//! disk-writer permit while a reader is attached and wakes with no pool hop and no permit wait. The decisions
//! are pure functions; `execd::jobs` (`Tailing`) calls them and the structure test pins that it does. What the
//! properties say is in `README.md` (TR1 to TR3).

use vstd::prelude::*;

verus! {

/// Hot lanes at once, server-wide: half of execd's eight disk-writer permits (`execd::DISK_WRITERS`, which
/// asserts the relation), so parked lanes never hold more than half the writers.
pub const HOT_LANES: usize = 4;

/// TR1, TR2: whether a job's tail takes a hot lane. `attached` is whether a stream is open on the job (someone
/// is waiting for the bytes), `lanes` how many lanes are held now (this one not counted), `permit` whether a
/// disk-writer permit was free to hold.
///
/// - TR1: a lane is taken only for a job with a stream open, under the bound, with a permit in hand: a job
///   nobody watches, a server at its bound and a pool with no free writer all keep the pool path, and the
///   writers a lane holds are a permit each, so lanes and pool batches never exceed `DISK_WRITERS` together.
/// - TR2 (the completeness half, TR1's liveness partner): a job with a stream open, a lane to spare and a
///   permit always takes one, so a refusal clears once the cause does (a lane released, a permit freed). The
///   pool path always exists, so a batch always has a route.
pub fn lane_take(attached: bool, lanes: usize, permit: bool) -> (take: bool)
    ensures
        take ==> attached && lanes < HOT_LANES && permit,
        (attached && lanes < HOT_LANES && permit) ==> take,
{
    if cfg!(feature = "mut_tail_lane_unattached") {
        return lanes < HOT_LANES && permit;
    }
    if cfg!(feature = "mut_tail_lane_over_bound") {
        return attached && permit;
    }
    if cfg!(feature = "mut_tail_lane_no_permit") {
        return attached && lanes < HOT_LANES;
    }
    if cfg!(feature = "mut_tail_lane_never") {
        return false;
    }
    attached && lanes < HOT_LANES && permit
}

/// TR3: whether a lane keeps its thread and permit, asked whenever it wakes: exactly while a stream is open. The
/// last reader leaving releases the permit, so a parked lane never starves the writers of a job nobody watches,
/// and a reader that stays keeps its lane.
pub fn lane_keep(attached: bool) -> (keep: bool)
    ensures
        keep == attached,
{
    if cfg!(feature = "mut_tail_lane_keeps_detached") {
        return true;
    }
    if cfg!(feature = "mut_tail_lane_drops_attached") {
        return false;
    }
    attached
}

} // verus!
