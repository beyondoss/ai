//! Where a job's tail drains: on the shared writer pool, or on a hot lane, a thread of its own that holds a
//! disk-writer permit while a reader is attached and wakes with no pool hop and no permit wait. The decisions
//! are pure functions; `execd::jobs` (`Tailing`) calls them (`tests/faults.rs` goes red under the
//! `mut_tail_lane_*` features). What the properties say is in `README.md` (TR1 to TR3, and TR7 for when read
//! bytes are given back).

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

/// How many times a job that has ended is read again before its unread output is declared lost.
pub const READ_TRIES: u32 = 8;

/// TR4: whether a tail stops trying to read a spool that refused `failed` reads in a row. `ended`:
/// nothing writes the job's files any more, so its end waits on this read.
///
/// - A job that has not ended is never given up on: the bytes are in its file, and a later read may
///   take them.
/// - TR5 (TR4's liveness partner): an ended job is given up on after [`READ_TRIES`] failures, so its
///   end is always reached; `failed` grows by one a try, and `READ_TRIES - failed` ranks the retries.
pub fn read_gives_up(ended: bool, failed: u32) -> (r: bool)
    ensures
        r == (ended && failed >= READ_TRIES),
{
    if cfg!(feature = "mut_read_gives_up_running") {
        return failed >= READ_TRIES;
    }
    if cfg!(feature = "mut_read_never_gives_up") {
        return false;
    }
    ended && failed >= READ_TRIES
}

/// TR6: the bytes of a spool file that were given up on: what the file holds past `off`, the next
/// byte to read. `len`: the file's length, `None` when that cannot be asked either. A loss of
/// unknown size is still a loss: at least one byte, so a reader is shown a gap.
pub fn lost_bytes(len: Option<u64>, off: u64) -> (r: u64)
    ensures
        len is None ==> r == 1,
        len is Some && len->Some_0 > off ==> r == len->Some_0 - off,
        len is Some && len->Some_0 <= off ==> r == 0,
{
    if cfg!(feature = "mut_read_error_is_eof") {
        return 0;
    }
    match len {
        None => 1,
        Some(l) => if l > off { l - off } else { 0 },
    }
}

/// Free bytes on the spool's filesystem below which nothing is put off: more than all the batches that run at once
/// (`execd::DISK_WRITERS`, at a few MiB each) can hold back.
pub const RECLAIM_ROOM: u64 = 134_217_728;

/// TR7: whether what a tail has read (the spool's prefix, the ring's evicted chunks) is returned to the
/// filesystem now, or left for the end of the batch. Returning is a hole punch, which writes the range to disk
/// first: once for a batch's range costs far less than once a piece. `free`: the filesystem's free bytes, `None`
/// when it cannot say.
///
/// - TR7: with less than [`RECLAIM_ROOM`] free, or unknown, nothing is put off, so a chunk is never refused for
///   room that a punch would have made.
/// - TR8 (TR7's liveness partner): at the end of a batch it is always now, so nothing read stays held past it.
pub fn reclaim_now(batch_over: bool, free: Option<u64>) -> (r: bool)
    ensures
        r <==> (batch_over || free is None || free->Some_0 < RECLAIM_ROOM),
{
    if cfg!(feature = "mut_reclaim_ignores_room") {
        return batch_over;
    }
    if cfg!(feature = "mut_reclaim_never") {
        return false;
    }
    match free {
        None => true,
        Some(f) => batch_over || f < RECLAIM_ROOM,
    }
}

} // verus!
