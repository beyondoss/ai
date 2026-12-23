//! The order in which what execd knows of its jobs reaches the disk: what a save writes, what a failed write or
//! sync leaves owed, when an end may be recorded, and what a restart believes of it. The decisions are pure
//! functions; `execd::ledger` and `execd::jobs` call them and `crates/execd/tests/persist_model.rs` drives the
//! same ones through crashes and disk failures. What the properties say is in `README.md` (PS1 to PS8).

use vstd::prelude::*;

verus! {

/// What a save of the table does with the ledger's two files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Write {
    /// The log already says what the table says.
    Nothing,
    /// The rows that differ go on the end of the log.
    Append,
    /// The table is written whole and the log starts again.
    Fold,
}

/// PS1: how a save writes. `repair`: a write or a sync failed, or the log was left cut short, since the table
/// was last written whole. `framed`: every changed row could be made a record. `forced`: a test asked for a
/// fold. `full`: the log has outgrown the table. `empty`: no row differs.
///
/// A log that needs repair is never appended to: what an append would sit behind may not be there to read.
/// Liveness partner: the three answers are each exactly their case, so a change with nothing wrong is written.
pub fn write_way(repair: bool, framed: bool, forced: bool, full: bool, empty: bool) -> (r: Write)
    ensures
        r is Fold <==> (repair || !framed || forced || full),
        r is Nothing <==> (!repair && framed && !forced && !full && empty),
{
    let repair = repair && !cfg!(feature = "mut_ledger_appends_after_failure");
    if !framed || forced || repair || full {
        Write::Fold
    } else if empty {
        Write::Nothing
    } else {
        Write::Append
    }
}

/// PS2: whether a ledger just read is to be written whole before anything is appended to it: always. The
/// execd that wrote it may have seen a sync of its log fail and died before rewriting it, and what is appended
/// behind the pages that sync dropped never reaches the disk. That covers a record cut short (`torn`) and a
/// table that is not there to sit on (`unreadable`).
pub fn load_repair(torn: bool, unreadable: bool) -> (r: bool)
    ensures
        r,
{
    if cfg!(feature = "mut_ledger_appends_past_tail") {
        return unreadable;
    }
    if cfg!(feature = "mut_ledger_appends_after_restart") {
        return torn || unreadable;
    }
    true
}

/// PS9: whether a log's records are applied over the table there: only the one its header names. Length and
/// checksum say what is in a table, not which it is: the number does, so a table that holds what an earlier
/// one did is still another table.
pub fn log_names(named: u64, named_len: u64, named_crc: u32, table: u64, len: u64, crc: u32) -> (r: bool)
    ensures
        r == (named == table && named_len == len && named_crc == crc),
{
    if cfg!(feature = "mut_ledger_ignores_base") {
        return true;
    }
    named == table && named_len == len && named_crc == crc
}

/// PS9: the number of the next table written whole: past every number that may be on disk (`used`).
pub fn next_table(used: u64) -> (r: u64)
    ensures
        used < u64::MAX ==> r > used,
{
    if cfg!(feature = "mut_ledger_reuses_table_number") {
        return used;
    }
    if used == u64::MAX {
        used
    } else {
        used + 1
    }
}

/// PS3: whether a change written to the ledger is then synced.
pub fn sync_runs() -> (r: bool)
    ensures
        r,
{
    !cfg!(feature = "mut_ledger_sync_skipped")
}

/// What one pass of the ledger's sync leaves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Synced {
    /// Nothing is owed.
    Durable,
    /// The pass succeeded, and an earlier failure's rewrite has not been taken up yet: still owed.
    Owed,
    /// The pass failed: the table must be written again whole, and synced.
    Failed,
}

/// PS4: what a sync pass leaves. `repair_pending`: a sync failed and no save has yet written the table whole in
/// answer to it. A later pass of the same file proves nothing of the pages a failed one dropped.
pub fn sync_verdict(ok: bool, repair_pending: bool) -> (r: Synced)
    ensures
        r is Failed <==> !ok,
        r is Durable <==> (ok && !repair_pending),
{
    if !ok {
        Synced::Failed
    } else if repair_pending && !cfg!(feature = "mut_ledger_sync_clears_debt") {
        Synced::Owed
    } else {
        Synced::Durable
    }
}

/// PS5: whether the ledger saves again with no change of any job: exactly while a write or a sync that failed
/// has not been made good. The liveness of the ledger: without it a job whose one save failed stays unsaved.
pub fn retries(unwritten: bool, unsynced: bool) -> (r: bool)
    ensures
        r == (unwritten || unsynced),
{
    if cfg!(feature = "mut_ledger_no_retry") {
        return false;
    }
    unwritten || unsynced
}

/// PS6: whether the row of a job that has ended may say so. `owed`: its output's sync has not run yet.
/// `unvouched`: a sync of it failed, after which no later one proves anything. A tombstone holds no output to
/// protect.
pub fn says_ended(owed: bool, unvouched: bool, tombstoned: bool) -> (r: bool)
    ensures
        r == (tombstoned || (!owed && !unvouched)),
{
    if cfg!(feature = "mut_end_before_output_synced") {
        return true;
    }
    let unvouched = unvouched && !cfg!(feature = "mut_unvouched_output_ended");
    tombstoned || (!owed && !unvouched)
}

/// PS6: the status a row that may not yet say ended carries: the one announced, none for a lost one (`lost`
/// is the lost status, `execd_jobs::LOST_CODE`).
pub fn unended_status(code: i32) -> (r: Option<i32>)
    ensures
        code == crate::LOST_CODE ==> r is None,
        code != crate::LOST_CODE ==> r == Some(code),
{
    if code == crate::LOST_CODE {
        None
    } else {
        Some(code)
    }
}

/// PS7: whether the status in a row saved as running is the job's. It is an end announced before its output
/// was synced, and this boot's page cache still holds that output; another boot's does not.
pub fn status_stands(saved_running: bool, same_boot: bool, has_code: bool) -> (r: bool)
    ensures
        r == (saved_running && same_boot && has_code),
{
    if cfg!(feature = "mut_recover_drops_announced_status") {
        return false;
    }
    if cfg!(feature = "mut_recover_trusts_unsynced_status") {
        return saved_running && has_code;
    }
    saved_running && same_boot && has_code
}

/// PS8: whether a job a restart found over is never vouched for. Its row did not say ended, so nothing says
/// whether a sync of its output had already failed, and after a failed `fsync` another one succeeds and writes
/// nothing. Its row never says ended: a machine crash then loses the job and says so.
pub fn found_over_unvouched(saved_ended: bool, ended: bool, has_output: bool) -> (r: bool)
    ensures
        r == (!saved_ended && ended && has_output),
{
    if cfg!(feature = "mut_recover_vouches_found_over") {
        return false;
    }
    !saved_ended && ended && has_output
}

} // verus!
