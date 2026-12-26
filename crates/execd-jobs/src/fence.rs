//! A job's cgroup fence: which processes are the job's, how a kill reaches them, when the job has
//! ended, and what a restart does with a job's cgroup. `execd` (`fence.rs`, `proc.rs`) performs
//! what these decide and calls these very functions; what the properties say is in `README.md` (F1
//! to F7).
//!
//! A job is *fenced* when execd made a cgroup for it and its first process was born in it: every
//! process the job starts is in that cgroup whatever it does to its group, its session or its
//! environment. A job execd could not make a cgroup for is *unfenced*, and keeps what a job was
//! before: its process group plus every process carrying its mark.

use vstd::prelude::*;

verus! {

/// F1. A job is fenced exactly when a cgroup was made for it. Never a claim without the cgroup: a
/// job reported fenced that is not would have a kill that reaches nothing.
pub fn is_fenced(made: bool) -> (r: bool)
    ensures
        r == made,
{
    if cfg!(feature = "mut_fence_claims_fenced_without_cgroup") {
        true
    } else {
        made
    }
}

/// Where a job's members are read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    /// The job's cgroup (`cgroup.procs`).
    Cgroup,
    /// The group plus the processes that carry the mark, by reading `/proc`.
    Scan,
}

/// F3. A fenced job's members, and so its survivors after a kill, are what its cgroup holds; an
/// unfenced job's are what a scan finds. A survivor of a fenced job that left its group and cleared
/// its environment is still in the cgroup, and a scan cannot see it.
pub fn members_source(fenced: bool) -> (r: Source)
    ensures
        fenced ==> r == Source::Cgroup,
        !fenced ==> r == Source::Scan,
{
    if cfg!(feature = "mut_fence_survivors_from_scan") {
        Source::Scan
    } else if fenced {
        Source::Cgroup
    } else {
        Source::Scan
    }
}

/// How one signal reaches a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KillPlan {
    /// Every member is found in the cgroup, not by a scan.
    pub from_cgroup: bool,
    /// The cgroup is killed whole (`cgroup.kill`), after the signal went to every member.
    pub cgroup_kill: bool,
}

/// F2. A fenced job's signal goes to every member of its cgroup, and `SIGKILL` is followed by
/// `cgroup.kill`, which leaves the cgroup empty whatever raced the signal (a fork in flight). A
/// signal other than `SIGKILL` is never turned into a kill. An unfenced job has no cgroup to kill.
pub fn kill_plan(fenced: bool, sigkill: bool) -> (r: KillPlan)
    ensures
        r.from_cgroup == fenced,
        r.cgroup_kill == (fenced && sigkill),
{
    let cgroup_kill = if cfg!(feature = "mut_fence_kill_skips_cgroup_kill") {
        false
    } else {
        fenced && sigkill
    };
    KillPlan { from_cgroup: fenced, cgroup_kill }
}

/// F4. A job has ended when its leader has exited and nothing is left in it: for a fenced job
/// `members_empty` is the cgroup's, for an unfenced one the scan's (the rule a job always had). A
/// process the leader started that outlives it, wherever it went, keeps the job running. The
/// completeness half (the liveness partner, no refusal without a cause): a leader that has exited
/// and a job with no member is always ended.
pub fn job_ended(fenced: bool, leader_exited: bool, members_empty: bool) -> (r: bool)
    ensures
        fenced ==> (r <==> (leader_exited && members_empty)),
        !fenced ==> (r <==> members_empty),
        (leader_exited && members_empty) ==> r,
{
    if fenced {
        if cfg!(feature = "mut_fence_end_ignores_cgroup") {
            leader_exited
        } else {
            leader_exited && members_empty
        }
    } else {
        members_empty
    }
}

/// F6. Whether a start with no key writes an intent row before it spawns: exactly where no cgroup could be made
/// for it. A fenced job cut off before its group is saved is found by its cgroup ([`orphan_action`]); an unfenced
/// one only by the mark its row holds (K11). A keyed start has its claim already.
pub fn unnamed_intent(keyed: bool, fenced: bool) -> (r: bool)
    ensures
        r == (!keyed && !fenced),
{
    if cfg!(feature = "mut_unfenced_start_unnamed") {
        return false;
    }
    !keyed && !fenced
}

/// F7. Whether a command or a job ran out of memory: `Some(true)` exactly when the kernel counted a kill in its
/// cgroup since it was given it. `before` is the count then (a kept cgroup had other commands), `now` the count at
/// its end; `None`: it cannot be counted, and nothing is claimed. An exit status never enters: 137 is any `SIGKILL`,
/// and a shell whose child was killed can exit 0.
pub fn oom_killed(before: u64, now: Option<u64>) -> (r: Option<bool>)
    ensures
        now is None ==> r is None,
        now is Some ==> r == Some(now->0 > before),
{
    match now {
        None => None,
        Some(n) => {
            if cfg!(feature = "mut_oom_blames_next") {
                Some(n > 0)
            } else {
                Some(n > before)
            }
        },
    }
}

/// What a restart does with a job cgroup it found under its base.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Orphan {
    /// The ledger names it and it holds processes or may: the job is adopted, its members watched.
    Adopt,
    /// Nothing names it: whatever runs in it is killed, and the directory is removed.
    Kill,
}

/// F5. A job cgroup the ledger names is adopted, never killed (the job is alive across the
/// restart); one it does not name belongs to a job nobody can find or end, and is killed whole and
/// removed, so no process runs unseen. The completeness half: a cgroup that is not named is always
/// cleared, and one that is named is always adopted.
pub fn orphan_action(in_ledger: bool) -> (r: Orphan)
    ensures
        in_ledger <==> r == Orphan::Adopt,
        !in_ledger <==> r == Orphan::Kill,
{
    if cfg!(feature = "mut_fence_orphan_survives") {
        Orphan::Adopt
    } else if in_ledger {
        Orphan::Adopt
    } else {
        Orphan::Kill
    }
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fenced_job_ends_when_its_leader_and_its_cgroup_are_gone() {
        assert!(job_ended(true, true, true));
        assert!(!job_ended(true, true, false), "a member left");
        assert!(!job_ended(true, false, true), "the leader runs");
        assert!(job_ended(false, false, true), "the old rule");
    }

    #[test]
    fn only_a_made_cgroup_fences_and_sigkill_kills_it_whole() {
        assert!(!is_fenced(false));
        assert_eq!(members_source(true), Source::Cgroup);
        assert_eq!(members_source(false), Source::Scan);
        assert!(kill_plan(true, true).cgroup_kill);
        assert!(!kill_plan(true, false).cgroup_kill);
        assert!(!kill_plan(false, true).cgroup_kill);
        assert_eq!(orphan_action(false), Orphan::Kill);
        assert_eq!(orphan_action(true), Orphan::Adopt);
    }
}
