//! The one total for the output kept of all running jobs (P23): whether a start's claim fits, what each job
//! may keep when the jobs together want more than the total, and the retention its ring is then given.
//!
//! A job **wants** the server's retention (`default`), or what its start asked for. The **level** is the most
//! any job may keep: max-min fair, so the largest want loses first and no job that wants less than an even
//! share loses anything. It is computed when a job starts or ends, never on a write.

use vstd::prelude::*;

verus! {

/// What the jobs `from..` keep when none keeps more than `level`.
pub open spec fn kept(wants: Seq<u64>, level: int, from: int) -> int
    decreases wants.len() - from,
{
    if from < 0 || from >= wants.len() {
        0
    } else {
        (if wants[from] < level { wants[from] as int } else { level }) + kept(wants, level, from + 1)
    }
}

pub open spec fn sorted(wants: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < wants.len() ==> wants[i] <= wants[j]
}

proof fn lemma_kept_at_most(wants: Seq<u64>, level: int, from: int)
    requires
        0 <= from <= wants.len(),
    ensures
        kept(wants, level, from) <= (wants.len() - from) * level,
    decreases wants.len() - from,
{
    if from < wants.len() {
        lemma_kept_at_most(wants, level, from + 1);
        assert((wants.len() - from) * level == (wants.len() - (from + 1)) * level + level) by (nonlinear_arith);
    } else {
        assert((wants.len() - from) * level == 0) by (nonlinear_arith)
            requires wants.len() - from == 0;
    }
}

proof fn lemma_kept_at_least(wants: Seq<u64>, least: int, level: int, from: int)
    requires
        0 <= from <= wants.len(),
        least <= level,
        forall|j: int| from <= j < wants.len() ==> wants[j] >= least,
    ensures
        kept(wants, level, from) >= (wants.len() - from) * least,
    decreases wants.len() - from,
{
    if from < wants.len() {
        lemma_kept_at_least(wants, least, level, from + 1);
        assert((wants.len() - from) * least == (wants.len() - (from + 1)) * least + least) by (nonlinear_arith);
    } else {
        assert((wants.len() - from) * least == 0) by (nonlinear_arith)
            requires wants.len() - from == 0;
    }
}

/// The level for the running jobs' `wants` (ascending) under `total`: `u64::MAX` when everything fits.
/// The sum of what the jobs then keep never passes `total`; no level is below an even share `total / n`; and
/// nothing is taken from anyone while everything fits.
#[allow(clippy::assign_op_pattern)] // Verus takes the plain form
pub fn water_level(wants: &Vec<u64>, total: u64) -> (r: u64)
    ensures
        kept(wants@, r as int, 0) <= total,
        wants@.len() > 0 ==> r >= total as int / wants@.len() as int,
        sorted(wants@) && kept(wants@, u64::MAX as int, 0) <= total ==> r == u64::MAX,
{
    let n = wants.len();
    let mut rem = total;
    let mut i: usize = 0;
    let ghost even: int = if n > 0 { total as int / n as int } else { 0 };
    proof {
        if n > 0 {
            vstd::arithmetic::div_mod::lemma_fundamental_div_mod(total as int, n as int);
            assert(even * n as int == n as int * even) by (nonlinear_arith);
        }
        assert((n - 0) * even == n as int * even) by (nonlinear_arith);
    }
    while i < n
        invariant
            0 <= i <= n,
            n == wants@.len(),
            rem <= total,
            n > 0 ==> even == total as int / n as int,
            even >= 0,
            rem >= (n - i) * even,
            forall|l: int| kept(wants@, l, 0) <= (total - rem) + #[trigger] kept(wants@, l, i as int),
            sorted(wants@) && kept(wants@, u64::MAX as int, 0) <= total
                ==> kept(wants@, u64::MAX as int, i as int) <= rem,
        decreases n - i,
    {
        let left = (n - i) as u64;
        let share = rem / left;
        let w = wants[i];
        proof {
            vstd::arithmetic::div_mod::lemma_fundamental_div_mod(rem as int, left as int);
            assert(left as int * share as int <= rem);
            assert(share >= even) by {
                vstd::arithmetic::div_mod::lemma_div_is_ordered(left as int * even, rem as int, left as int);
                vstd::arithmetic::div_mod::lemma_div_multiples_vanish(even, left as int);
            }
        }
        if w > share {
            proof {
                lemma_kept_at_most(wants@, share as int, i as int);
                assert((wants@.len() - i) * share as int == left as int * share as int);
                assert(kept(wants@, share as int, 0) <= (total - rem) + kept(wants@, share as int, i as int));
                if sorted(wants@) && kept(wants@, u64::MAX as int, 0) <= total {
                    lemma_kept_at_least(wants@, share + 1, u64::MAX as int, i as int);
                    assert(left as int * (share + 1) == left as int * share + left) by (nonlinear_arith);
                    assert(false);
                }
            }
            if cfg!(feature = "mut_running_share_over") {
                return share + 1;
            }
            return share;
        }
        proof {
            assert(left as int * share as int == share + (left - 1) * share) by (nonlinear_arith);
            assert((left - 1) * share >= (left - 1) * even) by (nonlinear_arith)
                requires left >= 1, share >= even;
        }
        proof {
            assert(kept(wants@, u64::MAX as int, i as int) == w + kept(wants@, u64::MAX as int, i + 1));
            assert forall|l: int| #![trigger kept(wants@, l, 0)]
                kept(wants@, l, 0) <= (total - rem + w) + kept(wants@, l, i + 1) by {
                assert(kept(wants@, l, 0) <= (total - rem) + kept(wants@, l, i as int));
                assert(kept(wants@, l, i as int) <= w + kept(wants@, l, i + 1));
            }
        }
        rem = rem - w;
        i = i + 1;
    }
    proof {
        assert(kept(wants@, u64::MAX as int, i as int) == 0);
        assert(kept(wants@, u64::MAX as int, 0) <= (total - rem) + kept(wants@, u64::MAX as int, i as int));
    }
    u64::MAX
}

/// Whether a start's claim fits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claim {
    Fits,
    /// It does not; `fits` is the most this start could ask for now.
    Over { fits: u64 },
}

/// Whether a start that wants `want` bytes is taken, with `others` the sum of what the running jobs want. A
/// start that asks for no more than `default` is never refused; one that asks for more is taken exactly when
/// everything wanted still fits in `total` (0: no total).
pub fn claim(want: u64, default: u64, others: u64, total: u64) -> (r: Claim)
    ensures
        r == Claim::Fits <==> (total == 0 || want <= default || others + want <= total),
        r matches Claim::Over { fits } ==> fits == if total - others > default { (total - others) as u64 } else { default },
{
    if total == 0 || want <= default {
        return Claim::Fits;
    }
    let room = if others < total { total - others } else { 0 };
    let others_counted = if cfg!(feature = "mut_running_claim_ignores_others") { total } else { room };
    if want <= others_counted {
        Claim::Fits
    } else {
        Claim::Over { fits: if room > default { room } else { default } }
    }
}

/// The text a running job's writer is told to keep: what it wants while the level allows it, else so much that the
/// log keeps no more than the level. The writer keeps at least what it is told and under a `segment` more
/// (`execd_log::retire`, L1), so under a level that `segment` comes off first; when the level is under a segment
/// the writer is told nothing, and keeps its newest segment alone.
pub fn level_retain(want: u64, level: u64, segment: u64) -> (r: u64)
    requires
        segment > 0,
    ensures
        level >= want ==> r == want,
        // Told this, "under `r + segment`" is at most the level.
        level < want && level + 1 >= segment ==> r + segment == level + 1,
        level < want && level + 1 < segment ==> r == 0,
{
    if level >= want {
        want
    } else if cfg!(feature = "mut_level_forgets_segment") {
        level
    } else if level >= segment - 1 {
        level - (segment - 1)
    } else {
        0
    }
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    fn kept_under(wants: &[u64], level: u64) -> u64 {
        wants.iter().map(|&w| w.min(level)).sum()
    }

    /// `mut_running_share_over`.
    #[test]
    fn what_the_running_jobs_keep_never_passes_the_total() {
        for wants in [
            vec![8, 8, 8],
            vec![8, 8, 200],
            vec![1; 40],
            vec![8; 40],
            vec![3, 9, 27, 81],
        ] {
            for total in [0u64, 1, 7, 24, 100, 1000] {
                let level = water_level(&wants, total);
                assert!(kept_under(&wants, level) <= total, "{wants:?} {total}");
                assert!(level >= total / wants.len() as u64);
                if kept_under(&wants, u64::MAX) <= total {
                    assert_eq!(level, u64::MAX);
                }
            }
        }
        // The largest loses first: the small ones keep what they want.
        assert_eq!(water_level(&vec![8, 8, 200], 100), 84);
        assert_eq!(water_level(&Vec::new(), 5), u64::MAX);
    }

    /// `mut_running_claim_ignores_others`.
    #[test]
    fn a_claim_fits_exactly_when_everything_wanted_fits() {
        assert_eq!(claim(100, 8, 0, 100), Claim::Fits);
        assert_eq!(claim(60, 8, 40, 100), Claim::Fits);
        assert_eq!(claim(61, 8, 40, 100), Claim::Over { fits: 60 });
        assert_eq!(claim(9, 8, 96, 100), Claim::Over { fits: 8 });
        // The default is never refused, and no total refuses nothing.
        assert_eq!(claim(8, 8, 1000, 100), Claim::Fits);
        assert_eq!(claim(1000, 8, 1000, 0), Claim::Fits);
    }

    /// `mut_level_forgets_segment`: a job over the level is told a segment less, so what it keeps is within it.
    #[test]
    fn a_shrunk_job_keeps_no_more_than_the_level() {
        assert_eq!(level_retain(8, 8, 4), 8);
        assert_eq!(level_retain(80, 10, 4), 7);
        assert_eq!(level_retain(80, 2, 4), 0);
    }
}
