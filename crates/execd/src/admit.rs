//! The server-wide count of requests in flight, admission against [`crate::Options::max_in_flight`], and
//! retirement: the count and the gate are one value ([`execd_jobs::retire::Intake`], proven in Verus) under
//! one lock, so a retire shuts intake and reads the count in one step, and no request slips between.
//!
//! Under `--cfg beyond_loom` the lock is loom's, so the models below explore every interleaving of
//! the real code (`mise run test:loom`).

#[cfg(beyond_loom)]
use loom::sync::Mutex;
#[cfg(not(beyond_loom))]
use std::sync::Mutex;

use execd_jobs::retire::{Admit, Intake, Seal, Verdict};

pub struct InFlightCount(Mutex<Intake>);

impl InFlightCount {
    /// `seed` is the first retirement token: a restart starts from a fresh one, so a token from before
    /// it is never mistaken for one after.
    pub fn new(seed: u64) -> Self {
        Self(Mutex::new(Intake::new(seed)))
    }

    fn with<R>(&self, f: impl FnOnce(&mut Intake) -> R) -> R {
        let mut g = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut g)
    }

    pub fn get(&self) -> usize {
        self.with(|i| i.in_flight as usize)
    }

    /// Admit one request unless intake is retiring (`Admit::Retiring`) or `max` are in already
    /// (`Admit::Full`). `now` is the server's clock in ms (a lease that ran out reopens).
    pub fn enter(&self, now: u64, max: Option<usize>) -> Admit {
        self.with(|i| i.enter(now, max.map(|m| m as u64)))
    }

    /// RT5: count a job an admitted request hands work to, until its [`Self::leave`] (see [`Intake::hold`]).
    pub fn hold(&self) {
        self.with(Intake::hold);
    }

    pub fn leave(&self) {
        self.with(Intake::leave);
    }

    /// The requests in flight that a swap would cut, for its refusal to say.
    pub fn uncuttable(&self) -> u64 {
        self.with(|i| i.in_flight.saturating_sub(i.resumable))
    }

    /// An admitted request is one its client resumes by cursor, until its [`Self::leave_resumable`].
    pub fn mark_resumable(&self) {
        self.with(Intake::mark_resumable);
    }

    pub fn leave_resumable(&self) {
        self.with(Intake::leave_resumable);
    }

    /// SW1, SW2: shut intake for a successor, if nothing would be lost with this process (`held`: what
    /// only its memory holds beyond the requests).
    pub fn seal(&self, now: u64, held: u64) -> Seal {
        self.with(|i| i.seal(now, held))
    }

    /// RT1: shut intake and read the other requests in flight, in one step: `(token, others)`.
    pub fn close(&self) -> (u64, u64) {
        self.with(Intake::close)
    }

    /// RT2, RT4: the answer for the close that took `token` (see [`Intake::settle`]).
    pub fn settle(
        &self,
        token: u64,
        now: u64,
        lease: u64,
        others: u64,
        jobs: u64,
        foreign: u64,
    ) -> Verdict {
        self.with(|i| i.settle(token, now, lease, others, jobs, foreign))
    }

    /// RT3: whether `token` still holds intake shut; if so it never reopens.
    pub fn commit(&self, token: u64, now: u64) -> bool {
        self.with(|i| i.commit(token, now))
    }

    /// RT4: reopen the gate `token` holds; any other is left as it is.
    pub fn reopen(&self, token: u64) -> bool {
        self.with(|i| i.reopen(token))
    }
}

/// Permutation models (`cargo test -p beyond-execd --lib loom` under `--cfg beyond_loom`).
#[cfg(all(test, beyond_loom))]
mod loom_models {
    use super::InFlightCount;
    use execd_jobs::retire::{Admit, Verdict};
    use loom::sync::Arc;
    use loom::thread;

    fn race(threads: usize, max: usize, pre: usize) -> (usize, usize) {
        let c = Arc::new(InFlightCount::new(0));
        for _ in 0..pre {
            assert_eq!(c.enter(0, None), Admit::In);
        }
        let hs: Vec<_> = (0..threads)
            .map(|_| {
                let c = c.clone();
                thread::spawn(move || {
                    let ok = c.enter(0, Some(max)) == Admit::In;
                    // The bound holds at every point any admitted caller can see.
                    assert!(c.get() <= max.max(pre));
                    ok
                })
            })
            .collect();
        let admitted = hs
            .into_iter()
            .map(|h| h.join().unwrap())
            .filter(|&ok| ok)
            .count();
        (admitted, c.get())
    }

    /// Two callers racing for the last slot: exactly one gets it, however they interleave.
    #[test]
    fn two_callers_for_one_slot_admit_exactly_one() {
        loom::model(|| {
            let (admitted, count) = race(2, 1, 0);
            assert_eq!((admitted, count), (1, 1));
        });
    }

    /// Three callers for two slots: exactly two.
    #[test]
    fn three_callers_for_two_slots_admit_exactly_two() {
        loom::model(|| {
            let (admitted, count) = race(3, 2, 0);
            assert_eq!((admitted, count), (2, 2));
        });
    }

    /// At the limit already, every caller is refused and the count is untouched.
    #[test]
    fn at_the_limit_every_caller_is_refused() {
        loom::model(|| {
            let (admitted, count) = race(2, 1, 1);
            assert_eq!((admitted, count), (0, 1));
        });
    }

    /// A request leaving while another arrives at the limit: the arrival is admitted if and only if
    /// it saw the slot freed, and the count ends equal to what is in.
    #[test]
    fn a_leave_racing_an_arrival_never_loses_or_overshoots_a_slot() {
        loom::model(|| {
            let c = Arc::new(InFlightCount::new(0));
            assert_eq!(c.enter(0, None), Admit::In);
            let l = {
                let c = c.clone();
                thread::spawn(move || c.leave())
            };
            let a = {
                let c = c.clone();
                thread::spawn(move || c.enter(0, Some(1)) == Admit::In)
            };
            l.join().unwrap();
            let ok = a.join().unwrap();
            assert_eq!(c.get(), usize::from(ok));
            assert!(c.get() <= 1);
        });
    }

    /// RT1 over the real code: a retire (its own request in flight) racing an arrival. However they
    /// interleave, an idle answer means the arrival was refused, and an admitted arrival means busy.
    #[test]
    fn a_retire_racing_an_arrival_never_answers_idle_over_it() {
        loom::model(|| {
            let c = Arc::new(InFlightCount::new(0));
            assert_eq!(c.enter(0, None), Admit::In); // the retire request
            let a = {
                let c = c.clone();
                thread::spawn(move || c.enter(0, None) == Admit::In)
            };
            let (token, others) = c.close();
            let v = c.settle(token, 0, 100, others, 0, 0);
            let admitted = a.join().unwrap();
            assert!(
                !(admitted && matches!(v, Verdict::Idle { .. })),
                "idle over an admitted request"
            );
        });
    }
}
