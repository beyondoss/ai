//! Retirement: how a host that is about to delete an idle server stops intake and looks in one step, so no
//! request it admits is killed by the delete (`execd::http`, `serve_op` "retire", "commit", "reopen"). The
//! sweep that asks is Beyond's (`api/app/sandboxes/jobs/cleanup.go`); what the properties say is in
//! `README.md` (RT1 to RT4).
//!
//! The intake is one value under one lock: the requests in flight and the gate. A request is admitted only
//! through [`Intake::enter`], so closing the gate and reading the count in [`Intake::close`] is one critical
//! section: nothing slips in between the two. The jobs and the embedder's foreign work are read after the
//! close, with intake shut, and handed to [`Intake::settle`]: an idle answer keeps intake shut under a token
//! and a lease; a busy one reopens it. [`Intake::commit`] turns a held token into a gate that never reopens
//! (the delete follows); [`Intake::reopen`] and an expired lease reopen it, and a reopen by any path drops
//! the token, so a later commit of it is refused.
//!
//! | call | decision |
//! |---|---|
//! | [`Intake::enter`] | admitted only through an open gate (or a lease that ran out, which reopens it first) and under the cap |
//! | [`Intake::close`] | the gate shuts under a fresh token, and the count it read is the count it shut on (RT1) |
//! | [`Intake::settle`] | idle only for the close it answers, with nothing else in flight, no job and no foreign work (RT2); busy reopens (RT4) |
//! | [`Intake::commit`] | only a token whose gate never reopened, inside its lease (RT3) |
//! | [`Intake::reopen`] | the token's gate opens; any other token is a no-op |
//! | [`Intake::seal`] | may this execd hand over to a successor now: only with the gate open, every request in flight one a client resumes by cursor, and nothing else that only this process's memory holds (SW1); it shuts the gate in the same step (SW2) |
//!
//! A follow or an attach is counted like any request, and marked ([`Intake::mark_resumable`]): a swap ends
//! it as a restart does and its client resumes by cursor, so it does not hold the swap back.

// Verus takes `x = x + 1` with its overflow guard, not `+=`.
#![allow(clippy::assign_op_pattern)]

use vstd::prelude::*;

verus! {

/// Where intake stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gate {
    /// Requests are admitted.
    Open,
    /// Shut by [`Intake::close`]; the answer is being settled.
    Closing { token: u64 },
    /// Shut, answered idle: held for the host until `until` (ms on the server's clock).
    Retired { token: u64, until: u64 },
    /// Shut for good: the host is deleting the server.
    Committed { token: u64 },
}

/// A request's admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admit {
    In,
    /// The gate is shut: the server is retiring.
    Retiring,
    /// The cap of requests in flight is reached.
    Full,
}

/// The answer to "may this execd seal now".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seal {
    /// Intake is shut under `token` ([`Intake::reopen`] opens it again).
    Sealed { token: u64 },
    /// Something would be lost with this process, or intake is shut already: nothing changed.
    Busy,
}

/// The answer to a retire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Nothing ran when intake shut; intake stays shut under `token`.
    Idle { token: u64 },
    /// `work` was running (requests besides the retire, jobs, foreign work); intake is open again.
    Busy { work: u64 },
}

/// The intake: the requests in flight and the gate, one value under one lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Intake {
    pub gate: Gate,
    pub in_flight: u64,
    /// The token the next close takes.
    pub next: u64,
    /// The requests in flight a client resumes by cursor (a follow, an attach).
    pub resumable: u64,
}

pub open spec fn token_of(g: Gate) -> Option<u64> {
    match g {
        Gate::Open => None,
        Gate::Closing { token } => Some(token),
        Gate::Retired { token, .. } => Some(token),
        Gate::Committed { token } => Some(token),
    }
}

/// `g` is `token`'s idle answer, inside its lease.
pub open spec fn held(g: Gate, token: u64, now: u64) -> bool {
    match g {
        Gate::Retired { token: t, until } => t == token && now < until,
        _ => false,
    }
}

pub open spec fn expired(g: Gate, now: u64) -> bool {
    match g {
        Gate::Retired { until, .. } => now >= until,
        _ => false,
    }
}

/// The retirement lease's clock. A lease is time a host has to come back, and a sleeping machine's
/// monotonic clock can stand still for all of it, so this one runs as fast as the faster of the
/// monotonic and the wall clock between two looks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Clock {
    /// Milliseconds this clock has run.
    pub now: u64,
    /// The monotonic and wall readings at the last look.
    pub mono: u64,
    pub wall: u64,
}

/// `b - a`, or 0 for a clock that went back.
pub open spec fn gained(a: u64, b: u64) -> u64 {
    if b >= a { (b - a) as u64 } else { 0 }
}

impl Clock {
    /// RT6: the clock never goes back, and runs by at least what each of the two clocks gained: a
    /// lease runs out by whichever says so first. A wall clock set back gains nothing.
    pub fn tick(self, mono: u64, wall: u64) -> (r: Clock)
        ensures
            r.mono == mono,
            r.wall == wall,
            r.now >= self.now,
            r.now == if self.now + gained(self.mono, mono) <= u64::MAX && self.now + gained(self.wall, wall) <= u64::MAX {
                if gained(self.mono, mono) >= gained(self.wall, wall) {
                    (self.now + gained(self.mono, mono)) as u64
                } else {
                    (self.now + gained(self.wall, wall)) as u64
                }
            } else {
                u64::MAX
            },
    {
        let m = if mono >= self.mono { mono - self.mono } else { 0 };
        let w = if wall >= self.wall { wall - self.wall } else { 0 };
        let ran = if cfg!(feature = "mut_lease_ignores_wall") {
            m
        } else if cfg!(feature = "mut_lease_ignores_mono") {
            w
        } else if m >= w {
            m
        } else {
            w
        };
        let now = if self.now <= u64::MAX - ran { self.now + ran } else { u64::MAX };
        Clock { now, mono, wall }
    }
}

impl Intake {
    /// An open intake with nothing in flight; `seed` is the first token (a restart starts from a fresh one).
    pub fn new(seed: u64) -> (r: Intake)
        ensures
            r.gate == Gate::Open,
            r.in_flight == 0,
            r.next == seed,
            r.resumable == 0,
    {
        Intake { gate: Gate::Open, in_flight: 0, next: seed, resumable: 0 }
    }

    /// RT1 (with [`Self::close`]): a request is admitted only through an open gate. A lease that ran out
    /// reopens the gate first, dropping its token (RT4: a host that never came back does not shut the
    /// server for ever). `max` is the cap on requests in flight (`None`: no cap).
    pub fn enter(&mut self, now: u64, max: Option<u64>) -> (r: Admit)
        ensures
            r == Admit::In ==> (old(self).gate == Gate::Open || expired(old(self).gate, now))
                && final(self).gate == Gate::Open && final(self).in_flight == old(self).in_flight + 1,
            r != Admit::In ==> final(self).in_flight == old(self).in_flight,
            // Completeness: an open gate under the cap always admits; a lease that ran out always reopens.
            (old(self).gate == Gate::Open || expired(old(self).gate, now))
                && old(self).in_flight < u64::MAX
                && (match max { Some(m) => old(self).in_flight < m, None => true }) ==> r == Admit::In,
            expired(old(self).gate, now) ==> final(self).gate == Gate::Open,
            !expired(old(self).gate, now) && old(self).gate != Gate::Open ==> r == Admit::Retiring
                && final(self).gate == old(self).gate,
            final(self).next == old(self).next,
    {
        match self.gate {
            Gate::Open => {},
            Gate::Retired { until, .. } => {
                if now >= until {
                    self.gate = Gate::Open;
                } else {
                    return Admit::Retiring;
                }
            },
            _ => {
                return Admit::Retiring;
            },
        }
        let full = match max {
            Some(m) => self.in_flight >= m,
            None => false,
        };
        if full || self.in_flight == u64::MAX {
            return Admit::Full;
        }
        self.in_flight = self.in_flight + 1;
        Admit::In
    }

    /// RT5: a request already admitted hands work to a job that may outlive it (a file write whose
    /// client left after the last byte): the job is in flight too, from this call until its own
    /// [`Self::leave`], so a retire never answers idle under work that has not landed. Not an admission:
    /// the work was admitted with its request, so no gate and no cap is read, and a retire that shut
    /// intake meanwhile still counts it.
    pub fn hold(&mut self)
        ensures
            final(self).in_flight == if old(self).in_flight < u64::MAX { (old(self).in_flight + 1) as u64 } else { old(self).in_flight },
            final(self).gate == old(self).gate,
            final(self).next == old(self).next,
    {
        if cfg!(feature = "mut_hold_uncounted") {
            return;
        }
        if self.in_flight < u64::MAX {
            self.in_flight = self.in_flight + 1;
        }
    }

    /// A request admitted by [`Self::enter`] is done.
    pub fn leave(&mut self)
        ensures
            final(self).in_flight == if old(self).in_flight > 0 { (old(self).in_flight - 1) as u64 } else { 0 },
            final(self).gate == old(self).gate,
            final(self).resumable == old(self).resumable,
            final(self).next == old(self).next,
    {
        if self.in_flight > 0 {
            self.in_flight = self.in_flight - 1;
        }
    }

    /// RT1: shut intake under a fresh token and read, in the same step, the requests in flight. The
    /// caller is itself one of them (the retire request), so `others` does not count it. Any token the
    /// gate held is dropped: a second retire supersedes the first, except a committed one, which only
    /// its own `reopen` opens (its settle answers busy and leaves it).
    pub fn close(&mut self) -> (r: (u64, u64))
        ensures
            r.0 == old(self).next,
            // A committed gate stays committed (the delete is on its way); any other is shut under the new token.
            final(self).gate == match old(self).gate {
                Gate::Committed { token } => Gate::Committed { token },
                _ => Gate::Closing { token: r.0 },
            },
            r.1 == if old(self).in_flight > 0 { (old(self).in_flight - 1) as u64 } else { 0 },
            final(self).in_flight == old(self).in_flight,
            final(self).next == if old(self).next < u64::MAX { (old(self).next + 1) as u64 } else { 0 },
    {
        let token = self.next;
        self.next = if self.next < u64::MAX { self.next + 1 } else { 0 };
        let others = if self.in_flight > 0 { self.in_flight - 1 } else { 0 };
        if cfg!(feature = "mut_retire_counts_before_close") {
            // The count is read and intake left open: what is admitted before the settle is not counted.
            return (token, others);
        }
        match self.gate {
            Gate::Committed { .. } => {},
            _ => {
                self.gate = Gate::Closing { token };
            },
        }
        (token, others)
    }

    /// RT2, RT4: the answer for the close that took `token`. Idle only while that close still holds the
    /// gate and nothing ran when it shut: no other request (`others`, from [`Self::close`]), no job and
    /// no foreign work (both read after the close). Idle holds intake shut until `now + lease`; busy, or a
    /// close that something since reopened or superseded, opens it only if it is still this close's.
    pub fn settle(&mut self, token: u64, now: u64, lease: u64, others: u64, jobs: u64, foreign: u64) -> (r: Verdict)
        ensures
            r is Idle ==> old(self).gate == (Gate::Closing { token }) && others == 0 && jobs == 0 && foreign == 0
                && r->Idle_token == token
                && final(self).gate == (Gate::Retired { token, until: if now <= u64::MAX - lease { (now + lease) as u64 } else { u64::MAX } }),
            // Completeness: the close that still holds the gate, with nothing running, is answered idle.
            old(self).gate == (Gate::Closing { token }) && others == 0 && jobs == 0 && foreign == 0 ==> r is Idle,
            // A busy answer reopens a gate this close holds and leaves any other gate as it was.
            r is Busy ==> final(self).gate == if old(self).gate == (Gate::Closing { token }) { Gate::Open } else { old(self).gate },
            final(self).in_flight == old(self).in_flight,
            final(self).next == old(self).next,
    {
        let held = match self.gate {
            Gate::Closing { token: t } => t == token,
            // The mutant's close left the gate open: it shuts here, after the count.
            Gate::Open => cfg!(feature = "mut_retire_counts_before_close"),
            _ => false,
        };
        if held && others == 0 && jobs == 0 && foreign == 0 {
            let until = if now <= u64::MAX - lease { now + lease } else { u64::MAX };
            self.gate = Gate::Retired { token, until };
            return Verdict::Idle { token };
        }
        if held {
            self.gate = Gate::Open;
        }
        let work = if others <= u64::MAX - jobs { others + jobs } else { u64::MAX };
        let work = if work <= u64::MAX - foreign { work + foreign } else { u64::MAX };
        Verdict::Busy { work: if work == 0 { 1 } else { work } }
    }

    /// An admitted request is one its client resumes by cursor.
    pub fn mark_resumable(&mut self)
        ensures
            final(self).resumable == if old(self).resumable < old(self).in_flight { (old(self).resumable + 1) as u64 } else { old(self).resumable },
            final(self).in_flight == old(self).in_flight,
            final(self).gate == old(self).gate,
            final(self).next == old(self).next,
    {
        if self.resumable < self.in_flight {
            self.resumable = self.resumable + 1;
        }
    }

    /// A marked request is done: both counts drop in one step, so what is left never reads as resumable
    /// when it is not.
    pub fn leave_resumable(&mut self)
        ensures
            final(self).resumable == if old(self).resumable > 0 { (old(self).resumable - 1) as u64 } else { 0 },
            final(self).in_flight == if old(self).in_flight > 0 { (old(self).in_flight - 1) as u64 } else { 0 },
            final(self).gate == old(self).gate,
            final(self).next == old(self).next,
    {
        if self.resumable > 0 {
            self.resumable = self.resumable - 1;
        }
        self.leave();
    }

    /// SW1, SW2: whether this process may seal for a successor now. `held` counts what only its memory
    /// holds beyond the requests (an open piped stdin, an owed callback). It may, exactly when the gate is
    /// open, every request in flight is resumable and `held` is zero; the gate then shuts in the same step,
    /// so nothing is admitted that the exit would cut.
    pub fn seal(&mut self, now: u64, held: u64) -> (r: Seal)
        ensures
            r is Sealed ==> (old(self).gate == Gate::Open || expired(old(self).gate, now))
                && old(self).in_flight <= old(self).resumable
                && held == 0
                && r->Sealed_token == old(self).next
                && final(self).gate == (Gate::Closing { token: old(self).next }),
            // Completeness: an open, quiet server is always sealed.
            (old(self).gate == Gate::Open || expired(old(self).gate, now))
                && old(self).in_flight <= old(self).resumable && held == 0 ==> r is Sealed,
            r is Busy ==> *final(self) == *old(self),
            final(self).in_flight == old(self).in_flight,
            final(self).resumable == old(self).resumable,
    {
        let open = match self.gate {
            Gate::Open => true,
            Gate::Retired { until, .. } => now >= until,
            _ => false,
        };
        let cut = !cfg!(feature = "mut_seal_cuts_requests") && self.in_flight > self.resumable;
        if !open || cut || held != 0 {
            return Seal::Busy;
        }
        let token = self.next;
        self.next = if self.next < u64::MAX { self.next + 1 } else { 0 };
        self.gate = Gate::Closing { token };
        Seal::Sealed { token }
    }

    /// RT3: the host is deleting the server. True only for a token whose gate has stayed shut since its
    /// idle answer and whose lease has not run out (or that is committed already: a retried commit);
    /// the gate then never reopens. A lease that ran out reopens the gate (as [`Self::enter`] would).
    pub fn commit(&mut self, token: u64, now: u64) -> (ok: bool)
        ensures
            ok ==> held(old(self).gate, token, now)
                || old(self).gate == (Gate::Committed { token }),
            ok ==> final(self).gate == (Gate::Committed { token }),
            // Completeness: a held token inside its lease is always committed.
            held(old(self).gate, token, now) ==> ok,
            !ok ==> final(self).gate == if expired(old(self).gate, now) { Gate::Open } else { old(self).gate },
            final(self).in_flight == old(self).in_flight,
            final(self).next == old(self).next,
    {
        if cfg!(feature = "mut_commit_ignores_token") {
            self.gate = Gate::Committed { token };
            return true;
        }
        match self.gate {
            Gate::Retired { token: t, until } => {
                if now >= until {
                    self.gate = Gate::Open;
                    false
                } else if t == token {
                    self.gate = Gate::Committed { token };
                    true
                } else {
                    false
                }
            },
            Gate::Committed { token: t } => t == token,
            _ => false,
        }
    }

    /// RT4: the host keeps the server. The gate `token` holds opens; any other gate is left as it is
    /// (a stale reopen never opens a later close's gate). Returns whether it opened.
    pub fn reopen(&mut self, token: u64) -> (opened: bool)
        ensures
            opened <==> token_of(old(self).gate) == Some(token),
            opened ==> final(self).gate == Gate::Open,
            !opened ==> final(self).gate == old(self).gate,
            final(self).in_flight == old(self).in_flight,
            final(self).next == old(self).next,
    {
        let held = match self.gate {
            Gate::Open => false,
            Gate::Closing { token: t } => t == token,
            Gate::Retired { token: t, .. } => t == token,
            Gate::Committed { token: t } => t == token,
        };
        if held {
            self.gate = Gate::Open;
        }
        held
    }
}

/// RT1-RT3 together: from a close to a successful commit with no reopen between, intake admits nothing.
/// Each step's ensures carries it; this lemma states the sequence Beyond's sweep model relies on.
pub proof fn lemma_no_admission_between_close_and_commit(token: u64, until: u64, now: u64)
    requires
        now < until,
    ensures
        !(Gate::Closing { token } == Gate::Open) && !expired(Gate::Closing { token }, now),
        !(Gate::Retired { token, until } == Gate::Open) && !expired(Gate::Retired { token, until }, now),
        !(Gate::Committed { token } == Gate::Open) && !expired(Gate::Committed { token }, now),
{
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    fn retired(lease: u64) -> (Intake, u64) {
        let mut i = Intake::new(7);
        assert_eq!(i.enter(0, None), Admit::In); // the retire request itself
        let (t, others) = i.close();
        assert_eq!(others, 0);
        assert_eq!(
            i.settle(t, 0, lease, others, 0, 0),
            Verdict::Idle { token: t }
        );
        (i, t)
    }

    /// RT1 (red under `mut_retire_counts_before_close`): once a close has counted, nothing is admitted
    /// until the gate reopens, so a request that arrives after the count can never be missed by it.
    #[test]
    fn a_request_after_the_close_is_refused() {
        let mut i = Intake::new(1);
        assert_eq!(i.enter(0, None), Admit::In);
        let (t, others) = i.close();
        assert_eq!(
            i.enter(0, None),
            Admit::Retiring,
            "admitted after the count"
        );
        assert_eq!(
            i.settle(t, 0, 100, others, 0, 0),
            Verdict::Idle { token: t }
        );
        assert_eq!(i.enter(1, None), Admit::Retiring);
        assert!(i.commit(t, 2));
        assert_eq!(
            i.enter(1_000_000, None),
            Admit::Retiring,
            "a committed server admits"
        );
    }

    /// RT5 (red under `mut_hold_uncounted`): a job held past its request's end keeps the retire busy
    /// until it leaves, and the gate shut by a retire in between still counts it.
    #[test]
    fn a_held_job_is_work_until_it_leaves() {
        let mut i = Intake::new(1);
        assert_eq!(i.enter(0, None), Admit::In); // the write's request
        i.hold(); // its job
        i.leave(); // the client left: the request ends
        assert_eq!(i.enter(0, None), Admit::In); // the retire
        let (t, others) = i.close();
        assert_eq!(others, 1, "the job is not counted");
        assert!(matches!(
            i.settle(t, 0, 100, others, 0, 0),
            Verdict::Busy { work: 1 }
        ));
        i.hold(); // a job handed off after intake shut still counts
        i.leave();
        i.leave(); // the first job ends
        assert_eq!(i.in_flight, 1);
        i.leave();
        assert_eq!(i.in_flight, 0);
    }

    /// RT2: any work answers busy and reopens.
    #[test]
    fn work_of_any_kind_is_busy_and_reopens() {
        for (o, j, f) in [(1, 0, 0), (0, 1, 0), (0, 0, 1)] {
            let mut i = Intake::new(1);
            let (t, _) = i.close();
            assert!(matches!(i.settle(t, 0, 100, o, j, f), Verdict::Busy { .. }));
            assert_eq!(i.gate, Gate::Open);
            assert!(!i.commit(t, 0));
        }
    }

    /// RT3 (red under `mut_commit_ignores_token`): a token whose gate reopened, by a reopen, a lease that
    /// ran out or a later retire, is refused at commit.
    #[test]
    fn a_lost_token_is_refused() {
        let (mut i, t) = retired(100);
        assert!(i.reopen(t));
        assert!(!i.commit(t, 1), "reopened");

        let (mut i, t) = retired(100);
        assert_eq!(i.enter(100, None), Admit::In, "the lease ran out");
        assert!(!i.commit(t, 100), "expired");

        let (mut i, t) = retired(100);
        let (t2, _) = i.close();
        assert!(!i.commit(t, 1), "superseded");
        assert!(matches!(i.settle(t, 1, 100, 0, 0, 0), Verdict::Busy { .. }));
        assert_eq!(
            i.gate,
            Gate::Closing { token: t2 },
            "a stale settle opens nothing"
        );
    }

    /// SW1 (red under `mut_seal_cuts_requests`): a request that would die with the process holds the
    /// seal back; a follow does not; a sealed intake admits nothing until it reopens.
    #[test]
    fn a_seal_waits_for_what_the_exit_would_cut() {
        let mut i = Intake::new(1);
        assert_eq!(i.enter(0, None), Admit::In); // a follow
        i.mark_resumable();
        assert_eq!(i.enter(0, None), Admit::In); // a one-shot
        assert_eq!(i.seal(0, 0), Seal::Busy);
        assert_eq!(i.gate, Gate::Open);
        i.leave();
        assert_eq!(i.seal(0, 1), Seal::Busy, "state only memory holds");
        let token = 1; // the first token of this intake
        assert_eq!(i.seal(0, 0), Seal::Sealed { token });
        assert_eq!(i.enter(0, None), Admit::Retiring);
        assert_eq!(i.seal(0, 0), Seal::Busy, "sealed already");
        assert!(i.reopen(token));
        i.leave_resumable();
        assert_eq!((i.in_flight, i.resumable), (0, 0));
        assert_eq!(i.enter(0, None), Admit::In);
    }

    /// RT4: the liveness partner. A held token commits; a stale reopen opens nothing.
    #[test]
    fn a_held_token_commits_and_a_stale_reopen_is_a_no_op() {
        let (mut i, t) = retired(100);
        assert!(!i.reopen(t + 1));
        assert!(i.commit(t, 99));
        assert!(i.commit(t, 99), "a retried commit");
        assert!(i.reopen(t));
        assert_eq!(i.enter(0, None), Admit::In);
    }
}
