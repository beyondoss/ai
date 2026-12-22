//! Stateright model of the in-flight count: the world (what each admitted operation really is) apart from
//! the belief (the count execd keeps), over the REAL accounting, `execd_jobs::retire::Intake`.
//!
//! The kernel is right about the count it is given; nothing else proved the count TRUE. A write whose client
//! left after the last byte was a handler gone and a job still to commit, and the count said zero. The
//! model owns the world and nothing else: per operation, whether its handler runs, whether the job it
//! handed work to is still to end (the effect not landed), and the retirer's own steps. Every decision about
//! the count is `Intake`'s: `enter` at admission, `hold` when the handler launches its job (`rest::files::launch`,
//! `rest::archive` upload), `leave` when the handler's guard drops (the client left, or the answer is done) and
//! when the job's `Held` drops, `close` and `settle` for a retire, `commit` for the delete that follows.
//!
//! Transitions match the code one for one: a handler admitted by `enter` may launch (hold) while it runs, its
//! guard drops when the client leaves at any point or, with no job pending, when the handler ends (it awaits
//! the job's head), the job ends alone (committed, failed or abandoned: its effect is no longer pending);
//! a retire is admitted like any request, closes, settles, leaves, and the host commits its token.
//!
//! ## Properties
//!
//! - I1 the belief is the world: the count equals the handlers that run, plus the jobs not ended, plus the
//!   retirer's own request while it is admitted. Nothing else.
//! - I2 (the bug): whenever intake is answered idle (gate retired or committed), no operation's effect is
//!   pending.
//! - I3 (liveness, the partner of I2's refusal): once every handler and job has ended, a retire answers idle.
//!   Judged by running the real `enter`, `close`, `settle` on the state's own intake.
//!
//! `the_mutation_turns_its_property_red` runs `--features mut_hold_uncounted` (the placement of origin/main:
//! the job holds no count) and finds I1 and I2 red, with the trace.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use execd::job_kernel::retire::{Admit, Gate, Intake, Verdict};
use stateright::{Checker, Model, Property};

const OPS: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Handler {
    /// Not yet admitted.
    New,
    Running,
    /// Its guard dropped, or it was refused.
    Gone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Job {
    None,
    /// Handed work that has not landed.
    Pending,
    /// Ended: committed, failed or abandoned.
    Ended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Retirer {
    New,
    /// Admitted; has not closed.
    In,
    /// Closed under `token` reading `others`.
    Closed {
        token: u64,
        others: u64,
    },
    /// Answered idle under `token`; still holding its own count.
    Idle {
        token: u64,
    },
    Done,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct St {
    // `Intake` is not `Hash`: keep its parts (the gate as kind, token, lease end).
    gate: (u8, u64, u64),
    in_flight: u64,
    next: u64,
    handler: [Handler; OPS],
    job: [Job; OPS],
    retirer: Retirer,
}

impl St {
    fn intake(&self) -> Intake {
        Intake {
            gate: match self.gate {
                (0, ..) => Gate::Open,
                (1, token, _) => Gate::Closing { token },
                (2, token, until) => Gate::Retired { token, until },
                (_, token, _) => Gate::Committed { token },
            },
            in_flight: self.in_flight,
            next: self.next,
            // No op here follows a stream: a follow is marked only for a swap's seal.
            resumable: 0,
        }
    }
    fn set(&mut self, i: Intake) {
        self.gate = match i.gate {
            Gate::Open => (0, 0, 0),
            Gate::Closing { token } => (1, token, 0),
            Gate::Retired { token, until } => (2, token, until),
            Gate::Committed { token } => (3, token, 0),
        };
        self.in_flight = i.in_flight;
        self.next = i.next;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Act {
    Admit(usize),
    /// The handler hands work to a job.
    Launch(usize),
    /// The client leaves: the handler future drops, its guard with it.
    ClientLeaves(usize),
    /// The handler ends with its job done (or none).
    HandlerEnds(usize),
    /// The job ends alone.
    JobEnds(usize),
    RetirerEnters,
    RetirerCloses,
    RetirerSettles,
    RetirerLeaves,
    HostCommits,
}

struct M;

impl Model for M {
    type State = St;
    type Action = Act;

    fn init_states(&self) -> Vec<St> {
        vec![St {
            gate: (0, 0, 0),
            in_flight: 0,
            next: 1,
            handler: [Handler::New; OPS],
            job: [Job::None; OPS],
            retirer: Retirer::New,
        }]
    }

    fn actions(&self, s: &St, out: &mut Vec<Act>) {
        for i in 0..OPS {
            match s.handler[i] {
                Handler::New => out.push(Act::Admit(i)),
                Handler::Running => {
                    if s.job[i] == Job::None {
                        out.push(Act::Launch(i));
                    }
                    out.push(Act::ClientLeaves(i));
                    if s.job[i] != Job::Pending {
                        out.push(Act::HandlerEnds(i));
                    }
                }
                Handler::Gone => {}
            }
            if s.job[i] == Job::Pending {
                out.push(Act::JobEnds(i));
            }
        }
        match s.retirer {
            Retirer::New => out.push(Act::RetirerEnters),
            Retirer::In => out.push(Act::RetirerCloses),
            Retirer::Closed { .. } => out.push(Act::RetirerSettles),
            Retirer::Idle { .. } => {
                out.push(Act::RetirerLeaves);
                out.push(Act::HostCommits);
            }
            Retirer::Done => {}
        }
    }

    fn next_state(&self, s: &St, a: Act) -> Option<St> {
        let mut n = s.clone();
        let mut i = s.intake();
        match a {
            Act::Admit(k) => match i.enter(0, None) {
                Admit::In => n.handler[k] = Handler::Running,
                _ => n.handler[k] = Handler::Gone,
            },
            Act::Launch(k) => {
                i.hold();
                n.job[k] = Job::Pending;
            }
            Act::ClientLeaves(k) | Act::HandlerEnds(k) => {
                i.leave();
                n.handler[k] = Handler::Gone;
            }
            Act::JobEnds(k) => {
                i.leave();
                n.job[k] = Job::Ended;
            }
            Act::RetirerEnters => match i.enter(0, None) {
                Admit::In => n.retirer = Retirer::In,
                _ => n.retirer = Retirer::Done,
            },
            Act::RetirerCloses => {
                let (token, others) = i.close();
                n.retirer = Retirer::Closed { token, others };
            }
            Act::RetirerSettles => {
                let Retirer::Closed { token, others } = s.retirer else {
                    return None;
                };
                // No job table and no foreign work in this world: only the count is in question.
                n.retirer = match i.settle(token, 0, 100, others, 0, 0) {
                    Verdict::Idle { token } => Retirer::Idle { token },
                    // Busy reopens; the retire request ends with its answer (a host asks again as a new request).
                    Verdict::Busy { .. } => {
                        i.leave();
                        Retirer::Done
                    }
                };
            }
            Act::RetirerLeaves => {
                i.leave();
                n.retirer = Retirer::Done;
            }
            Act::HostCommits => {
                let Retirer::Idle { token } = s.retirer else {
                    return None;
                };
                i.commit(token, 0);
            }
        }
        n.set(i);
        Some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("I1: the count is the world", |_, s: &St| {
                let handlers = s.handler.iter().filter(|h| **h == Handler::Running).count();
                let jobs = s.job.iter().filter(|j| **j == Job::Pending).count();
                let retirer = matches!(
                    s.retirer,
                    Retirer::In | Retirer::Closed { .. } | Retirer::Idle { .. }
                ) as usize;
                s.in_flight as usize == handlers + jobs + retirer
            }),
            Property::always("I2: idle answered, no effect pending", |_, s: &St| {
                let answered = s.gate.0 >= 2;
                !answered || s.job.iter().all(|j| *j != Job::Pending)
            }),
            Property::always("I3: quiescent, a retire answers idle", |_, s: &St| {
                let quiet = s.handler.iter().all(|h| *h != Handler::Running)
                    && s.job.iter().all(|j| *j != Job::Pending)
                    && matches!(s.retirer, Retirer::New | Retirer::Done);
                if !quiet || s.gate.0 != 0 {
                    return true;
                }
                let mut i = s.intake();
                i.enter(0, None) == Admit::In && {
                    let (t, others) = i.close();
                    matches!(i.settle(t, 0, 100, others, 0, 0), Verdict::Idle { .. })
                }
            }),
        ]
    }
}

/// Production counts through the kernel at each placement the model names: a source-text check.
#[test]
fn production_places_the_counts_where_the_model_does() {
    let strip = |s: &'static str| s.split("#[cfg(test)]").next().unwrap();
    let files = strip(include_str!("../src/rest/files.rs"));
    let launch = files.split("fn launch(").nth(1).unwrap();
    let launch = launch.split("\nfn ").next().unwrap();
    assert!(
        launch.contains("ctx.hold()"),
        "launch no longer holds the job"
    );
    assert_eq!(
        launch.matches("let _held = held;").count(),
        3,
        "every job path owns the hold"
    );
    assert_eq!(
        files.matches("launch(&call.ctx").count(),
        1,
        "a second launch site: every one must hold"
    );
    let archive = strip(include_str!("../src/rest/archive.rs"));
    assert!(
        archive.contains("let held = Some(ctx.hold());"),
        "the upload holds its apply"
    );
    let http = strip(include_str!("../src/http.rs"));
    assert!(
        http.contains("ctx.in_flight.enter("),
        "the handler is admitted by the kernel"
    );
    assert!(
        http.contains("self.1.in_flight.leave()"),
        "the handler's guard leaves"
    );
}

#[cfg(not(feature = "mut_hold_uncounted"))]
#[test]
fn the_count_is_the_world() {
    let c = M.checker().spawn_bfs().join();
    println!("states: {}", c.unique_state_count());
    c.assert_properties();
}

#[cfg(feature = "mut_hold_uncounted")]
#[test]
fn the_mutation_turns_its_property_red() {
    let c = M.checker().spawn_bfs().join();
    for name in [
        "I1: the count is the world",
        "I2: idle answered, no effect pending",
    ] {
        let path = c
            .discovery(name)
            .unwrap_or_else(|| panic!("`{name}` stayed green"));
        println!("red: {name}");
        for a in path.into_actions() {
            println!("  {a:?}");
        }
    }
}
