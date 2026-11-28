//! Stateright model of a stdin write: `job_client::write::wstep` against a model endpoint.
//!
//! The write's decisions are the REAL kernel's: every transition below calls `wstep` and carries out the
//! actions it returns, the way a shell does. The model owns only the environment: the endpoint's stdin
//! stream (how much it holds, how much of a request it takes, a refusal for a job that is gone or a stdin
//! that is closed), the busy answers, and the cuts that lose an answer after the endpoint applied the bytes.
//! Time is normal (a tick at the wake time the write asked for), so the state space is finite.
//!
//! Each property is judged against the environment's own facts (what the endpoint holds, what it was
//! sent), never by asking the kernel what it should have done.
//!
//! ## Properties
//!
//! - W1 a send never starts ahead of what the endpoint holds: no byte is skipped, so the endpoint never
//!   answers `gap` to a write that was in order.
//! - W2 the position never moves back and never passes the write's end.
//! - W3 the write is done only when the endpoint holds every byte of it, and says what it holds.
//! - W4 a busy answer, a cut, a zero-byte `200` or a wait never ends the write: it ends only with the
//!   endpoint's own refusal (its fault as the endpoint gave it), the size limit or the caller's close.
//! - W5 (progress, bounded) a write that is not over has a request in flight or a wake pending; and once the endpoint stops being busy (no busy answer, no cut and no zero-byte
//!   `200` left to give, the job there and its stdin open), the write is done within `3 * bytes + 3`
//!   kernel steps.
//! - Witnesses (`sometimes`): done after busy answers, after a cut, after a short write; each refusal
//!   (`JobGone`, `Closed`, `Gap`), `TooLarge`, and the caller's close.
//!
//! Mutations: `cargo test -p beyond-job-client --features <mut> --test write_model` MUST fail for each
//! `mut_write_*` feature this model can reach.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use job_client::step::Authority;
use job_client::write::{
    Body, WAction, WEvent, WFault, WPhase, WRITE_MAX, WState, wstep as kernel_wstep,
};
use stateright::{Checker, Model, Property};

#[derive(Clone, Copy, Debug)]
struct Cfg {
    /// Where the write starts in the stream, and where it ends.
    at0: u64,
    end: u64,
    /// What the endpoint holds at the start: from `at0` (nothing of this write applied) up to `end`.
    busy: u8,
    cuts: u8,
    stalls: u8,
    /// The environment may remove the job, or close its stdin, at any point.
    refuses: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Ended {
    Done { written: u64 },
    Fail(WFault),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct St {
    w: WState,
    /// A request is in flight, sent at this position.
    flight: Option<u64>,
    /// The time the write asked to be woken at.
    wake: Option<u64>,
    /// What the endpoint holds of the stream.
    held: u64,
    busy: u8,
    cuts: u8,
    stalls: u8,
    gone: bool,
    closed: bool,
    // ghosts
    ended: Option<Ended>,
    /// The environment's own cause of the end, when it gave a refusal.
    refused_with: Option<WFault>,
    cut_seen: bool,
    busy_seen: bool,
    short_seen: bool,
    /// Kernel steps since the environment stopped being busy.
    clear_steps: u32,
    started: bool,
    bad: u32,
}

const B_GAPPED: u32 = 1 << 0;
const B_BACK: u32 = 1 << 1;
const B_DONE: u32 = 1 << 2;
const B_END: u32 = 1 << 3;
const B_LIVE: u32 = 1 << 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum A {
    Go,
    /// The endpoint answers the request in flight: it takes at most `take` bytes of it.
    Ok {
        take: u64,
    },
    /// `200` that took no byte (the stdin's pipe is full).
    Stall,
    Busy,
    /// The answer is lost: the endpoint applied the request (up to `take`), the shell sees a cut.
    Cut {
        take: u64,
    },
    Tick,
    Close,
    Remove,
    CloseStdin,
}

impl Cfg {
    fn init(&self) -> St {
        St {
            w: WState {
                phase: WPhase::Idle,
                at: self.at0,
                end: self.end,
                misses: 0,
                until_ms: 0,
            },
            flight: None,
            wake: None,
            held: self.at0,
            busy: self.busy,
            cuts: self.cuts,
            stalls: self.stalls,
            gone: false,
            closed: false,
            ended: None,
            refused_with: None,
            cut_seen: false,
            busy_seen: false,
            short_seen: false,
            clear_steps: 0,
            started: false,
            bad: 0,
        }
    }

    fn clear(&self, s: &St) -> bool {
        s.busy == 0 && s.cuts == 0 && s.stalls == 0 && !s.gone && !s.closed
    }

    /// Feed the kernel an event and carry out what it says, as a shell does.
    fn feed(&self, s: &mut St, ev: WEvent, now: u64) {
        let before = s.w;
        let (w2, acts) = kernel_wstep(s.w, ev, now, 0);
        s.w = w2;
        if w2.at < before.at || w2.at > w2.end {
            s.bad |= B_BACK;
        }
        let mut sent = false;
        for a in acts {
            match a {
                WAction::Send { at } => {
                    sent = true;
                    s.flight = Some(at);
                    if at > s.held {
                        // Sent ahead of what the endpoint holds: it waits, then answers `gap`.
                        s.bad |= B_GAPPED;
                    }
                }
                WAction::Sleep { until_ms } => s.wake = Some(until_ms),
                WAction::Done { written, .. } => {
                    if s.held < s.w.end || written != s.held {
                        s.bad |= B_DONE;
                    }
                    s.ended = Some(Ended::Done { written });
                }
                WAction::Fail { fault, .. } => {
                    s.ended = Some(Ended::Fail(fault));
                    // Only the endpoint's own refusal, or the caller, or the size limit ends a write.
                    let caused = match fault {
                        WFault::Cancelled => matches!(ev, WEvent::Close),
                        WFault::TooLarge => true,
                        f => s.refused_with == Some(f),
                    };
                    if !caused {
                        s.bad |= B_END;
                    }
                }
            }
        }
        if !sent {
            s.flight = None;
        }
        // A write that is not over has a request in flight or a wake pending: a wait that is dropped is a write
        // nothing will ever finish.
        if s.ended.is_none() && s.started && s.flight.is_none() && s.wake.is_none() {
            s.bad |= B_LIVE;
        }
        if self.clear(s) && s.ended.is_none() && s.started {
            s.clear_steps += 1;
            // W5: within 3 * (end - at0) + 3 kernel steps once the endpoint is clear.
            if u64::from(s.clear_steps) > 3 * (self.end - self.at0) + 3 {
                s.bad |= B_LIVE;
            }
        }
    }
}

impl Model for Cfg {
    type State = St;
    type Action = A;

    fn init_states(&self) -> Vec<St> {
        vec![self.init()]
    }

    fn actions(&self, s: &St, out: &mut Vec<A>) {
        if s.ended.is_some() {
            return;
        }
        if !s.started {
            out.push(A::Go);
            return;
        }
        if s.flight.is_some() {
            let room = self.end.saturating_sub(s.held);
            for take in 1..=room.min(2) {
                out.push(A::Ok { take });
            }
            if room == 0 {
                out.push(A::Ok { take: 0 });
            }
            if s.busy > 0 {
                out.push(A::Busy);
            }
            if s.stalls > 0 {
                out.push(A::Stall);
            }
            if s.cuts > 0 {
                for take in 0..=room.min(2) {
                    out.push(A::Cut { take });
                }
            }
        }
        if s.wake.is_some() && s.flight.is_none() {
            out.push(A::Tick);
        }
        out.push(A::Close);
        if self.refuses {
            if !s.gone {
                out.push(A::Remove);
            }
            if !s.closed {
                out.push(A::CloseStdin);
            }
        }
    }

    fn next_state(&self, s: &St, a: A) -> Option<St> {
        let mut n = s.clone();
        match a {
            A::Go => {
                n.started = true;
                self.feed(&mut n, WEvent::Go, 0);
            }
            A::Tick => {
                let at = n.wake.take()?;
                self.feed(&mut n, WEvent::Tick, at);
            }
            A::Close => {
                n.flight = None;
                self.feed(&mut n, WEvent::Close, 0);
            }
            A::Remove => n.gone = true,
            A::CloseStdin => n.closed = true,
            A::Busy => {
                n.flight?;
                n.busy -= 1;
                n.busy_seen = true;
                n.flight = None;
                self.feed(&mut n, answer(429, None, Body::Unknown, false), 0);
            }
            A::Stall => {
                let at = n.flight.take()?;
                n.stalls -= 1;
                let held = n.held;
                let _ = at;
                self.feed(&mut n, answer(200, Some(held), Body::Unknown, false), 0);
            }
            A::Cut { take } => {
                let at = n.flight.take()?;
                n.cuts -= 1;
                n.cut_seen = true;
                if !n.gone && !n.closed && at <= n.held {
                    n.held = (n.held + take).min(self.end);
                }
                self.feed(&mut n, WEvent::Broke, 0);
            }
            A::Ok { take } => {
                let at = n.flight.take()?;
                if n.gone {
                    n.refused_with = Some(WFault::JobGone);
                    self.feed(&mut n, answer(404, None, Body::Unknown, false), 0);
                } else if n.closed {
                    n.refused_with = Some(WFault::Closed);
                    let held = n.held;
                    self.feed(&mut n, answer(409, Some(held), Body::Closed, false), 0);
                } else if at > n.held {
                    n.refused_with = Some(WFault::Gap);
                    let held = n.held;
                    self.feed(&mut n, answer(409, Some(held), Body::Gap, false), 0);
                } else {
                    let before = n.held;
                    n.held = (n.held + take).min(self.end);
                    if n.held < self.end && n.held > before {
                        n.short_seen = true;
                    }
                    let held = n.held;
                    self.feed(&mut n, answer(200, Some(held), Body::Unknown, false), 0);
                }
            }
        }
        Some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        macro_rules! always {
            ($name:expr, $bit:expr) => {
                Property::<Self>::always($name, |_, s: &St| s.bad & $bit == 0)
            };
        }
        let mut p = vec![
            always!(
                "W1 a send never starts ahead of what the endpoint holds",
                B_GAPPED
            ),
            always!(
                "W2 the position never moves back and never passes the end",
                B_BACK
            ),
            always!("W3 done only when the endpoint holds every byte", B_DONE),
            always!("W4 only a refusal or the caller ends a write", B_END),
            always!(
                "W5 once the endpoint is clear, the write is done within the bound",
                B_LIVE
            ),
        ];
        p.push(Property::<Self>::sometimes(
            "W7 the write lands after busy answers",
            |c, s| s.busy_seen && matches!(s.ended, Some(Ended::Done { .. })) && c.busy > 0,
        ));
        p.push(Property::<Self>::sometimes(
            "W8 the write lands after a cut",
            |c, s| s.cut_seen && matches!(s.ended, Some(Ended::Done { .. })) && c.cuts > 0,
        ));
        p.push(Property::<Self>::sometimes(
            "W9 the write lands in short writes",
            |_, s| s.short_seen && matches!(s.ended, Some(Ended::Done { .. })),
        ));
        if self.refuses {
            p.push(Property::<Self>::sometimes(
                "W10 a removed job is JobGone",
                |_, s| s.ended == Some(Ended::Fail(WFault::JobGone)),
            ));
            p.push(Property::<Self>::sometimes(
                "W11 a closed stdin is Closed",
                |_, s| s.ended == Some(Ended::Fail(WFault::Closed)),
            ));
        }
        p.push(Property::<Self>::sometimes(
            "W12 the caller's close is Cancelled",
            |_, s| s.ended == Some(Ended::Fail(WFault::Cancelled)),
        ));
        p
    }
}

/// The answer event of a status, with what its body said.
fn answer(status: u16, written: Option<u64>, body: Body, closed: bool) -> WEvent {
    WEvent::Answered {
        status,
        retry_after_s: 0,
        authority: Authority::NotAuthoritative,
        body,
        written,
        closed,
    }
}

fn check(cfg: Cfg) -> usize {
    let checker = cfg.checker().target_max_depth(40).spawn_bfs().join();
    checker.assert_properties();
    checker.unique_state_count()
}

#[test]
fn the_model_a_write_through_busy_cuts_and_short_writes() {
    let n = check(Cfg {
        at0: 2,
        end: 5,
        busy: 2,
        cuts: 1,
        stalls: 1,
        refuses: false,
    });
    eprintln!("busy/cuts/short: {n} states");
}

#[test]
fn the_model_a_write_the_job_refuses() {
    let n = check(Cfg {
        at0: 1,
        end: 3,
        busy: 1,
        cuts: 1,
        stalls: 0,
        refuses: true,
    });
    eprintln!("refusals: {n} states");
}

#[test]
fn the_model_a_write_over_the_limit_is_refused_before_it_is_sent() {
    let cfg = Cfg {
        at0: 0,
        end: WRITE_MAX + 1,
        busy: 0,
        cuts: 0,
        stalls: 0,
        refuses: false,
    };
    let s = cfg.init();
    let n = cfg.next_state(&s, A::Go).unwrap();
    assert_eq!(n.ended, Some(Ended::Fail(WFault::TooLarge)));
    assert_eq!(n.flight, None);
    // A write of exactly the limit is sent, from its first position.
    let cfg = Cfg {
        end: WRITE_MAX,
        ..cfg
    };
    let n = cfg.next_state(&cfg.init(), A::Go).unwrap();
    assert_eq!(n.ended, None);
    assert_eq!(n.flight, Some(0));
}
