//! Which pairs have been run: two faults, or a fault and an operation under way with it.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::history::{Event, Fault, History, PointFault};
use crate::ops::OpKind;
use crate::plan::{Act, ClientFault, Plan};
use crate::sweep::{Combo, Outside, Strike};

/// Counts of pairs, by name. Runs add up with [`Coverage::merge`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Coverage {
    /// By `fault + fault` (the lesser first) or `fault + ~operation`.
    pairs: BTreeMap<String, u64>,
    /// How often each half was in a pair.
    halves: BTreeMap<String, u64>,
}

pub(crate) fn overlap_name(op: OpKind) -> String {
    format!("~{}", op.name())
}

fn key(a: &str, b: &str) -> String {
    let (a, b) = if b.starts_with('~') || a <= b {
        (a, b)
    } else {
        (b, a)
    };
    format!("{a} + {b}")
}

impl Coverage {
    /// How often `a` and `b` met.
    pub fn tried(&self, a: &str, b: &str) -> u64 {
        self.pairs.get(&key(a, b)).copied().unwrap_or(0)
    }

    pub(crate) fn tries(&self, half: &str) -> u64 {
        self.halves.get(half).copied().unwrap_or(0)
    }

    pub fn add(&mut self, a: &str, b: &str) {
        *self.pairs.entry(key(a, b)).or_default() += 1;
        for half in [a, b] {
            *self.halves.entry(half.into()).or_default() += 1;
        }
    }

    pub fn merge(&mut self, other: &Self) {
        for (into, from) in [
            (&mut self.pairs, &other.pairs),
            (&mut self.halves, &other.halves),
        ] {
            for (k, n) in from {
                *into.entry(k.clone()).or_default() += n;
            }
        }
    }

    /// How many of the pairs there are over `combos` have been run, and how many there are. The
    /// sweep's second tier is left out: each of those is a pair already.
    pub fn share(&self, combos: &[Combo]) -> (u64, u64) {
        let names: BTreeSet<String> = combos
            .iter()
            .filter(|c| c.then.is_none())
            .map(Combo::to_string)
            .collect();
        let overlaps: BTreeSet<String> = OpKind::ALL.iter().map(|o| overlap_name(*o)).collect();
        let n = names.len() as u64;
        let total = n * n.saturating_sub(1) / 2 + n * overlaps.len() as u64;
        let run = self
            .pairs
            .keys()
            .filter_map(|k| k.split_once(" + "))
            .filter(|(a, b)| {
                names.contains(*a) && (overlaps.contains(*b) || a != b && names.contains(*b))
            })
            .count() as u64;
        (run, total)
    }

    /// Count what `history`, a run of `plan`, shows happened together. A fault the plan asks for and the
    /// history does not show was not run. An operation's id in a history is its step's in the plan.
    pub fn record(&mut self, plan: &Plan, history: &History) {
        let mut sent = BTreeMap::new();
        let mut ended = BTreeMap::new();
        for (at, event) in history.events.iter().enumerate() {
            match event {
                Event::Sent { id, .. } => {
                    sent.insert(*id, at);
                }
                Event::Answered { id, .. } | Event::Left { id } => {
                    ended.entry(*id).or_insert(at);
                }
                _ => {}
            }
        }
        let span = |id: u32| {
            sent.get(&id)
                .map(|s| (*s, ended.get(&id).copied().unwrap_or(history.events.len())))
        };
        let applied = strikes(plan)
            .into_iter()
            .filter(|(call, combo)| {
                span(*call).is_some()
                    && history.events.iter().any(|e| match (&combo.strike, e) {
                        (
                            Strike::At { point, fault },
                            Event::Injected {
                                id,
                                point: p,
                                fault: f,
                            },
                        ) => id == call && p == point && f == fault,
                        (Strike::Outside(Outside::ClientLeaves), Event::Left { id }) => id == call,
                        (Strike::Outside(Outside::SlowReader), _) => true,
                        (Strike::Outside(o), Event::Fault(f)) => outside_of(f) == *o,
                        _ => false,
                    })
            })
            .collect::<Vec<_>>();
        let names: Vec<String> = applied.iter().map(|(_, c)| c.to_string()).collect();
        for (i, (call, _)) in applied.iter().enumerate() {
            for other in &names[i + 1..] {
                if *other != names[i] {
                    self.add(&names[i], other);
                }
            }
            let Some(mine) = span(*call) else { continue };
            let overlapping: BTreeSet<OpKind> = sent
                .keys()
                .filter(|id| *id != call)
                .filter(|id| span(**id).is_some_and(|s| s.0 < mine.1 && mine.0 < s.1))
                .filter_map(|id| plan.call(*id).map(|(_, op)| op.kind()))
                .collect();
            for op in overlapping {
                self.add(&names[i], &overlap_name(op));
            }
        }
    }
}

pub(crate) fn outside_of(fault: &Fault) -> Outside {
    match fault {
        Fault::KillExecd | Fault::DamageLedger => Outside::KillExecd,
        Fault::RestartExecd => Outside::RestartExecd,
        Fault::PauseExecd { .. } => Outside::PauseExecd,
        Fault::PowerLoss | Fault::PowerCut { .. } => Outside::PowerLoss,
        Fault::StepClock { .. } => Outside::StepClock,
    }
}

/// The faults of `plan` that are an operation's: `(the call's step, combination)`. A restart that only
/// brings a killed execd back is not one.
pub fn strikes(plan: &Plan) -> Vec<(u32, Combo)> {
    let mut found = Vec::new();
    let mut down = 0u32;
    let mut push = |call: u32, strike: Strike| {
        if let Some((_, op)) = plan.call(call) {
            found.push((
                call,
                Combo {
                    op: op.kind(),
                    strike,
                    then: None,
                },
            ));
        }
    };
    for step in &plan.steps {
        // The call a step is timed by.
        let anchor = step
            .after
            .iter()
            .map(crate::plan::After::step)
            .find(|s| plan.call(*s).is_some());
        match &step.act {
            Act::Inject {
                step: call,
                point,
                fault,
            } => {
                down += u32::from(*fault == PointFault::Die);
                push(
                    *call,
                    Strike::At {
                        point: point.clone(),
                        fault: *fault,
                    },
                );
            }
            Act::Fault(Fault::RestartExecd) if down > 0 => down -= 1,
            Act::Fault(fault) => {
                down += u32::from(fault.ends_execd());
                if let Some(call) = anchor {
                    push(call, Strike::Outside(outside_of(fault)));
                }
            }
            Act::Leave { .. } => {
                if let Some(call) = anchor {
                    push(call, Strike::Outside(Outside::ClientLeaves));
                }
            }
            Act::Client {
                client,
                does: ClientFault::ReadsSlowly,
            } => {
                let slow = plan
                    .steps
                    .iter()
                    .find(|s| matches!(s.act, Act::Call { client: c, .. } if c == *client));
                if let Some(call) = slow {
                    push(call.id, Strike::Outside(Outside::SlowReader));
                }
            }
            _ => {}
        }
    }
    found
}
