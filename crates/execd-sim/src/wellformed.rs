//! Whether a plan can be run to its last step: nothing in it waits for what cannot happen.

use std::collections::{BTreeMap, BTreeSet};

use crate::history::{Fault, Op, PointFault};
use crate::plan::{Act, After, ClientFault, Plan, Step};

/// The most faults a plan has.
pub const MAX_FAULTS: usize = 3;

/// Whether `fault` leaves execd down.
fn kills(fault: &Fault) -> bool {
    fault.ends_execd()
}

impl Plan {
    /// How many things go wrong in it. The restart that brings a killed execd back is not one.
    pub fn faults(&self) -> usize {
        let mut down = 0u32;
        let mut n = 0;
        for step in &self.steps {
            match &step.act {
                Act::Inject { fault, .. } => {
                    down += u32::from(*fault == PointFault::Die);
                    n += 1;
                }
                Act::Fault(Fault::RestartExecd) if down > 0 => down -= 1,
                Act::Fault(fault) => {
                    down += u32::from(kills(fault));
                    n += 1;
                }
                Act::Leave { .. } | Act::Client { .. } | Act::Job { .. } => n += 1,
                _ => {}
            }
        }
        n
    }

    /// The call that step `id` is.
    pub fn call(&self, id: u32) -> Option<(u32, &Op)> {
        self.steps.iter().find_map(|s| match &s.act {
            Act::Call { client, op, .. } if s.id == id => Some((*client, op)),
            _ => None,
        })
    }

    /// Why this plan is not well formed, if it is not.
    pub fn check(&self) -> Result<(), String> {
        if let Some(id) = self.disorder() {
            return Err(format!("step {id} does not follow what it names"));
        }
        if self.faults() > MAX_FAULTS {
            return Err(format!("{} faults", self.faults()));
        }
        let ancestors = self.ancestors();
        for (i, step) in self.steps.iter().enumerate() {
            let later = &self.steps[i + 1..];
            let restarted = later
                .iter()
                .any(|s| s.act == Act::Fault(Fault::RestartExecd));
            let dies = match &step.act {
                Act::Fault(fault) => kills(fault),
                Act::Inject { fault, .. } => *fault == PointFault::Die,
                _ => false,
            };
            if dies && !restarted {
                return Err(format!("step {}: execd is never restarted", step.id));
            }
            match &step.act {
                Act::Inject {
                    step: call,
                    point,
                    fault: PointFault::Hold,
                } => {
                    let released = self.steps.iter().any(|s| {
                        matches!(&s.act, Act::Release { step, point: p } if step == call && p == point)
                    });
                    if !released {
                        return Err(format!("step {}: held and never released", step.id));
                    }
                }
                Act::Job { step: call, .. }
                | Act::Finish { step: call }
                | Act::Say { step: call } => {
                    if !self.call(*call).is_some_and(|(_, op)| op.starts()) {
                        return Err(format!("step {}: {call} starts no command", step.id));
                    }
                }
                Act::Call { op, .. } => {
                    let before = &ancestors[&step.id];
                    let has = |pred: &dyn Fn(&Op) -> bool| {
                        before
                            .iter()
                            .any(|a| self.call(*a).is_some_and(|(_, o)| pred(o)))
                    };
                    if let Some(run) = op.run()
                        && !op.starts()
                        && !has(&|o| o.starts() && o.run() == Some(run))
                    {
                        return Err(format!("step {}: {run} is not started first", step.id));
                    }
                    if matches!(op, Op::Commit | Op::Reopen) && !has(&|o| *o == Op::Retire) {
                        return Err(format!("step {}: no retire first", step.id));
                    }
                }
                _ => {}
            }
        }
        match self.stuck(&ancestors) {
            Some(id) => Err(format!("step {id} waits for what cannot happen")),
            None => Ok(()),
        }
    }

    /// Per step, every step it waits for, through any number of others.
    fn ancestors(&self) -> BTreeMap<u32, BTreeSet<u32>> {
        let mut all: BTreeMap<u32, BTreeSet<u32>> = BTreeMap::new();
        for step in &self.steps {
            let mut mine = BTreeSet::new();
            for after in &step.after {
                mine.insert(after.step());
                if let Some(theirs) = all.get(&after.step()) {
                    mine.extend(theirs);
                }
            }
            all.insert(step.id, mine);
        }
        all
    }

    /// Run the plan with the slowest execd there can be, and name the first step that never starts.
    ///
    /// While a call is held, nothing it did not wait for is taken to finish or to reach a point: it may
    /// be queued behind the held one. A command ends only when the plan says so, and so does a call that
    /// lasts as long as its command.
    fn stuck(&self, ancestors: &BTreeMap<u32, BTreeSet<u32>>) -> Option<u32> {
        let mut started: BTreeSet<u32> = BTreeSet::new();
        let mut over: BTreeSet<u32> = BTreeSet::new();
        loop {
            // What had started when this pass over the steps began.
            let was = started.clone();
            let done = |pred: &dyn Fn(&Step) -> bool| {
                self.steps.iter().any(|s| was.contains(&s.id) && pred(s))
            };
            // Whether a hold keeps `id` from getting on.
            let blocked = |id: u32, own: bool| {
                self.steps.iter().any(|s| match &s.act {
                    Act::Inject {
                        step: held,
                        point,
                        fault: PointFault::Hold,
                    } => {
                        // A held reader of logs holds nothing a job's start, end or output needs, and only a
                        // search waits for another's turn; a command held at its end holds no reader.
                        let beside = match (self.call(*held), self.call(id)) {
                            (Some((_, Op::Logs { .. })), Some((_, other))) => matches!(
                                other,
                                Op::Attach { .. } | Op::Start { .. } | Op::Logs { query: None, .. }
                            ),
                            _ => false,
                        };
                        // A command held at its end has answered its start, and holds nothing of anyone
                        // else's.
                        let beside = beside
                            || point.starts_with("end.")
                                && matches!(self.call(*held), Some((_, Op::Start { .. })));
                        (own || id != *held)
                            && !beside
                            && !ancestors.get(held).is_some_and(|a| a.contains(&id))
                            && !done(&|r| {
                                matches!(&r.act, Act::Release { step, point: p } if step == held && p == point)
                            })
                    }
                    _ => false,
                })
            };
            let mut moved = false;
            for step in &self.steps {
                if !started.contains(&step.id) {
                    let ready = step.after.iter().all(|a| match a {
                        After::Sent(s) => started.contains(s),
                        After::Done(s) => over.contains(s),
                        After::Reached { step: s, .. } => {
                            over.contains(s) || (started.contains(s) && !blocked(*s, false))
                        }
                        After::Struck { step: s, .. } => started.contains(s) && !blocked(*s, false),
                    });
                    if ready {
                        started.insert(step.id);
                        moved = true;
                    }
                    continue;
                }
                if over.contains(&step.id) {
                    continue;
                }
                let finished = match &step.act {
                    Act::Call { client, op, .. } => {
                        let left = done(&|s| match &s.act {
                            Act::Leave { client: c } => c == client,
                            Act::Inject {
                                step: of,
                                fault: PointFault::Leave,
                                ..
                            } => *of == step.id,
                            _ => false,
                        });
                        let stalls = done(&|s| {
                            matches!(&s.act, Act::Client { client: c, does } if c == client
                            && match does {
                                ClientFault::ReadsNothing => op.lasts(),
                                ClientFault::StallsBody => matches!(
                                    op,
                                    Op::Write { .. } | Op::Upload { .. } | Op::Input { .. }
                                ),
                                ClientFault::ReadsSlowly => false,
                            })
                        });
                        let command_over = !op.lasts()
                            || done(&|s| match &s.act {
                                Act::Finish { step: of } => {
                                    self.call(*of).is_some_and(|(_, o)| o.run() == op.run())
                                }
                                Act::Call { op: o, .. } => {
                                    matches!(o, Op::Wipe)
                                        || matches!(o, Op::Stop { .. }) && o.run() == op.run()
                                }
                                Act::Fault(fault) => kills(fault),
                                _ => false,
                            });
                        left || (!stalls && command_over && !blocked(step.id, true))
                    }
                    _ => true,
                };
                if finished {
                    over.insert(step.id);
                    moved = true;
                }
            }
            if !moved {
                break;
            }
        }
        self.steps
            .iter()
            .map(|s| s.id)
            .find(|id| !started.contains(id))
    }
}
