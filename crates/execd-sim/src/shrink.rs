//! A failing plan to a small one.

use std::collections::BTreeSet;

use crate::history::{Fault, Op};
use crate::plan::{Act, Plan, Step};

impl Plan {
    /// Make whatever waited for `gone` wait for what `gone` waited for.
    pub(crate) fn splice_out(&mut self, gone: &Step) {
        for step in &mut self.steps {
            if step.after.iter().any(|a| a.step() == gone.id) {
                step.after.retain(|a| a.step() != gone.id);
                for a in &gone.after {
                    if !step.after.contains(a) {
                        step.after.push(a.clone());
                    }
                }
            }
        }
    }

    /// This plan without the steps `ids`, and without what only made sense with them.
    fn without(&self, ids: &BTreeSet<u32>) -> Self {
        let mut ids = ids.clone();
        // The calls on a command go with the call that started it.
        let runs: Vec<&str> = self
            .steps
            .iter()
            .filter_map(|s| match &s.act {
                Act::Call { op, .. } if op.starts() && ids.contains(&s.id) => op.run(),
                _ => None,
            })
            .collect();
        for s in &self.steps {
            if let Act::Call { op, .. } = &s.act
                && op.run().is_some_and(|r| {
                    runs.contains(&r)
                        && !self.steps.iter().any(|o| {
                            !ids.contains(&o.id)
                                && matches!(&o.act, Act::Call { op, .. } if op.starts() && op.run() == Some(r))
                        })
                })
            {
                ids.insert(s.id);
            }
        }
        for s in &self.steps {
            let orphan = match &s.act {
                Act::Inject { step, .. }
                | Act::Release { step, .. }
                | Act::Job { step, .. }
                | Act::Finish { step }
                | Act::Say { step } => ids.contains(step),
                _ => false,
            };
            if orphan {
                ids.insert(s.id);
            }
        }
        // A release with nothing held.
        for s in &self.steps {
            if let Act::Release { step, point } = &s.act
                && !self.steps.iter().any(|o| {
                    !ids.contains(&o.id)
                        && matches!(&o.act, Act::Inject { step: c, point: p, .. } if c == step && p == point)
                })
            {
                ids.insert(s.id);
            }
        }
        let mut plan = self.clone();
        while let Some(i) = plan.steps.iter().position(|s| ids.contains(&s.id)) {
            let gone = plan.steps.remove(i);
            plan.splice_out(&gone);
        }
        plan
    }

    /// Each way of making one value of this plan simpler.
    fn simpler(&self) -> Vec<Self> {
        let mut out = Vec::new();
        for (i, step) in self.steps.iter().enumerate() {
            // One edge of the order fewer.
            for e in 0..step.after.len() {
                let mut p = self.clone();
                p.steps[i].after.remove(e);
                out.push(p);
            }
            let acts = simpler_acts(&step.act);
            out.extend(acts.into_iter().map(|act| {
                let mut p = self.clone();
                p.steps[i].act = act;
                p
            }));
        }
        out
    }
}

fn simpler_acts(act: &Act) -> Vec<Act> {
    match act {
        Act::Fault(Fault::PauseExecd { ms }) if *ms > 1 => {
            vec![Act::Fault(Fault::PauseExecd { ms: ms / 2 })]
        }
        Act::Fault(Fault::StepClock { secs }) if secs.unsigned_abs() > 1 => {
            vec![Act::Fault(Fault::StepClock { secs: secs / 2 })]
        }
        Act::Call { client, scope, op } => {
            let mut ops = Vec::new();
            match op.clone() {
                Op::Start {
                    job,
                    run,
                    key,
                    pty: true,
                    overflow,
                } => ops.push(Op::Start {
                    job,
                    run,
                    key,
                    pty: false,
                    overflow,
                }),
                Op::Exec { run, stream: true } => ops.push(Op::Exec { run, stream: false }),
                Op::Write {
                    path,
                    value,
                    over: Some(_),
                } => ops.push(Op::Write {
                    path,
                    value,
                    over: None,
                }),
                Op::Upload { files } if files.len() > 1 => ops.push(Op::Upload {
                    files: files[..1].to_vec(),
                }),
                _ => {}
            }
            let mut acts: Vec<Act> = ops
                .into_iter()
                .map(|op| Act::Call {
                    client: *client,
                    scope: scope.clone(),
                    op,
                })
                .collect();
            // Fewer clients.
            if *client > 1 {
                acts.push(Act::Call {
                    client: 1,
                    scope: scope.clone(),
                    op: op.clone(),
                });
            }
            acts
        }
        _ => Vec::new(),
    }
}

/// The smallest plan found that still fails. `fails` is asked of a candidate up to `runs` times, and
/// a candidate is kept only if one of them said yes: what comes back was seen to fail, unless nothing
/// could be taken out, when it is `plan` itself.
pub fn shrink(plan: &Plan, runs: u32, mut fails: impl FnMut(&Plan) -> bool) -> Plan {
    let mut best = plan.clone();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    // Ask of `candidate`, once per distinct plan.
    let mut ask = |candidate: &Plan| {
        if candidate.check().is_err() {
            return false;
        }
        match candidate.to_json() {
            Ok(json) if !seen.insert(json.clone()) => false,
            _ => (0..runs.max(1)).any(|_| fails(candidate)),
        }
    };
    loop {
        let mut changed = false;
        // Whole clients first.
        let clients: BTreeSet<u32> = best
            .steps
            .iter()
            .filter_map(|s| match s.act {
                Act::Call { client, .. } => Some(client),
                _ => None,
            })
            .collect();
        for client in clients {
            let theirs = best
                .steps
                .iter()
                .filter(|s| {
                    matches!(s.act, Act::Call { client: c, .. } | Act::Leave { client: c } | Act::Client { client: c, .. } if c == client)
                })
                .map(|s| s.id)
                .collect();
            let candidate = best.without(&theirs);
            if candidate != best && ask(&candidate) {
                best = candidate;
                changed = true;
            }
        }
        // Then runs of steps, halving down to one.
        let mut size = best.steps.len() / 2;
        while size > 0 {
            let mut at = 0;
            while at < best.steps.len() {
                let ids = best.steps[at..(at + size).min(best.steps.len())]
                    .iter()
                    .map(|s| s.id)
                    .collect();
                let candidate = best.without(&ids);
                if candidate != best && ask(&candidate) {
                    best = candidate;
                    changed = true;
                } else {
                    at += size;
                }
            }
            size /= 2;
        }
        // Then values.
        while let Some(candidate) = best.simpler().into_iter().find(|c| ask(c)) {
            best = candidate;
            changed = true;
        }
        if !changed {
            return best;
        }
    }
}
