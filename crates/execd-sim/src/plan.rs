//! A plan: a partial order of steps. Data only; a director runs it.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::history::{Fault, Op, PointFault};
use crate::{LoadError, VERSION};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub version: u32,
    /// What the generator made this from.
    pub seed: u64,
    pub steps: Vec<Step>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    pub id: u32,
    /// What must have happened first. Each names an earlier step, so the order has no cycle.
    #[serde(default)]
    pub after: Vec<After>,
    pub act: Act,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum After {
    /// The step's request was sent.
    Sent(u32),
    /// The step is over: answered, or applied.
    Done(u32),
    /// The request of `step` reached the point, or is over.
    Reached { point: String, step: u32 },
    /// The fault `step` has waiting at the point was applied: being over is not enough. A plan uses
    /// it where the point can come after the answer and nothing that follows is needed to get there.
    Struck { point: String, step: u32 },
}

impl After {
    pub fn step(&self) -> u32 {
        match self {
            Self::Sent(s)
            | Self::Done(s)
            | Self::Reached { step: s, .. }
            | Self::Struck { step: s, .. } => *s,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Act {
    /// A client sends `op` in `scope`.
    Call {
        client: u32,
        scope: String,
        op: Op,
    },
    /// The client goes away, whatever it is waiting for.
    Leave {
        client: u32,
    },
    /// One fault, at one point, of the operation step `step` sent. A sweep is one of these per
    /// operation, point and fault, and what it has covered is counted by the three.
    Inject {
        step: u32,
        point: String,
        fault: PointFault,
    },
    /// Let go of what [`PointFault::Hold`] holds.
    Release {
        step: u32,
        point: String,
    },
    Fault(Fault),
    /// How a client behaves from here on.
    Client {
        client: u32,
        does: ClientFault,
    },
    /// What the job that step `step` starts does. It holds from the command's first instruction,
    /// wherever in the plan it is written.
    Job {
        step: u32,
        does: JobFault,
    },
    /// Tell the command step `step` started to end by itself. It is over when the command has
    /// exited. Until then, or a stop, or calm, the command runs.
    Finish {
        step: u32,
    },
    /// Tell the command step `step` started to write a little more and go on running.
    Say {
        step: u32,
    },
    /// Put something at `path` that execd's own operations cannot make.
    Place {
        path: String,
        what: Thing,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Thing {
    Fifo,
    /// A symbolic link to `to`.
    Link {
        to: String,
    },
    /// Directories one inside another.
    Tree {
        depth: u32,
    },
    /// A file of another user's.
    Owned {
        owner: u32,
        group: u32,
        mode: u32,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClientFault {
    ReadsSlowly,
    ReadsNothing,
    /// Sends part of a request body and then nothing.
    StallsBody,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobFault {
    /// Reopens its own standard output and error.
    RewritesOutput,
    IgnoresSigterm,
    DoubleForks,
    /// Writes faster than it is read.
    Floods,
    EndsWhileExecdIsDown,
}

impl Plan {
    pub fn from_json(json: &str) -> Result<Self, LoadError> {
        let plan: Self = crate::load(json)?;
        match plan.disorder() {
            Some(step) => Err(LoadError::Order(step)),
            None => Ok(plan),
        }
    }

    /// The first step that waits for, or names, what is not before it.
    pub(crate) fn disorder(&self) -> Option<u32> {
        let (mut before, mut calls) = (BTreeSet::new(), BTreeSet::new());
        for step in &self.steps {
            let target = match step.act {
                Act::Inject { step, .. }
                | Act::Release { step, .. }
                | Act::Job { step, .. }
                | Act::Finish { step }
                | Act::Say { step } => Some(step),
                _ => None,
            };
            if step.after.iter().any(|a| !before.contains(&a.step()))
                || target.is_some_and(|t| !calls.contains(&t))
                || !before.insert(step.id)
            {
                return Some(step.id);
            }
            if matches!(step.act, Act::Call { .. }) {
                calls.insert(step.id);
            }
        }
        None
    }

    pub fn to_json(&self) -> Result<String, LoadError> {
        Ok(serde_json::to_string_pretty(self)?)
    }

    pub fn new(seed: u64, steps: Vec<Step>) -> Self {
        Self {
            version: VERSION,
            seed,
            steps,
        }
    }
}
