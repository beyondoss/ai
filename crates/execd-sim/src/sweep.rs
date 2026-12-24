//! One thing goes wrong: every operation, every point it reaches, every fault that point allows, and
//! every fault from outside, one plan each. Then what a disk fault left is put to the test: each one
//! again, with execd killed, or the power lost, once the call is over.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::history::{Fault, PointFault};
use crate::ops::OpKind;
use crate::plan::{After, ClientFault, Plan};
use crate::scaffold::{Build, CLOCK_STEP_SECS, PAUSE_MS};

/// Every point execd has, and the words each allows.
pub type PointTable = BTreeMap<String, BTreeSet<PointFault>>;

/// The points each operation was seen to reach, as a first run records them.
pub type Reach = BTreeMap<OpKind, BTreeSet<String>>;

/// A fault at no point of execd, timed by an operation's request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Outside {
    ClientLeaves,
    SlowReader,
    KillExecd,
    RestartExecd,
    PauseExecd,
    PowerLoss,
    StepClock,
}

impl Outside {
    pub const ALL: [Self; 7] = [
        Self::ClientLeaves,
        Self::SlowReader,
        Self::KillExecd,
        Self::RestartExecd,
        Self::PauseExecd,
        Self::PowerLoss,
        Self::StepClock,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::ClientLeaves => "client_leaves",
            Self::SlowReader => "slow_reader",
            Self::KillExecd => "kill_execd",
            Self::RestartExecd => "restart_execd",
            Self::PauseExecd => "pause_execd",
            Self::PowerLoss => "power_loss",
            Self::StepClock => "step_clock",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Strike {
    At { point: String, fault: PointFault },
    Outside(Outside),
}

/// The second tier: what happens after a disk fault, before execd is started again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Then {
    /// Killed once the call is over.
    Restart,
    /// The power is lost once the call is over. A point table does not say what execd claims is
    /// durable, so every disk fault has this one.
    PowerLoss,
}

impl Then {
    pub const ALL: [Self; 2] = [Self::Restart, Self::PowerLoss];

    pub(crate) fn fault(self) -> Fault {
        match self {
            Self::Restart => Fault::KillExecd,
            Self::PowerLoss => Fault::PowerLoss,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Restart => "restart",
            Self::PowerLoss => "power_loss",
        }
    }
}

/// Whether the fault is the disk's: one that can leave something behind for a restart to find.
fn disk(fault: PointFault) -> bool {
    matches!(
        fault,
        PointFault::Fail
            | PointFault::Full
            | PointFault::Partial
            | PointFault::FailStays
            | PointFault::FullStays
    )
}

/// One operation and the one thing that goes wrong with it, and for the second tier what follows.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Combo {
    pub op: OpKind,
    pub strike: Strike,
    /// Only after a disk fault at a point.
    pub then: Option<Then>,
}

pub(crate) fn word(fault: PointFault) -> &'static str {
    match fault {
        PointFault::Hold => "hold",
        PointFault::Fail => "fail",
        PointFault::Full => "full",
        PointFault::Partial => "partial",
        PointFault::Die => "die",
        PointFault::Leave => "leave",
        PointFault::FailStays => "fail_stays",
        PointFault::FullStays => "full_stays",
    }
}

impl fmt::Display for Combo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.strike {
            Strike::At { point, fault } => {
                write!(f, "{}@{point}:{}", self.op.name(), word(*fault))?;
            }
            Strike::Outside(o) => write!(f, "{}!{}", self.op.name(), o.name())?,
        }
        match self.then {
            Some(then) => write!(f, "+{}", then.name()),
            None => Ok(()),
        }
    }
}

/// Every combination, in an order that depends on the two inputs alone. A point the table does not
/// name adds nothing: see [`unswept`].
pub fn combos(table: &PointTable, reach: &Reach) -> Vec<Combo> {
    let mut all = Vec::new();
    for &op in OpKind::ALL {
        for point in reach.get(&op).into_iter().flatten() {
            for &fault in table.get(point).into_iter().flatten() {
                let strike = Strike::At {
                    point: point.clone(),
                    fault,
                };
                let thens = Then::ALL.map(Some).into_iter().filter(|_| disk(fault));
                all.extend(std::iter::once(None).chain(thens).map(|then| Combo {
                    op,
                    strike: strike.clone(),
                    then,
                }));
            }
        }
        all.extend(Outside::ALL.map(|o| Combo {
            op,
            strike: Strike::Outside(o),
            then: None,
        }));
    }
    all
}

/// Where the two inputs do not meet: points no operation reached, and points reached that the table
/// does not name. Either is a gap in the sweep.
pub fn unswept(table: &PointTable, reach: &Reach) -> (Vec<String>, Vec<String>) {
    let reached: BTreeSet<&String> = reach.values().flatten().collect();
    let never = table.keys().filter(|p| !reached.contains(p)).cloned();
    let unknown = reached.iter().filter(|p| !table.contains_key(**p));
    (never.collect(), unknown.map(|p| (**p).clone()).collect())
}

/// The combinations whose name is not in `ran`.
pub fn missing<'c>(combos: &'c [Combo], ran: &BTreeSet<String>) -> Vec<&'c Combo> {
    combos
        .iter()
        .filter(|c| !ran.contains(&c.to_string()))
        .collect()
}

/// The client of the operation under test, and of the one asked while it is held.
const TESTED: u32 = 1;
const BYSTANDER: u32 = 2;

/// The point at which `combo` keeps the command from ever ending while the fault stays: its keeper
/// makes a command that writes past its share wait for the disk to take its output.
fn refused(combo: &Combo) -> Option<&str> {
    match &combo.strike {
        Strike::At {
            point,
            fault: PointFault::FailStays | PointFault::FullStays,
        } if combo.op == OpKind::StartOverflow
            && ["log.append", "log.header"].contains(&point.as_str()) =>
        {
            Some(point)
        }
        _ => None,
    }
}

/// The plan that strikes `combo` once.
pub fn plan(combo: &Combo) -> Plan {
    let mut b = Build::default();
    let op = b.op(combo.op);
    if combo.strike == Strike::Outside(Outside::SlowReader) {
        b.client(TESTED, ClientFault::ReadsSlowly);
    }
    // An attach reads from what execd holds (`log.nowait`) only where something has read the output before.
    if combo.op == OpKind::Attach
        && matches!(&combo.strike, Strike::At { point, .. } if point == "log.nowait")
        && let Some(run) = op.run()
    {
        b.read_output(run);
    }
    let call = b.call(TESTED, Vec::new(), op);
    if combo.op == OpKind::StartOverflow {
        // A second command once the first has written past its share: the first's keeper is told a smaller one.
        let after = vec![After::Reached {
            point: "log.unlink".into(),
            step: call,
        }];
        let run = b.run();
        let next = b.start_op(&run, false, false);
        b.call(BYSTANDER, after, next);
    }
    match &combo.strike {
        Strike::At { point, fault } => {
            // An attach comes to the end's own points only once its job ends. A plan that ended the job only
            // after the release, or the restart, waited for a point that never came: end it first.
            let ended = combo.op == OpKind::Attach
                && matches!(fault, PointFault::Hold | PointFault::Die)
                && !["attach.", "read.", "peer.", "log.l", "log.o", "log.r"]
                    .iter()
                    .any(|p| point.starts_with(p));
            if ended {
                b.finish_once_sent(call);
            }
            b.inject(call, point, *fault);
            if point == "logs.dry" && *fault == PointFault::Hold {
                b.end_in_turn(call, point);
            } else if *fault == PointFault::Hold {
                // Something that shares nothing with it must still be answered.
                // An attach can be answered before the point, and a keeper is told its smaller
                // share after its start is: the call over says nothing about the hold.
                let late = ended || (combo.op == OpKind::StartOverflow && point == "log.limit");
                let (point, step) = (point.clone(), call);
                let at = if late {
                    After::Struck {
                        point: point.clone(),
                        step,
                    }
                } else {
                    After::Reached {
                        point: point.clone(),
                        step,
                    }
                };
                let other = b.call(BYSTANDER, vec![at.clone()], crate::history::Op::List);
                b.release_at(call, &point, at, &[other]);
            }
        }
        Strike::Outside(o) => match o {
            Outside::SlowReader => {}
            Outside::ClientLeaves => b.leave(call, TESTED),
            Outside::KillExecd => b.outside(call, Fault::KillExecd),
            Outside::RestartExecd => b.outside(call, Fault::RestartExecd),
            Outside::PauseExecd => b.outside(call, Fault::PauseExecd { ms: PAUSE_MS }),
            Outside::PowerLoss => b.outside(call, Fault::PowerLoss),
            Outside::StepClock => b.outside(
                call,
                Fault::StepClock {
                    secs: CLOCK_STEP_SECS,
                },
            ),
        },
    }
    let refused = refused(combo);
    if refused.is_some() {
        b.never_ends_before_calm(call);
    }
    if let Some(then) = combo.then {
        if let Some(point) = refused {
            b.while_refused(call, point, then);
        } else {
            // A terminal writes when its command does, not when a request asks.
            let writes = matches!(&combo.strike, Strike::At { point, .. } if point == "log.append");
            b.after_the_call(call, then, writes);
        }
    }
    b.finish(0)
}
