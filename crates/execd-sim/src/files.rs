//! Plans of file operations only: several clients on a few paths that share parents, spelled through
//! a link and `..`, so that two of them meet. Every write holds a value of its own.

use crate::coverage::Coverage;
use crate::generate::{Rng, Struck, apply, least, trim};
use crate::history::{Fault, Op, PointFault};
use crate::ops::OpKind;
use crate::plan::{Act, After, ClientFault, Plan, Step, Thing};
use crate::scaffold::Build;
use crate::sweep::{Outside, PointTable, Reach, Strike, combos};

/// The operations on files.
pub const OPS: &[OpKind] = &[
    OpKind::Write,
    OpKind::Delete,
    OpKind::Upload,
    OpKind::Read,
    OpKind::Stat,
    OpKind::ListDir,
    OpKind::Search,
    OpKind::ReadArchive,
];

/// Writes come more often than what reads them.
const MIX: &[OpKind] = &[
    OpKind::Write,
    OpKind::Write,
    OpKind::Write,
    OpKind::Upload,
    OpKind::Upload,
    OpKind::Delete,
    OpKind::Delete,
    OpKind::Read,
    OpKind::Read,
    OpKind::Stat,
    OpKind::ListDir,
    OpKind::Search,
    OpKind::ReadArchive,
];

/// Files there before the calls, the first always.
const THERE: &[&str] = &["d/f", "d/g", "g", "d/s/h"];
/// What a write may name: the files, by other spellings, ones not there yet, and a directory.
const WRITE: &[&str] = &[
    "d/f", "d/f", "d/f", "l/f", "l/../d/f", "d/g", "g", "l/../g", "d/s/h", "n/m/f", "d",
];
/// Never a link itself: a delete of one removes the link.
const DELETE: &[&str] = &["d/f", "d/f", "d", "d/s", "l/f", "d/g", "g", "n"];
/// An archive cannot go through a link: the upload is refused.
const UPLOAD: &[&str] = &["d/f", "d/f", "d/g", "g", "d/s/h", "n/m/f"];
const DIRS: &[&str] = &["d", "", "l", "d/s"];

struct World {
    /// What `d/f` holds at first, for a conditional write.
    held: String,
    /// Whether `d` may be deleted. `l/..` then names nothing once it is, whatever was there when
    /// it was sent, so a plan has one or the other.
    dirs_go: bool,
}

fn world(b: &mut Build, rng: &mut Rng) -> World {
    let held = b.file("d/f");
    for path in &THERE[1..] {
        if rng.one_in(2) {
            b.file(path);
        }
    }
    b.place("l", Thing::Link { to: "d".into() });
    World {
        held,
        dirs_go: rng.one_in(2),
    }
}

fn op(w: &World, b: &mut Build, rng: &mut Rng, kind: OpKind) -> Op {
    let pick = |rng: &mut Rng, from: &[&str]| {
        let may: Vec<&str> = from
            .iter()
            .copied()
            .filter(|p| {
                if w.dirs_go {
                    !p.contains("..")
                } else {
                    *p != "d" || kind != OpKind::Delete
                }
            })
            .collect();
        (*rng.pick(&may)).to_string()
    };
    match kind {
        OpKind::Write => {
            let path = pick(rng, WRITE);
            b.paths.insert(path.clone());
            Op::Write {
                path,
                value: b.value(),
                over: rng.one_in(3).then(|| w.held.clone()),
            }
        }
        OpKind::Delete => Op::Delete {
            path: pick(rng, DELETE),
        },
        OpKind::Upload => {
            let mut files = vec![(pick(rng, UPLOAD), b.value())];
            for _ in 0..rng.below(3) {
                let next = pick(rng, UPLOAD);
                if files.iter().all(|f| f.0 != next) {
                    files.push((next, b.value()));
                }
            }
            b.paths.extend(files.iter().map(|f| f.0.clone()));
            Op::Upload { files }
        }
        OpKind::Stat => Op::Stat {
            path: pick(rng, WRITE),
        },
        OpKind::ListDir => Op::ListDir {
            path: pick(rng, DIRS),
        },
        OpKind::Search => Op::Search {
            path: pick(rng, DIRS),
            query: w.held.clone(),
        },
        OpKind::ReadArchive => Op::ReadArchive {
            path: pick(rng, DIRS),
        },
        _ => Op::Read {
            path: pick(rng, WRITE),
        },
    }
}

/// The same inputs give the same plan.
pub fn generate_files(seed: u64, table: &PointTable, reach: &Reach, tried: &Coverage) -> Plan {
    let mut rng = Rng::new(seed);
    let rng = &mut rng;
    let mut all = combos(table, reach);
    all.retain(|c| c.then.is_none() && OPS.contains(&c.op));
    let mut b = Build::default();
    let w = world(&mut b, rng);

    let first = least(rng, &all, |c| tried.tries(&c.to_string())).cloned();
    let Some(first) = first else {
        return b.finish(seed);
    };
    // Client faults are set before any request of theirs.
    if first.strike == Strike::Outside(Outside::SlowReader) {
        b.client(1, ClientFault::ReadsSlowly);
    }
    let stalls = rng.one_in(8);
    if stalls {
        b.client(3, ClientFault::StallsBody);
    }
    let first_op = op(&w, &mut b, rng, first.op);
    let a = b.call(1, Vec::new(), first_op);
    let mut struck = vec![Struck {
        call: a,
        client: 1,
        strike: first.strike.clone(),
    }];
    let meet = match &first.strike {
        Strike::At { point, .. } => After::Reached {
            point: point.clone(),
            step: a,
        },
        Strike::Outside(_) => After::Sent(a),
    };
    let kind = *rng.pick(MIX);
    let second = op(&w, &mut b, rng, kind);
    let other = b.call(2, vec![meet], second);
    let mut last = other;
    // A call whose client may never send its body is not waited for.
    let mut last_ends = true;
    for _ in 0..1 + rng.below(6) {
        let client = 3 + rng.below(3) as u32;
        let after = match rng.below(4) {
            0 => vec![After::Sent(a)],
            1 => vec![After::Sent(last)],
            2 if last_ends => vec![After::Done(last)],
            _ => Vec::new(),
        };
        let kind = *rng.pick(MIX);
        let next = op(&w, &mut b, rng, kind);
        last_ends = !(stalls && client == 3);
        last = b.call(client, after, next);
    }
    for s in &struck {
        apply(&mut b, s);
    }
    if let Strike::At {
        point,
        fault: PointFault::Hold,
    } = &struck[0].strike
    {
        // Not every call: one may wait for the held one to be over.
        b.release(a, point, &[other]);
    }
    struck.clear();
    // One or two more things go wrong.
    for _ in 0..rng.below(3) {
        if b.clone_plan().faults() >= crate::MAX_FAULTS {
            break;
        }
        match rng.below(4) {
            0 => b.outside(other, Fault::KillExecd),
            1 => b.outside(last, Fault::PowerLoss),
            2 => b.outside(last, Fault::RestartExecd),
            _ => b.leave(other, 2),
        }
    }
    respell(trim(b.finish(seed)))
}

/// A power loss may take `d`, and `l/..` names nothing without it: a plan that loses the power says
/// each such path plainly.
fn respell(mut plan: Plan) -> Plan {
    let lost = |s: &Step| matches!(&s.act, Act::Fault(f) if f.loses_power());
    if !plan.steps.iter().any(lost) {
        return plan;
    }
    let plain = |path: &mut String| {
        if let Some(rest) = path.strip_prefix("l/../") {
            *path = rest.to_string();
        }
    };
    for step in &mut plan.steps {
        if let Act::Call { op, .. } = &mut step.act {
            match op {
                Op::Write { path, .. } | Op::Read { path } | Op::Stat { path } => plain(path),
                Op::Delete { path } => plain(path),
                _ => {}
            }
        }
    }
    plan
}
