//! A made-up table of 40 points and a reach map, standing in for the director's first run.

use std::collections::BTreeSet;

use execd_sim::history::PointFault::{self, Die, Fail, Full, Hold, Leave, Partial};
use execd_sim::ops::OpKind::{self, *};
use execd_sim::sweep::{PointTable, Reach};

const WRITE: &[PointFault] = &[Hold, Fail, Full, Partial, Die];
const EFFECT: &[PointFault] = &[Hold, Fail, Die];
const STEP: &[PointFault] = &[Hold, Die, Leave];
const READ: &[PointFault] = &[Hold, Fail, Leave];

type Uses = &'static [OpKind];

const JOB_STARTS: Uses = &[Start, StartKeyed];
const RUNS: Uses = &[Exec, ExecStream, Start, StartKeyed];
const STOPS: Uses = &[Stop, StopRemove, Wipe];
const REMOVES: Uses = &[StopRemove, Remove, Wipe];
const READS: Uses = &[Output, Attach, Logs];
const SAVES: Uses = &[Start, StartKeyed, Keep, Seen, Resize, Stop, Remove];
const LOCKS: Uses = &[Write, Delete, Upload];

const POINTS: [(&str, &[PointFault], Uses); 40] = [
    ("start.claim_save", WRITE, &[StartKeyed]),
    ("start.claimed", STEP, JOB_STARTS),
    ("start.spawn", EFFECT, RUNS),
    ("start.spawned", STEP, RUNS),
    ("start.ledger_append", WRITE, JOB_STARTS),
    ("stop.termed", STEP, STOPS),
    ("stop.killed", STEP, STOPS),
    ("stop.before_answer", STEP, STOPS),
    ("remove.taken", STEP, REMOVES),
    ("remove.unlink_spool", EFFECT, REMOVES),
    ("remove.cgroup", EFFECT, REMOVES),
    ("patch.applied", STEP, &[Keep, Seen]),
    ("stdin.write", EFFECT, &[Input, CloseInput]),
    ("stdin.term_send", EFFECT, &[Input, Resize]),
    ("signal.send", EFFECT, &[Signal]),
    ("resize.apply", STEP, &[Resize]),
    ("attach.before_decide", STEP, &[Attach]),
    ("attach.after_decide", STEP, &[Attach]),
    ("spool.read", READ, READS),
    ("ring.read", READ, READS),
    ("journal.append", WRITE, RUNS),
    ("ring.write", WRITE, RUNS),
    ("output.sync", EFFECT, RUNS),
    ("ledger.append", WRITE, SAVES),
    ("ledger.sync", EFFECT, SAVES),
    ("ledger.fold", WRITE, SAVES),
    ("path.queued", STEP, LOCKS),
    ("path.granted", STEP, LOCKS),
    ("write.temp", WRITE, &[Write]),
    ("write.rename", EFFECT, &[Write]),
    ("delete.unlink", EFFECT, &[Delete]),
    ("archive.record", WRITE, &[Upload]),
    ("archive.stage", WRITE, &[Upload]),
    ("archive.apply", WRITE, &[Upload]),
    ("archive.retire", EFFECT, &[Upload]),
    ("list.walk", READ, &[ListDir]),
    ("search.walk", READ, &[Search]),
    ("stat.meta", READ, &[Stat, Read]),
    ("retire.closed", STEP, &[Retire]),
    ("archive.read", READ, &[ReadArchive]),
];

pub fn universe() -> (PointTable, Reach) {
    let mut table = PointTable::new();
    let mut reach = Reach::new();
    for (name, words, uses) in POINTS {
        table.insert(name.into(), words.iter().copied().collect::<BTreeSet<_>>());
        for op in uses {
            reach.entry(*op).or_default().insert(name.to_string());
        }
    }
    assert_eq!(table.len(), 40);
    (table, reach)
}
