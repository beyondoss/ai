//! Plans of logs readers that keep their place: several runs that start, write, are quiet, end, are removed
//! and lose their oldest output while readers go on from a cursor or page back, with reads and ends held
//! half way.

use crate::generate::Rng;
use crate::history::{Op, PointFault};
use crate::plan::{Act, After, JobFault, Plan};
use crate::scaffold::Build;
use crate::wellformed::MAX_FAULTS;

/// Where a read is held: with a run read to where it is written, and, a search, before it reads on.
const DRY: &str = "logs.dry";
const CHUNK: &str = "logs.chunk";
/// Where a command's end is held, on the call that started it.
const ENDS: &[&str] = &[
    "end.group_empty",
    "end.output_finished",
    "end.output_synced",
    "end.release",
    "end.saved",
];

/// How a reader goes on.
#[derive(Clone, Copy)]
enum Kind {
    /// From its cursor, having begun at the oldest line.
    Follow,
    /// From its cursor, having begun with the newest lines.
    TailFollow(u32),
    /// Page by page from the newest lines back.
    Pages(u32),
}

struct Reader {
    kind: Kind,
    limit: Option<u32>,
    follow_ms: Option<u32>,
    search: bool,
    last: Option<u32>,
}

struct Run {
    name: String,
    start: Option<u32>,
    over: bool,
}

/// A hold not yet let go of, and after how many more events it is.
struct Held {
    call: u32,
    point: &'static str,
    left: usize,
    /// The reader whose read it is.
    reader: Option<usize>,
}

struct Making {
    b: Build,
    runs: Vec<Run>,
    readers: Vec<Reader>,
    held: Vec<Held>,
    /// What the next event waits for.
    after: Vec<After>,
    faults: usize,
}

impl Making {
    fn start(&mut self, rng: &mut Rng) {
        let Some(n) = self.runs.iter().position(|r| r.start.is_none()) else {
            return;
        };
        let run = self.runs[n].name.clone();
        let op = self.b.start_op(&run, false, false);
        let call = self.b.call(n as u32 + 20, self.after.clone(), op);
        self.runs[n].start = Some(call);
        self.after = vec![After::Done(call)];
        if self.faults < MAX_FAULTS && rng.one_in(8) {
            self.faults += 1;
            self.b.job_does(call, JobFault::Floods);
        }
        if self.faults < MAX_FAULTS && rng.one_in(6) {
            self.faults += 1;
            let point = *rng.pick(ENDS);
            self.b.inject(call, point, PointFault::Hold);
            // Counted from the command's end.
            self.held.push(Held {
                call,
                point,
                left: usize::MAX,
                reader: None,
            });
        }
    }

    fn running(&self, rng: &mut Rng) -> Option<usize> {
        let running: Vec<usize> = (0..self.runs.len())
            .filter(|&n| self.runs[n].start.is_some() && !self.runs[n].over)
            .collect();
        (!running.is_empty()).then(|| *rng.pick(&running))
    }

    fn say(&mut self, rng: &mut Rng) {
        if let Some(start) = self.running(rng).and_then(|n| self.runs[n].start) {
            let id = self.b.push(self.after.clone(), Act::Say { step: start });
            self.after = vec![After::Done(id)];
        }
    }

    fn end(&mut self, rng: &mut Rng) {
        let Some(n) = self.running(rng) else {
            return;
        };
        let Some(start) = self.runs[n].start else {
            return;
        };
        self.runs[n].over = true;
        let finish = self.b.push(self.after.clone(), Act::Finish { step: start });
        self.after = vec![After::Done(finish)];
        if let Some(h) = self.held.iter_mut().find(|h| h.call == start) {
            h.left = 1 + rng.below(4);
            return;
        }
        // Over for execd too before what is next, or only for the command.
        if rng.one_in(2) {
            let op = Op::Attach {
                run: self.runs[n].name.clone(),
                from: 0,
            };
            let attach = self.b.call(n as u32 + 40, self.after.clone(), op);
            self.after = vec![After::Done(attach)];
        }
    }

    fn remove(&mut self, rng: &mut Rng) {
        let over: Vec<usize> = (0..self.runs.len())
            .filter(|&n| self.runs[n].over)
            .collect();
        // A removal waits for a read that holds the run's output.
        if over.is_empty() || !self.held.is_empty() {
            return;
        }
        let run = self.runs[*rng.pick(&over)].name.clone();
        let call = self.b.call(9, self.after.clone(), Op::Remove { run });
        self.after = vec![After::Done(call)];
    }

    fn read(&mut self, rng: &mut Rng) {
        // A reader whose read is held asks nothing more, and no other search gets a turn meanwhile.
        let held_read = self.held.iter().any(|h| h.reader.is_some());
        let free: Vec<usize> = (0..self.readers.len())
            .filter(|&k| !self.held.iter().any(|h| h.reader == Some(k)))
            .filter(|&k| !(held_read && self.readers[k].search))
            .collect();
        if free.is_empty() {
            return;
        }
        let k = *rng.pick(&free);
        let r = &self.readers[k];
        let (mut tail, mut from, mut before) = (None, None, None);
        match (r.kind, r.last) {
            (Kind::Follow, last) => from = last,
            (Kind::TailFollow(n), None) | (Kind::Pages(n), None) => tail = Some(n),
            (Kind::TailFollow(_), last) => from = last,
            // Now and then the newest lines anew.
            (Kind::Pages(n), last) => {
                if rng.one_in(5) {
                    tail = Some(n);
                } else {
                    (tail, before) = (Some(n), last);
                }
            }
        }
        let op = Op::Logs {
            tail,
            query: r.search.then(|| "*".into()),
            from,
            limit: r.limit.filter(|_| tail.is_none()),
            before,
            follow_ms: r.follow_ms.filter(|_| from.is_some()),
        };
        let mut after = self.after.clone();
        after.extend(r.last.map(After::Done));
        let search = r.search;
        let call = self.b.call(k as u32 + 10, after, op);
        self.readers[k].last = Some(call);
        self.after = vec![After::Done(call)];
        let point = if search && rng.one_in(2) { CHUNK } else { DRY };
        if self.faults < MAX_FAULTS && !held_read && rng.one_in(3) {
            self.faults += 1;
            self.b.inject(call, point, PointFault::Hold);
            self.held.push(Held {
                call,
                point,
                left: 2 + rng.below(6),
                reader: Some(k),
            });
            self.after = vec![After::Reached {
                point: point.into(),
                step: call,
            }];
        }
    }

    /// Let go of the holds whose events have passed; all of them, `now`.
    fn let_go(&mut self, now: bool) {
        let mut kept = Vec::new();
        for mut h in std::mem::take(&mut self.held) {
            if !now && h.left > 0 {
                if h.left != usize::MAX {
                    h.left -= 1;
                }
                kept.push(h);
                continue;
            }
            let mut after = self.after.clone();
            if h.reader.is_some() {
                after.push(After::Reached {
                    point: h.point.into(),
                    step: h.call,
                });
            }
            let id = self.b.push(
                after,
                Act::Release {
                    step: h.call,
                    point: h.point.into(),
                },
            );
            self.b.upsets.push(id);
            self.after = vec![After::Done(id)];
        }
        self.held = kept;
    }
}

/// The same seed gives the same plan.
pub fn generate_readers(seed: u64) -> Plan {
    let mut rng = Rng::new(seed);
    let rng = &mut rng;
    let mut b = Build::default();
    let runs = (0..2 + rng.below(5))
        .map(|_| Run {
            name: b.run(),
            start: None,
            over: false,
        })
        .collect();
    let readers = (0..1 + rng.below(3))
        .map(|_| {
            let kind = match rng.below(4) {
                0 | 1 => Kind::Follow,
                2 => Kind::TailFollow(1 + rng.below(6) as u32),
                _ => Kind::Pages(1 + rng.below(5) as u32),
            };
            Reader {
                kind,
                limit: rng.one_in(2).then(|| 2 + rng.below(14) as u32),
                follow_ms: rng.one_in(4).then(|| 50 + rng.below(250) as u32),
                search: rng.one_in(4),
                last: None,
            }
        })
        .collect();
    let mut m = Making {
        b,
        runs,
        readers,
        held: Vec::new(),
        after: Vec::new(),
        faults: 0,
    };
    m.start(rng);
    m.start(rng);
    for _ in 0..8 + rng.below(20) {
        match rng.below(20) {
            0..=2 => m.start(rng),
            3..=6 => m.say(rng),
            7..=9 => m.end(rng),
            10 => m.remove(rng),
            _ => m.read(rng),
        }
        m.let_go(false);
    }
    m.let_go(true);
    m.b.finish(seed)
}
