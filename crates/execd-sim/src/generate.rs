//! A seed and what has been tried, to a plan: several clients, operations overlapping, at most three
//! faults, aimed at the pairs run least.

use crate::coverage::{Coverage, overlap_name};
use crate::history::{Fault, Op, PointFault};
use crate::ops::OpKind;
use crate::plan::{After, ClientFault, JobFault, Plan, Thing};
use crate::scaffold::{Build, CLOCK_STEP_SECS, PAUSE_MS};
use crate::sweep::{Combo, Outside, PointTable, Reach, Strike, combos};
use crate::wellformed::MAX_FAULTS;

/// SplitMix64. Written out so that a seed gives the same plan on every machine and after every
/// dependency's update.
#[derive(Clone, Debug)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// In `0..n`; 0 when `n` is.
    pub fn below(&mut self, n: usize) -> usize {
        ((u128::from(self.next_u64()) * n as u128) >> 64) as usize
    }

    pub fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    pub fn pick<'a, T>(&mut self, from: &'a [T]) -> &'a T {
        &from[self.below(from.len())]
    }
}

/// One plan in so many has two scopes side by side.
const TWINS: usize = 4;
/// How many candidates are drawn to find one tried little.
const DRAWS: usize = 8;
/// The components of a name as deep as an archive can hold one.
const DEEP_NAME: usize = 500_000;
/// Uploads stalled at once by a crowd: more than execd's blocking pool.
const CROWD: usize = 600;

/// The files plans use: plain, under one directory, through a link and `..`, a name as long as a name
/// can be, one of `/proc`'s, a FIFO, and a tree deeper than a stack.
fn path(b: &mut Build, rng: &mut Rng, placed: &mut Vec<usize>) -> String {
    let choice = rng.below(12);
    let (path, place): (String, Option<(&str, Thing)>) = match choice {
        0 | 1 => ("d/f".into(), None),
        2 => ("d/g".into(), None),
        3 => ("g".into(), None),
        4 => (
            "l/../d/f".into(),
            Some(("l", Thing::Link { to: "d".into() })),
        ),
        5 => ("l/f".into(), Some(("l", Thing::Link { to: "d".into() }))),
        6 => ("n".repeat(255), None),
        7 => ("/proc/version".into(), None),
        8 => ("pipe".into(), Some(("pipe", Thing::Fifo))),
        9 => ("deep".into(), Some(("deep", Thing::Tree { depth: 20_000 }))),
        10 => (
            "owned".into(),
            Some((
                "owned",
                Thing::Owned {
                    owner: 65_534,
                    group: 65_534,
                    mode: 0o600,
                },
            )),
        ),
        _ => ("w/".repeat(200) + "f", None),
    };
    if let Some((at, what)) = place
        && !placed.contains(&choice)
    {
        placed.push(choice);
        b.place(at, what);
    }
    path
}

/// What the plan's calls may act on: made in setup, before any call under test.
struct World {
    paths: Vec<String>,
    /// A value a file already holds, for a conditional write.
    held: String,
    running: (String, String),
    ended: String,
}

fn world(b: &mut Build, rng: &mut Rng) -> World {
    let mut placed = Vec::new();
    let mut paths: Vec<String> = (0..3).map(|_| path(b, rng, &mut placed)).collect();
    paths.push("d/f".into());
    let held = b.file("d/f");
    let does = |rng: &mut Rng| {
        rng.one_in(3).then(|| {
            *rng.pick(&[
                JobFault::IgnoresSigterm,
                JobFault::DoubleForks,
                JobFault::RewritesOutput,
                JobFault::Floods,
            ])
        })
    };
    let script = does(rng);
    let piped = b.job(false, script);
    let terminal = b.job(true, None);
    let ended = b.ended_job();
    World {
        paths,
        held,
        running: (piped.run, terminal.run),
        ended: ended.run,
    }
}

impl World {
    /// An operation of `kind` on what the plan shares, so that two of them meet.
    fn op(&self, b: &mut Build, rng: &mut Rng, kind: OpKind) -> Op {
        use OpKind as K;
        let run = |rng: &mut Rng| {
            rng.pick(&[
                &self.running.0,
                &self.running.0,
                &self.running.1,
                &self.ended,
            ])
            .to_string()
        };
        let path = |rng: &mut Rng| rng.pick(&self.paths).clone();
        match kind {
            K::Exec | K::ExecStream => Op::Exec {
                run: b.run(),
                stream: kind == K::ExecStream,
            },
            K::Start | K::StartKeyed => {
                let new = b.run();
                let pty = rng.one_in(4);
                b.start_op(&new, kind == K::StartKeyed, pty)
            }
            K::StartOverflow => {
                let new = b.run();
                b.overflow_op(&new)
            }
            K::Stop | K::StopRemove => Op::Stop {
                run: run(rng),
                remove: kind == K::StopRemove,
            },
            K::Remove => Op::Remove { run: run(rng) },
            K::Wipe => Op::Wipe,
            K::Keep => Op::Keep {
                run: run(rng),
                notify: !rng.one_in(4),
            },
            K::Seen => Op::Seen {
                run: run(rng),
                offset: rng.below(8) as u64,
            },
            K::List => Op::List,
            K::Get => Op::Get { run: run(rng) },
            K::Input => Op::Input {
                run: run(rng),
                data: b.value(),
            },
            K::CloseInput => Op::CloseInput {
                run: self.running.0.clone(),
            },
            K::Signal => Op::Signal {
                run: run(rng),
                signal: (*rng.pick(&["SIGKILL", "SIGTERM", "SIGINT", "SIGHUP", "SIGUSR1"])).into(),
            },
            K::Resize => Op::Resize {
                run: self.running.1.clone(),
                cols: 1 + rng.below(200) as u16,
                rows: 1 + rng.below(60) as u16,
            },
            K::Output => Op::Output {
                run: run(rng),
                from: *rng.pick(&[0, 0, 2, 1 << 20]),
            },
            K::Attach => Op::Attach {
                run: run(rng),
                from: 0,
            },
            K::Logs => Op::Logs {
                tail: rng.one_in(2).then(|| 1 + rng.below(20) as u32),
                query: None,
                from: None,
                limit: None,
                before: None,
                follow_ms: None,
            },
            K::Write => {
                let path = path(rng);
                b.paths.insert(path.clone());
                Op::Write {
                    path,
                    value: b.value(),
                    over: rng.one_in(3).then(|| self.held.clone()),
                }
            }
            K::Delete => {
                let path = path(rng);
                b.paths.insert(path.clone());
                Op::Delete { path }
            }
            K::Upload => {
                let mut files = vec![(path(rng), b.value())];
                if rng.one_in(2) {
                    files.push(("d/g".into(), b.value()));
                }
                b.paths.extend(files.iter().map(|(p, _)| p.clone()));
                Op::Upload { files }
            }
            K::Read => Op::Read { path: path(rng) },
            K::Stat => Op::Stat { path: path(rng) },
            K::ListDir => Op::ListDir {
                path: (*rng.pick(&["d", "", "deep", "l"])).into(),
            },
            K::Search => Op::Search {
                path: (*rng.pick(&["d", "", "l"])).into(),
                query: self.held.clone(),
            },
            K::ReadArchive => Op::ReadArchive {
                path: (*rng.pick(&["d", ""])).into(),
            },
            K::Retire => Op::Retire,
            // Meaningful only after a retire: `generate` sets one up.
            K::Commit => Op::Commit,
            K::Reopen => Op::Reopen,
        }
    }
}

/// The candidate with the lowest `count`, of a few drawn.
pub(crate) fn least<'a, T>(
    rng: &mut Rng,
    from: &'a [T],
    count: impl Fn(&T) -> u64,
) -> Option<&'a T> {
    if from.is_empty() {
        return None;
    }
    (0..DRAWS).map(|_| rng.pick(from)).min_by_key(|c| count(c))
}

pub(crate) struct Struck {
    pub(crate) call: u32,
    pub(crate) client: u32,
    pub(crate) strike: Strike,
}

pub(crate) fn apply(b: &mut Build, s: &Struck) {
    let Struck {
        call,
        client,
        strike,
    } = s;
    match strike {
        Strike::At { point, fault } => b.inject(*call, point, *fault),
        Strike::Outside(o) => match o {
            Outside::SlowReader => {}
            Outside::ClientLeaves => b.leave(*call, *client),
            Outside::KillExecd => b.outside(*call, Fault::KillExecd),
            Outside::RestartExecd => b.outside(*call, Fault::RestartExecd),
            Outside::PauseExecd => b.outside(*call, Fault::PauseExecd { ms: PAUSE_MS }),
            Outside::PowerLoss => b.outside(*call, Fault::PowerLoss),
            Outside::StepClock => {
                let secs = if *call % 2 == 0 {
                    CLOCK_STEP_SECS
                } else {
                    -CLOCK_STEP_SECS
                };
                b.outside(*call, Fault::StepClock { secs });
            }
        },
    }
}

/// Two scopes that use one job name and one key, and list at the same time (P9).
fn twins(b: &mut Build, rng: &mut Rng) {
    let mut lists = Vec::new();
    let mut starts = Vec::new();
    for (client, scope) in [(5, "a"), (6, "b")] {
        let run = b.run();
        let start = Op::Start {
            job: "twin".into(),
            run,
            key: Some("k-twin".into()),
            pty: false,
            overflow: false,
        };
        starts.push(b.call_in(scope, client, Vec::new(), start));
        lists.push((client + 2, scope));
    }
    // Each list is another client's, so neither waits for the other.
    for (client, scope) in lists {
        let after = vec![After::Sent(*rng.pick(&starts))];
        b.call_in(scope, client, after, Op::List);
    }
}

/// The same inputs give the same plan.
pub fn generate(seed: u64, table: &PointTable, reach: &Reach, tried: &Coverage) -> Plan {
    let mut rng = Rng::new(seed);
    let rng = &mut rng;
    // Single faults: the sweep's second tier is two, which pairs make by themselves.
    let mut all = combos(table, reach);
    all.retain(|c| c.then.is_none());
    let mut b = Build::default();
    let w = world(&mut b, rng);

    // The pair this plan is for.
    // Never empty: every operation has its faults from outside.
    let Some(first) = least(rng, &all, |c| tried.tries(&c.to_string())).cloned() else {
        return b.finish(seed);
    };
    let name = first.to_string();
    let others: Vec<Result<&Combo, OpKind>> = if rng.one_in(2) {
        OpKind::ALL.iter().map(|o| Err(*o)).collect()
    } else {
        all.iter().filter(|c| **c != first).map(Ok).collect()
    };
    // Never empty either: there are other operations.
    let second = least(rng, &others, |o| match o {
        Ok(c) => tried.tried(&name, &c.to_string()),
        Err(op) => tried.tried(&name, &overlap_name(*op)),
    })
    .map_or(Err(first.op), |o| *o);
    let second_op = match &second {
        Ok(c) => c.op,
        Err(op) => *op,
    };

    // More operations around them.
    let extra: Vec<OpKind> = (0..rng.below(5)).map(|_| *rng.pick(OpKind::ALL)).collect();
    let kinds = [first.op, second_op]
        .into_iter()
        .chain(extra.iter().copied());
    if kinds
        .into_iter()
        .any(|k| matches!(k, OpKind::Commit | OpKind::Reopen))
    {
        b.retired();
    }

    // Client faults are set before any request of theirs.
    let third = rng.one_in(3).then(|| rng.below(6));
    let slow = |s: &Strike| *s == Strike::Outside(Outside::SlowReader);
    if slow(&first.strike) {
        b.client(1, ClientFault::ReadsSlowly);
    }
    if second.as_ref().is_ok_and(|c| slow(&c.strike)) {
        b.client(2, ClientFault::ReadsSlowly);
    }
    match third {
        Some(0) => b.client(3, ClientFault::ReadsNothing),
        Some(1) => b.client(3, ClientFault::StallsBody),
        _ => {}
    }

    let op = w.op(&mut b, rng, first.op);
    let a = b.call(1, Vec::new(), op);
    let mut struck = vec![Struck {
        call: a,
        client: 1,
        strike: first.strike.clone(),
    }];
    // The second meets the first: while it is at its point, or as soon as it is sent.
    let meet = match &first.strike {
        Strike::At { point, .. } => After::Reached {
            point: point.clone(),
            step: a,
        },
        Strike::Outside(_) => After::Sent(a),
    };
    let op = w.op(&mut b, rng, second_op);
    let other = b.call(2, vec![meet], op);
    if let Ok(c) = &second {
        struck.push(Struck {
            call: other,
            client: 2,
            strike: c.strike.clone(),
        });
    }

    // One operation many times over: what one of them holds up, several hold up longer.
    let extra: Vec<OpKind> = if rng.one_in(8) {
        std::iter::repeat_n(first.op, 3).chain(extra).collect()
    } else {
        extra
    };
    let mut last = other;
    for kind in extra {
        // Client 3 is the one that may stall; the faulted clients are left to their faults.
        let client = 3 + rng.below(3) as u32;
        let after = match rng.below(3) {
            0 => vec![After::Sent(a)],
            1 => vec![After::Sent(last)],
            _ => Vec::new(),
        };
        let op = w.op(&mut b, rng, kind);
        last = b.call(client, after, op);
    }
    // More uploads waiting for their bodies than execd has threads for files.
    if rng.one_in(400) {
        b.client(9, ClientFault::StallsBody);
        for _ in 0..CROWD {
            let value = b.value();
            b.call(
                9,
                Vec::new(),
                Op::Upload {
                    files: vec![("crowd".into(), value)],
                },
            );
        }
    }

    if rng.one_in(400) {
        let files = vec![("w/".repeat(DEEP_NAME) + "f", b.value())];
        b.call(3, Vec::new(), Op::Upload { files });
    }

    if rng.one_in(TWINS) {
        twins(&mut b, rng);
    }

    for s in &struck {
        apply(&mut b, s);
    }
    let calls: Vec<u32> = b.calls.iter().map(|c| c.0).collect();
    for s in &struck {
        if let Strike::At {
            point,
            fault: PointFault::Hold,
        } = &s.strike
        {
            let others: Vec<u32> = calls.iter().copied().filter(|c| *c != s.call).collect();
            b.release(s.call, point, &others);
        }
    }

    // A command of the plan's own that ends while execd is down, when something kills it.
    let jobs: Vec<u32> = b.jobs.iter().map(|j| j.start).collect();
    let kill = struck.iter().any(|s| {
        matches!(
            s.strike,
            Strike::Outside(Outside::KillExecd | Outside::PowerLoss)
        )
    });
    let mut plan_faults = b.clone_plan().faults();
    if kill && plan_faults < MAX_FAULTS && rng.one_in(2) {
        let job = jobs[0];
        b.job_does(job, JobFault::EndsWhileExecdIsDown);
        b.end_while_down(job);
        plan_faults += 1;
    }
    if plan_faults < MAX_FAULTS {
        match third {
            Some(2) => b.outside(
                a,
                Fault::StepClock {
                    secs: -CLOCK_STEP_SECS,
                },
            ),
            Some(3) => b.outside(other, Fault::RestartExecd),
            Some(4) => b.leave(other, 2),
            Some(5) => b.job_does(jobs[0], JobFault::Floods),
            _ => {}
        }
    }
    let plan = b.finish(seed);
    trim(plan)
}

/// Drop job scripts, then the third client's fault, past the third fault.
pub(crate) fn trim(mut plan: Plan) -> Plan {
    use crate::plan::Act;
    while plan.faults() > MAX_FAULTS {
        let spare = plan
            .steps
            .iter()
            .rposition(|s| matches!(s.act, Act::Job { .. }))
            .or_else(|| {
                plan.steps
                    .iter()
                    .position(|s| matches!(s.act, Act::Client { client: 3, .. }))
            })
            .or_else(|| {
                plan.steps
                    .iter()
                    .position(|s| matches!(s.act, Act::Client { .. }))
            });
        match spare {
            Some(i) => {
                let gone = plan.steps.remove(i);
                plan.splice_out(&gone);
            }
            None => break,
        }
    }
    plan
}
