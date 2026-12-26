//! Many plans at once, and what they add up to: reach, the sweep, random seeds, the hunt for a bug put
//! back, replay and shrinking.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use execd::__points::{DIE, FAIL, SHORT, TABLE};
use execd_sim::coverage::Coverage;
use execd_sim::files;
use execd_sim::generate::{Rng, generate};
use execd_sim::history::{Event, History, Op, PointFault, Witness};
use execd_sim::ops::OpKind;
use execd_sim::oracle::{Verdict, judge};
use execd_sim::plan::{Act, After, Plan, Step};
use execd_sim::readers;
use execd_sim::sweep::{Combo, Outside, PointTable, Reach, Strike, combos, plan, unswept};
use tokio::task::JoinSet;

use crate::director::{Config, Notes, Outcome, run};

/// Every point of execd and the faults its row allows. Knobs are not points.
pub fn table() -> PointTable {
    TABLE
        .iter()
        .filter(|r| r.words & DIE != 0)
        .map(|r| {
            let mut faults = BTreeSet::from([PointFault::Hold, PointFault::Die, PointFault::Leave]);
            if r.words & FAIL != 0 {
                faults.extend([
                    PointFault::Fail,
                    PointFault::Full,
                    PointFault::FailStays,
                    PointFault::FullStays,
                ]);
            }
            if r.words & SHORT != 0 {
                faults.insert(PointFault::Partial);
            }
            (r.name.to_string(), faults)
        })
        .collect()
}

/// Longer than any run that is going to end.
const RUN_MOST: Duration = Duration::from_secs(90);

pub struct Campaign {
    pub cfg: Arc<Config>,
    /// Plans run at once.
    pub jobs: usize,
    /// Where failures are written.
    pub out: PathBuf,
    pub runs: Arc<AtomicU64>,
    /// Plans of file operations only.
    pub files: bool,
    /// Plans of logs readers only.
    pub readers: bool,
}

pub struct Ran {
    pub name: String,
    pub plan: Plan,
    pub result: Result<(Outcome, Verdict), String>,
}

/// A violation with its particulars left out, so that the same bug found twice is one.
pub fn signature(promise: &str, what: &str) -> String {
    let mut shape = String::new();
    for word in what.split_whitespace() {
        let word = if word.chars().any(|c| c.is_ascii_digit()) {
            "#"
        } else {
            word
        };
        shape.push(' ');
        shape.push_str(word);
    }
    shape.truncate(90);
    format!("{promise}{shape}")
}

/// What went wrong around the run, so that a bug that needs no fault is told from one that needs one.
fn context(history: &History) -> String {
    let mut seen = BTreeSet::new();
    for e in &history.events {
        match e {
            Event::Fault(f) => {
                let name = serde_json::to_value(f).unwrap_or_default();
                seen.insert(name.as_str().map_or_else(
                    || {
                        name.as_object()
                            .and_then(|o| o.keys().next().cloned())
                            .unwrap_or_default()
                    },
                    str::to_string,
                ));
            }
            Event::Injected { fault, .. } => {
                seen.insert(format!("{fault:?}"));
            }
            _ => {}
        }
    }
    seen.into_iter().collect::<Vec<_>>().join(",")
}

pub fn signatures(history: &History, v: &Verdict) -> BTreeSet<String> {
    let context = context(history);
    v.violations
        .iter()
        .map(|v| {
            format!(
                "{} [{context}]",
                signature(&format!("{:?}", v.promise), &v.what)
            )
        })
        .collect()
}

impl Campaign {
    fn sim(&self) -> String {
        format!(
            "{}-{}",
            std::process::id(),
            self.runs.fetch_add(1, Ordering::Relaxed)
        )
    }

    pub fn sweep_plans(&self, reach: &Reach, shard: (usize, usize)) -> Vec<(String, Plan)> {
        let mut plans = sweep_plans(reach, shard);
        if self.files {
            plans.retain(|(name, _)| {
                let op = name.split(['@', '!']).next().unwrap_or_default();
                files::OPS.iter().any(|o| o.name() == op)
            });
        }
        plans
    }

    pub fn generate(&self, seed: u64, table: &PointTable, reach: &Reach, tried: &Coverage) -> Plan {
        if self.readers {
            readers::generate_readers(seed)
        } else if self.files {
            files::generate_files(seed, table, reach, tried)
        } else {
            generate(seed, table, reach, tried)
        }
    }

    pub async fn one(cfg: Arc<Config>, sim: String, name: String, plan: Plan) -> Ran {
        // A run that does not end is the director's failure, named by its plan.
        let ran = tokio::time::timeout(RUN_MOST, run(&plan, &cfg, &sim));
        let ran = ran
            .await
            .unwrap_or_else(|_| Err(std::io::Error::other("the run did not end")));
        let result = match ran {
            Ok(outcome) => {
                let verdict = judge(&outcome.history);
                Ok((outcome, verdict))
            }
            Err(e) => Err(e.to_string()),
        };
        Ran { name, plan, result }
    }

    /// Run the plans `next` gives, several at once, until it gives none or `each` says stop.
    pub async fn each(
        &self,
        mut next: impl FnMut(&Coverage) -> Option<(String, Plan)>,
        mut each: impl FnMut(Ran) -> bool,
    ) -> Coverage {
        let mut tried = Coverage::default();
        let mut set = JoinSet::new();
        let mut stop = false;
        loop {
            while !stop && set.len() < self.jobs {
                let Some((name, plan)) = next(&tried) else {
                    break;
                };
                set.spawn(Self::one(self.cfg.clone(), self.sim(), name, plan));
            }
            let Some(done) = set.join_next().await else {
                return tried;
            };
            let Ok(ran) = done else {
                eprintln!(
                    "a run of the director panicked: {done:?}",
                    done = done.err()
                );
                std::process::exit(crate::DIRECTOR);
            };
            if let Ok((outcome, _)) = &ran.result {
                tried.record(&ran.plan, &outcome.history);
            }
            stop |= each(ran);
        }
    }

    /// Write a failing run's plan, history and verdict, and say where.
    pub fn keep(&self, ran: &Ran) -> std::io::Result<PathBuf> {
        // Not `:`, which an uploaded artifact refuses.
        let dir = self.out.join(ran.name.replace(['/', ' ', ':'], "_"));
        std::fs::create_dir_all(&dir)?;
        std::fs::write(
            dir.join("plan.json"),
            ran.plan.to_json().map_err(std::io::Error::other)?,
        )?;
        match &ran.result {
            Ok((outcome, verdict)) => {
                std::fs::write(
                    dir.join("history.json"),
                    outcome.history.to_json().map_err(std::io::Error::other)?,
                )?;
                std::fs::write(dir.join("execd.log"), &outcome.log)?;
                std::fs::write(
                    dir.join("verdict.txt"),
                    format!("{}\n{:#?}\n", text(verdict), outcome.notes),
                )?;
            }
            Err(e) => std::fs::write(dir.join("verdict.txt"), e)?,
        }
        Ok(dir)
    }
}

pub fn text(v: &Verdict) -> String {
    let mut out = String::new();
    for x in &v.violations {
        out.push_str(&format!(
            "broke {:?}: {} (events {:?})\n",
            x.promise, x.what, x.events
        ));
    }
    for (p, what) in &v.too_ambiguous {
        out.push_str(&format!("too ambiguous {p:?}: {what}\n"));
    }
    for p in &v.not_judged {
        out.push_str(&format!("not judged {p:?}\n"));
    }
    for m in &v.malformed {
        out.push_str(&format!("malformed: {m}\n"));
    }
    if out.is_empty() {
        out.push_str("every promise held\n");
    }
    out
}

/// What a set of runs came to.
#[derive(Default)]
pub struct Tally {
    pub plans: u64,
    pub broken: BTreeMap<String, (u64, PathBuf, String)>,
    pub director: Vec<String>,
    pub not_judged: BTreeMap<String, u64>,
    /// Runs where the director held a thread that serves requests: their P7 is not judged, by the plan's own
    /// doing, so it is no gap.
    pub held_servers: u64,
    pub stalled: u64,
    /// Where a few of the runs that stalled are.
    stalls: Vec<PathBuf>,
    pub ambiguous: BTreeMap<String, u64>,
    pub unreached: BTreeMap<String, u64>,
    pub not_applied: BTreeMap<String, u64>,
    pub unfenced: bool,
}

impl Tally {
    fn notes(&mut self, notes: &Notes) {
        self.stalled += u64::from(!notes.stalled.is_empty());
        for (_, p) in &notes.ambiguous {
            *self.ambiguous.entry(p.clone()).or_default() += 1;
        }
        for (_, p) in &notes.unreached {
            *self.unreached.entry(p.clone()).or_default() += 1;
        }
        for what in &notes.not_applied {
            *self.not_applied.entry(what.clone()).or_default() += 1;
        }
        self.unfenced |= !notes.fenced;
    }

    /// Count one run; write it down if it is the first of its kind. Returns the signatures it broke.
    pub fn take(&mut self, c: &Campaign, ran: &Ran) -> BTreeSet<String> {
        self.plans += 1;
        // Every run's files, for a look at one that broke nothing.
        if std::env::var_os("SIM_KEEP").is_some() {
            let _ = c.keep(ran);
        }
        let (outcome, verdict) = match &ran.result {
            Ok(x) => x,
            Err(e) => {
                let dir = c.keep(ran).unwrap_or_default();
                self.director
                    .push(format!("{}: {e} ({})", ran.name, dir.display()));
                return BTreeSet::new();
            }
        };
        self.notes(&outcome.notes);
        if !outcome.notes.stalled.is_empty() && self.stalls.len() < 5 {
            self.stalls.extend(c.keep(ran).ok());
        }
        self.held_servers += u64::from(
            outcome
                .history
                .events
                .iter()
                .any(|e| matches!(e, Event::Witness(Witness::Unprobed { .. }))),
        );
        for p in &verdict.not_judged {
            *self.not_judged.entry(format!("{p:?}")).or_default() += 1;
        }
        if !verdict.malformed.is_empty() {
            let dir = c.keep(ran).unwrap_or_default();
            self.director.push(format!(
                "{}: malformed history {:?} ({})",
                ran.name,
                verdict.malformed,
                dir.display()
            ));
        }
        let broke = signatures(&outcome.history, verdict);
        for s in &broke {
            match self.broken.get_mut(s) {
                Some(known) => known.0 += 1,
                None => {
                    let dir = c.keep(ran).unwrap_or_default();
                    let what = text(verdict);
                    println!(
                        "BROKEN {s}\n  {}  plan {}\n  replay: execd-sim replay {}/plan.json --times 20",
                        what.lines().next().unwrap_or_default(),
                        ran.name,
                        dir.display()
                    );
                    self.broken.insert(s.clone(), (1, dir, what));
                }
            }
        }
        broke
    }

    pub fn report(&self, took: Duration) {
        println!(
            "{} plans in {:.0} s: {:.0} plans/min",
            self.plans,
            took.as_secs_f64(),
            self.plans as f64 * 60.0 / took.as_secs_f64().max(0.001)
        );
        for (s, (n, dir, _)) in &self.broken {
            println!("broken x{n}: {s}  [{}]", dir.display());
        }
        for e in self.director.iter().take(10) {
            println!("director: {e}");
        }
        println!("director errors: {}", self.director.len());
        println!("not judged, by promise: {:?}", self.not_judged);
        println!(
            "of those P7, runs where the director held a serving thread: {}",
            self.held_servers
        );
        println!("runs that stalled: {} {:?}", self.stalled, self.stalls);
        println!(
            "faults applied to an inexact arrival, by point: {:?}",
            self.ambiguous
        );
        println!(
            "faults never applied, point not reached: {:?}",
            self.unreached
        );
        println!("faults the director cannot apply: {:?}", self.not_applied);
        if self.unfenced {
            println!("NOTE: no cgroup parent could be made, so jobs ran unfenced (run as root)");
        }
    }

    /// Whether anything broke that is not only a bound on time.
    pub fn blocks(&self) -> bool {
        self.broken.keys().any(|s| !timing(s))
    }

    pub fn code(&self) -> i32 {
        if !self.director.is_empty() {
            crate::DIRECTOR
        } else if self.blocks() {
            crate::BROKEN
        } else if self
            .not_judged
            .iter()
            .any(|(p, n)| p != "P7" || *n > self.held_servers)
            || !self.unreached.is_empty()
            || !self.not_applied.is_empty()
        {
            crate::GAP
        } else {
            0
        }
    }
}

/// A bound on time, which a loaded runner breaks by itself: reported, and never blocking.
pub fn timing(signature: &str) -> bool {
    signature.contains(" took ") && signature.contains(" ms, bound ")
}

/// What a first run does to an operation: nothing that matters, and what opens code a quiet run never
/// enters (a client that goes, execd restarted under it).
const FIRST: [Outside; 3] = [
    Outside::SlowReader,
    Outside::ClientLeaves,
    Outside::RestartExecd,
];

/// `plan` with the operation under test asked for by three clients, who all go away once the server has
/// answered a later request: what holds up one holds up several, and what a departed client leaves
/// behind is behind three times.
fn crowd(mut plan: Plan) -> Plan {
    let Some(at) = plan
        .steps
        .iter()
        .position(|s| matches!(s.act, Act::Call { client: 1, .. }))
    else {
        return plan;
    };
    let tested = plan.steps[at].clone();
    let Act::Call { scope, op, .. } = &tested.act else {
        return plan;
    };
    let mut id = plan.steps.iter().map(|s| s.id).max().unwrap_or(0);
    let mut fresh = || {
        id += 1;
        id
    };
    let mut add = Vec::new();
    let mut calls = vec![tested.id];
    for (client, label) in [(11, "x"), (12, "y")] {
        let mut op = op.clone();
        match &mut op {
            Op::Exec { run, .. } => run.push_str(label),
            Op::Start { run, job, key, .. } => {
                run.push_str(label);
                job.push_str(label);
                if let Some(key) = key {
                    key.push_str(label);
                }
            }
            _ => {}
        }
        let step = Step {
            id: fresh(),
            after: tested.after.clone(),
            act: Act::Call {
                client,
                scope: scope.clone(),
                op,
            },
        };
        calls.push(step.id);
        add.push(step);
    }
    let list = fresh();
    add.push(Step {
        id: list,
        // A command is being spawned before its client goes: a client that leaves earlier leaves nothing
        // behind.
        after: calls
            .iter()
            .map(|c| match op {
                Op::Exec { .. } => After::Reached {
                    point: "proc.spawn_oneshot".into(),
                    step: *c,
                },
                Op::Start { .. } => After::Reached {
                    point: "proc.spawn".into(),
                    step: *c,
                },
                _ => After::Sent(*c),
            })
            .collect(),
        act: Act::Call {
            client: 0,
            scope: scope.clone(),
            op: Op::List,
        },
    });
    let mut gone = Vec::new();
    for client in [1, 11, 12] {
        let step = Step {
            id: fresh(),
            after: vec![After::Done(list)],
            act: Act::Leave { client },
        };
        gone.push(After::Done(step.id));
        add.push(step);
    }
    // A command is not ended before its clients have gone.
    for step in &mut plan.steps[at + 1..] {
        if matches!(step.act, Act::Finish { .. } | Act::Say { .. }) {
            step.after.extend(gone.iter().cloned());
        }
    }
    plan.steps.splice(at + 1..at + 1, add);
    plan
}

/// Which points each operation reaches, from a first run of each. The call under test is client 1's.
pub async fn reach(c: &Campaign, tally: &mut Tally) -> Reach {
    let mut reach = Reach::new();
    let known = table();
    let mut plans: Vec<(String, OpKind, Plan)> = OpKind::ALL
        .iter()
        .flat_map(|&op| {
            let mut first: Vec<(String, OpKind, Plan)> = FIRST
                .map(|outside| {
                    let first = plan(&Combo {
                        op,
                        strike: Strike::Outside(outside),
                        then: None,
                    });
                    (format!("reach-{}-{}", op.name(), outside.name()), op, first)
                })
                .into();
            first.push((
                format!("reach-{}-crowd", op.name()),
                op,
                crowd(plan(&Combo {
                    op,
                    strike: Strike::Outside(Outside::SlowReader),
                    then: None,
                })),
            ));
            first
        })
        .collect();
    let ops: BTreeMap<String, OpKind> = plans.iter().map(|(n, op, _)| (n.clone(), *op)).collect();
    plans.reverse();
    c.each(
        |_| plans.pop().map(|(name, _, plan)| (name, plan)),
        |ran| {
            if let (Ok((outcome, _)), Some(op)) = (&ran.result, ops.get(&ran.name)) {
                let tested = ran
                    .plan
                    .steps
                    .iter()
                    .find(|s| matches!(s.act, Act::Call { client: 1, .. }))
                    .map(|s| s.id);
                reach.entry(*op).or_default().extend(
                    outcome
                        .notes
                        .reach
                        .iter()
                        .filter(|(id, p)| Some(*id) == tested && known.contains_key(p))
                        .map(|(_, p)| p.clone()),
                );
            }
            // Nothing in these is a fault of execd's: what one breaks is a finding like any other.
            tally.take(c, &ran);
            false
        },
    )
    .await;
    reach
}

fn sweep_plans(reach: &Reach, shard: (usize, usize)) -> Vec<(String, Plan)> {
    combos(&table(), reach)
        .iter()
        .enumerate()
        // Not `i % n`: what a combination costs recurs in the list (by its fault), and a shard count
        // that shares the period gave some shards only the slow ones.
        .filter(|(i, _)| (i + i / shard.1) % shard.1 == shard.0)
        .flat_map(|(_, combo)| {
            let one = plan(combo);
            // A point that stays broken is also met by three clients who go away.
            let stays = matches!(
                combo.strike,
                Strike::At {
                    fault: PointFault::FailStays,
                    ..
                }
            ) && combo.then.is_none();
            let many = stays.then(|| (format!("{combo}+crowd"), crowd(one.clone())));
            std::iter::once((combo.to_string(), one)).chain(many)
        })
        .collect()
}

/// The points no plan of the sweep reaches, each with why. One that is not here fails the sweep.
const UNREACHED: &[(&str, &[&str])] = &[
    (
        "only as execd starts or recovers, which no operation does",
        &[
            "cgroup.memory",
            "keeper.socket",
            "keeper.spawn",
            "keeper.start",
            "keeper.thread",
            "ledger.mkdir",
            "ledger.thread",
            "ledger.writer",
            "recover.job",
            "recover.loaded",
            "recover.saved",
            "spare.thread",
            "spool.open",
        ],
    ),
    (
        "only once the keeper that held the job is gone, which no operation does",
        &["verdict.read"],
    ),
    (
        "only as execd stops on request, which no operation asks of it",
        &["stop.saved"],
    ),
    (
        "needs EXECD_RUN_AS, which no plan sets",
        &["keeper.chown", "runas.exec", "runas.spawn"],
    ),
    (
        "a terminal's own: the sweep starts its command under test on pipes",
        &[
            "term.exec",
            "term.frame",
            "term.input.write",
            "term.socket",
            "term.spawn",
            "term.status",
            "term.tty",
        ],
    ),
    (
        "needs an operation the plans lack: stdin on a one-shot, a write under another, a new \
         directory, a failed apply, a keyed start asked again while the first is spawning",
        &[
            "start.replay_wait",
            "exec.stdin.write",
            "files.mkdir",
            "files.rmdir",
            "files.unlink",
            "helper.write",
            "path.waiting",
            "upload.failed",
        ],
    ),
    (
        "needs a retention deadline, minutes past a run",
        &["output.remove", "retention.saved"],
    ),
    (
        "only when a cgroup is still busy, or a reader falls behind: not from a quiet first run",
        &["cgroup.thread", "lane.thread"],
    ),
];

/// Points of work that goes on after a request is answered (a job's tail, its end, the ledger's and the
/// spool's writes, removals). Whether an operation's run is still going when its job's work gets there is
/// the scheduler's, so a combination at one of these may not happen on any try.
const LATE: &[&str] = &[
    // A start's job is stopped only if its client goes at the wrong moment.
    "stop.accepted",
    "stop.signalled",
    "cgroup.kill",
    "cgroup.mkdir",
    "cgroup.rmdir",
    "end.group_empty",
    "end.output_finished",
    "end.output_synced",
    "end.release",
    "end.saved",
    "fsync",
    "keeper.verdict",
    "log.append",
    "log.create",
    "log.header",
    "log.limit",
    "log.unlink",
    "ledger.append",
    "ledger.sync",
    "ledger.synced",
    "output.sync.begin",
    "output.thread",
    "proc.spawn_oneshot",
    "proc.thread",
    "spool.mkdir",
    "spool.remove",
    "sync.thread",
    "tree.unlink",
    "lane.thread",
    "path.waiting",
];

/// Whether the combination named (`op@point:fault`) is at a point of [`LATE`], or turns on when a client
/// goes: who is where by then is the scheduler's too. So is a point of [`UNREACHED`]: a run that came by one
/// (a cgroup still busy) need not come by it again with the fault.
pub fn late(name: &str) -> bool {
    if name.ends_with("+crowd") || name.ends_with(":leave") {
        return true;
    }
    name.split_once('@')
        .and_then(|(_, rest)| rest.split_once(':'))
        .is_some_and(|(point, _)| {
            LATE.contains(&point) || UNREACHED.iter().any(|(_, points)| points.contains(&point))
        })
}

/// The points no operation reached and no list explains.
pub fn never_reached(reach: &Reach) -> Vec<String> {
    let mut never = unswept(&table(), reach).0;
    never.retain(|p| !UNREACHED.iter().any(|(_, ps)| ps.contains(&p.as_str())));
    never
}

/// What a hunt looks for and how long for.
pub struct Hunt {
    /// The execd without the bug: what it breaks too is not evidence.
    pub control: Arc<Config>,
    /// Promises to find; with none, the first of any.
    pub want: BTreeSet<String>,
    pub budget: Duration,
    pub seed: u64,
    /// Replays on each side before a finding is believed.
    pub times: u64,
}

pub struct Found {
    pub promise: String,
    pub signature: String,
    pub name: String,
    /// Plans run when it was found.
    pub plans: u64,
    pub seconds: u64,
    pub hits: u64,
    pub control_hits: u64,
    pub plan: Plan,
}

/// Plans between two looks at what broke.
const BATCH: usize = 64;

/// A signature without what went wrong around it.
pub fn shape(signature: &str) -> &str {
    signature.split(" [").next().unwrap_or(signature)
}

fn promise(signature: &str) -> &str {
    signature.split(' ').next().unwrap_or(signature)
}

/// How many of `times` runs of `plan` broke `wanted`.
pub async fn hits(c: &Campaign, cfg: &Arc<Config>, plan: &Plan, times: u64, wanted: &str) -> u64 {
    hits_each(c, cfg, plan, times, &[wanted])
        .await
        .first()
        .copied()
        .unwrap_or(0)
}

/// [`hits`] for every shape in `wanted`, from one set of runs.
pub async fn hits_each(
    c: &Campaign,
    cfg: &Arc<Config>,
    plan: &Plan,
    times: u64,
    wanted: &[&str],
) -> Vec<u64> {
    let other = Campaign {
        cfg: cfg.clone(),
        jobs: c.jobs,
        out: c.out.clone(),
        runs: c.runs.clone(),
        files: c.files,
        readers: c.readers,
    };
    let (mut i, mut hits) = (0, vec![0; wanted.len()]);
    other
        .each(
            |_| {
                (i < times).then(|| {
                    i += 1;
                    ("again".into(), plan.clone())
                })
            },
            |ran| {
                if let Ok((o, v)) = ran.result {
                    let broke = signatures(&o.history, &v);
                    for (n, w) in hits.iter_mut().zip(wanted) {
                        *n += u64::from(broke.iter().any(|s| shape(s) == *w));
                    }
                }
                false
            },
        )
        .await;
    hits
}

/// First the sweep, in an order drawn from the seed, then random seeds, until what is wanted is found
/// or the budget is spent. A finding is a plan that breaks a promise here and never on the control.
pub async fn hunt(c: &Campaign, h: &Hunt, tally: &mut Tally) -> Vec<Found> {
    let started = Instant::now();
    let reach = reach(c, tally).await;
    let mut sweep = c.sweep_plans(&reach, (0, 1));
    println!("sweep: {} plans", sweep.len());
    let mut rng = Rng::new(h.seed);
    for i in (1..sweep.len()).rev() {
        sweep.swap(i, rng.below(i + 1));
    }
    let mut sweep = sweep.into_iter();
    let points = table();
    let mut seed = h.seed;
    let mut found: Vec<Found> = Vec::new();
    // Per signature, how often it turned out to be the control's too: after a few, it is left.
    let mut theirs: BTreeMap<String, u32> = BTreeMap::new();
    let mut tried = Coverage::default();
    let done = |found: &[Found]| {
        if h.want.is_empty() {
            !found.is_empty()
        } else {
            h.want.iter().all(|w| found.iter().any(|f| f.promise == *w))
        }
    };
    while !done(&found) && started.elapsed() < h.budget {
        let mut batch = Vec::new();
        while batch.len() < BATCH {
            batch.push(sweep.next().unwrap_or_else(|| {
                seed += 1;
                (
                    format!("seed-{seed}"),
                    c.generate(seed, &points, &reach, &tried),
                )
            }));
        }
        let mut batch = batch.into_iter();
        let mut candidates: Vec<(String, String, u64, Plan)> = Vec::new();
        let before = tally.plans;
        let seen = c
            .each(
                |_| batch.next(),
                |ran| {
                    for s in tally.take(c, &ran) {
                        let wanted = (h.want.is_empty() || h.want.contains(promise(&s)))
                            && !found.iter().any(|f| f.promise == promise(&s));
                        if wanted && !candidates.iter().any(|x| x.0 == s) {
                            candidates.push((s, ran.name.clone(), tally.plans, ran.plan.clone()));
                        }
                    }
                    false
                },
            )
            .await;
        tried.merge(&seen);
        if tally.plans == before {
            break;
        }
        for (signature, name, plans, plan) in candidates {
            if found.iter().any(|f| f.promise == promise(&signature))
                || theirs.get(&signature).is_some_and(|n| *n >= 3)
            {
                continue;
            }
            let wanted = shape(&signature);
            let control_hits = hits(c, &h.control, &plan, h.times, wanted).await;
            if control_hits > 0 {
                *theirs.entry(signature).or_default() += 1;
                continue;
            }
            let mine = hits(c, &c.cfg, &plan, h.times, wanted).await;
            // Too rare to tell from a race of execd's own that the control happened not to lose.
            if mine * 4 < h.times {
                *theirs.entry(signature).or_default() += 1;
                continue;
            }
            println!(
                "FOUND {} by {name} after {plans} plans, {} s: replays {mine}/{}, control 0/{}",
                signature,
                started.elapsed().as_secs(),
                h.times,
                h.times
            );
            found.push(Found {
                promise: promise(&signature).to_string(),
                signature,
                name,
                plans,
                seconds: started.elapsed().as_secs(),
                hits: mine,
                control_hits,
                plan,
            });
        }
    }
    found
}

/// How many of `times` runs of `plan` broke something not in `known`.
pub async fn replay(c: &Campaign, plan: &Plan, times: u64) -> (u64, Tally) {
    let mut tally = Tally::default();
    let (mut i, mut hits) = (0, 0);
    c.each(
        |_| {
            (i < times).then(|| {
                i += 1;
                (format!("replay-{i}"), plan.clone())
            })
        },
        |ran| {
            hits += u64::from(!tally.take(c, &ran).is_empty());
            false
        },
    )
    .await;
    (hits, tally)
}

/// Every event a history holds of one kind, for a reader.
pub fn summary(events: &[Event]) -> String {
    events
        .iter()
        .enumerate()
        .map(|(i, e)| format!("{i:4} {}\n", serde_json::to_string(e).unwrap_or_default()))
        .collect()
}
