//! What the merge queue runs, and the sweep it shares with the command line.

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use execd_sim::generate::generate;
use execd_sim::history::{Event, History};
use execd_sim::plan::{Act, Plan};
use execd_sim::sweep::Reach;

use crate::campaign::{self, Campaign, Tally};
use crate::director::Config;
use crate::{BROKEN, GAP};

/// Runs of a combination that did not happen before it is counted as not run.
const TRIES: u32 = 4;
/// The seeds every run has: a change to what they give is a change to the generator.
const FIXED: std::ops::Range<u64> = 1..401;
/// Runs on main's execd of a plan that broke a new seed: one failure there says main has it.
const AGAIN: u64 = 20;
/// The least a shard gives new seeds, however long the rest took.
const FRESH: Duration = Duration::from_secs(60);
/// New seeds run between two looks at what broke.
const BATCH: u64 = 64;

pub fn shard(text: &str) -> std::io::Result<(usize, usize)> {
    text.split_once('/')
        .and_then(|(i, n)| Some((i.parse().ok()?, n.parse().ok()?)))
        .filter(|(i, n): &(usize, usize)| i < n)
        .ok_or_else(|| std::io::Error::other("--shard is i/n with i < n"))
}

/// Whether a fault `plan` makes from outside is not in `history`.
fn skipped_fault(plan: &Plan, history: &History) -> bool {
    let asked = plan.steps.iter().filter(|s| matches!(s.act, Act::Fault(_)));
    let came = history
        .events
        .iter()
        .filter(|e| matches!(e, Event::Fault(_)));
    came.count() < asked.count()
}

/// One shard of the sweep, and what of it was not run. It fails on a point no plan reaches, and on a run whose
/// fault from outside never came; a single
/// combination that was not run in [`TRIES`] goes is reported, as its point was reached and whether it is
/// reached again is timing.
pub async fn sweep(c: &Campaign, shard: (usize, usize)) -> std::io::Result<Swept> {
    let mut tally = Tally::default();
    let mut reach = campaign::reach(c, &mut tally).await;
    // A point the first runs missed gets the same number of goes before it counts as never reached.
    for _ in 1..TRIES {
        if campaign::never_reached(&reach).is_empty() {
            break;
        }
        for (op, points) in campaign::reach(c, &mut tally).await {
            reach.entry(op).or_default().extend(points);
        }
    }
    let plans = c.sweep_plans(&reach, shard);
    let total = plans.len();
    println!("sweep shard {}/{}: {total} plans", shard.0, shard.1);
    let swept = Instant::now();
    // A point of work that goes on after the answer is there on one run and not the next: a
    // combination that was not run is tried again, [`TRIES`] times in all. Back into the same pool,
    // not in a round of its own: each round ended on its slowest run, which was most of the sweep's
    // time.
    let queue: RefCell<VecDeque<(String, Plan)>> = RefCell::new(plans.into());
    let runs: RefCell<BTreeMap<String, u32>> = RefCell::new(BTreeMap::new());
    // Each combination that did not happen, with why on its last go.
    let mut left = BTreeMap::new();
    // Runs whose plan asks for a fault from outside that never came: what their names say was not
    // judged. Every run counts, not the last try.
    let mut skipped: BTreeMap<String, PathBuf> = BTreeMap::new();
    c.each(
        |_| {
            let next = queue.borrow_mut().pop_front();
            if let Some((name, _)) = &next {
                *runs.borrow_mut().entry(name.clone()).or_default() += 1;
            }
            next
        },
        |ran| {
            let missed = ran.result.is_err()
                || ran.result.as_ref().is_ok_and(|(o, _)| {
                    !o.notes.unreached.is_empty() || !o.notes.not_applied.is_empty()
                });
            tally.take(c, &ran);
            if ran
                .result
                .as_ref()
                .is_ok_and(|(o, _)| skipped_fault(&ran.plan, &o.history))
            {
                skipped.insert(ran.name.clone(), c.keep(&ran).unwrap_or_default());
            }
            if missed {
                let why = match &ran.result {
                    Err(e) => format!("the run failed: {e:?}"),
                    Ok((o, _)) => format!(
                        "points not reached {:?}, faults not applied {:?}",
                        o.notes.unreached, o.notes.not_applied
                    ),
                };
                if runs.borrow().get(&ran.name).is_some_and(|n| *n < TRIES) {
                    queue.borrow_mut().push_back((ran.name, ran.plan));
                } else {
                    left.insert(ran.name, why);
                }
            }
            false
        },
    )
    .await;
    tally.report(swept.elapsed());
    let never = campaign::never_reached(&reach);
    let not_run: Vec<String> = left.keys().cloned().collect();
    let said: Vec<String> = left.iter().map(|(n, why)| format!("{n}: {why}")).collect();
    std::fs::create_dir_all(&c.out)?;
    std::fs::write(c.out.join("not-run.txt"), said.join("\n"))?;
    let unlisted: Vec<String> = not_run
        .iter()
        .filter(|n| !campaign::late(n))
        .cloned()
        .collect();
    println!(
        "combinations not run: {} of {total} (not-run.txt)",
        not_run.len()
    );
    // Every one, with its reason: a new one is noticed.
    for line in &said {
        println!("  not run: {line}");
    }
    println!("not run and at no listed point: {unlisted:?}");
    println!(
        "points no operation reaches ({}): {}",
        never.len(),
        never.join(" ")
    );
    println!("runs whose second event never happened: {}", skipped.len());
    for (name, dir) in &skipped {
        println!("  skipped: {name} ({})", dir.display());
    }
    tally.unreached.clear();
    let code = match tally.code() {
        0 if !never.is_empty() || !skipped.is_empty() => GAP,
        code => code,
    };
    Ok(Swept {
        code,
        tally,
        reach,
        missed: unlisted,
    })
}

pub struct Swept {
    pub code: i32,
    pub tally: Tally,
    /// What the sweep was planned from.
    pub reach: Reach,
    /// Combinations never run, at points no list explains: reported.
    pub missed: Vec<String>,
}

pub struct Ci {
    pub baseline: Arc<Config>,
    pub corpus: PathBuf,
    pub shard: (usize, usize),
    pub run_id: u64,
    pub budget: Duration,
    pub summary: PathBuf,
}

fn corpus(job: &Ci) -> std::io::Result<Vec<(String, Plan)>> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(&job.corpus)?
        .map(|e| e.map(|e| e.path()))
        .collect::<std::io::Result<_>>()?;
    files.retain(|f| f.extension().is_some_and(|x| x == "json"));
    files.sort();
    if files.is_empty() {
        return Err(std::io::Error::other("the corpus is empty"));
    }
    files
        .into_iter()
        .enumerate()
        .filter(|(i, _)| i % job.shard.1 == job.shard.0)
        .map(|(_, f)| {
            let plan =
                Plan::from_json(&std::fs::read_to_string(&f)?).map_err(std::io::Error::other)?;
            let name = f.file_stem().unwrap_or_default().to_string_lossy();
            Ok((format!("corpus-{name}"), plan))
        })
        .collect()
}

/// The corpus and the sweep block, except on a bound on time. Fixed and new seeds are reported, with
/// their plans, and do not block until they have been clean for a while. Nothing is run twice to make it
/// pass.
pub async fn run(c: &Campaign, job: &Ci) -> std::io::Result<i32> {
    let started = Instant::now();
    let mut said = format!(
        "## execd simulation, shard {}/{}\n\nThe corpus and the sweep block. Fixed seeds, new seeds and time \
         bounds are reported only, their plans in the artifact.\n\n",
        job.shard.0, job.shard.1
    );
    let mut failed = Vec::new();

    let mut kept = Tally::default();
    let mut plans = corpus(job)?.into_iter();
    c.each(
        |_| plans.next(),
        |ran| {
            kept.take(c, &ran);
            false
        },
    )
    .await;
    said.push_str(&format!(
        "- corpus: {} plans, {} failures\n",
        kept.plans,
        kept.broken.len()
    ));
    if kept.blocks() || !kept.director.is_empty() {
        failed.push("corpus");
    }

    let Swept {
        code,
        tally: swept,
        reach,
        missed,
    } = sweep(c, job.shard).await?;
    said.push_str(&format!(
        "- sweep: {} runs, {} failures\n",
        swept.plans,
        swept.broken.len()
    ));
    if !missed.is_empty() {
        said.push_str(&format!("  - reported: not run: {}\n", missed.join(", ")));
    }
    if code != 0 {
        failed.push("sweep");
    }

    let points = campaign::table();
    let mut fixed = Tally::default();
    let mut seeds = FIXED.filter(|s| (*s as usize) % job.shard.1 == job.shard.0);
    c.each(
        |tried| {
            seeds
                .next()
                .map(|n| (format!("seed-{n}"), generate(n, &points, &reach, tried)))
        },
        |ran| {
            fixed.take(c, &ran);
            false
        },
    )
    .await;
    said.push_str(&format!(
        "- fixed seeds: {} plans, {} failures, {} director errors\n",
        fixed.plans,
        fixed.broken.len(),
        fixed.director.len()
    ));
    for (what, (_, dir, _)) in swept.broken.iter().chain(&kept.broken) {
        let word = if campaign::timing(what) {
            "reported"
        } else {
            "blocks"
        };
        said.push_str(&format!("  - {word}: `{what}` ({})\n", dir.display()));
    }
    for (what, (_, dir, _)) in &fixed.broken {
        said.push_str(&format!("  - reported: `{what}` ({})\n", dir.display()));
    }

    // Shards draw from their own seeds, far from the fixed ones.
    let first = job.run_id.wrapping_mul(1_000_000) + job.shard.0 as u64 * 100_000 + 1_000;
    println!("new seeds from {first}");
    let (mut next, mut new_plans, mut old, mut new) = (first, 0, Vec::new(), Vec::new());
    let mut seen = std::collections::BTreeSet::new();
    let until = job.budget.max(started.elapsed() + FRESH);
    while started.elapsed() < until {
        let mut batch = next..next + BATCH;
        next += BATCH;
        let mut fresh = Tally::default();
        let mut broke: Vec<(String, String, Plan)> = Vec::new();
        c.each(
            |tried| {
                batch
                    .next()
                    .map(|n| (format!("seed-{n}"), generate(n, &points, &reach, tried)))
            },
            |ran| {
                for what in fresh.take(c, &ran) {
                    broke.push((what, ran.name.clone(), ran.plan.clone()));
                }
                false
            },
        )
        .await;
        new_plans += fresh.plans;
        if let Some(e) = fresh.director.first() {
            new.push(format!("the director failed: {e}"));
            break;
        }
        // One plan may break several promises: it runs on main's execd once for all of them.
        let mut again: BTreeMap<String, (Plan, Vec<String>)> = BTreeMap::new();
        for (what, name, plan) in broke {
            if seen.insert(what.clone()) {
                again
                    .entry(name)
                    .or_insert_with(|| (plan, Vec::new()))
                    .1
                    .push(what);
            }
        }
        for (name, (plan, whats)) in again {
            let shapes: Vec<&str> = whats.iter().map(|w| campaign::shape(w)).collect();
            let there = campaign::hits_each(c, &job.baseline, &plan, AGAIN, &shapes).await;
            for (what, there) in whats.iter().zip(there) {
                if there > 0 {
                    old.push(format!(
                        "`{what}`, {name}: main's execd too, {there}/{AGAIN}"
                    ));
                } else {
                    new.push(format!("`{what}`, {name}: not on main's execd"));
                }
            }
        }
    }
    said.push_str(&format!("- new seeds from {first}: {new_plans} plans\n"));
    for line in &new {
        said.push_str(&format!("  - reported: {line}\n"));
    }
    for line in &old {
        said.push_str(&format!("  - reported, **already on main**: {line}\n"));
    }
    said.push_str(&format!(
        "\n{} in {:.0} s\n",
        if failed.is_empty() {
            "Passed".to_string()
        } else {
            format!("Failed: {}", failed.join(", "))
        },
        started.elapsed().as_secs_f64()
    ));
    print!("{said}");
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&job.summary)?
        .write_all(said.as_bytes())?;
    Ok(if failed.is_empty() { 0 } else { BROKEN })
}
