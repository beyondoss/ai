//! `execd-sim`: the director of execd's simulator. `--help` says the commands.

mod campaign;
mod director;
mod http;
mod job;
mod machine;
mod serve;
mod target;
mod wire;

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use clap::{Args, Parser, Subcommand};
use execd_sim::coverage::Coverage;
use execd_sim::generate::generate;
use execd_sim::history::History;
use execd_sim::oracle::judge;
use execd_sim::plan::Plan;
use execd_sim::shrink::shrink;

use campaign::{Campaign, Hunt, Tally};
use director::Config;

/// A promise was broken.
pub const BROKEN: i32 = 1;
/// Nothing broke, but something was not run or not judged.
pub const GAP: i32 = 3;
/// The director failed: nothing is to be trusted.
pub const DIRECTOR: i32 = 4;
/// Runs of a combination that did not happen before it is counted as not run.
const TRIES: u32 = 4;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Args, Clone)]
struct Where {
    /// The execd under test, a debug build. Default: beside this program.
    #[arg(long)]
    execd: Option<PathBuf>,
    /// Where runs make their directories.
    #[arg(long)]
    work: Option<PathBuf>,
    /// Where failures are written.
    #[arg(long, default_value = "sim-failures")]
    out: PathBuf,
    /// Run execd where it can make no cgroup.
    #[arg(long)]
    unfenced: bool,
    /// Plans at once. Default: four for each CPU.
    #[arg(long)]
    jobs: Option<usize>,
}

#[derive(Subcommand)]
enum Command {
    /// Which operation reaches which point.
    Reach(Where),
    /// Every operation, point and fault, or one shard of them.
    Sweep {
        #[command(flatten)]
        at: Where,
        /// `i/n`, from 0.
        #[arg(long, default_value = "0/1")]
        shard: String,
    },
    /// Random plans from consecutive seeds.
    Run {
        #[command(flatten)]
        at: Where,
        #[arg(long)]
        seed: u64,
        #[arg(long)]
        count: u64,
    },
    /// The sweep, then random seeds, until a bug the control has not is found or the time is spent.
    Hunt {
        #[command(flatten)]
        at: Where,
        /// The execd without the bug.
        #[arg(long)]
        control: PathBuf,
        /// Promises to find (`P1,P2`); with none, the first of any.
        #[arg(long, value_delimiter = ',')]
        want: Vec<String>,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        #[arg(long)]
        seconds: u64,
        /// Replays on each side of a finding.
        #[arg(long, default_value_t = 20)]
        times: u64,
    },
    /// One plan, many times: how often it breaks.
    Replay {
        #[command(flatten)]
        at: Where,
        plan: PathBuf,
        #[arg(long, default_value_t = 20)]
        times: u64,
    },
    /// Judge a history again.
    Judge { history: PathBuf },
    /// A failing plan to a small one.
    Shrink {
        #[command(flatten)]
        at: Where,
        plan: PathBuf,
        /// Tries of each candidate.
        #[arg(long, default_value_t = 5)]
        runs: u32,
    },
    /// The command a plan runs. For the director's own use.
    #[command(hide = true)]
    Job {
        socket: PathBuf,
        #[arg(long)]
        daemon: bool,
        #[arg(long)]
        spawn: bool,
    },
}

fn target_of(bin: PathBuf, unfenced: bool) -> Arc<dyn target::Target> {
    if unfenced {
        Arc::new(target::Unfenced { bin })
    } else {
        Arc::new(target::Plain { bin })
    }
}

fn campaign(at: Where) -> std::io::Result<Campaign> {
    let me = std::env::current_exe()?;
    let execd = at.execd.unwrap_or_else(|| me.with_file_name("execd"));
    let execd = std::fs::canonicalize(&execd)?;
    let work = at
        .work
        .unwrap_or_else(|| std::env::temp_dir().join("execd-sim"));
    std::fs::create_dir_all(&work)?;
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    Ok(Campaign {
        cfg: Arc::new(Config {
            target: target_of(execd, at.unfenced),
            job_bin: me.display().to_string(),
            work: std::fs::canonicalize(work)?,
        }),
        jobs: at.jobs.unwrap_or(4 * cpus),
        out: at.out,
        runs: Arc::new(AtomicU64::new(0)),
    })
}

fn load(path: &PathBuf) -> std::io::Result<Plan> {
    Plan::from_json(&std::fs::read_to_string(path)?).map_err(std::io::Error::other)
}

async fn go(command: Command) -> std::io::Result<i32> {
    let started = Instant::now();
    match command {
        Command::Reach(at) => {
            let c = campaign(at)?;
            let mut tally = Tally::default();
            let reach = campaign::reach(&c, &mut tally).await;
            for (op, points) in &reach {
                println!(
                    "{}: {}",
                    op.name(),
                    points.iter().cloned().collect::<Vec<_>>().join(" ")
                );
            }
            let never = campaign::never_reached(&reach);
            println!(
                "points no operation reaches ({}): {}",
                never.len(),
                never.join(" ")
            );
            tally.report(started.elapsed());
            Ok(match tally.code() {
                0 if !never.is_empty() => GAP,
                code => code,
            })
        }
        Command::Sweep { at, shard } => {
            let shard = shard
                .split_once('/')
                .and_then(|(i, n)| Some((i.parse().ok()?, n.parse().ok()?)))
                .filter(|(i, n): &(usize, usize)| i < n)
                .ok_or_else(|| std::io::Error::other("--shard is i/n with i < n"))?;
            let c = campaign(at)?;
            let mut first = Tally::default();
            let reach = campaign::reach(&c, &mut first).await;
            let plans = campaign::sweep_plans(&reach, shard);
            let total = plans.len();
            println!("sweep shard {}/{}: {total} plans", shard.0, shard.1);
            let mut tally = Tally::default();
            let swept = Instant::now();
            let mut left = plans;
            // A point of work that goes on after the answer is there on one run and not the next: a
            // combination that was not run is tried again.
            for _ in 0..TRIES {
                let mut plans = left.into_iter();
                let mut again = Vec::new();
                c.each(
                    |_| plans.next(),
                    |ran| {
                        let missed = ran.result.is_err()
                            || ran.result.as_ref().is_ok_and(|(o, _)| {
                                !o.notes.unreached.is_empty() || !o.notes.not_applied.is_empty()
                            });
                        if missed {
                            again.push((ran.name.clone(), ran.plan.clone()));
                        }
                        tally.take(&c, &ran);
                        false
                    },
                )
                .await;
                left = again;
            }
            let mut not_run: Vec<String> = left.into_iter().map(|(name, _)| name).collect();
            tally.report(swept.elapsed());
            let never = campaign::never_reached(&reach);
            not_run.sort();
            std::fs::create_dir_all(&c.out)?;
            std::fs::write(c.out.join("not-run.txt"), not_run.join("\n"))?;
            let unlisted: Vec<&String> = not_run.iter().filter(|n| !campaign::late(n)).collect();
            println!(
                "combinations not run: {} of {total} (not-run.txt)",
                not_run.len()
            );
            println!("not run and at no listed point: {unlisted:?}");
            println!(
                "points no operation reaches ({}): {}",
                never.len(),
                never.join(" ")
            );
            // A combination listed as late is not a gap; an unlisted one is.
            tally.unreached.clear();
            Ok(match tally.code().max(first.code()) {
                0 if !never.is_empty() || !unlisted.is_empty() => GAP,
                code => code,
            })
        }
        Command::Run { at, seed, count } => {
            let c = campaign(at)?;
            let mut first = Tally::default();
            let reach = campaign::reach(&c, &mut first).await;
            let points = campaign::table();
            let mut tally = Tally::default();
            let began = Instant::now();
            let mut next = seed;
            let tried: Coverage = c
                .each(
                    |tried| {
                        (next < seed.saturating_add(count)).then(|| {
                            next += 1;
                            let n = next - 1;
                            (format!("seed-{n}"), generate(n, &points, &reach, tried))
                        })
                    },
                    |ran| {
                        tally.take(&c, &ran);
                        false
                    },
                )
                .await;
            tally.report(began.elapsed());
            let all = execd_sim::sweep::combos(&points, &reach);
            let (ran, of) = tried.share(&all);
            println!("pairs run: {ran} of {of}");
            Ok(tally.code().max(first.code()))
        }
        Command::Hunt {
            at,
            control,
            want,
            seed,
            seconds,
            times,
        } => {
            let unfenced = at.unfenced;
            let c = campaign(at)?;
            let control = std::fs::canonicalize(control)?;
            let h = Hunt {
                control: Arc::new(Config {
                    target: target_of(control, unfenced),
                    job_bin: c.cfg.job_bin.clone(),
                    work: c.cfg.work.clone(),
                }),
                want: want.into_iter().collect(),
                budget: Duration::from_secs(seconds),
                seed,
                times,
            };
            let mut tally = Tally::default();
            let found = campaign::hunt(&c, &h, &mut tally).await;
            tally.report(started.elapsed());
            for f in &found {
                let dir = c.out.join(format!("found-{}", f.promise));
                std::fs::create_dir_all(&dir)?;
                std::fs::write(
                    dir.join("plan.json"),
                    f.plan.to_json().map_err(std::io::Error::other)?,
                )?;
                println!(
                    "RESULT {} by={} plans={} s={} replay={}/{times} control={}/{times} :: {}",
                    f.promise, f.name, f.plans, f.seconds, f.hits, f.control_hits, f.signature
                );
                if let Some((_, _, verdict)) = tally.broken.get(&f.signature) {
                    println!("RESULT-SAW {}", verdict.lines().next().unwrap_or_default());
                }
            }
            if found.is_empty() {
                println!(
                    "RESULT none plans={} s={}",
                    tally.plans,
                    started.elapsed().as_secs()
                );
            }
            Ok(if found.is_empty() { 0 } else { BROKEN })
        }
        Command::Replay { at, plan, times } => {
            let c = campaign(at)?;
            let plan = load(&plan)?;
            let (hits, tally) = campaign::replay(&c, &plan, times).await;
            tally.report(started.elapsed());
            println!("broke {hits} of {times} times");
            Ok(tally.code())
        }
        Command::Judge { history } => {
            let history = History::from_json(&std::fs::read_to_string(history)?)
                .map_err(std::io::Error::other)?;
            let verdict = judge(&history);
            print!("{}", campaign::summary(&history.events));
            print!("{}", campaign::text(&verdict));
            Ok(if verdict.passed() { 0 } else { BROKEN })
        }
        Command::Shrink { at, plan, runs } => {
            let c = campaign(at)?;
            let out = c.out.clone();
            let before = load(&plan)?;
            // The shrinker asks one at a time, from a thread of its own.
            let handle = tokio::runtime::Handle::current();
            let small = tokio::task::spawn_blocking(move || {
                let want = handle.block_on(async {
                    let mut tally = Tally::default();
                    let mut left = runs * 4;
                    c.each(
                        |_| {
                            (left > 0).then(|| {
                                left -= 1;
                                ("shrink".into(), before.clone())
                            })
                        },
                        |ran| {
                            tally.take(&c, &ran);
                            false
                        },
                    )
                    .await;
                    tally
                        .broken
                        .into_keys()
                        .collect::<std::collections::BTreeSet<_>>()
                });
                shrink(&before, runs, |candidate| {
                    handle.block_on(async {
                        let ran = Campaign::one(
                            c.cfg.clone(),
                            format!(
                                "{}-s{}",
                                std::process::id(),
                                c.runs.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                            ),
                            "shrink".into(),
                            candidate.clone(),
                        )
                        .await;
                        ran.result.is_ok_and(|(o, v)| {
                            !campaign::signatures(&o.history, &v).is_disjoint(&want)
                        })
                    })
                })
            })
            .await
            .map_err(std::io::Error::other)?;
            std::fs::create_dir_all(&out)?;
            let at = out.join("shrunk.json");
            std::fs::write(&at, small.to_json().map_err(std::io::Error::other)?)?;
            println!("{} steps: {}", small.steps.len(), at.display());
            Ok(0)
        }
        Command::Job { .. } => Ok(0),
    }
}

/// A run holds tens of descriptors, and many run at once.
fn raise_open_files() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let Rlimit { maximum, .. } = getrlimit(Resource::Nofile);
    let _ = setrlimit(
        Resource::Nofile,
        Rlimit {
            current: maximum,
            maximum,
        },
    );
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    // A job is a command execd runs: it has no runtime of its own, and its signals must be blocked before
    // any other thread starts.
    let result = match cli.command {
        Command::Job {
            socket,
            daemon,
            spawn,
        } => job::main(&socket, daemon, spawn),
        command => {
            raise_open_files();
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .and_then(|rt| rt.block_on(go(command)))
        }
    };
    match result {
        Ok(code) => ExitCode::from(u8::try_from(code).unwrap_or(1)),
        Err(e) => {
            eprintln!("execd-sim: {e}");
            ExitCode::from(u8::try_from(DIRECTOR).unwrap_or(1))
        }
    }
}
