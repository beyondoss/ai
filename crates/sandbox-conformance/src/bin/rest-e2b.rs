//! `rest-e2b`: run execd's test suites inside real E2B VMs (billed, opt-in; needs `E2B_API_KEY`).
//!
//! `template` builds the image, `run` runs one suite per VM (at most 4 at once, 25 minutes each, always deleted),
//! `kill` deletes every VM this tool left. See `crates/execd/e2b/README.md`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use sandbox_conformance::restsuite::{self, RunOpts};

#[derive(Parser)]
#[command(about = "Run execd's test suites inside E2B VMs")]
struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Build or rebuild the template from the repo's HEAD.
    Template {
        /// Default `execd-rest-c<cpu>`.
        #[arg(long)]
        name: Option<String>,
        /// vCPUs (2 is the best wall time per dollar for incremental runs: crates/execd/e2b/README.md).
        #[arg(long, default_value_t = 2)]
        cpu: u32,
        /// MiB; default 2048 per vCPU, at most 8192 (the team's limit).
        #[arg(long)]
        memory_mb: Option<u32>,
        #[arg(long, default_value = ".")]
        repo: PathBuf,
    },
    /// Run `cargo test -p beyond-execd --test <suite>` for each suite, one VM each.
    Run {
        #[arg(long, default_value = "execd-rest-c2")]
        template: String,
        #[arg(long, default_value = ".")]
        repo: PathBuf,
        /// A test binary (`rest_exec`). Repeatable.
        #[arg(long = "suite", required = true)]
        suites: Vec<String>,
        /// VMs at once (at most 4).
        #[arg(long, default_value_t = 4)]
        parallel: usize,
        /// This host's `cargo test` output for the same suites, shown beside E2B's result.
        #[arg(long)]
        host_log: Option<PathBuf>,
        #[arg(long, default_value = "target/rest-e2b")]
        out: PathBuf,
        /// Stream the compile lines too.
        #[arg(long)]
        verbose: bool,
        /// Build a second time after the first and report its time (the VM's cold-disk cost).
        #[arg(long)]
        probe_warm: bool,
        /// Arguments after the filter, for libtest (`--skip x`, a name filter).
        #[arg(last = true)]
        test_args: Vec<String>,
    },
    /// Delete every VM this tool left running.
    Kill,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let Some(key) = sandbox_conformance::e2b::key() else {
        eprintln!("E2B_API_KEY is not set");
        return ExitCode::from(2);
    };
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("signal handler");
    // On SIGINT or SIGTERM the work future is dropped, which drops every VM guard (deleting each VM).
    let work = work(args.cmd, key);
    tokio::select! {
        r = work => r,
        _ = tokio::signal::ctrl_c() => { eprintln!("interrupted: deleting the VMs"); ExitCode::from(130) }
        _ = term.recv() => { eprintln!("terminated: deleting the VMs"); ExitCode::from(143) }
    }
}

async fn work(cmd: Cmd, key: String) -> ExitCode {
    match cmd {
        Cmd::Kill => match restsuite::kill_ours(&key, false).await {
            Ok(ids) => {
                println!("deleted {} VM(s) {ids:?}", ids.len());
                ExitCode::SUCCESS
            }
            Err(e) => fail(e),
        },
        Cmd::Template {
            name,
            cpu,
            memory_mb,
            repo,
        } => {
            let name = name.unwrap_or_else(|| format!("execd-rest-c{cpu}"));
            match restsuite::build_template(
                &key,
                &repo,
                &name,
                cpu,
                memory_mb.unwrap_or((cpu * 2048).min(8192)),
            )
            .await
            {
                Ok(r) => {
                    println!("{r:?}");
                    ExitCode::SUCCESS
                }
                Err(e) => fail(e),
            }
        }
        Cmd::Run {
            template,
            repo,
            suites,
            parallel,
            host_log,
            out,
            verbose,
            probe_warm,
            test_args,
        } => {
            // A VM left by a run that is gone is deleted first (never a live sibling's).
            match restsuite::kill_ours(&key, true).await {
                Ok(ids) if !ids.is_empty() => {
                    eprintln!("deleted {} leftover VM(s) {ids:?}", ids.len())
                }
                Ok(_) => {}
                Err(e) => return fail(e),
            }
            let run_id = format!(
                "{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0)
            );
            let repo = std::fs::canonicalize(&repo).unwrap_or(repo);
            let opts = Arc::new(RunOpts {
                repo,
                template,
                run_id,
                test_args,
                verbose,
                probe_warm,
            });
            let reports = match restsuite::run_suites(&key, &suites, parallel, opts).await {
                Ok(r) => r,
                Err(e) => return fail(e),
            };
            let host = host_log
                .map(|p| restsuite::parse_libtest(&std::fs::read_to_string(p).unwrap_or_default()))
                .unwrap_or_default();
            std::fs::create_dir_all(&out).expect("create report dir");
            for r in &reports {
                std::fs::write(
                    out.join(format!("{}.json", r.suite)),
                    serde_json::to_vec_pretty(r).unwrap(),
                )
                .expect("write report");
            }
            let md = restsuite::markdown(&reports, &host);
            std::fs::write(out.join("report.md"), &md).expect("write report");
            println!("{md}");
            let bad = reports.iter().any(|r| {
                r.infra_error.is_some()
                    || r.exit != 0
                    || r.tests.iter().any(|t| t.status == "FAILED")
            });
            if bad {
                ExitCode::from(1)
            } else {
                ExitCode::SUCCESS
            }
        }
    }
}

fn fail(e: String) -> ExitCode {
    eprintln!("error: {e}");
    ExitCode::from(1)
}
