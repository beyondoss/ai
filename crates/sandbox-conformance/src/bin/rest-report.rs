//! `rest-report`: turn the libtest logs a provider run left (`<out>/<suite>.log`, from `crates/execd/fargate/run.sh`) into
//! `<suite>.json` and `report.md`, with this host's run of the same binaries beside each test. Exit 1 if a suite has no
//! exit marker (an infrastructure error) or a test is red on the provider and green on the host.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use sandbox_conformance::restsuite::{self, SuiteReport};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    provider: String,
    #[arg(long)]
    out: PathBuf,
    #[arg(long)]
    host_log: Option<PathBuf>,
    #[arg(long = "suite", required = true)]
    suites: Vec<String>,
    /// Wall seconds from the first task launch to the last stop.
    #[arg(long, default_value_t = 0.0)]
    wall_s: f64,
    /// The capacity the tasks ran on (`FARGATE_SPOT`).
    #[arg(long, default_value = "")]
    capacity: String,
}

fn main() -> ExitCode {
    let a = Args::parse();
    let host = a
        .host_log
        .map(|p| restsuite::parse_libtest(&std::fs::read_to_string(p).unwrap_or_default()))
        .unwrap_or_default();
    let mut reports = vec![];
    let mut bad = false;
    for s in &a.suites {
        let text = std::fs::read_to_string(a.out.join(format!("{s}.log"))).unwrap_or_default();
        let exit = text
            .lines()
            .find_map(|l| l.strip_prefix("== exit "))
            .and_then(|c| c.trim().parse::<i64>().ok());
        let infra_error = if exit.is_none() {
            bad = true;
            Some(
                text.lines()
                    .find(|l| l.starts_with("== infra error") || l.starts_with("== task "))
                    .unwrap_or("no log")
                    .to_string(),
            )
        } else {
            None
        };
        let mut tests = restsuite::parse_libtest(&text);
        for t in &mut tests {
            if t.suite.is_empty() {
                t.suite = s.clone();
            }
        }
        let hostmap: Vec<_> = host.iter().filter(|h| &h.suite == s).collect();
        for t in &tests {
            if t.status == "FAILED" && hostmap.iter().any(|h| h.name == t.name && h.status == "ok")
            {
                bad = true;
            }
        }
        reports.push(SuiteReport {
            suite: s.clone(),
            sandbox: a.provider.clone(),
            template: a.capacity.clone(),
            pin: String::new(),
            vm_start_s: 0.0,
            synced_files: 0,
            sync_s: 0.0,
            build_s: 0.0,
            rebuild_s: 0.0,
            test_s: a.wall_s,
            total_s: a.wall_s,
            exit: exit.unwrap_or(-1),
            infra_error,
            tests,
        });
    }
    for r in &reports {
        std::fs::write(
            a.out.join(format!("{}.json", r.suite)),
            serde_json::to_vec_pretty(r).unwrap(),
        )
        .unwrap();
    }
    let md = restsuite::markdown_for(&a.provider, &reports, &host);
    std::fs::write(a.out.join("report.md"), &md).unwrap();
    for r in &reports {
        let c = |st: &str| r.tests.iter().filter(|t| t.status == st).count();
        println!(
            "{}: exit {} ok {} FAILED {} skipped {}",
            r.suite,
            r.exit,
            c("ok"),
            c("FAILED"),
            c("skipped")
        );
    }
    if bad {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    }
}
