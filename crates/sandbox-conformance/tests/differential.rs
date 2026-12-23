//! Randomized differential testing across every client.
//!
//! Hegel generates a sequence of operations (writes, guarded writes, reads, stats, listings,
//! searches, mkdirs, raw exec, and changes made behind the client's back). Each sequence is run in
//! lockstep through EVERY driver in `sdk/conformance/drivers.toml`, each in its own fresh root on the
//! same backend, and every answer is checked two ways:
//!
//! 1. against every other driver's answer, byte for byte after `norm::canon`'s listed changes;
//! 2. on a local backend, against the filesystem itself (`oracle`): `std::fs` snapshots and a
//!    brute-force search, never another client.
//!
//! A difference is shrunk by Hegel to a minimal sequence and printed as a scenario file. Defects with a
//! scenario of their own are tolerated by id (`known.rs`, `oracle.rs`).
//!
//! CI runs fixed seeds and case counts. Locally: `DIFFERENTIAL_CASES=N`, `DIFFERENTIAL_SEED=S`,
//! `DIFFERENTIAL_STEPS=N` (ops per sequence), `DIFFERENTIAL_BACKENDS=a,b` and
//! `DIFFERENTIAL_DRIVERS=rust,ts` widen, move or narrow the search. `mise run test:differential`. The tests are `#[ignore]`d so the
//! workspace test shards, which have no drivers built, leave them to CI's differential job, which runs them with
//! `--include-ignored`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, dead_code)]

mod differential {
    pub mod known;
    pub mod norm;
    pub mod ops;
    pub mod oracle;
    pub mod world;
}

use std::sync::atomic::Ordering;
use std::time::Instant;

use differential::{ops, world::World};
use hegel::TestCase;

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.parse().ok())
}

fn settings(default_cases: u64, seed: u64) -> hegel::Settings {
    // `DIFFERENTIAL_SHRINK=0` reports the first failing sequence unshrunk, for a quick look.
    let mut phases = vec![
        hegel::Phase::Explicit,
        hegel::Phase::Reuse,
        hegel::Phase::Generate,
        hegel::Phase::Target,
    ];
    if std::env::var("DIFFERENTIAL_SHRINK").as_deref() != Ok("0") {
        phases.push(hegel::Phase::Shrink);
    }
    hegel::Settings::new()
        .phases(phases)
        .test_cases(env_u64("DIFFERENTIAL_CASES").unwrap_or(default_cases))
        .seed(Some(env_u64("DIFFERENTIAL_SEED").unwrap_or(seed)))
        .database(None)
        .suppress_health_check(hegel::HealthCheck::all())
}

fn drive(backend: &str, default_cases: u64, seed: u64) {
    if let Ok(only) = std::env::var("DIFFERENTIAL_BACKENDS")
        && !only.split(',').any(|b| b == backend)
    {
        return;
    }
    assert!(
        !matches!(backend, "alpine" | "debian-runas") || differential::world::docker_available(),
        "differential {backend} needs docker, and this host has none"
    );
    // A deadline on this backend's own clock, started now. Tests in one process each get their own:
    // the watchdog aborts only if this run is still going when the deadline passes, and it is released
    // (its sender dropped) when `drive` returns or unwinds. Aborting skips every destructor on purpose:
    // the harness's watchdog (`sandbox_conformance::reaper`) sees the process gone and kills what is left.
    let deadline =
        std::time::Duration::from_secs(env_u64("DIFFERENTIAL_DEADLINE_SECS").unwrap_or(1800));
    let (_release_watchdog, released) = std::sync::mpsc::channel::<()>();
    let name = backend.to_string();
    std::thread::spawn(move || {
        if released.recv_timeout(deadline) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
            eprintln!("differential {name}: deadline of {deadline:?} passed, aborting");
            std::process::abort();
        }
    });
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let world = rt
        .block_on(World::start(backend))
        .unwrap_or_else(|e| panic!("differential {backend}: {e}"));
    if let Err(e) = rt.block_on(world.capabilities_agree()) {
        panic!("differential {backend}: {e}");
    }
    let steps = env_u64("DIFFERENTIAL_STEPS").unwrap_or(30) as usize;
    let started = Instant::now();
    hegel::Hegel::new(|tc: TestCase| {
        let seq = ops::sequence(&tc, steps);
        if let Err(f) = rt.block_on(differential::world::run_case(&world, &seq)) {
            panic!("DIVERGENCE\n{}", f.text);
        }
    })
    .settings(settings(default_cases, seed))
    .run();
    eprintln!(
        "differential {backend}: {} drivers ({}), {} ops in {:.1}s, known open bugs tolerated: {:?}",
        world.drivers.len(),
        world
            .drivers
            .iter()
            .map(|d| d.name.as_str())
            .collect::<Vec<_>>()
            .join(","),
        world.ops_run.load(Ordering::Relaxed),
        started.elapsed().as_secs_f64(),
        world.known.lock().unwrap(),
    );
}

#[test]
#[ignore = "needs built drivers and execd; run by `mise run test:differential` (CI's differential job)"]
fn local_plain() {
    drive("local-plain", 80, 0xd1ff_0001);
}

#[test]
#[ignore = "needs built drivers and execd; run by `mise run test:differential` (CI's differential job)"]
fn local_posix_grep() {
    drive("local-grep", 60, 0xd1ff_0003);
}

#[test]
#[ignore = "needs built drivers and execd; run by `mise run test:differential` (CI's differential job)"]
fn local_busybox_rungs() {
    drive("local-busybox-grep", 60, 0xd1ff_0004);
}

#[test]
#[ignore = "needs built drivers and execd; run by `mise run test:differential` (CI's differential job)"]
fn alpine() {
    drive("alpine", 40, 0xd1ff_0005);
}

#[test]
#[ignore = "needs built drivers and execd; run by `mise run test:differential` (CI's differential job)"]
fn debian_runas() {
    drive("debian-runas", 40, 0xd1ff_0006);
}

/// A real E2B VM running the released execd. Runs only when asked for by name
/// (`DIFFERENTIAL_BACKENDS=e2b`) and when `E2B_API_KEY` is set; `DIFFERENTIAL_CASES` sets the count.
#[test]
#[ignore = "opt-in and billed: DIFFERENTIAL_BACKENDS=e2b with E2B_API_KEY (mise run test:clients:e2b)"]
fn e2b() {
    let asked =
        std::env::var("DIFFERENTIAL_BACKENDS").is_ok_and(|v| v.split(',').any(|b| b == "e2b"));
    if !asked || sandbox_conformance::e2b::key().is_none() {
        return;
    }
    drive("e2b", 8, 0xd1ff_0007);
}
