//! The reference check for `sdk/conformance`: every scenario file is replayed through the crate's
//! `ShellFs` + `HttpExecRunner` (the code the spec was derived from) against a loopback `execd`, in
//! several backend profiles. If this passes, the scenarios say what the agent does today; a client in
//! another language that passes the same files does what the agent does.
//!
//! The evaluator is `crates/sandbox-conformance` (the one the `sandbox-matrix` binary also uses); this
//! file supplies the driver in-process and the backend profiles. The driver it feeds is in
//! `sdk_conformance/driver.rs`.
//!
//! A scenario marked `planned` is skipped, visibly, and never counted as a pass.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use base64::Engine as _;
use beyond_test_support::exec_mock::{ExecMock, MockOptions};
use sandbox_conformance::{Backend, Connector, Host, Link, Status, Tally, run_scenario};
use serde_json::{Value, json};

#[path = "sdk_conformance/driver.rs"]
mod driver;
#[path = "sdk_conformance/local_sh.rs"]
mod local_sh;
use driver::{B64, CapsOverride, Config, Driver};

const BEARER: &str = "conformance-secret";

fn scenario_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sdk/conformance/scenarios")
}

/// A backend configuration: what the endpoint is, and which probe results the driver is told to
/// believe instead (`CONFORMANCE_CAPS`), so one machine can walk every rung of the search ladder.
struct Profile {
    name: &'static str,
    options: MockOptions,
    bearer: bool,
    caps: CapsOverride,
    /// The suites this profile runs; empty is all of them.
    suites: &'static [&'static str],
    /// Suites it leaves out.
    without: &'static [&'static str],
    /// Run over a transport written in this test (`local_sh`), not the HTTP client.
    local: bool,
}

fn profiles() -> Vec<Profile> {
    let base = || Profile {
        name: "",
        options: MockOptions::default(),
        bearer: false,
        caps: CapsOverride::default(),
        suites: &[],
        without: MATRIX_ONLY,
        local: false,
    };
    vec![
        Profile {
            name: "execd",
            ..base()
        },
        Profile {
            name: "execd-bearer",
            bearer: true,
            ..base()
        },
        Profile {
            name: "execd-grep",
            caps: CapsOverride {
                search_engine: Some("grep"),
                ..CapsOverride::default()
            },
            ..base()
        },
        Profile {
            name: "execd-busybox-grep",
            caps: CapsOverride {
                search_engine: Some("busybox-grep"),
                find_printf: Some(false),
            },
            ..base()
        },
        // The same layers, over a transport that is only `sh` on this host. It owns no jobs, so the
        // jobs suite is not among them.
        Profile {
            name: "local-sh",
            suites: LAYER_SUITES,
            local: true,
            ..base()
        },
    ]
}

/// The suites this check leaves to the matrix (`sandbox-matrix`, which runs every driver, this one's Rust driver
/// included, against a real `execd`): this test already takes about as long as its CI timeout allows.
const MATRIX_ONLY: &[&str] = &["job-handle"];

/// What the transport-independent layers (files, helpers, bulk) are checked by.
const LAYER_SUITES: &[&str] = &["files", "helpers", "bulk"];

/// The in-process driver, as the evaluator's link.
struct Reference(Driver);

#[async_trait]
impl Link for Reference {
    async fn call(&self, req: &Value) -> Value {
        self.0.handle(req).await
    }
}

struct Reconnect(Config, bool);

#[async_trait]
impl Connector for Reconnect {
    fn upstream(&self) -> Option<(String, Option<String>)> {
        // Over plain commands there is no endpoint to put a proxy in front of.
        (!self.1).then(|| (self.0.url.clone(), self.0.bearer.clone()))
    }

    async fn connect(
        &self,
        bearer: Option<Option<String>>,
        url: Option<String>,
        token_cmd: Option<String>,
    ) -> Box<dyn Link> {
        let mut cfg = self.0.clone();
        if let Some(b) = bearer {
            cfg.bearer = b;
        }
        cfg.token_cmd = token_cmd;
        if let Some(u) = url {
            cfg.url = u;
        }
        Box::new(Reference(if self.1 {
            Driver::over(std::sync::Arc::new(local_sh::LocalSh), &cfg).await
        } else {
            Driver::connect(&cfg).await
        }))
    }
}

/// Every scenario file, in name order.
fn load() -> Vec<(String, Value)> {
    sandbox_conformance::load_scenarios(&scenario_dir()).expect("sdk/conformance/scenarios exists")
}

#[test]
fn scenario_files_are_well_formed() {
    let files = load();
    assert!(!files.is_empty());
    let mut ids = std::collections::BTreeSet::new();
    for (name, f) in &files {
        let suite = f["suite"]
            .as_str()
            .unwrap_or_else(|| panic!("{name}: no suite"));
        assert_eq!(
            format!("{suite}.json"),
            *name,
            "a file is named for its suite"
        );
        for sc in f["scenarios"].as_array().unwrap() {
            let id = sc["id"].as_str().unwrap();
            assert!(
                id.starts_with(&format!("{suite}.")),
                "{id} is not in {suite}"
            );
            assert!(ids.insert(id.to_string()), "duplicate scenario id {id}");
            assert!(sc["description"].is_string(), "{id}: no description");
            let mut step_ids = std::collections::BTreeSet::new();
            for s in sc["steps"].as_array().unwrap() {
                let sid = s["id"]
                    .as_str()
                    .unwrap_or_else(|| panic!("{id}: step without id"));
                assert!(step_ids.insert(sid), "{id}: duplicate step id {sid}");
                assert!(
                    s["op"].is_string() || s.get("edge").is_some() || s.get("host").is_some(),
                    "{id}/{sid}: no op"
                );
            }
            assert!(
                !sc["steps"].as_array().unwrap().is_empty(),
                "{id}: no steps"
            );
        }
    }
}

/// What a `host` step does to the in-process execd: restart it as `SIGHUP` does, kill it with no
/// shutdown (its jobs and keepers outlive it either way), or kill its terminal keepers.
struct MockHost(ExecMock);

#[async_trait]
impl Host for MockHost {
    fn actions(&self) -> &'static [&'static str] {
        &["restart_execd", "crash_execd", "kill_keepers"]
    }

    async fn act(&self, action: &str) -> Result<Value, String> {
        match action {
            // In one process a crash and a restart both end the server and leave the ledger: the
            // difference (no shutdown at all) is the binary-level scenario of the `local-*` matrix.
            "restart_execd" | "crash_execd" => self.0.restart_execd().await.map(|()| json!({})),
            "kill_keepers" => self.0.kill_keepers().await.map(|n| json!({ "killed": n })),
            other => Err(format!("no host action {other:?}")),
        }
    }
}

/// One profile, over its own endpoint, work directory and state: nothing is shared with another
/// profile, so they run side by side. Returns its tally and its failures.
async fn run_profile(profile: Profile, files: Arc<Vec<(String, Value)>>) -> (Tally, Vec<String>) {
    let mut failures: Vec<String> = Vec::new();
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().canonicalize().unwrap();
    let mut options = profile.options.clone();
    if profile.bearer {
        options.require_bearer = Some(BEARER.to_string());
    }
    let mock = if profile.local {
        None
    } else {
        Some(ExecMock::start_with(&work, options).await)
    };
    let cfg = Config {
        url: mock.as_ref().map(|m| m.url.clone()).unwrap_or_default(),
        bearer: profile.bearer.then(|| BEARER.to_string()),
        token_cmd: None,
        caps: profile.caps,
        jobs_root: Some(work.join(".jobs")),
    };
    let mut be = Backend::open(
        profile.name,
        Box::new(Reconnect(cfg, profile.local)),
        profile.bearer,
        &work.to_string_lossy(),
    )
    .await;
    be.work = work.to_string_lossy().into_owned();
    // The in-process endpoint is execd itself: the harness restarts it and kills its keepers.
    if let Some(m) = &mock {
        be.host = Some(std::sync::Arc::new(MockHost(m.clone())));
    }
    let mut tally = Tally::default();
    for (_, file) in files.iter() {
        let suite = file["suite"].as_str().unwrap();
        if !profile.suites.is_empty() && !profile.suites.contains(&suite) {
            continue;
        }
        if profile.without.contains(&suite) {
            continue;
        }
        for sc in file["scenarios"].as_array().unwrap() {
            let checks = run_scenario(sc, &be).await;
            for c in &checks {
                match c.status {
                    Status::Fail => {
                        failures.push(format!("[{}] {}: {}", profile.name, c.id, c.detail))
                    }
                    Status::KnownDefect => {
                        println!("[{}] known defect: {}: {}", profile.name, c.id, c.detail)
                    }
                    Status::Skipped | Status::Unsupported if !c.detail.is_empty() => {
                        println!("[{}] {:?}: {}: {}", profile.name, c.status, c.detail, c.id)
                    }
                    _ => {}
                }
            }
            tally.add(&checks);
        }
    }
    println!(
        "== {}: {} checks passed, {} failed, {} known defects, {} unsupported, {} skipped",
        profile.name,
        tally.passed,
        tally.failed,
        tally.known_defect,
        tally.unsupported,
        tally.skipped,
    );
    (tally, failures)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reference_agent_passes_every_scenario() {
    let files = Arc::new(load());
    let mut grand = Tally::default();
    let mut grand_failures: Vec<String> = Vec::new();
    // The profiles are independent, so the wall time is the slowest one, not their sum.
    let runs: Vec<_> = profiles()
        .into_iter()
        .map(|profile| {
            let local = profile.local;
            let files = files.clone();
            (local, tokio::spawn(run_profile(profile, files)))
        })
        .collect();
    for (local, run) in runs {
        let (tally, failures) = run.await.unwrap();
        grand_failures.extend(failures);
        grand.known_defect += tally.known_defect;
        // A transport that owns no jobs does not offer the job ops: the scenarios that use them are
        // unsupported for it, and for no other profile.
        if !local {
            grand.unsupported += tally.unsupported;
        }
        grand.passed += tally.passed;
        grand.failed += tally.failed;
        grand.skipped += tally.skipped;
    }
    println!(
        "== total: {} checks passed, {} failed, {} known defects, {} unsupported, {} skipped",
        grand.passed, grand.failed, grand.known_defect, grand.unsupported, grand.skipped
    );
    assert!(
        grand_failures.is_empty(),
        "{} check(s) failed:\n{}",
        grand_failures.len(),
        grand_failures.join("\n")
    );
    assert!(grand.passed > 0);
    assert_eq!(grand.unsupported, 0, "the reference driver has every op");
}

/// The wire shape FILES-OVER-EXEC.md states as exact: a write is one command with the content on stdin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_wire_shape_matches_the_spec() {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().canonicalize().unwrap();
    let mock = ExecMock::start(&work).await;
    let cfg = Config {
        url: mock.url.clone(),
        ..Config::default()
    };
    let d = Driver::connect(&cfg).await;
    let n = 100_000usize;
    let before = mock.bodies().len();
    let r = d
        .handle(
            &json!({"id": 1, "op": "write", "path": work.join("f").to_string_lossy(),
            "data_b64": B64.encode(vec![b'x'; n])}),
        )
        .await;
    assert!(r.get("ok").is_some(), "{r}");
    let sent = &mock.bodies()[before..];
    for b in sent {
        assert_eq!(b["command"], "sh");
        assert_eq!(b["args"][0], "-c");
        assert_eq!(b["args"][2], "sh");
    }
    assert_eq!(sent.len(), 1, "one command with the content on stdin");
    assert_eq!(sent[0]["args"].as_array().unwrap().len(), 6);
    assert_eq!(sent[0]["args"][5], n.to_string());
    assert_eq!(sent[0]["stdin"].as_str().unwrap().len(), n.div_ceil(3) * 4);
}
