//! A look for a job's processes that fails (no descriptor, no memory, `/proc` or a cgroup's file
//! unreadable) is never "it has none": nothing is called gone, stopped, signalled or removed on it.
//! Each job here has a process that left its group (`setsid`), which only such a look finds.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use beyond_test_support::ports;
use serde_json::{Value, json};
use support::Execd;
use support::http::{Answer, post};
use support::points::Points;
use support::rest::{Rest, assert_error, assert_error_with};

const SCOPE: &str = "unseen";
const EMFILE: i32 = nix::libc::EMFILE;

/// A process of a job outside its group, known by the pid it wrote. Killed on drop.
struct Stray {
    _dir: tempfile::TempDir,
    pid: PathBuf,
    heard: PathBuf,
}

impl Stray {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(
            dir.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o777),
        )
        .unwrap();
        Self {
            pid: dir.path().join("pid"),
            heard: dir.path().join("heard"),
            _dir: dir,
        }
    }

    /// The shell line that starts it. It writes `heard` at each `SIGHUP`.
    fn line(&self) -> String {
        format!(
            "setsid sh -c 'trap \"echo >> {heard}\" HUP; echo $$ > {pid}.new; mv {pid}.new {pid}; \
             while :; do sleep 0.05; done' >/dev/null 2>&1 </dev/null &",
            heard = self.heard.display(),
            pid = self.pid.display(),
        )
    }

    async fn started(&self) {
        until("the stray started", || self.pid.exists()).await;
    }

    fn alive(&self) -> bool {
        alive(&self.pid)
    }
}

impl Drop for Stray {
    fn drop(&mut self) {
        kill(&self.pid);
    }
}

fn pid_in(file: &Path) -> Option<u32> {
    std::fs::read_to_string(file).ok()?.trim().parse().ok()
}

/// Whether the process `file` names is alive (a zombie is not).
fn alive(file: &Path) -> bool {
    pid_in(file)
        .and_then(|p| std::fs::read_to_string(format!("/proc/{p}/stat")).ok())
        .and_then(|s| {
            let (_, rest) = s.rsplit_once(')')?;
            Some(!rest.trim_start().starts_with('Z'))
        })
        .unwrap_or(false)
}

fn kill(file: &Path) {
    if let Some(pid) = pid_in(file).filter(|_| alive(file)) {
        let _ = std::process::Command::new("sudo")
            .args(["-n", "kill", "-KILL", &pid.to_string()])
            .status();
    }
}

async fn until(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn addr(e: &Execd) -> SocketAddr {
    SocketAddr::V4(e.addr)
}

async fn job(at: SocketAddr, mut op: Value) -> Value {
    op["scope"] = json!(SCOPE);
    let a = post(at, &[], &json!({ "command": "true", "job": op })).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

async fn start(at: SocketAddr, id: &str, script: &str) {
    let body = json!({
        "command": "sh", "args": ["-c", script],
        "job": { "op": "start", "scope": SCOPE, "id": id, "hold": false },
    });
    let a = post(at, &[], &body).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
}

async fn state(at: SocketAddr, id: &str) -> String {
    let list = job(at, json!({ "op": "list" })).await;
    list["jobs"]
        .as_array()
        .and_then(|a| a.iter().find(|j| j["id"] == id))
        .and_then(|j| j["state"].as_str())
        .unwrap_or("absent")
        .to_string()
}

async fn state_is(at: SocketAddr, id: &str, want: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while state(at, id).await != want {
        assert!(Instant::now() < deadline, "{id} never became {want}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn unfenced(points: &Points) -> Execd {
    Execd::start_unfenced(&[], &[points.env()])
}

#[tokio::test]
async fn a_stop_that_never_sees_the_processes_names_the_job_a_survivor() {
    let stray = Stray::new();
    let points = Points::new();
    let e = unfenced(&points);
    start(addr(&e), "j", &format!("{} exec sleep 300", stray.line())).await;
    stray.started().await;

    points.fail("proc.list", EMFILE);
    let stop = job(
        addr(&e),
        json!({ "op": "kill", "ids": ["j"], "grace_ms": 100 }),
    )
    .await;
    assert!(stray.alive(), "the test needs a process the stop missed");
    assert_eq!(
        stop["survivors"],
        json!([{ "id": "j", "pids": [] }]),
        "{stop}"
    );

    let rest = Rest::new(addr(&e), None);
    let a: Answer = rest
        .call("DELETE", "/v1/jobs/j?scope=unseen&grace_ms=100", &[], b"")
        .await;
    let survivors = json!([{ "id": "j", "pids": [] }]);
    assert_error_with(&a, 409, "survivors", &[("survivors", survivors)]);

    points.clear();
    let stop = job(
        addr(&e),
        json!({ "op": "kill", "ids": ["j"], "grace_ms": 100 }),
    )
    .await;
    assert_eq!(stop["survivors"], json!([]), "{stop}");
    until("the stray died", || !stray.alive()).await;
}

#[tokio::test]
async fn a_stop_that_can_look_again_within_its_grace_signals_what_it_missed() {
    let stray = Stray::new();
    let points = Points::new();
    let e = unfenced(&points);
    start(addr(&e), "j", &format!("{} exec sleep 300", stray.line())).await;
    stray.started().await;

    points.fail("proc.list", EMFILE);
    let at = addr(&e);
    let began = Instant::now();
    let stop = tokio::spawn(async move {
        job(
            at,
            json!({ "op": "kill", "ids": ["j"], "grace_ms": 20_000 }),
        )
        .await
    });
    points.reached("proc.list", 1).await;
    points.release("proc.list");
    let stop = stop.await.unwrap();
    assert_eq!(stop["survivors"], json!([]), "{stop}");
    until("the stray died", || !stray.alive()).await;
    assert!(
        began.elapsed() < Duration::from_secs(10),
        "the stray got no SIGTERM and the stop waited out its grace"
    );
}

#[tokio::test]
async fn a_job_whose_processes_cannot_be_seen_is_not_removed() {
    let stray = Stray::new();
    let points = Points::new();
    let e = unfenced(&points);
    start(addr(&e), "j", &format!("{} exit 0", stray.line())).await;
    stray.started().await;
    state_is(addr(&e), "j", "exited").await;

    points.fail("proc.list", EMFILE);
    let removed = job(addr(&e), json!({ "op": "remove", "ids": ["j"] })).await;
    assert_eq!(removed["running"], json!(["j"]), "{removed}");
    assert!(stray.alive());
    points.clear();
}

#[tokio::test]
async fn a_signal_that_misses_processes_is_not_reported_sent() {
    let stray = Stray::new();
    let points = Points::new();
    let e = unfenced(&points);
    let script = format!("{} trap '' HUP; exec sleep 300", stray.line());
    start(addr(&e), "j", &script).await;
    stray.started().await;
    let signal = json!({ "op": "signal", "ids": ["j"], "signal": "SIGHUP" });

    points.fail("proc.list", EMFILE);
    let sent = job(addr(&e), signal.clone()).await;
    assert_eq!(sent["sent"], json!([]), "{sent}");
    let rest = Rest::new(addr(&e), None);
    let a = rest
        .call(
            "POST",
            "/v1/jobs/j/signal?scope=unseen",
            &[],
            br#"{"signal":"SIGHUP"}"#,
        )
        .await;
    assert_error(&a, 503, "overloaded");
    assert!(!stray.heard.exists());

    points.clear();
    let sent = job(addr(&e), signal).await;
    assert_eq!(sent["sent"], json!(["j"]), "{sent}");
    until("the stray heard it", || stray.heard.exists()).await;
}

/// A command ends with its exchange: what left its group is found by looking again, and killed.
#[tokio::test]
async fn a_one_shot_that_cannot_look_looks_again_and_stops_what_left() {
    let stray = Stray::new();
    let points = Points::new();
    // Fenced: an unfenced command has no mark, so only its group is ever its.
    let e = Execd::start_as_root(&[], &[points.env()]);
    points.fail("cgroup.procs", EMFILE);
    let script = format!(
        "{} while [ ! -e {} ]; do sleep 0.01; done",
        stray.line(),
        stray.pid.display()
    );
    let at = addr(&e);
    let run = tokio::spawn(async move {
        post(at, &[], &json!({ "command": "sh", "args": ["-c", script] })).await
    });
    points.reached("cgroup.procs", 1).await;
    points.release("cgroup.procs");
    let a = run.await.unwrap();
    assert_eq!(a.status, 200);
    let answer = a.json();
    let named = answer["background"].as_array().is_some_and(|b| {
        b.iter()
            .any(|p| p["pid"].as_u64() == pid_in(&stray.pid).map(u64::from))
    });
    assert!(named, "{answer}");
    until("the stray died", || !stray.alive()).await;
}

/// Run the test `name` again in a process of its own whose execd has a director: the director in that
/// process, else the child's outcome is asserted here.
fn in_a_process_with_points(name: &str) -> Option<Points> {
    if let Some(socket) = std::env::var_os(execd::__points::ENV) {
        return Some(Points::at(socket.into()));
    }
    let dir = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([name, "--exact", "--nocapture"])
        .env(execd::__points::ENV, dir.path().join("points"))
        .status()
        .unwrap();
    assert!(status.success(), "{name} failed in its own process");
    None
}

/// An embedding host is no subreaper: it reads `/proc` to say a command's group is gone.
#[tokio::test]
async fn a_stream_does_not_end_on_a_group_it_cannot_look_at() {
    let Some(points) =
        in_a_process_with_points("a_stream_does_not_end_on_a_group_it_cannot_look_at")
    else {
        return;
    };
    let root = tempfile::tempdir().unwrap();
    let options = execd::Options::new(root.path());
    let server = execd::serve(ports::tokio_listener().await, options).unwrap();
    points.fail("proc.list", EMFILE);
    let began = Instant::now();
    let a = post(
        server.local_addr(),
        &[],
        &json!({ "command": "sh", "args": ["-c", "sleep 2 >/dev/null 2>&1 &"], "stream": true }),
    )
    .await;
    assert_eq!(a.status, 200);
    assert!(
        began.elapsed() >= Duration::from_millis(1_900),
        "the stream ended after {:?}, while its group lived",
        began.elapsed()
    );
    assert!(points.count("proc.list") > 0);
}

/// The fenced form: the cgroup's list of members cannot be read, and it says it is not empty.
#[tokio::test]
async fn a_fenced_job_whose_members_cannot_be_listed_is_not_removed() {
    let stray = Stray::new();
    let points = Points::new();
    let e = Execd::start_as_root(&[], &[points.env()]);
    start(addr(&e), "j", &format!("{} exit 0", stray.line())).await;
    stray.started().await;
    state_is(addr(&e), "j", "exited").await;

    points.fail("cgroup.procs", EMFILE);
    let removed = job(addr(&e), json!({ "op": "remove", "ids": ["j"] })).await;
    assert_eq!(removed["running"], json!(["j"]), "{removed}");
    assert!(points.count("cgroup.procs") > 0, "the job was not fenced");
    assert!(stray.alive());
    points.clear();
}

async fn saved(ledger: &Path, want: &str) {
    until(&format!("{want} in the ledger"), || {
        std::fs::read_dir(ledger)
            .into_iter()
            .flatten()
            .flatten()
            .any(|f| {
                String::from_utf8_lossy(&std::fs::read(f.path()).unwrap_or_default()).contains(want)
            })
    })
    .await;
}

/// The next execd cannot look at what a saved job left: the job is adopted, not ended.
#[tokio::test]
async fn a_restart_that_cannot_look_adopts_the_job() {
    let stray = Stray::new();
    let state_dir = tempfile::tempdir().unwrap();
    let ledger = state_dir.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    start(addr(&first), "j", &format!("{} exit 3", stray.line())).await;
    stray.started().await;
    state_is(addr(&first), "j", "exited").await;
    saved(&ledger, "\"code\":3").await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();

    let points = Points::new();
    points.fail("proc.list", EMFILE);
    let second = Execd::start(&settings, &[points.env()]);
    assert_eq!(state(addr(&second), "j").await, "exited");
    assert!(stray.alive());
    points.clear();
    job(
        addr(&second),
        json!({ "op": "kill", "ids": ["j"], "grace_ms": 100 }),
    )
    .await;
}

/// A job that ends while it cannot be looked for is ended soon after it can be, not at the next slow look (5 s).
#[tokio::test]
async fn a_look_that_failed_is_soon_made_again() {
    let stray = Stray::new();
    let state_dir = tempfile::tempdir().unwrap();
    let ledger = state_dir.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    start(addr(&first), "j", &format!("{} exit 3", stray.line())).await;
    stray.started().await;
    saved(&ledger, "\"code\":3").await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();

    let points = Points::new();
    points.fail("proc.list", EMFILE);
    let second = Execd::start(&settings, &[points.env()]);
    // Recovery's own look, then the supervisor's.
    points.reached("proc.list", 2).await;
    // Not a child of this execd: nothing tells it of the end.
    kill(&stray.pid);
    // Its last `sleep 0.05` carries the job's mark too, and outlives it.
    tokio::time::sleep(Duration::from_millis(300)).await;
    points.clear();
    tokio::time::timeout(
        Duration::from_secs(2),
        state_is(addr(&second), "j", "ended"),
    )
    .await
    .expect("it waited for the slow look");
}

/// K11: execd dies between a spawn and its save, and the next one sweeps what carries the mark. A look
/// that fails is not a sweep that found nothing: it looks again, and says so if it never can.
#[tokio::test]
async fn a_restarts_sweep_looks_again_until_it_can() {
    for recovers in [true, false] {
        let stray = Stray::new();
        let state_dir = tempfile::tempdir().unwrap();
        let ledger = state_dir.path().join("ledger");
        let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
        let dying = Points::new();
        let pid = stray.pid.clone();
        dying.then_die("start.spawned", move |_| {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !pid.exists() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
        });
        let mut first = Execd::start(&settings, &[dying.env()]);
        let body = json!({
            "command": "sh", "args": ["-c", format!("{} exec sleep 300", stray.line())],
            "job": { "op": "start", "scope": SCOPE, "id": "j", "hold": false },
        });
        assert!(
            support::http::try_post(addr(&first), &[], &body)
                .await
                .is_none()
        );
        support::points::assert_died(first.child.wait().unwrap());
        stray.started().await;

        let points = Points::new();
        points.fail("proc.list", EMFILE);
        let env = [(points.env().0.to_string(), points.env().1.to_string())];
        let next = tokio::task::spawn_blocking({
            let ledger = ledger.clone();
            move || {
                Execd::start(
                    &[("EXECD_STATE_DIR", ledger.to_str().unwrap())],
                    &[(&env[0].0, &env[0].1)],
                )
            }
        });
        if recovers {
            points.reached("proc.list", 3).await;
            points.release("proc.list");
            let _second = next.await.unwrap();
            until("the sweep killed the stray", || !stray.alive()).await;
        } else {
            // It listens before it has recovered: wait for what recovery says.
            let second = next.await.unwrap();
            until("the sweep said it never looked", || {
                second.log().contains("may still run")
            })
            .await;
        }
    }
}
