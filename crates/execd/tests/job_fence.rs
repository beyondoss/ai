//! A job is fenced by its own cgroup: every process it starts is the job's, whatever it does to its
//! group, its session or its environment (`crate::fence`, `job_kernel::fence`, F1 to F5). These tests
//! run execd as root (the CI's and this host's `sudo -n`) so it can make a cgroup, and fail when it
//! cannot: a test that lacks its environment never skips.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::Execd;
use support::http::post;
use support::points::Points;

const SCOPE: &str = "fence";

/// Live (non-zombie) processes whose command line is exactly `cmd`.
fn running(cmd: &str) -> Vec<u32> {
    let mut out = Vec::new();
    for e in std::fs::read_dir("/proc").unwrap().flatten() {
        let Some(pid) = e.file_name().to_str().and_then(|s| s.parse::<u32>().ok()) else {
            continue;
        };
        let line: Vec<String> = std::fs::read(format!("/proc/{pid}/cmdline"))
            .unwrap_or_default()
            .split(|&b| b == 0)
            .filter(|s| !s.is_empty())
            .map(|s| String::from_utf8_lossy(s).into_owned())
            .collect();
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
        let zombie = stat
            .rsplit_once(')')
            .is_some_and(|(_, rest)| rest.trim_start().starts_with('Z'));
        if line.join(" ") == cmd && !zombie {
            out.push(pid);
        }
    }
    out
}

/// Kills (as root: execd's jobs are) what a failed assertion would leave running.
struct Reap(Vec<&'static str>);

impl Drop for Reap {
    fn drop(&mut self) {
        for cmd in &self.0 {
            for pid in running(cmd) {
                let _ = std::process::Command::new("sudo")
                    .args(["-n", "kill", "-KILL", &pid.to_string()])
                    .status();
            }
        }
    }
}

async fn until(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn root(settings: &[(&str, &str)]) -> Execd {
    Execd::start_as_root(settings, &[])
}

async fn job_at(addr: SocketAddr, op: Value, script: Option<&str>) -> Value {
    let mut op = op;
    op["scope"] = json!(SCOPE);
    let mut body = json!({ "command": "true", "job": op });
    if let Some(s) = script {
        body["command"] = json!("sh");
        body["args"] = json!(["-c", s]);
    }
    let a = post(addr, &[], &body).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

async fn job(e: &Execd, op: Value, script: Option<&str>) -> Value {
    job_at(SocketAddr::V4(e.addr), op, script).await
}

async fn start(e: &Execd, id: &str, script: &str) -> Value {
    job(
        e,
        json!({ "op": "start", "id": id, "hold": false, "label": "x" }),
        Some(script),
    )
    .await
}

async fn row(e: &Execd, id: &str) -> Value {
    let l = job(e, json!({ "op": "list" }), None).await;
    l["jobs"]
        .as_array()
        .and_then(|a| a.iter().find(|j| j["id"] == id).cloned())
        .unwrap_or_else(|| panic!("no job {id}: {l}"))
}

async fn until_ended(e: &Execd, id: &str, within: Duration) -> Duration {
    let t = Instant::now();
    while row(e, id).await["state"] != "ended" {
        assert!(t.elapsed() < within, "job {id} did not end in {within:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    t.elapsed()
}

/// The report's headline: a process that leaves its group (`setsid`) and clears its environment
/// (`env -i`) carries nothing a scan can find, and used to survive a kill that answered
/// `survivors: []`.
#[tokio::test]
async fn a_job_that_leaves_its_group_and_clears_its_environment_is_still_killed() {
    let _reap = Reap(vec!["/bin/sleep 777"]);
    let e = root(&[]);
    let started = start(&e, "a", "setsid env -i /bin/sleep 777 & sleep 778 & wait").await;
    assert_eq!(started["fenced"], json!(true), "{started}");
    until("the escaped sleep", || {
        !running("/bin/sleep 777").is_empty()
    })
    .await;

    let k = job(
        &e,
        // `wait_ended`: a kill answers once the processes are gone, a step before the job's end is recorded.
        json!({ "op": "kill", "ids": ["a"], "grace_ms": 200, "wait_ended": true }),
        None,
    )
    .await;
    assert_eq!(k["survivors"], json!([]), "{k}");
    assert!(
        running("/bin/sleep 777").is_empty(),
        "the kill answered {k} and left /bin/sleep 777 running"
    );
    let r = row(&e, "a").await;
    assert_eq!(r["state"], "ended", "{r}");
    assert_eq!(r["fenced"], json!(true));
}

/// A double fork and a daemon, with the environment cleared: the job is still running while the
/// daemon is, and ends at once (not at a tick) when the daemon dies.
#[tokio::test]
async fn a_daemon_with_a_clean_environment_holds_the_job_open_and_its_death_ends_it() {
    let _reap = Reap(vec!["/bin/sleep 771"]);
    let e = root(&[]);
    start(&e, "d", "( setsid env -i /bin/sleep 771 & ) ; true").await;
    until("the daemon", || !running("/bin/sleep 771").is_empty()).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        row(&e, "d").await["state"],
        "exited",
        "ended with a daemon running"
    );
    for pid in running("/bin/sleep 771") {
        std::process::Command::new("sudo")
            .args(["-n", "kill", "-KILL", &pid.to_string()])
            .status()
            .unwrap();
    }
    // The kernel says the cgroup is empty and execd hears it: well under the 5 s backstop tick.
    let took = until_ended(&e, "d", Duration::from_secs(2)).await;
    println!("the end followed the daemon's death by {took:?}");
}

/// `timeout` and `env -i` together, a wipe, and a descendant's own descendants.
#[tokio::test]
async fn a_wipe_kills_a_clean_environment_child_of_a_child() {
    let _reap = Reap(vec!["/bin/sleep 772"]);
    let e = root(&[]);
    start(
        &e,
        "w",
        "timeout 60 env -i /bin/sh -c '/bin/sleep 772 & wait' & wait",
    )
    .await;
    until("the sleep", || !running("/bin/sleep 772").is_empty()).await;
    let r = job(&e, json!({ "op": "wipe", "grace_ms": 200 }), None).await;
    assert_eq!(r["survivors"], json!([]), "{r}");
    assert!(
        running("/bin/sleep 772").is_empty(),
        "wipe left it running: {r}"
    );
}

/// Where execd cannot make a cgroup (here: cgroupfs mounted read-only in execd's mount namespace)
/// the job is unfenced, says so, and has what a job always had: its group and its mark. What
/// carries the mark is killed; what cleared its environment and left the group is the limit.
#[tokio::test]
async fn on_a_read_only_cgroupfs_a_job_is_unfenced_and_keeps_the_group_and_mark_rule() {
    let _reap = Reap(vec!["/bin/sleep 775", "sleep 776"]);
    let e = Execd::start_unfenced(&[], &[]);
    let started = start(&e, "u", "setsid sleep 776 & sleep 775").await;
    assert_eq!(started["fenced"], json!(false), "{started}");
    assert_eq!(row(&e, "u").await["fenced"], json!(false));
    assert!(
        e.log().contains("jobs are not fenced by a cgroup"),
        "the reason was not logged: {}",
        e.log()
    );
    until("both sleeps", || {
        !running("sleep 776").is_empty() && !running("sleep 775").is_empty()
    })
    .await;
    // Today's behaviour: the marked process that left the group is found and killed.
    let k = job(
        &e,
        json!({ "op": "kill", "ids": ["u"], "grace_ms": 200 }),
        None,
    )
    .await;
    assert_eq!(k["survivors"], json!([]), "{k}");
    assert!(running("sleep 776").is_empty() && running("sleep 775").is_empty());
}

fn sudo(args: &[&str]) {
    let st = std::process::Command::new("sudo")
        .arg("-n")
        .args(args)
        .status()
        .unwrap();
    assert!(st.success(), "sudo {args:?}: {st:?}");
}

/// A restart (a crash, here) keeps the job's cgroup: the new execd adopts it, reports the job fenced,
/// and kills what had cleared its environment (F5, the adopt half). A job cgroup its ledger does not
/// name is killed at the next start (F5, the orphan half).
#[tokio::test]
async fn a_restart_adopts_the_job_cgroup_and_kills_one_nobody_names() {
    let _reap = Reap(vec!["/bin/sleep 779", "/bin/sleep 780"]);
    let state = tempfile::tempdir().unwrap();
    // Not the temp dir itself (root's execd makes `ledger` in it and is the only one to write there).
    std::fs::set_permissions(
        state.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o777),
    )
    .unwrap();
    let ledger = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
    let first = root(&settings);
    start(&first, "r", "setsid env -i /bin/sleep 779 & sleep 300").await;
    start(&first, "gone", "setsid env -i /bin/sleep 780 & sleep 301").await;
    until("both escaped sleeps", || {
        !running("/bin/sleep 779").is_empty() && !running("/bin/sleep 780").is_empty()
    })
    .await;
    // The crash: execd dies, its jobs do not.
    sudo(&["kill", "-KILL", &first.pid().to_string()]);
    drop(first);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !running("/bin/sleep 779").is_empty(),
        "the job died with execd"
    );

    let second = root(&settings);
    let r = row(&second, "r").await;
    assert_eq!(r["fenced"], json!(true), "{r}");
    assert_eq!(r["state"], "running", "{r}");
    let k = job(
        &second,
        json!({ "op": "kill", "ids": ["r"], "grace_ms": 200 }),
        None,
    )
    .await;
    assert_eq!(k["survivors"], json!([]), "{k}");
    assert!(
        running("/bin/sleep 779").is_empty(),
        "the adopted job's escaped child lives: {k}"
    );
    assert!(!running("/bin/sleep 780").is_empty());

    // Another crash, and the ledger loses its rows: the job's cgroup is nobody's.
    sudo(&["kill", "-KILL", &second.pid().to_string()]);
    drop(second);
    tokio::time::sleep(Duration::from_millis(300)).await;
    sudo(&[
        "rm",
        "-f",
        ledger.join("execd-jobs.json").to_str().unwrap(),
        ledger.join("execd-jobs.log").to_str().unwrap(),
    ]);
    assert!(!running("/bin/sleep 780").is_empty());
    let third = root(&settings);
    until("the orphan's death", || {
        running("/bin/sleep 780").is_empty()
    })
    .await;
    assert!(
        third
            .log()
            .contains("job cgroup(s) the ledger did not name"),
        "{}",
        third.log()
    );
}

/// A streamed command's descendants that leave its group (`timeout` makes one of its own; `setsid
/// env -i` leaves the session and clears the mark) end with the exchange: at its deadline, and when
/// its client leaves. Red under `mut_stream_unfenced`.
#[tokio::test]
async fn a_streams_escapees_die_at_its_deadline_and_when_its_client_leaves() {
    let _reap = Reap(vec!["/bin/sleep 781", "/bin/sleep 782"]);
    let e = root(&[]);
    let addr = SocketAddr::V4(e.addr);
    let script = |n: u32| {
        json!({
            "command": "sh",
            "args": ["-c", format!("setsid env -i /bin/sleep {n} & timeout 700 sleep 700 & wait")],
            "stream": true,
        })
    };
    let mut body = script(781);
    body["timeout_ms"] = json!(500);
    let a = post(addr, &[], &body).await;
    assert!(
        String::from_utf8_lossy(&a.body).contains("timed_out"),
        "{}",
        String::from_utf8_lossy(&a.body)
    );
    until("the escapee of a timed out stream to die", || {
        running("/bin/sleep 781").is_empty() && running("sleep 700").is_empty()
    })
    .await;

    let stream = support::stream::Stream::open(addr, &[], &script(782)).await;
    until("the second escapee", || {
        !running("/bin/sleep 782").is_empty()
    })
    .await;
    drop(stream);
    until("the escapee of an abandoned stream to die", || {
        running("/bin/sleep 782").is_empty()
    })
    .await;
}

/// A stream that finishes stops what left its group and names it, as a one-shot does; what stayed
/// in the group still holds the stream open (`shell_exit`) and ends by itself.
#[tokio::test]
async fn a_finished_stream_stops_what_left_its_group_and_waits_for_what_did_not() {
    let _reap = Reap(vec!["/bin/sleep 783"]);
    let e = root(&[]);
    let a = post(
        SocketAddr::V4(e.addr),
        &[],
        &json!({
            "command": "sh",
            "args": ["-c", "setsid env -i /bin/sleep 783 & sleep 0.3 & exit 3"],
            "stream": true,
        }),
    )
    .await;
    let frames = a.frames();
    let text = String::from_utf8_lossy(&a.body);
    assert!(frames.iter().any(|f| f["shell_exit"] == 3), "{text}");
    let last = frames.last().unwrap();
    assert_eq!(last["exit_code"], 3, "{text}");
    assert!(
        last["background"]
            .as_array()
            .is_some_and(|b| b.iter().any(|p| p["argv0"] == "/bin/sleep")),
        "{text}"
    );
    assert!(running("/bin/sleep 783").is_empty(), "{text}");
}

/// An execd that cannot remove its cgroup probe stops and says so; the next one removes it. Red under
/// `mut_probe_left_behind`.
#[tokio::test]
async fn a_probe_an_execd_could_not_remove_goes_at_the_next_start() {
    let parent = PathBuf::from(format!(
        "/sys/fs/cgroup/execd-probe-test-{}",
        std::process::id()
    ));
    sudo(&["mkdir", parent.to_str().unwrap()]);
    // A probe whose execd is gone: no process has this pid.
    let stale = parent.join("execd-probe-4294967295");
    sudo(&["mkdir", stale.to_str().unwrap()]);
    let e = root(&[("EXECD_CGROUP_PARENT", parent.to_str().unwrap())]);
    let left = stale.exists();
    drop(e);
    if left {
        sudo(&["rmdir", stale.to_str().unwrap()]);
    }
    // execd's own shared one stays for the next.
    sudo(&["rmdir", parent.join("execd-shared").to_str().unwrap()]);
    sudo(&["rmdir", parent.to_str().unwrap()]);
    assert!(!left, "the stale probe is still there");
}

/// The directory execd said it could not remove, once it has.
async fn left_behind(e: &Execd) -> PathBuf {
    let said = || {
        let log = e.log();
        let line = log
            .lines()
            .find(|l| l.contains("cannot remove a job's cgroup"))?;
        let dir = line.split(" dir=").nth(1)?.split(": ").next()?;
        Some(PathBuf::from(dir))
    };
    until("execd to say it left a cgroup", || said().is_some()).await;
    said().unwrap()
}

/// A job ends while every `rmdir` is refused, then another ends once they are not: the first job's cgroup
/// goes with it. A restart is not needed.
#[tokio::test]
async fn a_cgroup_a_refused_rmdir_left_goes_when_another_job_ends() {
    let points = Points::new();
    points.fail("cgroup.rmdir", nix::libc::EBUSY);
    let e = Execd::start_as_root(&[], &[points.env()]);
    start(&e, "one", "true").await;
    until_ended(&e, "one", Duration::from_secs(10)).await;
    let left = left_behind(&e).await;
    assert!(left.exists());
    points.clear();
    start(&e, "two", "true").await;
    until("the first job's cgroup to go", || !left.exists()).await;
}

/// What execd no longer keeps track of, the next start finds: the same ledger, so the same owner.
#[tokio::test]
async fn a_cgroup_a_refused_rmdir_left_goes_at_the_next_start() {
    let state = tempfile::tempdir().unwrap();
    std::fs::set_permissions(
        state.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o777),
    )
    .unwrap();
    let ledger = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
    let points = Points::new();
    points.fail("cgroup.rmdir", nix::libc::EBUSY);
    let first = Execd::start_as_root(&settings, &[points.env()]);
    start(&first, "one", "true").await;
    until_ended(&first, "one", Duration::from_secs(10)).await;
    let left = left_behind(&first).await;
    sudo(&["kill", "-KILL", &first.pid().to_string()]);
    drop(first);
    assert!(left.exists());
    let _second = root(&settings);
    until("the next start to remove it", || !left.exists()).await;
}

/// A start cut off before its save leaves a cgroup no ledger names, and the kernel refuses its kill: what runs
/// there is killed all the same.
#[tokio::test]
async fn a_cgroup_nobody_names_is_emptied_though_its_kill_is_refused() {
    let _reap = Reap(vec!["/bin/sleep 781"]);
    let state = tempfile::tempdir().unwrap();
    std::fs::set_permissions(
        state.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o777),
    )
    .unwrap();
    let ledger = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
    let points = Points::new();
    points.hold("start.spawned");
    // A held point takes a serving thread.
    let first = Execd::start_as_root(&settings, &[points.env(), ("EXECD_WORKER_THREADS", "2")]);
    let addr = SocketAddr::V4(first.addr);
    let started = tokio::spawn(async move {
        let body = json!({ "command": "sh", "args": ["-c", "exec /bin/sleep 781"],
            "job": { "op": "start", "scope": SCOPE, "id": "cut", "hold": false } });
        let _ = post(addr, &[], &body).await;
    });
    until("the program runs, its group not saved", || {
        points.held("start.spawned") == 1 && !running("/bin/sleep 781").is_empty()
    })
    .await;
    sudo(&["kill", "-KILL", &first.pid().to_string()]);
    drop(first);
    started.abort();

    points.fail("cgroup.kill", 5);
    let second = Execd::start_as_root(&settings, &[points.env()]);
    until("the program nobody names is killed", || {
        running("/bin/sleep 781").is_empty()
    })
    .await;
    assert!(
        points.count("cgroup.kill") > 0,
        "the kill was never refused"
    );
    drop(second);
}

/// Whether `/livez` and a list are answered, the one worker thread being free. A hang is the failure.
async fn answers(e: &Execd) {
    let both = async {
        let l = job(e, json!({ "op": "list" }), None).await;
        let up = support::http::send(SocketAddr::V4(e.addr), "GET", "/livez", &[], b"").await;
        assert_eq!(up.status, 200, "{l}");
    };
    tokio::time::timeout(Duration::from_secs(30), both)
        .await
        .expect("execd did not answer (a serving thread is held)");
}

/// The kernel holds the making, the kill or the removal of a job's cgroup: none of them is on a thread that serves.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_cgroup_call_holds_no_request() {
    for point in ["cgroup.mkdir", "cgroup.kill", "cgroup.rmdir"] {
        let points = Points::new();
        let e = Execd::start_as_root(&[], &[points.env()]);
        points.hold(point);
        let addr = SocketAddr::V4(e.addr);
        let started = tokio::spawn(async move {
            job_at(
                addr,
                json!({ "op": "start", "id": "j", "hold": false }),
                Some("true"),
            )
            .await
        });
        // Held: execd's own start makes and removes a probe.
        points
            .until("a call of the job's to be held", |p| p.held(point) > 0)
            .await;
        answers(&e).await;
        points.release(point);
        assert_eq!(started.await.unwrap()["fenced"], json!(true), "{point}");
        until_ended(&e, "j", Duration::from_secs(30)).await;
    }
}

/// A start's client leaves while its cgroup is being made: nothing is left of it once it is made. Red where the thread
/// that made it does not look whether anybody still waits.
#[tokio::test(flavor = "multi_thread")]
async fn a_cgroup_made_for_a_client_that_left_is_removed() {
    let parent = PathBuf::from(format!(
        "/sys/fs/cgroup/execd-left-test-{}",
        std::process::id()
    ));
    sudo(&["mkdir", parent.to_str().unwrap()]);
    let points = Points::new();
    let e = Execd::start_as_root(
        &[("EXECD_CGROUP_PARENT", parent.to_str().unwrap())],
        &[points.env()],
    );
    let jobs = || {
        let all = std::fs::read_dir(&parent).unwrap().flatten();
        all.filter(|d| d.file_name().to_string_lossy().starts_with("job-"))
            .count()
    };
    points.hold("cgroup.mkdir");
    let addr = SocketAddr::V4(e.addr);
    let started = tokio::spawn(async move {
        job_at(addr, json!({ "op": "start", "id": "j" }), Some("true")).await
    });
    // Held: execd's own start makes a probe.
    points
        .until("the job's cgroup to be held", |p| {
            p.held("cgroup.mkdir") > 0
        })
        .await;
    started.abort();
    // Seen by execd: it closed its end of the one connection there was.
    let local = format!(":{:04X}", e.addr.port());
    until("execd to see its client go", || {
        let tcp = std::fs::read_to_string("/proc/net/tcp").unwrap();
        !tcp.lines().skip(1).any(|l| {
            let mut f = l.split_whitespace().skip(1);
            let (at, _, state) = (f.next().unwrap(), f.next(), f.next().unwrap());
            // ESTABLISHED or CLOSE_WAIT.
            at.ends_with(&local) && matches!(state, "01" | "08")
        })
    })
    .await;
    points.release("cgroup.mkdir");
    // The cgroup thread is done with it once it has done what was asked later.
    start(&e, "next", "true").await;
    until_ended(&e, "next", Duration::from_secs(10)).await;
    let gone = Instant::now() + Duration::from_secs(5);
    while jobs() > 0 && Instant::now() < gone {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let left = jobs();
    drop(e);
    let _ = std::process::Command::new("sudo")
        .args(["-n", "find", parent.to_str().unwrap()])
        .args(["-depth", "-type", "d", "-delete"])
        .status();
    assert_eq!(left, 0, "cgroups left behind");
}

/// No thread can be made and the cgroup thread is held in a removal: a stop's signal reaches its job's group all the
/// same, and execd answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_reaches_its_group_while_a_removal_hangs_and_no_thread_can_be_made() {
    let points = Points::new();
    let e = Execd::start_as_root(&[], &[points.env()]);
    let victim = start(&e, "victim", "trap '' TERM; while :; do sleep 0.1; done").await;
    let group =
        nix::unistd::Pid::from_raw(i32::try_from(victim["started"].as_i64().unwrap()).unwrap());
    points.hold("cgroup.rmdir");
    start(&e, "done", "true").await;
    points
        .until("a removal to be held", |p| p.held("cgroup.rmdir") > 0)
        .await;
    points.fail("proc.thread", nix::libc::EAGAIN);
    let addr = SocketAddr::V4(e.addr);
    let kill = tokio::spawn(async move {
        job_at(
            addr,
            json!({ "op": "kill", "ids": ["victim"], "grace_ms": 100 }),
            None,
        )
        .await
    });
    // As root's processes, the group answers this test's user `EPERM` while it is there.
    until("the stopped job's group to end", || {
        nix::sys::signal::killpg(group, None) == Err(nix::errno::Errno::ESRCH)
    })
    .await;
    answers(&e).await;
    points.release("cgroup.rmdir");
    kill.await.unwrap();
}

/// A kill held in the kernel does not hold the reaper, which runs on a thread that serves: it takes what the group's
/// signal ended, and execd answers. Red where the reaper's lock is held across `cgroup.kill`.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_cgroup_kill_in_a_signal_does_not_hold_the_reaper() {
    let points = Points::new();
    let e = Execd::start_as_root(&[], &[points.env()]);
    let victim = start(&e, "victim", "exec sleep 300").await;
    let group =
        nix::unistd::Pid::from_raw(i32::try_from(victim["started"].as_i64().unwrap()).unwrap());
    points.hold("cgroup.kill");
    let addr = SocketAddr::V4(e.addr);
    let signalled = tokio::spawn(async move {
        job_at(
            addr,
            json!({ "op": "signal", "ids": ["victim"], "signal": "SIGKILL" }),
            None,
        )
        .await
    });
    points.reached("cgroup.kill", 1).await;
    until("the reaper to collect the job", || {
        nix::sys::signal::killpg(group, None) == Err(nix::errno::Errno::ESRCH)
    })
    .await;
    answers(&e).await;
    points.release("cgroup.kill");
    signalled.await.unwrap();
}
