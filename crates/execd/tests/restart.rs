//! The job table, the process groups and the exit status survive a restart of execd (R1-R3 of
//! `job_kernel::recover`, driven through the real binary): a crashed execd's jobs are in the next
//! one's table, a live group adopted and killable, an ended job's status exactly what it ended with.
//! Each test is red under the mutation of the kernel the comment names (`--features <mut>`).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::http::{post, try_post};
use support::points::Points;
use support::rest::Rest;
use support::{Disk, Execd};

async fn job(addr: SocketAddr, op: Value) -> Value {
    let a = post(addr, &[], &json!({ "command": "true", "job": op })).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

async fn start(addr: SocketAddr, id: &str, script: &str) -> i64 {
    let body = json!({
        "command": "sh", "args": ["-c", script],
        "job": { "op": "start", "scope": "s", "id": id, "hold": false },
    });
    let a = post(addr, &[], &body).await;
    assert_eq!(a.status, 200);
    a.json()["started"].as_i64().unwrap()
}

async fn state_of(addr: SocketAddr, id: &str) -> Option<(String, Value)> {
    let l = job(addr, json!({"op":"list","scope":"s"})).await;
    l["jobs"].as_array().and_then(|a| {
        a.iter()
            .find(|j| j["id"] == id)
            .map(|j| (j["state"].as_str().unwrap().to_string(), j["code"].clone()))
    })
}

async fn until(addr: SocketAddr, id: &str, want: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some((s, code)) = state_of(addr, id).await
            && s == want
        {
            return code;
        }
        assert!(Instant::now() < deadline, "{id} never became {want}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The ledger on disk holds `code` for job `id`. A job is observable (`list`) the moment its state
/// changes and saved a write later, so a test that crashes execd and asserts the status it saw waits
/// for the write: what a crash may lose is only the status nobody could have read from disk yet (the
/// lost code, R3).
async fn saved(dir: &std::path::Path, id: &str, code: i32) {
    let id_at = format!("\"id\":\"{id}\"");
    let want = format!("\"code\":{code}");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut found = false;
        for f in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let bytes = std::fs::read(f.path()).unwrap_or_default();
            let text = String::from_utf8_lossy(&bytes);
            for row in text.split("\"scope\"") {
                found |= row.contains(&id_at) && row.contains(&want);
            }
        }
        if found {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{id}'s code {code} never reached the ledger"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn crash(execd: &mut Execd) {
    execd.child.kill().unwrap();
    execd.child.wait().unwrap();
}

#[tokio::test]
async fn a_killed_execds_jobs_are_in_the_next_ones_table_with_their_status() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    // A kept job running on, one that ended with code 7, and one whose shell exited 3 with a
    // child still running (the group outlives the shell).
    start(a1, "live", "exec sleep 300").await;
    start(a1, "ended", "exit 7").await;
    start(a1, "orphan", "sleep 300 & exit 3").await;
    assert_eq!(until(a1, "ended", "ended").await, json!(7));
    assert_eq!(until(a1, "orphan", "exited").await, json!(3));
    saved(&s, "ended", 7).await;
    saved(&s, "orphan", 3).await;
    crash(&mut first);

    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    // R2: the live groups are adopted, with what was saved of the shell.
    assert_eq!(state_of(a2, "live").await.unwrap().0, "running");
    assert_eq!(
        state_of(a2, "orphan").await.unwrap(),
        ("exited".to_string(), json!(3))
    );
    // R1: the ended job's status is what it ended with.
    assert_eq!(
        state_of(a2, "ended").await.unwrap(),
        ("ended".to_string(), json!(7))
    );
    // The adopted group is ours to signal: it ends when killed, the shell's status is kept (R3),
    // and a shell the next execd never waited for ends with the status its keeper left (R6).
    job(
        a2,
        json!({"op":"kill","scope":"s","ids":["live","orphan"],"grace_ms":200}),
    )
    .await;
    assert_eq!(until(a2, "orphan", "ended").await, json!(3));
    assert_eq!(until(a2, "live", "ended").await, json!(143));
}

#[tokio::test]
async fn a_group_that_ended_while_execd_was_down_ends_with_the_status_saved_or_left() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    let p1 = start(a1, "short", "exec sleep 300").await;
    let p2 = start(a1, "shell-gone", "sleep 300 & exit 5").await;
    assert_eq!(until(a1, "shell-gone", "exited").await, json!(5));
    saved(&s, "shell-gone", 5).await;
    // Find and kill both groups while no execd runs.
    crash(&mut first);
    for pgid in [p1, p2] {
        let status = std::process::Command::new("sh")
            .args(["-c", &format!("kill -s KILL -- -{pgid}")])
            .status()
            .unwrap();
        assert!(status.success(), "could not kill group {pgid}: {status:?}");
    }
    std::thread::sleep(Duration::from_millis(300));
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    // R3, R6: a gone group is ended at once: the shell's saved status, else the one its keeper left.
    // Never running.
    assert_eq!(
        state_of(a2, "shell-gone").await.unwrap(),
        ("ended".to_string(), json!(5))
    );
    assert_eq!(
        state_of(a2, "short").await.unwrap(),
        ("ended".to_string(), json!(137))
    );
}

/// An end is told only with its final offset: a job that ended while no execd ran is not said to be over
/// until the last read of its files is done. Red under `mut_end_told_before_output` (the first read after the
/// restart answers `ended` with no bytes).
#[tokio::test]
async fn an_end_found_by_a_restart_is_told_only_with_all_its_output() {
    let state = tempfile::tempdir().unwrap();
    let ctl = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    let go = ctl.path().join("go");
    let script = format!("{}; echo after; exit 4", wait_for(&go));
    let pgid = start(a1, "j", &script).await;
    crash(&mut first);
    std::fs::write(&go, b"").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::process::Command::new("sh")
        .args(["-c", &format!("kill -s 0 -- -{pgid} 2>/dev/null")])
        .status()
        .unwrap()
        .success()
    {
        assert!(Instant::now() < deadline, "the job never ended");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // The last read is held: what a client sees meanwhile is a job that is not over.
    let points = Points::new();
    points.hold("tail.batch");
    let second = Execd::start(&settings, &[points.env()]);
    let a2 = SocketAddr::V4(second.addr);
    points.reached("tail.batch", 1).await;
    let read = job(a2, json!({"op":"read","scope":"s","id":"j","offset":0})).await;
    assert_ne!(read["state"], json!("ended"), "{read}");
    assert_ne!(state_of(a2, "j").await.unwrap().0, "ended");
    points.release("tail.batch");
    // No execd saw the shell end: its status is the one its keeper left.
    assert_eq!(until(a2, "j", "ended").await, json!(4));
    let read = job(a2, json!({"op":"read","scope":"s","id":"j","offset":0})).await;
    assert_eq!(
        (read["offset"].clone(), read["end"].clone()),
        (json!(0), json!(6))
    );
}

/// An accepted stop is carried out by the next execd: the job got `SIGTERM`, ignores it, and execd dies
/// before the `SIGKILL`. Red under `mut_stop_forgotten_on_restart` (the job runs on).
#[tokio::test]
async fn a_stop_cut_off_by_a_restart_is_carried_out() {
    let state = tempfile::tempdir().unwrap();
    let ctl = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let points = Points::new();
    let mut first = Execd::start(&settings, &[points.env()]);
    let a1 = SocketAddr::V4(first.addr);
    let ready = ctl.path().join("ready");
    let script = format!(
        "trap '' TERM; : > {}; while :; do sleep 1; done",
        ready.display()
    );
    start(a1, "j", &script).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while !ready.exists() {
        assert!(Instant::now() < deadline, "the job never started");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    points.die("stop.signalled");
    let kill =
        json!({ "command": "true", "job": {"op":"kill","scope":"s","ids":["j"],"grace_ms":60000} });
    // The answer never comes: execd dies first.
    assert!(
        try_post(a1, &[], &kill).await.is_none(),
        "the kill was answered"
    );
    support::points::assert_died(first.child.wait().unwrap());

    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    assert_eq!(until(a2, "j", "ended").await, json!(128 + 9));
}

async fn read_all(addr: SocketAddr, id: &str) -> (Vec<u8>, Vec<(u64, u64)>) {
    use base64::Engine as _;
    let v = job(
        addr,
        json!({"op":"read","scope":"s","id":id,"offset":0,"max":1 << 20}),
    )
    .await;
    let data = base64::engine::general_purpose::STANDARD
        .decode(v["data"].as_str().unwrap_or(""))
        .unwrap();
    let ranges = v["stderr_ranges"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|r| (r[0].as_u64().unwrap(), r[1].as_u64().unwrap()))
        .collect();
    (data, ranges)
}

async fn read_until(addr: SocketAddr, id: &str, want: &str) -> (Vec<u8>, Vec<(u64, u64)>) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (data, ranges) = read_all(addr, id).await;
        if String::from_utf8_lossy(&data).contains(want) {
            return (data, ranges);
        }
        assert!(
            Instant::now() < deadline,
            "{id} never wrote {want:?}: {:?}",
            String::from_utf8_lossy(&data)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn output_of(addr: SocketAddr, id: &str, len: usize) -> (Vec<u8>, u64) {
    use base64::Engine as _;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let v = job(
            addr,
            json!({"op":"read","scope":"s","id":id,"offset":0,"max":1 << 20}),
        )
        .await;
        let data = base64::engine::general_purpose::STANDARD
            .decode(v["data"].as_str().unwrap_or(""))
            .unwrap();
        if data.len() >= len {
            return (data, v["offset"].as_u64().unwrap());
        }
        assert!(
            Instant::now() < deadline,
            "{id} never held {len} bytes: {}",
            data.len()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A shell's wait for the test to say go.
fn wait_for(flag: &std::path::Path) -> String {
    format!(
        "while [ ! -e {} ]; do sleep 0.02; done",
        flag.to_str().unwrap()
    )
}

/// A journal append that fails half way leaves a fragment; the appends after it must not go behind it. A crash
/// then recovers the exact bytes. Red under `mut_journal_appends_behind_fragment` (the recovery reads across the
/// fragment and serves wrong bytes at valid offsets).
#[tokio::test]
async fn a_failed_journal_append_then_good_ones_and_a_crash_recover_the_exact_bytes() {
    let state = tempfile::tempdir().unwrap();
    let ctl = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let points = Points::new();
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[points.env()]);
    let a1 = SocketAddr::V4(first.addr);
    let (two, three) = (ctl.path().join("two"), ctl.path().join("three"));
    let script = format!(
        "echo one; {}; echo two; {}; echo three; exec sleep 300",
        wait_for(&two),
        wait_for(&three)
    );
    start(a1, "j", &script).await;
    assert_eq!(output_of(a1, "j", 4).await.0, b"one\n");
    points.short_half("journal.append");
    std::fs::write(&two, b"").unwrap();
    assert_eq!(output_of(a1, "j", 8).await.0, b"one\ntwo\n");
    points.clear();
    std::fs::write(&three, b"").unwrap();
    assert_eq!(output_of(a1, "j", 14).await.0, b"one\ntwo\nthree\n");
    crash(&mut first);

    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    let (data, from) = output_of(a2, "j", 14).await;
    assert_eq!(
        (from, String::from_utf8_lossy(&data).as_ref()),
        (0, "one\ntwo\nthree\n")
    );
    job(
        a2,
        json!({"op":"kill","scope":"s","ids":["j"],"grace_ms":200}),
    )
    .await;
}

/// While the journal cannot be written at all, the bytes read stay in the job's spool files: a crash then
/// recovers them. Red under `mut_journal_punches_while_broken` (they were returned to the filesystem, and the
/// recovery serves later bytes at the first offsets).
#[tokio::test]
async fn output_the_journal_could_not_take_is_still_there_after_a_crash() {
    let state = tempfile::tempdir().unwrap();
    let ctl = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let points = Points::new();
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[points.env()]);
    let a1 = SocketAddr::V4(first.addr);
    let go = ctl.path().join("go");
    let script = format!(
        "{}; awk 'BEGIN{{for(i=0;i<20000;i++) printf \"%09d\\n\", i}}'; exec sleep 300",
        wait_for(&go)
    );
    start(a1, "j", &script).await;
    points.short_half("journal.append");
    points.fail("journal.rewrite", nix::libc::ENOSPC);
    std::fs::write(&go, b"").unwrap();
    let want: String = (0..20_000).map(|i| format!("{i:09}\n")).collect();
    assert!(output_of(a1, "j", want.len()).await.0 == want.as_bytes());
    crash(&mut first);

    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    let (data, from) = output_of(a2, "j", want.len()).await;
    assert_eq!(from, 0);
    assert!(
        data == want.as_bytes(),
        "wrong bytes after the crash: {:?}",
        String::from_utf8_lossy(&data[..40])
    );
    job(
        a2,
        json!({"op":"kill","scope":"s","ids":["j"],"grace_ms":200}),
    )
    .await;
}

/// S1: a job's output is a file it inherits, not a pipe execd reads. Red under `mut_job_output_pipe`
/// (the job's writes after the restart are `SIGPIPE`: it ends, and nothing is read).
#[tokio::test]
async fn a_job_writes_through_a_restart_of_execd_and_the_new_one_reads_it() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let flag = state.path().join("go");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    // Writes before the restart, waits for the flag, writes both streams after it, and stays.
    let script = format!(
        "echo before; while [ ! -e {} ]; do sleep 0.05; done; echo after; echo errafter >&2; exec sleep 300",
        flag.display()
    );
    start(a1, "w", &script).await;
    read_until(a1, "w", "before").await;
    crash(&mut first);

    // While no execd runs, the job writes: into its spool, with no reader.
    std::fs::write(&flag, b"").unwrap();
    std::thread::sleep(Duration::from_millis(400));
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    // The job lives (a write to a dead pipe would have killed its shell with SIGPIPE), and what it
    // wrote while execd was down, on each stream, is read back, labelled.
    assert_eq!(state_of(a2, "w").await.unwrap().0, "running");
    let (data, ranges) = read_until(a2, "w", "errafter").await;
    let text = String::from_utf8_lossy(&data).to_string();
    assert!(text.contains("after\n"), "{text:?}");
    let at = u64::try_from(text.find("errafter").unwrap()).unwrap();
    assert_eq!(ranges, vec![(at, "errafter\n".len() as u64)], "{text:?}");
    // What it writes now, with this execd, arrives the same way.
    assert_eq!(state_of(a2, "w").await.unwrap().0, "running");
    job(
        a2,
        json!({"op":"kill","scope":"s","ids":["w"],"grace_ms":200}),
    )
    .await;
    until(a2, "w", "ended").await;
}

/// S3: a `SIGHUP` to execd is a restart, not a kill (service-init sends it for a restart of execd): with a
/// ledger every job's group runs on and the next execd adopts it. Red under `mut_shutdown_signals_jobs`.
#[tokio::test]
async fn a_sighup_to_execd_leaves_its_jobs_running() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    let pgid = start(a1, "live", "exec sleep 300").await;
    start(a1, "done", "exit 4").await;
    until(a1, "done", "ended").await;
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(i32::try_from(first.child.id()).unwrap()),
        nix::sys::signal::Signal::SIGHUP,
    )
    .unwrap();
    first.child.wait().unwrap();
    // The group is there: signal 0 to it.
    let group = nix::unistd::Pid::from_raw(i32::try_from(pgid).unwrap());
    assert!(
        nix::sys::signal::killpg(group, None).is_ok(),
        "execd's shutdown killed the job's group"
    );

    // S4: its record is kept, so the next execd adopts it, and the ended one as it ended.
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    assert_eq!(state_of(a2, "live").await.unwrap().0, "running");
    assert_eq!(
        state_of(a2, "done").await.unwrap(),
        ("ended".to_string(), json!(4))
    );
    job(
        a2,
        json!({"op":"kill","scope":"s","ids":["live"],"grace_ms":200}),
    )
    .await;
    until(a2, "live", "ended").await;
}

/// S6: a `SIGTERM` to execd is a stop (service-init sends it for a sandbox stop), so with a ledger too
/// every job's group is ended, and the next execd adopts nothing. Red under `mut_term_keeps_jobs`.
#[tokio::test]
async fn a_sigterm_to_execd_ends_every_job_even_with_a_ledger() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    let pgid = start(a1, "live", "exec sleep 300").await;
    term(&mut first, Duration::from_secs(10));
    let group = nix::unistd::Pid::from_raw(i32::try_from(pgid).unwrap());
    let deadline = Instant::now() + Duration::from_secs(5);
    while nix::sys::signal::killpg(group, None).is_ok() {
        assert!(
            Instant::now() < deadline,
            "execd's stop left the job's group running"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    until(a2, "live", "ended").await;
}

/// `SIGTERM` `execd` and wait for it to exit, `SIGKILL` it after `patience` (what a sandbox's supervisor does).
/// How long it took to exit.
fn term(execd: &mut Execd, patience: Duration) -> Duration {
    let t = Instant::now();
    signal_term(execd);
    exited(execd, t, patience)
}

fn signal_term(execd: &Execd) {
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(i32::try_from(execd.child.id()).unwrap()),
        nix::sys::signal::Signal::SIGTERM,
    )
    .unwrap();
}

fn exited(execd: &mut Execd, t: Instant, patience: Duration) -> Duration {
    while execd.child.try_wait().unwrap().is_none() {
        if t.elapsed() >= patience {
            crash(execd);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    t.elapsed()
}

async fn start_named(a: SocketAddr, id: &str, name: &str, script: &str, hold: bool) {
    let body = json!({
        "command": "sh", "args": ["-c", script],
        "job": { "op": "start", "scope": "s", "id": id, "name": name, "hold": hold },
    });
    if hold {
        tokio::spawn(async move { try_post(a, &[], &body).await });
    } else {
        let r = post(a, &[], &body).await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    }
}

/// The scope's rows once every one says `ended`. A row a restart finds over says `exited` until execd has read
/// the last of its output, so that an end is never told before the output it ends (D1); it never says `running`.
async fn all_ended(a: SocketAddr) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let listed = job(a, json!({"op":"list","scope":"s"})).await;
        let rows = listed["jobs"].as_array().unwrap();
        assert!(rows.iter().all(|j| j["state"] != "running"), "{listed}");
        if rows.iter().all(|j| j["state"] == "ended") {
            return rows.clone();
        }
        assert!(Instant::now() < deadline, "not all ended: {listed}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The newest entries of the scope's named jobs.
async fn logs(a: SocketAddr) -> Vec<Value> {
    let r = Rest::new(a, None)
        .call("GET", "/v1/logs?scope=s&tail=10000", &[], b"")
        .await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    r.json()["entries"].as_array().unwrap().clone()
}

/// The lines of job `name`, in the order given.
fn lines<'a>(entries: &'a [Value], name: &str) -> Vec<&'a str> {
    entries
        .iter()
        .filter(|e| e["type"] == "line" && e["job"] == name)
        .map(|e| e["line"].as_str().unwrap())
        .collect()
}

fn exit_of<'a>(entries: &'a [Value], name: &str) -> &'a Value {
    entries
        .iter()
        .find(|e| e["type"] == "exited" && e["job"] == name)
        .unwrap_or_else(|| panic!("no end of {name}"))
}

/// S6: what a stop ends is still read after it: every line and each job's end, the ledger's jobs listed
/// ended (a held one, J6, too), and a name's next run numbered after them. Red on an execd that empties its
/// ledger at a stop.
#[tokio::test]
async fn a_stops_jobs_and_their_output_are_read_after_it() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    start_named(a1, "a", "done", "echo 1; echo 2; echo 3; exit 4", false).await;
    until(a1, "a", "ended").await;
    start_named(
        a1,
        "b",
        "web",
        "echo 1; echo 2; echo 3; exec sleep 300",
        false,
    )
    .await;
    start_named(
        a1,
        "c",
        "held",
        "echo 1; echo 2; echo 3; exec sleep 300",
        true,
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while [
        lines(&logs(a1).await, "web"),
        lines(&logs(a1).await, "held"),
    ]
    .iter()
    .any(|l| l.len() < 3)
    {
        assert!(Instant::now() < deadline, "the jobs printed nothing");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    term(&mut first, Duration::from_secs(5));
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    let entries = logs(a2).await;
    for name in ["done", "web", "held"] {
        assert_eq!(lines(&entries, name), ["1", "2", "3"], "{entries:?}");
    }
    assert!(!entries.iter().any(|e| e["type"] == "gap"), "{entries:?}");
    assert_eq!(exit_of(&entries, "done")["code"], 4);
    assert_eq!(exit_of(&entries, "web")["signal"], 15);
    all_ended(a2).await;
    assert_eq!(state_of(a2, "a").await.unwrap(), ("ended".into(), json!(4)));
    assert_eq!(
        state_of(a2, "b").await.unwrap(),
        ("ended".into(), json!(143))
    );
    assert_eq!(state_of(a2, "c").await.unwrap().0, "ended");
    start_named(a2, "d", "web", "true", false).await;
    until(a2, "d", "ended").await;
    let listed = job(a2, json!({"op":"list","scope":"s"})).await;
    let run = |id: &str| {
        listed["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|j| j["id"] == id)
            .unwrap()["run"]
            .clone()
    };
    assert_eq!((run("b"), run("d")), (json!(1), json!(2)));
}

/// S6, the output still unread when the next execd answers: a stopped job's row says `exited` with the status
/// its shell left, or with the lost one where none was left, never `running`; it says `ended` once the output is
/// read, and every line is there.
#[tokio::test]
async fn a_stopped_job_is_not_running_while_its_output_is_read() {
    for status_left in [true, false] {
        let state = tempfile::tempdir().unwrap();
        let jobs = tempfile::tempdir().unwrap();
        let s = state.path().join("ledger");
        let settings = [
            ("EXECD_STATE_DIR", s.to_str().unwrap()),
            ("EXECD_JOBS_DIR", jobs.path().to_str().unwrap()),
            // A held point holds its thread.
            ("EXECD_WORKER_THREADS", "8"),
        ];
        let points = Points::new();
        let mut first = Execd::start(&settings, &[points.env()]);
        let a1 = SocketAddr::V4(first.addr);
        // Nothing is taken from the jobs' files, by this execd or the next, until the point is let go.
        points.hold("tail.batch");
        for i in 0..2 {
            let script = "echo 1; echo 2; exec sleep 300";
            start_named(a1, &format!("j{i}"), &format!("n{i}"), script, false).await;
        }
        points
            .until("both tails to be held", |p| p.held("tail.batch") == 2)
            .await;
        term(&mut first, Duration::from_secs(10));
        if !status_left {
            let mut gone = 0;
            for spools in std::fs::read_dir(jobs.path()).unwrap() {
                for spool in std::fs::read_dir(spools.unwrap().path()).unwrap() {
                    gone += u32::from(
                        std::fs::remove_file(spool.unwrap().path().join("status")).is_ok(),
                    );
                }
            }
            assert_eq!(gone, 2, "the statuses the jobs left");
        }
        let second = Execd::start(&settings, &[points.env()]);
        let a2 = SocketAddr::V4(second.addr);
        let code = if status_left { 143 } else { -1 };
        for i in 0..2 {
            let row = state_of(a2, &format!("j{i}")).await.unwrap();
            assert_eq!(
                row,
                ("exited".into(), json!(code)),
                "status left: {status_left}"
            );
        }
        points.release("tail.batch");
        for row in all_ended(a2).await {
            assert_eq!(row["code"], code, "{row}");
        }
        let entries = logs(a2).await;
        for name in ["n0", "n1"] {
            assert_eq!(lines(&entries, name), ["1", "2"], "{entries:?}");
        }
    }
}

/// S6 on a disk too slow for it: 64 jobs writing, every `fsync` slow. The stop is done inside the 5 s a
/// sandbox's supervisor gives, and whatever it saved, the next execd lists every job ended (its status, or
/// lost), none running, with its lines from the first one.
#[tokio::test]
async fn a_stop_on_a_slow_disk_ends_in_time_and_loses_no_job() {
    const N: usize = 64;
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let points = Points::new();
    let mut first = Execd::start(&settings, &[points.env()]);
    let a1 = SocketAddr::V4(first.addr);
    for i in 0..N {
        let script = "i=0; while :; do i=$((i+1)); echo $i; sleep 0.1; done";
        start_named(a1, &format!("j{i}"), &format!("n{i}"), script, false).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    points.slow("fsync", Duration::from_secs(20));
    let took = term(&mut first, Duration::from_secs(5));
    eprintln!("stop_of_{N}_jobs_on_a_slow_disk_ms={}", took.as_millis());
    assert!(took < Duration::from_secs(5), "SIGKILLed: {took:?}");
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    let rows = all_ended(a2).await;
    assert_eq!(rows.len(), N, "{rows:?}");
    let entries = logs(a2).await;
    for i in 0..N {
        let got = lines(&entries, &format!("n{i}"));
        let want: Vec<String> = (1..=got.len()).map(|n| n.to_string()).collect();
        assert!(!got.is_empty() && got == want, "n{i}: {got:?}");
    }
}

/// S6, `SIGKILL` in the middle of the stop: the jobs are killed and execd is waiting for a disk that does not
/// answer. The next start reads the ledger and lists every job, ended.
#[tokio::test]
async fn a_stop_cut_off_by_a_kill_leaves_no_job_running() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let points = Points::new();
    let mut first = Execd::start(&settings, &[points.env()]);
    let a1 = SocketAddr::V4(first.addr);
    for i in 0..8 {
        let name = format!("n{i}");
        start_named(a1, &format!("j{i}"), &name, "echo 1; exec sleep 300", false).await;
    }
    points.slow("fsync", Duration::from_secs(20));
    // After the kills (the jobs die at their SIGTERM), before the stop's deadline.
    term(&mut first, Duration::from_secs(1));
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    let rows = all_ended(a2).await;
    assert_eq!(rows.len(), 8, "{rows:?}");
}

/// S6, a start held past its admission while execd is told to stop: its row is one the stop sees, so whatever
/// becomes of it, no job runs after and the next execd adopts none.
#[tokio::test]
async fn a_start_under_way_at_a_stop_leaves_nothing_running() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [
        ("EXECD_STATE_DIR", s.to_str().unwrap()),
        ("EXECD_WORKER_THREADS", "4"),
    ];
    let points = Points::new();
    let mut first = Execd::start(&settings, &[points.env()]);
    let a1 = SocketAddr::V4(first.addr);
    points.hold("start.reserved");
    let body = json!({
        "command": "sh", "args": ["-c", "sleep 61.5"],
        "job": { "op": "start", "scope": "s", "id": "late", "hold": false },
    });
    tokio::spawn(async move { try_post(a1, &[], &body).await });
    points.reached("start.reserved", 1).await;
    let t = Instant::now();
    signal_term(&first);
    tokio::time::sleep(Duration::from_millis(200)).await;
    points.release("start.reserved");
    assert!(exited(&mut first, t, Duration::from_secs(5)) < Duration::from_secs(5));
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    assert!(state_of(a2, "late").await.is_none_or(|j| j.0 == "ended"));
    let left = std::process::Command::new("pgrep")
        .args(["-f", "^sleep 61[.]5$"])
        .status()
        .unwrap();
    assert!(!left.success(), "the start's process runs on");
}

/// S6, a job's cgroup that will not be removed and a `rmdir` that is slow to say so: the stop still ends by its
/// deadline, the job recorded. Needs root for the cgroup (as `tests/job_fence.rs`). Red on a stop that waits for
/// the removal without a bound.
#[tokio::test]
async fn a_stop_does_not_wait_for_a_cgroup_that_stays() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [
        ("EXECD_STATE_DIR", s.to_str().unwrap()),
        ("EXECD_WORKER_THREADS", "4"),
    ];
    let points = Points::new();
    let mut first = Execd::start_as_root(&settings, &[points.env()]);
    let a1 = SocketAddr::V4(first.addr);
    // A child cgroup of the job's own: its `rmdir` is refused for as long as the child is there.
    let script =
        "d=/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup); mkdir $d/x && echo $d; exec sleep 300";
    start_named(a1, "j", "n", script, false).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    let dir = loop {
        if let Some(d) = lines(&logs(a1).await, "n").first() {
            break d.to_string();
        }
        assert!(Instant::now() < deadline, "no cgroup: the job is unfenced");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    points.slow("cgroup.rmdir", Duration::from_secs(1));
    let took = term(&mut first, Duration::from_secs(8));
    let _ = std::process::Command::new("sudo")
        .args(["-n", "rmdir", &format!("{dir}/x"), &dir])
        .status();
    assert!(took < Duration::from_secs(5), "SIGKILLed: {took:?}");
    // As root too: the ledger is root's.
    let second = Execd::start_as_root(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    assert_eq!(
        state_of(a2, "j").await.unwrap(),
        ("ended".into(), json!(143))
    );
}

/// X1, X2: a client that resumes through `read` at its offset sees no gap across a crash of execd:
/// what the new execd answers from offset 0 begins with exactly what the old one answered, bytes and
/// stderr labels, and goes on. The job writes both streams in step, past a chunk, so the ring's
/// files and the journal's unfinished chunk are both rebuilt. Red under `mut_resume_cursor_lags`
/// (journalled bytes are read from the spool again: repeated) and `mut_resume_end_drops_journal`
/// (the ring ends before them: a gap).
#[tokio::test]
async fn a_client_resumes_at_its_offset_across_a_crash_with_no_gap() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    let script = "i=0; while :; do printf 'o%0900d\\n' $i; printf 'e%0900d\\n' $i >&2; i=$((i+1)); sleep 0.005; done";
    start(a1, "w", script).await;
    // Past a chunk (64 KiB), with a tail of the next one unfinished.
    let before = loop {
        let (d, r) = read_all(a1, "w").await;
        if d.len() > 150_000 {
            break (d, r);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    crash(&mut first);
    // Written while no execd runs.
    std::thread::sleep(Duration::from_millis(300));
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    // The new execd's tail reads what was written meanwhile a moment after it is up.
    let (after, ranges) = loop {
        let (d, r) = read_all(a2, "w").await;
        if d.len() > before.0.len() {
            break (d, r);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(
        after.len() > before.0.len() && after.starts_with(&before.0),
        "the new execd's answer does not begin with the old one's ({} then {} bytes)",
        before.0.len(),
        after.len()
    );
    let n = before.0.len() as u64;
    let clip = |rs: &[(u64, u64)]| -> Vec<(u64, u64)> {
        rs.iter()
            .filter(|r| r.0 < n)
            .map(|r| (r.0, r.1.min(n - r.0)))
            .collect()
    };
    assert_eq!(clip(&ranges), clip(&before.1), "stderr labels moved");
    job(
        a2,
        json!({"op":"kill","scope":"s","ids":["w"],"grace_ms":200}),
    )
    .await;
    until(a2, "w", "ended").await;
}

/// S7: with a ledger, a job's spool (its files, journal and ring chunks) is under the jobs
/// directory, never the state directory, which in a sandbox is a tmpfs: 8 MiB per job there is RAM.
/// A `SIGHUP` restart still answers `read` at the old offsets, because the ledger names the spool by
/// its path. The state and jobs directories are different directories. Red under
/// `mut_spool_under_state`.
#[tokio::test]
async fn a_ledgers_spools_are_in_the_jobs_directory_and_survive_a_restart() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let jobs = root.path().join("jobs");
    std::fs::create_dir(&jobs).unwrap();
    let settings = [
        ("EXECD_STATE_DIR", state.to_str().unwrap()),
        ("EXECD_JOBS_DIR", jobs.to_str().unwrap()),
    ];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    // Past one chunk (64 KiB), then quiet, so the output is the same before and after.
    let script = "i=0; while [ $i -lt 200 ]; do printf 'o%0900d\\n' $i; i=$((i+1)); done; echo done; exec sleep 300";
    start(a1, "w", script).await;
    let (before, _) = read_until(a1, "w", "done").await;
    assert!(before.len() > 150_000, "{}", before.len());
    let names = |d: &std::path::Path| -> Vec<String> {
        std::fs::read_dir(d)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect()
    };
    let in_state = names(&state);
    assert!(!in_state.iter().any(|n| n == "spool"), "{in_state:?}");
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(i32::try_from(first.child.id()).unwrap()),
        nix::sys::signal::Signal::SIGHUP,
    )
    .unwrap();
    first.child.wait().unwrap();

    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    let (after, _) = read_all(a2, "w").await;
    assert_eq!(after, before, "the offsets moved across the restart");
    let in_state = names(&state);
    assert!(!in_state.iter().any(|n| n == "spool"), "{in_state:?}");
    // The spool is where the jobs directory is: no file the ledger does not own is beside it.
    let mut files = 0;
    let mut stack = vec![jobs.clone()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap().flatten() {
            if e.file_type().unwrap().is_dir() {
                stack.push(e.path());
            } else {
                // Every file is in the stable directory, not a per-server one (which goes with its execd).
                let rel = e.path().strip_prefix(&jobs).unwrap().to_path_buf();
                let top = rel
                    .components()
                    .next()
                    .unwrap()
                    .as_os_str()
                    .to_string_lossy()
                    .into_owned();
                assert!(top.starts_with("execd-spool-"), "{rel:?}");
                files += 1;
            }
        }
    }
    assert!(files > 0, "no spool file under the jobs directory");
    job(
        a2,
        json!({"op":"kill","scope":"s","ids":["w"],"grace_ms":200}),
    )
    .await;
    until(a2, "w", "ended").await;
}

/// A forked disk: the jobs directory comes back holding spools no ledger names (the ledger is not
/// there, or is another's). The next execd removes them at start, before it serves, and keeps
/// the stable directory itself. Red if the stale cleanup stops looking in the stable directory.
#[tokio::test]
async fn a_forked_disks_stale_spools_are_removed_before_serving() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let jobs = root.path().join("jobs");
    std::fs::create_dir(&jobs).unwrap();
    let settings = [
        ("EXECD_STATE_DIR", state.to_str().unwrap()),
        ("EXECD_JOBS_DIR", jobs.to_str().unwrap()),
    ];
    let mut first = Execd::start(&settings, &[]);
    let stable: Vec<_> = std::fs::read_dir(&jobs)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("execd-spool-")
        })
        .collect();
    assert_eq!(stable.len(), 1, "{stable:?}");
    let stable = stable[0].clone();
    crash(&mut first);
    // Spools of jobs that no ledger names.
    let stale = stable.join("deadbeef");
    std::fs::create_dir_all(stale.join("ring")).unwrap();
    std::fs::write(stale.join("out"), vec![b'x'; 100_000]).unwrap();
    let second = Execd::start(&settings, &[]);
    // `Execd::start` returns when the port is bound, which is before the start's recovery runs
    // (the port is bound first; connections wait in its backlog until the accept loop starts, after
    // the stale spools are removed). Serving is the first answer, so ask one.
    job(
        SocketAddr::V4(second.addr),
        json!({"op":"list","scope":"s"}),
    )
    .await;
    assert!(
        !stale.exists(),
        "a spool no ledger names survived the start"
    );
    assert!(stable.is_dir());
    drop(second);
}

/// A process that plants a link at the stable directory's name gets a refusal, not a deletion:
/// execd does not start, and what the link names is untouched.
#[tokio::test]
async fn a_planted_link_at_the_stable_directory_is_refused() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let jobs = root.path().join("jobs");
    let victim = root.path().join("victim");
    std::fs::create_dir_all(victim.join("keep")).unwrap();
    std::fs::create_dir(&jobs).unwrap();
    let settings = [
        ("EXECD_STATE_DIR", state.to_str().unwrap()),
        ("EXECD_JOBS_DIR", jobs.to_str().unwrap()),
    ];
    // Learn the name from a first start, then replace the directory with a link.
    let mut first = Execd::start(&settings, &[]);
    let stable = std::fs::read_dir(&jobs)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("execd-spool-")
        })
        .unwrap();
    crash(&mut first);
    std::fs::remove_dir_all(&stable).unwrap();
    std::os::unix::fs::symlink(&victim, &stable).unwrap();
    let (status, log) = Execd::run_to_exit(&settings, &[], false);
    assert!(!status.success(), "execd served with a planted link: {log}");
    assert!(log.contains("refusing to start"), "{log}");
    assert!(
        victim.join("keep").is_dir(),
        "the link's target was touched"
    );
}

/// The stable directory is checked once, at start, and then held open: a link swapped in at its
/// name afterwards is not followed by a job's spool (a lower-privileged process could otherwise aim
/// execd's writes anywhere). The spool is made in the directory execd opened, and what the link names
/// is untouched.
#[tokio::test]
async fn a_link_swapped_in_after_start_is_not_followed() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let jobs = root.path().join("jobs");
    let victim = root.path().join("victim");
    std::fs::create_dir(&jobs).unwrap();
    std::fs::create_dir(&victim).unwrap();
    let settings = [
        ("EXECD_STATE_DIR", state.to_str().unwrap()),
        ("EXECD_JOBS_DIR", jobs.to_str().unwrap()),
    ];
    let first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    let stable = std::fs::read_dir(&jobs)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("execd-spool-")
        })
        .unwrap();
    // After startup: the directory moves aside and a link to the victim takes its name.
    let moved = root.path().join("moved");
    std::fs::rename(&stable, &moved).unwrap();
    std::os::unix::fs::symlink(&victim, &stable).unwrap();
    start(a1, "w", "echo hi; exec sleep 300").await;
    read_until(a1, "w", "hi").await;
    let left: Vec<_> = std::fs::read_dir(&victim).unwrap().flatten().collect();
    assert!(
        left.is_empty(),
        "a spool was made through the link: {left:?}"
    );
    assert!(
        std::fs::read_dir(&moved).unwrap().count() > 0,
        "the spool is not in the directory execd opened"
    );
    job(
        a1,
        json!({"op":"kill","scope":"s","ids":["w"],"grace_ms":200}),
    )
    .await;
    until(a1, "w", "ended").await;
}

/// R3b: a job saved running by another boot of the machine is ended `-1` at the next start, whatever the OS says of
/// its group number (after a boot the number may be an unrelated group's): not adopted, and the group never signalled.
/// A restart on the same boot still adopts it (R2). Red under `mut_recover_trusts_other_boot`.
#[tokio::test]
async fn a_job_saved_running_by_another_boot_ends_lost_and_its_group_is_left_alone() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[("EXECD_BOOT_ID", "boot-a")]);
    let a1 = SocketAddr::V4(first.addr);
    let pgid = start(a1, "live", "exec sleep 300").await;
    saved_running(&s, "live").await;
    crash(&mut first);

    // The same boot: adopted.
    let mut same = Execd::start(&settings, &[("EXECD_BOOT_ID", "boot-a")]);
    let a2 = SocketAddr::V4(same.addr);
    assert_eq!(state_of(a2, "live").await.unwrap().0, "running");
    crash(&mut same);

    // Another boot: the group is still there (a stand-in for a number another job took), and it is ended
    // `-1` without a signal.
    let other = Execd::start(&settings, &[("EXECD_BOOT_ID", "boot-b")]);
    let a3 = SocketAddr::V4(other.addr);
    assert_eq!(
        state_of(a3, "live").await.unwrap(),
        ("ended".to_string(), json!(-1))
    );
    let signalled = std::process::Command::new("kill")
        .args(["-0", "--", &format!("-{pgid}")])
        .status()
        .unwrap();
    assert!(signalled.success(), "group {pgid} was signalled or is gone");
    std::process::Command::new("kill")
        .args(["-KILL", "--", &format!("-{pgid}")])
        .status()
        .unwrap();
}

/// A job lost at a memory-loss wake (saved running by another boot, ended `-1`) keeps its output: the lines it wrote
/// before the sleep are read after it. Red on main (the spool of a restored job was swept) and under
/// `mut_lost_job_drops_output`.
#[tokio::test]
async fn a_job_lost_at_another_boot_keeps_its_output() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[("EXECD_BOOT_ID", "boot-a")]);
    let a1 = SocketAddr::V4(first.addr);
    let pgid = start(
        a1,
        "lost",
        "i=1; while [ $i -le 20 ]; do echo line$i; i=$((i+1)); done; exec sleep 300",
    )
    .await;
    read_until(a1, "lost", "line20").await;
    saved_running(&s, "lost").await;
    crash(&mut first);

    let other = Execd::start(&settings, &[("EXECD_BOOT_ID", "boot-b")]);
    let a2 = SocketAddr::V4(other.addr);
    assert_eq!(
        state_of(a2, "lost").await.unwrap(),
        ("ended".to_string(), json!(-1))
    );
    let (data, _) = read_until(a2, "lost", "line20").await;
    let text = String::from_utf8_lossy(&data);
    for i in 1..=20 {
        assert!(
            text.contains(&format!("line{i}\n")),
            "line{i} lost: {text:?}"
        );
    }
    std::process::Command::new("kill")
        .args(["-KILL", "--", &format!("-{pgid}")])
        .status()
        .unwrap();
}

/// The ledger on disk holds job `id` as running.
async fn saved_running(dir: &std::path::Path, id: &str) {
    let id_at = format!("\"id\":\"{id}\"");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        for f in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let text =
                String::from_utf8_lossy(&std::fs::read(f.path()).unwrap_or_default()).into_owned();
            if text
                .split("\"scope\"")
                .any(|row| row.contains(&id_at) && row.contains("\"phase\":\"running\""))
            {
                return;
            }
        }
        assert!(Instant::now() < deadline, "{id} never reached the ledger");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// R6: a job that lives through a restart ends with its own status, whether its shell ends while no
/// execd watches or after the next one adopted it, and by a signal as by a code. The adopted job says
/// `exited` while its group lives on.
#[tokio::test]
async fn a_job_that_lived_through_a_restart_ends_with_its_own_status() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let gates = tempfile::tempdir().unwrap();
    let go = |g: &str| gates.path().join(g);
    let wait = |g: &str| format!("while [ ! -e {} ]; do sleep 0.02; done", go(g).display());
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    start(a1, "down", &format!("{}; exit 7", wait("down"))).await;
    start(a1, "up", &format!("{}; exit 8", wait("up"))).await;
    let killed = start(a1, "killed", "exec sleep 300").await;
    // Its shell ends after the restart and leaves a child: `exited`, then `ended`.
    start(a1, "left", &format!("{}; sleep 300 & exit 9", wait("up"))).await;
    saved_running(&s, "left").await;
    crash(&mut first);

    std::fs::write(go("down"), "").unwrap();
    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    assert_eq!(until(a2, "down", "ended").await, json!(7));
    std::fs::write(go("up"), "").unwrap();
    assert_eq!(until(a2, "up", "ended").await, json!(8));
    assert_eq!(until(a2, "left", "exited").await, json!(9));
    job(
        a2,
        json!({"op":"kill","scope":"s","ids":["left"],"grace_ms":200}),
    )
    .await;
    assert_eq!(until(a2, "left", "ended").await, json!(9));
    let group = rustix::process::Pid::from_raw(i32::try_from(killed).unwrap()).unwrap();
    rustix::process::kill_process_group(group, rustix::process::Signal::USR1).unwrap();
    assert_eq!(until(a2, "killed", "ended").await, json!(128 + 10));
}

/// R6's one exception: a keeper that ended took its jobs' parent with it, and a status nobody can
/// know is the lost one, said at once and not waited for.
#[tokio::test]
async fn a_job_whose_keeper_ended_ends_with_the_lost_status() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let execd = Execd::start(&settings, &[]);
    let a = SocketAddr::V4(execd.addr);
    let pid = start(a, "j", "exec sleep 300").await;
    // The job's parent is the keeper.
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let parent: i32 = stat
        .rsplit(") ")
        .next()
        .unwrap()
        .split(' ')
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    assert_ne!(
        parent,
        i32::try_from(execd.child.id()).unwrap(),
        "execd is the job's parent"
    );
    let kill = |p: i32| {
        let p = rustix::process::Pid::from_raw(p).unwrap();
        rustix::process::kill_process(p, rustix::process::Signal::KILL).unwrap();
    };
    kill(parent);
    assert_eq!(state_of(a, "j").await.unwrap().0, "running");
    kill(i32::try_from(pid).unwrap());
    assert_eq!(until(a, "j", "ended").await, json!(-1));
}

/// A job the keeper starts (with a ledger) is started as one execd starts (without): the same
/// environment, a `PATH` of the request's own included, the same umask and directory.
#[tokio::test]
async fn a_job_the_keeper_starts_gets_what_one_execd_starts_gets() {
    let state = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let script = "umask; pwd; env | grep -v -e ^EXECD_JOB_MARK= -e ^_= | sort";
    let said = async |addr: SocketAddr, id: &str, env: Value| -> String {
        let body = json!({
            "command": "sh", "args": ["-c", script], "cwd": cwd.path(), "env": env,
            "job": { "op": "start", "scope": "s", "id": id, "hold": false },
        });
        let a = post(addr, &[], &body).await;
        assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
        until(addr, id, "ended").await;
        let (bytes, _) = read_all(addr, id).await;
        String::from_utf8(bytes).unwrap()
    };
    let kept = Execd::start(&[("EXECD_STATE_DIR", s.to_str().unwrap())], &[]);
    let own = Execd::start(&[], &[]);
    let (kept, own) = (SocketAddr::V4(kept.addr), SocketAddr::V4(own.addr));
    for (id, env) in [
        ("plain", json!({})),
        (
            "path",
            json!({ "PATH": "/nowhere:/usr/bin:/bin", "X": "1 2" }),
        ),
    ] {
        let theirs = said(own, id, env.clone()).await;
        assert_eq!(said(kept, id, env).await, theirs, "{id}");
        assert!(theirs.contains("PATH="), "{theirs}");
    }
}

/// A ledger of a version this execd does not know (a newer execd wrote it) stops the start and touches
/// nothing: read as empty it would delete every job's output and lose the jobs.
#[tokio::test]
async fn a_ledger_of_another_version_stops_the_start_and_keeps_the_jobs() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    start(a1, "live", "echo out; exec sleep 300").await;
    start(a1, "ended", "exit 7").await;
    saved(&s, "ended", 7).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while job(a1, json!({"op":"read","scope":"s","id":"live","offset":0})).await["end"] != json!(4)
    {
        assert!(Instant::now() < deadline, "the output never arrived");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    crash(&mut first);

    for name in ["execd-jobs.json", "execd-jobs.log"] {
        let path = s.join(name);
        // The first member of the file, and of the log's header line; the log's records are binary.
        let ours = std::fs::read(&path).unwrap();
        let member = b"{\"version\":";
        assert!(ours.starts_with(member), "{name} names no version");
        let newer = [member, b"9".as_slice(), &ours[member.len()..]].concat();
        std::fs::write(&path, &newer).unwrap();

        let mut next = std::process::Command::new(env!("CARGO_BIN_EXE_execd"))
            .env("EXECD_LISTEN", beyond_test_support::ports::CHILD_LISTEN)
            .env("EXECD_STATE_DIR", &s)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(status) = next.try_wait().unwrap() {
                break Some(status);
            }
            if Instant::now() >= deadline {
                break None;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        if status.is_none() {
            next.kill().unwrap();
            next.wait().unwrap();
        }
        assert!(
            status.is_some_and(|s| !s.success()),
            "{name}: execd served over a ledger it cannot read: {status:?}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), newer, "{name}");
        std::fs::write(&path, ours).unwrap();
    }

    // Nothing was touched: the execd that knows the ledger still has the job and its output.
    let again = Execd::start(&settings, &[]);
    let a = SocketAddr::V4(again.addr);
    assert_eq!(state_of(a, "live").await.unwrap().0, "running");
    let read = job(a, json!({"op":"read","scope":"s","id":"live","offset":0})).await;
    assert_eq!(read["offset"], json!(0), "{read}");
    assert_eq!(read["end"], json!(4), "{read}");
    job(
        a,
        json!({"op":"kill","scope":"s","ids":["live"],"grace_ms":200}),
    )
    .await;
    until(a, "live", "ended").await;
}

/// A scope's log: its lines, its gaps and the cursor after it.
async fn log_of(addr: SocketAddr, cursor: Option<&str>) -> (Vec<String>, usize, String) {
    let mut op = json!({ "op": "logs", "scope": "s" });
    if let Some(c) = cursor {
        op["cursor"] = json!(c);
    }
    let a = post(addr, &[], &json!({ "command": "true", "job": op })).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    let (mut lines, mut gaps, mut next) = (Vec::new(), 0, None);
    for f in a.frames() {
        match (f["type"].as_str(), f["cursor"].as_str()) {
            (Some("line"), _) => lines.push(f["line"].as_str().unwrap().to_string()),
            (Some("gap"), _) => gaps += 1,
            (_, Some(c)) => next = Some(c.to_string()),
            _ => {}
        }
    }
    (lines, gaps, next.expect("a log with no cursor"))
}

/// A restart on a full disk deletes nothing: what the ring held is there after it, at the same offsets, as is
/// every line. (The time index cannot be written back; that costs the lines' times at most.)
#[tokio::test]
async fn a_restart_on_a_full_disk_keeps_every_line_of_kept_output() {
    let disk = Disk::mount(16 * 1024);
    let state = tempfile::tempdir().unwrap();
    let ledger = state.path().join("ledger");
    let settings = [
        ("EXECD_JOBS_DIR", disk.0.path().to_str().unwrap()),
        ("EXECD_STATE_DIR", ledger.to_str().unwrap()),
    ];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    // Several ring chunks, so most of it is no longer in the spool files.
    start(
        a1,
        "j",
        "awk 'BEGIN{for(i=1;i<=30000;i++) printf \"line-%07d\\n\", i}'; exec sleep 300",
    )
    .await;
    let want: String = (1..=30_000).map(|i| format!("line-{i:07}\n")).collect();
    assert!(output_of(a1, "j", want.len()).await.0 == want.as_bytes());
    let fill = disk.fill();
    crash(&mut first);

    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    let (data, from) = output_of(a2, "j", want.len()).await;
    assert_eq!(from, 0, "{}", second.log());
    assert!(data == want.as_bytes(), "kept output changed");
    let (lines, gaps, _) = log_of(a2, None).await;
    assert_eq!((lines.len(), gaps), (30_000, 0), "{}", second.log());
    assert!(lines.iter().map(String::as_str).eq(want.lines()));
    std::fs::remove_file(fill).unwrap();
}

/// The journal of the job whose mark is `mark`, under the jobs directory.
fn journal_of(jobs: &std::path::Path, mark: &str) -> std::path::PathBuf {
    std::fs::read_dir(jobs)
        .unwrap()
        .flatten()
        .map(|e| e.path().join(mark).join("journal"))
        .find(|p| p.exists())
        .unwrap_or_else(|| panic!("no journal for {mark} under {jobs:?}"))
}

/// A restart that finds no journal reads again what the files hold, after one gap: no offset goes back, an old
/// cursor is told the gap and skips no line. So again after a second such restart, and a good restart between
/// them changes nothing. Red under `mut_cold_restart_at_zero` and `mut_cold_restart_forgets_skew`.
#[tokio::test]
async fn a_missing_journal_is_one_gap_and_no_offset_goes_back() {
    let root = tempfile::tempdir().unwrap();
    let ledger = root.path().join("ledger");
    let jobs = root.path().join("jobs");
    std::fs::create_dir(&jobs).unwrap();
    let settings = [
        ("EXECD_JOBS_DIR", jobs.to_str().unwrap()),
        ("EXECD_STATE_DIR", ledger.to_str().unwrap()),
    ];
    let mut execd = Execd::start(&settings, &[]);
    let a = SocketAddr::V4(execd.addr);
    let body = json!({
        "command": "sh", "args": ["-c", "echo one; sleep 0.1; echo two >&2; sleep 0.1; echo three; exec sleep 300"],
        "job": { "op": "start", "scope": "s", "id": "j", "hold": false },
    });
    let started = post(a, &[], &body).await;
    let mark = started.json()["mark"].as_str().unwrap().to_string();
    let (data, from) = output_of(a, "j", 14).await;
    let mut end = from + data.len() as u64;
    let (lines, gaps, mut cursor) = log_of(a, None).await;
    assert_eq!((lines.join(" "), gaps), ("one two three".to_string(), 0));

    for _ in 0..2 {
        crash(&mut execd);
        std::fs::remove_file(journal_of(&jobs, &mark)).unwrap();
        execd = Execd::start(&settings, &[]);
        let a = SocketAddr::V4(execd.addr);
        let (data, from) = output_of(a, "j", 14).await;
        assert!(from > end, "offset went back: {from} <= {end}");
        let (lines, gaps, next) = log_of(a, Some(&cursor)).await;
        assert_eq!(gaps, 1, "an old cursor is told: {lines:?}");
        for l in ["one", "two", "three"] {
            assert!(lines.iter().any(|x| x == l), "{l} skipped: {lines:?}");
        }
        let (lines, gaps, _) = log_of(a, None).await;
        assert_eq!((lines.len(), gaps), (3, 1), "{lines:?}");

        // A restart that has its journal keeps all of it.
        crash(&mut execd);
        execd = Execd::start(&settings, &[]);
        let a = SocketAddr::V4(execd.addr);
        assert_eq!(output_of(a, "j", 14).await, (data.clone(), from));
        let (lines, gaps, _) = log_of(a, None).await;
        assert_eq!((lines.len(), gaps), (3, 1), "{lines:?}");
        (end, cursor) = (from + data.len() as u64, next);
    }
    job(
        SocketAddr::V4(execd.addr),
        json!({"op":"kill","scope":"s","ids":["j"],"grace_ms":200}),
    )
    .await;
}

/// A crash between a chunk's write and the journal's record of it loses nothing: the chunk is cut, the journal
/// rebuilds what it holds of it and the files give the rest again, so every line is there once, on its own
/// stream, with no gap. Red under `mut_chunks_past_journal_kept` (the whole ring is dropped).
#[tokio::test]
async fn a_crash_between_a_chunk_and_its_journal_record_loses_nothing() {
    let state = tempfile::tempdir().unwrap();
    let ledger = state.path().join("ledger");
    let go = state.path().join("go");
    let points = Points::new();
    let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[points.env()]);
    let a1 = SocketAddr::V4(first.addr);
    // Several chunks first, so that most of the output is no longer in the spool files; then more than a chunk,
    // every tenth line on stderr.
    let script = format!(
        "awk 'BEGIN{{for(i=1;i<=20000;i++) printf \"out-%07d\\n\", i}}'; {}; \
         awk 'BEGIN{{for(i=20001;i<=30000;i++) if (i%10) printf \"out-%07d\\n\", i; \
         else printf \"err-%07d\\n\", i | \"cat >&2\"}}'; exec sleep 300",
        wait_for(&go)
    );
    start(a1, "j", &script).await;
    output_of(a1, "j", 20_000 * 12).await;
    points.hold("ring.chunk.written");
    std::fs::write(&go, b"").unwrap();
    points.reached("ring.chunk.written", 1).await;
    points.die("journal.before_record");
    points.release("ring.chunk.written");
    support::points::assert_died(first.child.wait().unwrap());

    let second = Execd::start(&settings, &[]);
    let a2 = SocketAddr::V4(second.addr);
    let (data, from) = output_of(a2, "j", 30_000 * 12).await;
    assert_eq!((from, data.len()), (0, 30_000 * 12), "{}", second.log());
    let (lines, gaps, _) = log_of(a2, None).await;
    assert_eq!((lines.len(), gaps), (30_000, 0), "{}", second.log());
    // Each stream's lines, in order, once; `read` says which bytes were stderr's.
    let (_, ranges) = read_all(a2, "j").await;
    let (mut out, mut err, mut at) = (Vec::new(), Vec::new(), 0);
    for (start, len) in ranges {
        let (start, end) = (start as usize, (start + len) as usize);
        out.extend_from_slice(&data[at..start]);
        err.extend_from_slice(&data[start..end]);
        at = end;
    }
    out.extend_from_slice(&data[at..]);
    let want = |tag: &str, on_err: bool| -> String {
        (1..=30_000)
            .filter(|i| on_err == (*i > 20_000 && i % 10 == 0))
            .map(|i| format!("{tag}-{i:07}\n"))
            .collect()
    };
    assert!(out == want("out", false).as_bytes(), "stdout changed");
    assert!(err == want("err", true).as_bytes(), "stderr changed");
    job(
        a2,
        json!({"op":"kill","scope":"s","ids":["j"],"grace_ms":200}),
    )
    .await;
}

/// The pid of the output keeper `execd` started: the one whose errors go to its log.
fn keeper_of(execd: &Execd) -> String {
    let log = execd.dir.path().join("execd.log");
    std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .find(|e| {
            let cmd = std::fs::read(e.path().join("cmdline")).unwrap_or_default();
            String::from_utf8_lossy(&cmd).contains("keep-pipes")
                && std::fs::read_link(e.path().join("fd/2")).is_ok_and(|to| to == log)
        })
        .expect("no output keeper")
        .file_name()
        .into_string()
        .unwrap()
}

/// `job`'s `read` from `offset`: where the answer starts, its bytes, and where the output ends.
async fn read_at(addr: SocketAddr, id: &str, offset: u64) -> (u64, Vec<u8>, u64) {
    use base64::Engine as _;
    let v = job(
        addr,
        json!({"op":"read","scope":"s","id":id,"offset":offset,"max":1 << 20}),
    )
    .await;
    let data = base64::engine::general_purpose::STANDARD
        .decode(v["data"].as_str().unwrap_or(""))
        .unwrap();
    (
        v["offset"].as_u64().unwrap(),
        data,
        v["end"].as_u64().unwrap(),
    )
}

/// A power cut can keep the punch of a spool file and lose the journal appends that allowed it: the punch is
/// metadata and the appends are data nothing synced. What the next execd would read is then a hole. It is a gap,
/// never zeros, and no offset moves. The disk state is made by hand: the journal loses what was appended to it.
#[tokio::test]
async fn a_punch_that_outlived_the_journal_is_a_gap_and_never_zeros() {
    let root = tempfile::tempdir().unwrap();
    let ledger = root.path().join("ledger");
    let jobs = root.path().join("jobs");
    std::fs::create_dir(&jobs).unwrap();
    let settings = [
        ("EXECD_JOBS_DIR", jobs.to_str().unwrap()),
        ("EXECD_STATE_DIR", ledger.to_str().unwrap()),
    ];
    let mut first = Execd::start(&settings, &[("EXECD_BOOT_ID", "boot-a")]);
    let a = SocketAddr::V4(first.addr);
    let (go_out, go_more) = (root.path().join("out"), root.path().join("more"));
    // Stderr first, so that stdout's offsets in its file and in the output differ. The second write ends the
    // output on a chunk boundary, where the journal is rewritten with no pieces; the third is only appended.
    let script = format!(
        "printf '%1000s' '' | tr ' ' e >&2; {}; head -c 195608 /dev/zero | tr '\\0' a; {}; \
         head -c 2000 /dev/zero | tr '\\0' b; exec sleep 300",
        wait_for(&go_out),
        wait_for(&go_more),
    );
    let body = json!({
        "command": "sh", "args": ["-c", script],
        "job": { "op": "start", "scope": "s", "id": "j", "hold": false },
    });
    let started = post(a, &[], &body).await.json();
    let (mark, pgid) = (
        started["mark"].as_str().unwrap().to_string(),
        started["started"].as_i64().unwrap(),
    );
    output_of(a, "j", 1000).await;
    std::fs::write(&go_out, "").unwrap();
    output_of(a, "j", 196_608).await;
    let journal = journal_of(&jobs, &mark);
    let durable = std::fs::metadata(&journal).unwrap().len();
    std::fs::write(&go_more, "").unwrap();
    output_of(a, "j", 198_608).await;
    let spool = std::fs::File::open(journal.with_file_name("out")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while nix::unistd::lseek(&spool, 0, nix::unistd::Whence::SeekData).unwrap() < 196_608 {
        assert!(Instant::now() < deadline, "the spool was never punched");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    saved_running(&ledger, "j").await;
    let keeper = keeper_of(&first);
    crash(&mut first);
    let killed = std::process::Command::new("kill")
        .args(["-KILL", "--", &keeper, &format!("-{pgid}")])
        .status()
        .unwrap();
    assert!(killed.success());
    std::fs::OpenOptions::new()
        .write(true)
        .open(&journal)
        .unwrap()
        .set_len(durable)
        .unwrap();

    let kept = [vec![b'e'; 1000], vec![b'a'; 195_608]].concat();
    let mut execd = Execd::start(&settings, &[("EXECD_BOOT_ID", "boot-b")]);
    // And again, from what that start saved.
    for _ in 0..2 {
        let a = SocketAddr::V4(execd.addr);
        until(a, "j", "ended").await;
        let (from, data, end) = read_at(a, "j", 0).await;
        assert!(!data.contains(&0), "zeros served\n{}", execd.log());
        assert!(data == kept, "{} bytes", data.len());
        assert_eq!((from, end), (0, 198_608));
        assert_eq!(read_at(a, "j", 196_608).await, (198_608, vec![], 198_608));
        let (_, gaps, _) = log_of(a, None).await;
        assert_eq!(gaps, 1);
        crash(&mut execd);
        execd = Execd::start(&settings, &[("EXECD_BOOT_ID", "boot-b")]);
    }
}

/// A restart that cannot open a job's kept output for writing still has it: every byte at its offset, no gap. It
/// started the output over, which deleted what the chunks held.
#[tokio::test]
async fn a_restart_that_cannot_open_the_chunks_for_writing_keeps_them() {
    let state = tempfile::tempdir().unwrap();
    let ledger = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", ledger.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    let a1 = SocketAddr::V4(first.addr);
    start(a1, "j", "seq 1 60000").await;
    until(a1, "j", "ended").await;
    saved(&ledger, "j", 0).await;
    let want: String = (1..=60_000).map(|i| format!("{i}\n")).collect();
    assert!(output_of(a1, "j", want.len()).await.0 == want.as_bytes());
    crash(&mut first);

    let points = Points::new();
    points.fail("ring.create", nix::libc::EIO);
    let second = Execd::start(&settings, &[points.env()]);
    let a2 = SocketAddr::V4(second.addr);
    let (from, data, end) = read_at(a2, "j", 0).await;
    assert_eq!((from, end), (0, want.len() as u64), "{}", second.log());
    assert!(data == want.as_bytes(), "kept output changed");
}
