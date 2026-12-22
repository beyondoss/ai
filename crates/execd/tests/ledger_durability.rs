//! What a machine crash leaves of the jobs ledger and of an ended job's output. A process kill keeps the
//! page cache, so these record what each `fsync` made durable (`EXECD_TEST_FAULT`, `crash_shadow`), rebuild
//! the disk from that alone, and start the next execd on it as another boot.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::http::post;

/// The machine: a disk holding the state and jobs directories, and what of it was synced.
struct Machine {
    disk: tempfile::TempDir,
    shadow: tempfile::TempDir,
    /// Outside the disk: the fault file and the hold files survive the crash.
    ctl: tempfile::TempDir,
}

fn key(m: &fs::Metadata) -> String {
    let born = m
        .created()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos());
    format!("{}-{born}", m.ino())
}

/// The tree under the directory `key` as the syncs left it, written into `to`: a name no directory sync
/// recorded is not there, and a file no sync recorded is empty.
fn rebuild(shadow: &Path, key: &str, to: &Path) {
    let listing = fs::read_to_string(shadow.join(format!("d-{key}"))).unwrap_or_default();
    for line in listing.lines() {
        let mut p = line.splitn(4, ' ');
        let (kind, mode, child, name) = (
            p.next().unwrap(),
            p.next().unwrap().parse::<u32>().unwrap(),
            p.next().unwrap(),
            p.next().unwrap(),
        );
        let at = to.join(name);
        if kind == "d" {
            fs::create_dir(&at).unwrap();
            rebuild(shadow, child, &at);
        } else {
            let bytes = fs::read(shadow.join(format!("f-{child}"))).unwrap_or_default();
            fs::write(&at, bytes).unwrap();
        }
        fs::set_permissions(&at, fs::Permissions::from_mode(mode)).unwrap();
    }
}

impl Machine {
    fn new() -> Self {
        let m = Self {
            disk: tempfile::tempdir().unwrap(),
            shadow: tempfile::tempdir().unwrap(),
            ctl: tempfile::tempdir().unwrap(),
        };
        fs::create_dir(m.disk.path().join("jobs")).unwrap();
        m.faults("");
        m
    }

    fn faults(&self, more: &str) {
        let text = format!("crash_shadow={}\n{more}", self.shadow.path().display());
        fs::write(self.ctl.path().join("fault"), text).unwrap();
    }

    fn boot(&self, boot: &str) -> Execd {
        let state = self.disk.path().join("state");
        let jobs = self.disk.path().join("jobs");
        let fault = self.ctl.path().join("fault");
        Execd::start(
            &[
                ("EXECD_STATE_DIR", state.to_str().unwrap()),
                ("EXECD_JOBS_DIR", jobs.to_str().unwrap()),
            ],
            &[
                ("EXECD_BOOT_ID", boot),
                ("EXECD_TEST_FAULT", fault.to_str().unwrap()),
            ],
        )
    }

    /// What the disk would hold if the machine lost power now.
    fn survivors(&self) -> tempfile::TempDir {
        let to = tempfile::tempdir().unwrap();
        let root = key(&fs::metadata(self.disk.path()).unwrap());
        rebuild(self.shadow.path(), &root, to.path());
        to
    }

    /// The last saved phase of each job of the surviving ledger: the table, then the log's rows over it.
    fn surviving_rows(&self) -> std::collections::HashMap<String, String> {
        let disk = self.survivors();
        let mut rows = std::collections::HashMap::new();
        for f in ["execd-jobs.json", "execd-jobs.log"] {
            let bytes = fs::read(disk.path().join("state").join(f)).unwrap_or_default();
            for row in String::from_utf8_lossy(&bytes).split("\"scope\"").skip(1) {
                let field = |name: &str| {
                    let at = row.find(&format!("\"{name}\":\""))? + name.len() + 4;
                    Some(row[at..].split('"').next()?.to_string())
                };
                if let (Some(id), Some(phase)) = (field("id"), field("phase")) {
                    rows.insert(id, phase);
                }
            }
        }
        rows
    }

    /// Lose power: execd dies, and the disk is what was synced.
    fn crash(&self, mut execd: Execd) {
        execd.child.kill().unwrap();
        execd.child.wait().unwrap();
        let left = self.survivors();
        for e in fs::read_dir(self.disk.path()).unwrap().flatten() {
            fs::remove_dir_all(e.path()).unwrap();
        }
        for e in fs::read_dir(left.path()).unwrap().flatten() {
            fs::rename(e.path(), self.disk.path().join(e.file_name())).unwrap();
        }
    }
}

async fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !ok() {
        assert!(Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn job(addr: SocketAddr, op: Value) -> Value {
    let a = post(addr, &[], &json!({ "command": "true", "job": op })).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

async fn start(addr: SocketAddr, id: &str, script: &str) -> i32 {
    let body = json!({
        "command": "sh", "args": ["-c", script],
        "job": { "op": "start", "scope": "s", "id": id, "name": id, "hold": false },
    });
    let a = post(addr, &[], &body).await;
    assert_eq!(a.status, 200);
    i32::try_from(a.json()["started"].as_i64().unwrap()).unwrap()
}

/// `(state, code, name)` of a listed job.
async fn listed(addr: SocketAddr, id: &str) -> Option<(String, Value, Value)> {
    let l = job(addr, json!({"op":"list","scope":"s"})).await;
    let j = l["jobs"].as_array()?.iter().find(|j| j["id"] == id)?;
    Some((
        j["state"].as_str()?.to_string(),
        j["code"].clone(),
        j["name"].clone(),
    ))
}

async fn until_ended(addr: SocketAddr, id: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while listed(addr, id).await.is_none_or(|j| j.0 != "ended") {
        assert!(Instant::now() < deadline, "{id} never ended");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn output(addr: SocketAddr, id: &str) -> Vec<u8> {
    let v = job(
        addr,
        json!({"op":"read","scope":"s","id":id,"offset":0,"max":1 << 20}),
    )
    .await;
    base64::engine::general_purpose::STANDARD
        .decode(v["data"].as_str().unwrap_or(""))
        .unwrap()
}

fn kill_group(pgid: i32) {
    let _ = nix::sys::signal::killpg(
        nix::unistd::Pid::from_raw(pgid),
        nix::sys::signal::Signal::SIGKILL,
    );
}

/// A job that ended, with more output than a ring chunk, and a job still running are both in the next boot's
/// table after a power loss, the ended one with every byte. Red under `mut_ledger_sync_skipped`.
#[tokio::test]
async fn a_power_loss_keeps_the_jobs_and_an_ended_jobs_output() {
    let m = Machine::new();
    let first = m.boot("boot-a");
    let a = SocketAddr::V4(first.addr);
    let script = "i=0; while [ $i -lt 4000 ]; do echo line-$i-of-the-ended-job; i=$((i+1)); done; echo oops >&2";
    start(a, "done", script).await;
    until_ended(a, "done").await;
    let written = output(a, "done").await;
    assert!(written.len() > 64 * 1024, "{}", written.len());
    let live = start(a, "live", "echo up; sleep 30").await;
    eventually("both rows are durable", || {
        let rows = m.surviving_rows();
        rows.get("done").is_some_and(|p| p == "ended")
            && rows.get("live").is_some_and(|p| p == "running")
    })
    .await;
    m.crash(first);
    kill_group(live);

    let second = m.boot("boot-b");
    let a = SocketAddr::V4(second.addr);
    assert_eq!(
        listed(a, "done").await,
        Some(("ended".into(), json!(0), json!("done")))
    );
    assert_eq!(
        listed(a, "live").await,
        Some(("ended".into(), json!(-1), json!("live")))
    );
    assert!(output(a, "done").await == written, "the output changed");
}

/// No row that says a job ended is durable before the job's output is: with the output's sync held, the end is
/// announced, another job's change syncs the ledger, and the job is still not saved as ended. Red under
/// `mut_end_before_output_synced`.
#[tokio::test]
async fn an_ended_row_is_never_durable_before_its_output() {
    let m = Machine::new();
    let hold: PathBuf = m.ctl.path().join("hold");
    fs::write(&hold, b"").unwrap();
    m.faults(&format!("output_sync={}\n", hold.display()));
    let execd = m.boot("boot-a");
    let a = SocketAddr::V4(execd.addr);
    start(a, "done", "printf hello").await;
    let parked = m.ctl.path().join("hold.parked");
    eventually("the output sync is held", || parked.exists()).await;
    let other = start(a, "other", "sleep 30").await;
    eventually("the other job is durable", || {
        m.surviving_rows().contains_key("other")
    })
    .await;
    assert_eq!(listed(a, "done").await.unwrap().0, "ended");
    assert_eq!(m.surviving_rows()["done"], "running");

    fs::remove_file(&hold).unwrap();
    eventually("the end is durable", || {
        m.surviving_rows()["done"] == "ended"
    })
    .await;
    m.crash(execd);
    kill_group(other);
    let second = m.boot("boot-b");
    assert_eq!(output(SocketAddr::V4(second.addr), "done").await, b"hello");
}

/// An `fsync` that fails is said at error and counted, for the ledger and for an ended job's output, and the
/// job still ends.
#[tokio::test]
async fn a_failed_sync_is_loud() {
    let m = Machine::new();
    m.faults("sync=eio\n");
    let execd = m.boot("boot-a");
    let a = SocketAddr::V4(execd.addr);
    start(a, "done", "printf hello").await;
    until_ended(a, "done").await;
    let log = execd.dir.path().join("execd.log");
    eventually("both failures are logged", || {
        let text = fs::read_to_string(&log).unwrap();
        [
            "cannot save the jobs ledger",
            "cannot sync an ended job's output",
            "failures=",
        ]
        .iter()
        .all(|want| text.contains(want))
    })
    .await;
}

/// Starts a job whose output sync is held, and waits for its end to be announced and its unended row, status
/// included, to be durable.
async fn ended_unsynced(m: &Machine, addr: SocketAddr) -> PathBuf {
    let hold: PathBuf = m.ctl.path().join("hold");
    fs::write(&hold, b"").unwrap();
    m.faults(&format!("output_sync={}\n", hold.display()));
    start(addr, "done", "printf hello; exit 3").await;
    until_ended(addr, "done").await;
    eventually("the unended row is durable with its status", || {
        let disk = m.survivors();
        ["execd-jobs.json", "execd-jobs.log"].iter().any(|f| {
            let bytes = fs::read(disk.path().join("state").join(f)).unwrap_or_default();
            String::from_utf8_lossy(&bytes).contains("\"code\":3")
        })
    })
    .await;
    assert_eq!(m.surviving_rows()["done"], "running");
    hold
}

/// A disk that hangs an ended job's sync delays neither its end nor its output: the held stream finishes, and
/// a read answers. Red under `mut_end_waits_for_output_sync`.
#[tokio::test]
async fn a_hung_disk_does_not_delay_an_end() {
    let m = Machine::new();
    let hold: PathBuf = m.ctl.path().join("hold");
    fs::write(&hold, b"").unwrap();
    m.faults(&format!("output_sync={}\n", hold.display()));
    let execd = m.boot("boot-a");
    let a = SocketAddr::V4(execd.addr);
    let body = json!({
        "command": "sh", "args": ["-c", "printf hello; exit 3"], "stream": true,
        "job": { "op": "start", "scope": "s", "id": "done", "hold": true },
    });
    // Less than the longest the fault holds a sync (5 s).
    let soon = Duration::from_secs(2);
    let stream = tokio::time::timeout(soon, post(a, &[], &body))
        .await
        .expect("the end waited for a hung sync");
    let parked = m.ctl.path().join("hold.parked");
    eventually("the output sync is held", || parked.exists()).await;
    let read = tokio::time::timeout(soon, output(a, "done"))
        .await
        .expect("a read waited for a hung sync");
    assert!(
        stream.frames().iter().any(|f| f["exit_code"] == 3),
        "{:?}",
        stream.frames()
    );
    assert_eq!(read, b"hello");
    fs::remove_file(&hold).unwrap();
}

/// execd restarting between an end's announcement and its sync loses nothing: the job is ended with the status
/// the caller saw. Red under `mut_recover_drops_announced_status`.
#[tokio::test]
async fn an_execd_restart_before_the_sync_keeps_the_announced_status() {
    let m = Machine::new();
    let mut first = m.boot("boot-a");
    let hold = ended_unsynced(&m, SocketAddr::V4(first.addr)).await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    fs::remove_file(&hold).unwrap();
    m.faults("");
    let second = m.boot("boot-a");
    let a = SocketAddr::V4(second.addr);
    let (state, code, _) = listed(a, "done").await.unwrap();
    assert_eq!((state.as_str(), code), ("ended", json!(3)));
    assert_eq!(output(a, "done").await, b"hello");
    eventually("the end is durable", || {
        m.surviving_rows()["done"] == "ended"
    })
    .await;
}

/// A machine crash in that window brings the job back as lost (-1), not as the status over output the disk may
/// not hold. Red under `mut_recover_trusts_unsynced_status`.
#[tokio::test]
async fn a_machine_crash_before_the_sync_ends_the_job_as_lost() {
    let m = Machine::new();
    let first = m.boot("boot-a");
    let hold = ended_unsynced(&m, SocketAddr::V4(first.addr)).await;
    m.crash(first);
    fs::remove_file(&hold).unwrap();
    m.faults("");
    let second = m.boot("boot-b");
    let (state, code, _) = listed(SocketAddr::V4(second.addr), "done").await.unwrap();
    assert_eq!((state.as_str(), code), ("ended", json!(-1)));
}

/// A job a restart finds over has output no one synced: the server answers for it at once, and no row that
/// says so is durable until the output is. Red under `mut_recover_saves_before_output_synced`.
#[tokio::test]
async fn a_restart_saves_a_job_it_found_over_only_after_its_output_is_synced() {
    let m = Machine::new();
    let mut first = m.boot("boot-a");
    let a = SocketAddr::V4(first.addr);
    let pgid = start(a, "done", "printf hello; exec sleep 30").await;
    while output(a, "done").await != b"hello" {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    eventually("the running row is durable", || {
        m.surviving_rows()
            .get("done")
            .is_some_and(|p| p == "running")
    })
    .await;
    // execd dies and then the job: the page cache is kept, the output is not synced.
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    kill_group(pgid);
    eventually("the job is gone", || {
        nix::sys::signal::killpg(nix::unistd::Pid::from_raw(pgid), None).is_err()
    })
    .await;

    let hold: PathBuf = m.ctl.path().join("hold");
    fs::write(&hold, b"").unwrap();
    m.faults(&format!("output_sync={}\n", hold.display()));
    let second = m.boot("boot-a");
    let a = SocketAddr::V4(second.addr);
    assert_eq!(listed(a, "done").await.unwrap().0, "ended");
    let parked = m.ctl.path().join("hold.parked");
    eventually("the output sync is held", || parked.exists()).await;
    let other = start(a, "other", "sleep 30").await;
    eventually("the other job is durable", || {
        m.surviving_rows().contains_key("other")
    })
    .await;
    assert_eq!(m.surviving_rows()["done"], "running");

    fs::remove_file(&hold).unwrap();
    eventually("the end is durable", || {
        m.surviving_rows()["done"] == "ended"
    })
    .await;
    m.crash(second);
    kill_group(other);
    let third = m.boot("boot-b");
    let a = SocketAddr::V4(third.addr);
    assert_eq!(output(a, "done").await, b"hello");
    assert_eq!(listed(a, "done").await.unwrap().0, "ended");
}

/// A job that outlives an execd restart and ends under the next one is settled like any other: its output is
/// synced and then its end is durable, so a machine crash after that keeps both.
#[tokio::test]
async fn an_adopted_jobs_end_becomes_durable() {
    let m = Machine::new();
    let go = m.ctl.path().join("go");
    let mut first = m.boot("boot-a");
    let a = SocketAddr::V4(first.addr);
    let script = format!(
        "echo before; while [ ! -e {} ]; do sleep 0.05; done; echo after",
        go.display()
    );
    start(a, "done", &script).await;
    while output(a, "done").await != b"before\n" {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    eventually("the running row is durable", || {
        m.surviving_rows()
            .get("done")
            .is_some_and(|p| p == "running")
    })
    .await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();

    let second = m.boot("boot-a");
    let a = SocketAddr::V4(second.addr);
    assert_eq!(listed(a, "done").await.unwrap().0, "running");
    fs::write(&go, b"").unwrap();
    until_ended(a, "done").await;
    eventually("the end is durable", || {
        m.surviving_rows()["done"] == "ended"
    })
    .await;
    m.crash(second);
    let third = m.boot("boot-b");
    let a = SocketAddr::V4(third.addr);
    assert_eq!(listed(a, "done").await.unwrap().0, "ended");
    assert_eq!(output(a, "done").await, b"before\nafter\n");
}

/// A removal waits for the output's sync in flight: it deletes the files only once the sync is done with them.
/// Red under `mut_output_sync_unlocked`.
#[tokio::test]
async fn a_removal_waits_for_an_output_sync_in_flight() {
    let m = Machine::new();
    let hold: PathBuf = m.ctl.path().join("hold");
    fs::write(&hold, b"").unwrap();
    m.faults(&format!("output_sync={}\n", hold.display()));
    let execd = m.boot("boot-a");
    let a = SocketAddr::V4(execd.addr);
    start(a, "done", "printf hello").await;
    let parked = m.ctl.path().join("hold.parked");
    eventually("the output sync is held", || parked.exists()).await;
    // The job has ended and its output is being synced; a removal takes it from the table at once.
    let removal = tokio::spawn(job(a, json!({"op":"remove","scope":"s","ids":["done"]})));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !removal.is_finished(),
        "the removal deleted the files under a sync"
    );
    // The held job's lock is its own: the server answers meanwhile.
    assert!(listed(a, "done").await.is_none());
    fs::remove_file(&hold).unwrap();
    removal.await.unwrap();
    let text = fs::read_to_string(execd.dir.path().join("execd.log")).unwrap();
    assert!(
        !text.contains("cannot sync an ended job's output"),
        "{text}"
    );
}

/// Output syncs that hang, as many as run at once, do not hold up a start. Red under
/// `mut_output_sync_holds_disk_turn`.
#[tokio::test]
async fn hung_output_syncs_do_not_hold_up_a_start() {
    let m = Machine::new();
    let hold: PathBuf = m.ctl.path().join("hold");
    fs::write(&hold, b"").unwrap();
    m.faults(&format!("output_sync={}\n", hold.display()));
    let execd = m.boot("boot-a");
    let a = SocketAddr::V4(execd.addr);
    for i in 0..8 {
        start(a, &format!("e{i}"), "sleep 1; printf x").await;
    }
    eventually("eight output syncs are held", || {
        (0..8).all(|n| m.ctl.path().join(format!("hold.parked-{n}")).exists())
    })
    .await;
    // Less than the longest the fault holds a sync (5 s).
    let late = tokio::time::timeout(Duration::from_secs(2), start(a, "late", "true")).await;
    fs::remove_file(&hold).unwrap();
    late.expect("the start waited for a hung sync");
}

/// The ledger's sync failing, or panicking, is logged and made good with no other change to wait for. Red
/// under `mut_ledger_no_retry`.
#[tokio::test]
async fn a_failed_ledger_sync_is_made_again_without_another_change() {
    for fault in ["eio", "panic"] {
        let m = Machine::new();
        m.faults(&format!("ledger_sync={fault}\n"));
        let execd = m.boot("boot-a");
        let a = SocketAddr::V4(execd.addr);
        let live = start(a, "live", "exec sleep 30").await;
        let log = execd.dir.path().join("execd.log");
        eventually("the failed sync is logged", || {
            fs::read_to_string(&log)
                .unwrap()
                .contains("cannot sync the jobs ledger")
        })
        .await;
        assert!(!m.surviving_rows().contains_key("live"));
        m.faults("");
        eventually("the row is durable", || {
            m.surviving_rows()
                .get("live")
                .is_some_and(|p| p == "running")
        })
        .await;
        kill_group(live);
    }
}
