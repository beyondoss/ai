//! What execd could once lose without a word: a start whose row was not saved, output a job's spool
//! would not give back, a notify target a restart dropped, and a ledger or a spool that cannot be
//! read at a start. Driven through the real binary.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::http::post;
use support::points::Points;
use support::rest::Rest;

fn addr(e: &Execd) -> SocketAddr {
    SocketAddr::V4(e.addr)
}

async fn job(e: &Execd, op: Value) -> Value {
    let a = post(addr(e), &[], &json!({ "command": "true", "job": op })).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

async fn start(e: &Execd, id: &str, script: &str) -> Value {
    let body = json!({
        "command": "sh", "args": ["-c", script],
        "job": { "op": "start", "scope": "s", "id": id, "hold": false },
    });
    let a = post(addr(e), &[], &body).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

async fn row(e: &Execd, id: &str) -> Value {
    let l = job(e, json!({"op":"list","scope":"s"})).await;
    l["jobs"]
        .as_array()
        .and_then(|a| a.iter().find(|j| j["id"] == id))
        .cloned()
        .unwrap_or(Value::Null)
}

/// `(offset, end, data)` of a read from `offset`.
async fn read(e: &Execd, id: &str, offset: u64) -> (u64, u64, Vec<u8>) {
    let v = job(
        e,
        json!({"op":"read","scope":"s","id":id,"offset":offset,"max":65536}),
    )
    .await;
    (
        v["offset"].as_u64().unwrap(),
        v["end"].as_u64().unwrap(),
        base64::engine::general_purpose::STANDARD
            .decode(v["data"].as_str().unwrap())
            .unwrap(),
    )
}

async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done().await {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn ended(e: &Execd, id: &str) {
    until("the job's end", async || {
        row(e, id).await["state"] == "ended"
    })
    .await;
}

/// A server whose faults a test sets, and the gate its job waits at before it writes.
struct Faulted {
    execd: Execd,
    points: Points,
    gate: PathBuf,
    _dir: tempfile::TempDir,
}

impl Faulted {
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let points = Points::new();
        let execd = Execd::start(&[("EXECD_LOG", "warn")], &[points.env()]);
        Self {
            execd,
            gate: dir.path().join("gate"),
            points,
            _dir: dir,
        }
    }

    /// A job that writes `hello` once the gate opens, then does `then`.
    async fn gated(&self, id: &str, then: &str) -> String {
        let script = format!(
            "until [ -e {} ]; do sleep 0.02; done; echo hello; {then}",
            self.gate.display()
        );
        start(&self.execd, id, &script).await["mark"]
            .as_str()
            .unwrap()
            .to_string()
    }

    fn open(&self) {
        std::fs::write(&self.gate, b"").unwrap();
    }
}

/// Output that could not be read by the job's end is a gap to every reader, and the log names the job.
async fn lost_output_is_a_gap(fault: impl Fn(&Points)) {
    let f = Faulted::start();
    let e = &f.execd;
    let mark = f.gated("j", "true").await;
    fault(&f.points);
    f.open();
    ended(e, "j").await;
    assert_eq!(
        read(e, "j", 0).await,
        (6, 6, Vec::new()),
        "a complete answer"
    );
    assert_eq!(row(e, "j").await["outputEnd"], 6);
    let a = post(
        addr(e),
        &[],
        &json!({"command":"true","job":{"op":"attach","scope":"s","id":"j","offset":0}}),
    )
    .await;
    let frames = a.frames();
    assert!(frames.iter().any(|f| f["gap"] == 6), "{frames:?}");
    assert!(e.log().contains(&mark), "not logged: {}", e.log());
}

/// Red under `mut_read_error_is_eof`.
#[tokio::test]
async fn a_spool_that_cannot_be_read_at_the_end_is_a_gap_and_is_logged() {
    lost_output_is_a_gap(|p| p.fail("spool.read", nix::libc::EIO)).await;
}

#[tokio::test]
async fn a_tail_batch_that_panics_is_a_gap_and_is_logged() {
    lost_output_is_a_gap(|p| p.panic("spool.read")).await;
}

#[tokio::test]
async fn a_spool_read_that_fails_for_a_while_is_retried_and_loses_nothing() {
    let f = Faulted::start();
    let e = &f.execd;
    let mark = f.gated("j", "exec sleep 300").await;
    f.points.fail("spool.read", nix::libc::EIO);
    f.open();
    until("the failure in the log", async || {
        e.log()
            .contains(&format!("cannot read a job's output mark={mark}"))
    })
    .await;
    assert_eq!(read(e, "j", 0).await.1, 0);
    f.points.clear();
    until("the retried read", async || {
        read(e, "j", 0).await.2 == b"hello\n"
    })
    .await;
    job(
        e,
        json!({"op":"kill","scope":"s","ids":["j"],"grace_ms":200}),
    )
    .await;
}

/// Red under `mut_start_hides_unsaved`.
#[tokio::test]
async fn a_start_whose_row_was_not_saved_says_so() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    // Saved, and nothing said about it.
    let other = tempfile::tempdir().unwrap();
    let fine = Execd::start(&[("EXECD_STATE_DIR", other.path().to_str().unwrap())], &[]);
    assert_eq!(start(&fine, "fine", "true").await.get("saved"), None);
    let e = Execd::start(&[("EXECD_STATE_DIR", s.to_str().unwrap())], &[]);
    // The log cannot be opened to append, and the table cannot be written aside.
    let log = s.join("execd-jobs.log");
    let tmp = s.join("execd-jobs.json.tmp");
    let _ = std::fs::remove_file(&log);
    std::fs::create_dir(&log).unwrap();
    std::fs::create_dir_all(tmp.join("in-the-way")).unwrap();
    assert_eq!(start(&e, "rpc", "true").await["saved"], false);
    let a = support::http::send(
        addr(&e),
        "POST",
        "/v1/jobs?scope=s",
        &[("Content-Type", "application/json")],
        br#"{"id":"rest","command":"true"}"#,
    )
    .await;
    assert_eq!(a.status, 201, "{}", String::from_utf8_lossy(&a.body));
    assert_eq!(a.json()["saved"], false);
    std::fs::remove_dir(&log).unwrap();
    std::fs::remove_dir_all(&tmp).unwrap();
}

/// Red under `mut_restart_forgets_notify`.
#[tokio::test]
async fn a_restart_says_which_jobs_lost_their_notify_target() {
    let state = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [("EXECD_STATE_DIR", s.to_str().unwrap())];
    let mut first = Execd::start(&settings, &[]);
    start(&first, "told", "exec sleep 300").await;
    start(&first, "quiet", "exec sleep 300").await;
    let notify = json!({"url":"https://127.0.0.1:9/secret-path","token":"secret-token-value"});
    job(
        &first,
        json!({"op":"keep","scope":"s","id":"told","notify":notify}),
    )
    .await;
    job(&first, json!({"op":"keep","scope":"s","id":"quiet"})).await;
    for f in ["execd-jobs.json", "execd-jobs.log"] {
        let text = std::fs::read(s.join(f)).unwrap_or_default();
        let text = String::from_utf8_lossy(&text);
        assert!(!text.contains("secret-"), "a secret on disk: {text}");
    }
    for _ in 0..2 {
        first.child.kill().unwrap();
        first.child.wait().unwrap();
        first = Execd::start(&settings, &[]);
        assert_eq!(row(&first, "told").await["notify_lost"], true);
        assert_eq!(row(&first, "quiet").await.get("notify_lost"), None);
    }
    job(
        &first,
        json!({"op":"keep","scope":"s","id":"told","notify":notify}),
    )
    .await;
    assert_eq!(row(&first, "told").await.get("notify_lost"), None);
    job(&first, json!({"op":"wipe","scope":"s","grace_ms":100})).await;
}

/// A ledger that is there and cannot be read is not an empty one: that would kill every job it named.
#[tokio::test]
async fn a_ledger_that_cannot_be_read_stops_the_start() {
    for file in ["execd-jobs.json", "execd-jobs.log"] {
        let state = tempfile::tempdir().unwrap();
        std::fs::create_dir(state.path().join(file)).unwrap();
        let (status, log) = Execd::run_to_exit(
            &[
                ("EXECD_STATE_DIR", state.path().to_str().unwrap()),
                ("EXECD_LISTEN", beyond_test_support::ports::CHILD_LISTEN),
            ],
            &[],
            false,
        );
        assert!(!status.success(), "{file}: {log}");
        assert!(log.contains("cannot read the jobs ledger"), "{file}: {log}");
    }
}

/// The one spool named `mark` under the jobs directory.
fn spool(jobs: &Path, mark: &str) -> PathBuf {
    std::fs::read_dir(jobs)
        .unwrap()
        .flatten()
        .map(|e| e.path().join(mark))
        .find(|p| p.is_dir())
        .expect("the job's spool")
}

/// A recovered job whose spool cannot be opened is not a job that printed nothing.
#[tokio::test]
async fn a_spool_that_cannot_be_opened_after_a_restart_is_a_gap() {
    let state = tempfile::tempdir().unwrap();
    let jobs = tempfile::tempdir().unwrap();
    let s = state.path().join("ledger");
    let settings = [
        ("EXECD_STATE_DIR", s.to_str().unwrap()),
        ("EXECD_JOBS_DIR", jobs.path().to_str().unwrap()),
    ];
    let mut first = Execd::start(&settings, &[]);
    let mark = start(&first, "j", "echo hello").await["mark"]
        .as_str()
        .unwrap()
        .to_string();
    ended(&first, "j").await;
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    let out = spool(jobs.path(), &mark).join("out");
    std::fs::remove_file(&out).unwrap();
    std::fs::create_dir(&out).unwrap();
    let mut second = Execd::start(&settings, &[]);
    let (offset, end, data) = read(&second, "j", 0).await;
    assert!(
        end > 0 && offset == end && data.is_empty(),
        "{offset} {end}"
    );
    assert!(second.log().contains(&mark), "{}", second.log());

    // The stream, the REST route and the log each tell it once.
    let a = post(
        addr(&second),
        &[],
        &json!({"command":"true","job":{"op":"attach","scope":"s","id":"j","offset":0}}),
    )
    .await;
    let frames = a.frames();
    let gaps: Vec<_> = frames.iter().filter_map(|f| f["gap"].as_u64()).collect();
    assert_eq!(gaps, [end], "{frames:?}");
    let rest = Rest::new(addr(&second), None);
    let doc = rest
        .call("GET", "/v1/jobs/j/output?scope=s", &[], b"")
        .await
        .json();
    assert_eq!((&doc["offset"], &doc["end"]), (&json!(end), &json!(end)));
    let doc = rest.call("GET", "/v1/logs?scope=s", &[], b"").await.json();
    let gaps = doc["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "gap")
        .count();
    assert_eq!(gaps, 1, "{doc}");

    second.child.kill().unwrap();
    second.child.wait().unwrap();
    let third = Execd::start(&settings, &[]);
    assert_eq!(read(&third, "j", 0).await, (end, end, Vec::new()));
}

/// A bearer that was handed over and cannot be read is not "no bearer", which on a loopback address
/// would serve every local caller.
#[test]
fn a_bearer_that_cannot_be_read_stops_the_start() {
    let listen = ("EXECD_LISTEN", beyond_test_support::ports::CHILD_LISTEN);
    let (status, log) = Execd::run_to_exit(&[listen, ("EXECD_BEARER_FD", "999")], &[], false);
    assert!(!status.success(), "{log}");
    assert!(log.contains("cannot read the bearer"), "{log}");

    use std::os::unix::ffi::OsStrExt as _;
    let mut child = std::process::Command::new(support::test_bin())
        .env("EXECD_LISTEN", beyond_test_support::ports::CHILD_LISTEN)
        .env("EXECD_BEARER", std::ffi::OsStr::from_bytes(b"\xff"))
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(!status.success());
            break;
        }
        if Instant::now() > deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("execd served with a bearer it could not read");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}
