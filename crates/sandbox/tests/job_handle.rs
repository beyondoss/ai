//! The Rust SDK's job handle against a scripted endpoint that sends the mark frames
//! (`started{mark}`, `attached{mark,from}`): what it asks for after a cut, what it hands the sink, and
//! that it never gives up on a front that is down. Every decision is the client kernel's
//! (`job_client::step`); these tests drive the shell around it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::{Arc, Mutex};

use beyond_sandbox::exec_endpoint::HttpExecRunner;
use beyond_sandbox::exec_endpoint::jobs::{
    JobEnd, JobError, JobEvent, JobId, JobScope, JobSpec, PtySize, SandboxJobs, StdinWrite,
    TermSize,
};
use beyond_sandbox::exec_endpoint::jobs_native::NativeJobs;
use beyond_test_support::job_front::{JobFront, Reply, Script};
use serde_json::Value;

/// E2B's answer for a sandbox it no longer has (captured from a deleted VM), for this endpoint's sandbox.
const E2B_GONE: &str = r#"{"sandboxId":"abc123","message":"The sandbox was not found","code":502}"#;

const MARK: &str = "00ff00ff00ff00ff1a";

fn b64(s: &str) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(s)
}

fn out(s: &str) -> String {
    format!(r#"{{"stdout":"{}"}}"#, b64(s))
}

fn started() -> String {
    format!(r#"{{"started":4242,"mark":"{MARK}","stdin":false,"key":"k"}}"#)
}

fn attached(from: u64) -> String {
    format!(r#"{{"attached":{{"mark":"{MARK}","from":{from}}}}}"#)
}

fn spec() -> JobSpec {
    JobSpec {
        pty: None,
        idempotency_key: Some("k".into()),
        program: "sh".into(),
        args: vec!["-c".into(), "true".into()],
        cwd: None,
        label: "t".into(),
        env: Vec::new(),
        stdin_open: false,
    }
}

#[derive(Default)]
struct Sink(Mutex<Vec<String>>);

impl Sink {
    fn on(&self, e: JobEvent<'_>) {
        let line = match e {
            JobEvent::Started(..) => "started".to_string(),
            JobEvent::Attached { .. } => "attached".to_string(),
            JobEvent::At(_) => return,
            JobEvent::Output(b, _) => format!("out:{}", String::from_utf8_lossy(b)),
            JobEvent::Gap(n) => format!("gap:{n}"),
            JobEvent::ShellExit(c) => format!("shell:{c}"),
            JobEvent::Ended(_) => return,
        };
        self.0.lock().unwrap().push(line);
    }
    fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

async fn run(front: &JobFront, div: u64) -> (std::io::Result<JobEnd>, Vec<String>) {
    // The endpoint's URL names the sandbox, as E2B's does (`https://8081-<id>.e2b.app/exec`).
    let runner = HttpExecRunner::new(&front.url)
        .unwrap()
        .with_sandbox_id("abc123")
        .with_time_divisor(div);
    let jobs = NativeJobs::over(&runner);
    let sink = Sink::default();
    let r = jobs
        .run_held(
            &JobScope::named("s1").unwrap(),
            &JobId::parse("j1").unwrap(),
            &spec(),
            &|e| sink.on(e),
        )
        .await;
    (r, sink.lines())
}

fn script(f: impl Fn(usize, &Value) -> Reply + Send + Sync + 'static) -> Script {
    Arc::new(f)
}

#[tokio::test]
async fn a_cut_stream_is_reattached_at_its_offset_with_its_mark() {
    let front = JobFront::start(script(|i, _| match i {
        0 => Reply::Stream(vec![started(), out("hello")]),
        _ => Reply::Stream(vec![attached(5), out("world"), r#"{"exit_code":0}"#.into()]),
    }))
    .await;
    let (r, lines) = run(&front, 1000).await;
    assert_eq!(r.unwrap(), JobEnd::Exit(0));
    assert_eq!(lines, ["started", "out:hello", "out:world"]);
    let seen = front.seen.lock().unwrap();
    assert_eq!(seen[1]["op"], "attach");
    assert_eq!(seen[1]["offset"], 5);
    assert_eq!(seen[1]["mark"], MARK);
}

#[tokio::test]
async fn bytes_the_endpoint_no_longer_holds_are_a_gap_before_the_next_output() {
    let front = JobFront::start(script(|i, _| match i {
        0 => Reply::Stream(vec![started(), out("hello")]),
        _ => Reply::Stream(vec![attached(8), out("x"), r#"{"exit_code":3}"#.into()]),
    }))
    .await;
    let (r, lines) = run(&front, 1000).await;
    assert_eq!(r.unwrap(), JobEnd::Exit(3));
    assert_eq!(lines, ["started", "out:hello", "gap:3", "out:x"]);
}

#[tokio::test]
async fn a_start_lost_before_its_echo_is_sent_again_with_the_same_key() {
    let front = JobFront::start(script(|i, _| match i {
        0 => Reply::Stream(vec![]),
        _ => Reply::Stream(vec![started(), out("a"), r#"{"exit_code":0}"#.into()]),
    }))
    .await;
    let (r, lines) = run(&front, 1000).await;
    assert_eq!(r.unwrap(), JobEnd::Exit(0));
    assert_eq!(lines, ["started", "out:a"]);
    let seen = front.seen.lock().unwrap();
    assert_eq!(seen[0]["op"], "start");
    assert_eq!(seen[1]["op"], "start");
    assert_eq!(seen[0]["idempotency_key"], seen[1]["idempotency_key"]);
    assert_eq!(seen[0]["idempotency_key"], "k");
}

#[tokio::test]
async fn an_endpoint_that_sends_no_mark_is_refused_not_trusted() {
    let front = JobFront::start(script(|_, _| {
        Reply::Stream(vec![
            r#"{"started":4242,"stdin":false,"key":"k"}"#.into(),
            out("x"),
        ])
    }))
    .await;
    let (r, lines) = run(&front, 1000).await;
    let e = r.unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::Unsupported, "{e}");
    assert!(lines.is_empty());
}

#[tokio::test]
async fn a_job_that_is_gone_is_not_retried() {
    let front = JobFront::start(script(|i, _| match i {
        0 => Reply::Stream(vec![started(), out("hello")]),
        _ => Reply::Status(404, "no such job".into()),
    }))
    .await;
    let (r, _) = run(&front, 1000).await;
    let e = r.unwrap_err();
    assert!(
        matches!(JobError::of(&e), Some(JobError::Gone { .. })),
        "{e}"
    );
    assert_eq!(front.seen.lock().unwrap().len(), 2);
}

/// The front is down for far longer than three minutes (about twenty on the handle's clock, which a
/// test runs 2000 times faster) and the command's output and end still arrive.
#[tokio::test]
async fn a_front_that_is_down_for_minutes_does_not_end_the_handle() {
    let front = JobFront::start(script(|i, _| match i {
        0 => Reply::Stream(vec![started(), out("hello")]),
        1..=60 => Reply::Down,
        _ => Reply::Stream(vec![attached(5), out("world"), r#"{"exit_code":0}"#.into()]),
    }))
    .await;
    let (r, lines) = run(&front, 2000).await;
    assert_eq!(r.unwrap(), JobEnd::Exit(0));
    assert_eq!(lines, ["started", "out:hello", "out:world"]);
}

/// The backend, which is up, says the sandbox is not there (E2B: a 502 whose body says so): that is
/// the one answer that ends a handle for an unreachable sandbox, on its first sight.
#[tokio::test]
async fn an_answer_that_the_sandbox_is_gone_ends_the_handle_at_once() {
    let front = JobFront::start(script(|i, _| match i {
        0 => Reply::Stream(vec![started(), out("hello")]),
        _ => Reply::Status(502, E2B_GONE.into()),
    }))
    .await;
    let (r, lines) = run(&front, 1000).await;
    let e = r.unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::NotFound, "{e}");
    assert!(e.to_string().contains("sandbox no longer exists"), "{e}");
    // A typed condition, as the other SDKs' `SandboxGoneError`: not a job that is gone.
    assert!(
        matches!(JobError::of(&e), Some(JobError::SandboxGone { .. })),
        "{e}"
    );
    assert_eq!(JobError::of(&e).unwrap().code(), "sandbox_gone");
    assert_eq!(lines, ["started", "out:hello"]);
    assert_eq!(front.seen.lock().unwrap().len(), 2, "never asked again");
}

/// A 502 that does not say so is a busy front, however many times it comes: the handle waits.
#[tokio::test]
async fn a_bare_502_is_a_busy_front_not_a_gone_sandbox() {
    let front = JobFront::start(script(|i, _| match i {
        0 => Reply::Stream(vec![started(), out("hello")]),
        1..=30 => Reply::Status(502, "bad gateway".into()),
        _ => Reply::Stream(vec![attached(5), out("world"), r#"{"exit_code":0}"#.into()]),
    }))
    .await;
    let (r, lines) = run(&front, 2000).await;
    assert_eq!(r.unwrap(), JobEnd::Exit(0));
    assert_eq!(lines, ["started", "out:hello", "out:world"]);
}

/// The front is down but the sandbox is alive: a proxy answers 502 with some other body, or with E2B's
/// shape about another sandbox. Either is a busy front, however many times it comes.
#[tokio::test]
async fn a_502_that_is_not_the_backends_gone_answer_keeps_the_handle_waiting() {
    let front = JobFront::start(script(|i, _| match i {
        0 => Reply::Stream(vec![started(), out("hello")]),
        1..=20 => Reply::Status(502, r#"{"message":"upstream connect error"}"#.into()),
        21..=40 => Reply::Status(
            502,
            r#"{"sandboxId":"other","message":"The sandbox was not found","code":502}"#.into(),
        ),
        _ => Reply::Stream(vec![attached(5), out("world"), r#"{"exit_code":0}"#.into()]),
    }))
    .await;
    let (r, lines) = run(&front, 2000).await;
    assert_eq!(r.unwrap(), JobEnd::Exit(0));
    assert_eq!(lines, ["started", "out:hello", "out:world"]);
}

/// Beyond's front says a session has ended with a 401 whose code says so: the job's sandbox is gone. A
/// 401 without it is a refused credential, which also ends the handle, as `Auth`.
#[tokio::test]
async fn a_session_that_has_ended_ends_the_handle_as_gone() {
    let front = JobFront::start(script(|i, _| match i {
        0 => Reply::Stream(vec![started(), out("hello")]),
        _ => Reply::Status(
            401,
            r#"{"code":"session_ended","message":"session ended"}"#.into(),
        ),
    }))
    .await;
    let (r, _) = run(&front, 1000).await;
    let e = r.unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::NotFound, "{e}");
    assert!(e.to_string().contains("session has ended"), "{e}");
    assert!(
        matches!(JobError::of(&e), Some(JobError::SessionEnded { .. })),
        "{e}"
    );
}

/// A stdin write against the scripted endpoint: the job ops the shell sent, in order, with each write's
/// position and bytes.
async fn write(
    front: &JobFront,
    at: u64,
    data: &[u8],
    eof: bool,
) -> std::io::Result<beyond_sandbox::exec_endpoint::jobs::StdinWritten> {
    let runner = HttpExecRunner::new(&front.url)
        .unwrap()
        .with_sandbox_id("abc123")
        .with_time_divisor(1000);
    NativeJobs::over(&runner)
        .write_stdin(
            &JobScope::named("s1").unwrap(),
            &JobId::parse("j1").unwrap(),
            StdinWrite {
                eof,
                ..StdinWrite::at(at, data)
            },
        )
        .await
}

fn sent(front: &JobFront) -> Vec<(u64, String)> {
    use base64::Engine as _;
    front
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter(|j| j["op"] == "write")
        .map(|j| {
            let data = base64::engine::general_purpose::STANDARD
                .decode(j["data"].as_str().unwrap())
                .unwrap();
            (j["at"].as_u64().unwrap(), String::from_utf8(data).unwrap())
        })
        .collect()
}

#[tokio::test]
async fn a_busy_answer_a_cut_and_a_short_write_are_waited_out_and_the_same_position_sent_again() {
    let front = JobFront::start(script(|i, _| match i {
        0 => Reply::Status(429, r#"{"error":"too many writes wait"}"#.into()),
        1 => Reply::Down,
        // The endpoint takes two bytes of the request, then the rest.
        2 => Reply::Stream(vec![r#"{"written":7}"#.into()]),
        _ => Reply::Stream(vec![r#"{"written":9}"#.into()]),
    }))
    .await;
    let w = write(&front, 5, b"abcd", true).await.unwrap();
    assert_eq!((w.written, w.closed), (9, false));
    assert_eq!(
        sent(&front),
        [
            (5, "abcd".to_string()),
            (5, "abcd".to_string()),
            (5, "abcd".to_string()),
            (7, "cd".to_string())
        ]
    );
}

#[tokio::test]
async fn a_stdin_write_the_job_cannot_take_ends_with_the_kernels_condition() {
    use beyond_sandbox::exec_endpoint::jobs::StdinClosedReason::{Closed, HungUp, NeverOpened};
    let refused = |status: u16, body: &'static str| async move {
        let front = JobFront::start(script(move |_, _| Reply::Status(status, body.into()))).await;
        let e = write(&front, 0, b"x", false).await.unwrap_err();
        // Refused once: nothing was sent again.
        assert_eq!(sent(&front).len(), 1);
        e
    };
    let never = refused(409, r#"{"error":"the job has no stdin"}"#).await;
    assert!(matches!(
        JobError::of(&never),
        Some(JobError::StdinClosed {
            reason: NeverOpened,
            ..
        })
    ));
    let closed = refused(409, r#"{"error":"stdin is closed","written":7}"#).await;
    assert!(matches!(
        JobError::of(&closed),
        Some(JobError::StdinClosed { reason: Closed, .. })
    ));
    let hung = refused(409, r#"{"error":"the terminal hung up","written":4}"#).await;
    assert!(matches!(
        JobError::of(&hung),
        Some(JobError::StdinClosed { reason: HungUp, .. })
    ));
    let gap = refused(409, r#"{"error":"gap","written":2}"#).await;
    assert!(matches!(
        JobError::of(&gap),
        Some(JobError::StdinGap { .. })
    ));
    let gone = refused(404, r#"{"error":"no such job"}"#).await;
    assert!(matches!(JobError::of(&gone), Some(JobError::Gone { .. })));
    let big = refused(413, r#"{"error":"too large"}"#).await;
    assert_eq!(big.kind(), std::io::ErrorKind::InvalidInput, "{big}");
}

#[tokio::test]
async fn a_write_over_the_limit_is_refused_before_anything_is_sent() {
    let front = JobFront::start(script(|_, _| {
        Reply::Stream(vec![r#"{"written":0}"#.into()])
    }))
    .await;
    let e = write(&front, 0, &vec![0u8; 128 * 1024 + 1], false)
        .await
        .unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::InvalidInput, "{e}");
    assert!(sent(&front).is_empty());
}

async fn kept(
    front: &JobFront,
    spec: &JobSpec,
) -> std::io::Result<beyond_sandbox::exec_endpoint::jobs::Started> {
    let runner = HttpExecRunner::new(&front.url)
        .unwrap()
        .with_sandbox_id("abc123")
        .with_time_divisor(1000);
    NativeJobs::over(&runner)
        .start_kept(
            &JobScope::named("s1").unwrap(),
            &JobId::parse("j1").unwrap(),
            spec,
        )
        .await
}

#[tokio::test]
async fn a_kept_start_that_nothing_answered_is_an_error_after_one_send() {
    let front = JobFront::start(script(|_, _| Reply::Down)).await;
    let e = kept(&front, &spec()).await.unwrap_err();
    assert_ne!(e.kind(), std::io::ErrorKind::Unsupported, "{e}");
    let seen = front.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0]["op"], "start");
    assert_eq!(seen[0]["hold"], false);
}

#[tokio::test]
async fn a_kept_start_the_endpoint_answered_is_told_its_mark() {
    let front = JobFront::start(script(|_, _| Reply::Stream(vec![started()]))).await;
    let s = kept(&front, &spec()).await.unwrap();
    assert_eq!((s.pgid, s.mark.as_str()), (4242, MARK));
}

#[tokio::test]
async fn a_kept_start_whose_echo_is_refused_is_stopped() {
    // The echo says no key was kept: the endpoint predates start keys. The job it started is killed.
    let front = JobFront::start(script(|_, job| match job["op"].as_str() {
        Some("start") => Reply::Stream(vec![format!(r#"{{"started":4242,"mark":"{MARK}"}}"#)]),
        _ => Reply::Stream(vec![r#"{"survivors":[]}"#.into()]),
    }))
    .await;
    let e = kept(&front, &spec()).await.unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::Unsupported, "{e}");
    let seen = front.seen.lock().unwrap();
    assert_eq!(seen.last().unwrap()["op"], "kill");
    assert_eq!(seen.last().unwrap()["remove"], true);
}

#[tokio::test]
async fn a_kept_start_that_asked_for_stdin_is_refused_when_the_echo_says_it_was_not_opened() {
    let front = JobFront::start(script(|_, job| match job["op"].as_str() {
        Some("start") => Reply::Stream(vec![started()]),
        _ => Reply::Stream(vec![r#"{"survivors":[]}"#.into()]),
    }))
    .await;
    let mut s = spec();
    s.stdin_open = true;
    let e = kept(&front, &s).await.unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::Unsupported, "{e}");
    assert_eq!(front.seen.lock().unwrap().last().unwrap()["op"], "kill");
}

/// A terminal handle's stream sends the handle's latest size after every attach, before it delivers the output
/// that follows, and a size set while the stream was down is the one it sends (the kernel's `ResizeOnOpen`).
#[tokio::test]
async fn a_terminal_stream_sends_the_handles_latest_size_after_every_attach_before_any_output() {
    let log: Arc<Mutex<Vec<String>>> = Arc::default();
    let term = Arc::new(TermSize::new(PtySize::new(80, 24)));
    let (l, t) = (log.clone(), term.clone());
    let front = JobFront::start(script(move |i, job| {
        let op = job["op"].as_str().unwrap_or_default();
        match op {
            "resize" => {
                l.lock()
                    .unwrap()
                    .push(format!("resize {}x{}", job["cols"], job["rows"]));
                Reply::Stream(vec![format!(
                    r#"{{"cols":{},"rows":{}}}"#,
                    job["cols"], job["rows"]
                )])
            }
            _ if i == 0 => {
                l.lock().unwrap().push("attach".into());
                // The consumer resizes while the stream is being cut.
                t.set(PtySize::new(120, 40).unwrap());
                Reply::Stream(vec![attached(0), out("a")])
            }
            _ => {
                l.lock().unwrap().push("attach".into());
                Reply::Stream(vec![attached(1), out("b"), r#"{"exit_code":0}"#.into()])
            }
        }
    }))
    .await;
    let runner = HttpExecRunner::new(&front.url)
        .unwrap()
        .with_sandbox_id("abc123")
        .with_time_divisor(1000);
    let jobs = NativeJobs::over(&runner);
    let seen = log.clone();
    let sink = move |e: JobEvent<'_>| {
        if let JobEvent::Output(b, _) = e {
            seen.lock()
                .unwrap()
                .push(format!("out:{}", String::from_utf8_lossy(b)));
        }
    };
    let end = jobs
        .follow_marked(
            &JobScope::named("s").unwrap(),
            &JobId::parse("aa").unwrap(),
            0,
            Some(MARK),
            true,
            false,
            Some(&term),
            &sink,
        )
        .await
        .unwrap();
    assert_eq!(end, JobEnd::Exit(0));
    assert_eq!(
        *log.lock().unwrap(),
        [
            "attach",
            "resize 80x24",
            "out:a",
            "attach",
            "resize 120x40",
            "out:b"
        ]
    );
}

/// A stream with no terminal sends no size, whatever the consumer does.
#[tokio::test]
async fn a_stream_that_is_not_on_a_terminal_never_sends_a_size() {
    let front = JobFront::start(script(|i, _| match i {
        0 => Reply::Stream(vec![attached(0), out("a")]),
        _ => Reply::Stream(vec![attached(1), out("b"), r#"{"exit_code":0}"#.into()]),
    }))
    .await;
    let runner = HttpExecRunner::new(&front.url)
        .unwrap()
        .with_sandbox_id("abc123")
        .with_time_divisor(1000);
    let end = NativeJobs::over(&runner)
        .follow_marked(
            &JobScope::named("s").unwrap(),
            &JobId::parse("aa").unwrap(),
            0,
            Some(MARK),
            true,
            false,
            None,
            &|_| {},
        )
        .await
        .unwrap();
    assert_eq!(end, JobEnd::Exit(0));
    assert!(
        front
            .seen
            .lock()
            .unwrap()
            .iter()
            .all(|j| j["op"] == "attach")
    );
}
