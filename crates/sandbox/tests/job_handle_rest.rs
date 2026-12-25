//! The rest of the public job handle against the reference endpoint: `hold` (a job that dies with its holder until
//! `keep`), `keep_notify`, and when a job started and ended. The decisions about reaching a job are the client
//! kernel's and are tested with it; these drive the shell around it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use beyond_sandbox::exec::CommandRunner;
use beyond_sandbox::exec_endpoint::HttpExecRunner;
use beyond_sandbox::exec_endpoint::jobs::{JobId, JobNotify, JobScope, JobStatus};
use beyond_sandbox::{Job, Jobs};
use beyond_test_support::exec_mock::{ExecMock, MockOptions};

struct Rig {
    jobs: Jobs,
    _mock: ExecMock,
    _dir: tempfile::TempDir,
}

async fn rig() -> Rig {
    let dir = tempfile::tempdir().unwrap();
    let mock = ExecMock::start_with(dir.path(), MockOptions::default()).await;
    let runner: Arc<dyn CommandRunner> = Arc::new(HttpExecRunner::new(&mock.url).unwrap());
    Rig {
        jobs: Jobs::over(runner).unwrap(),
        _mock: mock,
        _dir: dir,
    }
}

fn scope() -> JobScope {
    JobScope::under("/unused", "rest")
}

async fn read_all(job: &Job) -> String {
    let text = std::sync::Mutex::new(String::new());
    job.output(None, &|c| {
        text.lock()
            .unwrap()
            .push_str(&String::from_utf8_lossy(c.data));
    })
    .await
    .unwrap();
    text.into_inner().unwrap()
}

/// Poll `f` until it gives a value, up to 15 s: wait for the thing, never race it.
async fn until<T, F: AsyncFn() -> Option<T>>(f: F) -> T {
    let stop = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(v) = f().await {
            return v;
        }
        assert!(Instant::now() < stop, "timed out waiting");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

#[tokio::test]
async fn a_held_job_dies_with_its_handle_until_keep_and_keep_releases_it() {
    let r = rig().await;
    let sc = scope();
    let lost_id = JobId::parse("lost").unwrap();
    let kept_id = JobId::parse("kept").unwrap();

    // Not kept: dropping the handle drops the connection, and the sandbox kills the group.
    let lost = r
        .jobs
        .start(&sc, "sh", ["-c", "echo up; sleep 60"])
        .id(lost_id.clone())
        .hold()
        .run()
        .await
        .unwrap();
    assert!(matches!(
        lost.info().await.unwrap().status,
        JobStatus::Running
    ));
    drop(lost);
    let ended = until(|| async {
        let j = r.jobs.get(&sc, &lost_id).await.ok()?;
        match j.info().await.ok()?.status {
            s @ JobStatus::Ended(_) => Some(s),
            _ => None,
        }
    })
    .await;
    assert!(matches!(ended, JobStatus::Ended(_)));

    // Kept: dropping the handle kills nothing, and keep released the held connection.
    let kept = r
        .jobs
        .start(&sc, "sh", ["-c", "echo up; sleep 60"])
        .id(kept_id.clone())
        .hold()
        .run()
        .await
        .unwrap();
    kept.keep(Some(3), "dev", 0).await.unwrap();
    let info = kept.info().await.unwrap();
    assert_eq!((info.kept, info.num), (true, Some(3)));
    drop(kept);
    // The close is processed by the sandbox in well under this; the job must still be there.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let again = r.jobs.get(&sc, &kept_id).await.unwrap();
    assert!(matches!(
        again.info().await.unwrap().status,
        JobStatus::Running
    ));
    again.kill(false).await.unwrap();
}

#[tokio::test]
async fn a_held_job_is_an_ordinary_handle_while_held() {
    let r = rig().await;
    let job = r
        .jobs
        .start(&scope(), "sh", ["-c", "echo held; exit 4"])
        .hold()
        .run()
        .await
        .unwrap();
    assert_eq!(read_all(&job).await, "held\n");
    assert_eq!(job.wait(false).await.unwrap().code(), 4);
    job.keep(None, "", 0).await.unwrap(); // after the end: still fine
}

#[tokio::test]
async fn a_start_that_fails_with_hold_leaves_nothing_held() {
    let r = rig().await;
    let id = JobId::parse("twice").unwrap();
    r.jobs
        .start(&scope(), "true", Vec::<String>::new())
        .id(id.clone())
        .run()
        .await
        .unwrap();
    let e = r
        .jobs
        .start(&scope(), "true", Vec::<String>::new())
        .id(id)
        .hold()
        .run()
        .await
        .unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::AlreadyExists);
}

#[tokio::test]
async fn keep_notify_records_it_and_a_refused_notify_never_says_the_token() {
    let r = rig().await;
    let job = r
        .jobs
        .start(&scope(), "sh", ["-c", "sleep 30"])
        .run()
        .await
        .unwrap();
    let token = "s3cr3t-token-value";
    let refused = job
        .keep_notify(
            1,
            "dev",
            0,
            &JobNotify {
                url: "ftp://example.test/x".into(),
                token: token.into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::InvalidInput);
    assert!(!refused.to_string().contains(token), "{refused}");
    assert_eq!(job.info().await.unwrap().num, None); // the refused keep recorded nothing
    let notify = JobNotify {
        url: "http://127.0.0.1:9/hook".into(),
        token: token.into(),
    };
    assert!(!format!("{notify:?}").contains(token));
    job.keep_notify(1, "dev", 0, &notify).await.unwrap();
    assert_eq!(job.info().await.unwrap().num, Some(1));
    job.kill(false).await.unwrap();
}

#[tokio::test]
async fn info_carries_when_the_job_started_and_ended() {
    let r = rig().await;
    let before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let job = r
        .jobs
        .start(&scope(), "sh", ["-c", "sleep 30"])
        .run()
        .await
        .unwrap();
    let running = job.info().await.unwrap();
    assert_eq!(running.ended, 0);
    assert!(running.started.abs_diff(before) < 5);
    job.kill(false).await.unwrap();
    job.wait(false).await.unwrap();
    let ended = until(|| async {
        let i = job.info().await.ok()?;
        (i.ended > 0).then_some(i)
    })
    .await;
    assert!(ended.ended >= ended.started);
}

/// The README's xterm-style viewer, line for line: the viewer reads until the program has answered `stty size` before it
/// leaves, so what it resizes afterwards cannot race the first answer; the terminal outlives it, and the handle
/// sets its size on the way back.
#[tokio::test]
async fn the_readmes_xterm_style_viewer_waits_for_the_first_answer() {
    use beyond_sandbox::exec_endpoint::jobs::PtySize;
    let r = rig().await;
    let jobs = &r.jobs;
    let scope = scope();
    let size = PtySize::new(80, 24).unwrap();
    // An interactive shell on a terminal.
    let term = jobs
        .start(&scope, "sh", Vec::<String>::new())
        .pty(size)
        .run()
        .await
        .unwrap();
    term.stdin_write(b"stty size\n").await.unwrap();
    // The viewer shows the screen until the program has answered. Dropping `output` detaches; the terminal runs on.
    let shown = std::sync::Mutex::new(Vec::new());
    let answered = tokio::sync::Notify::new();
    let show = |c: beyond_sandbox::Chunk<'_>| {
        let mut s = shown.lock().unwrap();
        s.extend_from_slice(c.data);
        if s.windows(5).any(|w| w == b"24 80") {
            answered.notify_one();
        }
    };
    tokio::select! {
        ended = term.output(None, &show) => { ended.unwrap(); panic!("the terminal ended before it answered"); }
        () = answered.notified() => {}
    }
    // The viewer goes away (a closed tab, a dropped connection); the terminal runs on. It keeps its cursor.
    let cursor = term.cursor();
    // It comes back from the cursor, as the same terminal, and sizes it to its new window.
    let view = jobs.resume(&cursor).await.unwrap().into_pty().ok().unwrap();
    view.resize(120, 40).await.unwrap();
    view.stdin_write(b"stty size; exit\n").await.unwrap();
    let mut screen = Vec::new();
    let screen_sink = std::sync::Mutex::new(&mut screen);
    view.output(None, &|c| {
        screen_sink.lock().unwrap().extend_from_slice(c.data)
    })
    .await
    .unwrap();
    assert!(String::from_utf8_lossy(&shown.lock().unwrap()).contains("24 80"));
    assert!(
        String::from_utf8_lossy(&screen).contains("40 120"),
        "{}",
        String::from_utf8_lossy(&screen)
    );
}

/// The end of a job carries the time `info` reports, and an endpoint that sends none reads as `None`.
#[tokio::test]
async fn the_end_says_when_the_job_ended_as_info_does() {
    let r = rig().await;
    let job = r
        .jobs
        .start(&scope(), "sh", ["-c", "true"])
        .run()
        .await
        .unwrap();
    assert_eq!(job.ended_at(), None, "nothing seen yet");
    job.wait(false).await.unwrap();
    let at = job.ended_at().expect("the final frame's time");
    let info = job.info().await.unwrap();
    assert!(at > 1_000_000_000);
    assert_eq!(at, info.ended);
}

#[tokio::test]
async fn a_write_after_one_that_was_dropped_is_not_lost() {
    let r = rig().await;
    // It does not read for a while, so the first write fills the pipe and waits.
    let job = r
        .jobs
        .start(&scope(), "sh", ["-c", "sleep 1; tail -c 4"])
        .stdin()
        .run()
        .await
        .unwrap();
    let long = vec![b'x'; 128 * 1024];
    let dropped = tokio::time::timeout(
        std::time::Duration::from_millis(300),
        job.stdin_write(&long),
    )
    .await;
    assert!(dropped.is_err(), "the write ended: {dropped:?}");
    job.stdin_write(b"end\n").await.unwrap();
    job.stdin_end().await.unwrap();
    let got = job.collect(None, false).await.unwrap();
    assert_eq!(String::from_utf8_lossy(&got.stdout), "end\n");
}

#[tokio::test]
async fn a_handle_whose_stream_was_taken_is_told_and_takes_it_back() {
    use beyond_sandbox::exec_endpoint::jobs::JobError;
    let r = rig().await;
    let first = r
        .jobs
        .start(&scope(), "cat", Vec::<String>::new())
        .stdin()
        .run()
        .await
        .unwrap();
    first.stdin_write(b"one\n").await.unwrap();
    let second = r.jobs.get(&scope(), first.id()).await.unwrap();
    assert_eq!(second.stdin_position().await.unwrap(), 4);
    second.stdin_write(b"two\n").await.unwrap();
    let e = first.stdin_write(b"never\n").await.unwrap_err();
    assert!(
        matches!(
            JobError::of(&e),
            Some(JobError::StdinTaken {
                landed: 0,
                position: Some(8),
                ..
            })
        ),
        "{e:?}"
    );
    assert_eq!(first.stdin_position().await.unwrap(), 8);
    // Both at once: one handle's writes go out one at a time, and neither is lost.
    let (a, b) = tokio::join!(first.stdin_write(b"three\n"), first.stdin_write(b"four\n"));
    a.unwrap();
    b.unwrap();
    first.stdin_end().await.unwrap();
    let got = first.collect(None, false).await.unwrap();
    assert_eq!(
        String::from_utf8_lossy(&got.stdout),
        "one\ntwo\nthree\nfour\n"
    );
}
