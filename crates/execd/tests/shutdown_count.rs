//! A shutdown counts each ended group once, however late a job's supervisor leaves the group set.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::time::Duration;

use beyond_test_support::ports;
use serde_json::json;
use support::http::post;

/// The supervisor of an ended job is parked before it leaves the group set (the order a loaded host
/// produces by chance), so the shutdown sees the job's group both ended by `stop_all` and still
/// registered: it must count one group, not two.
#[tokio::test]
async fn shutdown_counts_a_job_group_once_when_its_supervisor_is_late() {
    let dir = tempfile::tempdir().unwrap();
    let hold = dir.path().join("hold");
    if std::env::var_os("EXECD_TEST_FAULT").is_none() {
        // The fault file is read once per process, from the environment: run this test again in a
        // child that has it.
        std::fs::write(&hold, "").unwrap();
        let fault = dir.path().join("fault");
        std::fs::write(
            &fault,
            format!("supervise_before_release={}\n", hold.display()),
        )
        .unwrap();
        let me = std::env::current_exe().unwrap();
        let out = std::process::Command::new(me)
            .args([
                "--exact",
                "shutdown_counts_a_job_group_once_when_its_supervisor_is_late",
            ])
            .env("EXECD_TEST_FAULT", &fault)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    let hold = std::fs::read_to_string(std::env::var_os("EXECD_TEST_FAULT").unwrap())
        .unwrap()
        .trim()
        .split_once('=')
        .map(|(_, p)| std::path::PathBuf::from(p))
        .unwrap();
    let server = execd::serve(
        ports::tokio_listener().await,
        execd::Options::new(dir.path()),
    )
    .unwrap();
    let addr = server.local_addr();
    let pidfile = dir.path().join("job.pid");
    let script = format!("echo $$ > {}; exec sleep 300", pidfile.display());
    let mut req = json!({ "command": "sh", "args": ["-c", script], "timeout_ms": 30_000 });
    req["job"] = json!({ "op": "start", "scope": "s", "id": "ab", "hold": false, "label": "t" });
    assert_eq!(post(addr, &[], &req).await.status, 200);
    while std::fs::read_to_string(&pidfile).map_or(true, |s| s.trim().is_empty()) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(server.shutdown().await, 1);
    std::fs::remove_file(&hold).unwrap();
}

/// A job still spawning when the server stops owes a stop (S1), and the connections that held its start are
/// dropped with the server: its spawn will never come, so the row is taken out and the shutdown does not wait for
/// it (a shutdown that waited out the owed stop's bound would be a hang), and nothing of it runs.
#[tokio::test]
async fn a_shutdown_does_not_wait_for_a_start_that_can_no_longer_spawn() {
    let dir = tempfile::tempdir().unwrap();
    let hold = dir.path().join("hold");
    if std::env::var_os("EXECD_TEST_FAULT").is_none() {
        std::fs::write(&hold, "").unwrap();
        let fault = dir.path().join("fault");
        std::fs::write(&fault, format!("start_before_spawn={}\n", hold.display())).unwrap();
        let me = std::env::current_exe().unwrap();
        let out = std::process::Command::new(me)
            .args([
                "--exact",
                "a_shutdown_does_not_wait_for_a_start_that_can_no_longer_spawn",
            ])
            .env("EXECD_TEST_FAULT", &fault)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    let hold = std::fs::read_to_string(std::env::var_os("EXECD_TEST_FAULT").unwrap())
        .unwrap()
        .trim()
        .split_once('=')
        .map(|(_, p)| std::path::PathBuf::from(p))
        .unwrap();
    let server = execd::serve(
        ports::tokio_listener().await,
        execd::Options::new(dir.path()),
    )
    .unwrap();
    let addr = server.local_addr();
    let mut req =
        json!({ "command": "sh", "args": ["-c", "exec sleep 31415"], "timeout_ms": 30_000 });
    req["job"] = json!({ "op": "start", "scope": "s", "id": "ab", "hold": false, "label": "t" });
    let starting = tokio::spawn(async move { post(addr, &[], &req).await });
    let parked = hold.with_extension("parked");
    while !parked.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::timeout(Duration::from_secs(5), server.shutdown())
        .await
        .expect("the shutdown waited for a start that can no longer spawn");
    std::fs::remove_file(&hold).unwrap();
    let _ = starting.await;
    // No process of the job is left: nothing on the host runs `sleep 31415`.
    let live = || {
        std::fs::read_dir("/proc").unwrap().flatten().any(|e| {
            let zombie = std::fs::read_to_string(e.path().join("stat")).is_ok_and(|s| {
                s.rsplit(')')
                    .next()
                    .is_some_and(|r| r.trim_start().starts_with('Z'))
            });
            !zombie
                && std::fs::read(e.path().join("cmdline"))
                    .is_ok_and(|c| String::from_utf8_lossy(&c).contains("31415"))
                && e.file_name()
                    .to_string_lossy()
                    .bytes()
                    .all(|b| b.is_ascii_digit())
                && e.file_name().to_string_lossy() != std::process::id().to_string()
        })
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while live() {
        assert!(
            std::time::Instant::now() < deadline,
            "a job outlived the shutdown"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
