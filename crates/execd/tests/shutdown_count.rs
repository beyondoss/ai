//! A shutdown counts each ended group once, however late a job's supervisor leaves the group set.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::time::Duration;

use beyond_test_support::ports;
use serde_json::json;
use support::http::post;
use support::points::Points;

/// Run the test `name` again in a process of its own whose execd has a director, and say whether this is that
/// process: its director's socket if so, else the child's outcome is asserted here.
fn in_a_process_with_points(name: &str) -> Option<Points> {
    if let Some(socket) = std::env::var_os(execd::__points::ENV) {
        return Some(Points::at(socket.into()));
    }
    let dir = tempfile::tempdir().unwrap();
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name])
        .env(execd::__points::ENV, dir.path().join("points"))
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    None
}

/// The supervisor of an ended job is parked before it leaves the group set (the order a loaded host
/// produces by chance), so the shutdown sees the job's group both ended by `stop_all` and still
/// registered: it must count one group, not two.
#[tokio::test]
async fn shutdown_counts_a_job_group_once_when_its_supervisor_is_late() {
    let Some(points) =
        in_a_process_with_points("shutdown_counts_a_job_group_once_when_its_supervisor_is_late")
    else {
        return;
    };
    points.hold("end.release");
    let dir = tempfile::tempdir().unwrap();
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
    let _: u32 = support::number_in(&pidfile).await;
    assert_eq!(
        server
            .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
            .await,
        1
    );
    points.release("end.release");
}

/// A job still spawning when the server stops owes a stop (S1), and the connections that held its start are
/// dropped with the server: its spawn will never come, so the row is taken out and the shutdown does not wait for
/// it (a shutdown that waited out the owed stop's bound would be a hang), and nothing of it runs.
#[tokio::test]
async fn a_shutdown_does_not_wait_for_a_start_that_can_no_longer_spawn() {
    let Some(points) =
        in_a_process_with_points("a_shutdown_does_not_wait_for_a_start_that_can_no_longer_spawn")
    else {
        return;
    };
    points.hold("start.before_spawn");
    let dir = tempfile::tempdir().unwrap();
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
    points.reached("start.before_spawn", 1).await;
    tokio::time::timeout(
        Duration::from_secs(5),
        server.shutdown(std::time::Instant::now() + execd::STOP_DEADLINE),
    )
    .await
    .expect("the shutdown waited for a start that can no longer spawn");
    points.release("start.before_spawn");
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
