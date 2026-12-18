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
        std::fs::write(&fault, format!("supervise_before_release={}\n", hold.display())).unwrap();
        let me = std::env::current_exe().unwrap();
        let out = std::process::Command::new(me)
            .args(["--exact", "shutdown_counts_a_job_group_once_when_its_supervisor_is_late"])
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
    let server = execd::serve(ports::tokio_listener().await, execd::Options::new(dir.path())).unwrap();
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
