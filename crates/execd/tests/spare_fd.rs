//! The descriptors an idle execd holds are all open by the time `serve` returns. The accept loop's
//! spare (`/dev/null`, for shedding at `EMFILE`) used to be opened by the spawned accept task, on
//! its first poll: a reader of `/proc/<pid>/fd` just after start-up (the tests' `Baseline`) could
//! see the count rise by one afterwards, which read as a leak ("16 open fds, was 15").
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use beyond_test_support::ports;

fn open_fds() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

/// A current-thread runtime does not poll the spawned accept task until this test awaits, so the
/// count right after `serve` is what the caller sees at the earliest; it must be final.
#[tokio::test(flavor = "current_thread")]
async fn serve_has_opened_every_descriptor_it_will_hold_idle_when_it_returns() {
    let dir = tempfile::tempdir().unwrap();
    let listener = ports::tokio_listener().await;
    let before = open_fds();
    let server = execd::serve(listener, execd::Options::new(dir.path())).unwrap();
    let at_return = open_fds();
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        open_fds(),
        at_return,
        "a descriptor was opened after serve returned (it was {before} before serve)"
    );
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}
