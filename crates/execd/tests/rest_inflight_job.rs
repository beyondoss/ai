//! An operation handed to a job stays in flight until the job ends, not until its handler does (RT5).
//!
//! A client that leaves after its last byte drops the handler while the job it started has yet to run. The
//! request's own count ends with the handler; the job's must not, or `retire` answers idle and the host deletes
//! the server under a write that then lands, or is torn. Each test holds the blocking pool, so the job cannot
//! start, sends a whole request, drops the client, and asks `retire`: busy until the job has run, idle after.
//! `Activity::in_flight` is the same count.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use beyond_test_support::ports;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn post(port: u16, body: &Value) -> String {
    let body = body.to_string();
    let mut socket = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let wire = format!(
        "POST / HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(wire.as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    response
}

async fn retire(port: u16) -> Value {
    let response = post(
        port,
        &json!({"command": "true", "job": {"op": "retire", "lease_ms": 30000}}),
    )
    .await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
}

/// Run `scenario` on a runtime whose one blocking thread is held until the scenario sends on `release`
/// (or fails, which drops it). `scenario` gets the server, its port, a scratch directory and `release`.
fn with_held_pool<F, Fut>(scenario: F)
where
    F: FnOnce(execd::Handle, u16, std::path::PathBuf, std::sync::mpsc::Sender<()>) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let (release, worker) = std::sync::mpsc::channel::<()>();
    let worker = std::sync::Mutex::new(worker);
    // A current-thread runtime starts no async workers: only the blocking pool needs a thread, and it has one.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .on_thread_start(move || {
            let _ = worker.lock().unwrap().recv_timeout(Duration::from_secs(25));
        })
        .build()
        .unwrap();
    runtime.block_on(async move {
        tokio::time::timeout(Duration::from_secs(20), async move {
            let work = tempfile::tempdir().unwrap();
            let listener = ports::tokio_listener().await;
            let port = listener.local_addr().unwrap().port();
            let mut opts = execd::Options::new(work.path());
            opts.authorizer = Some(Arc::new(|headers| {
                headers["authorization"] == "Bearer test"
            }));
            let service = execd::serve(listener, opts).unwrap();
            let dir = work.path().to_path_buf();
            scenario(service, port, dir, release).await;
        })
        .await
        .unwrap();
    });
}

/// Send `request` whole, let the handler take it, drop the client, and wait for the handler to go.
async fn send_and_leave(service: &execd::Handle, port: u16, request: &[u8]) {
    let mut socket = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    socket.write_all(request).await.unwrap();
    while service.activity().in_flight == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(socket);
    // Without the fix the count reaches zero as the handler goes; with it, the job's holds it.
    let until = Instant::now() + Duration::from_millis(600);
    while service.activity().in_flight > 0 && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn assert_busy(port: u16, what: &str) {
    let busy = retire(port).await;
    assert_eq!(
        busy["idle"], false,
        "retire answers idle under {what} that has not landed: {busy}"
    );
    assert!(busy["work"].as_u64().unwrap() >= 1, "{busy}");
}

/// The blocking pool is FIFO with one worker: once this runs, every job queued before it has.
async fn drain_pool() {
    tokio::task::spawn_blocking(|| ()).await.unwrap();
}

async fn assert_idle_soon(service: &execd::Handle, port: u16) {
    let until = Instant::now() + Duration::from_secs(10);
    while service.activity().in_flight > 0 {
        assert!(Instant::now() < until, "the job's count was never released");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(retire(port).await["idle"], true);
}

#[test]
fn a_file_write_whose_client_leaves_after_the_body_counts_until_it_commits() {
    with_held_pool(|service, port, dir, release| async move {
        let target = dir.join("delayed");
        let put = format!(
            "PUT /v1/files?path={} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test\r\nContent-Type: application/octet-stream\r\nContent-Length: 4\r\n\r\ndone",
            target.display()
        );
        send_and_leave(&service, port, put.as_bytes()).await;
        assert!(!target.exists());
        assert_busy(port, "a write").await;

        release.send(()).unwrap();
        drain_pool().await;
        assert_eq!(std::fs::read(&target).unwrap(), b"done");
        assert_idle_soon(&service, port).await;
        service
            .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
            .await;
    });
}

#[test]
fn a_file_delete_whose_client_leaves_counts_until_it_is_done() {
    with_held_pool(|service, port, dir, release| async move {
        let target = dir.join("doomed");
        std::fs::write(&target, b"x").unwrap();
        let delete = format!(
            "DELETE /v1/files?path={} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test\r\n\r\n",
            target.display()
        );
        send_and_leave(&service, port, delete.as_bytes()).await;
        assert!(target.exists());
        assert_busy(port, "a delete").await;

        release.send(()).unwrap();
        drain_pool().await;
        assert!(!target.exists());
        assert_idle_soon(&service, port).await;
        service
            .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
            .await;
    });
}

/// The upload is claimed and staging when the pool is taken, so what the client leaves behind is its removal.
#[test]
fn an_archive_upload_whose_client_leaves_counts_until_its_stage_is_gone() {
    with_held_pool(|service, port, dir, release| async move {
        release.send(()).unwrap();
        let src = dir.join("src");
        std::fs::create_dir(&src).unwrap();
        std::fs::write(src.join("a"), b"a").unwrap();
        let tar = std::process::Command::new("tar")
            .args(["-cf", "-", "-C"])
            .arg(&src)
            .arg("a")
            .output()
            .unwrap()
            .stdout;
        let target = dir.join("untarred");
        let head = format!(
            "PUT /v1/files/archive?path={} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test\r\nContent-Type: application/x-tar\r\nContent-Length: {}\r\n\r\n",
            target.display(),
            tar.len()
        );
        let staged = || {
            std::fs::read_dir(&dir)
                .unwrap()
                .flatten()
                .any(|e| e.file_name().to_string_lossy().starts_with(".upload-"))
        };
        let mut socket = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        socket.write_all(head.as_bytes()).await.unwrap();
        socket.write_all(&tar[..512]).await.unwrap();
        while !staged() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (free, taken) = std::sync::mpsc::channel::<()>();
        let holder = tokio::task::spawn_blocking(move || {
            let _ = taken.recv_timeout(Duration::from_secs(15));
        });
        socket.write_all(&tar[512..]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(socket);
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(staged());
        assert_busy(port, "an archive upload").await;

        free.send(()).unwrap();
        holder.await.unwrap();
        drain_pool().await;
        assert_idle_soon(&service, port).await;
        assert!(!staged() && !target.exists());
        service
            .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
            .await;
    });
}
