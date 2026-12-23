//! What a read of the logs holds in execd's memory: execd runs in the customer's VM, and they pay for it.
//!
//! ```sh
//! cargo test -p beyond-execd --test logs_memory
//! cargo test -p beyond-execd --test logs_memory --features mut_logs_stalled_reader_holds    # red
//! cargo test -p beyond-execd --test logs_memory --features mut_read_piece_whole             # red
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::json;
use support::Execd;
use support::http::post;
use tokio::io::AsyncWriteExt as _;

const JOBS: usize = 16;
const FOLLOWERS: usize = 32;
/// What all the followers together may add: they add about 7 MiB, and 60 MiB when a stalled reader keeps what
/// it loaded.
const LIMIT_KB: u64 = 16 << 10;
/// And the most they may take on the way, all reading at once: the reads share what they load (`read_piece`).
const PEAK_KB: u64 = 24 << 10;
/// The test's build takes glibc's allocator, which keeps what is freed as timing has it. Made to give every large
/// buffer back when it is freed, what is measured is what is held.
const GIVES_BACK: [(&str, &str); 2] = [
    ("MALLOC_ARENA_MAX", "2"),
    ("MALLOC_MMAP_THRESHOLD_", "16384"),
];

/// execd's anonymous memory, KiB.
fn anonymous_kb(pid: u32) -> u64 {
    let rollup = std::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).unwrap();
    let line = rollup
        .lines()
        .find(|l| l.starts_with("Anonymous:"))
        .unwrap();
    line.split_whitespace().nth(1).unwrap().parse().unwrap()
}

/// Once it has not moved by a MiB for half a second.
async fn settled_kb(pid: u32) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(30);
    let (mut last, mut since) = (anonymous_kb(pid), Instant::now());
    while since.elapsed() < Duration::from_millis(500) {
        assert!(Instant::now() < deadline, "execd's memory never settled");
        tokio::time::sleep(Duration::from_millis(20)).await;
        let now = anonymous_kb(pid);
        if now.abs_diff(last) > 1024 {
            (last, since) = (now, Instant::now());
        }
    }
    anonymous_kb(pid)
}

/// Followers far behind that never read their socket hold a fixed amount each, however many programs there are.
#[tokio::test]
async fn a_follower_that_takes_nothing_lets_go_of_what_it_loaded() {
    let execd = Execd::start(&GIVES_BACK, &[]);
    let a = SocketAddr::V4(execd.addr);
    // 10 MiB of 128-byte lines each, so every ring has lapped, as a busy sandbox's have.
    let script = "awk 'BEGIN{for(i=0;i<81920;i++) printf \"%0127d\\n\", i}'";
    for i in 0..JOBS {
        let job = json!({ "op": "start", "scope": "s", "id": format!("j{i}"), "name": format!("j{i}"), "hold": false });
        let r = post(
            a,
            &[],
            &json!({ "command": "sh", "args": ["-c", script], "job": job }),
        )
        .await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let list = json!({ "command": "true", "job": { "op": "list", "scope": "s" } });
        let rows = post(a, &[], &list).await.json()["jobs"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if rows.iter().filter(|j| j["state"] == "ended").count() == JOBS {
            break;
        }
        assert!(Instant::now() < deadline, "the jobs did not end");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let pid = execd.child.id();
    let before = settled_kb(pid).await;
    // The most they hold on the way there, before any has stalled.
    let done = Arc::new(AtomicBool::new(false));
    let over = done.clone();
    let sampler = std::thread::spawn(move || {
        let mut most = 0;
        while !over.load(Ordering::Relaxed) {
            most = most.max(anonymous_kb(pid));
            std::thread::sleep(Duration::from_millis(1));
        }
        most
    });
    let mut followers = Vec::new();
    for _ in 0..FOLLOWERS {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        let mut s = socket.connect(a).await.unwrap();
        s.write_all(b"GET /v1/logs?scope=s&follow=true&since=1h HTTP/1.1\r\nHost: t\r\n\r\n")
            .await
            .unwrap();
        followers.push(s);
    }
    // Each has begun to answer.
    for s in &followers {
        s.peek(&mut [0]).await.unwrap();
    }
    let after = settled_kb(pid).await;
    done.store(true, Ordering::Relaxed);
    let peak = sampler.join().unwrap().saturating_sub(before);
    eprintln!("peak {peak} KiB, held {} KiB", after.saturating_sub(before));
    assert!(
        peak < PEAK_KB,
        "{FOLLOWERS} followers took {peak} KiB at once"
    );
    assert!(
        after.saturating_sub(before) < LIMIT_KB,
        "{FOLLOWERS} followers added {} KiB (from {before} to {after})",
        after.saturating_sub(before)
    );
}
