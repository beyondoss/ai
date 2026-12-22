//! Which peers execd drops: one that is gone without a FIN, within a few heartbeats; one that is there and takes
//! nothing, at the idle bound; never one that pauses, or takes a little. Embedded, with a one-second heartbeat.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use http_body_util::{BodyExt as _, Full};
use hyper::body::Bytes;
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::{Value, json};
use support::points::Points;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const HEARTBEAT: Duration = Duration::from_secs(1);
/// Far past the two heartbeats a vanished peer gets.
const PAUSE: Duration = Duration::from_secs(8);
/// More than the two ends' socket buffers take, so that a reader that stops closes its window.
const BIG: usize = 8 << 20;

struct Server {
    _server: execd::Handle,
    addr: SocketAddr,
    dir: tempfile::TempDir,
}

async fn server() -> Server {
    server_beating(HEARTBEAT).await
}

async fn server_beating(heartbeat: Duration) -> Server {
    let dir = tempfile::tempdir().unwrap();
    let mut o = execd::Options::new(dir.path());
    o.heartbeat = heartbeat;
    let server = execd::serve(beyond_test_support::ports::tokio_listener().await, o).unwrap();
    Server {
        addr: server.local_addr(),
        _server: server,
        dir,
    }
}

/// A shell script that records its own process first.
fn script(dir: &Path, body: &str) -> Value {
    let pid = dir.join("pid");
    json!({ "command": "sh", "args": ["-c", format!("echo $$ > {}; {body}", pid.display())] })
}

fn big_output(dir: &Path) -> Value {
    script(dir, &format!("head -c {BIG} /dev/zero"))
}

async fn connect(addr: SocketAddr) -> TcpStream {
    let sock = tokio::net::TcpSocket::new_v4().unwrap();
    sock.set_recv_buffer_size(16 * 1024).unwrap();
    sock.connect(addr).await.unwrap()
}

async fn send(addr: SocketAddr, method: &str, path: &str, body: &str) -> TcpStream {
    let mut s = connect(addr).await;
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    s.write_all(head.as_bytes()).await.unwrap();
    s
}

async fn exec(addr: SocketAddr, mut command: Value, stream: bool) -> TcpStream {
    command["stream"] = json!(stream);
    send(addr, "POST", "/v1/exec", &command.to_string()).await
}

async fn follow(addr: SocketAddr, mut job: Value) -> TcpStream {
    job["id"] = json!("j");
    let mut s = send(addr, "POST", "/v1/jobs", &job.to_string()).await;
    let mut started = Vec::new();
    s.read_to_end(&mut started).await.unwrap();
    assert!(started.starts_with(b"HTTP/1.1 201"), "start");
    send(addr, "GET", "/v1/jobs/j/output?follow=true", "").await
}

/// Read a little, stop for [`PAUSE`], read the rest.
async fn pause_then_read(mut s: TcpStream) -> Vec<u8> {
    let mut all = vec![0u8; 4096];
    s.read_exact(&mut all).await.expect("the answer begins");
    // The pause is what is tested.
    tokio::time::sleep(PAUSE).await;
    tokio::time::timeout(Duration::from_secs(60), s.read_to_end(&mut all))
        .await
        .expect("the rest of the answer")
        .expect("dropped while paused");
    assert!(all.starts_with(b"HTTP/1.1 200"));
    all
}

/// The answer's body, out of its chunks if it came in any.
fn body(raw: &[u8]) -> Vec<u8> {
    let mut at = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    let head = String::from_utf8_lossy(&raw[..at]).to_ascii_lowercase();
    if !head.contains("transfer-encoding: chunked") {
        return raw[at..].to_vec();
    }
    let mut out = Vec::new();
    loop {
        let eol = at
            + raw[at..]
                .windows(2)
                .position(|w| w == b"\r\n")
                .expect("cut short");
        let n = usize::from_str_radix(std::str::from_utf8(&raw[at..eol]).unwrap(), 16).unwrap();
        if n == 0 {
            return out;
        }
        out.extend_from_slice(&raw[eol + 2..eol + 2 + n]);
        at = eol + 2 + n + 2;
    }
}

fn frames(ndjson: &[u8]) -> Vec<Value> {
    ndjson
        .split(|b| *b == b'\n')
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_slice(l).unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_stream_arrives_whole_and_its_command_is_not_killed() {
    let t = server().await;
    let s = exec(t.addr, big_output(t.dir.path()), true).await;
    let frames = frames(&body(&pause_then_read(s).await));
    assert_eq!(
        frames.last().unwrap()["exit_code"],
        0,
        "{:?}",
        frames.last()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_one_shot_arrives_whole() {
    let t = server().await;
    let s = exec(t.addr, big_output(t.dir.path()), false).await;
    let all = pause_then_read(s).await;
    let answer: Value = serde_json::from_slice(&body(&all)).unwrap();
    assert_eq!(answer["exit_code"], 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_follow_arrives_whole() {
    let t = server().await;
    let job = script(t.dir.path(), "head -c 4194304 /dev/zero");
    let s = follow(t.addr, job).await;
    let frames = frames(&body(&pause_then_read(s).await));
    assert_eq!(
        frames.last().unwrap()["exit_code"],
        0,
        "{:?}",
        frames.last()
    );
}

/// An h2c exec stream on `sock`, answered as far as its head.
async fn h2_exec(sock: TcpStream, command: &Value) -> hyper::body::Incoming {
    let (mut send, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        // Windows wider than the answer: what closes is the socket's, not the stream's.
        .initial_stream_window_size(32 << 20)
        .initial_connection_window_size(32 << 20)
        .handshake(TokioIo::new(sock))
        .await
        .unwrap();
    tokio::spawn(conn);
    let mut command = command.clone();
    command["stream"] = json!(true);
    let request = hyper::Request::post("http://x/v1/exec")
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(command.to_string())))
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    assert_eq!(response.status(), 200);
    // The sender goes with the test: dropping it would close the connection once the stream ends.
    std::mem::forget(send);
    response.into_body()
}

/// The client's whole runtime stops, so nothing reads its socket, as under `| less`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_h2_stream_arrives_whole() {
    let t = server().await;
    let (addr, command) = (t.addr, big_output(t.dir.path()));
    let body = tokio::task::spawn_blocking(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let body = rt.block_on(async { h2_exec(connect(addr).await, &command).await });
        std::thread::sleep(PAUSE);
        rt.block_on(async { tokio::time::timeout(Duration::from_secs(60), body.collect()).await })
            .expect("the rest of the stream")
            .expect("dropped while paused")
            .to_bytes()
    })
    .await
    .unwrap();
    let frames = frames(&body);
    assert_eq!(
        frames.last().unwrap()["exit_code"],
        0,
        "{:?}",
        frames.last()
    );
}

/// [`vanish`] takes a privilege: unless this process is root, run the test `name` as root in its own (through
/// `sudo -n`), and say that there is nothing left to do here.
fn done_as_root(name: &str) -> bool {
    if nix::unistd::geteuid().is_root() {
        return false;
    }
    let status = std::process::Command::new("sudo")
        .arg("-n")
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .status()
        .expect("these tests need root, or `sudo -n`");
    assert!(status.success(), "{name} failed as root: {status}");
    true
}

/// From here on every segment to `sock` is dropped unread: no acknowledgement, no answer to a probe, no reset.
fn vanish(sock: &TcpStream) {
    // BPF_RET | BPF_K, 0 bytes of each packet.
    let drop_all = [socket2::SockFilter::new(0x06, 0, 0, 0)];
    socket2::SockRef::from(sock)
        .attach_filter(&drop_all)
        .unwrap();
}

/// Whether execd's end of the connection from `peer` is still established.
fn held(server: SocketAddr, peer: SocketAddr) -> bool {
    let port = |a: &str| u16::from_str_radix(a.rsplit(':').next().unwrap(), 16).unwrap();
    std::fs::read_to_string("/proc/self/net/tcp")
        .unwrap()
        .lines()
        .skip(1)
        .any(|l| {
            let f: Vec<&str> = l.split_ascii_whitespace().collect();
            (port(f[1]), port(f[2]), f[3]) == (server.port(), peer.port(), "01")
        })
}

async fn wait_until(what: &str, within: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + within;
    while !done() {
        assert!(Instant::now() < deadline, "{what} after {within:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The process [`script`] recorded, once it has.
async fn pid_of(dir: &Path) -> String {
    let path = dir.join("pid");
    let mut pid = String::new();
    wait_until("no command", Duration::from_secs(10), || {
        pid = std::fs::read_to_string(&path).unwrap_or_default();
        pid.ends_with('\n')
    })
    .await;
    pid.trim().to_owned()
}

enum Window {
    /// The client has room: what is sent is in flight, unacknowledged.
    Open,
    /// The client has stopped reading long enough for its window to close.
    Closed,
}

/// The client vanishes: execd drops the connection and, where the command's life hangs on it, kills it.
async fn vanished_is_dropped(t: &Server, mut s: TcpStream, window: Window, kills: bool) {
    let mut first = [0u8; 64];
    s.read_exact(&mut first).await.unwrap();
    if let Window::Closed = window {
        // Long enough to fill both buffers, short enough that the probes are still close together.
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let peer = s.local_addr().unwrap();
    assert!(held(t.addr, peer));
    let pid = pid_of(t.dir.path()).await;
    vanish(&s);
    // Open: two heartbeats and a retransmission. Closed: the next probe, then the same.
    let within = match window {
        Window::Open => Duration::from_secs(8),
        Window::Closed => Duration::from_secs(20),
    };
    wait_until("still connected", within, || !held(t.addr, peer)).await;
    if kills {
        let proc = Path::new("/proc").join(pid.as_str());
        wait_until("command alive", Duration::from_secs(5), || !proc.exists()).await;
    }
}

/// Output for as long as anybody takes it.
fn ticking(dir: &Path) -> Value {
    script(
        dir,
        "i=0; while [ $i -lt 300 ]; do echo x; sleep 0.2; i=$((i+1)); done",
    )
}

fn big_then_wait(dir: &Path) -> Value {
    script(dir, &format!("head -c {BIG} /dev/zero; exec sleep 60"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_stream_reader_is_dropped() {
    if done_as_root("a_vanished_stream_reader_is_dropped") {
        return;
    }
    let t = server().await;
    let s = exec(t.addr, ticking(t.dir.path()), true).await;
    vanished_is_dropped(&t, s, Window::Open, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_stream_reader_with_its_window_closed_is_dropped() {
    if done_as_root("a_vanished_stream_reader_with_its_window_closed_is_dropped") {
        return;
    }
    let t = server().await;
    let s = exec(t.addr, big_then_wait(t.dir.path()), true).await;
    vanished_is_dropped(&t, s, Window::Closed, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_one_shot_caller_is_dropped() {
    if done_as_root("a_vanished_one_shot_caller_is_dropped") {
        return;
    }
    let t = server().await;
    // Nothing to say but the heartbeat's spaces.
    let s = exec(t.addr, script(t.dir.path(), "exec sleep 60"), false).await;
    vanished_is_dropped(&t, s, Window::Open, true).await;
}

/// A one-shot's answer begins when its command has ended: nothing left to kill.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_one_shot_caller_with_its_window_closed_is_dropped() {
    if done_as_root("a_vanished_one_shot_caller_with_its_window_closed_is_dropped") {
        return;
    }
    let t = server().await;
    let s = exec(t.addr, big_output(t.dir.path()), false).await;
    vanished_is_dropped(&t, s, Window::Closed, false).await;
}

/// A follow's job outlives it, so only the connection goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_follower_is_dropped() {
    if done_as_root("a_vanished_follower_is_dropped") {
        return;
    }
    let t = server().await;
    let s = follow(t.addr, ticking(t.dir.path())).await;
    vanished_is_dropped(&t, s, Window::Open, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_follower_with_its_window_closed_is_dropped() {
    if done_as_root("a_vanished_follower_with_its_window_closed_is_dropped") {
        return;
    }
    let t = server().await;
    let s = follow(t.addr, big_then_wait(t.dir.path())).await;
    vanished_is_dropped(&t, s, Window::Closed, false).await;
}

/// The same over HTTP/2, with a second handle on the client's socket to cut it off by.
async fn h2_vanished_is_dropped(window: Window) {
    let t = server().await;
    let sock = connect(t.addr).await.into_std().unwrap();
    let handle = TcpStream::from_std(sock.try_clone().unwrap()).unwrap();
    let command = match window {
        Window::Open => ticking(t.dir.path()),
        Window::Closed => big_then_wait(t.dir.path()),
    };
    // Closed: the client's whole runtime stops reading; open: its task reads on.
    let (addr, closed) = (t.addr, matches!(window, Window::Closed));
    let peer = handle.local_addr().unwrap();
    let (stop, stopped) = std::sync::mpsc::channel::<()>();
    let (answered, head) = tokio::sync::oneshot::channel();
    let client = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let body =
            rt.block_on(async { h2_exec(TcpStream::from_std(sock).unwrap(), &command).await });
        answered.send(()).unwrap();
        if closed {
            stopped.recv().ok();
        } else {
            rt.block_on(async {
                let _ = tokio::task::spawn_blocking(move || stopped.recv()).await;
            });
        }
        drop(body);
    });
    head.await.unwrap();
    if closed {
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    assert!(held(addr, peer));
    let pid = pid_of(t.dir.path()).await;
    vanish(&handle);
    wait_until("still connected", Duration::from_secs(20), || {
        !held(addr, peer)
    })
    .await;
    let proc = Path::new("/proc").join(pid.as_str());
    wait_until("command alive", Duration::from_secs(5), || !proc.exists()).await;
    stop.send(()).unwrap();
    client.join().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_h2_reader_is_dropped() {
    if done_as_root("a_vanished_h2_reader_is_dropped") {
        return;
    }
    h2_vanished_is_dropped(Window::Open).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_h2_reader_with_its_window_closed_is_dropped() {
    if done_as_root("a_vanished_h2_reader_with_its_window_closed_is_dropped") {
        return;
    }
    h2_vanished_is_dropped(Window::Closed).await;
}

/// The bound on a peer that takes nothing, here.
const IDLE: Duration = Duration::from_secs(3);

/// Run the test `name` again in a process of its own whose execd has a director, with `peer.idle` at [`IDLE`]:
/// the director in that process, else the child's outcome is asserted here.
fn with_idle_bound(name: &str) -> Option<Points> {
    if let Some(socket) = std::env::var_os(execd::__points::ENV) {
        let points = Points::at(socket.into());
        points.set("peer.idle", IDLE.as_millis());
        return Some(points);
    }
    let dir = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .env(execd::__points::ENV, dir.path().join("points"))
        .status()
        .unwrap();
    assert!(status.success(), "{name} failed: {status}");
    None
}

/// The connection is cut, and not before the bound.
async fn cut_at_the_bound(t: &Server, peer: SocketAddr, since: Instant) {
    assert!(held(t.addr, peer), "cut at once");
    wait_until("still connected", Duration::from_secs(60), || {
        !held(t.addr, peer)
    })
    .await;
    assert!(since.elapsed() >= IDLE, "cut after {:?}", since.elapsed());
}

async fn command_ends(dir: &Path) {
    let proc = Path::new("/proc").join(pid_of(dir).await);
    wait_until("command alive", Duration::from_secs(5), || !proc.exists()).await;
}

/// The answer of a one-shot whose command has ended: cut short, never sent on for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_one_shot_nobody_takes_is_cut() {
    let Some(_points) = with_idle_bound("a_one_shot_nobody_takes_is_cut") else {
        return;
    };
    let t = server().await;
    let since = Instant::now();
    let s = exec(t.addr, big_output(t.dir.path()), false).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    cut_at_the_bound(&t, s.local_addr().unwrap(), since).await;
}

/// A running one-shot says too little to fill a window by itself, so it shares a connection (HTTP/2) with an
/// answer that does: the cut is a disconnect, and the running command ends with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_one_shot_on_a_connection_nobody_takes_is_killed() {
    let Some(_points) =
        with_idle_bound("a_running_one_shot_on_a_connection_nobody_takes_is_killed")
    else {
        return;
    };
    let t = server().await;
    let sock = connect(t.addr).await;
    let peer = sock.local_addr().unwrap();
    let sock = sock.into_std().unwrap();
    let running = script(t.dir.path(), "exec sleep 60");
    let big = json!({ "command": "head", "args": ["-c", BIG.to_string(), "/dev/zero"] });
    let since = Instant::now();
    let (stop, stopped) = std::sync::mpsc::channel::<()>();
    let (sent, both_sent) = tokio::sync::oneshot::channel();
    let client = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let calls = rt.block_on(async {
            let (mut send, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
                .initial_stream_window_size(32 << 20)
                .initial_connection_window_size(32 << 20)
                .handshake(TokioIo::new(TcpStream::from_std(sock).unwrap()))
                .await
                .unwrap();
            tokio::spawn(conn);
            let calls = [running, big].map(|command| {
                let request = hyper::Request::post("http://x/v1/exec")
                    .header("content-type", "application/json")
                    .body(Full::new(Bytes::from(command.to_string())))
                    .unwrap();
                tokio::spawn(send.send_request(request))
            });
            // Long enough for both requests to leave.
            tokio::time::sleep(Duration::from_millis(200)).await;
            (send, calls)
        });
        sent.send(()).unwrap();
        // The runtime stops here: nothing reads the socket.
        stopped.recv().ok();
        drop(calls);
    });
    both_sent.await.unwrap();
    pid_of(t.dir.path()).await;
    cut_at_the_bound(&t, peer, since).await;
    command_ends(t.dir.path()).await;
    stop.send(()).unwrap();
    client.join().unwrap();
}

/// The follow goes; its job is not the connection's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follow_nobody_takes_is_cut() {
    let Some(_points) = with_idle_bound("a_follow_nobody_takes_is_cut") else {
        return;
    };
    let t = server().await;
    let since = Instant::now();
    let s = follow(t.addr, big_then_wait(t.dir.path())).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    cut_at_the_bound(&t, s.local_addr().unwrap(), since).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_h2_stream_nobody_takes_is_cut_and_its_command_ends() {
    let Some(_points) = with_idle_bound("an_h2_stream_nobody_takes_is_cut_and_its_command_ends")
    else {
        return;
    };
    let t = server().await;
    let sock = connect(t.addr).await;
    let peer = sock.local_addr().unwrap();
    let sock = sock.into_std().unwrap();
    let command = big_then_wait(t.dir.path());
    let since = Instant::now();
    let (stop, stopped) = std::sync::mpsc::channel::<()>();
    let (answered, head) = tokio::sync::oneshot::channel();
    // The client's whole runtime stops, so nothing reads its socket.
    let client = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let body =
            rt.block_on(async { h2_exec(TcpStream::from_std(sock).unwrap(), &command).await });
        answered.send(()).unwrap();
        stopped.recv().ok();
        drop(body);
    });
    head.await.unwrap();
    cut_at_the_bound(&t, peer, since).await;
    command_ends(t.dir.path()).await;
    stop.send(()).unwrap();
    client.join().unwrap();
}

/// A little in each period, for several periods: not cut, and whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_that_takes_a_little_each_period_is_not_cut() {
    let Some(_points) = with_idle_bound("a_reader_that_takes_a_little_each_period_is_not_cut")
    else {
        return;
    };
    let t = server().await;
    let mut s = exec(t.addr, big_output(t.dir.path()), true).await;
    let mut all = Vec::new();
    let mut piece = vec![0u8; 256 * 1024];
    for _ in 0..8 {
        s.read_exact(&mut piece).await.expect("cut while taking");
        all.extend_from_slice(&piece);
        // Half the bound: the pace is what is tested.
        tokio::time::sleep(IDLE / 2).await;
    }
    s.read_to_end(&mut all).await.expect("cut while taking");
    let frames = frames(&body(&all));
    assert_eq!(
        frames.last().unwrap()["exit_code"],
        0,
        "{:?}",
        frames.last()
    );
}
