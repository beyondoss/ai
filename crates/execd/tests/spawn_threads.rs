//! No thread that serves waits on a spawn (`proc::spawn`, `proc::spawn_oneshot`): a child's `exec` reads
//! the program from disk, and takes as long as that does. Each test holds the spawn at its point, where
//! the real call is, and looks at what the rest of execd does meanwhile. Run as root, so that commands
//! are born into a cgroup, which is the other spawn.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::Full;
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::{Value, json};
use support::Execd;
use support::http::{Answer, request, send};
use support::points::Points;
use tokio::io::AsyncWriteExt as _;

/// The two spawns: a fork, and a child born into a cgroup.
const SPAWNS: [&str; 2] = ["proc.spawn", "proc.spawn_oneshot"];

/// The spawns under way at once (`proc::SPAWNS_AT_ONCE`).
const AT_ONCE: usize = 8;

fn director() -> (Points, Execd) {
    let points = Points::new();
    let e = Execd::start_as_root(&[], &[points.env()]);
    (points, e)
}

fn hold(points: &Points) {
    SPAWNS.iter().for_each(|p| points.hold(p));
}

fn release(points: &Points) {
    SPAWNS.iter().for_each(|p| points.release(p));
}

fn held(points: &Points) -> usize {
    SPAWNS.iter().map(|p| points.held(p)).sum()
}

async fn until(what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !ok() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn serves(addr: SocketAddr, what: &str) {
    let a = tokio::time::timeout(
        Duration::from_secs(2),
        send(addr, "GET", "/livez", &[], b""),
    )
    .await
    .unwrap_or_else(|_| panic!("livez is not answered while {what} is being spawned"));
    assert_eq!(a.status, 200);
}

fn tar_of_one_file() -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("f"), b"x").unwrap();
    let out = std::process::Command::new("tar")
        .args(["-cf", "-", "f"])
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert!(out.status.success());
    out.stdout
}

/// Live processes whose command line is exactly `cmd`.
fn running(cmd: &str) -> usize {
    std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter(|e| {
            let line = std::fs::read(e.path().join("cmdline")).unwrap_or_default();
            let words: Vec<_> = line
                .split(|&b| b == 0)
                .filter(|w| !w.is_empty())
                .map(String::from_utf8_lossy)
                .collect();
            words.join(" ") == cmd
        })
        .count()
}

fn body(v: &Value) -> Vec<u8> {
    v.to_string().into_bytes()
}

/// Every way a request starts a process.
#[tokio::test]
async fn livez_is_answered_while_any_request_spawns() {
    let (points, e) = director();
    let addr = SocketAddr::V4(e.addr);
    let tar = tar_of_one_file();
    let paths: [(&str, &str, &str, Vec<u8>, u16); 6] = [
        (
            "exec",
            "POST",
            "/v1/exec",
            body(&json!({"command": "true"})),
            200,
        ),
        (
            "a streamed exec",
            "POST",
            "/v1/exec",
            body(&json!({"command": "true", "stream": true})),
            200,
        ),
        (
            "a job",
            "POST",
            "/v1/jobs",
            body(&json!({"id": "j", "command": "true"})),
            201,
        ),
        (
            "a terminal",
            "POST",
            "/v1/jobs",
            body(&json!({"id": "t", "command": "true", "pty": {"cols": 80, "rows": 24}})),
            201,
        ),
        ("an upload", "PUT", "/v1/files/archive?path=up", tar, 204),
        (
            "a download",
            "GET",
            "/v1/files/archive?path=up",
            Vec::new(),
            200,
        ),
    ];
    for (what, method, path, sent, status) in paths {
        hold(&points);
        let kind: &[(&str, &str)] = if method == "PUT" {
            &[("Content-Type", "application/x-tar")]
        } else {
            &[]
        };
        let asked = tokio::spawn(async move { send(addr, method, path, kind, &sent).await });
        until(what, || held(&points) > 0).await;
        serves(addr, what).await;
        release(&points);
        let a: Answer = asked.await.unwrap();
        assert_eq!(
            a.status,
            status,
            "{what}: {}",
            String::from_utf8_lossy(&a.body)
        );
    }
}

/// The child is born after its request is gone: it is killed, its cgroup is not lent on before it is in
/// it, and execd goes on.
#[tokio::test]
async fn a_command_whose_client_left_while_it_was_born_is_killed() {
    let (points, e) = director();
    let addr = SocketAddr::V4(e.addr);
    hold(&points);
    let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
    sock.write_all(&request(
        "POST",
        "/v1/exec",
        &[],
        &body(&json!({"command": "sleep", "args": ["1234.25"]})),
    ))
    .await
    .unwrap();
    until("the spawn", || held(&points) == 1).await;
    drop(sock);
    // Execd has seen the client go: it has answered another request since.
    serves(addr, "a command").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    release(&points);
    until("the command to be gone", || running("sleep 1234.25") == 0).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(running("sleep 1234.25"), 0);
    let a = send(
        addr,
        "POST",
        "/v1/exec",
        &[],
        &body(&json!({"command": "true"})),
    )
    .await;
    assert_eq!(a.json()["exit_code"], 0, "{}", a.json());
}

/// However many ask, only so many threads spawn; the rest wait and are all served.
#[tokio::test]
async fn a_burst_of_spawns_has_a_bounded_number_of_threads() {
    let (points, e) = director();
    let addr = SocketAddr::V4(e.addr);
    let threads = || {
        std::fs::read_dir(format!("/proc/{}/task", e.pid()))
            .unwrap()
            .count()
    };
    let idle = threads();
    hold(&points);
    let asked: Vec<_> = (0..64)
        .map(|_| {
            tokio::spawn(async move {
                send(
                    addr,
                    "POST",
                    "/v1/exec",
                    &[],
                    &body(&json!({"command": "true"})),
                )
                .await
            })
        })
        .collect();
    until("the spawns", || held(&points) >= AT_ONCE).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    serves(addr, "64 commands").await;
    assert_eq!(held(&points), AT_ONCE);
    assert!(
        threads() <= idle + AT_ONCE,
        "{idle} threads idle, {} now",
        threads()
    );
    release(&points);
    for a in asked {
        let a = a.await.unwrap();
        assert_eq!(a.status, 200);
        assert_eq!(a.json()["exit_code"], 0, "{}", a.json());
    }
}

/// The threads that spawned end once there is nothing to spawn.
#[tokio::test]
async fn no_spawning_thread_is_left_after_a_burst() {
    let e = Execd::start_as_root(&[], &[]);
    let addr = SocketAddr::V4(e.addr);
    let asked: Vec<_> = (0..64)
        .map(|_| {
            tokio::spawn(async move {
                send(
                    addr,
                    "POST",
                    "/v1/exec",
                    &[],
                    &body(&json!({"command": "true"})),
                )
                .await
            })
        })
        .collect();
    for a in asked {
        assert_eq!(a.await.unwrap().status, 200);
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let left = std::fs::read_dir(format!("/proc/{}/task", e.pid()))
        .unwrap()
        .filter(|t| {
            let comm = t.as_ref().unwrap().path().join("comm");
            std::fs::read_to_string(comm).is_ok_and(|c| c.trim() == "execd-spawn")
        })
        .count();
    assert_eq!(left, 0);
}

/// A thread spawning for a client that has left still counts: leaving does not make room for another.
#[tokio::test]
async fn clients_that_leave_do_not_raise_the_number_of_spawns_at_once() {
    let (points, e) = director();
    let addr = SocketAddr::V4(e.addr);
    hold(&points);
    let ask = body(&json!({"command": "true"}));
    let mut first = Vec::new();
    for _ in 0..AT_ONCE {
        let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
        sock.write_all(&request("POST", "/v1/exec", &[], &ask))
            .await
            .unwrap();
        first.push(sock);
    }
    until("the spawns", || held(&points) == AT_ONCE).await;
    drop(first);
    serves(addr, "commands").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let next = tokio::spawn(async move { send(addr, "POST", "/v1/exec", &[], &ask).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(held(&points), AT_ONCE);
    release(&points);
    assert_eq!(next.await.unwrap().json()["exit_code"], 0);
}

/// A job asked to stop while its process is being born dies with it.
#[tokio::test]
async fn a_job_stopped_while_it_is_born_does_not_outlive_the_stop() {
    let (points, e) = director();
    let addr = SocketAddr::V4(e.addr);
    hold(&points);
    let start = tokio::spawn(async move {
        send(
            addr,
            "POST",
            "/v1/jobs",
            &[],
            &body(&json!({"id": "j", "command": "sleep", "args": ["1234.5"]})),
        )
        .await
    });
    until("the spawn", || held(&points) == 1).await;
    let stop = tokio::spawn(async move {
        send(
            addr,
            "POST",
            "/v1/jobs/j/stop",
            &[],
            &body(&json!({"grace_ms": 100})),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    release(&points);
    assert_eq!(start.await.unwrap().status, 201);
    assert_eq!(stop.await.unwrap().status, 200);
    until("the job to be gone", || running("sleep 1234.5") == 0).await;
}

/// A shutdown waits for the child being born and ends it with the rest.
#[tokio::test]
async fn a_shutdown_while_a_command_is_born_leaves_nothing() {
    let (points, e) = director();
    let addr = SocketAddr::V4(e.addr);
    hold(&points);
    let _asked = tokio::spawn(async move {
        support::http::try_post(addr, &[], &json!({"command": "sleep", "args": ["1234.75"]})).await
    });
    until("the spawn", || held(&points) == 1).await;
    let ok = std::process::Command::new("sudo")
        .args(["-n", "kill", "-TERM", &e.pid().to_string()])
        .status()
        .unwrap();
    assert!(ok.success());
    tokio::time::sleep(Duration::from_millis(300)).await;
    release(&points);
    let pid = e.pid();
    until("execd to stop", || {
        !std::path::Path::new(&format!("/proc/{pid}")).exists()
            || std::fs::read_to_string(format!("/proc/{pid}/status"))
                .is_ok_and(|s| s.contains("State:\tZ"))
    })
    .await;
    until("the command to be gone", || running("sleep 1234.75") == 0).await;
}

/// A spawn that never ends delays nobody else's end, and not the shutdown past its grace.
#[tokio::test]
async fn a_stuck_spawn_delays_neither_the_other_ends_nor_the_shutdown() {
    let (points, e) = director();
    let addr = SocketAddr::V4(e.addr);
    // A job, which a restart with no ledger ends by its group.
    let a = send(
        addr,
        "POST",
        "/v1/jobs",
        &[],
        &body(&json!({"id": "a", "command": "sleep", "args": ["1234.125"]})),
    )
    .await;
    assert_eq!(a.status, 201, "{}", String::from_utf8_lossy(&a.body));
    until("the job", || running("sleep 1234.125") == 1).await;
    hold(&points);
    let _stuck = tokio::spawn(async move {
        support::http::try_post(addr, &[], &json!({"command": "true"})).await
    });
    until("the spawn", || held(&points) == 1).await;
    let pid = e.pid();
    let ok = std::process::Command::new("sudo")
        .args(["-n", "kill", "-HUP", &pid.to_string()])
        .status()
        .unwrap();
    assert!(ok.success());
    let asked = Instant::now();
    until("the job to be gone", || running("sleep 1234.125") == 0).await;
    assert!(
        asked.elapsed() < Duration::from_millis(800),
        "the job ended {:?} after the restart was asked",
        asked.elapsed()
    );
    until("execd to stop", || {
        std::fs::read_to_string(format!("/proc/{pid}/status"))
            .map_or(true, |s| s.contains("State:\tZ"))
    })
    .await;
    assert!(
        asked.elapsed() < Duration::from_secs(3),
        "execd stopped {:?} after the restart was asked",
        asked.elapsed()
    );
}

/// An upload's stage is made by `mkdir`, and removed by the upload's guard. A client that leaves while that
/// spawn is under way must not have the stage removed first: the `mkdir` would then make it again, and
/// nothing would ever take it away. Over h2c, where execd drops the request as soon as the client is gone.
#[tokio::test]
async fn a_stage_is_not_removed_while_the_spawn_that_makes_it_is_under_way() {
    let points = Points::new();
    let state = tempfile::tempdir().unwrap();
    let e = Execd::start(
        &[("EXECD_STATE_DIR", state.path().to_str().unwrap())],
        &[points.env()],
    );
    let dir = tempfile::tempdir().unwrap();
    let uri = format!(
        "http://{}/v1/files/archive?path={}",
        e.addr,
        dir.path().join("d").display()
    );

    points.hold("proc.spawn");
    let sock = tokio::net::TcpStream::connect(e.addr).await.unwrap();
    let (mut send, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(sock))
            .await
            .unwrap();
    let conn = tokio::spawn(conn);
    let body = Full::new(Bytes::from(tar_of_one_file()));
    let upload = tokio::spawn(send.send_request(hyper::Request::put(uri).body(body).unwrap()));
    points.reached("proc.spawn", 1).await;
    upload.abort();
    conn.abort();
    // The stage's removal starts with its rename: it has had its time when two more requests are served.
    for _ in 0..2 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        serves(SocketAddr::V4(e.addr), "an upload's mkdir").await;
    }
    assert_eq!(points.count("upload.stage.rename"), 0);

    points.release("proc.spawn");
    points.reached("upload.stage.rename", 1).await;
    until("the stage is gone", || {
        std::fs::read_dir(dir.path()).unwrap().count() == 0
    })
    .await;
}

/// A disk call of a start that hangs holds its own thread and no other: with a second one, execd answers.
/// The start's first step is made late, so that both threads are idle when it goes on: it runs on the one
/// that was watching the sockets, and nothing wakes the other to take that over if the start does not
/// come back.
#[tokio::test]
async fn a_start_held_on_the_disk_leaves_the_other_thread_serving() {
    let points = Points::new();
    let e = Execd::start(&[("EXECD_WORKER_THREADS", "2")], &[points.env()]);
    let addr = SocketAddr::V4(e.addr);

    points.slow("start.reserved", Duration::from_millis(200));
    points.hold("spool.create");
    let start = tokio::spawn(async move {
        let body = json!({ "command": "true", "job": { "op": "start", "scope": "s", "id": "j" } });
        support::http::post(addr, &[], &body).await.status
    });
    points.reached("spool.create", 1).await;
    serves(addr, "nothing but a start on a hung disk").await;

    points.release("spool.create");
    assert_eq!(start.await.unwrap(), 200);
}

/// Execd answers, and lists its jobs, while a start is held at `what`.
async fn serves_and_lists(addr: SocketAddr, what: &str) {
    serves(addr, what).await;
    let list = json!({ "command": "", "job": { "op": "list", "scope": "s" } });
    // A hang is the failure, not a slow answer.
    let a = tokio::time::timeout(
        Duration::from_secs(20),
        support::http::post(addr, &[], &list),
    )
    .await
    .unwrap_or_else(|_| panic!("list is not answered while {what} is held"));
    assert_eq!(a.status, 200);
}

/// The request that starts a job.
fn job_start() -> Value {
    json!({ "command": "true", "job": { "op": "start", "scope": "s", "id": "j" } })
}

/// Start a job with `settings`, hold it at `point`, and have execd answer others meanwhile. Red where the call
/// there is on the one thread that serves.
async fn a_start_held_at_holds_no_request(point: &str, settings: &[(&str, &str)]) {
    let points = Points::new();
    let e = Execd::start(settings, &[points.env()]);
    let addr = SocketAddr::V4(e.addr);
    points.hold(point);
    let start = tokio::spawn(async move { support::http::post(addr, &[], &job_start()).await });
    points
        .until("the start to be held", |p| p.held(point) >= 1)
        .await;
    serves_and_lists(addr, point).await;
    points.release(point);
    assert_eq!(start.await.unwrap().status, 200);
}

#[tokio::test]
async fn a_start_held_at_its_spool_directory_holds_no_request() {
    a_start_held_at_holds_no_request("spool.mkdir", &[]).await;
}

#[tokio::test]
async fn a_start_held_at_its_spool_room_holds_no_request() {
    a_start_held_at_holds_no_request("spool.create", &[]).await;
}

/// With a ledger the keeper spawns the job, and the point is in the task.
#[tokio::test]
async fn a_start_held_at_its_kept_spawn_holds_no_request() {
    let state = tempfile::tempdir().unwrap();
    let state = state.path().to_str().unwrap();
    a_start_held_at_holds_no_request("proc.spawn", &[("EXECD_STATE_DIR", state)]).await;
}

/// A client that leaves while its job's spool is being made leaves no spool behind.
#[tokio::test]
async fn a_spool_made_for_a_client_that_has_left_is_removed() {
    let points = Points::new();
    let jobs = tempfile::tempdir().unwrap();
    let at = jobs.path().to_str().unwrap();
    let e = Execd::start(&[("EXECD_JOBS_DIR", at)], &[points.env()]);
    let addr = SocketAddr::V4(e.addr);
    let spools = || {
        std::fs::read_dir(jobs.path())
            .unwrap()
            .flatten()
            .flat_map(|server| std::fs::read_dir(server.path()).unwrap().flatten())
            .filter(|e| e.path().is_dir())
            .count()
    };

    points.hold("spool.create");
    let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
    let body = body(&job_start());
    client
        .write_all(&request("POST", "/exec", &[], &body))
        .await
        .unwrap();
    points
        .until("the start to be held", |p| p.held("spool.create") >= 1)
        .await;
    // The start has been dropped once its row is gone, so the row is listed while it is under way.
    let list = json!({ "command": "", "job": { "op": "list", "scope": "s" } });
    let listed = support::http::post(addr, &[], &list).await.json()["jobs"].clone();
    assert_ne!(listed, json!([]), "a start under way is not listed");
    drop(client);
    let deadline = Instant::now() + Duration::from_secs(20);
    while support::http::post(addr, &[], &list).await.json()["jobs"] != json!([]) {
        assert!(Instant::now() < deadline, "the start was not called off");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    points.release("spool.create");
    until("the spool to be removed", || spools() == 0).await;
}

/// Starts held on a hung jobs directory leave threads to spawn with: a command that needs no spool still runs.
#[tokio::test]
async fn starts_held_on_the_disk_leave_commands_spawning() {
    let (points, e) = director();
    let addr = SocketAddr::V4(e.addr);
    points.hold("spool.create");
    let starts: Vec<_> = (0..AT_ONCE)
        .map(|i| {
            let start = json!({ "command": "true", "job": { "op": "start", "scope": "s", "id": format!("j{i}") } });
            tokio::spawn(async move { support::http::post(addr, &[], &start).await.status })
        })
        .collect();
    points
        .until("half of them to be held", |p| {
            p.held("spool.create") >= AT_ONCE / 2
        })
        .await;
    let command = json!({ "command": "true" });
    // A hang is the failure, not a slow answer.
    let a = tokio::time::timeout(
        Duration::from_secs(20),
        support::http::post(addr, &[], &command),
    )
    .await
    .expect("a command waited behind the starts held on the disk");
    assert_eq!(a.status, 200);
    points.release("spool.create");
    for start in starts {
        assert_eq!(start.await.unwrap(), 200);
    }
}
