//! The endpoint's own behaviour, embedded in-process: what the conformance verifier does not reach
//! (authentication, request limits, backpressure, shutdown, h2c, the observer).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use beyond_test_support::ports;
use serde_json::{Value, json};
use support::http::{post, send};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn start(opts: impl FnOnce(&mut execd::Options)) -> (execd::Handle, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mut o = execd::Options::new(dir.path());
    opts(&mut o);
    let server = execd::serve(ports::tokio_listener().await, o).unwrap();
    (server, dir)
}

/// What a one-shot answer carries in `stdout` or `stderr`: the bytes, decoded from base64.
fn bytes(answer: &Value, key: &str) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(answer[key].as_str().unwrap())
        .unwrap()
}

fn run(cmd: &str, args: &[&str]) -> Value {
    json!({ "command": cmd, "args": args, "timeout_ms": 30_000 })
}

/// The library fails closed as the binary does: no bearer is served only on loopback.
#[tokio::test]
async fn serve_refuses_no_bearer_on_a_network_listener() {
    let dir = tempfile::tempdir().unwrap();
    let open = |bearer: Option<&str>, insecure: bool| {
        let mut o = execd::Options::new(dir.path());
        o.bearer = bearer.map(String::from);
        o.insecure_no_auth = insecure;
        o
    };
    let all = ports::tokio_listener_all;
    let refused = execd::serve(all().await, open(None, false))
        .err()
        .expect("served open on all interfaces");
    assert_eq!(refused.kind(), std::io::ErrorKind::PermissionDenied);
    for (bearer, insecure) in [(Some("tok"), false), (None, true)] {
        execd::serve(all().await, open(bearer, insecure))
            .unwrap()
            .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
            .await;
    }
    execd::serve(ports::tokio_listener().await, open(None, false))
        .unwrap()
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[tokio::test]
async fn livez_answers_without_auth_and_everything_else_wants_the_bearer() {
    let (server, _dir) = start(|o| o.bearer = Some("open-sesame".into())).await;
    let addr = server.local_addr();
    assert_eq!(send(addr, "GET", "/livez", &[], b"").await.status, 200);
    let req = run("echo", &["hi"]);
    assert_eq!(post(addr, &[], &req).await.status, 401);
    assert_eq!(
        post(addr, &[("Authorization", "Bearer nope")], &req)
            .await
            .status,
        401
    );
    // A prefix of the right token, and the right token plus more, are both wrong.
    assert_eq!(
        post(addr, &[("Authorization", "Bearer open-ses")], &req)
            .await
            .status,
        401
    );
    assert_eq!(
        post(addr, &[("Authorization", "Bearer open-sesame!")], &req)
            .await
            .status,
        401
    );
    let ok = post(addr, &[("Authorization", "Bearer open-sesame")], &req).await;
    assert_eq!(ok.status, 200);
    assert_eq!(bytes(&ok.json(), "stdout"), b"hi\n");
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[tokio::test]
async fn the_envelope_runs_a_command_with_stdin_and_reports_signals() {
    let (server, dir) = start(|_| {}).await;
    let addr = server.local_addr();
    let mut req = run("cat", &[]);
    req["stdin"] = json!(base64::engine::general_purpose::STANDARD.encode(b"stdin-probe"));
    let a = post(addr, &[], &req).await;
    assert_eq!(bytes(&a.json(), "stdout"), b"stdin-probe");
    assert_eq!(a.json()["exit_code"], 0);
    // cwd defaults to the root.
    let a = post(addr, &[], &run("pwd", &[])).await;
    let want = dir.path().canonicalize().unwrap();
    assert_eq!(
        String::from_utf8(bytes(&a.json(), "stdout"))
            .unwrap()
            .trim(),
        want.to_str().unwrap()
    );
    // A command that kills itself is 128 + the signal, as a shell reports it.
    let a = post(addr, &[], &run("sh", &["-c", "kill -9 $$"])).await;
    assert_eq!(a.json()["exit_code"], 137);
    // `timeout_ms` is optional: without it the connection is the command's lifetime.
    let a = post(addr, &[], &json!({ "command": "true" })).await;
    assert_eq!(a.json()["exit_code"], 0);
    // One that cannot start is an ordinary result.
    let a = post(addr, &[], &run("/no/such/command", &[])).await;
    assert_eq!(a.status, 200);
    assert_eq!(a.json()["exit_code"], 127);
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[tokio::test]
async fn v11_answers_when_the_command_exits_and_kills_what_it_left_behind() {
    let (server, dir) = start(|_| {}).await;
    let addr = server.local_addr();
    let marker = dir.path().join("alive");
    // A backgrounded child holding the pipes open must not hold up the answer, and must not survive it.
    let script = format!("(sleep 0.3; touch {}) & echo done", marker.display());
    let t0 = Instant::now();
    let a = post(addr, &[], &run("sh", &["-c", &script])).await;
    assert_eq!(bytes(&a.json(), "stdout"), b"done\n");
    assert!(t0.elapsed() < Duration::from_secs(5));
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(
        !marker.exists(),
        "the leftover outlived the one-shot answer"
    );
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[tokio::test]
async fn an_oversize_request_is_refused_before_it_is_read() {
    let (server, _dir) = start(|o| o.max_request_bytes = 1024).await;
    let addr = server.local_addr();
    let mut req = run("true", &[]);
    req["stdin"] = json!("A".repeat(4096));
    assert_eq!(post(addr, &[], &req).await.status, 413);
    // Malformed JSON and a missing command are the client's fault.
    assert_eq!(send(addr, "POST", "/exec", &[], b"{").await.status, 400);
    assert_eq!(send(addr, "POST", "/exec", &[], b"{}").await.status, 400);
    assert_eq!(send(addr, "GET", "/exec", &[], b"").await.status, 405);
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[test]
fn the_request_limit_is_the_largest_file_the_agent_writes_in_base64_plus_an_argv() {
    // 64 MiB (`MAX_EDIT_BYTES`) as base64, plus the 2 MiB `ARG_MAX` envelope.
    assert_eq!(execd::MAX_REQUEST_BYTES, 89_478_488 + 2 * 1024 * 1024);
}

/// A command that cannot start says what failed, as the caller sent it, on both surfaces: a whole
/// command line in `command` (the usual mistake) is `command not found` naming the line, and a
/// missing `cwd` is named as the directory, not as the program.
#[tokio::test]
async fn a_command_that_cannot_start_names_what_failed() {
    let (server, dir) = start(|_| {}).await;
    let addr = server.local_addr();
    let stderr_of = |a: &support::http::Answer| -> String {
        let v = a.json();
        assert_eq!(v["exit_code"], 127, "{v}");
        String::from_utf8(bytes(&v, "stderr")).unwrap()
    };
    let a = post(addr, &[], &run("pytest -q", &[])).await;
    assert_eq!(stderr_of(&a), "execd: pytest -q: command not found\n");
    let mut req = run("pwd", &[]);
    req["cwd"] = json!("/no/such/dir");
    let a = post(addr, &[], &req).await;
    assert_eq!(
        stderr_of(&a),
        "execd: cwd /no/such/dir: No such file or directory\n"
    );
    // A program that is there and cannot be run is 126, as a shell says; a cwd that is a file stays 127.
    let a = post(addr, &[], &run("/", &[])).await;
    assert_eq!(a.json()["exit_code"], 126, "{}", a.json());
    assert_eq!(
        String::from_utf8(bytes(&a.json(), "stderr")).unwrap(),
        "execd: /: Permission denied\n"
    );
    let file = dir.path().join("a-file");
    std::fs::write(&file, "x").unwrap();
    let mut req = run("pwd", &[]);
    req["cwd"] = json!(file.to_str().unwrap());
    let a = post(addr, &[], &req).await;
    assert_eq!(
        stderr_of(&a),
        format!("execd: cwd {}: Not a directory\n", file.display())
    );
    let mut req = run("/", &[]);
    req["stream"] = json!(true);
    let frames = post(addr, &[], &req).await.frames();
    assert_eq!(frames.last().unwrap(), &json!({ "exit_code": 126 }));
    let mut req = run("pytest -q", &[]);
    req["stream"] = json!(true);
    let frames = post(addr, &[], &req).await.frames();
    assert_eq!(frames.last().unwrap(), &json!({ "exit_code": 127 }));
    let err: Vec<u8> = frames
        .iter()
        .filter_map(|f| f["stderr"].as_str())
        .flat_map(|b| base64::engine::general_purpose::STANDARD.decode(b).unwrap())
        .collect();
    assert_eq!(err, b"execd: pytest -q: command not found\n");
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[tokio::test]
async fn a_stream_frames_its_output_and_ends_with_one_final_frame() {
    let (server, _dir) = start(|_| {}).await;
    let mut req = run("sh", &["-c", "printf out; printf err >&2; exit 3"]);
    req["stream"] = json!(true);
    let a = post(server.local_addr(), &[], &req).await;
    assert_eq!(a.status, 200);
    assert_eq!(a.header("content-type"), Some("application/x-ndjson"));
    assert_eq!(a.header("cache-control"), Some("no-store"));
    let frames = a.frames();
    assert_eq!(frames.last().unwrap(), &json!({ "exit_code": 3 }));
    let text = |key: &str| -> Vec<u8> {
        frames
            .iter()
            .filter_map(|f| f[key].as_str())
            .flat_map(|b| base64::engine::general_purpose::STANDARD.decode(b).unwrap())
            .collect()
    };
    assert_eq!(text("stdout"), b"out");
    assert_eq!(text("stderr"), b"err");
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

/// What the two sockets of a loopback connection to `port` hold in the kernel: the server's unsent
/// bytes and the client's unread ones.
fn queued(port: u16) -> u64 {
    let port = format!(":{port:04X}");
    let hex = |s: &str| u64::from_str_radix(s, 16).unwrap();
    std::fs::read_to_string("/proc/net/tcp")
        .unwrap()
        .lines()
        .filter_map(|l| {
            // slot, local, remote, state (01 is established), tx_queue:rx_queue
            let mut f = l.split_whitespace().skip(1);
            let (local, remote) = (f.next()?, f.next()?);
            let (tx, rx) = f.nth(1)?.split_once(':')?;
            if local.ends_with(&port) {
                Some(hex(tx))
            } else {
                remote.ends_with(&port).then(|| hex(rx))
            }
        })
        .sum()
}

/// A client that stops reading stalls the command; memory does not grow to hold what it wrote.
#[tokio::test]
async fn a_slow_client_stalls_the_command_instead_of_growing_memory() {
    let (server, dir) = start(|_| {}).await;
    let addr = server.local_addr();
    let counter = dir.path().join("blocks");
    // 4000 blocks of 64 KiB (256 MiB), each counted once its write has completed.
    let script = format!(
        "i=0; while [ $i -lt 4000 ]; do head -c 65536 /dev/zero; i=$((i+1)); echo $i > {0}; done",
        counter.display()
    );
    // No `timeout_ms`: how long 4000 `head` forks take is the host's business.
    let req = json!({ "command": "sh", "args": ["-c", script], "stream": true });
    let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
    sock.write_all(&support::http::request(
        "POST",
        "/exec",
        &[],
        req.to_string().as_bytes(),
    ))
    .await
    .unwrap();
    // `echo $i > f` empties the file before it writes: a read between the two sees nothing, so
    // read again until the count is whole (no file yet is 0).
    let blocks = || -> u64 {
        loop {
            match std::fs::read_to_string(&counter) {
                Err(_) => return 0,
                Ok(s) => {
                    if let Ok(n) = s.trim().parse() {
                        return n;
                    }
                }
            }
            std::thread::yield_now();
        }
    };
    // Not reading: the command writes until the pipe, the channels and the socket's kernel
    // buffers are full, then blocks. How long that takes depends on the host's load, so wait for
    // the count to stop moving (unchanged across one second) rather than for a fixed time. The
    // count is read whole (see `blocks`).
    let deadline = Instant::now() + Duration::from_secs(30);
    let stalled_at = loop {
        let before = blocks();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let after = blocks();
        if after > 0 && after == before {
            break after;
        }
        assert!(
            Instant::now() < deadline,
            "the command never stalled: {after} blocks written"
        );
    };
    assert!(stalled_at < 4000, "stalled at {stalled_at}");
    // The count is never final: the kernel probes the closed window and moves a few KiB between
    // its two buffers, which lets the command write on. What holds at every moment is that little
    // of what was written is outside them: a full pipe and execd's few frames, about 200 KiB.
    let written = blocks() * 65536 * 4 / 3; // as base64 on the wire
    let in_kernel = queued(addr.port());
    assert!(
        written < in_kernel + 512 * 1024,
        "{written} bytes written, {in_kernel} of them in the kernel's socket buffers"
    );
    // Reading resumes it.
    let mut sink = vec![0u8; 1 << 20];
    // A hang guard, not a speed bound: on a loaded host the 4000 `head` forks behind 256 MiB take a while.
    let drain = tokio::time::timeout(Duration::from_secs(120), async {
        let mut total = 0usize;
        loop {
            match sock.read(&mut sink).await {
                Ok(0) | Err(_) => break total,
                Ok(n) => total += n,
            }
        }
    })
    .await
    .expect("the stream ends once it is read");
    assert!(drain > 4000 * 65536, "read {drain} bytes");
    assert_eq!(blocks(), 4000);
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[tokio::test]
async fn a_client_that_leaves_mid_stream_loses_its_command() {
    let (server, dir) = start(|_| {}).await;
    let addr = server.local_addr();
    let pidfile = dir.path().join("pid");
    let script = format!("echo $$ > {}; exec sleep 300", pidfile.display());
    let mut req = run("sh", &["-c", &script]);
    req["stream"] = json!(true);
    let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
    sock.write_all(&support::http::request(
        "POST",
        "/exec",
        &[],
        req.to_string().as_bytes(),
    ))
    .await
    .unwrap();
    let pid: i32 = support::number_in(&pidfile).await;
    assert!(alive(pid));
    drop(sock);
    wait_gone(pid).await;
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

fn alive(pid: i32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .and_then(|s| {
            s.rsplit_once(')')
                .map(|(_, r)| r.trim_start().starts_with(|c| c != 'Z'))
        })
        .unwrap_or(false)
}

async fn wait_gone(pid: i32) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while alive(pid) {
        assert!(
            Instant::now() < deadline,
            "process {pid} outlived its client"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn shutdown_kills_every_running_group() {
    let (server, dir) = start(|_| {}).await;
    let addr = server.local_addr();
    let pidfile = dir.path().join("job.pid");
    let script = format!("echo $$ > {}; exec sleep 300", pidfile.display());
    // A kept job: it outlives its request, so only a shutdown will end it.
    let mut req = run("sh", &["-c", &script]);
    req["job"] = json!({ "op": "start", "scope": "s", "id": "ab", "hold": false, "label": "t" });
    assert_eq!(post(addr, &[], &req).await.status, 200);
    let pid: i32 = support::number_in(&pidfile).await;
    assert!(alive(pid));
    assert_eq!(
        server
            .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
            .await,
        1
    );
    wait_gone(pid).await;
}

#[tokio::test]
async fn http2_prior_knowledge_is_served_on_the_same_port() {
    use http_body_util::{BodyExt as _, Full};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    let (server, _dir) = start(|_| {}).await;
    let sock = tokio::net::TcpStream::connect(server.local_addr())
        .await
        .unwrap();
    let (mut sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(sock))
            .await
            .unwrap();
    tokio::spawn(conn);
    let req = hyper::Request::post("http://execd/exec")
        .body(Full::new(bytes::Bytes::from(
            run("echo", &["h2"]).to_string(),
        )))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let v: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(bytes(&v, "stdout"), b"h2\n");
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

#[derive(Default)]
struct Seen(Mutex<Vec<String>>);

impl execd::Observer for Seen {
    fn request(&self, headers: &[(String, String)], body: &Value) {
        let auth = headers.iter().any(|(n, _)| n == "authorization");
        self.0.lock().unwrap().push(format!(
            "{} auth={auth}",
            body["command"].as_str().unwrap_or("")
        ));
    }
}

#[tokio::test]
async fn an_observer_sees_authenticated_requests_and_an_unset_one_costs_nothing() {
    let seen = Arc::new(Seen::default());
    let o2 = seen.clone();
    let (server, _dir) = start(move |o| {
        o.bearer = Some("b".into());
        o.observer = Some(o2);
    })
    .await;
    let addr = server.local_addr();
    post(addr, &[], &run("true", &[])).await;
    post(addr, &[("Authorization", "Bearer b")], &run("true", &[])).await;
    assert_eq!(*seen.0.lock().unwrap(), vec!["true auth=true".to_string()]);
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

/// A read of a running job leaves its newest segment open for the next one. The job then writes that segment out of
/// its retention and ends at once: what a read finds from there on is what is kept, not the deleted segment.
#[tokio::test]
async fn a_segment_read_and_then_deleted_as_the_job_ends_is_gone() {
    let (server, _dir) = start(|o| o.job_output_retention = 100_000).await;
    let addr = server.local_addr();
    let files = tempfile::tempdir().unwrap();
    let go = files.path().join("go");
    let script = format!(
        "printf 0123456789; until [ -e {} ]; do sleep 0.01; done; head -c 1000000 /dev/zero",
        go.display()
    );
    let mut req = run("sh", &["-c", &script]);
    req["job"] = json!({ "op": "start", "scope": "s", "id": "01", "hold": false, "label": "" });
    post(addr, &[], &req).await;
    let mut read = run("true", &[]);
    read["job"] = json!({ "op": "read", "scope": "s", "id": "01", "offset": 0, "max": 10 });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while post(addr, &[], &read).await.json()["end"] != 10 {
        assert!(tokio::time::Instant::now() < deadline, "never printed");
    }
    std::fs::write(&go, "").unwrap();
    // Nothing is asked meanwhile: each question of a running job looks at its log, which lets go of it too.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let after = post(addr, &[], &read).await.json();
    assert_eq!(
        (&after["state"], &after["end"]),
        (&json!("ended"), &json!(1_000_010))
    );
    let kept = 1_000_010 - after["offset"].as_u64().unwrap();
    assert!(kept < 100_000 + (320 << 10), "kept {kept}");
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

/// The job table keeps what the retention says and reads the rest back as a gap.
#[tokio::test]
async fn job_output_past_the_retention_is_a_gap() {
    let (server, _dir) = start(|o| o.job_output_retention = 100_000).await;
    let addr = server.local_addr();
    let mut req = run("sh", &["-c", "head -c 1000000 /dev/zero"]);
    req["job"] = json!({ "op": "start", "scope": "s", "id": "01", "hold": false, "label": "" });
    post(addr, &[], &req).await;
    let end = loop {
        let mut r = run("true", &[]);
        r["job"] = json!({ "op": "read", "scope": "s", "id": "01", "offset": 0, "max": 10 });
        let v = post(addr, &[], &r).await.json();
        if v["state"] == "ended" {
            break v;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(end["end"], 1_000_000);
    let from = end["offset"].as_u64().unwrap();
    // At least the retention is kept, and at most that plus one segment of 256 KiB and one read.
    let kept = 1_000_000 - from;
    assert!(
        (100_000..100_000 + (320 << 10)).contains(&kept),
        "kept {kept}"
    );
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

/// A job a signal killed reports `signal` beside `code` 128 + S in `read`, `list` and its stream's
/// final frame; one that exited 137 by itself reports none. A job stopped by `kill` reports the
/// signal that stopped it.
#[tokio::test]
async fn a_job_reports_the_signal_that_killed_it_and_not_an_exit_of_the_same_number() {
    let (server, _dir) = start(|_| {}).await;
    let addr = server.local_addr();
    for (id, script) in [("01", "kill -9 $$"), ("02", "exit 137"), ("03", "sleep 60")] {
        let mut req = run("sh", &["-c", script]);
        req["job"] = json!({ "op": "start", "scope": "s", "id": id, "hold": false, "label": "" });
        post(addr, &[], &req).await;
    }
    let mut kill = run("true", &[]);
    kill["job"] = json!({ "op": "kill", "scope": "s", "ids": ["03"], "grace_ms": 300 });
    post(addr, &[], &kill).await;
    let job = |op: &str, id: &str| {
        let mut r = run("true", &[]);
        r["job"] = json!({ "op": op, "scope": "s", "id": id, "offset": 0, "max": 10 });
        r
    };
    let read = |id: &'static str| async move {
        loop {
            let v = post(addr, &[], &job("read", id)).await.json();
            if v["state"] == "ended" {
                return v;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let (killed, exited, stopped) = (read("01").await, read("02").await, read("03").await);
    assert_eq!(
        (&killed["code"], &killed["signal"]),
        (&json!(137), &json!(9))
    );
    assert_eq!(exited["code"], 137);
    assert!(exited.get("signal").is_none(), "{exited}");
    assert_eq!(
        (&stopped["code"], &stopped["signal"]),
        (&json!(143), &json!(15))
    );
    let listed = post(addr, &[], &job("list", "")).await.json();
    for j in listed["jobs"].as_array().unwrap() {
        let want = match j["id"].as_str().unwrap() {
            "01" => Some(json!(9)),
            "02" => None,
            _ => Some(json!(15)),
        };
        assert_eq!(j.get("signal"), want.as_ref(), "{j}");
    }
    // The stream's final frame is the same fact, as a one-shot stream's is.
    for (id, last) in [
        ("01", json!({ "signal": 9 })),
        ("02", json!({ "exit_code": 137 })),
    ] {
        let mut r = job("attach", id);
        r["stream"] = json!(true);
        let frames = post(addr, &[], &r).await.frames();
        // Beside its status the final frame carries the time `list` reports as `ended`.
        let mut got = frames.last().cloned().unwrap();
        let ended = got.as_object_mut().unwrap().remove("ended");
        assert_eq!(Some(&got), Some(&last), "{id}: {frames:?}");
        let listed_ended = listed["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|j| j["id"] == id)
            .map(|j| j["ended"].clone());
        assert_eq!(ended, listed_ended, "{id}: {frames:?}");
    }
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}

/// Output past the cap is never answered as the result: a 422 that says the command ran, and its
/// group is gone. Exactly at the cap is a 200 with everything.
#[tokio::test]
async fn output_over_the_cap_is_an_error_and_exactly_at_it_is_the_whole_output() {
    let (server, dir) = start(|o| o.max_response_bytes = 1000).await;
    let addr = server.local_addr();
    let a = post(
        addr,
        &[],
        &run("sh", &["-c", "head -c 1000 /dev/zero | tr '\\0' x"]),
    )
    .await;
    assert_eq!(a.status, 200);
    assert_eq!(bytes(&a.json(), "stdout").len(), 1000);
    let pidfile = dir.path().join("pid");
    let script = format!(
        "echo $$ > {}; head -c 1001 /dev/zero | tr '\\0' x; (sleep 300 &) ; echo done",
        pidfile.display()
    );
    let a = post(addr, &[], &run("sh", &["-c", &script])).await;
    assert_eq!(a.status, 422);
    let msg = a.json()["error"].as_str().unwrap().to_string();
    assert!(
        msg.contains("the command ran") && msg.contains("1000-byte"),
        "{msg}"
    );
    assert!(!a.json().as_object().unwrap().contains_key("stdout"));
    // The group, backgrounded sleep included, was killed.
    let pid: i32 = support::number_in(&pidfile).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let leftovers = std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter_map(|e| std::fs::read_to_string(e.path().join("stat")).ok())
        .filter(|st| {
            st.rsplit_once(')').is_some_and(|(_, r)| {
                let f: Vec<&str> = r.split_whitespace().collect();
                f.first() != Some(&"Z") && f.get(2).and_then(|g| g.parse::<i32>().ok()) == Some(pid)
            })
        })
        .count();
    assert_eq!(leftovers, 0);
    server
        .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
        .await;
}
