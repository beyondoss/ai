//! Replacing a running execd with a new one (`src/swap.rs`), with real processes: this test is the
//! `beyond-handoff` supervisor, holding the listener, and runs the real binary on both sides.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::os::fd::AsRawFd as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use handoff::{HandoffOutcome, SpawnSpec, Supervisor};
use serde_json::{Value, json};
use support::Watchdog;
use support::http::{post, try_post};
use support::points::Points;
use support::stream::Stream;

/// One supervised execd: the supervisor's side of it.
struct Host {
    dir: tempfile::TempDir,
    _listener: std::net::TcpListener,
    addr: SocketAddr,
    sup: Arc<Supervisor>,
    serving: Child,
    env: Vec<(String, String)>,
    watchdogs: Vec<Watchdog>,
}

impl Host {
    fn start(extra: &[(&str, &str)]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let at = |n: &str| dir.path().join(n);
        let listener =
            std::net::TcpListener::bind(beyond_test_support::ports::CHILD_LISTEN).unwrap();
        let addr = listener.local_addr().unwrap();
        let socket = at("handoff.sock");
        let mut env: Vec<(String, String)> = [
            ("EXECD_HANDOFF_SOCKET", socket.clone()),
            ("EXECD_STATE_DIR", at("state")),
            ("EXECD_JOBS_DIR", dir.path().to_path_buf()),
            ("EXECD_ROOT", dir.path().to_path_buf()),
        ]
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap().to_string()))
        .to_vec();
        env.extend(
            extra
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string())),
        );
        let log = at("execd.log");
        let fd = listener.as_raw_fd();
        let mut first = command(&support::test_bin(), &env, &log);
        handoff::pass_listener_fds_on_spawn(&mut first, &[(execd::LISTENER.to_string(), fd)], None);
        let serving = first.spawn().unwrap();
        let watchdogs = vec![Watchdog::new(&serving.id().to_string(), false)];
        // The successor is built by the caller's hook: its own environment and log.
        let sup = Supervisor::new(&socket)
            .unwrap()
            .with_listener(execd::LISTENER, fd)
            .with_command(move |spec| Ok(command(spec.binary.to_str().unwrap(), &spec.env, &log)));
        let deadline = Instant::now() + Duration::from_secs(20);
        while !socket.exists() {
            assert!(
                Instant::now() < deadline,
                "execd never answered its supervisor"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        Self {
            dir,
            _listener: listener,
            addr,
            sup: Arc::new(sup),
            serving,
            env,
            watchdogs,
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("execd.log")).unwrap_or_default()
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// One handoff to a new process of the same binary. `Ok(None)` or `Err`: the old one serves on.
    async fn handoff(&self) -> handoff::Result<HandoffOutcome> {
        let sup = self.sup.clone();
        let spec = SpawnSpec {
            env: self.env.clone(),
            deadline: Duration::from_secs(30),
            drain_grace: Duration::from_secs(5),
            ..SpawnSpec::new(support::test_bin())
        };
        tokio::task::spawn_blocking(move || sup.perform_handoff(spec))
            .await
            .unwrap()
    }

    /// A handoff that must commit: the old process is gone and the new one serves.
    async fn swap(&mut self) {
        let outcome = self.handoff().await;
        let outcome = outcome.unwrap_or_else(|e| panic!("handoff: {e}\n{}", self.log()));
        assert!(
            outcome.committed,
            "{:?}\n{}",
            outcome.abort_reason,
            self.log()
        );
        let new = outcome.child.unwrap();
        self.watchdogs
            .push(Watchdog::new(&new.id().to_string(), false));
        let mut old = std::mem::replace(&mut self.serving, new);
        let deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(s) = old.try_wait().unwrap() {
                break s;
            }
            assert!(
                Instant::now() < deadline,
                "the old execd never exited\n{}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert!(status.success(), "{status}\n{}", self.log());
    }

    /// A handoff that must not commit; why it did not.
    async fn refused(&mut self) -> String {
        let pid = self.serving.id();
        let why = match self.handoff().await {
            Ok(o) => {
                assert!(!o.committed, "committed\n{}", self.log());
                o.abort_reason.unwrap_or_default()
            }
            Err(e) => e.to_string(),
        };
        assert!(
            self.serving.try_wait().unwrap().is_none(),
            "{pid} exited\n{}",
            self.log()
        );
        why
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        // SIGTERM, so it ends its jobs.
        if let Ok(pid) = i32::try_from(self.serving.id()) {
            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(pid),
                nix::sys::signal::Signal::SIGTERM,
            );
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.serving.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = self.serving.kill();
        let _ = self.serving.wait();
    }
}

fn command(bin: &str, env: &[(String, String)], log: &Path) -> Command {
    let mut c = Command::new(bin);
    c.envs(env.iter().map(|(k, v)| (k, v)))
        .env_remove("EXECD_BEARER")
        .env_remove("EXECD_BEARER_FILE")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(
            std::fs::File::options()
                .create(true)
                .append(true)
                .open(log)
                .unwrap(),
        );
    c
}

async fn job(addr: SocketAddr, op: Value) -> Value {
    let a = post(addr, &[], &json!({ "command": "true", "job": op })).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

async fn start(addr: SocketAddr, id: &str, script: &str, more: Value) {
    let mut spec = json!({ "op": "start", "scope": "s", "id": id, "hold": false });
    spec.as_object_mut()
        .unwrap()
        .extend(more.as_object().unwrap().clone());
    let a = post(
        addr,
        &[],
        &json!({ "command": "sh", "args": ["-c", script], "job": spec }),
    )
    .await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
}

fn decode(v: &Value) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(v.as_str().unwrap_or(""))
        .unwrap()
}

/// What `id` has written from `offset`, and the job's state.
async fn read(addr: SocketAddr, id: &str, offset: usize) -> (Vec<u8>, Value) {
    let v = job(
        addr,
        json!({"op":"read","scope":"s","id":id,"offset":offset,"max":1 << 20}),
    )
    .await;
    (decode(&v["data"]), v)
}

/// The output from the start, once it holds `want`.
async fn read_until(addr: SocketAddr, id: &str, want: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let text = String::from_utf8(read(addr, id, 0).await.0).unwrap();
        if text.contains(want) {
            return text;
        }
        assert!(
            Instant::now() < deadline,
            "{id} never wrote {want:?}: {text:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Counts lines until the file `stop` appears.
fn counter(stop: &Path) -> String {
    format!(
        "i=0; while [ ! -e {} ]; do echo line-$i; i=$((i+1)); sleep 0.002; done",
        stop.display()
    )
}

fn assert_counts(text: &str) -> usize {
    let lines: Vec<&str> = text.lines().collect();
    for (i, line) in lines.iter().enumerate() {
        assert_eq!(
            *line,
            format!("line-{i}"),
            "lost or repeated output at line {i}"
        );
    }
    lines.len()
}

/// The stream's bytes until the connection ends or `done`.
async fn follow(
    stream: &mut Stream,
    into: &mut Vec<u8>,
    done: impl Fn(&[u8]) -> bool,
) -> Vec<Value> {
    let mut frames = Vec::new();
    while !done(into) {
        let Ok(Some(lines)) = stream.lines(Duration::from_secs(20)).await else {
            break;
        };
        for l in lines {
            let f: Value = serde_json::from_str(&l).unwrap();
            into.extend(decode(&f["stdout"]));
            frames.push(f);
        }
    }
    frames
}

#[tokio::test]
async fn a_swap_loses_and_repeats_no_output_and_a_follow_resumes_by_offset() {
    let mut host = Host::start(&[]);
    let a = host.addr;
    let stop = host.path("stop");
    start(a, "j", &counter(&stop), json!({})).await;
    read_until(a, "j", "line-20\n").await;
    let attach = |offset: usize| json!({"command":"true","job":{"op":"attach","scope":"s","id":"j","offset":offset}});
    let mut stream = Stream::open(a, &[], &attach(0)).await;
    let mut got = Vec::new();
    follow(&mut stream, &mut got, |g| !g.is_empty()).await;
    let old = host.serving.id();
    // The follow does not hold the swap back; the old process ends it.
    let (frames, ()) = tokio::join!(follow(&mut stream, &mut got, |_| false), host.swap());
    assert!(
        !frames.iter().any(|f| f.get("exit_code").is_some()),
        "{frames:?}"
    );
    assert_ne!(host.serving.id(), old);

    let before = got.len();
    let mut stream = Stream::open(a, &[], &attach(before)).await;
    assert_eq!(stream.status, 200);
    follow(&mut stream, &mut got, |g| g.len() > before + 2000).await;
    host.swap().await;
    std::fs::write(&stop, b"").unwrap();
    let mut stream = Stream::open(a, &[], &attach(got.len())).await;
    follow(&mut stream, &mut got, |_| false).await;
    let followed = assert_counts(std::str::from_utf8(&got).unwrap());
    let (all, v) = read(a, "j", 0).await;
    assert_eq!(v["state"], json!("ended"), "{v}");
    assert_eq!(assert_counts(std::str::from_utf8(&all).unwrap()), followed);
}

#[tokio::test]
async fn a_terminal_takes_input_across_a_swap() {
    let mut host = Host::start(&[]);
    let a = host.addr;
    start(a, "t", "exec cat", json!({"pty": {"cols": 80, "rows": 24}})).await;
    let write = |at: u64, data: &str| {
        json!({"op":"write","scope":"s","id":"t","at":at,
               "data": base64::engine::general_purpose::STANDARD.encode(data)})
    };
    assert_eq!(job(a, write(0, "one\n")).await["written"], json!(4));
    read_until(a, "t", "one\r\none\r\n").await;
    host.swap().await;
    assert_eq!(job(a, write(4, "two\n")).await["written"], json!(8));
    let text = read_until(a, "t", "two\r\ntwo\r\n").await;
    assert_eq!(text, "one\r\none\r\ntwo\r\ntwo\r\n");
}

/// Red under `mut_seal_cuts_requests`: the swap commits and the command's answer is cut.
#[tokio::test]
async fn what_the_exit_would_lose_makes_the_swap_back_off() {
    let mut host = Host::start(&[]);
    let a = host.addr;
    let (running, go) = (host.path("running"), host.path("go"));
    let script = format!(
        "touch {}; while [ ! -e {} ]; do sleep 0.02; done; echo done",
        running.display(),
        go.display()
    );
    let body = json!({"command":"sh","args":["-c",script]});
    let one_shot = tokio::spawn(async move { try_post(a, &[], &body).await });
    let deadline = Instant::now() + Duration::from_secs(10);
    while !running.exists() {
        assert!(Instant::now() < deadline, "the command never ran");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let why = host.refused().await;
    assert!(why.contains("busy"), "{why}");
    std::fs::write(&go, b"").unwrap();
    let answer = one_shot
        .await
        .unwrap()
        .expect("the one-shot's answer was cut");
    assert_eq!(answer.json()["exit_code"], json!(0), "{}", answer.json());

    // An open piped stdin: its job would read its end.
    start(a, "in", "cat", json!({"stdin_open": true})).await;
    let why = host.refused().await;
    assert!(why.contains("busy"), "{why}");
    job(
        a,
        json!({"op":"write","scope":"s","id":"in","at":0,"data":"aGkK","eof":true}),
    )
    .await;
    read_until(a, "in", "hi\n").await;
    host.swap().await;
}

#[tokio::test]
async fn connections_opened_during_a_swap_are_all_served() {
    let mut host = Host::start(&[]);
    let a = host.addr;
    let over = Arc::new(AtomicBool::new(false));
    let clients: Vec<_> = (0..4)
        .map(|_| {
            let over = over.clone();
            tokio::spawn(async move {
                let mut served = 0;
                while !over.load(Ordering::Relaxed) {
                    let answer = try_post(a, &[], &json!({"command":"true"}))
                        .await
                        .expect("a connection was not served");
                    assert_eq!(answer.status, 200, "{}", answer.json());
                    served += 1;
                }
                served
            })
        })
        .collect();
    // An idle connection that never sends: closed by the drain, and no swap waits on it for long.
    let _silent = std::net::TcpStream::connect(a).unwrap();
    for _ in 0..3 {
        host.swap().await;
    }
    over.store(true, Ordering::Relaxed);
    for c in clients {
        assert!(c.await.unwrap() > 0);
    }
}

#[tokio::test]
async fn a_successor_that_dies_hangs_or_cannot_read_the_ledger_leaves_the_old_one_serving() {
    let points = Points::new();
    let mut host = Host::start(&[points.env()]);
    let a = host.addr;
    let stop = host.path("stop");
    start(a, "j", &counter(&stop), json!({})).await;

    let mut seen = 0;
    let mut goes_on = async |host: &Host, after: &str| {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let (all, v) = read(host.addr, "j", 0).await;
            assert_eq!(v["state"], json!("running"), "{after}: {v}\n{}", host.log());
            let n = assert_counts(std::str::from_utf8(&all).unwrap());
            if n > seen + 5 {
                seen = n;
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{after}: the job's output stopped"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };

    for point in ["swap.started", "swap.begun", "swap.ready"] {
        points.die(point);
        host.refused().await;
        points.clear();
        goes_on(&host, point).await;
    }
    // Hangs: once it has begun, with the old one sealed, until the supervisor gives it up.
    points.hold("swap.begun");
    host.refused().await;
    points.clear();
    goes_on(&host, "a hung successor").await;

    points.fail("swap.ledger", nix::libc::EIO);
    host.refused().await;
    points.clear();
    goes_on(&host, "a ledger read error").await;

    // A real one: a table the successor cannot parse, put there while the old one is sealed.
    let table = host.path("state").join("execd-jobs.json");
    let reached = points.count("swap.begun");
    points.hold("swap.begun");
    let damage = async {
        points.reached("swap.begun", reached + 1).await;
        let sealed = std::fs::read(&table).unwrap();
        std::fs::write(&table, b"{\"version\":999}").unwrap();
        points.release("swap.begun");
        sealed
    };
    let (outcome, sealed) = tokio::join!(host.handoff(), damage);
    std::fs::write(&table, sealed).unwrap();
    assert!(!outcome.is_ok_and(|o| o.committed), "{}", host.log());
    assert!(
        host.log().contains("cannot read the jobs ledger"),
        "{}",
        host.log()
    );
    points.clear();
    goes_on(&host, "an unreadable ledger").await;

    // After all that, a swap commits and the job is still there.
    host.swap().await;
    goes_on(&host, "the swap").await;
    std::fs::write(&stop, b"").unwrap();
}

/// The longest a new connection waits during a swap. `cargo test --release` of the binary, then
/// `EXECD_TEST_BIN=... cargo test --test swap -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "a measurement"]
async fn measure_the_wait_of_a_new_connection_during_a_swap() {
    let mut host = Host::start(&[]);
    let a = host.addr;
    let stop = host.path("stop");
    start(a, "j", &counter(&stop), json!({})).await;
    let over = Arc::new(AtomicBool::new(false));
    let waits: Arc<Mutex<Vec<(Instant, Duration)>>> = Arc::default();
    let client = {
        let (over, waits) = (over.clone(), waits.clone());
        std::thread::spawn(move || {
            use std::io::{Read as _, Write as _};
            while !over.load(Ordering::Relaxed) {
                let at = Instant::now();
                let mut s = std::net::TcpStream::connect(a).unwrap();
                s.write_all(b"GET /livez HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
                    .unwrap();
                let mut answer = String::new();
                s.read_to_string(&mut answer).unwrap();
                assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
                waits.lock().unwrap().push((at, at.elapsed()));
                std::thread::sleep(Duration::from_millis(1));
            }
        })
    };
    let mut worst = Vec::new();
    let mut whole = Vec::new();
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let from = Instant::now();
        host.swap().await;
        let to = Instant::now();
        tokio::time::sleep(Duration::from_millis(50)).await;
        whole.push(to - from);
        worst.push(
            waits
                .lock()
                .unwrap()
                .iter()
                .filter(|(at, took)| *at <= to && *at + *took >= from)
                .map(|w| w.1)
                .max()
                .unwrap(),
        );
    }
    // Refusals: a request the drain waits for, then a stdin it does not.
    let go = host.path("go");
    let body = json!({"command":"sh","args":["-c",format!("while [ ! -e {} ]; do sleep 0.02; done", go.display())]});
    let held = tokio::spawn(async move { try_post(a, &[], &body).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut refused = Vec::new();
    for name in ["refused by a request", "refused by a stdin"] {
        let mut worst = Vec::new();
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let from = Instant::now();
            host.refused().await;
            let to = Instant::now();
            tokio::time::sleep(Duration::from_millis(20)).await;
            worst.push(
                waits
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(at, took)| *at <= to && *at + *took >= from)
                    .map(|w| w.1)
                    .max()
                    .unwrap(),
            );
        }
        refused.push((name, worst));
        std::fs::write(&go, b"").unwrap();
        if name == "refused by a request" {
            start(a, "in", "cat", json!({"stdin_open": true})).await;
        }
    }
    held.await.unwrap().expect("the one-shot's answer was cut");
    over.store(true, Ordering::Relaxed);
    client.join().unwrap();
    std::fs::write(&stop, b"").unwrap();
    for (name, mut v) in [("longest wait", worst), ("whole swap", whole)]
        .into_iter()
        .chain(refused)
    {
        v.sort();
        println!(
            "MEASURE {name}: n={} p50={:?} p95={:?} max={:?}",
            v.len(),
            v[v.len() / 2],
            v[v.len() * 95 / 100],
            v[v.len() - 1]
        );
    }
}
