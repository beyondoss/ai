// Bench target: `.unwrap()`/`.expect()` set up fixtures; not production code.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! End-to-end session-serving latency harness for the real `agent serve` binary.
//!
//! Single-session latency (concurrency 1): the question is how much time and CPU the agent adds
//! between a client and the model, not how many sessions it can hold (`serve_runtime` does that).
//! Every scenario drives the real binary over `serve --listen` (WebSocket) against a loopback mock
//! model whose behaviour the *prompt text* controls (`BENCH_STREAM=<n>` streams n deltas as fast as
//! the socket takes them; anything else answers one delta immediately).
//!
//! ```text
//! mise run bench:serve-latency
//! SERVE_LATENCY_BIN_A=/old/agent SERVE_LATENCY_BIN_B=/new/agent mise run bench:serve-latency
//! ```
//!
//! With `SERVE_LATENCY_BIN_A`/`_B` set, the two binaries run **interleaved** (A, B, A, B per
//! iteration) so drift on a shared host lands on both. With neither set, the bench runs the binary
//! cargo built for it. `serve_latency_ratio.py <bench stdout>` turns an A/B run into B/A ratios per
//! metric; run it on an A=B run (the same binary twice) to read the noise floor before judging a
//! change. In `stream`, the headline columns are client-side from the prompt send (first delta,
//! last delta). `per-delta` is mock write -> client read: it starts at the mock's first write, so
//! any deliberate hold before the model's first event (the prompt-checkpoint gate) is inside it and
//! it is not a user-facing latency; read it as in-flight queueing only. Timings are only trustworthy on a quiet dedicated box (see `perf-results/baseline.md`).
//!
//! Scenarios: `open_new`, `ttft`, `stream`, `stream_stdio`, `resume_cold`, `resume_warm`,
//! `turn_at_n`. Knobs (all optional): `SERVE_LATENCY_ITERS` (30), `SERVE_LATENCY_SCENARIOS`
//! (comma list), `SERVE_LATENCY_NS` ("20,200,2000" history turns), `SERVE_LATENCY_DELTAS` (2000),
//! `SERVE_LATENCY_SCRATCH` (history cache; default `<workspace>/bench-scratch`),
//! `SERVE_LATENCY_PROBE=1` (print the frames of one prompt and exit), `SERVE_LATENCY_AGENT_ARGS`
//! (extra args for the agent). Output is markdown on stdout; the 1-minute loadavg is printed at the
//! start and end of the run.
//!
//! CPU is the agent process's `utime+stime` from `/proc/<pid>/stat` (dead threads included), summed
//! over every op of a scenario and divided by the op count: the kernel ticks at 10 ms, so a single
//! op cannot be read, but 30 of them can. The wait after each op lets the agent's tail work
//! (persistence, teardown) land inside the op that caused it.
//!
//! Resume scenarios use `serve_latency` histories: `4*N` messages, tool results of 4-16 KiB,
//! written once through the public `SessionRepo` API and cached under the scratch dir. "Cold" means
//! a fresh process with a warm page cache.

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use agent_core::{ContentBlock, Message};
use beyond_agent::session_store::SessionRepo;
use futures::{SinkExt, StreamExt};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::Message as WsMsg;

const WS_PATH: &str = "/_beyond/agent";
const CWD_NAME: &str = "cwd";

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

fn loadavg() -> f64 {
    std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|s| s.split_whitespace().next().and_then(|v| v.parse().ok()))
        .unwrap_or(-1.0)
}

// ---------------------------------------------------------------------------------------------
// Binaries and the process under test
// ---------------------------------------------------------------------------------------------

#[derive(Clone)]
struct Bin {
    label: &'static str,
    path: String,
}

fn bins() -> Vec<Bin> {
    let a = std::env::var("SERVE_LATENCY_BIN_A").ok();
    let b = std::env::var("SERVE_LATENCY_BIN_B").ok();
    match (a, b) {
        (None, None) => vec![Bin {
            label: "cur",
            path: env!("CARGO_BIN_EXE_agent").to_string(),
        }],
        (a, b) => [("A", a), ("B", b)]
            .into_iter()
            .filter_map(|(label, p)| p.map(|path| Bin { label, path }))
            .collect(),
    }
}

struct Proc {
    child: Child,
    pid: u32,
    port: u16,
    /// Wall time from spawn to the listen line (or the first stdout line in stdio mode).
    startup: Duration,
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[derive(Clone, Copy)]
struct Spawn<'a> {
    bin: &'a Bin,
    mock: &'a str,
    session_dir: &'a Path,
    home: &'a Path,
    listen: bool,
    extra: &'a [&'a str],
}

impl Spawn<'_> {
    fn spawn(&self) -> Proc {
        let mut cmd = Command::new(&self.bin.path);
        cmd.arg("serve");
        if self.listen {
            // port-0: the child binds it, keeps it, and announces the port it got.
            cmd.args(["--listen", "127.0.0.1:0"]);
        }
        cmd.args([
            "--gateway-url",
            self.mock,
            "--key",
            "bai_v1.test",
            "--model",
            "claude-test",
            "--no-memory",
            "--no-tools",
            "--no-compaction",
            "--session-dir",
        ])
        .arg(self.session_dir);
        cmd.args(self.extra);
        if let Ok(extra) = std::env::var("SERVE_LATENCY_AGENT_ARGS") {
            cmd.args(extra.split_whitespace());
        }
        cmd.env("HOME", self.home)
            .env_remove("AI_GATEWAY_URL")
            .env_remove("AI_AGENT_KEY")
            .env_remove("ANTHROPIC_API_KEY")
            .env_remove("OPENAI_API_KEY")
            .env_remove("BEYOND_AI_AGENT_TOKIO_WORKER_THREADS")
            .current_dir(self.home)
            .stderr(Stdio::piped());
        if self.listen {
            cmd.stdin(Stdio::null()).stdout(Stdio::null());
        } else {
            cmd.stdin(Stdio::piped()).stdout(Stdio::piped());
        }
        let t0 = Instant::now();
        let mut child = cmd
            .spawn()
            .unwrap_or_else(|e| panic!("spawn {}: {e}", self.bin.path));
        let pid = child.id();
        let port = if self.listen {
            wait_for_listen(&mut child)
        } else {
            drain_stderr(&mut child);
            0
        };
        Proc {
            child,
            pid,
            port,
            startup: t0.elapsed(),
        }
    }
}

fn drain_stderr(child: &mut Child) {
    let stderr = child.stderr.take().expect("piped stderr");
    thread::spawn(move || for _ in BufReader::new(stderr).lines() {});
}

fn wait_for_listen(child: &mut Child) -> u16 {
    let stderr = child.stderr.take().expect("piped stderr");
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    thread::spawn(move || {
        for line in BufReader::new(stderr).lines() {
            let Ok(line) = line else { break };
            if std::env::var_os("SERVE_LATENCY_TRACE").is_some() {
                eprintln!("agent: {line}");
            }
            if tx.send(line).is_err() {
                // keep draining so the child never blocks on a full stderr pipe
                continue;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut log = String::new();
    while Instant::now() < deadline {
        if let Ok(line) = rx.recv_timeout(Duration::from_millis(20)) {
            if let Some(port) = line
                .strip_prefix("serve: websocket listening on ")
                .and_then(|r| r.split_whitespace().next())
                .and_then(|a| a.rsplit_once(':'))
                .and_then(|(_, p)| p.parse().ok())
            {
                // The reader thread keeps `rx`'s sender; dropping rx just makes its sends fail.
                return port;
            }
            log.push_str(&line);
            log.push('\n');
        } else if let Ok(Some(status)) = child.try_wait() {
            panic!("agent exited {status} before listen:\n{log}");
        }
    }
    panic!("timed out waiting for the listen line:\n{log}");
}

/// `utime + stime` clock ticks of the whole process, dead threads included.
fn cpu_ticks(pid: u32) -> u64 {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let Some((_, rest)) = stat.rsplit_once(')') else {
        return 0;
    };
    let f: Vec<&str> = rest.split_whitespace().collect();
    let get = |i: usize| f.get(i).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
    get(11) + get(12)
}

fn rss_mib(pid: u32) -> f64 {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("VmRSS:"))
                .and_then(|v| {
                    v.split_whitespace()
                        .next()
                        .and_then(|n| n.parse::<f64>().ok())
                })
        })
        .map_or(0.0, |kb| kb / 1024.0)
}

/// `sudo perf record` attached to one agent for the timed window of a scenario, when
/// `SERVE_LATENCY_PERF_DIR` names a directory (`perf_event_paranoid` is 3, so it needs sudo).
/// Stopped on drop; the data lands in `<dir>/<name>.data`.
struct PerfRec {
    sudo: Child,
    sudo_pid: u32,
}

impl PerfRec {
    fn start(pid: u32, name: &str) -> Option<PerfRec> {
        let dir = std::env::var("SERVE_LATENCY_PERF_DIR").ok()?;
        let sudo = Command::new("sudo")
            .args([
                "-n",
                "perf",
                "record",
                "-q",
                "-F",
                "1999",
                "--call-graph",
                "fp",
                "-p",
            ])
            .arg(pid.to_string())
            .arg("-o")
            .arg(format!("{dir}/{name}.data"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .ok()?;
        let sudo_pid = sudo.id();
        thread::sleep(Duration::from_millis(500));
        Some(PerfRec { sudo, sudo_pid })
    }
}

impl Drop for PerfRec {
    fn drop(&mut self) {
        let kids = std::fs::read_to_string(format!("/proc/{0}/task/{0}/children", self.sudo_pid))
            .unwrap_or_default();
        for k in kids.split_whitespace() {
            let _ = Command::new("sudo")
                .args(["-n", "kill", "-INT", k])
                .status();
        }
        let _ = self.sudo.wait();
    }
}

const SETTLE: Duration = Duration::from_millis(60);

// ---------------------------------------------------------------------------------------------
// The client link: WebSocket or stdio NDJSON, one text frame per call
// ---------------------------------------------------------------------------------------------

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

enum Link {
    Ws(Box<Ws>),
    Stdio {
        stdin: tokio::process::ChildStdin,
        lines: tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStdout>>,
    },
}

impl Link {
    async fn connect_ws(port: u16, session_id: &str) -> Link {
        let url = format!("ws://127.0.0.1:{port}{WS_PATH}?session_id={session_id}");
        // A 2000-turn catchup is one ~30 MB frame; the client default (16 MiB frame) refuses it.
        let cfg = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
            .max_message_size(Some(1 << 30))
            .max_frame_size(Some(1 << 30));
        let (ws, _) = tokio_tungstenite::connect_async_with_config(url, Some(cfg), false)
            .await
            .expect("ws connect");
        Link::Ws(Box::new(ws))
    }

    async fn send(&mut self, text: String) {
        match self {
            Link::Ws(ws) => ws.send(WsMsg::Text(text.into())).await.expect("ws send"),
            Link::Stdio { stdin, .. } => {
                stdin.write_all(text.as_bytes()).await.unwrap();
                stdin.write_all(b"\n").await.unwrap();
                stdin.flush().await.unwrap();
            }
        }
    }

    async fn recv(&mut self) -> String {
        let f = self.recv_inner().await;
        if std::env::var_os("SERVE_LATENCY_TRACE").is_some() {
            eprintln!("frame: {}", &f[..f.len().min(160)]);
        }
        f
    }

    async fn recv_inner(&mut self) -> String {
        let t = Duration::from_secs(120);
        match self {
            Link::Ws(ws) => loop {
                match tokio::time::timeout(t, ws.next()).await {
                    Ok(Some(Ok(WsMsg::Text(s)))) => return s.as_str().to_owned(),
                    Ok(Some(Ok(WsMsg::Close(c)))) => panic!("ws closed by server: {c:?}"),
                    Ok(Some(Err(e))) => panic!("ws error: {e}"),
                    Ok(None) => panic!("ws stream ended"),
                    Ok(Some(Ok(_))) => {}
                    Err(_) => panic!("ws recv timed out"),
                }
            },
            Link::Stdio { lines, .. } => tokio::time::timeout(t, lines.next_line())
                .await
                .expect("stdio recv timed out")
                .unwrap()
                .expect("stdout closed"),
        }
    }
}

fn spawn_stdio(spawn: &Spawn) -> (Proc, Link) {
    let mut p = Spawn {
        listen: false,
        ..*spawn
    }
    .spawn();
    let stdin = tokio::process::ChildStdin::from_std(p.child.stdin.take().unwrap()).unwrap();
    let stdout = tokio::process::ChildStdout::from_std(p.child.stdout.take().unwrap()).unwrap();
    let lines = tokio::io::BufReader::with_capacity(1 << 20, stdout).lines();
    (p, Link::Stdio { stdin, lines })
}

/// Frame classification without parsing: `serde_json` sorts keys, so `"type"` sits at the head of
/// small frames and the tail of a `catchup`; a 20 MiB catchup must not cost the client a parse.
fn has_type(frame: &str, ty: &str) -> bool {
    let needle = format!("\"type\":\"{ty}\"");
    let head = &frame.as_bytes()[..frame.len().min(300)];
    let tail = &frame.as_bytes()[frame.len().saturating_sub(300)..];
    let n = needle.as_bytes();
    head.windows(n.len()).any(|w| w == n) || tail.windows(n.len()).any(|w| w == n)
}

fn is_ready(f: &str) -> bool {
    has_type(f, "ready")
}
fn is_catchup(f: &str) -> bool {
    has_type(f, "catchup")
}
/// The terminal response of a `prompt` command.
fn is_turn_done(f: &str) -> bool {
    has_type(f, "response") && f.contains("\"command\":\"prompt\"")
}
/// A text delta carrying the mock's send timestamp (`T=<ns>;`).
fn delta_sent_ns(f: &str) -> Option<u64> {
    let i = f.find("T=")?;
    let rest = &f[i + 2..];
    rest[..rest.find(';')?].parse().ok()
}

fn prompt_cmd(id: u64, message: &str) -> String {
    serde_json::json!({ "type": "prompt", "id": format!("p{id}"), "message": message }).to_string()
}

// ---------------------------------------------------------------------------------------------
// The mock model
// ---------------------------------------------------------------------------------------------

/// Unbounded Anthropic-SSE mock. First byte goes out the moment the request body is read.
/// `BENCH_STREAM=<n>` in the last user message streams `n` deltas, one socket write each.
fn spawn_mock() -> String {
    let listener = beyond_test_support::ports::listener();
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(stream) = conn else { break };
            thread::spawn(move || serve_mock_conn(stream));
        }
    });
    format!("http://{addr}")
}

fn serve_mock_conn(mut s: std::net::TcpStream) {
    s.set_nodelay(true).ok();
    let tail = read_request_tail(&mut s);
    let want = tail
        .rfind("BENCH_STREAM=")
        .and_then(|i| {
            let r = &tail[i + "BENCH_STREAM=".len()..];
            r[..r.find(|c: char| !c.is_ascii_digit())?]
                .parse::<u64>()
                .ok()
        })
        .unwrap_or(1);
    let ev = |v: serde_json::Value| format!("data: {v}\n\n");
    let mut w = |text: String| s.write_all(text.as_bytes()).is_ok();
    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
    let start = ev(
        serde_json::json!({ "type": "message_start", "message": { "usage": { "input_tokens": 12, "output_tokens": 1 } } }),
    );
    let block = ev(
        serde_json::json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }),
    );
    if !w(format!("{head}{start}{block}")) {
        return;
    }
    for _ in 0..want {
        let t = now_ns();
        let d = ev(
            serde_json::json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": format!("T={t};x") } }),
        );
        if !w(d) {
            return;
        }
    }
    let end = [
        serde_json::json!({ "type": "content_block_stop", "index": 0 }),
        serde_json::json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" }, "usage": { "output_tokens": 6 } }),
        serde_json::json!({ "type": "message_stop" }),
    ]
    .into_iter()
    .map(ev)
    .collect::<String>();
    w(end);
}

/// Read the whole request (headers + `Content-Length` body) and return the last 64 KiB of it.
/// Content-Length of the newest request the mock read (what the agent sent the model).
static LAST_REQUEST_BYTES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn read_request_tail(s: &mut std::net::TcpStream) -> String {
    s.set_read_timeout(Some(Duration::from_secs(30))).ok();
    let mut buf = vec![0u8; 1 << 20];
    let mut head = Vec::new();
    let (mut body_len, mut got) = (None, 0usize);
    let mut tail: Vec<u8> = Vec::new();
    loop {
        let n = s.read(&mut buf).unwrap_or(0);
        if n == 0 {
            break;
        }
        let mut chunk = &buf[..n];
        if body_len.is_none() {
            head.extend_from_slice(chunk);
            let Some(pos) = head.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let h = String::from_utf8_lossy(&head[..pos]).to_ascii_lowercase();
            body_len = Some(
                h.lines()
                    .find_map(|l| l.strip_prefix("content-length:")?.trim().parse().ok())
                    .unwrap_or(0usize),
            );
            let rest = head.split_off(pos + 4);
            head = rest;
            tail.extend_from_slice(&head);
            got = head.len();
            chunk = &[];
        }
        got += chunk.len();
        tail.extend_from_slice(chunk);
        if tail.len() > 1 << 17 {
            tail.drain(..tail.len() - (1 << 16));
        }
        if got >= body_len.unwrap_or(0) {
            LAST_REQUEST_BYTES.store(got as u64, std::sync::atomic::Ordering::Relaxed);
            break;
        }
    }
    String::from_utf8_lossy(&tail).into_owned()
}

// ---------------------------------------------------------------------------------------------
// Histories
// ---------------------------------------------------------------------------------------------

/// A `read`-shaped tool result of 4-16 KiB, varying with `i`.
fn tool_result_text(i: usize) -> String {
    let bytes = 4096 + (i * 7919) % 12288;
    let line = "    1\tuse std::io::{self, Read};\n";
    line.repeat(bytes / line.len() + 1)
}

fn turn(i: usize) -> Vec<Message> {
    let prose = format!(
        "Looking at file {i} now. The function it defines threads its error type through a \
         `Result` alias, which is why the call site two modules up compiles even though the \
         signatures look mismatched at a glance. "
    )
    .repeat(2);
    vec![
        Message::user(format!("please look at file number {i} and explain it")),
        Message::assistant(vec![
            ContentBlock::Text {
                text: prose.into(),
                id: None,
                phase: None,
            },
            ContentBlock::ToolUse {
                id: format!("toolu_{i:06}"),
                name: "read".to_string(),
                input: serde_json::json!({ "path": format!("src/file_{i}.rs") }),
                thought_signature: None,
            },
        ]),
        Message::tool_result(format!("toolu_{i:06}"), tool_result_text(i), false),
        Message::assistant(vec![ContentBlock::Text {
            text: format!("File {i} threads its errors through the alias; nothing to change.")
                .into(),
            id: None,
            phase: None,
        }]),
    ]
}

/// The cached session dir holding session `hist-<n>` at `n` turns. Built once.
fn history(scratch: &Path, n: usize) -> PathBuf {
    let dir = scratch.join(format!("hist-{n}"));
    let done = dir.join(".done-v1");
    if done.exists() {
        return dir;
    }
    let _ = std::fs::remove_dir_all(&dir);
    eprintln!(
        "serve_latency: building history of {n} turns in {}",
        dir.display()
    );
    let repo = SessionRepo::open(&dir).unwrap();
    let cwd = scratch.join(CWD_NAME);
    std::fs::create_dir_all(&cwd).unwrap();
    let (mut store, _) = repo
        .open_or_create_id(&format!("hist-{n}"), cwd.to_str().unwrap(), "claude-test")
        .unwrap();
    let mut messages = Vec::new();
    for i in 0..n {
        messages.extend(turn(i));
        if (i + 1) % 25 == 0 || i + 1 == n {
            store.append_new(&messages).unwrap();
        }
    }
    drop(store);
    std::fs::write(&done, b"").unwrap();
    dir
}

fn copy_dir(from: &Path, to: &Path) {
    let _ = std::fs::remove_dir_all(to);
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        if e.file_type().unwrap().is_file() {
            std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Stats
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct Series {
    ms: Vec<f64>,
    cpu_ticks: u64,
    ops: u64,
}

impl Series {
    fn pct(&self, p: f64) -> f64 {
        let mut v = self.ms.clone();
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        if v.is_empty() {
            return f64::NAN;
        }
        v[(((v.len() - 1) as f64) * p).round() as usize]
    }
    fn cpu_ms_per_op(&self) -> f64 {
        if self.ops == 0 {
            return f64::NAN;
        }
        self.cpu_ticks as f64 * 10.0 / self.ops as f64
    }
}

fn header(title: &str, cols: &str) {
    println!("\n### {title}\n");
    println!("| bin | n | p50 ms | p95 ms | p99 ms | {cols} |");
    let k = cols.matches('|').count() + 1;
    println!("|---|---|---|---|---|{}|", vec!["---"; k].join("|"));
}

fn row(bin: &str, s: &Series, extra: &str) {
    println!(
        "| {bin} | {} | {:.2} | {:.2} | {:.2} | {extra} |",
        s.ms.len(),
        s.pct(0.5),
        s.pct(0.95),
        s.pct(0.99),
    );
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

/// Wait out the agent's tail work, then read its CPU.
async fn settled_ticks(pid: u32) -> u64 {
    tokio::time::sleep(SETTLE).await;
    cpu_ticks(pid)
}

// ---------------------------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------------------------

struct Ctx {
    bins: Vec<Bin>,
    mock: String,
    scratch: PathBuf,
    iters: usize,
}

impl Ctx {
    fn home(&self, tag: &str) -> PathBuf {
        let p = self.scratch.join("run").join(tag);
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }
}

/// One live process per binary, each on its own empty session dir.
fn live_procs(ctx: &Ctx, tag: &str, listen: bool) -> Vec<(Bin, Proc, Option<Link>, PathBuf)> {
    ctx.bins
        .iter()
        .map(|bin| {
            let home = ctx.home(&format!("{tag}-{}", bin.label));
            let dir = home.join("sessions");
            let sp = Spawn {
                bin,
                mock: &ctx.mock,
                session_dir: &dir,
                home: &home,
                listen,
                extra: &[],
            };
            if listen {
                (bin.clone(), sp.spawn(), None, home)
            } else {
                let (p, l) = spawn_stdio(&sp);
                (bin.clone(), p, Some(l), home)
            }
        })
        .collect()
}

async fn open_new(ctx: &Ctx) {
    let mut procs = live_procs(ctx, "open_new", true);
    let mut series: Vec<Series> = procs.iter().map(|_| Series::default()).collect();
    let mut rec: Option<PerfRec> = None;
    for round in 0..ctx.iters + 3 {
        if round == 3 {
            rec = PerfRec::start(procs[0].1.pid, "open_new");
        }
        for (i, (_, p, _, _)) in procs.iter().enumerate() {
            let before = cpu_ticks(p.pid);
            let t0 = Instant::now();
            let mut link = Link::connect_ws(p.port, &format!("on-{round}")).await;
            loop {
                if is_ready(&link.recv().await) {
                    break;
                }
            }
            let dt = t0.elapsed();
            drop(link);
            let after = settled_ticks(p.pid).await;
            if round >= 3 {
                series[i].ms.push(ms(dt));
                series[i].cpu_ticks += after - before;
                series[i].ops += 1;
            }
        }
    }
    drop(rec);
    header(
        "open_new: connect -> `ready` frame (new session id, live process)",
        "agent cpu ms/op | rss MiB",
    );
    for ((bin, p, _, _), s) in procs.iter_mut().zip(&series) {
        row(
            bin.label,
            s,
            &format!("{:.2} | {:.1}", s.cpu_ms_per_op(), rss_mib(p.pid)),
        );
    }
}

/// Prompt -> first text delta (`ttft`) and prompt -> terminal response, over `listen`'s transport.
async fn ttft(ctx: &Ctx, listen: bool) {
    let tag = if listen { "ttft" } else { "ttft_stdio" };
    let mut procs = live_procs(ctx, tag, listen);
    let mut links = Vec::new();
    for (_, p, l, _) in &mut procs {
        let mut link = match l.take() {
            Some(l) => l,
            None => Link::connect_ws(p.port, "ttft").await,
        };
        loop {
            if is_ready(&link.recv().await) {
                break;
            }
        }
        links.push(link);
    }
    let mut first: Vec<Series> = procs.iter().map(|_| Series::default()).collect();
    let mut total: Vec<Series> = procs.iter().map(|_| Series::default()).collect();
    let mut rec: Option<PerfRec> = None;
    for round in 0..ctx.iters + 5 {
        if round == 5 {
            rec = PerfRec::start(procs[0].1.pid, tag);
        }
        for (i, (_, p, _, _)) in procs.iter().enumerate() {
            let link = &mut links[i];
            let before = cpu_ticks(p.pid);
            let t0 = Instant::now();
            link.send(prompt_cmd(round as u64, "hi")).await;
            let mut t_first = None;
            loop {
                let f = link.recv().await;
                if t_first.is_none() && delta_sent_ns(&f).is_some() {
                    t_first = Some(t0.elapsed());
                }
                if is_turn_done(&f) {
                    break;
                }
            }
            let dt = t0.elapsed();
            let after = settled_ticks(p.pid).await;
            if round >= 5 {
                first[i].ms.push(ms(t_first.expect("no delta frame seen")));
                total[i].ms.push(ms(dt));
                total[i].cpu_ticks += after - before;
                total[i].ops += 1;
            }
        }
    }
    let t = if listen { "WebSocket" } else { "stdout NDJSON" };
    drop(rec);
    header(
        &format!(
            "ttft_overhead ({t}): prompt sent -> first text delta at the client (mock streams its first byte immediately)"
        ),
        "turn-done p50 ms | turn-done p95 ms | agent cpu ms/turn",
    );
    for (i, (bin, ..)) in procs.iter().enumerate() {
        row(
            bin.label,
            &first[i],
            &format!(
                "{:.2} | {:.2} | {:.2}",
                total[i].pct(0.5),
                total[i].pct(0.95),
                total[i].cpu_ms_per_op()
            ),
        );
    }
}

/// D deltas as fast as the mock can write them: throughput, per-delta latency, CPU per delta.
async fn stream(ctx: &Ctx, listen: bool, deltas: u64) {
    let tag = if listen { "stream" } else { "stream_stdio" };
    let mut procs = live_procs(ctx, tag, listen);
    let mut links = Vec::new();
    for (_, p, l, _) in &mut procs {
        let mut link = match l.take() {
            Some(l) => l,
            None => Link::connect_ws(p.port, "stream").await,
        };
        loop {
            if is_ready(&link.recv().await) {
                break;
            }
        }
        links.push(link);
    }
    let mut lat: Vec<Series> = procs.iter().map(|_| Series::default()).collect();
    // Client-side, from the prompt send: the user-visible numbers (a turn per sample).
    let mut e2e_last: Vec<Series> = procs.iter().map(|_| Series::default()).collect();
    let mut e2e_first: Vec<Series> = procs.iter().map(|_| Series::default()).collect();
    let mut rate: Vec<Vec<f64>> = procs.iter().map(|_| Vec::new()).collect();
    let mut drain: Vec<Vec<f64>> = procs.iter().map(|_| Vec::new()).collect();
    let msg = format!("go BENCH_STREAM={deltas} end");
    let mut rec: Option<PerfRec> = None;
    for round in 0..ctx.iters + 2 {
        if round == 2 {
            rec = PerfRec::start(procs[0].1.pid, tag);
        }
        for (i, (_, p, _, _)) in procs.iter().enumerate() {
            let link = &mut links[i];
            let before = cpu_ticks(p.pid);
            let sent_at = Instant::now();
            link.send(prompt_cmd(round as u64, &msg)).await;
            let (mut n, mut t_first, mut t_last) = (0u64, None, Instant::now());
            let mut per = Vec::with_capacity(deltas as usize);
            loop {
                let f = link.recv().await;
                if let Some(sent) = delta_sent_ns(&f) {
                    let now = now_ns();
                    per.push(now.saturating_sub(sent) as f64 / 1e6);
                    t_last = Instant::now();
                    t_first.get_or_insert(t_last);
                    n += 1;
                } else if is_turn_done(&f) {
                    break;
                }
            }
            let done = Instant::now();
            let after = settled_ticks(p.pid).await;
            assert_eq!(n, deltas, "client saw {n} of {deltas} deltas");
            if round >= 2 {
                let span = t_last
                    .duration_since(t_first.unwrap())
                    .as_secs_f64()
                    .max(1e-6);
                rate[i].push(n as f64 / span);
                drain[i].push(ms(done.duration_since(t_last)));
                e2e_first[i]
                    .ms
                    .push(ms(t_first.unwrap().duration_since(sent_at)));
                e2e_last[i].ms.push(ms(t_last.duration_since(sent_at)));
                lat[i].ms.extend(per);
                lat[i].cpu_ticks += after - before;
                lat[i].ops += n;
            }
        }
    }
    let t = if listen { "WebSocket" } else { "stdout NDJSON" };
    drop(rec);
    header(
        &format!(
            "stream ({t}): {deltas} deltas/turn as fast as the mock writes; p50/p95/p99 = prompt sent -> last delta at the client (what the user waits for)"
        ),
        "prompt->first delta p50 ms | per-delta p50 ms | per-delta p95 ms | deltas/s p50 | agent cpu us/delta | turn-end after last delta p50 ms",
    );
    for (i, (bin, ..)) in procs.iter().enumerate() {
        let med = |v: &mut Vec<f64>| {
            v.sort_by(|a, b| a.partial_cmp(b).unwrap());
            v[v.len() / 2]
        };
        row(
            bin.label,
            &e2e_last[i],
            &format!(
                "{:.2} | {:.2} | {:.2} | {:.0} | {:.1} | {:.2}",
                e2e_first[i].pct(0.5),
                lat[i].pct(0.5),
                lat[i].pct(0.95),
                med(&mut rate[i]),
                lat[i].cpu_ms_per_op() * 1e3,
                med(&mut drain[i])
            ),
        );
    }
}

/// Cold attach: the first connection to a freshly started process gets `ready` but no `catchup`
/// (the session's first history snapshot is published after that attach). Returns connect -> ready.
/// (`get_messages` is no substitute at scale: its one response frame past 8 MiB overruns the
/// connection's backlog cap and the server drops the socket, which `N=2000` does.)
async fn attach_cold(link: &mut Link, t0: Instant) -> Duration {
    loop {
        if is_ready(&link.recv().await) {
            return t0.elapsed();
        }
    }
}

/// Fresh process, history of `n` turns on disk, client connects to that session: connect -> ready
/// and catchup both in hand.
async fn resume_cold(ctx: &Ctx, n: usize) {
    let hist = history(&ctx.scratch, n);
    let sid = format!("hist-{n}");
    let mut series: Vec<Series> = ctx.bins.iter().map(|_| Series::default()).collect();
    let mut startup: Vec<Vec<f64>> = ctx.bins.iter().map(|_| Vec::new()).collect();
    let mut ready_ms: Vec<Vec<f64>> = ctx.bins.iter().map(|_| Vec::new()).collect();
    let mut catch_ms: Vec<Vec<f64>> = ctx.bins.iter().map(|_| Vec::new()).collect();
    let mut peak: Vec<f64> = ctx.bins.iter().map(|_| 0.0).collect();
    for round in 0..ctx.iters + 2 {
        for (i, bin) in ctx.bins.iter().enumerate() {
            let home = ctx.home(&format!("cold-{}", bin.label));
            let p = Spawn {
                bin,
                mock: &ctx.mock,
                session_dir: &hist,
                home: &home,
                listen: true,
                extra: &[],
            }
            .spawn();
            tokio::time::sleep(Duration::from_millis(100)).await;
            let before = cpu_ticks(p.pid);
            let t0 = Instant::now();
            let mut link = Link::connect_ws(p.port, &sid).await;
            let t_ready = attach_cold(&mut link, t0).await;
            // The history reaches a client on its next attach, which is seeded outside the cap.
            let t1 = Instant::now();
            let mut l2 = Link::connect_ws(p.port, &sid).await;
            while !is_catchup(&l2.recv().await) {}
            let t_catch = t1.elapsed();
            let dt = t0.elapsed();
            drop(l2);
            let after = settled_ticks(p.pid).await;
            if round >= 2 {
                series[i].ms.push(ms(dt));
                series[i].cpu_ticks += after - before;
                series[i].ops += 1;
                startup[i].push(ms(p.startup));
                ready_ms[i].push(ms(t_ready));
                catch_ms[i].push(ms(t_catch));
                peak[i] = f64::max(peak[i], rss_mib(p.pid));
            }
        }
    }
    header(
        &format!(
            "resume_cold N={n} turns ({} msgs): connect -> `ready`, then a second attach -> `catchup` (fresh process, warm page cache); the p50/p95/p99 columns are the total",
            n * 4
        ),
        "ready p50 ms | 2nd attach->catchup p50 ms | agent cpu ms/op | proc spawn->listen p50 ms | rss MiB",
    );
    for (i, bin) in ctx.bins.iter().enumerate() {
        startup[i].sort_by(|a, b| a.partial_cmp(b).unwrap());
        row(
            bin.label,
            &series[i],
            &format!(
                "{:.2} | {:.2} | {:.2} | {:.1} | {:.0}",
                {
                    ready_ms[i].sort_by(|a, b| a.partial_cmp(b).unwrap());
                    ready_ms[i][ready_ms[i].len() / 2]
                },
                {
                    catch_ms[i].sort_by(|a, b| a.partial_cmp(b).unwrap());
                    catch_ms[i][catch_ms[i].len() / 2]
                },
                series[i].cpu_ms_per_op(),
                startup[i][startup[i].len() / 2],
                peak[i]
            ),
        );
    }
}

/// A session already live in the process; a second connection attaches: connect -> catchup.
async fn resume_warm(ctx: &Ctx, n: usize) {
    let hist = history(&ctx.scratch, n);
    let sid = format!("hist-{n}");
    let work = ctx.home(&format!("warm{n}"));
    let mut procs = Vec::new();
    for bin in &ctx.bins {
        let dir = work.join(format!("sessions-{}", bin.label));
        copy_dir(&hist, &dir);
        let p = Spawn {
            bin,
            mock: &ctx.mock,
            session_dir: &dir,
            home: &work,
            listen: true,
            extra: &[],
        }
        .spawn();
        let mut holder = Link::connect_ws(p.port, &sid).await;
        attach_cold(&mut holder, Instant::now()).await;
        procs.push((bin, p, holder));
    }
    let mut series: Vec<Series> = procs.iter().map(|_| Series::default()).collect();
    let mut rec: Option<PerfRec> = None;
    for round in 0..ctx.iters + 2 {
        if round == 2 {
            rec = PerfRec::start(procs[0].1.pid, &format!("resume_warm_{n}"));
        }
        for (i, (_, p, _)) in procs.iter().enumerate() {
            let before = cpu_ticks(p.pid);
            let t0 = Instant::now();
            let mut link = Link::connect_ws(p.port, &sid).await;
            while !is_catchup(&link.recv().await) {}
            let dt = t0.elapsed();
            drop(link);
            let after = settled_ticks(p.pid).await;
            if round >= 2 {
                series[i].ms.push(ms(dt));
                series[i].cpu_ticks += after - before;
                series[i].ops += 1;
            }
        }
    }
    drop(rec);
    header(
        &format!("resume_warm N={n} turns: reattach to a live session, connect -> catchup"),
        "agent cpu ms/op | rss MiB",
    );
    for ((bin, p, _), s) in procs.iter().zip(&series) {
        row(
            bin.label,
            s,
            &format!("{:.2} | {:.0}", s.cpu_ms_per_op(), rss_mib(p.pid)),
        );
    }
}

/// One prompt -> turn-done round trip on a session already at `n` turns (live, attached).
async fn turn_at_n(ctx: &Ctx, n: usize) {
    let hist = history(&ctx.scratch, n);
    let sid = format!("hist-{n}");
    let work = ctx.home(&format!("turn{n}"));
    let mut procs = Vec::new();
    for bin in &ctx.bins {
        let dir = work.join(format!("sessions-{}", bin.label));
        copy_dir(&hist, &dir);
        let p = Spawn {
            bin,
            mock: &ctx.mock,
            session_dir: &dir,
            home: &work,
            listen: true,
            extra: &[],
        }
        .spawn();
        let mut link = Link::connect_ws(p.port, &sid).await;
        attach_cold(&mut link, Instant::now()).await;
        procs.push((bin, p, link));
    }
    let mut wall: Vec<Series> = procs.iter().map(|_| Series::default()).collect();
    let mut first: Vec<Series> = procs.iter().map(|_| Series::default()).collect();
    let mut req_kib = vec![0u64; procs.len()];
    let mut rec: Option<PerfRec> = None;
    for round in 0..ctx.iters + 2 {
        if round == 2 {
            rec = PerfRec::start(procs[0].1.pid, &format!("turn_at_n_{n}"));
        }
        for (i, (_, p, link)) in procs.iter_mut().enumerate() {
            let before = cpu_ticks(p.pid);
            let t0 = Instant::now();
            link.send(prompt_cmd(round as u64, "continue")).await;
            let mut t_first = None;
            loop {
                let f = link.recv().await;
                if t_first.is_none() && delta_sent_ns(&f).is_some() {
                    t_first = Some(t0.elapsed());
                }
                if is_turn_done(&f) {
                    break;
                }
            }
            let dt = t0.elapsed();
            let after = settled_ticks(p.pid).await;
            if round >= 2 {
                wall[i].ms.push(ms(dt));
                wall[i].cpu_ticks += after - before;
                wall[i].ops += 1;
                first[i].ms.push(ms(t_first.expect("no delta")));
                req_kib[i] = LAST_REQUEST_BYTES.load(std::sync::atomic::Ordering::Relaxed) / 1024;
            }
        }
    }
    drop(rec);
    header(
        &format!(
            "turn_at_n N={n} turns: prompt -> turn done on a live session at N turns (--no-compaction)"
        ),
        "ttft p50 ms | ttft p95 ms | agent cpu ms/turn | rss MiB | request KiB",
    );
    for (i, (bin, p, _)) in procs.iter().enumerate() {
        row(
            bin.label,
            &wall[i],
            &format!(
                "{:.2} | {:.2} | {:.2} | {:.0} | {}",
                first[i].pct(0.5),
                first[i].pct(0.95),
                wall[i].cpu_ms_per_op(),
                rss_mib(p.pid),
                req_kib[i]
            ),
        );
    }
}

/// Print the frames a client sees: with `SERVE_LATENCY_PROBE=<n>` (n > 0) a cold attach to the
/// `n`-turn history and then a second attach; otherwise one prompt on a fresh session.
async fn probe(ctx: &Ctx, n: usize) {
    let (p, sid, _keep) = if n > 0 {
        let hist = history(&ctx.scratch, n);
        let home = ctx.home("probe");
        let p = Spawn {
            bin: &ctx.bins[0],
            mock: &ctx.mock,
            session_dir: &hist,
            home: &home,
            listen: true,
            extra: &[],
        }
        .spawn();
        (p, format!("hist-{n}"), None)
    } else {
        let mut procs = live_procs(ctx, "probe", true);
        let (_, p, _, _) = procs.remove(0);
        (p, "probe".to_string(), None::<u8>)
    };
    let show =
        |t0: Instant, f: &str| println!("{:>8.2} ms  {}", ms(t0.elapsed()), &f[..f.len().min(200)]);
    let mut link = Link::connect_ws(p.port, &sid).await;
    let t0 = Instant::now();
    if n == 0 {
        link.send(prompt_cmd(1, "hi BENCH_STREAM=3 end")).await;
    }
    while let Ok(f) =
        tokio::time::timeout(Duration::from_secs(if n > 0 { 3 } else { 1 }), link.recv()).await
    {
        show(t0, &f);
    }
    println!("-- second socket on the same session");
    let t0 = Instant::now();
    let mut l2 = Link::connect_ws(p.port, &sid).await;
    while let Ok(f) = tokio::time::timeout(Duration::from_millis(1500), l2.recv()).await {
        show(t0, &f);
    }
}

fn main() {
    let ctx = Ctx {
        bins: bins(),
        mock: spawn_mock(),
        scratch: std::env::var("SERVE_LATENCY_SCRATCH").map_or_else(
            |_| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../bench-scratch"),
            PathBuf::from,
        ),
        iters: env_u64("SERVE_LATENCY_ITERS", 30) as usize,
    };
    std::fs::create_dir_all(&ctx.scratch).unwrap();
    let ns: Vec<usize> = std::env::var("SERVE_LATENCY_NS")
        .unwrap_or_else(|_| "20,200,2000".into())
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect();
    let deltas = env_u64("SERVE_LATENCY_DELTAS", 2000);
    let only: Option<Vec<String>> = std::env::var("SERVE_LATENCY_SCENARIOS")
        .ok()
        .map(|s| s.split(',').map(|x| x.trim().to_owned()).collect());
    let want = |name: &str| only.as_ref().is_none_or(|o| o.iter().any(|x| x == name));

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let load0 = loadavg();
    println!("## serve_latency");
    println!(
        "\nbins: {}  iters: {}  nproc: {}  loadavg(1m) start: {load0:.2}",
        ctx.bins
            .iter()
            .map(|b| format!("{}={}", b.label, b.path))
            .collect::<Vec<_>>()
            .join(" "),
        ctx.iters,
        thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get),
    );
    rt.block_on(async {
        if let Ok(v) = std::env::var("SERVE_LATENCY_PROBE") {
            probe(&ctx, v.parse().unwrap_or(0)).await;
            return;
        }
        if want("open_new") {
            open_new(&ctx).await;
        }
        if want("ttft") {
            ttft(&ctx, true).await;
            ttft(&ctx, false).await;
        }
        if want("stream") {
            stream(&ctx, true, deltas).await;
            stream(&ctx, false, deltas).await;
        }
        for &n in &ns {
            if want("resume_cold") {
                resume_cold(&ctx, n).await;
            }
        }
        for &n in &ns {
            if want("resume_warm") {
                resume_warm(&ctx, n).await;
            }
        }
        for &n in &ns {
            if want("turn_at_n") {
                turn_at_n(&ctx, n).await;
            }
        }
    });
    let load1 = loadavg();
    println!(
        "\nloadavg(1m) end: {load1:.2}{}",
        if load0 > 8.0 || load1 > 8.0 {
            "  **LOAD > 8: discard and rerun**"
        } else {
            ""
        }
    );
}
