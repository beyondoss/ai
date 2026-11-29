//! A stand-in exec endpoint: the other side of the exec protocol, running each command as a real
//! process on this host.
//!
//! Shared rather than per-test because several suites need the same thing for different reasons.
//! `serve_service_mode` needs a **sandbox**: a directory that stands in for the tenant's box, with its
//! own `HOME`, so a test can tell "the tool ran in the sandbox" from "the tool ran on the replica" by
//! which marker file it finds — and can assert, from [`ExecMock::requests`], exactly which headers the
//! grant sent. The streaming suites need an endpoint whose process groups they can watch die
//! ([`ExecMock::streams`]), and the endpoints that get the protocol wrong in each way the conformance
//! verifier must catch ([`Protocol`], [`MockOptions::kills_on_disconnect`]).
//!
//! **A conforming configuration runs execd**, the production endpoint (`crates/execd`): the same code
//! the shipping binary runs, with an observer filling [`ExecMock::requests`], [`ExecMock::streams`]
//! and [`ExecMock::callbacks`]. Only the configurations that get the protocol wrong on purpose
//! ([`Protocol::Buffered`], the non-killing and non-tracking variants, [`MockOptions::idle_kill`],
//! lost callbacks, a slow `keep`, no egress, the [`NotifyFaults`], corrupted base64) keep this
//! module's own server below, which exists to be wrong in those ways. [`MockOptions::is_conforming`]
//! says which is which.
//!
//! It is the reference endpoint for job notify too: `keep` takes `notify`, and its own sender calls
//! back at `keep` and at each state change, with the spec's retry schedule, status table, no
//! redirects and a verified server. The proof matrix's failure modes are options: lost callbacks, a
//! slow `keep`, no egress, and a sandbox that kills idle jobs. [`CallbackReceiver`] is the fleet's
//! side of a callback, for the suites that watch one arrive.

#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// The notify notification kernel, which this endpoint drives, re-exported for the suites.
pub use exec_notify;

/// One recorded request: its headers (lowercased names) and its JSON body.
#[derive(Clone, Debug)]
pub struct ExecRequest {
    pub headers: Vec<(String, String)>,
    pub body: Value,
}

impl ExecRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn command(&self) -> &str {
        self.body["command"].as_str().unwrap_or("")
    }

    pub fn args(&self) -> Vec<String> {
        self.body["args"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// How the endpoint streams when asked to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    /// Conforming: `"stream": true` gets frames as the command produces them.
    Streaming,
    /// Answers with `application/x-ndjson` but holds everything until the command exits, then sends
    /// one frame per stream and the final frame — a lazy implementation, or a buffering proxy in
    /// front of a good one. The conformance verifier must refuse it.
    Buffered,
}

/// How the endpoint behaves. [`Default`] is a conforming sandbox.
#[derive(Clone, Debug)]
pub struct MockOptions {
    /// Ignore a start's `idempotency_key`, as an endpoint that predates keys does: nothing is echoed.
    pub ignores_keys: bool,
    /// Answer every one-shot request with corrupted base64 in `stdout` and `stderr`: the
    /// non-conforming endpoint the verifier has to catch.
    pub corrupts_base64: bool,
    /// Report a command that cannot start as the bare OS error (`No such file or directory (os
    /// error 2)`), naming nothing: the non-conforming endpoint the verifier has to catch.
    pub bare_spawn_errors: bool,
    pub protocol: Protocol,
    /// The silence after which a stream gets a heartbeat frame. The spec's is 5 s; a suite that
    /// wants to prove heartbeats are not output makes it much shorter than its idle window.
    pub heartbeat: Duration,
    /// Kill the command's process group when the client disconnects mid-stream — the streaming MUST.
    /// `false` is the non-conforming endpoint the conformance verifier has to catch.
    pub kills_on_disconnect: bool,
    /// When the shell exits leaving processes of its group running, send `{"shell_exit": N}` and
    /// keep the stream open until the group is empty — the streaming MUST ("Leftover processes").
    /// `false` is an endpoint predating that rule: the stream ends with the shell and the leftovers
    /// run on, untracked.
    pub tracks_leftovers: bool,
    /// `HOME` for every command; `None` inherits this process's.
    pub home: Option<PathBuf>,
    /// Kill a held job whose stream closes before it was kept — the jobs MUST. `false` is the
    /// non-conforming endpoint the conformance verifier has to catch.
    pub jobs_hold_kills: bool,
    /// How much of a job's output is kept; older bytes are dropped and read back as a gap.
    pub job_output_cap: usize,
    /// The sandbox kills every job once no request has been open for this long (a vendor's
    /// auto-stop). An honest deployment of it leaves [`Self::kept_jobs_survive_idle`] off, and so
    /// does not advertise notify; turning both on is the misconfigured endpoint a verifier must
    /// catch.
    pub idle_kill: Option<Duration>,
    /// The sandbox can reach the network. Without it the endpoint knows, and does not advertise
    /// notify; an attempt made anyway is a connection error.
    pub egress: bool,
    /// Which callbacks go missing: their notifications are never sent at all.
    pub lose_callbacks: LoseCallbacks,
    /// How long `keep` waits to answer once it has recorded the keep and started its proof, so a
    /// callback can overtake the answer.
    pub keep_delay: Duration,
    /// Ways to get notify wrong, one per conformance check, for the suite that proves the verifier
    /// catches each. All off by default.
    pub faults: NotifyFaults,
    /// Answer 401 to any request that does not carry `Authorization: Bearer <this>`: an endpoint on
    /// the public internet, reached with the bearer its grant's exec headers carry. `None` accepts all.
    pub require_bearer: Option<String>,
    /// Enforce `timeout_ms` on a one-shot request: at the deadline kill the command's whole process group and
    /// answer 200 with `exit_code` 124. `false` is the endpoint that ignores it (a hung command
    /// runs until the client leaves), which the conformance verifier has to catch.
    pub enforces_timeout: bool,
    /// Report a job a signal killed as `signal: S` beside `code` 128 + S, in `read`, `list` and the
    /// job stream's final frame. `false` is the endpoint that collapses it into the code alone, so
    /// a kill by signal 9 and an exit of 137 look alike, which the conformance verifier has to catch.
    pub reports_job_signal: bool,
    /// Keep a job's stderr apart from its stdout: frames keyed by pipe, `stderr_ranges` in `read`.
    /// `false` is the endpoint that merges them into one stream, which the verifier has to catch.
    pub splits_job_streams: bool,
    /// Honour a job's `stdin_open` and the `write` op. `false` is the endpoint whose jobs always
    /// read EOF.
    pub job_stdin: bool,
    /// Apply a request's `env`. `false` is the endpoint that ignores it.
    pub command_env: bool,
    /// Implement the job `signal` op. `false` answers it as an unknown op.
    pub job_signal_op: bool,
}

/// One way per notify conformance check for an endpoint to get the spec wrong. Each is a change to
/// what the mock feeds the kernel, or to the request it makes, never to the kernel.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NotifyFaults {
    /// Accept any `notify`, valid or not.
    pub accepts_any_notify: bool,
    /// A `keep` with `notify` leaves a notify already recorded in place.
    pub keeps_first_notify: bool,
    /// The body carries a fourth member.
    pub body_extra_member: bool,
    /// State-change attempts go to the URL with this appended.
    pub end_url_suffix: Option<String>,
    /// `keep` answers only once its proof's attempt has ended.
    pub keep_waits_for_proof: bool,
    /// The proof's attempts begin this late.
    pub proof_delay: Duration,
    /// No callback at the shell's exit with leftovers.
    pub no_shell_exit_callback: bool,
    /// A change while an attempt is in flight is dropped.
    pub drops_changes_in_flight: bool,
    /// A `keep` without `notify` leaves the recorded notify in force.
    pub plain_keep_keeps_notify: bool,
    /// Redirects are followed.
    pub follows_redirects: bool,
    /// Any certificate is accepted.
    pub accepts_invalid_certs: bool,
    /// A `404` is retried as if it were a `503`.
    pub retries_refusals: bool,
    /// `list` shows each job's notify, token included.
    pub token_in_list: bool,
}

/// Which notify notifications a [`MockOptions::lose_callbacks`] endpoint never sends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoseCallbacks {
    /// None: every notification is sent.
    None,
    /// The proof at `keep`.
    Proof,
    /// The state changes: the shell's exit with leftovers, and the job's end.
    Changes,
    /// Every one.
    All,
}

impl Default for MockOptions {
    fn default() -> Self {
        Self {
            ignores_keys: false,
            corrupts_base64: false,
            bare_spawn_errors: false,
            protocol: Protocol::Streaming,
            heartbeat: Duration::from_secs(5),
            kills_on_disconnect: true,
            tracks_leftovers: true,
            home: None,
            jobs_hold_kills: true,
            job_output_cap: 8 * 1024 * 1024,
            idle_kill: None,
            egress: true,
            lose_callbacks: LoseCallbacks::None,
            keep_delay: Duration::ZERO,
            faults: NotifyFaults::default(),
            require_bearer: None,
            enforces_timeout: true,
            reports_job_signal: true,
            splits_job_streams: true,
            job_stdin: true,
            command_env: true,
            job_signal_op: true,
        }
    }
}

impl MockOptions {
    /// Whether this configuration is a conforming endpoint with nothing broken on purpose, which is
    /// what execd is. Every field that makes the mock non-conforming, or that execd has no business
    /// offering (a sandbox that kills idle jobs, a callback path that loses its callbacks, a front
    /// that refuses the extensions, a v1 endpoint that ignores stdin), keeps the mock's own server.
    pub fn is_conforming(&self) -> bool {
        self.conforming_but_for_job_protocol()
            && self.splits_job_streams
            && self.job_stdin
            && self.command_env
            && self.job_signal_op
    }

    /// Conforming in everything but the four job-protocol additions
    /// ([`Self::splits_job_streams`], [`Self::job_stdin`], [`Self::command_env`],
    /// [`Self::job_signal_op`]), which are each missing from an endpoint by a filter in front of
    /// execd and not by a second implementation: see [`ExecMock::delegate_lacking`].
    fn conforming_but_for_job_protocol(&self) -> bool {
        !self.corrupts_base64
            && !self.bare_spawn_errors
            && self.protocol == Protocol::Streaming
            && self.kills_on_disconnect
            && self.tracks_leftovers
            && self.jobs_hold_kills
            && self.idle_kill.is_none()
            && self.egress
            && self.lose_callbacks == LoseCallbacks::None
            && self.keep_delay.is_zero()
            && self.faults == NotifyFaults::default()
            && self.enforces_timeout
            && self.reports_job_signal
            && !self.ignores_keys
    }
}

/// One streamed command, as the endpoint ran it.
#[derive(Clone, Debug)]
pub struct StreamRecord {
    /// The command's process group on this host (it leads it).
    pub pgid: u32,
    pub command: String,
    pub args: Vec<String>,
    pub started: Instant,
    /// `None` while it runs.
    pub end: Option<(StreamEnd, Instant)>,
}

/// `Clone` shares the endpoint rather than starting a second one — the request log is behind the
/// same `Arc`. That is what a driver hosting one exec double for a whole run wants: every scenario
/// holds a handle to the same server, at the one address its replicas were started with.
#[derive(Clone)]
pub struct ExecMock {
    pub url: String,
    requests: Arc<Mutex<Vec<ExecRequest>>>,
    streams: Arc<Mutex<Vec<StreamRecord>>>,
    callbacks: Arc<Mutex<Vec<CallbackAttempt>>>,
    /// What restarts the endpoint's execd ([`Self::restart_execd`]): only an endpoint that is execd itself.
    ctl: Option<Arc<tokio::sync::Mutex<Ctl>>>,
}

/// The running execd of a mock, and how to make its successor: the same address, root, state and
/// jobs directories, so a terminal's keeper (a process of its own) and the ledger outlive it.
struct Ctl {
    handle: Option<execd::Handle>,
    addr: std::net::SocketAddr,
    make: Box<dyn Fn() -> execd::Options + Send + Sync>,
    /// The state and jobs directories, which last as long as the mock.
    dirs: tempfile::TempDir,
}

/// The `execd` binary a terminal's keeper is started from: this process is a test binary and does not
/// serve the helper modes. `EXECD_BIN`, else `execd` beside the test binary's `deps` directory.
fn execd_bin() -> Option<PathBuf> {
    if let Some(p) = std::env::var_os("EXECD_BIN").filter(|p| !p.is_empty()) {
        return Some(PathBuf::from(p));
    }
    let exe = std::env::current_exe().ok()?;
    let p = exe.parent()?.parent()?.join("execd");
    p.is_file().then_some(p)
}

#[derive(Clone)]
struct Shared {
    root: PathBuf,
    opts: MockOptions,
    requests: Arc<Mutex<Vec<ExecRequest>>>,
    streams: Arc<Mutex<Vec<StreamRecord>>>,
    jobs: Jobs,
    callbacks: Arc<Mutex<Vec<CallbackAttempt>>>,
    /// The callback client, built on the first attempt.
    client: Arc<tokio::sync::OnceCell<reqwest::Client>>,
    /// Requests open now, and when the last one closed: what [`MockOptions::idle_kill`] watches.
    activity: Arc<Mutex<(usize, Instant)>>,
    /// The kernel's clock starts here.
    epoch: Instant,
}

impl ExecMock {
    /// An endpoint rooted at `root`, with no `HOME` of its own.
    pub async fn start(root: &Path) -> Self {
        Self::start_with_home(root, None).await
    }

    /// A sandbox: commands run with `cwd` defaulting to `root` and `HOME` set to `home`, so `$HOME`
    /// (what `serve --service`'s startup probe asks for) is the sandbox's, never the replica's.
    pub async fn start_with_home(root: &Path, home: Option<&Path>) -> Self {
        Self::start_with(
            root,
            MockOptions {
                home: home.map(Path::to_path_buf),
                ..MockOptions::default()
            },
        )
        .await
    }

    /// An endpoint behaving as `opts` says.
    pub async fn start_with(root: &Path, opts: MockOptions) -> Self {
        Self::serve(crate::ports::tokio_listener().await, root, opts)
    }

    /// As [`Self::start_with_home`], bound where the caller says.
    ///
    /// A test wants an ephemeral loopback port. A **fleet the simulator attached to** needs the
    /// opposite: replicas carry the exec URL in their grant and are started before the driver, so
    /// the address has to be predictable and reachable from another host — which `127.0.0.1:0` is
    /// neither of.
    pub async fn start_on(bind: &str, root: &Path, home: Option<&Path>) -> Self {
        let listener = tokio::net::TcpListener::bind(bind).await.unwrap();
        Self::serve(
            listener,
            root,
            MockOptions {
                home: home.map(Path::to_path_buf),
                ..MockOptions::default()
            },
        )
    }

    /// As [`Self::start_on`], behaving as `opts` says: the endpoint a deployment runs, bound where
    /// its neighbours can reach it.
    pub async fn start_on_with(
        bind: &str,
        root: &Path,
        opts: MockOptions,
    ) -> std::io::Result<Self> {
        let listener = tokio::net::TcpListener::bind(bind).await?;
        Ok(Self::serve(listener, root, opts))
    }

    /// Serve on `listener`, which the endpoint holds for as long as it runs.
    ///
    /// A conforming configuration ([`MockOptions::is_conforming`]) runs execd, the code that ships;
    /// the fault variants run the mock's own server below, which exists to get the protocol wrong
    /// in the ways the conformance verifier must catch.
    fn serve(listener: tokio::net::TcpListener, root: &Path, opts: MockOptions) -> Self {
        let url = format!("http://{}/exec", listener.local_addr().unwrap());
        if opts.is_conforming() {
            return Self::delegate(listener, root, url, &opts);
        }
        if opts.conforming_but_for_job_protocol() {
            return Self::delegate_lacking(listener, root, url, opts);
        }
        let shared = Shared {
            root: root.to_path_buf(),
            opts,
            requests: Arc::default(),
            streams: Arc::default(),
            jobs: Jobs::default(),
            callbacks: Arc::default(),
            client: Arc::default(),
            activity: Arc::new(Mutex::new((0, Instant::now()))),
            epoch: Instant::now(),
        };
        let mock = Self {
            url,
            requests: shared.requests.clone(),
            streams: shared.streams.clone(),
            callbacks: shared.callbacks.clone(),
            ctl: None,
        };
        if let Some(idle) = shared.opts.idle_kill {
            tokio::spawn(idle_killer(shared.clone(), idle));
        }
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                tokio::spawn(serve_one(sock, shared.clone()));
            }
        });
        mock
    }

    /// Run execd on `listener`, recording what the suites ask of [`Self::requests`],
    /// [`Self::streams`] and [`Self::callbacks`] through its observer.
    fn delegate(
        listener: tokio::net::TcpListener,
        root: &Path,
        url: String,
        opts: &MockOptions,
    ) -> Self {
        let dirs = tempfile::tempdir().expect("a state directory");
        let (state, jobs): (PathBuf, PathBuf) =
            (dirs.path().join("state"), dirs.path().join("jobs"));
        let requests: Arc<Mutex<Vec<ExecRequest>>> = Arc::default();
        let streams: Arc<Mutex<Vec<StreamRecord>>> = Arc::default();
        let callbacks: Arc<Mutex<Vec<CallbackAttempt>>> = Arc::default();
        std::fs::create_dir_all(&jobs).expect("a jobs directory");
        let (root, opts, helper) = (root.to_path_buf(), opts.clone(), execd_bin());
        let make: Box<dyn Fn() -> execd::Options + Send + Sync> = {
            let (requests, streams, callbacks) =
                (requests.clone(), streams.clone(), callbacks.clone());
            Box::new(move || {
                let mut o = execd::Options::new(&root);
                o.home = opts.home.clone();
                o.bearer = opts.require_bearer.clone();
                o.heartbeat = opts.heartbeat;
                o.job_output_retention = opts.job_output_cap;
                o.state_dir = Some(state.clone());
                o.jobs_dir = Some(jobs.clone());
                o.helper_exe = helper.clone();
                o.observer = Some(Arc::new(Recorder {
                    requests: requests.clone(),
                    streams: streams.clone(),
                    callbacks: callbacks.clone(),
                    index: Mutex::default(),
                }));
                o
            })
        };
        let addr = listener.local_addr().expect("addr");
        let handle = execd::serve(listener, make()).expect("execd serves");
        Self {
            url,
            requests,
            streams,
            callbacks,
            ctl: Some(Arc::new(tokio::sync::Mutex::new(Ctl {
                handle: Some(handle),
                addr,
                make,
                dirs,
            }))),
        }
    }

    /// execd behind a filter that takes away the job-protocol additions `opts` turns off, so that
    /// each is missing alone: a request loses its `env` or its `stdin_open`, `write` and `signal`
    /// are unknown ops, and a job's stderr frames and `stderr_ranges` are folded into stdout.
    fn delegate_lacking(
        outer: tokio::net::TcpListener,
        root: &Path,
        url: String,
        opts: MockOptions,
    ) -> Self {
        let inner_listener = crate::ports::listener();
        inner_listener.set_nonblocking(true).expect("nonblocking");
        let inner_url = format!("http://{}/exec", inner_listener.local_addr().expect("addr"));
        let inner = Self::delegate(
            tokio::net::TcpListener::from_std(inner_listener).expect("listener"),
            root,
            inner_url.clone(),
            &opts,
        );
        let mock = Self { url, ..inner };
        let client = reqwest::Client::new();
        tokio::spawn(async move {
            while let Ok((sock, _)) = outer.accept().await {
                tokio::spawn(lacking_one(
                    sock,
                    inner_url.clone(),
                    client.clone(),
                    opts.clone(),
                ));
            }
        });
        mock
    }

    /// Restart the endpoint as `SIGHUP` restarts execd: the old server stops and leaves its jobs
    /// (and a terminal's keeper) running, and a new one serves the same address and finds them in
    /// the ledger. `Err` for an endpoint that is not execd.
    pub async fn restart_execd(&self) -> Result<(), String> {
        let ctl = self.ctl.as_ref().ok_or("this endpoint is not execd")?;
        let mut c = ctl.lock().await;
        if let Some(h) = c.handle.take() {
            h.restart().await;
        }
        let mut last = String::new();
        for _ in 0..100 {
            match tokio::net::TcpListener::bind(c.addr).await {
                Ok(l) => {
                    c.handle = Some(execd::serve(l, (c.make)()).map_err(|e| e.to_string())?);
                    return Ok(());
                }
                Err(e) => last = e.to_string(),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(format!("the address did not come back: {last}"))
    }

    /// Kill every terminal keeper of this endpoint (its jobs directory names them).
    pub async fn kill_keepers(&self) -> Result<usize, String> {
        let ctl = self.ctl.as_ref().ok_or("this endpoint is not execd")?;
        let needle = ctl
            .lock()
            .await
            .dirs
            .path()
            .join("jobs")
            .to_string_lossy()
            .into_owned();
        let mut n = 0;
        for e in std::fs::read_dir("/proc")
            .map_err(|e| e.to_string())?
            .flatten()
        {
            let Ok(raw) = std::fs::read(e.path().join("cmdline")) else {
                continue;
            };
            let text = String::from_utf8_lossy(&raw).replace('\0', " ");
            if text.contains("--execd-run-as-helper keep ")
                && text.contains(&needle)
                && let Ok(pid) = e.file_name().to_string_lossy().parse::<i32>()
            {
                let _ = std::process::Command::new("kill")
                    .args(["-KILL", &pid.to_string()])
                    .status();
                n += 1;
            }
        }
        Ok(n)
    }

    pub fn requests(&self) -> Vec<ExecRequest> {
        self.requests.lock().unwrap().clone()
    }

    /// Every request body, for suites that only care about the protocol.
    pub fn bodies(&self) -> Vec<Value> {
        self.requests().into_iter().map(|r| r.body).collect()
    }

    /// Every notify callback attempt so far, in the order they ended.
    pub fn callbacks(&self) -> Vec<CallbackAttempt> {
        self.callbacks.lock().unwrap().clone()
    }

    /// Every streamed command so far, in the order they started.
    pub fn streams(&self) -> Vec<StreamRecord> {
        self.streams.lock().unwrap().clone()
    }

    /// The streamed commands whose arguments mention `needle` — how a suite finds *its* command
    /// among the probes.
    pub fn streams_running(&self, needle: &str) -> Vec<StreamRecord> {
        self.streams()
            .into_iter()
            .filter(|s| s.args.iter().any(|a| a.contains(needle)))
            .collect()
    }

    /// Wait (bounded) until a streamed command mentioning `needle` has started; its record.
    pub async fn wait_for_stream(&self, needle: &str, within: Duration) -> Option<StreamRecord> {
        let deadline = Instant::now() + within;
        loop {
            if let Some(s) = self.streams_running(needle).into_iter().next() {
                return Some(s);
            }
            if Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Wait (bounded) until the stream for `pgid` has ended; how it ended.
    pub async fn wait_for_end(&self, pgid: u32, within: Duration) -> Option<StreamEnd> {
        let deadline = Instant::now() + within;
        loop {
            let end = self
                .streams()
                .into_iter()
                .find(|s| s.pgid == pgid)
                .and_then(|s| s.end.map(|(e, _)| e));
            if end.is_some() || Instant::now() >= deadline {
                return end;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Whether any process is still in group `pgid` (`kill -0 -- -pgid`). A zombie counts until it is
/// reaped, so callers poll with [`wait_group_gone`].
pub fn group_alive(pgid: u32) -> bool {
    std::process::Command::new("kill")
        .args(["-0", "--", &format!("-{pgid}")])
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Wait (bounded) for every process in group `pgid` to be gone.
pub async fn wait_group_gone(pgid: u32, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    while group_alive(pgid) {
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    true
}

fn kill_group(pgid: u32) {
    let _ = std::process::Command::new("kill")
        .args(["-KILL", "--", &format!("-{pgid}")])
        .stderr(std::process::Stdio::null())
        .status();
}

/// Read one request: headers, then `Content-Length` bytes of JSON body.
async fn read_request(sock: &mut tokio::net::TcpStream) -> Option<(Vec<(String, String)>, Value)> {
    let (mut buf, mut chunk) = (Vec::new(), [0u8; 64 * 1024]);
    let (mut need, mut head_end) = (0usize, None);
    let mut headers = Vec::new();
    loop {
        let n = sock.read(&mut chunk).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if head_end.is_none()
            && let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n")
        {
            head_end = Some(p + 4);
            let head = String::from_utf8_lossy(&buf[..p]).into_owned();
            for line in head.lines().skip(1) {
                if let Some((name, value)) = line.split_once(':') {
                    headers.push((name.trim().to_lowercase(), value.trim().to_string()));
                }
            }
            need = headers
                .iter()
                .find(|(n, _)| n == "content-length")
                .and_then(|(_, v)| v.parse().ok())
                .unwrap_or(0);
        }
        if head_end.is_some_and(|h| buf.len() >= h + need) {
            break;
        }
    }
    let req: Value =
        serde_json::from_slice(&buf[head_end.unwrap_or(buf.len())..]).unwrap_or(json!({}));
    Some((headers, req))
}

/// What execd tells its observer, kept for the suites that ask what the endpoint saw.
struct Recorder {
    requests: Arc<Mutex<Vec<ExecRequest>>>,
    streams: Arc<Mutex<Vec<StreamRecord>>>,
    callbacks: Arc<Mutex<Vec<CallbackAttempt>>>,
    /// Which record each running stream is, by execd's number for it.
    index: Mutex<std::collections::HashMap<u64, usize>>,
}

impl execd::Observer for Recorder {
    fn request(&self, headers: &[(String, String)], body: &Value) {
        self.requests.lock().unwrap().push(ExecRequest {
            headers: headers.to_vec(),
            body: body.clone(),
        });
    }

    fn stream_started(&self, start: &execd::StreamStart) {
        let mut streams = self.streams.lock().unwrap();
        streams.push(StreamRecord {
            pgid: start.pgid,
            command: start.command.clone(),
            args: start.args.clone(),
            started: start.at,
            end: None,
        });
        self.index
            .lock()
            .unwrap()
            .insert(start.seq, streams.len() - 1);
    }

    fn stream_ended(&self, seq: u64, end: StreamEnd, at: Instant) {
        if let Some(i) = self.index.lock().unwrap().remove(&seq) {
            self.streams.lock().unwrap()[i].end = Some((end, at));
        }
    }

    fn callback(&self, attempt: &CallbackAttempt) {
        self.callbacks.lock().unwrap().push(attempt.clone());
    }
}

/// Counts a request as open for as long as it lives — for [`MockOptions::idle_kill`].
struct Open(Arc<Mutex<(usize, Instant)>>);

impl Open {
    fn new(activity: &Arc<Mutex<(usize, Instant)>>) -> Self {
        activity.lock().unwrap().0 += 1;
        Self(activity.clone())
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        let mut a = self.0.lock().unwrap();
        a.0 -= 1;
        a.1 = Instant::now();
    }
}

async fn serve_one(mut sock: tokio::net::TcpStream, shared: Shared) {
    let _open = Open::new(&shared.activity);
    let Some((headers, req)) = read_request(&mut sock).await else {
        return;
    };
    if let Some(want) = &shared.opts.require_bearer {
        let ok = headers
            .iter()
            .any(|(n, v)| n == "authorization" && v.strip_prefix("Bearer ") == Some(want.as_str()));
        if !ok {
            respond_json(sock, 401, &json!({ "error": "unauthorized" })).await;
            return;
        }
    }
    shared.requests.lock().unwrap().push(ExecRequest {
        headers,
        body: req.clone(),
    });
    if req.get("job").is_some_and(Value::is_object) {
        serve_job(sock, req, shared).await;
        return;
    }
    let wants_stream = req["stream"].as_bool() == Some(true);
    if wants_stream {
        serve_stream(sock, req, shared).await;
    } else {
        serve_envelope(sock, req, shared).await;
    }
}

fn args_of(req: &Value) -> Vec<String> {
    req["args"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// The status of a command that cannot start: 127 when the program is not there, else 126.
fn spawn_code(e: &std::io::Error) -> i32 {
    if e.kind() == std::io::ErrorKind::NotFound {
        127
    } else {
        126
    }
}

/// A command that cannot start, named as the spec asks: the program as sent, and why.
fn spawn_failure(shared: &Shared, req: &Value, e: &std::io::Error) -> String {
    if shared.opts.bare_spawn_errors {
        return e.to_string();
    }
    let command = req["command"].as_str().unwrap_or("true");
    if e.kind() == std::io::ErrorKind::NotFound {
        format!("execd: {command}: command not found\n")
    } else {
        format!("execd: {command}: {e}\n")
    }
}

fn command_for(req: &Value, shared: &Shared) -> tokio::process::Command {
    let mut cmd = tokio::process::Command::new(req["command"].as_str().unwrap_or("true"));
    cmd.args(args_of(req))
        .current_dir(
            req["cwd"]
                .as_str()
                .map_or_else(|| shared.root.clone(), Into::into),
        )
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if let Some(home) = &shared.opts.home {
        cmd.env("HOME", home);
    }
    cmd
}

/// one-shot: run to completion, answer with one object.
async fn serve_envelope(mut sock: tokio::net::TcpStream, req: Value, shared: Shared) {
    let stdin = req["stdin"]
        .as_str()
        .map(|b| base64::engine::general_purpose::STANDARD.decode(b).unwrap());
    let mut cmd = command_for(&req, &shared);
    cmd.stdin(if stdin.is_some() {
        std::process::Stdio::piped()
    } else {
        std::process::Stdio::null()
    })
    .process_group(0);
    let deadline = req["timeout_ms"]
        .as_u64()
        .filter(|_| shared.opts.enforces_timeout)
        .map(Duration::from_millis);
    let payload = match cmd.spawn() {
        Ok(mut child) => {
            let pgid = child.id();
            let pipe = child.stdin.take();
            let feed = async move {
                if let (Some(mut pipe), Some(bytes)) = (pipe, stdin) {
                    let _ = pipe.write_all(&bytes).await;
                }
            };
            let run = async { tokio::join!(child.wait_with_output(), feed) };
            let finished = match deadline {
                Some(limit) => tokio::time::timeout(limit, run).await.ok(),
                None => Some(run.await),
            };
            match finished {
                Some((out, ())) => {
                    let o = out.unwrap();
                    use std::os::unix::process::ExitStatusExt as _;
                    // As execd answers: `128 + N` for a command a signal killed.
                    let code = o
                        .status
                        .code()
                        .or_else(|| o.status.signal().map(|n| 128 + n))
                        .unwrap_or(-1);
                    answer(&shared, code, &o.stdout, &o.stderr)
                }
                None => {
                    if let Some(pgid) = pgid {
                        let _ = std::process::Command::new("kill")
                            .args(["-KILL", "--", &format!("-{pgid}")])
                            .stderr(std::process::Stdio::null())
                            .status();
                    }
                    answer(&shared, 124, b"", b"command exceeded its timeout")
                }
            }
        }
        // `Argument list too long` lands here.
        Err(e) => answer(
            &shared,
            spawn_code(&e),
            b"",
            spawn_failure(&shared, &req, &e).as_bytes(),
        ),
    };
    let body = payload.to_string();
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = sock.write_all(resp.as_bytes()).await;
    let _ = sock.shutdown().await;
}

/// One frame as an HTTP/1.1 chunk: the JSON line plus its newline.
fn chunk(frame: &Value) -> Vec<u8> {
    let line = format!("{frame}\n");
    let mut out = format!("{:x}\r\n", line.len()).into_bytes();
    out.extend_from_slice(line.as_bytes());
    out.extend_from_slice(b"\r\n");
    out
}

/// A one-shot answer: `stdout` and `stderr` are base64, corrupted when the endpoint is told to.
fn answer(shared: &Shared, code: i32, stdout: &[u8], stderr: &[u8]) -> Value {
    let enc = |b: &[u8]| {
        let mut s = b64(b);
        if shared.opts.corrupts_base64 {
            s.insert(0, '!');
        }
        s
    };
    json!({ "exit_code": code, "stdout": enc(stdout), "stderr": enc(stderr) })
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// The most raw output one frame carries: the spec's ceiling.
const FRAME_MAX: usize = 64 * 1024;

/// Read `pipe` into `key` frames of at most [`FRAME_MAX`] bytes as they arrive — or, `buffered`, into
/// one frame at EOF.
fn pump<R: tokio::io::AsyncRead + Unpin + Send + 'static>(
    pipe: Option<R>,
    key: &'static str,
    tx: tokio::sync::mpsc::UnboundedSender<Value>,
    buffered: bool,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let Some(mut pipe) = pipe else { return };
        let mut held = Vec::new();
        let mut buf = vec![0u8; FRAME_MAX];
        while let Ok(n) = pipe.read(&mut buf).await {
            if n == 0 {
                break;
            }
            if buffered {
                held.extend_from_slice(&buf[..n]);
            } else if tx.send(json!({ key: b64(&buf[..n]) })).is_err() {
                return;
            }
        }
        if buffered && !held.is_empty() {
            let _ = tx.send(json!({ key: b64(&held) }));
        }
    })
}

/// streaming: frames as the command produces them; the process group dies with the connection.
async fn serve_stream(sock: tokio::net::TcpStream, req: Value, shared: Shared) {
    let (mut rd, mut wr) = sock.into_split();
    let head = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n";
    if wr.write_all(head.as_bytes()).await.is_err() {
        return;
    }
    let mut cmd = command_for(&req, &shared);
    cmd.stdin(std::process::Stdio::null()).process_group(0);
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            let mut out =
                chunk(&json!({ "stderr": b64(spawn_failure(&shared, &req, &e).as_bytes()) }));
            out.extend(chunk(&json!({ "exit_code": spawn_code(&e) })));
            out.extend_from_slice(b"0\r\n\r\n");
            let _ = wr.write_all(&out).await;
            let _ = wr.shutdown().await;
            return;
        }
    };
    let pgid = child.id().unwrap_or(0);
    let index = {
        let mut streams = shared.streams.lock().unwrap();
        streams.push(StreamRecord {
            pgid,
            command: req["command"].as_str().unwrap_or("").to_string(),
            args: args_of(&req),
            started: Instant::now(),
            end: None,
        });
        streams.len() - 1
    };
    let finish = |end: StreamEnd| {
        shared.streams.lock().unwrap()[index].end = Some((end, Instant::now()));
    };

    // Frames from the pipe readers and the heartbeat funnel through one writer, so each stream's
    // frames stay in order and a failed write (the client is gone) is noticed in one place.
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let buffered = shared.opts.protocol == Protocol::Buffered;
    let out_task = pump(child.stdout.take(), "stdout", tx.clone(), buffered);
    let err_task = pump(child.stderr.take(), "stderr", tx.clone(), buffered);

    let timeout = Duration::from_millis(req["timeout_ms"].as_u64().unwrap_or(120_000));
    let deadline = tokio::time::Instant::now() + timeout;
    let mut heartbeat = tokio::time::interval(shared.opts.heartbeat);
    heartbeat.tick().await;
    let mut probe = [0u8; 1];
    enum Why {
        Exited(std::process::ExitStatus),
        TimedOut,
        Gone,
    }
    // Set once the shell has exited leaving processes of its group running: the stream goes on
    // until they are gone.
    let mut shell: Option<std::process::ExitStatus> = None;
    let mut leftovers = tokio::time::interval(Duration::from_millis(50));
    let why = loop {
        tokio::select! {
            status = child.wait(), if shell.is_none() => match status {
                Ok(s) if shared.opts.tracks_leftovers && group_alive(pgid) => {
                    use std::os::unix::process::ExitStatusExt as _;
                    let code = s.code().unwrap_or_else(|| 128 + s.signal().unwrap_or(0));
                    // What the shell printed goes first: forward output until the pipes have been
                    // quiet for the 100 ms settle (at most a second: a chatty leftover never goes
                    // quiet), then say it exited.
                    let mut gone = false;
                    let settle_by = tokio::time::Instant::now() + Duration::from_secs(1);
                    while let Ok(Some(frame)) = tokio::time::timeout(
                        Duration::from_millis(100)
                            .min(settle_by.saturating_duration_since(tokio::time::Instant::now())),
                        rx.recv(),
                    )
                    .await
                    {
                        if wr.write_all(&chunk(&frame)).await.is_err() {
                            gone = true;
                            break;
                        }
                    }
                    if gone || wr.write_all(&chunk(&json!({ "shell_exit": code }))).await.is_err() {
                        break Why::Gone;
                    }
                    shell = Some(s);
                }
                Ok(s) => break Why::Exited(s),
                Err(_) => break Why::Gone,
            },
            _ = leftovers.tick(), if shell.is_some() => {
                if !group_alive(pgid) && let Some(s) = shell {
                    break Why::Exited(s);
                }
            }
            Some(frame) = rx.recv() => {
                if wr.write_all(&chunk(&frame)).await.is_err() {
                    break Why::Gone;
                }
            }
            _ = heartbeat.tick(), if !buffered => {
                if wr.write_all(&chunk(&json!({}))).await.is_err() {
                    break Why::Gone;
                }
            }
            // The request is fully read, so anything here — EOF above all — means the client left.
            _ = rd.read(&mut probe) => break Why::Gone,
            () = tokio::time::sleep_until(deadline) => break Why::TimedOut,
        }
    };

    let final_frame = match why {
        Why::Gone => {
            let killed = shared.opts.kills_on_disconnect;
            if killed {
                kill_group(pgid);
                let _ = child.wait().await;
            } else {
                // Leave it running, as a non-conforming endpoint would; drop must not reap it.
                std::mem::forget(child);
            }
            out_task.abort();
            err_task.abort();
            finish(StreamEnd::Disconnected { killed });
            return;
        }
        Why::TimedOut => {
            kill_group(pgid);
            let _ = child.wait().await;
            json!({ "timed_out": true })
        }
        Why::Exited(status) => {
            use std::os::unix::process::ExitStatusExt as _;
            match (status.code(), status.signal()) {
                (Some(code), _) => json!({ "exit_code": code }),
                (None, Some(sig)) => json!({ "signal": sig }),
                (None, None) => json!({ "exit_code": -1 }),
            }
        }
    };
    // Drain what the pipes still hold; a detached grandchild keeping them open is released after a
    // short grace, as the local runner does.
    drop(tx);
    let (mut out_task, mut err_task) = (out_task, err_task);
    let drained = async {
        let _ = (&mut out_task).await;
        let _ = (&mut err_task).await;
    };
    let _ = tokio::time::timeout(Duration::from_millis(200), drained).await;
    out_task.abort();
    err_task.abort();
    let mut tail = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        tail.extend(chunk(&frame));
    }
    tail.extend(chunk(&final_frame));
    tail.extend_from_slice(b"0\r\n\r\n");
    let ok = wr.write_all(&tail).await.is_ok();
    let _ = wr.shutdown().await;
    finish(match (ok, &final_frame) {
        (_, f) if f.get("timed_out").is_some() => StreamEnd::TimedOut,
        _ => StreamEnd::Finished,
    });
}

// ---------------------------------------------------------------------------------------------
// jobs: sandbox jobs, natively.
// ---------------------------------------------------------------------------------------------

/// One job, as the endpoint keeps it.
struct MockJob {
    pgid: u32,
    /// Names this incarnation of the id.
    mark: String,
    command: String,
    args: Vec<String>,
    label: String,
    started: u64,
    ended: u64,
    /// Output bytes `[base, base + out.len())`.
    out: Vec<u8>,
    base: u64,
    shell_exit: Option<i32>,
    end: Option<i32>,
    /// The signal that killed the shell, set with `shell_exit` / `end`.
    signal: Option<i32>,
    kept: bool,
    num: Option<u64>,
    kind: Option<String>,
    seen: u64,
    /// The latest `keep`'s `notify` (notify), if it carried one.
    notify: Option<NotifyTarget>,
    /// When it calls back: the kernel's state, and the attempt or timer it has going.
    notifier: Notifier,
}

/// Every job, by `(scope, id)`, and a counter bumped on every change.
#[derive(Clone)]
struct Jobs {
    map: Arc<Mutex<std::collections::HashMap<(String, String), MockJob>>>,
    changed: Arc<tokio::sync::watch::Sender<u64>>,
}

impl Default for Jobs {
    fn default() -> Self {
        Self {
            map: Arc::default(),
            changed: Arc::new(tokio::sync::watch::Sender::new(0)),
        }
    }
}

impl Jobs {
    fn bump(&self) {
        self.changed.send_modify(|v| *v = v.wrapping_add(1));
    }
}

/// A mark no earlier incarnation of any id has had.
fn fresh_mark(pgid: u32) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    // Hex only, as execd's mark is: a client refuses any other spelling.
    format!("{pgid:016x}{:x}", N.fetch_add(1, Ordering::Relaxed))
}

fn epoch() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// The live (non-zombie) members of group `pgid`.
fn members(pgid: u32) -> Vec<u32> {
    let mut out = Vec::new();
    let Ok(dir) = std::fs::read_dir("/proc") else {
        return out;
    };
    for e in dir.flatten() {
        let Some(pid) = e.file_name().to_str().and_then(|s| s.parse::<u32>().ok()) else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        let Some((_, rest)) = stat.rsplit_once(')') else {
            continue;
        };
        let f: Vec<&str> = rest.split_whitespace().collect();
        if f.len() > 2 && f[0] != "Z" && f[2].parse() == Ok(pgid) {
            out.push(pid);
        }
    }
    out
}

fn signal_group(pgid: u32, sig: &str) {
    let _ = std::process::Command::new("kill")
        .args([sig, "--", &format!("-{pgid}")])
        .stderr(std::process::Stdio::null())
        .status();
}

/// Stop the jobs `pgids` name: `SIGTERM`, up to `grace` for them to go, `SIGKILL`, a second more.
async fn stop_groups(pgids: &[u32], grace: Duration) {
    for &g in pgids {
        signal_group(g, "-TERM");
    }
    let deadline = Instant::now() + grace;
    while pgids.iter().any(|&g| !members(g).is_empty()) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for &g in pgids {
        if !members(g).is_empty() {
            signal_group(g, "-KILL");
        }
    }
    let deadline = Instant::now() + Duration::from_secs(1);
    while pgids.iter().any(|&g| !members(g).is_empty()) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn respond_json(mut sock: tokio::net::TcpStream, status: u16, body: &Value) {
    let body = body.to_string();
    let reason = if status == 200 { "OK" } else { "Error" };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = sock.write_all(resp.as_bytes()).await;
    let _ = sock.shutdown().await;
}

/// `signal` in a `read` or `list` answer, once the job has a code.
fn put_signal(j: &MockJob, obj: &mut Value) {
    if let Some(s) = j
        .signal
        .filter(|_| j.end.is_some() || j.shell_exit.is_some())
    {
        obj["signal"] = json!(s);
    }
}

fn state_of(j: &MockJob) -> (&'static str, Value) {
    match (j.end, j.shell_exit) {
        (Some(c), _) => ("ended", json!(c)),
        (None, Some(c)) => ("exited", json!(c)),
        (None, None) => ("running", Value::Null),
    }
}

async fn serve_job(sock: tokio::net::TcpStream, req: Value, shared: Shared) {
    let job = &req["job"];
    let op = job["op"].as_str().unwrap_or("");
    let scope = job["scope"].as_str().unwrap_or("").to_string();
    let key = |id: &str| (scope.clone(), id.to_string());
    let ids: Vec<String> = job["ids"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let jobs = shared.jobs.clone();
    match op {
        "start" => start_job(sock, req.clone(), shared).await,
        "attach" => {
            let id = job["id"].as_str().unwrap_or("").to_string();
            if !jobs.map.lock().unwrap().contains_key(&key(&id)) {
                return respond_json(sock, 404, &json!({ "error": "no such job" })).await;
            }
            let quiet = job["output"].as_bool() == Some(false);
            let (mark, end) = {
                let map = jobs.map.lock().unwrap();
                let j = &map[&key(&id)];
                (j.mark.clone(), j.base + j.out.len() as u64)
            };
            if job["mark"].as_str().is_some_and(|m| m != mark) {
                return respond_json(sock, 404, &json!({ "error": "no such job" })).await;
            }
            let from = if quiet {
                end
            } else {
                job["offset"].as_u64().unwrap_or(0)
            };
            let head = json!({ "attached": { "mark": mark, "from": from } });
            let _ = stream_job(sock, shared, key(&id), from, false, Some(head), quiet).await;
        }
        "read" => {
            let id = job["id"].as_str().unwrap_or("");
            let offset = job["offset"].as_u64().unwrap_or(0);
            let max = job["max"].as_u64().unwrap_or(0) as usize;
            let body = match jobs.map.lock().unwrap().get(&key(id)) {
                None => json!({ "state": "gone", "offset": 0, "end": 0, "data": "" }),
                Some(j) => {
                    let (state, code) = state_of(j);
                    let from = offset.max(j.base);
                    let at = (from - j.base) as usize;
                    let to = (at + max).min(j.out.len());
                    let data = if at < j.out.len() {
                        &j.out[at..to]
                    } else {
                        &[][..]
                    };
                    let mut body = json!({
                        "state": state,
                        "code": code,
                        "offset": from,
                        "end": j.base + j.out.len() as u64,
                        "data": b64(data),
                    });
                    put_signal(j, &mut body);
                    body
                }
            };
            respond_json(sock, 200, &body).await;
        }
        "keep" | "seen" => {
            let id = job["id"].as_str().unwrap_or("");
            // notify: a `notify` that fails the grammar refuses the whole `keep`, before anything is
            // recorded. The reason never quotes the token.
            let notify = match job.get("notify") {
                Some(n) if op == "keep" => match parse_notify(n) {
                    Ok(t) => Some(t),
                    Err(_) if shared.opts.faults.accepts_any_notify => Some(NotifyTarget {
                        url: n["url"].as_str().unwrap_or("").to_string(),
                        token: n["token"].as_str().unwrap_or("").to_string(),
                    }),
                    Err(why) => {
                        return respond_json(
                            sock,
                            400,
                            &json!({ "error": format!("refused notify: {why}") }),
                        )
                        .await;
                    }
                },
                _ => None,
            };
            let found = {
                let mut map = jobs.map.lock().unwrap();
                match map.get_mut(&key(id)) {
                    Some(j) => {
                        if op == "keep" {
                            j.kept = true;
                            j.num = job["num"].as_u64();
                            j.kind = job["kind"].as_str().map(str::to_string);
                            j.seen = job["seen"].as_u64().unwrap_or(j.seen);
                            // The latest keep governs: with notify it replaces the job's (and its
                            // proof abandons whatever was in flight), without it removes it.
                            let faults = &shared.opts.faults;
                            let event = exec_notify::Event::Keep {
                                notify: notify.is_some(),
                            };
                            let ignored = faults.plain_keep_keeps_notify && notify.is_none();
                            let keep_old =
                                faults.keeps_first_notify && notify.is_some() && j.notify.is_some();
                            if !ignored {
                                if !keep_old {
                                    j.notify = notify;
                                }
                                feed(&shared, j, &key(id), event);
                            }
                        } else {
                            j.seen = job["offset"].as_u64().unwrap_or(j.seen);
                        }
                        true
                    }
                    None => false,
                }
            };
            if found {
                if op == "keep" && !shared.opts.keep_delay.is_zero() {
                    tokio::time::sleep(shared.opts.keep_delay).await;
                }
                if op == "keep"
                    && shared.opts.faults.keep_waits_for_proof
                    && job.get("notify").is_some()
                {
                    let since = Instant::now();
                    while since.elapsed() < ATTEMPT_TIMEOUT
                        && !shared.callbacks.lock().unwrap().iter().any(|a| {
                            a.id == id && a.kind == CallbackKind::Proof && a.started >= since
                        })
                    {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
                respond_json(sock, 200, &json!({})).await;
            } else {
                respond_json(sock, 404, &json!({ "error": "no such job" })).await;
            }
        }
        "kill" | "wipe" => {
            let grace = Duration::from_millis(job["grace_ms"].as_u64().unwrap_or(300));
            let targets: Vec<(String, u32)> = {
                let map = jobs.map.lock().unwrap();
                map.iter()
                    .filter(|((sc, id), j)| {
                        *sc == scope && j.end.is_none() && (op == "wipe" || ids.contains(id))
                    })
                    .map(|((_, id), j)| (id.clone(), j.pgid))
                    .collect()
            };
            let pgids: Vec<u32> = targets.iter().map(|(_, g)| *g).collect();
            stop_groups(&pgids, grace).await;
            let mut survivors = Vec::new();
            for (id, g) in &targets {
                let left = members(*g);
                if !left.is_empty() {
                    survivors.push(json!({ "id": id, "pids": left }));
                }
            }
            let remove = op == "wipe" || job["remove"].as_bool() == Some(true);
            if remove {
                let mut map = jobs.map.lock().unwrap();
                map.retain(|(sc, id), j| {
                    let named = *sc == scope && (op == "wipe" || ids.contains(id));
                    !(named && members(j.pgid).is_empty())
                });
            }
            jobs.bump();
            respond_json(sock, 200, &json!({ "survivors": survivors })).await;
        }
        "remove" => {
            let marks = job["marks"].as_object();
            let (mut running, mut mismatch) = (Vec::new(), Vec::new());
            jobs.map.lock().unwrap().retain(|(sc, id), j| {
                if *sc != scope || !ids.contains(id) {
                    return true;
                }
                if marks
                    .and_then(|m| m.get(id))
                    .and_then(Value::as_str)
                    .is_some_and(|m| m != j.mark)
                {
                    mismatch.push(id.clone());
                    return true;
                }
                if j.end.is_some() || members(j.pgid).is_empty() {
                    return false;
                }
                running.push(id.clone());
                true
            });
            jobs.bump();
            respond_json(
                sock,
                200,
                &json!({ "running": running, "mismatch": mismatch }),
            )
            .await;
        }
        "list" => {
            let list: Vec<Value> = jobs
                .map
                .lock()
                .unwrap()
                .iter()
                .filter(|((sc, _), _)| *sc == scope)
                .map(|((_, id), j)| {
                    let (state, code) = state_of(j);
                    let mut entry = json!({
                        "id": id,
                        "mark": j.mark,
                        "command": j.command,
                        "args": j.args,
                        "outputStart": j.base,
                        "outputEnd": j.base + j.out.len() as u64,
                        "state": state,
                        "code": code,
                        "kept": j.kept,
                        "num": j.num,
                        "kind": j.kind,
                        "seen": j.seen,
                        "started": j.started,
                        "ended": j.ended,
                        "label": j.label,
                        "notify": j.notify.as_ref().filter(|_| shared.opts.faults.token_in_list)
                            .map(|n| json!({ "url": n.url, "token": n.token })),
                    });
                    put_signal(j, &mut entry);
                    entry
                })
                .collect();
            respond_json(sock, 200, &json!({ "jobs": list })).await;
        }
        other => {
            respond_json(
                sock,
                400,
                &json!({ "error": format!("unknown job op {other:?}") }),
            )
            .await
        }
    }
}

/// Start a job: its own process group, its output kept in memory under the cap, its end recorded
/// once the group is empty.
async fn start_job(sock: tokio::net::TcpStream, req: Value, shared: Shared) {
    let job = &req["job"];
    let scope = job["scope"].as_str().unwrap_or("").to_string();
    let id = job["id"].as_str().unwrap_or("").to_string();
    let hold = job["hold"].as_bool() == Some(true);
    let key = (scope, id);
    if shared.jobs.map.lock().unwrap().contains_key(&key) {
        return respond_json(sock, 409, &json!({ "error": "the job exists" })).await;
    }
    let mut cmd = command_for(&req, &shared);
    cmd.stdin(std::process::Stdio::null())
        .process_group(0)
        .kill_on_drop(false);
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => return respond_json(sock, 500, &json!({ "error": e.to_string() })).await,
    };
    let pgid = child.id().unwrap_or(0);
    let mark = fresh_mark(pgid);
    shared.jobs.map.lock().unwrap().insert(
        key.clone(),
        MockJob {
            pgid,
            mark: mark.clone(),
            command: req["command"].as_str().unwrap_or("").to_string(),
            args: args_of(&req),
            label: job["label"].as_str().unwrap_or("").to_string(),
            started: epoch(),
            ended: 0,
            out: Vec::new(),
            base: 0,
            shell_exit: None,
            end: None,
            signal: None,
            kept: !hold,
            num: None,
            kind: (!hold).then(|| "background".to_string()),
            seen: 0,
            notify: None,
            notifier: Notifier::default(),
        },
    );
    // Both pipes into one buffer, in arrival order.
    let pump = |pipe: Option<Box<dyn tokio::io::AsyncRead + Unpin + Send>>| {
        let jobs = shared.jobs.clone();
        let key = key.clone();
        let cap = shared.opts.job_output_cap;
        tokio::spawn(async move {
            let Some(mut pipe) = pipe else { return };
            let mut buf = vec![0u8; FRAME_MAX];
            while let Ok(n) = pipe.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                if let Some(j) = jobs.map.lock().unwrap().get_mut(&key) {
                    j.out.extend_from_slice(&buf[..n]);
                    if j.out.len() > cap {
                        let drop_n = j.out.len() - cap;
                        j.out.drain(..drop_n);
                        j.base += drop_n as u64;
                    }
                }
                jobs.bump();
            }
        })
    };
    let out_task = pump(child.stdout.take().map(|p| Box::new(p) as Box<_>));
    let err_task = pump(child.stderr.take().map(|p| Box::new(p) as Box<_>));
    {
        let jobs = shared.jobs.clone();
        let key = key.clone();
        let shared = shared.clone();
        tokio::spawn(async move {
            use std::os::unix::process::ExitStatusExt as _;
            let status = child.wait().await;
            let signal = status
                .as_ref()
                .ok()
                .filter(|s| s.code().is_none())
                .and_then(|s| s.signal())
                .filter(|_| shared.opts.reports_job_signal);
            let code = status
                .map(|s| s.code().unwrap_or_else(|| 128 + s.signal().unwrap_or(0)))
                .unwrap_or(-1);
            if !members(pgid).is_empty() {
                // The moment a held stream would send `shell_exit`: notify calls back.
                if let Some(j) = jobs.map.lock().unwrap().get_mut(&key) {
                    j.shell_exit = Some(code);
                    j.signal = signal;
                    if !shared.opts.faults.no_shell_exit_callback {
                        change(&shared, j, &key);
                    }
                }
                jobs.bump();
                while !members(pgid).is_empty() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            let drained = async {
                let _ = out_task.await;
                let _ = err_task.await;
            };
            let _ = tokio::time::timeout(Duration::from_millis(200), drained).await;
            // The end is observable from here on: notify calls back.
            if let Some(j) = jobs.map.lock().unwrap().get_mut(&key) {
                j.end = Some(code);
                j.signal = signal;
                j.ended = epoch();
                change(&shared, j, &key);
            }
            jobs.bump();
        });
    }
    if hold {
        // A held start is a stream like any other: recorded, with how it ended.
        let index = {
            let mut streams = shared.streams.lock().unwrap();
            streams.push(StreamRecord {
                pgid,
                command: req["command"].as_str().unwrap_or("").to_string(),
                args: args_of(&req),
                started: Instant::now(),
                end: None,
            });
            streams.len() - 1
        };
        let mut head = json!({ "started": pgid, "mark": mark });
        if !shared.opts.ignores_keys {
            echo_key(&mut head, job);
        }
        let end = stream_job(sock, shared.clone(), key, 0, true, Some(head), false).await;
        shared.streams.lock().unwrap()[index].end = Some((end, Instant::now()));
    } else {
        let mut answer = json!({ "started": pgid, "mark": mark });
        if !shared.opts.ignores_keys {
            echo_key(&mut answer, job);
        }
        respond_json(sock, 200, &answer).await;
    }
}

/// An endpoint that keeps start keys echoes the key it was sent beside `started`.
fn echo_key(answer: &mut Value, job: &Value) {
    if let Some(k) = job["idempotency_key"].as_str() {
        answer["key"] = json!(k);
    }
}

/// Stream a job's output from `offset` to its end. `started`: a held start, which says so first —
/// and whose job dies with the connection unless it was kept by then. How the stream ended.
async fn stream_job(
    sock: tokio::net::TcpStream,
    shared: Shared,
    key: (String, String),
    offset: u64,
    hold: bool,
    first: Option<Value>,
    quiet: bool,
) -> StreamEnd {
    let (mut rd, mut wr) = sock.into_split();
    let head = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n";
    let mut gone = wr.write_all(head.as_bytes()).await.is_err();
    if let (false, Some(first)) = (gone, first) {
        gone = wr.write_all(&chunk(&first)).await.is_err();
    }
    let mut changed = shared.jobs.changed.subscribe();
    let mut sent = offset;
    let mut shell_told = false;
    let mut probe = [0u8; 1];
    while !gone {
        changed.mark_unchanged();
        enum Next {
            Frame(Value),
            End(i32, Option<i32>, u64),
            Wait,
            Missing,
        }
        let next = {
            let map = shared.jobs.map.lock().unwrap();
            match map.get(&key) {
                None => Next::Missing,
                Some(j) => {
                    let total = j.base + j.out.len() as u64;
                    if quiet {
                        sent = total;
                    }
                    if sent < j.base {
                        let n = j.base - sent;
                        sent = j.base;
                        Next::Frame(json!({ "gap": n }))
                    } else if sent < total {
                        let at = (sent - j.base) as usize;
                        let to = (at + FRAME_MAX).min(j.out.len());
                        sent += (to - at) as u64;
                        Next::Frame(json!({ "stdout": b64(&j.out[at..to]) }))
                    } else if let (Some(c), false) = (j.shell_exit, shell_told) {
                        shell_told = true;
                        Next::Frame(json!({ "shell_exit": c }))
                    } else if let Some(c) = j.end {
                        Next::End(c, j.signal, j.ended)
                    } else {
                        Next::Wait
                    }
                }
            }
        };
        match next {
            Next::Frame(f) => gone = wr.write_all(&chunk(&f)).await.is_err(),
            Next::End(c, signal, ended) => {
                // The end carries the same time `list` reports, once the job has one.
                let mut last = match signal {
                    Some(s) => json!({ "signal": s }),
                    None => json!({ "exit_code": c }),
                };
                if ended > 0 {
                    last["ended"] = json!(ended);
                }
                let mut tail = chunk(&last);
                tail.extend_from_slice(b"0\r\n\r\n");
                let _ = wr.write_all(&tail).await;
                let _ = wr.shutdown().await;
                return StreamEnd::Finished;
            }
            Next::Missing => {
                let mut tail = chunk(&json!({ "error": "the job is gone" }));
                tail.extend_from_slice(b"0\r\n\r\n");
                let _ = wr.write_all(&tail).await;
                return StreamEnd::Finished;
            }
            Next::Wait => {
                tokio::select! {
                    _ = changed.changed() => {}
                    () = tokio::time::sleep(shared.opts.heartbeat) => {
                        gone = wr.write_all(&chunk(&json!({}))).await.is_err();
                    }
                    _ = rd.read(&mut probe) => gone = true,
                }
            }
        }
    }
    // The connection is gone before the job's end: a held job nobody kept dies with it.
    if hold && shared.opts.jobs_hold_kills {
        let pgid = {
            let map = shared.jobs.map.lock().unwrap();
            map.get(&key)
                .filter(|j| !j.kept && j.end.is_none())
                .map(|j| j.pgid)
        };
        if let Some(g) = pgid {
            signal_group(g, "-KILL");
            return StreamEnd::Disconnected { killed: true };
        }
    }
    StreamEnd::Disconnected { killed: false }
}

// ---------------------------------------------------------------------------------------------
// notify: job notify, natively. The sender is this process, and when it calls back is the kernel's
// to say (`exec_notify::step`, the function every endpoint shares): this side makes the requests.
// ---------------------------------------------------------------------------------------------

// The pieces of notify the endpoint and its observers share are execd's own, re-exported here.
pub use execd::{
    ATTEMPT_TIMEOUT, CallbackAttempt, CallbackKind, NOTIFY_VERSION, NotifyTarget, StreamEnd,
    parse_notify,
};

/// A task the job owns: dropped (by the kernel's `Abandon`, a new timer, or the job's removal), it
/// is aborted.
struct Owned(tokio::task::AbortHandle);

impl Drop for Owned {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The job's notification state, driven by the kernel ([`exec_notify::step`]): this side only
/// carries out its actions — an attempt task, a timer — and feeds back what happened.
#[derive(Default)]
struct Notifier {
    kernel: exec_notify::Job,
    /// What the latest owed callback is, for the attempt log.
    kind: Option<CallbackKind>,
    attempt: Option<Owned>,
    timer: Option<Owned>,
    /// Bumped per attempt and timer begun, so one abandoned while it waited for the lock can tell.
    seq: u64,
}

/// Feed `event` to job `j`'s kernel (under the jobs lock) and carry out what it says.
fn feed(shared: &Shared, j: &mut MockJob, key: &(String, String), event: exec_notify::Event) {
    match event {
        exec_notify::Event::Keep { notify: true } => j.notifier.kind = Some(CallbackKind::Proof),
        exec_notify::Event::Change if j.notifier.kernel.notify => {
            j.notifier.kind = Some(CallbackKind::Change)
        }
        _ => {}
    }
    let now = exec_notify::clock(shared.epoch.elapsed().as_millis());
    let (next, actions) = exec_notify::step_checked(j.notifier.kernel, event, now);
    j.notifier.kernel = next;
    for action in actions {
        match action {
            exec_notify::Action::Abandon => j.notifier.attempt = None,
            exec_notify::Action::Begin { attempt: n } => {
                j.notifier.seq += 1;
                let kind = j.notifier.kind.unwrap_or(CallbackKind::Proof);
                let task = tokio::spawn(run_attempt(
                    shared.clone(),
                    key.clone(),
                    j.notify.clone(),
                    kind,
                    n,
                    j.notifier.seq,
                ));
                j.notifier.attempt = Some(Owned(task.abort_handle()));
            }
            exec_notify::Action::WakeAt(at) => {
                j.notifier.seq += 1;
                let (shared2, key2, seq) = (shared.clone(), key.clone(), j.notifier.seq);
                let task = tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(at.saturating_sub(now))).await;
                    let mut map = shared2.jobs.map.lock().unwrap();
                    if let Some(j) = map.get_mut(&key2)
                        && j.notifier.seq == seq
                    {
                        feed(&shared2, j, &key2, exec_notify::Event::Wake);
                    }
                });
                j.notifier.timer = Some(Owned(task.abort_handle()));
            }
        }
    }
}

/// A state change of `j`, fed to its kernel (unless the endpoint drops changes in flight).
fn change(shared: &Shared, j: &mut MockJob, key: &(String, String)) {
    if shared.opts.faults.drops_changes_in_flight && j.notifier.kernel.in_flight.is_some() {
        return;
    }
    feed(shared, j, key, exec_notify::Event::Change);
}

/// One attempt, then its outcome fed back. A lost callback is never sent, and looks delivered to
/// the sandbox (a path that swallows it); without egress every attempt is a connection error.
async fn run_attempt(
    shared: Shared,
    key: (String, String),
    target: Option<NotifyTarget>,
    kind: CallbackKind,
    n: u32,
    seq: u64,
) {
    let lost = match shared.opts.lose_callbacks {
        LoseCallbacks::None => false,
        LoseCallbacks::Proof => kind == CallbackKind::Proof,
        LoseCallbacks::Changes => kind == CallbackKind::Change,
        LoseCallbacks::All => true,
    };
    let faults = &shared.opts.faults;
    if kind == CallbackKind::Proof && n == 1 && !faults.proof_delay.is_zero() {
        tokio::time::sleep(faults.proof_delay).await;
    }
    let target = target.map(|mut t| {
        if let (CallbackKind::Change, Some(suffix)) = (kind, &faults.end_url_suffix) {
            t.url.push_str(suffix);
        }
        t
    });
    let outcome = match target {
        _ if lost => exec_notify::Outcome::Status(202),
        Some(target) => {
            let started = Instant::now();
            let (status, error) = if shared.opts.egress {
                match attempt(&shared, &target, &key).await {
                    Ok(s) => (Some(s), None),
                    Err(e) => (None, Some(e)),
                }
            } else {
                (None, None)
            };
            shared.callbacks.lock().unwrap().push(CallbackAttempt {
                scope: key.0.clone(),
                id: key.1.clone(),
                url: target.url.clone(),
                kind,
                n,
                started,
                ended: Instant::now(),
                status,
                error,
            });
            match status {
                Some(404) if faults.retries_refusals => exec_notify::Outcome::Status(503),
                Some(s) => exec_notify::Outcome::Status(s),
                None => exec_notify::Outcome::Failed,
            }
        }
        None => exec_notify::Outcome::Failed,
    };
    let mut draw = [0u8; 4];
    let _ = getrandom::fill(&mut draw);
    let mut map = shared.jobs.map.lock().unwrap();
    if let Some(j) = map.get_mut(&key)
        && j.notifier.seq == seq
    {
        j.notifier.attempt = None;
        feed(
            &shared,
            j,
            &key,
            exec_notify::Event::AttemptEnded {
                outcome,
                draw: u32::from_le_bytes(draw),
            },
        );
    }
}

/// One attempt: one `POST`, no redirects, the server verified, 30 s at most. Its status, or why not.
async fn attempt(
    shared: &Shared,
    target: &NotifyTarget,
    key: &(String, String),
) -> Result<u16, String> {
    let client = shared
        .client
        .get_or_init(|| async {
            let _ = rustls::crypto::ring::default_provider().install_default();
            let faults = &shared.opts.faults;
            reqwest::Client::builder()
                .redirect(if faults.follows_redirects {
                    reqwest::redirect::Policy::limited(5)
                } else {
                    reqwest::redirect::Policy::none()
                })
                .tls_danger_accept_invalid_certs(faults.accepts_invalid_certs)
                .timeout(ATTEMPT_TIMEOUT)
                .http1_only()
                .build()
                .expect("the callback client builds")
        })
        .await;
    client
        .post(&target.url)
        .header("Content-Type", "application/json")
        .header("Authorization", format!("Bearer {}", target.token))
        .body(if shared.opts.faults.body_extra_member {
            format!(
                "{{\"type\":\"job_ended\",\"scope\":{},\"id\":{},\"state\":\"ended\"}}",
                Value::from(key.0.as_str()),
                Value::from(key.1.as_str())
            )
        } else {
            exec_notify::body(&key.0, &key.1)
        })
        .send()
        .await
        .map(|r| r.status().as_u16())
        .map_err(|e| {
            let mut msg = e.to_string();
            let mut cause = std::error::Error::source(&e);
            while let Some(c) = cause {
                msg.push_str(": ");
                msg.push_str(&c.to_string());
                cause = c.source();
            }
            msg
        })
}

/// A stand-in for the fleet's side of a callback: an HTTP/1.1 listener on loopback that records
/// every request it reads and answers each with the next scripted [`Answer`] (`200` once the script
/// runs out).
#[derive(Clone)]
pub struct CallbackReceiver {
    /// `http://127.0.0.1:<port>/_beyond/agent?session_id=s1&tenant=t1`: a URL `keep` accepts.
    pub url: String,
    pub addr: std::net::SocketAddr,
    log: Arc<Mutex<Vec<ReceivedCallback>>>,
    script: Arc<Mutex<std::collections::VecDeque<Answer>>>,
}

/// How the receiver answers one request.
#[derive(Clone, Debug)]
pub enum Answer {
    Status(u16),
    /// `302` to this location.
    Redirect(String),
    /// Read the request and never answer.
    Hang,
    /// Answer with this status after this long.
    Slow(Duration, u16),
}

/// One request the receiver read.
#[derive(Clone, Debug)]
pub struct ReceivedCallback {
    pub method: String,
    /// The request target: path and query.
    pub target: String,
    /// Every header, in order, its name as sent.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// When its head arrived.
    pub at: Instant,
}

impl ReceivedCallback {
    /// Every value of header `name` (any case).
    pub fn header_values(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
            .collect()
    }
}

impl CallbackReceiver {
    pub async fn start() -> Self {
        let listener = crate::ports::tokio_listener().await;
        let addr = listener.local_addr().unwrap();
        let me = Self {
            url: format!("http://{addr}/_beyond/agent?session_id=s1&tenant=t1"),
            addr,
            log: Arc::default(),
            script: Arc::default(),
        };
        let (log, script) = (me.log.clone(), me.script.clone());
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                tokio::spawn(receive_one(sock, log.clone(), script.clone()));
            }
        });
        me
    }

    /// Answer the next requests so, in order.
    pub fn script(&self, answers: impl IntoIterator<Item = Answer>) {
        self.script.lock().unwrap().extend(answers);
    }

    /// Every request read so far.
    pub fn received(&self) -> Vec<ReceivedCallback> {
        self.log.lock().unwrap().clone()
    }

    /// Wait (bounded) until `n` requests have arrived; all of them so far.
    pub async fn wait_for(&self, n: usize, within: Duration) -> Vec<ReceivedCallback> {
        let deadline = Instant::now() + within;
        loop {
            let got = self.received();
            if got.len() >= n || Instant::now() >= deadline {
                return got;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

async fn receive_one(
    mut sock: tokio::net::TcpStream,
    log: Arc<Mutex<Vec<ReceivedCallback>>>,
    script: Arc<Mutex<std::collections::VecDeque<Answer>>>,
) {
    let (mut buf, mut chunk) = (Vec::new(), [0u8; 8192]);
    let head_end = loop {
        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break p;
        }
        match sock.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    };
    let at = Instant::now();
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let mut lines = head.split("\r\n");
    let mut first = lines.next().unwrap_or("").split(' ');
    let (method, target) = (
        first.next().unwrap_or("").to_string(),
        first.next().unwrap_or("").to_string(),
    );
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(n, v)| (n.to_string(), v.trim().to_string()))
        .collect();
    let len: usize = headers
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(0);
    let mut body = buf[head_end + 4..].to_vec();
    while body.len() < len {
        match sock.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => body.extend_from_slice(&chunk[..n]),
        }
    }
    log.lock().unwrap().push(ReceivedCallback {
        method,
        target,
        headers,
        body,
        at,
    });
    let answer = script
        .lock()
        .unwrap()
        .pop_front()
        .unwrap_or(Answer::Status(200));
    let resp = match answer {
        Answer::Slow(after, s) => {
            tokio::time::sleep(after).await;
            format!("HTTP/1.1 {s} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        }
        Answer::Status(s) => {
            format!("HTTP/1.1 {s} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        }
        Answer::Redirect(to) => format!(
            "HTTP/1.1 302 Found\r\nLocation: {to}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ),
        Answer::Hang => {
            tokio::time::sleep(Duration::from_secs(3600)).await;
            return;
        }
    };
    let _ = sock.write_all(resp.as_bytes()).await;
    let _ = sock.shutdown().await;
}

/// The vendor's auto-stop: once no request has been open for `idle`, every job's group is killed.
async fn idle_killer(shared: Shared, idle: Duration) {
    loop {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let quiet = {
            let a = shared.activity.lock().unwrap();
            a.0 == 0 && a.1.elapsed() >= idle
        };
        if !quiet {
            continue;
        }
        let groups: Vec<u32> = shared
            .jobs
            .map
            .lock()
            .unwrap()
            .values()
            .filter(|j| j.end.is_none())
            .map(|j| j.pgid)
            .collect();
        for g in groups {
            signal_group(g, "-KILL");
        }
    }
}

/// One connection through [`ExecMock::delegate_lacking`]'s filter.
async fn lacking_one(
    mut sock: tokio::net::TcpStream,
    inner: String,
    client: reqwest::Client,
    opts: MockOptions,
) {
    let Some((headers, mut req)) = read_request(&mut sock).await else {
        return;
    };
    let is_job = req.get("job").is_some_and(Value::is_object);
    if !opts.command_env
        && let Some(o) = req.as_object_mut()
    {
        o.remove("env");
    }
    if let Some(job) = req.get_mut("job").and_then(Value::as_object_mut) {
        let op = job
            .get("op")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if (!opts.job_stdin && op == "write") || (!opts.job_signal_op && op == "signal") {
            let why = format!("unknown job op {op:?}");
            respond_json(sock, 400, &json!({ "error": why })).await;
            return;
        }
        if !opts.job_stdin {
            job.remove("stdin_open");
        }
    }
    let mut post = client.post(&inner).json(&req);
    for (n, v) in &headers {
        if !matches!(
            n.as_str(),
            "host" | "content-length" | "connection" | "transfer-encoding" | "content-type"
        ) {
            post = post.header(n.as_str(), v.as_str());
        }
    }
    let Ok(mut resp) = post.send().await else {
        return;
    };
    let status = resp.status().as_u16();
    let ndjson = resp
        .headers()
        .get("content-type")
        .is_some_and(|v| v.as_bytes().starts_with(b"application/x-ndjson"));
    if !ndjson {
        let body = resp.bytes().await.unwrap_or_default();
        let mut v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        if !opts.splits_job_streams
            && is_job
            && let Some(o) = v.as_object_mut()
        {
            o.remove("stderr_ranges");
        }
        respond_json(sock, status, &v).await;
        return;
    }
    let head = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n";
    if sock.write_all(head.as_bytes()).await.is_err() {
        return;
    }
    let mut pending: Vec<u8> = Vec::new();
    while let Ok(Some(piece)) = resp.chunk().await {
        pending.extend_from_slice(&piece);
        let Some(cut) = pending.iter().rposition(|&b| b == b'\n') else {
            continue;
        };
        let lines: Vec<u8> = pending.drain(..=cut).collect();
        let lines = if !opts.splits_job_streams && is_job {
            String::from_utf8_lossy(&lines)
                .replace("{\"stderr\":", "{\"stdout\":")
                .into_bytes()
        } else {
            lines
        };
        let mut out = format!("{:x}\r\n", lines.len()).into_bytes();
        out.extend_from_slice(&lines);
        out.extend_from_slice(b"\r\n");
        if sock.write_all(&out).await.is_err() {
            return;
        }
    }
    let _ = sock.write_all(b"0\r\n\r\n").await;
    let _ = sock.shutdown().await;
}
