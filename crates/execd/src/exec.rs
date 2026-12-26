//! Running a command: one-shot (one request, one JSON answer) and streaming (the connection is the
//! command's lifetime, output streamed as frames).
//!
//! **Bounds, per command.**
//!
//! - one-shot: the captured output, at most [`crate::Options::max_response_bytes`] (16 MiB, the agent's
//!   own cap) across both pipes. Output past it is read and dropped so the command never blocks on
//!   a full pipe, and the exchange is then answered `422` saying the command ran and its output was
//!   too large, never with the prefix as if it were the output (the agent refuses an answer that
//!   big anyway, and a JSON string is never shorter than the bytes it encodes). Freed when the
//!   answer is built. N concurrent cold callers hold up to N times that.
//! - streaming: two pipe readers with one 64 KiB buffer each, a channel of depth 1 between them and the
//!   writer, a channel of depth 1 to hyper, and hyper's own write buffer (400 KiB by default). The
//!   channels are bounded, so a client that stops reading stalls the readers, the pipes fill and the
//!   command blocks on its own write: memory does not grow. That stall ends with the command's
//!   `timeout_ms` or with the client's disconnect, which includes a peer that is gone without saying so
//!   (`http::peer_lost`), or that has taken nothing for an hour. A client that pauses for less is neither. N concurrent streams hold N times a few hundred KiB.
//! - The process group: killed when the exchange ends any way but a clean finish, by [`GroupSlot`].

use std::os::fd::AsFd;
use std::os::unix::process::ExitStatusExt as _;
use std::pin::Pin;
use std::process::{ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use base64::Engine as _;
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, Sleep};

use crate::fault::{self, At, Who};
use crate::fence;
use crate::frame::{self, READ_BUF};
use crate::http::{self, Line, Request, Resp};
use crate::proc::{self, Proc, locked};
use crate::wire_kernel as wire;
use crate::{Ctx, StreamEnd, StreamStart};

/// How long a sender whose last byte went `since` ago waits before its heartbeat: the kernel's decision
/// (W1), in nanoseconds on tokio's clock.
fn beat_wait(since: Duration, beat: Duration) -> Duration {
    let ns = |d: Duration| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
    Duration::from_nanos(wire::quiet_wait(ns(since), ns(beat)))
}

/// How long, after a command's process exits, to keep reading pipes a descendant may be holding
/// open: the client's own grace (streaming "Ordering").
pub(crate) const PIPE_GRACE: Duration = Duration::from_millis(100);

/// How a pipe reader behaves once its command has exited.
///
/// What the command wrote and had not had read is in the pipe when it exits, and is read before
/// the pipe is let go: the pipe is asked how many bytes it holds (`FIONREAD`) at that moment. The
/// pipe's capacity (`F_GETPIPE_SZ`) is not that number: a pipe can hold more bytes than its
/// nominal size (Linux 7.0 packs large writes into big folios), and a reader that stopped at the
/// capacity dropped the rest of a clean exit's output. A chatty descendant that holds the pipe
/// open is let go once that backlog and [`LATE`] more have been read.
///
/// The grace for a quiet one is measured at the pipe, by the reader that reads it: a read that has
/// waited [`PIPE_GRACE`] on an empty pipe. Measured by whoever awaits the reader, it also counts
/// every moment the reader was runnable but not running. Tokio polls a read before its deadline,
/// so a reader that was starved past the grace still takes what is waiting.
pub(crate) struct AfterExit {
    exited: watch::Receiver<bool>,
    /// Bytes still to read, known once the exit is noticed.
    left: Option<usize>,
}

/// What a descendant that keeps writing after the command's exit may still add: one default pipe.
const LATE: usize = 64 * 1024;

impl AfterExit {
    pub(crate) fn new(exited: &watch::Sender<bool>) -> Self {
        Self {
            exited: exited.subscribe(),
            left: None,
        }
    }

    /// Bytes read into `buf`; `None` when the pipe has closed, or since the command exited has
    /// gone quiet or been read past what it held.
    pub(crate) async fn read<R: tokio::io::AsyncRead + AsFd + Unpin>(
        &mut self,
        pipe: &mut R,
        buf: &mut [u8],
    ) -> Option<usize> {
        if self.left.is_none() {
            if !*self.exited.borrow() {
                // A closed signal reads as exited too: nobody is left to say it is running.
                tokio::select! {
                    r = pipe.read(buf) => return r.ok().filter(|&n| n > 0),
                    _ = self.exited.changed() => {}
                }
            }
            let held = rustix::io::ioctl_fionread(&*pipe)
                .ok()
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(0);
            self.left = Some(held.saturating_add(LATE));
        }
        let left = self.left.as_mut()?;
        if *left == 0 {
            return None;
        }
        let n = tokio::time::timeout(PIPE_GRACE, pipe.read(buf))
            .await
            .ok()?
            .ok()
            .filter(|&n| n > 0)?;
        *left = left.saturating_sub(n);
        Some(n)
    }
}

/// The command a request describes, ready to spawn: its `cwd` (default: the root), `HOME`, and
/// its output's sink. Nothing of execd's own secrets reaches it: every `EXECD_*` variable is removed
/// (the bearer must not be in a command's environment). Under `EXECD_RUN_AS` the switch helper becomes
/// the command, as the target user.
pub(crate) fn command_for(
    ctx: &Ctx,
    req: &Request,
    kind: crate::job_kernel::Kind,
) -> std::process::Command {
    let cwd = req
        .cwd
        .as_deref()
        .map_or_else(|| ctx.opts.root.clone(), Into::into);
    let mut cmd = match &ctx.opts.run_as {
        // The helper changes directory itself, after the switch, so the target's own permissions
        // decide whether it may.
        Some(who) => who.wrap(&req.command, &req.args, &cwd),
        None => {
            let mut cmd = std::process::Command::new(&req.command);
            cmd.args(&req.args).current_dir(&cwd);
            cmd
        }
    };
    // Where its output goes is the kernel's (S1, S2): a pipe execd reads for a command; for a job a
    // spool file, which the job's start sets (`jobs.rs`).
    if matches!(
        crate::job_kernel::output_sink(kind),
        crate::job_kernel::Sink::Pipe
    ) {
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    }
    for name in &ctx.scrub {
        cmd.env_remove(name);
    }
    if let Some(home) = &ctx.opts.home {
        cmd.env("HOME", home);
    }
    // The request's own, last, so it wins over `HOME`; `EXECD_*` was refused at parse, and a job's
    // mark is set after this returns. Under run-as they ride in one blob the helper applies after
    // the switch, never on the root helper's own environment.
    if !req.env_pairs.is_empty() {
        match &ctx.opts.run_as {
            Some(_) => {
                cmd.env(
                    crate::runas::ENV_BLOB,
                    crate::runas::encode_env(&req.env_pairs),
                );
            }
            None => {
                cmd.envs(req.env_pairs.iter().map(|(k, v)| (k, v)));
            }
        }
    }
    cmd
}

/// Why `req` could not be started: the exit status and the one line a shell would print, by the
/// shell's convention. 127 is a program that is not there (`execd: pytest -q: command not found`: the
/// caller put a whole command line in `command`, or misspelled it) and a `cwd` that cannot be
/// entered (`execd: cwd DIR: No such file or directory`, `... Not a directory`). 126 is a program that
/// is there and cannot be run (`execd: /: Permission denied`, a script with a bad interpreter,
/// `Argument list too long`). The name is the one the caller sent, because a bare OS error says
/// neither which file nor which directory. The line ends in a newline, like stderr.
pub(crate) fn spawn_failure(ctx: &Ctx, req: &Request, e: &std::io::Error) -> (i32, String) {
    use std::io::ErrorKind::NotFound;
    let cwd = req
        .cwd
        .as_deref()
        .map_or_else(|| ctx.opts.root.clone(), Into::into);
    if !cwd.is_dir()
        && e.raw_os_error().is_some_and(|n| {
            n == nix::errno::Errno::ENOENT as i32 || n == nix::errno::Errno::ENOTDIR as i32
        })
    {
        return (
            127,
            format!("execd: cwd {}: {}\n", cwd.display(), strip_os_code(e)),
        );
    }
    if e.kind() == NotFound {
        return (127, not_found(&req.command));
    }
    (
        126,
        format!("execd: {}: {}\n", req.command, strip_os_code(e)),
    )
}

/// The line for a program that is not there.
pub(crate) fn not_found(command: &str) -> String {
    format!("execd: {command}: command not found\n")
}

/// An I/O error's text without the ` (os error N)` suffix Rust appends.
pub(crate) fn strip_os_code(e: &std::io::Error) -> String {
    let s = e.to_string();
    match s.rfind(" (os error ") {
        Some(i) => s[..i].to_string(),
        None => s,
    }
}

/// Owns a running command's process group: registered for the shutdown sweep, and killed on drop if
/// anything of it is left. A dropped handler (the client went away, the server is shutting down)
/// therefore never leaves its command behind.
pub(crate) struct GroupSlot {
    ctx: Arc<Ctx>,
    pg: proc::Pg,
}

impl GroupSlot {
    pub fn new(ctx: &Arc<Ctx>, pg: proc::Pg) -> Self {
        ctx.groups.insert(pg, crate::job_kernel::Kind::Command);
        Self {
            ctx: ctx.clone(),
            pg,
        }
    }
}

impl Drop for GroupSlot {
    fn drop(&mut self) {
        self.ctx.groups.remove(self.pg);
        if proc::group_exists(self.pg.id) {
            proc::kill_group(self.pg);
        }
    }
}

fn exit_code(s: ExitStatus) -> i32 {
    s.code().unwrap_or_else(|| 128 + s.signal().unwrap_or(0))
}

// ---------------------------------------------------------------------------------------------
// one-shot
// ---------------------------------------------------------------------------------------------

/// Take up to `n` bytes from `budget`, once. Two callers (stdout and stderr) can run at once on a
/// multi-thread runtime; a load followed by `fetch_sub` would let both keep the same remainder and,
/// once the counter wraps, keep every later byte. `compare_exchange` publishes one remainder to one
/// caller. `0` means nothing is left.
fn reserve(budget: &AtomicUsize, n: usize) -> usize {
    loop {
        let left = budget.load(Ordering::Relaxed);
        let take = n.min(left);
        if take == 0
            || budget
                .compare_exchange_weak(left, left - take, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            return take;
        }
    }
}

/// Read `pipe` into `into` as it arrives, keeping at most what is left of `budget` across both
/// pipes; the rest is read and dropped.
async fn capture<R: tokio::io::AsyncRead + AsFd + Unpin>(
    mut pipe: R,
    into: Arc<std::sync::Mutex<Vec<u8>>>,
    budget: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
    mut after: AfterExit,
) {
    let mut buf = vec![0u8; READ_BUF];
    while let Some(n) = after.read(&mut pipe, &mut buf).await {
        let take = reserve(&budget, n);
        if take < n {
            dropped.store(true, Ordering::Release);
        }
        if take > 0 {
            locked(&into).extend_from_slice(&buf[..take]);
        }
    }
}

/// What a one-shot command killed at its deadline is answered with: `timeout(1)`'s status, a note
/// ending its stderr (the agent's own words for a streaming `timed_out`), and `timed_out: true`.
const TIMEOUT_EXIT: i32 = 124;
const TIMEOUT_NOTE: &str = "command exceeded its timeout";

/// An answer: `stdout` and `stderr` are the command's bytes, standard base64, the empty string for
/// none. No lossy conversion, ever.
fn answer(code: i32, stdout: &[u8], stderr: &[u8]) -> Value {
    let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
    json!({ "exit_code": code, "stdout": b64(stdout), "stderr": b64(stderr) })
}

/// one-shot: run to completion, answer with one object.
///
/// A command that answers within a heartbeat gets its answer as ever, status and all. One that runs
/// longer gets `200` headers at the first silence and a space every heartbeat after, then the
/// answer: a proxy's response-header timeout (instd's gateway cuts a response with no headers at
/// 295 s) otherwise ends any long command with a `502`. The body stays one JSON document (leading
/// whitespace is JSON's own, RFC 8259, and every client's decoder skips it). What can no longer be a
/// status is the answer's own: the `422` of an output over the cap arrives as its `{"error"}` body
/// under `200`, which a client reads as an answer with no `exit_code`.
pub(crate) async fn envelope(ctx: &Arc<Ctx>, req: Request) -> Resp {
    let beat = req.beat;
    let mut run = Box::pin(run_oneshot(ctx.clone(), req));
    // The first beat of silence: the wait is the kernel's (W1), and what it ends in its mode (W2).
    let first = beat_wait(Duration::ZERO, beat);
    let done = tokio::time::timeout(first, &mut run).await;
    if let Ok(resp) = done {
        return resp;
    }
    if wire::oneshot_mode(false) == wire::Mode::Direct {
        return run.await;
    }
    let (resp, out) = http::json_stream_response();
    tokio::spawn(crate::fault::context::carried(async move {
        let finished = loop {
            tokio::select! {
                resp = &mut run => break resp,
                // The client left: dropping `run` ends the command with its group slot.
                () = out.closed() => return,
                () = tokio::time::sleep(beat_wait(Duration::ZERO, beat)) => {}
            }
            if out.send(Bytes::from_static(b" ")).await.is_err() {
                return;
            }
        };
        if let http::Body::Full(Some(body)) = finished.into_body() {
            let _ = out.send(body).await;
        }
    }));
    resp
}

/// Start the one-shot `cmd`. Fenced (`cg` is its cgroup), its child writes itself in before it runs
/// anything, and a failed write fails the start, as a job's does; unlike a job's it costs no `fork`
/// (`proc::spawn_oneshot`). Where `cgroup.procs` cannot be opened, or no cgroup could be made, it runs
/// unfenced, still under the named parent if there is one.
async fn spawn_oneshot(
    ctx: &Ctx,
    cmd: &mut std::process::Command,
    lease: Leased,
    cg: Option<&fence::Fence>,
    stdin_piped: bool,
) -> std::io::Result<(proc::Proc, Leased)> {
    if let Some(f) = cg {
        match ctx.cgroups.join(Some(f)) {
            Ok(join) => return proc::spawn_oneshot(cmd, join, stdin_piped, lease).await,
            Err(e) => {
                crate::log_warn!(
                    "a command is not fenced by a cgroup: cannot open cgroup.procs: {e}"
                );
                ctx.cgroups.give_back(&lease.1);
            }
        }
    }
    proc::spawn_oneshot(cmd, ctx.cgroups.join(None)?, stdin_piped, lease).await
}

/// The one-shot `mark`'s lease, and the cgroup it is born in, if one can be had.
async fn lease_fence(ctx: &Arc<Ctx>, mark: &str) -> (Leased, Option<Arc<fence::Fence>>) {
    let lease = Leased(ctx.clone(), mark.to_string());
    if let Some(f) = ctx.cgroups.kept(mark) {
        return (lease, Some(f));
    }
    let owner = fence::owner(ctx.opts.state_dir.as_deref());
    let made = ctx.cgroups.create_aside(owner, mark.to_string()).await;
    (lease, made)
}

/// A one-shot's cgroup lease, which goes with its spawn and comes back with the child: given back on
/// every way out, and not before the child is born.
struct Leased(Arc<Ctx>, String);

impl Drop for Leased {
    fn drop(&mut self) {
        self.0.cgroups.give_back(&self.1);
    }
}

/// A refusal the run itself makes: the RPC's `{"error":"sentence"}`, or REST's error object.
fn refuse(req: &Request, status: u16, code: &'static str, msg: &str) -> Resp {
    if req.rest {
        crate::rest::ApiError::new(status, code, msg).into_resp()
    } else {
        http::error_response(status, msg)
    }
}

/// The whole one-shot exchange, answered when the command has ended.
async fn run_oneshot(ctx: Arc<Ctx>, req: Request) -> Resp {
    let ctx = &ctx;
    let line = Line::new("exec", &req.command);
    let stdin = match req.stdin.as_deref() {
        None => None,
        Some(b) => match base64::engine::general_purpose::STANDARD.decode(b) {
            Ok(bytes) => Some(bytes),
            Err(_) => {
                line.done(400, "bad stdin");
                return refuse(&req, 400, "invalid_request", "stdin is not base64");
            }
        },
    };
    let mut cmd = command_for(ctx, &req, crate::job_kernel::Kind::Command);
    cmd.stdin(if stdin.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    // Everything the command starts is its, wherever it goes: it is born in a cgroup of its own, as a
    // job is (`crate::fence`), so what it leaves behind is found and stopped even after `setsid`.
    // Where none can be made (`crate::fence`, "Not fenced") only its group is found: no `EXECD_*`
    // reaches a command, so there is no mark to find the rest by.
    let mark = proc::new_job_mark(ctx.next_seq.fetch_add(1, Ordering::Relaxed));
    let (lease, leased) = lease_fence(ctx, &mark).await;
    let spawned = spawn_oneshot(ctx, &mut cmd, lease, leased.as_deref(), stdin.is_some()).await;
    let (mut proc, _fence) = match spawned {
        Ok(p) => p,
        // `Argument list too long` lands here: an ordinary result, as a shell reports it.
        Err(e) => {
            line.done(200, "spawn failed");
            let (code, why) = spawn_failure(ctx, &req, &e);
            return http::json_response(200, &answer(code, b"", why.as_bytes()));
        }
    };
    // Killed on every way out, including this future being dropped when the client leaves (one-shot: a
    // SHOULD once it has answered; a MUST that nothing is left behind an abandoned request).
    let _slot = GroupSlot::new(ctx, proc.pg());
    let feed = proc.stdin.take().zip(stdin);
    let feeder = tokio::spawn(crate::fault::context::carried(async move {
        if let Some((mut pipe, bytes)) = feed {
            let _ =
                fault::write_all_async(At::ExecStdin, Who::Execd, &bytes, |b| pipe.write_all(b))
                    .await;
        }
    }));
    let budget = Arc::new(AtomicUsize::new(ctx.opts.max_response_bytes));
    let dropped = Arc::new(AtomicBool::new(false));
    let out = Arc::new(std::sync::Mutex::new(Vec::new()));
    let err = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (exited, _) = watch::channel(false);
    let readers = [
        proc.stdout.take().map(|p| {
            let after = AfterExit::new(&exited);
            tokio::spawn(capture(
                p,
                out.clone(),
                budget.clone(),
                dropped.clone(),
                after,
            ))
        }),
        proc.stderr.take().map(|p| {
            let after = AfterExit::new(&exited);
            tokio::spawn(capture(
                p,
                err.clone(),
                budget.clone(),
                dropped.clone(),
                after,
            ))
        }),
    ];
    // `timeout_ms` is the endpoint's to enforce here too: at the deadline the whole group is killed
    // (the spec, "Timeouts"). Absent, the connection is the only bound.
    let deadline = req.timeout_ms.map(Duration::from_millis);
    let mut timed_out = false;
    let status = match deadline {
        None => proc.wait().await,
        Some(limit) => match tokio::time::timeout(limit, proc.wait()).await {
            Ok(status) => status,
            Err(_) => {
                timed_out = true;
                proc::kill_group(proc.pg());
                proc.wait().await
            }
        },
    };
    // The command is done. The readers take what its pipes hold, and give a pipe a descendant
    // holds open the grace before letting it go (`AfterExit`).
    exited.send_replace(true);
    // The command's end is the answer's: what it started and left running is stopped now, and named,
    // before the pipes are drained. A chatty one would otherwise keep them open (and the answer
    // waiting) until it had written a full pipe more. The pipes then close, and the readers take
    // what they hold.
    let stopped = stop_background(proc.pg(), &mark).await;
    let oom = fence::oom_killed(&mark);
    for r in readers.into_iter().flatten() {
        let _ = r.await;
    }
    feeder.abort();
    let take = |m: &Arc<std::sync::Mutex<Vec<u8>>>| std::mem::take(&mut *locked(m));
    if dropped.load(Ordering::Acquire) {
        // Output past the cap was thrown away, so there is no honest result to return: a prefix
        // presented as the output would be a confident wrong answer. 422, not 5xx or 413: the
        // agent reads 400 and 422 as "this request, as written, is declined" and does not rebuild
        // the sandbox target, as it does for any other refusal. The message says the command ran.
        let cap = ctx.opts.max_response_bytes;
        line.done(422, "output over the cap");
        return refuse(
            &req,
            422,
            "output_too_large",
            &format!(
                "the command ran, but its output exceeded the {cap}-byte response cap and was \
                 discarded; narrow the output (for example pipe it through `head`) instead of \
                 running it again unchanged"
            ),
        );
    }
    let payload = match status {
        Ok(_) if timed_out => {
            line.done(200, "timed out");
            let mut stderr = take(&err);
            if !stderr.is_empty() && !stderr.ends_with(b"\n") {
                stderr.push(b'\n');
            }
            stderr.extend_from_slice(TIMEOUT_NOTE.as_bytes());
            let mut answer = answer(TIMEOUT_EXIT, &take(&out), &stderr);
            // A program can exit 124 by itself: only this says the limit ended it.
            answer["timed_out"] = Value::Bool(true);
            answer
        }
        Ok(s) => {
            line.done(200, "exit");
            answer(exit_code(s), &take(&out), &take(&err))
        }
        Err(e) => {
            line.done(200, "wait failed");
            answer(127, &take(&out), e.to_string().as_bytes())
        }
    };
    http::json_response(200, &with_oom(with_background(payload, &stopped), oom))
}

/// A process the command left running when it ended, and which the answer stopped.
pub(crate) struct Stopped {
    pid: u32,
    argv0: String,
}

/// The answer with its `background` field: present only when something was stopped, so an answer
/// to a command that left nothing is byte-for-byte what it was.
fn with_background(mut payload: Value, stopped: &[Stopped]) -> Value {
    if !stopped.is_empty() {
        payload["background"] = stopped
            .iter()
            .map(|s| json!({ "pid": s.pid, "argv0": s.argv0 }))
            .collect();
    }
    payload
}

/// The answer with `oom_killed`: whether the kernel killed anything of the command for want of memory
/// ([`fence::oom_killed`]). Absent where that is not known.
fn with_oom(mut payload: Value, oom: Option<bool>) -> Value {
    if let Some(oom) = oom {
        payload["oom_killed"] = Value::Bool(oom);
    }
    payload
}

/// How long to wait for the stopped processes to leave: `SIGKILL` is delivered at once, so this
/// bounds a process stuck in the kernel (uninterruptible sleep), which is then named all the same.
const STOP_WAIT: Duration = Duration::from_millis(500);

/// A one-shot or streamed command ends with its exchange: when it has ended, every process it started that is still alive
/// (in its group, or gone from it by `setsid`, `timeout` or a double fork) is `SIGKILL`ed, and the
/// answer names each. A server is a job's work (`POST /jobs`), not a one-shot's. Nothing is left
/// running, so none of its output can be lost to the closed pipes.
async fn stop_background(pg: proc::Pg, mark: &str) -> Vec<Stopped> {
    // A fenced command's are one read of its cgroup's `cgroup.procs`; an unfenced one's, only when its
    // group still exists, a scan of `/proc` off the runtime.
    let fenced = fence::of(mark).is_some();
    if !fenced && !proc::group_exists(pg.id) {
        return Vec::new();
    }
    let t0 = Instant::now();
    let look = loop {
        let look = if fenced {
            proc::job_members(pg.id, mark)
        } else {
            proc::job_members_async(pg.id, mark).await
        };
        if look.is_ok() || t0.elapsed() >= STOP_WAIT {
            break look;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    // Never seen: killed all the same, its group and its cgroup, and named only as far as seen.
    let Some(alive) = proc::left_of(look) else {
        return Vec::new();
    };
    // Named before they are killed, in the one hop.
    let theirs = mark.to_string();
    let (stopped, mut reached) = proc::off_runtime(proc::Spare::Kernel, move || {
        let stopped = alive
            .into_iter()
            .map(|pid| Stopped {
                pid,
                argv0: argv0(pid),
            })
            .collect::<Vec<_>>();
        let reached = proc::signal_job(pg, &theirs, nix::sys::signal::Signal::SIGKILL);
        (stopped, reached)
    })
    .await;
    let t0 = Instant::now();
    while t0.elapsed() < STOP_WAIT {
        if proc::left_of(proc::job_members_async(pg.id, mark).await).is_none() {
            return stopped;
        }
        if !reached {
            let again = vec![(pg, mark.to_string())];
            reached = proc::signal_strays(again, nix::sys::signal::Signal::SIGKILL)
                .await
                .is_empty();
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    crate::log_warn!(
        "{} process(es) of an ended command did not leave, or could not be looked for, {} ms after SIGKILL",
        stopped.len(),
        STOP_WAIT.as_millis()
    );
    stopped
}

/// The first word of `/proc/<pid>/cmdline`; empty for a process that is gone or a kernel thread.
fn argv0(pid: u32) -> String {
    std::fs::read(format!("/proc/{pid}/cmdline")).map_or_else(
        |_| String::new(),
        |b| {
            let first = b.split(|&c| c == 0).next().unwrap_or(&[]);
            String::from_utf8_lossy(first).into_owned()
        },
    )
}

// ---------------------------------------------------------------------------------------------
// streaming
// ---------------------------------------------------------------------------------------------

/// Why the exchange stopped short of a final frame.
pub(crate) enum Cut {
    /// The client went away.
    Gone,
    /// `timeout_ms` ran out.
    TimedOut,
}

/// The writing half of a stream: frames to the response body, with the connection's death and the
/// command's deadline watched whenever it waits.
pub(crate) struct Sink {
    out: mpsc::Sender<Bytes>,
    /// When a frame last went out; the heartbeat counts from it.
    last: Instant,
    heartbeat: Duration,
    /// The command's deadline. A command with no representable deadline waits on a far future, as
    /// tokio's own `Sleep::far_future` does (30 years).
    timer: Pin<Box<Sleep>>,
}

impl Sink {
    pub fn new(out: mpsc::Sender<Bytes>, heartbeat: Duration, timeout: Option<Duration>) -> Self {
        let now = Instant::now();
        let at = timeout
            .and_then(|t| now.checked_add(t))
            .unwrap_or_else(|| now + Duration::from_secs(86400 * 365 * 30));
        Self {
            out,
            last: now,
            heartbeat,
            timer: Box::pin(tokio::time::sleep_until(at)),
        }
    }

    /// A handle on the caller: its `closed` resolves when the caller leaves.
    pub(crate) fn caller(&self) -> mpsc::Sender<Bytes> {
        self.out.clone()
    }

    /// Send a frame, waiting for room: the backpressure point. Gives up if the client leaves or the
    /// deadline passes while it waits.
    pub async fn put(&mut self, b: Bytes) -> Result<(), Cut> {
        tokio::select! {
            biased;
            () = &mut self.timer => Err(Cut::TimedOut),
            () = self.out.closed() => Err(Cut::Gone),
            r = self.out.send(b) => {
                self.last = Instant::now();
                r.map_err(|_| Cut::Gone)
            }
        }
    }

    /// As [`Self::put`], ignoring the deadline: the final frame is owed after one.
    pub async fn put_final(&mut self, b: Bytes) -> Result<(), Cut> {
        tokio::select! {
            biased;
            () = self.out.closed() => Err(Cut::Gone),
            r = self.out.send(b) => r.map_err(|_| Cut::Gone),
        }
    }

    /// Resolves with `Ok` when a heartbeat is due, or `Err` when the stream is cut. When it is due is
    /// the kernel's (W1): the beat less the time since the last frame.
    pub async fn quiet(&mut self) -> Result<(), Cut> {
        let wait = beat_wait(self.last.elapsed(), self.heartbeat);
        tokio::select! {
            biased;
            () = &mut self.timer => Err(Cut::TimedOut),
            () = self.out.closed() => Err(Cut::Gone),
            () = tokio::time::sleep(wait) => Ok(()),
        }
    }
}

/// Read `pipe` into `key` frames of at most [`FRAME_MAX`] bytes as they arrive. A full channel
/// stalls the read, which stalls the command: the backpressure from a slow client.
fn pump<R: tokio::io::AsyncRead + AsFd + Unpin + Send + 'static>(
    mut pipe: R,
    key: &'static str,
    tx: mpsc::Sender<Bytes>,
    mut after: AfterExit,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(crate::fault::context::carried(async move {
        let mut buf = vec![0u8; READ_BUF];
        while let Some(n) = after.read(&mut pipe, &mut buf).await {
            if tx.send(frame::output(key, &buf[..n])).await.is_err() {
                return;
            }
        }
    }))
}

/// Forward what the pipes have produced until they close, go quiet for [`PIPE_GRACE`], or
/// `budget` more bytes have gone by. The budget is what a chatty descendant holding a pipe open
/// could otherwise keep this going with forever; callers pass the pipes' own capacity, which is
/// all a command can have written before it exited and not been read.
pub(crate) async fn settle(
    rx: &mut mpsc::Receiver<Bytes>,
    sink: &mut Sink,
    mut budget: usize,
) -> Result<(), Cut> {
    loop {
        match tokio::time::timeout(PIPE_GRACE, rx.recv()).await {
            Ok(Some(f)) => {
                budget = budget.saturating_sub(f.len());
                sink.put(f).await?;
                if budget == 0 {
                    return Ok(());
                }
            }
            _ => return Ok(()),
        }
    }
}

fn final_frame(s: ExitStatus, stopped: &[Stopped], oom: Option<bool>) -> Bytes {
    let payload = match (s.code(), s.signal()) {
        (Some(code), _) => json!({ "exit_code": code }),
        (None, Some(sig)) => json!({ "signal": sig }),
        (None, None) => json!({ "exit_code": -1 }),
    };
    frame::json(&with_oom(with_background(payload, stopped), oom))
}

/// streaming: frames as the command produces them; the process group dies with the connection.
pub(crate) fn stream(ctx: &Arc<Ctx>, req: Request) -> Resp {
    let (resp, out) = http::stream_response();
    tokio::spawn(run_stream(ctx.clone(), req, out));
    resp
}

async fn run_stream(ctx: Arc<Ctx>, req: Request, out: mpsc::Sender<Bytes>) {
    let line = Line::new("stream", &req.command);
    let mut sink = Sink::new(out, req.beat, req.timeout_ms.map(Duration::from_millis));
    let mut cmd = command_for(&ctx, &req, crate::job_kernel::Kind::Command);
    cmd.stdin(Stdio::null());
    // Born in a cgroup of its own, as a one-shot is, so nothing the command starts outlives its
    // exchange by leaving its group. `command_for` pipes stdout and stderr, as `spawn_oneshot` asks.
    let mark = proc::new_job_mark(ctx.next_seq.fetch_add(1, Ordering::Relaxed));
    let (lease, leased) = if cfg!(feature = "mut_stream_unfenced") {
        (Leased(ctx.clone(), mark.clone()), None)
    } else {
        lease_fence(&ctx, &mark).await
    };
    let spawned = spawn_oneshot(&ctx, &mut cmd, lease, leased.as_deref(), false).await;
    let (mut proc, _fence) = match spawned {
        Ok(p) => p,
        Err(e) => {
            // A command that cannot be spawned is an ordinary result, as a shell reports it.
            let (code, why) = spawn_failure(&ctx, &req, &e);
            let _ = sink
                .put_final(frame::output("stderr", why.as_bytes()))
                .await;
            let _ = sink
                .put_final(frame::json(&json!({ "exit_code": code })))
                .await;
            line.done(200, "spawn failed");
            return;
        }
    };
    let pgid = proc.pgid;
    let slot = GroupSlot::new(&ctx, proc.pg());
    let seq = ctx.next_seq.fetch_add(1, Ordering::Relaxed);
    if let Some(o) = &ctx.opts.observer {
        o.stream_started(&StreamStart {
            seq,
            pgid: u32::try_from(pgid).unwrap_or(0),
            command: req.command.clone(),
            args: req.args.clone(),
            at: std::time::Instant::now(),
        });
    }

    let (tx, mut rx) = mpsc::channel::<Bytes>(1);
    let (exited, _) = watch::channel(false);
    let mut cap = 0;
    let mut readers = Vec::new();
    if let Some(p) = proc.stdout.take() {
        let n = proc::pipe_capacity(&p);
        cap += n;
        readers.push(pump(p, "stdout", tx.clone(), AfterExit::new(&exited)));
    }
    if let Some(p) = proc.stderr.take() {
        let n = proc::pipe_capacity(&p);
        cap += n;
        readers.push(pump(p, "stderr", tx.clone(), AfterExit::new(&exited)));
    }
    drop(tx);

    let ran = drive(&mut proc, &mut rx, &mut sink, cap).await;
    let end = match ran {
        Ok(status) => {
            // The group is empty (a live member of it keeps the stream open: `shell_exit`). What left
            // it, by `setsid`, `timeout` or a double fork, is stopped and named, as a one-shot's is.
            let stopped = match leased {
                Some(_) => stop_background(proc.pg(), &mark).await,
                None => Vec::new(),
            };
            // Everything the pipes still hold, then the final frame. The pumps end when their pipe
            // closes; a descendant that outlived the group and keeps one open is let go after the
            // grace (`AfterExit`), which closes the channel.
            exited.send_replace(true);
            let oom = fence::oom_killed(&mark);
            let mut result = Ok(());
            while let Some(f) = rx.recv().await {
                if let Err(e) = sink.put(f).await {
                    result = Err(e);
                    break;
                }
            }
            match result {
                Ok(()) => match sink.put_final(final_frame(status, &stopped, oom)).await {
                    Ok(()) => StreamEnd::Finished,
                    Err(_) => StreamEnd::Disconnected { killed: true },
                },
                Err(Cut::TimedOut) => timed_out(&mut proc, &mark, &mut sink, &mut readers).await,
                Err(Cut::Gone) => StreamEnd::Disconnected { killed: true },
            }
        }
        Err(Cut::TimedOut) => timed_out(&mut proc, &mark, &mut sink, &mut readers).await,
        Err(Cut::Gone) => StreamEnd::Disconnected { killed: true },
    };
    for r in &readers {
        r.abort();
    }
    // Whatever the end, nothing of the command outlives its exchange. A clean finish left the group
    // empty already, and a dropped slot kills only a group that still exists.
    if !matches!(end, StreamEnd::Finished) {
        kill_command(proc.pg(), &mark).await;
        let _ = proc.wait().await;
    }
    drop(slot);
    if let Some(o) = &ctx.opts.observer {
        o.stream_ended(seq, end, std::time::Instant::now());
    }
    line.done(
        200,
        match end {
            StreamEnd::Finished => "finished",
            StreamEnd::TimedOut => "timed out",
            StreamEnd::Disconnected { .. } => "client left",
        },
    );
}

/// `SIGKILL` everything the command started: its group, and its cgroup when it has one, which holds
/// what left the group.
async fn kill_command(pg: proc::Pg, mark: &str) {
    proc::kill_group(pg);
    if let Some(f) = fence::of(mark) {
        proc::off_runtime(proc::Spare::Kernel, move || f.kill()).await;
    }
}

/// The deadline passed: kill the command, say so.
async fn timed_out(
    proc: &mut Proc,
    mark: &str,
    sink: &mut Sink,
    readers: &mut [tokio::task::JoinHandle<()>],
) -> StreamEnd {
    kill_command(proc.pg(), mark).await;
    let _ = proc.wait().await;
    for r in readers.iter() {
        r.abort();
    }
    let _ = sink
        .put_final(frame::json(&with_oom(
            json!({ "timed_out": true }),
            fence::oom_killed(mark),
        )))
        .await;
    StreamEnd::TimedOut
}

/// Run the command to its end: forward its output and heartbeats, and when the shell exits leaving
/// processes behind, say so (`shell_exit`) and wait for the group to empty. The shell's own status
/// is the result; the caller drains the pipes and sends the final frame.
async fn drive(
    proc: &mut Proc,
    rx: &mut mpsc::Receiver<Bytes>,
    sink: &mut Sink,
    cap: usize,
) -> Result<ExitStatus, Cut> {
    let mut readers_done = false;
    let status = loop {
        tokio::select! {
            biased;
            r = sink.quiet() => {
                r?;
                sink.put(frame::heartbeat()).await?;
            }
            f = rx.recv(), if !readers_done => match f {
                Some(f) => sink.put(f).await?,
                None => readers_done = true,
            },
            st = proc.wait() => match st {
                Ok(s) => break s,
                // The child cannot be waited for: nothing more can be said about it.
                Err(_) => return Err(Cut::Gone),
            },
        }
    };
    let pgid = proc.pgid;
    let mut exits = proc::ChildEvents::new();
    if proc::group_gone(pgid, false).await {
        return Ok(status);
    }
    // The shell exited and its group lives on. What it printed goes first (the pipes are read
    // until quiet), then `shell_exit`, and the stream stays open until the group is empty.
    settle(rx, sink, cap).await?;
    sink.put(frame::json(&json!({ "shell_exit": exit_code(status) })))
        .await?;
    loop {
        tokio::select! {
            biased;
            r = sink.quiet() => {
                r?;
                sink.put(frame::heartbeat()).await?;
            }
            f = rx.recv(), if !readers_done => match f {
                Some(f) => sink.put(f).await?,
                None => readers_done = true,
            },
            wake = exits.next() => {
                if proc::group_gone(pgid, wake == proc::Wake::Tick).await {
                    return Ok(status);
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::{AfterExit, PIPE_GRACE, pump, reserve};
    use tokio::sync::watch;

    #[test]
    fn reserve_stops_at_what_is_left() {
        let budget = AtomicUsize::new(10);
        assert_eq!(reserve(&budget, 100), 10);
        assert_eq!(reserve(&budget, 1), 0);
        assert_eq!(budget.load(Ordering::Relaxed), 0);
    }

    /// Several threads drawing at once must share one counter: the takes add up to the budget and
    /// never past it. A load followed by `fetch_sub` would let two of them keep the same remainder.
    #[test]
    fn two_threads_cannot_reserve_the_same_byte() {
        let budget = Arc::new(AtomicUsize::new(1_000_003));
        let mut threads = Vec::new();
        for size in [1usize, 7, 64, 4096] {
            for _ in 0..4 {
                let budget = Arc::clone(&budget);
                threads.push(std::thread::spawn(move || {
                    let mut got = 0usize;
                    loop {
                        let n = reserve(&budget, size);
                        if n == 0 {
                            break;
                        }
                        got += n;
                    }
                    got
                }));
            }
        }
        let sum: usize = threads.into_iter().map(|t| t.join().unwrap()).sum();
        assert_eq!(sum, 1_000_003);
        assert_eq!(budget.load(Ordering::Relaxed), 0);
    }

    /// A pipe whose writer has written up to `n` bytes without waiting and closed: the reader end,
    /// and how many bytes it holds. Never waits for room: a kernel that has shrunk this user's new
    /// pipes (`pipe-user-pages-soft` exceeded by other processes) gives a page, and a writer that
    /// waited for a reader that is not yet running would hang the test forever.
    async fn full_pipe(n: usize) -> (tokio::net::unix::pipe::Receiver, usize) {
        let (w, r) = tokio::net::unix::pipe::pipe().unwrap();
        let data = vec![7u8; n];
        let mut at = 0;
        // An empty pipe always has room: this wait ends at once, and registers the readiness
        // `try_write` needs.
        w.writable().await.unwrap();
        while at < n {
            let r = w.try_write(&data[at..]);
            if matches!(&r, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock) {
                break;
            }
            at += r.unwrap();
        }
        assert!(at > 0, "the pipe took nothing");
        (r, at)
    }

    /// A reader the scheduler did not run for longer than the grace still takes what its pipe
    /// holds: the grace is a wait on an empty pipe, not time since the command exited.
    #[tokio::test]
    async fn a_starved_reader_still_takes_what_the_pipe_holds() {
        let (exited, _) = watch::channel(false);
        let mut after = AfterExit::new(&exited);
        let (mut r, held) = full_pipe(40_000).await;
        exited.send_replace(true);
        // The runtime is busy elsewhere for longer than the grace.
        std::thread::sleep(PIPE_GRACE * 3);
        let mut buf = [0u8; 16 * 1024];
        let mut got = 0;
        while got < held {
            got += after.read(&mut r, &mut buf).await.unwrap();
        }
        assert_eq!(got, held);
    }

    /// An empty pipe a descendant holds open is let go after the grace, and a chatty one once what
    /// it held at the exit has been read.
    #[tokio::test]
    async fn an_idle_or_chatty_pipe_is_let_go_after_exit() {
        let (exited, _) = watch::channel(true);
        let (_w, mut r) = tokio::net::unix::pipe::pipe().unwrap();
        let mut buf = [0u8; 16];
        let t = std::time::Instant::now();
        assert_eq!(AfterExit::new(&exited).read(&mut r, &mut buf).await, None);
        // The grace is real: a descendant that is about to detach gets it (see `envelope`).
        assert!(t.elapsed() >= PIPE_GRACE);

        let (w, mut r) = tokio::net::unix::pipe::pipe().unwrap();
        w.writable().await.unwrap();
        w.try_write(&[1u8; 64]).unwrap();
        let mut after = AfterExit::new(&exited);
        let mut got = 0;
        while let Some(n) = after.read(&mut r, &mut buf).await {
            got += n;
            // Still writing after the exit: let go once the late allowance is spent.
            let _ = w.try_write(&[2u8; 16]);
        }
        assert!((64..=64 + super::LATE + 16).contains(&got), "{got}");
    }

    /// Both workers are busy for longer than the grace while a pump has its command's output
    /// waiting in the pipe. When they come free the exchange must still end with every byte.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pump_that_runs_late_still_delivers_the_whole_pipe() {
        let hog = || tokio::spawn(async { std::thread::sleep(PIPE_GRACE * 4) });
        let (a, b) = (hog(), hog());
        std::thread::sleep(PIPE_GRACE / 2);
        let (r, held) = full_pipe(40_000).await;
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let (exited, _) = watch::channel(false);
        let _pump = pump(r, "stdout", tx, AfterExit::new(&exited));
        exited.send_replace(true);
        let mut got = 0;
        while let Some(f) = rx.recv().await {
            got += f.len();
        }
        assert!(got >= held, "only {got} wire bytes of {held} arrived");
        let _ = tokio::join!(a, b);
    }
}
