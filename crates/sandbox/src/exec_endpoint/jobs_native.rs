//! Sandbox jobs and job notify over the exec protocol. The normative spec is the parent module's doc
//! ("Sandbox jobs", "Sandbox job notify"); this is the client half: [`NativeJobs`], the
//! [`SandboxJobs`] that speaks them, and [`HttpJobs`], the one an [`HttpExecRunner`] hands out.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use serde::Deserialize;
use serde_json::{Value, json};

use super::HttpExecRunner;
use super::jobs::{
    EventSink, JOB_SIGNALS, JobEnd, JobError, JobId, JobInfo, JobNotify, JobOp, JobScope, JobSpec,
    JobStatus, PtyInfo, PtySize, ReadChunk, Removal, SandboxJobs, Started, StdinWrite,
    StdinWritten, Stream, TermSize,
};
use job_client::step::{Mark, Mode, State};

mod handle;

/// A refusal as the job condition it is, when it is one; any other error is unchanged.
fn refine(e: std::io::Error, op: JobOp) -> std::io::Error {
    match super::endpoint_status(&e).and_then(|s| JobError::classify(op, s.status, &s.body)) {
        Some(j) => j.into_io(),
        None => e,
    }
}

/// A heartbeat the request may ask for: whole seconds, 1 to 240 (`Keepalive-Ping-Interval`).
fn check_beat(beat: Option<u32>) -> std::io::Result<()> {
    match beat {
        Some(s) if !(1..=240).contains(&s) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("heartbeat_seconds must be a whole number from 1 to 240, got {s}"),
        )),
        _ => Ok(()),
    }
}

/// How long a job operation other than a stream may take.
const OP_TIMEOUT: Duration = Duration::from_secs(30);

/// The `SIGTERM` grace a kill asks for — the local runner's.
const KILL_GRACE_MS: u64 = 300;

/// The command every job operation but a start carries: harmless if an endpoint that does not know
/// `job` runs it.
const INERT: &str = "true";

/// The endpoint's jobs: every operation is native (one request carrying `"job"`).
pub struct HttpJobs {
    runner: Arc<HttpExecRunner>,
}

impl HttpJobs {
    pub(crate) fn new(runner: Arc<HttpExecRunner>) -> Self {
        Self { runner }
    }

    fn native(&self) -> NativeJobs<'_> {
        NativeJobs {
            runner: &self.runner,
        }
    }
}

macro_rules! dispatch {
    ($self:ident, $method:ident ( $($arg:expr),* )) => {
        $self.native().$method($($arg),*).await
    };
}

#[async_trait]
impl SandboxJobs for HttpJobs {
    async fn run_held(
        &self,
        scope: &JobScope,
        id: &JobId,
        spec: &JobSpec,
        events: EventSink<'_>,
    ) -> std::io::Result<JobEnd> {
        dispatch!(self, run_held(scope, id, spec, events))
    }

    async fn start_kept(
        &self,
        scope: &JobScope,
        id: &JobId,
        spec: &JobSpec,
    ) -> std::io::Result<Started> {
        dispatch!(self, start_kept(scope, id, spec))
    }

    async fn follow(
        &self,
        scope: &JobScope,
        id: &JobId,
        from: u64,
        events: EventSink<'_>,
    ) -> std::io::Result<JobEnd> {
        dispatch!(self, follow(scope, id, from, events))
    }

    async fn follow_marked(
        &self,
        scope: &JobScope,
        id: &JobId,
        from: u64,
        mark: Option<&str>,
        output: bool,
        remove: bool,
        term: Option<&TermSize>,
        events: EventSink<'_>,
    ) -> std::io::Result<JobEnd> {
        dispatch!(
            self,
            follow_marked(scope, id, from, mark, output, remove, term, events)
        )
    }

    async fn read(
        &self,
        scope: &JobScope,
        id: &JobId,
        offset: u64,
        max: usize,
    ) -> std::io::Result<ReadChunk> {
        dispatch!(self, read(scope, id, offset, max))
    }

    async fn keep(
        &self,
        scope: &JobScope,
        id: &JobId,
        num: Option<u64>,
        kind: &str,
        seen: u64,
    ) -> std::io::Result<()> {
        dispatch!(self, keep(scope, id, num, kind, seen))
    }

    async fn keep_notify(
        &self,
        scope: &JobScope,
        id: &JobId,
        num: u64,
        kind: &str,
        seen: u64,
        notify: &JobNotify,
    ) -> std::io::Result<()> {
        dispatch!(self, keep_notify(scope, id, num, kind, seen, notify))
    }

    async fn seen(&self, scope: &JobScope, id: &JobId, offset: u64) -> std::io::Result<()> {
        dispatch!(self, seen(scope, id, offset))
    }

    async fn kill(
        &self,
        scope: &JobScope,
        ids: &[JobId],
        remove: bool,
    ) -> std::io::Result<Vec<(JobId, String)>> {
        dispatch!(self, kill(scope, ids, remove))
    }

    async fn list(&self, scope: &JobScope) -> std::io::Result<Vec<JobInfo>> {
        dispatch!(self, list(scope))
    }

    async fn write_stdin(
        &self,
        scope: &JobScope,
        id: &JobId,
        write: StdinWrite<'_>,
    ) -> std::io::Result<StdinWritten> {
        dispatch!(self, write_stdin(scope, id, write))
    }

    async fn resize(
        &self,
        scope: &JobScope,
        id: &JobId,
        size: PtySize,
    ) -> std::io::Result<PtySize> {
        dispatch!(self, resize(scope, id, size))
    }

    async fn signal(
        &self,
        scope: &JobScope,
        ids: &[JobId],
        signal: &str,
    ) -> std::io::Result<Vec<JobId>> {
        dispatch!(self, signal(scope, ids, signal))
    }

    async fn remove(
        &self,
        scope: &JobScope,
        ids: &[JobId],
        marks: &[(JobId, String)],
    ) -> std::io::Result<Removal> {
        dispatch!(self, remove(scope, ids, marks))
    }

    async fn wipe(&self, scope: &JobScope) -> std::io::Result<Vec<String>> {
        dispatch!(self, wipe(scope))
    }
}

/// The jobs client: every [`SandboxJobs`] operation is one request carrying `"job"`.
pub struct NativeJobs<'a> {
    runner: &'a HttpExecRunner,
}

impl<'a> NativeJobs<'a> {
    /// Over `runner`, which must have answered the probe. For the conformance verifier.
    pub fn over(runner: &'a HttpExecRunner) -> Self {
        Self { runner }
    }

    fn op(op: &str, scope: &JobScope, extra: Value) -> Value {
        let mut job = json!({ "op": op, "scope": scope.name() });
        if let (Value::Object(job), Value::Object(extra)) = (&mut job, extra) {
            job.extend(extra);
        }
        job
    }

    /// The `start` request's members: `pty` only when a terminal is asked for.
    fn start_op(scope: &JobScope, id: &JobId, hold: bool, spec: &JobSpec, key: &str) -> Value {
        let mut extra = json!({
            "id": id.as_str(), "hold": hold, "label": spec.label,
            "stdin_open": spec.stdin_open, "idempotency_key": key,
        });
        if let Some(p) = spec.pty {
            extra["pty"] = json!({ "cols": p.cols, "rows": p.rows });
        }
        Self::op("start", scope, extra)
    }

    /// One request of a stdin write, a send or (`None`) a take of the stream: the kernel's event for what came back, and the
    /// body a refusal carried. A request that can never be made is the error.
    async fn write_once(
        &self,
        scope: &JobScope,
        id: &JobId,
        send: Option<StdinWrite<'_>>,
    ) -> std::io::Result<(job_client::write::WEvent, String)> {
        use job_client::write::{WEvent, body_of};
        let fields = match send {
            None => json!({ "id": id.as_str(), "take": true }),
            Some(w) => {
                let mut v = json!({
                    "id": id.as_str(), "at": w.at, "eof": w.eof,
                    "data": base64::engine::general_purpose::STANDARD.encode(w.data),
                });
                if let Some(f) = w.fence {
                    v["fence"] = json!(f);
                }
                v
            }
        };
        let job = Self::op("write", scope, fields);
        let sent = self
            .runner
            .send_job(INERT, &[], None, OP_TIMEOUT, None, false, Some(&job))
            .await;
        let (status, retry_after_s, body) = match sent {
            Ok(resp) => {
                let (body, _) = self.runner.read_capped(resp).await?;
                (200, 0, String::from_utf8_lossy(&body).into_owned())
            }
            Err(e) => match super::endpoint_status(&e) {
                Some(st) => (st.status, st.retry_after_s, st.body.clone()),
                None if matches!(
                    e.kind(),
                    std::io::ErrorKind::Unsupported | std::io::ErrorKind::InvalidInput
                ) =>
                {
                    return Err(e);
                }
                // Nothing answered: the endpoint applied the bytes or it did not, and the position says which.
                None => return Ok((WEvent::Broke, String::new())),
            },
        };
        let said: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
        Ok((
            WEvent::Answered {
                status,
                retry_after_s,
                authority: handle::authority_of(status, &body, self.runner.sandbox_id()),
                body: body_of(
                    said.get("error")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .as_bytes(),
                ),
                written: said.get("written").and_then(Value::as_u64),
                closed: said.get("closed").and_then(Value::as_bool) == Some(true),
                fence: said.get("fence").and_then(Value::as_u64),
            },
            body,
        ))
    }

    /// One non-streamed operation; its JSON answer.
    #[doc(hidden)]
    pub async fn call(&self, job: Value) -> std::io::Result<Value> {
        let resp = self
            .runner
            .send_job(INERT, &[], None, OP_TIMEOUT, None, false, Some(&job))
            .await?;
        let (body, over) = self.runner.read_capped(resp).await?;
        if over {
            return Err(std::io::Error::other(
                "a job answer exceeded the response cap",
            ));
        }
        serde_json::from_slice(&body).map_err(|e| {
            std::io::Error::other(format!(
                "unparseable job answer ({e}): {}",
                String::from_utf8_lossy(&body[..body.len().min(200)])
            ))
        })
    }
}

/// The error a stdin write ended with: the job condition the kernel named, else the caller's own kind.
fn write_error(
    fault: job_client::write::WFault,
    status: u16,
    body: &str,
    landed: u64,
    held: Option<u64>,
) -> std::io::Error {
    use job_client::write::WFault;
    if let Some(j) = JobError::of_write(fault, body, landed, held) {
        return j.into_io();
    }
    let body = match (fault, body) {
        (WFault::TooLarge, "") => "the write is more than one write carries (128 KiB)",
        _ => body,
    };
    let text = format!("job stdin: {body}");
    match fault {
        WFault::TooLarge | WFault::Invalid => {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, text)
        }
        WFault::Auth => std::io::Error::new(std::io::ErrorKind::PermissionDenied, text),
        WFault::SandboxGone | WFault::SessionEnded => {
            std::io::Error::new(std::io::ErrorKind::NotFound, text)
        }
        WFault::Cancelled => std::io::Error::new(std::io::ErrorKind::Interrupted, text),
        WFault::NotOffered => std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "job stdin: this execd cannot hand the stream over, so nothing was sent",
        ),
        _ => std::io::Error::other(format!("{text} (status {status})")),
    }
}

/// The start's idempotency key: the caller's, checked, else a fresh one (128 random bits). Taken once per start
/// call, before the first send.
pub(super) fn start_key(spec: &JobSpec) -> std::io::Result<String> {
    if let Some(k) = &spec.idempotency_key {
        let ok = (1..=128).contains(&k.len())
            && k.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'));
        return if ok {
            Ok(k.clone())
        } else {
            Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("bad idempotency key {k:?}: 1 to 128 characters of [0-9A-Za-z._:-]"),
            ))
        };
    }
    let mut b = [0u8; 16];
    getrandom::fill(&mut b)
        .map_err(|e| std::io::Error::other(format!("no randomness for the start key: {e}")))?;
    Ok(hex::encode(b))
}

impl NativeJobs<'_> {
    /// [`SandboxJobs::run_held`] with a heartbeat of the request's choosing (whole seconds, 1 to
    /// 240: the `Keepalive-Ping-Interval` header). The stream is presumed dead after two beats and
    /// ten seconds of silence, never under 30 s.
    pub async fn run_held_beat(
        &self,
        scope: &JobScope,
        id: &JobId,
        spec: &JobSpec,
        beat: Option<u32>,
        events: EventSink<'_>,
    ) -> std::io::Result<JobEnd> {
        check_beat(beat)?;
        let h = handle::Handle {
            runner: self.runner,
            scope,
            id,
            spec: Some(spec),
            beat,
            output: true,
            kept: false,
            remove: false,
            term: None,
        };
        let state = State::for_start(
            1,
            Mode::Follow,
            false,
            beat.unwrap_or(0),
            spec.stdin_open,
            spec.pty.is_some(),
            true,
            false,
            spec.pty.map_or(0, |p| p.cols),
            spec.pty.map_or(0, |p| p.rows),
        );
        handle::drive(&h, state, events).await
    }

    /// [`SandboxJobs::follow`] with a heartbeat of the request's choosing, as [`Self::run_held_beat`].
    pub async fn follow_beat(
        &self,
        scope: &JobScope,
        id: &JobId,
        from: u64,
        beat: Option<u32>,
        events: EventSink<'_>,
    ) -> std::io::Result<JobEnd> {
        self.follow_opts(scope, id, from, None, true, false, beat, None, events)
            .await
    }

    /// [`SandboxJobs::follow`] naming the incarnation it means (`mark`: a job of another mark is
    /// [`JobError::Gone`], and nothing is streamed) and whether to carry output (`false`: a status-only
    /// attach, which starts at the job's current end). The first event is [`JobEvent::Attached`]; an
    /// endpoint that does not say it predates marks.
    #[allow(clippy::too_many_arguments)] // the request's parts, each used once
    pub async fn follow_opts(
        &self,
        scope: &JobScope,
        id: &JobId,
        from: u64,
        mark: Option<&str>,
        output: bool,
        remove: bool,
        beat: Option<u32>,
        term: Option<&TermSize>,
        events: EventSink<'_>,
    ) -> std::io::Result<JobEnd> {
        check_beat(beat)?;
        let mark = match mark {
            None => Mark::none(),
            Some(m) => Mark::from_bytes(m.as_bytes()).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("a mark is 1 to 32 characters of [0-9a-f], got {m:?}"),
                )
            })?,
        };
        let h = handle::Handle {
            runner: self.runner,
            scope,
            id,
            spec: None,
            beat,
            output,
            kept: false,
            remove,
            term,
        };
        // A status-only attach carries no output: the kernel counts it and delivers only the exit.
        let mode = if output { Mode::Follow } else { Mode::Watch };
        let state = State::for_attach(
            mark,
            from,
            mode,
            remove,
            beat.unwrap_or(0),
            term.is_some(),
            term.map_or(0, |t| t.get().0),
            term.map_or(0, |t| t.get().1),
        );
        handle::drive(&h, state, events).await
    }

    /// [`SandboxJobs::read`] for a caller that wants a removed or unknown job as an error: the wire
    /// answers state `gone`, this says [`JobError::Gone`] (as `Jobs.read` does in the TypeScript and
    /// Python SDKs). [`SandboxJobs::read`] keeps the wire's `Gone` status.
    pub async fn read_or_gone(
        &self,
        scope: &JobScope,
        id: &JobId,
        offset: u64,
        max: usize,
    ) -> std::io::Result<ReadChunk> {
        let chunk = self.read(scope, id, offset, max).await?;
        if chunk.status == JobStatus::Gone {
            return Err(JobError::gone("the job does not exist or was removed").into_io());
        }
        Ok(chunk)
    }

    /// [`SandboxJobs::kill`] with the SIGTERM grace the caller names (wire `grace_ms`).
    pub async fn kill_grace(
        &self,
        scope: &JobScope,
        ids: &[JobId],
        remove: bool,
        grace_ms: u64,
    ) -> std::io::Result<Vec<(JobId, String)>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<&str> = ids.iter().map(JobId::as_str).collect();
        let v = self
            .call(Self::op(
                "kill",
                scope,
                json!({ "ids": ids, "remove": remove, "grace_ms": grace_ms }),
            ))
            .await?;
        Ok(parse_survivors(&v)
            .into_iter()
            .filter_map(|(id, d)| Some((JobId::parse(&id?)?, d)))
            .collect())
    }

    /// [`SandboxJobs::wipe`] with the SIGTERM grace the caller names (wire `grace_ms`).
    pub async fn wipe_grace(
        &self,
        scope: &JobScope,
        grace_ms: u64,
    ) -> std::io::Result<Vec<String>> {
        let v = self
            .call(Self::op("wipe", scope, json!({ "grace_ms": grace_ms })))
            .await?;
        Ok(parse_survivors(&v).into_iter().map(|(_, d)| d).collect())
    }
}

#[async_trait]
impl SandboxJobs for NativeJobs<'_> {
    async fn run_held(
        &self,
        scope: &JobScope,
        id: &JobId,
        spec: &JobSpec,
        events: EventSink<'_>,
    ) -> std::io::Result<JobEnd> {
        self.run_held_beat(scope, id, spec, None, events).await
    }

    async fn start_kept(
        &self,
        scope: &JobScope,
        id: &JobId,
        spec: &JobSpec,
    ) -> std::io::Result<Started> {
        // The same handle a held start runs, over one request: the kernel takes the echo (the mark, the stdin
        // and the terminal asked for, the key) or refuses it and has the job stopped, and sends the start
        // again, with its first key, when no answer came.
        let h = handle::Handle {
            runner: self.runner,
            scope,
            id,
            spec: Some(spec),
            beat: None,
            output: true,
            kept: true,
            remove: false,
            term: None,
        };
        let state = State::for_start(
            1,
            Mode::Follow,
            false,
            0,
            spec.stdin_open,
            spec.pty.is_some(),
            true,
            true,
            spec.pty.map_or(0, |p| p.cols),
            spec.pty.map_or(0, |p| p.rows),
        );
        let started = std::sync::Mutex::new(None::<(u32, String)>);
        let sink = |ev: super::jobs::JobEvent<'_>| {
            if let (super::jobs::JobEvent::Started(pgid, mark), Ok(mut g)) = (ev, started.lock()) {
                *g = Some((pgid, mark.to_string()));
            }
        };
        handle::drive_to(&h, state, &sink).await?;
        let (pgid, mark) = started
            .into_inner()
            .ok()
            .flatten()
            .ok_or_else(|| std::io::Error::other("job start: the kernel reported no start"))?;
        Ok(Started { pgid, mark })
    }

    async fn follow(
        &self,
        scope: &JobScope,
        id: &JobId,
        from: u64,
        events: EventSink<'_>,
    ) -> std::io::Result<JobEnd> {
        self.follow_beat(scope, id, from, None, events).await
    }

    async fn follow_marked(
        &self,
        scope: &JobScope,
        id: &JobId,
        from: u64,
        mark: Option<&str>,
        output: bool,
        remove: bool,
        term: Option<&TermSize>,
        events: EventSink<'_>,
    ) -> std::io::Result<JobEnd> {
        self.follow_opts(scope, id, from, mark, output, remove, None, term, events)
            .await
    }

    async fn read(
        &self,
        scope: &JobScope,
        id: &JobId,
        offset: u64,
        max: usize,
    ) -> std::io::Result<ReadChunk> {
        let v = self
            .call(Self::op(
                "read",
                scope,
                json!({ "id": id.as_str(), "offset": offset, "max": max }),
            ))
            .await?;
        parse_read(&v)
    }

    async fn keep(
        &self,
        scope: &JobScope,
        id: &JobId,
        num: Option<u64>,
        kind: &str,
        seen: u64,
    ) -> std::io::Result<()> {
        self.call(Self::op(
            "keep",
            scope,
            json!({ "id": id.as_str(), "num": num, "kind": kind, "seen": seen }),
        ))
        .await
        .map(drop)
        .map_err(|e| refine(e, JobOp::Other))
    }

    async fn keep_notify(
        &self,
        scope: &JobScope,
        id: &JobId,
        num: u64,
        kind: &str,
        seen: u64,
        notify: &JobNotify,
    ) -> std::io::Result<()> {
        self.call(Self::op(
            "keep",
            scope,
            json!({
                "id": id.as_str(), "num": num, "kind": kind, "seen": seen,
                "notify": { "url": notify.url, "token": notify.token },
            }),
        ))
        .await
        .map(drop)
        .map_err(|e| refine(e, JobOp::Other))
    }

    async fn seen(&self, scope: &JobScope, id: &JobId, offset: u64) -> std::io::Result<()> {
        self.call(Self::op(
            "seen",
            scope,
            json!({ "id": id.as_str(), "offset": offset }),
        ))
        .await
        .map(drop)
        .map_err(|e| refine(e, JobOp::Other))
    }

    async fn kill(
        &self,
        scope: &JobScope,
        ids: &[JobId],
        remove: bool,
    ) -> std::io::Result<Vec<(JobId, String)>> {
        self.kill_grace(scope, ids, remove, KILL_GRACE_MS).await
    }

    async fn list(&self, scope: &JobScope) -> std::io::Result<Vec<JobInfo>> {
        let v = self.call(Self::op("list", scope, json!({}))).await?;
        parse_list(&v)
    }

    async fn write_stdin(
        &self,
        scope: &JobScope,
        id: &JobId,
        write: StdinWrite<'_>,
    ) -> std::io::Result<StdinWritten> {
        use job_client::write::{WAction, WEvent, WState, wstep};
        let bad =
            |what: &str| std::io::Error::new(std::io::ErrorKind::InvalidInput, what.to_string());
        let len = u64::try_from(write.data.len()).map_err(|_| bad("a write that long"))?;
        let mut state = WState::new(write.at, len, write.take, write.fence)
            .ok_or_else(|| bad("the write runs past the end of the stream's positions"))?;
        let clock = std::time::Instant::now();
        let now = || u64::try_from(clock.elapsed().as_millis()).unwrap_or(u64::MAX);
        let mut ev = WEvent::Go;
        let mut refusal = String::new();
        // Where the first byte goes, how many bytes landed for certain, and the fence of the last send.
        let (mut first, mut landed, mut fence) = (None, 0, write.fence);
        loop {
            let (next, actions) = wstep(state, ev, now(), handle::draw());
            state = next;
            for action in actions {
                match action {
                    WAction::Take => (ev, refusal) = self.write_once(scope, id, None).await?,
                    WAction::Send { at, fence: under } => {
                        landed = at - *first.get_or_insert(at);
                        fence = under;
                        // The bytes from `at`: the kernel never names a position outside the write.
                        let data = usize::try_from(landed)
                            .ok()
                            .and_then(|skip| write.data.get(skip..))
                            .unwrap_or_default();
                        let send = StdinWrite {
                            at: Some(at),
                            data,
                            fence,
                            ..write
                        };
                        (ev, refusal) = self.write_once(scope, id, Some(send)).await?;
                    }
                    WAction::Sleep { until_ms } => {
                        let wait = until_ms.saturating_sub(now()).saturating_add(1);
                        tokio::time::sleep(Duration::from_millis(wait)).await;
                        ev = WEvent::Tick;
                    }
                    WAction::Done { written, closed } => {
                        return Ok(StdinWritten {
                            written,
                            closed,
                            fence,
                        });
                    }
                    WAction::Fail {
                        fault,
                        status,
                        held,
                    } => {
                        return Err(write_error(fault, status, &refusal, landed, held));
                    }
                }
            }
        }
    }

    async fn resize(
        &self,
        scope: &JobScope,
        id: &JobId,
        size: PtySize,
    ) -> std::io::Result<PtySize> {
        let v = self
            .call(Self::op(
                "resize",
                scope,
                json!({ "id": id.as_str(), "cols": size.cols, "rows": size.rows }),
            ))
            .await
            .map_err(|e| match super::endpoint_status(&e) {
                Some(st) if st.status == 400 => {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, st.body.clone())
                }
                _ => refine(e, JobOp::Resize),
            })?;
        parse_pty(&v).ok_or_else(|| bad("resize", &v))
    }

    async fn signal(
        &self,
        scope: &JobScope,
        ids: &[JobId],
        signal: &str,
    ) -> std::io::Result<Vec<JobId>> {
        if !JOB_SIGNALS.contains(&signal) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("unsupported signal {signal:?}; one of {JOB_SIGNALS:?}"),
            ));
        }
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<&str> = ids.iter().map(JobId::as_str).collect();
        let v = self
            .call(Self::op(
                "signal",
                scope,
                json!({ "ids": ids, "signal": signal }),
            ))
            .await?;
        let sent = v
            .get("sent")
            .and_then(Value::as_array)
            .ok_or_else(|| bad("signal", &v))?;
        Ok(sent
            .iter()
            .filter_map(|i| JobId::parse(i.as_str()?))
            .collect())
    }

    async fn remove(
        &self,
        scope: &JobScope,
        ids: &[JobId],
        marks: &[(JobId, String)],
    ) -> std::io::Result<Removal> {
        if ids.is_empty() {
            return Ok(Removal::default());
        }
        let names: Vec<&str> = ids.iter().map(JobId::as_str).collect();
        let marks: serde_json::Map<String, Value> = marks
            .iter()
            .map(|(i, m)| (i.as_str().to_string(), json!(m)))
            .collect();
        let v = self
            .call(Self::op(
                "remove",
                scope,
                json!({ "ids": names, "marks": marks }),
            ))
            .await?;
        // An endpoint that predates marks answers `{}`: it removed on its own terms.
        let list = |k: &str| -> std::io::Result<Vec<JobId>> {
            let a = v
                .get(k)
                .and_then(Value::as_array)
                .ok_or_else(|| predates("job marks"))?;
            Ok(a.iter().filter_map(|i| JobId::parse(i.as_str()?)).collect())
        };
        Ok(Removal {
            running: list("running")?,
            mismatch: list("mismatch")?,
        })
    }

    async fn wipe(&self, scope: &JobScope) -> std::io::Result<Vec<String>> {
        self.wipe_grace(scope, KILL_GRACE_MS).await
    }
}

/// What a job stream's line says.
#[derive(Debug, PartialEq, Eq)]
pub enum JobFrame {
    Event(Event),
    Heartbeat,
    /// Final: the job ended, with an exit code or by a signal, and when (epoch seconds) if the endpoint says.
    End(JobEnd, Option<u64>),
    /// Final: the endpoint failed.
    Error(String),
}

/// A job stream's non-final news, owned.
#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    /// The job's process group, its mark, whether it was started with its stdin open (the echo of
    /// `stdin_open`), the terminal's size (the echo of `pty`) and the start's idempotency key (its echo).
    Started(u32, Option<String>, bool, Option<PtySize>, Option<String>),
    /// An attach's answer: the job's mark and the offset the stream starts at.
    Attached(String, u64),
    Output(Vec<u8>, Stream),
    Gap(u64),
    ShellExit(i32),
}

#[derive(Deserialize)]
struct WireAttached {
    mark: String,
    from: u64,
}

#[derive(Deserialize)]
struct WireJobFrame {
    started: Option<u64>,
    mark: Option<String>,
    attached: Option<WireAttached>,
    #[serde(default)]
    stdin: bool,
    pty: Option<Value>,
    key: Option<String>,
    stdout: Option<String>,
    stderr: Option<String>,
    gap: Option<u64>,
    shell_exit: Option<i64>,
    exit_code: Option<i64>,
    signal: Option<i64>,
    ended: Option<u64>,
    #[serde(default)]
    timed_out: bool,
    error: Option<String>,
}

/// Decode one line of a job stream. The frames are streaming's (`stdout`, `stderr`, `{}`,
/// `shell_exit`, `exit_code`, `signal`, `error`) plus `started` and `gap`; an output frame names its
/// stream, and concatenated they are the job's combined output. Unknown fields are ignored, and a line with none known is a heartbeat.
pub fn decode_job_frame(line: &[u8]) -> Result<JobFrame, String> {
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    if line.iter().all(u8::is_ascii_whitespace) {
        return Ok(JobFrame::Heartbeat);
    }
    let w: WireJobFrame = serde_json::from_slice(line).map_err(|e| {
        format!(
            "unparseable job frame ({e}): {}",
            String::from_utf8_lossy(&line[..line.len().min(200)])
        )
    })?;
    let b64 = |s: &str| {
        base64::engine::general_purpose::STANDARD
            .decode(s)
            .map_err(|e| format!("output is not standard base64 ({e})"))
    };
    // Numbers are read wide and narrowed here, so an out-of-range value is an error: never a panic
    // (the signal sum) and never a truncated status.
    Ok(if let Some(e) = w.error {
        JobFrame::Error(e)
    } else if let Some(a) = w.attached {
        JobFrame::Event(Event::Attached(a.mark, a.from))
    } else if let Some(p) = w.started {
        let p = u32::try_from(p).map_err(|_| wire_out_of_range("started", p))?;
        let pty = w.pty.as_ref().and_then(parse_pty);
        JobFrame::Event(Event::Started(p, w.mark, w.stdin, pty, w.key))
    } else if let Some(s) = w.stdout.as_deref() {
        JobFrame::Event(Event::Output(b64(s)?, Stream::Stdout))
    } else if let Some(s) = w.stderr.as_deref() {
        JobFrame::Event(Event::Output(b64(s)?, Stream::Stderr))
    } else if let Some(n) = w.gap {
        JobFrame::Event(Event::Gap(n))
    } else if let Some(c) = w.shell_exit {
        JobFrame::Event(Event::ShellExit(wire_i32("shell_exit", c)?))
    } else if let Some(c) = w.exit_code {
        JobFrame::End(JobEnd::Exit(wire_i32("exit_code", c)?), w.ended)
    } else if let Some(s) = w.signal {
        let s = wire_i32("signal", s)?;
        // The status `128 + s` must fit too: a signal past it is a protocol error.
        128i32
            .checked_add(s)
            .ok_or_else(|| wire_out_of_range("signal", s))?;
        JobFrame::End(JobEnd::Signal(s), w.ended)
    } else if w.timed_out {
        JobFrame::Error("the endpoint timed the job out".into())
    } else {
        JobFrame::Heartbeat
    })
}

/// A wire integer that must fit an `i32`; anything wider is a protocol error.
fn wire_i32(field: &str, v: i64) -> Result<i32, String> {
    i32::try_from(v).map_err(|_| wire_out_of_range(field, v))
}

fn wire_out_of_range(field: &str, v: impl std::fmt::Display) -> String {
    format!("job frame field `{field}` is out of range: {v}")
}

fn status(state: &str, code: Option<i32>) -> Option<JobStatus> {
    Some(match state {
        "running" => JobStatus::Running,
        "exited" => JobStatus::ShellExited(code?),
        "ended" => JobStatus::Ended(code?),
        "lost" => JobStatus::Lost,
        "gone" => JobStatus::Gone,
        _ => return None,
    })
}

/// The `code` of a job answer: absent or null is `None`; an integer that does not fit an `i32`
/// (or is not an integer) is a protocol error.
fn code_field(v: &Value) -> std::io::Result<Option<i32>> {
    match v.get("code") {
        None | Some(Value::Null) => Ok(None),
        Some(c) => c
            .as_i64()
            .and_then(|c| i32::try_from(c).ok())
            .map(Some)
            .ok_or_else(|| {
                std::io::Error::other(format!("unreadable job answer: `code` is not an i32: {c}"))
            }),
    }
}

/// The `signal` of a job answer: present only for a job whose state has a code (`exited`, `ended`).
/// Absent or null is `None`; an integer that does not fit an `i32` is a protocol error.
fn signal_field(v: &Value, status: JobStatus) -> std::io::Result<Option<i32>> {
    match v.get("signal") {
        None | Some(Value::Null) => Ok(None),
        Some(s) => {
            let n = s
                .as_i64()
                .and_then(|n| i32::try_from(n).ok())
                .ok_or_else(|| {
                    std::io::Error::other(format!(
                        "unreadable job answer: `signal` is not an i32: {s}"
                    ))
                })?;
            Ok(matches!(status, JobStatus::ShellExited(_) | JobStatus::Ended(_)).then_some(n))
        }
    }
}

fn bad(what: &str, v: &Value) -> std::io::Error {
    std::io::Error::other(format!("unreadable job {what}: {v}"))
}

/// A `read` answer: `{"state", "code", "signal"?, "offset", "end", "data"}`.
pub fn parse_read(v: &Value) -> std::io::Result<ReadChunk> {
    let code = code_field(v)?;
    let st = v
        .get("state")
        .and_then(Value::as_str)
        .and_then(|s| status(s, code))
        .ok_or_else(|| bad("read", v))?;
    let signal = signal_field(v, st)?;
    let num = |k: &str| v.get(k).and_then(Value::as_u64).unwrap_or(0);
    let data = base64::engine::general_purpose::STANDARD
        .decode(v.get("data").and_then(Value::as_str).unwrap_or(""))
        .map_err(|_| bad("read", v))?;
    let stderr = match v.get("stderr_ranges") {
        None | Some(Value::Null) => Vec::new(),
        Some(r) => r
            .as_array()
            .and_then(|a| {
                a.iter()
                    .map(|p| {
                        let p = p.as_array()?;
                        Some((p.first()?.as_u64()?, p.get(1)?.as_u64()?))
                    })
                    .collect::<Option<Vec<_>>>()
            })
            .ok_or_else(|| bad("read", v))?,
    };
    Ok(ReadChunk {
        status: st,
        signal,
        offset: num("offset"),
        end: num("end"),
        data,
        stderr,
        pty: pty_info(v),
    })
}

/// A terminal's size as the wire echoes it; `None` when absent or not two integers from 1 to 1024.
pub fn parse_pty(v: &Value) -> Option<PtySize> {
    PtySize::new(v.get("cols")?.as_u64()?, v.get("rows")?.as_u64()?)
}

/// The `pty` member of a `list` entry or `read` answer: terminals only.
fn pty_info(v: &Value) -> Option<PtyInfo> {
    let p = v.get("pty")?;
    Some(PtyInfo {
        size: parse_pty(p)?,
        open: p.get("open").and_then(Value::as_bool).unwrap_or(false),
    })
}

/// A `write` answer: `{"written", "closed"?}`.
pub fn parse_written(v: &Value) -> std::io::Result<StdinWritten> {
    Ok(StdinWritten {
        written: v
            .get("written")
            .and_then(Value::as_u64)
            .ok_or_else(|| bad("write", v))?,
        closed: v.get("closed").and_then(Value::as_bool).unwrap_or(false),
        fence: v.get("fence").and_then(Value::as_u64),
    })
}

/// The error for an endpoint that ignores something the request asked for.
pub(super) fn predates(what: &str) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        format!("the endpoint predates {what}: it ran the job without it"),
    )
}

/// A `list` answer: `{"jobs": [{"id", "mark", "command", "args", "outputStart", "outputEnd", "state", "code", "signal"?, "kept", "num", "kind", "seen", "started",
/// "ended", "label"}], "more"?}`. A job whose id is not one is skipped, never followed. An endpoint bounds its ended rows and
/// answers the count it left out as `more`; this parsing reads the rows it was given either way.
pub fn parse_list(v: &Value) -> std::io::Result<Vec<JobInfo>> {
    let jobs = v
        .get("jobs")
        .and_then(Value::as_array)
        .ok_or_else(|| bad("list", v))?;
    let mut out = Vec::with_capacity(jobs.len());
    for j in jobs {
        // A code that does not fit is a protocol error for the whole answer, even on a job skipped below.
        let code = code_field(j)?;
        let (Some(id), Some(state)) = (
            j.get("id").and_then(Value::as_str).and_then(JobId::parse),
            j.get("state").and_then(Value::as_str),
        ) else {
            continue;
        };
        let Some(status) = status(state, code) else {
            continue;
        };
        let signal = signal_field(j, status)?;
        let num = |k: &str| j.get(k).and_then(Value::as_u64);
        let text = |k: &str| j.get(k).and_then(Value::as_str).map(str::to_string);
        // An endpoint that predates marks says none: its list is not trusted.
        let (Some(mark), Some(command), Some(args)) = (
            text("mark"),
            text("command"),
            j.get("args").and_then(Value::as_array).map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(str::to_string))
                    .collect::<Vec<_>>()
            }),
        ) else {
            return Err(predates("job marks"));
        };
        out.push(JobInfo {
            id,
            mark,
            command,
            args,
            output_start: num("outputStart").unwrap_or(0),
            output_end: num("outputEnd").unwrap_or(0),
            status,
            signal,
            kept: j.get("kept").and_then(Value::as_bool).unwrap_or(false),
            num: num("num"),
            kind: j.get("kind").and_then(Value::as_str).map(str::to_string),
            seen: num("seen").unwrap_or(0),
            started: num("started").unwrap_or(0),
            ended: num("ended").unwrap_or(0),
            label: j
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            pty: pty_info(j),
        });
    }
    Ok(out)
}

/// A `kill`/`wipe` answer: `{"survivors": [{"id"?, "pids": [..]}]}`, described.
pub fn parse_survivors(v: &Value) -> Vec<(Option<String>, String)> {
    v.get("survivors")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .map(|s| {
                    let pids: Vec<String> = s
                        .get("pids")
                        .and_then(Value::as_array)
                        .map(|p| {
                            p.iter()
                                .filter_map(Value::as_u64)
                                .map(|p| p.to_string())
                                .collect()
                        })
                        .unwrap_or_default();
                    (
                        s.get("id").and_then(Value::as_str).map(str::to_string),
                        describe_survivors(&pids),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

fn describe_survivors(pids: &[String]) -> String {
    match pids {
        [] => "a process in the sandbox".to_string(),
        [one] => format!("process {one} in the sandbox"),
        many => format!("processes {} in the sandbox", many.join(", ")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_signal_past_the_i32_sum_is_an_error_not_a_panic() {
        let err = decode_job_frame(br#"{"signal":2147483647}"#).unwrap_err();
        assert!(
            err.contains("`signal`") && err.contains("2147483647"),
            "{err}"
        );
        assert!(decode_job_frame(br#"{"signal":4294967297}"#).is_err());
        assert_eq!(
            decode_job_frame(br#"{"signal":9}"#),
            Ok(JobFrame::End(JobEnd::Signal(9), None))
        );
    }

    #[test]
    fn a_wide_exit_code_is_an_error_not_a_truncation() {
        let err = decode_job_frame(br#"{"exit_code":4294967297}"#).unwrap_err();
        assert!(
            err.contains("`exit_code`") && err.contains("4294967297"),
            "{err}"
        );
        assert!(decode_job_frame(br#"{"shell_exit":4294967297}"#).is_err());
        assert_eq!(
            decode_job_frame(br#"{"exit_code":3}"#),
            Ok(JobFrame::End(JobEnd::Exit(3), None))
        );
        assert!(decode_job_frame(br#"{"started":4294967297}"#).is_err());
    }

    #[test]
    fn a_wide_read_code_is_an_error_not_ended_one() {
        let wide =
            json!({"state": "ended", "code": 4294967297_u64, "offset": 0, "end": 0, "data": ""});
        assert!(parse_read(&wide).is_err());
        let running =
            json!({"state": "running", "code": 4294967297_u64, "offset": 0, "end": 0, "data": ""});
        assert!(parse_read(&running).is_err());
        let ok = json!({"state": "ended", "code": 3, "offset": 0, "end": 0, "data": ""});
        assert_eq!(parse_read(&ok).unwrap().status, JobStatus::Ended(3));
    }

    #[test]
    fn a_wide_code_in_a_list_is_an_error() {
        let wide = json!({"jobs": [{"id": "j1", "state": "ended", "code": 4294967297_u64}]});
        assert!(parse_list(&wide).is_err());
    }

    #[test]
    fn a_refusal_is_the_job_condition_of_its_status_and_operation() {
        let c = JobError::classify;
        let code = |op, st, body| c(op, st, body).map(|j| j.code());
        assert_eq!(
            code(JobOp::Start, 409, "the job exists"),
            Some("job_exists")
        );
        assert_eq!(code(JobOp::Start, 507, "disk full"), Some("disk_full"));
        assert_eq!(code(JobOp::Other, 404, "no such job"), Some("job_gone"));
        // The same status means nothing for another operation, and 5xx is no condition.
        assert_eq!(code(JobOp::Other, 409, "x"), None);
        assert_eq!(code(JobOp::Start, 404, "x"), None);
        assert_eq!(code(JobOp::Start, 503, "x"), None);
    }

    #[test]
    fn a_stdin_write_ends_with_the_job_condition_the_kernel_named() {
        use super::super::jobs::StdinClosedReason::{Closed, HungUp, NeverOpened};
        use job_client::write::WFault;
        use std::io::ErrorKind::{BrokenPipe, InvalidInput, NotFound, TimedOut};
        let of = |f, body| JobError::of_write(f, body, 2, Some(9));
        assert!(matches!(
            of(WFault::JobGone, "x"),
            Some(JobError::Gone { .. })
        ));
        assert!(matches!(
            of(WFault::NoStdin, "x"),
            Some(JobError::StdinClosed {
                reason: NeverOpened,
                ..
            })
        ));
        assert!(matches!(
            of(WFault::Closed, "x"),
            Some(JobError::StdinClosed { reason: Closed, .. })
        ));
        assert!(matches!(
            of(WFault::HungUp, "x"),
            Some(JobError::StdinClosed { reason: HungUp, .. })
        ));
        assert!(matches!(
            of(WFault::Gap, "x"),
            Some(JobError::StdinGap { .. })
        ));
        assert!(matches!(
            of(WFault::Stale, "x"),
            Some(JobError::StdinTaken {
                landed: 2,
                position: Some(9),
                ..
            })
        ));
        assert!(of(WFault::TooLarge, "x").is_none() && of(WFault::Protocol, "x").is_none());
        // Each keeps the ErrorKind this client has always reported.
        let kind = |f| of(f, "").unwrap().io_kind();
        assert_eq!(kind(WFault::JobGone), NotFound);
        assert_eq!(kind(WFault::NoStdin), InvalidInput);
        assert_eq!(kind(WFault::Gap), TimedOut);
        assert_eq!(kind(WFault::Closed), BrokenPipe);
        assert_eq!(
            write_error(WFault::TooLarge, 413, "x", 0, None).kind(),
            InvalidInput
        );
    }

    #[test]
    fn the_silence_limit_follows_the_heartbeat() {
        use super::super::stream::silence_limit;
        assert_eq!(silence_limit(None), Duration::from_secs(30));
        assert_eq!(silence_limit(Some(1)), Duration::from_secs(30));
        assert_eq!(silence_limit(Some(60)), Duration::from_secs(130));
        assert_eq!(silence_limit(Some(240)), Duration::from_secs(490));
        assert!(check_beat(Some(0)).is_err() && check_beat(Some(241)).is_err());
        assert!(check_beat(Some(240)).is_ok() && check_beat(None).is_ok());
    }

    #[test]
    fn a_started_frame_echoes_the_terminal_only_when_it_is_a_valid_size() {
        let echoed = decode_job_frame(br#"{"started":7,"stdin":true,"pty":{"cols":80,"rows":24}}"#);
        assert_eq!(
            echoed,
            Ok(JobFrame::Event(Event::Started(
                7,
                None,
                true,
                PtySize::new(80, 24),
                None
            )))
        );
        for bad in [
            r#"{"started":7,"stdin":true}"#,
            r#"{"started":7,"stdin":true,"pty":{"cols":0,"rows":24}}"#,
            r#"{"started":7,"stdin":true,"pty":{"cols":80,"rows":1025}}"#,
            r#"{"started":7,"stdin":true,"pty":"80x24"}"#,
        ] {
            assert_eq!(
                decode_job_frame(bad.as_bytes()),
                Ok(JobFrame::Event(Event::Started(7, None, true, None, None))),
                "{bad}"
            );
        }
    }

    #[test]
    fn a_terminal_size_is_one_to_1024_each_way() {
        assert!(PtySize::new(1, 1).is_some() && PtySize::new(1024, 1024).is_some());
        for (c, r) in [(0, 24), (1025, 24), (80, 0), (80, 1025), (70_000, 24)] {
            assert_eq!(PtySize::new(c, r), None, "{c}x{r}");
        }
    }

    #[test]
    fn list_and_read_report_the_terminal_of_a_terminal_job_only() {
        let base =
            json!({"mark": "m", "command": "sh", "args": [], "outputStart": 0, "outputEnd": 0});
        let with = |extra: Value| {
            let mut v = base.clone();
            v.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            v
        };
        let list = json!({"jobs": [
            with(json!({"id": "aa", "state": "running", "pty": {"cols": 120, "rows": 40, "open": true}})),
            with(json!({"id": "bb", "state": "running"})),
        ]});
        let jobs = parse_list(&list).unwrap();
        assert_eq!(
            jobs[0].pty,
            Some(PtyInfo {
                size: PtySize::new(120, 40).unwrap(),
                open: true
            })
        );
        assert_eq!(jobs[1].pty, None);
        let read = json!({"state": "running", "offset": 0, "end": 0, "data": "",
            "pty": {"cols": 80, "rows": 24, "open": false}});
        let chunk = parse_read(&read).unwrap();
        assert_eq!(chunk.pty.map(|p| (p.size.cols, p.open)), Some((80, false)));
        assert!(chunk.stderr.is_empty());
    }

    #[test]
    fn a_resize_refusal_is_the_job_condition_of_its_status() {
        let c = JobError::classify;
        let code = |st| c(JobOp::Resize, st, "x").map(|j| j.code());
        assert_eq!(code(404), Some("job_gone"));
        assert_eq!(code(409), Some("conflict"));
        // 400 is the caller's size, which the client checks first; it is no job condition.
        assert_eq!(code(400), None);
        assert_eq!(c(JobOp::Resize, 409, "x").unwrap().kind(), "conflict");
    }
}
