//! The Rust SDK's job handle: the shell around the client kernel (`job_client::step`).
//!
//! It decides nothing. It sends the request the kernel names, reads the answer or the next line,
//! turns it into a kernel [`Ev`], and does what the [`Action`]s say: open a stream, hand output to the
//! sink, sleep, finish or fail. Whether to reopen, from which offset, how long to wait, what a status
//! means and what a gap is are all the kernel's (proven in Verus; see `crates/job-client`). Dropping the
//! future is the caller's cancel: it drops the connection (a held job not kept by then is killed by the
//! sandbox) and nothing else.

use std::time::{Duration, Instant};

use job_client::step::{
    self, Action, Authority, Event as Ev, Fault, Frame as KFrame, Mark, State, silence_limit_ms,
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::super::jobs::{
    EventSink, JobEnd, JobError, JobEvent, JobId, JobOp, JobScope, JobSpec, PtySize, SandboxJobs,
    Stream, TermSize,
};
use super::super::stream::FrameReader;
use super::super::{EndpointStatus, HttpExecRunner, STREAM_DEADLINE, endpoint_status};
use super::{Event, INERT, JobFrame, NativeJobs, OP_TIMEOUT, decode_job_frame, predates};

/// What a handle drives: the endpoint, the job, and (for a start) what to run.
pub(super) struct Handle<'a> {
    pub runner: &'a HttpExecRunner,
    pub scope: &'a JobScope,
    pub id: &'a JobId,
    /// The command a `Start` action sends; `None` for a handle that only attaches.
    pub spec: Option<&'a JobSpec>,
    pub beat: Option<u32>,
    /// Whether an attach carries the output (`false`: status only).
    pub output: bool,
    /// Whether the kernel's remove-on-exit-read is on: the handle removes its incarnation once the end was taken.
    pub remove: bool,
    /// The start is a kept job's (`hold: false`): one request, one JSON answer, and the handle ends at the
    /// accepted echo (`Driven::Started`) instead of following the job.
    pub kept: bool,
    /// The terminal handle's latest size, shared with the handle: the kernel is told it again after every wait
    /// (so a size set while the stream was down is the one it sends at the reattach).
    pub term: Option<&'a TermSize>,
}

/// How a handle ended: the job's end, or (a kept start) the echo the kernel accepted.
pub(super) enum Driven {
    End(JobEnd),
    Started,
}

/// What the handle reads its frames from: a stream, or the one line a kept start answers with.
enum Conn {
    Stream(FrameReader),
    Line(Option<Vec<u8>>),
}

/// The shell's clock: milliseconds since the handle began. A test makes it run `divisor` times
/// faster (`HttpExecRunner::with_time_divisor`); this is the one place that is read.
struct Clock {
    began: Instant,
    divisor: u64,
}

impl Clock {
    fn now(&self) -> u64 {
        let ms = u64::try_from(self.began.elapsed().as_millis()).unwrap_or(u64::MAX);
        ms.saturating_mul(self.divisor)
    }

    /// The real time to wait for the clock to reach `until`.
    fn wait(&self, until: u64) -> Duration {
        Duration::from_millis(until.saturating_sub(self.now()) / self.divisor.max(1) + 1)
    }
}

/// A refusal the endpoint gave, kept to say what ended the handle.
struct Refusal {
    kind: std::io::ErrorKind,
    status: u16,
    body: String,
    text: String,
}

impl Refusal {
    fn error(&self) -> std::io::Error {
        std::io::Error::new(
            self.kind,
            EndpointStatus::new(self.status, self.body.clone(), self.text.clone()),
        )
    }
}

/// What the stream's last decoded line carried that the kernel's [`KFrame`] does not.
#[derive(Default)]
struct Payload {
    bytes: Vec<u8>,
    stream: Option<Stream>,
    pgid: u32,
    /// The start's key as the `started` frame echoed it, and the key the start sent.
    key: Option<String>,
    sent: String,
    /// The text of an error frame.
    error: Option<String>,
    /// What the start asked for (stdin, a terminal) and what the `started` frame said it opened: which
    /// echo a refused one was, for the message only (the kernel decides the refusal).
    asked_stdin: bool,
    asked_pty: bool,
    echoed_stdin: bool,
    echoed_pty: bool,
    /// The final frame's time (epoch seconds), when it carries one.
    ended: Option<u64>,
}

pub(super) fn draw() -> u32 {
    let mut b = [0u8; 4];
    let _ = getrandom::fill(&mut b);
    u32::from_le_bytes(b)
}

fn mark_text(m: &Mark) -> &str {
    std::str::from_utf8(m.as_bytes()).unwrap_or("")
}

/// Drive `state` to the job's end: every decision is `step`'s.
pub(super) async fn drive(
    h: &Handle<'_>,
    s: State,
    events: EventSink<'_>,
) -> std::io::Result<JobEnd> {
    match drive_to(h, s, events).await? {
        Driven::End(end) => Ok(end),
        Driven::Started => Err(std::io::Error::other("job stream: stopped at the start")),
    }
}

/// Drive `state` until it ends, or (a kept start, `h.kept`) until the kernel has accepted the echo of the
/// start: every decision is `step`'s, the refusal of an echo (`NotOffered`, with a `Kill`) included.
pub(super) async fn drive_to(
    h: &Handle<'_>,
    mut s: State,
    events: EventSink<'_>,
) -> std::io::Result<Driven> {
    let clock = Clock {
        began: Instant::now(),
        divisor: h.runner.time_divisor,
    };
    let key = match h.spec {
        Some(spec) => super::start_key(spec)?,
        None => String::new(),
    };
    let silence = |ms: u64| Duration::from_millis(ms);
    let mut reader: Option<Conn> = None;
    let mut refusal: Option<Refusal> = None;
    let mut payload = Payload {
        sent: key.clone(),
        asked_stdin: h.spec.is_some_and(|s| s.stdin_open),
        asked_pty: h.spec.is_some_and(|s| s.pty.is_some()),
        ..Payload::default()
    };
    let mut end: Option<JobEnd> = None;
    let mut ev = Ev::Go;
    // The event that follows the one just fed, when an action asks for two (a wait: the size, then the tick).
    let mut then: Option<Ev> = None;
    let mut limit = silence(silence_limit_ms(h.beat));
    loop {
        let (next_state, actions) = step::step(s, ev, clock.now(), draw());
        s = next_state;
        // The event the last I/O action produced, if it did.
        let mut next: Option<Ev> = None;
        for action in actions {
            match action {
                Action::Start { silence_ms, .. } => {
                    limit = silence(silence_ms);
                    next = Some(open(h, Opening::Start(&key), &mut reader, &mut refusal).await?);
                }
                Action::OpenAttach {
                    offset,
                    mark,
                    silence_ms,
                } => {
                    limit = silence(silence_ms);
                    let o = Opening::Attach { offset, mark };
                    next = Some(open(h, o, &mut reader, &mut refusal).await?);
                }
                // The kernel took the first frame: the sink hears of the incarnation.
                Action::Started { mark, .. } => {
                    events(JobEvent::Started(payload.pgid, mark_text(&mark)));
                    if h.kept {
                        return Ok(Driven::Started);
                    }
                }
                Action::Attached { mark, from } => {
                    events(JobEvent::Attached {
                        mark: mark_text(&mark),
                        from,
                    });
                }
                // Not an end: the shell left processes running, and the sink hears of it.
                Action::ShellExit { code } => events(JobEvent::ShellExit(code)),
                // A kept start whose echo was refused: stop it, so nothing can name it and nothing
                // is left running that expects its stdin or terminal. Best effort, as the refusal is.
                Action::Kill => {
                    let _ = NativeJobs::over(h.runner)
                        .kill(h.scope, std::slice::from_ref(h.id), true)
                        .await;
                }
                Action::CloseStream => {
                    // After the final frame the body is let end, so the endpoint sees a stream that
                    // finished (and the connection goes back to the pool); any other close is a drop.
                    if let Some(Conn::Stream(r)) = reader.take()
                        && matches!(ev, Ev::Frame(KFrame::Exit { .. }))
                    {
                        r.finish().await;
                    }
                }
                Action::Deliver { at, len, dropped } => {
                    if dropped > 0 {
                        events(JobEvent::Gap(dropped));
                    }
                    debug_assert_eq!(len as usize, payload.bytes.len());
                    events(JobEvent::At(at));
                    let stream = payload.stream.unwrap_or(Stream::Stdout);
                    events(JobEvent::Output(&payload.bytes, stream));
                }
                Action::DeliverExit {
                    code,
                    signal,
                    dropped,
                    ..
                } => {
                    if dropped > 0 {
                        events(JobEvent::Gap(dropped));
                    }
                    if let Some(t) = payload.ended {
                        events(JobEvent::Ended(t));
                    }
                    end = Some(if signal != 0 {
                        JobEnd::Signal(signal)
                    } else {
                        JobEnd::Exit(code)
                    });
                }
                // Not an end: the front has been out of reach for a while. Said once a second try is
                // spent, then on every further miss; the handle keeps going until the job ends.
                Action::Reconnecting { attempts, since_ms } => {
                    tracing::warn!(
                        job = %h.id, attempts, since_ms,
                        "the exec endpoint is out of reach; reconnecting to the job"
                    );
                }
                Action::Sleep { until_ms } => {
                    tokio::time::sleep(clock.wait(until_ms)).await;
                    // The wait ends with the terminal's latest size, so a size set while the stream was down
                    // is the one the reattach sends, and then with the tick.
                    next = Some(match h.term {
                        Some(t) => {
                            let (cols, rows) = t.get();
                            then = Some(Ev::Tick);
                            Ev::Resize { cols, rows }
                        }
                        None => Ev::Tick,
                    });
                }
                // The terminal's size, set where the kernel says (after an attach, or at once): the wire's
                // `resize`. A refusal is not the handle's to act on: a job that ended or a terminal that
                // hung up shows on the stream.
                Action::Resize { cols, rows } => {
                    if let Some(size) = PtySize::new(u64::from(cols), u64::from(rows))
                        && let Err(e) = NativeJobs::over(h.runner).resize(h.scope, h.id, size).await
                    {
                        tracing::debug!(job = %h.id, error = %e, "the terminal's size was not set");
                    }
                }
                // Remove-on-exit-read: this incarnation, after its end was taken. A handle that did not
                // ask for it is never told to.
                Action::Remove { mark } => {
                    if !h.remove {
                        return Err(std::io::Error::other("job stream: unexpected remove"));
                    }
                    next = Some(remove(h, &mark).await);
                }
                Action::Fail { fault, status, .. } => {
                    return Err(fault_error(fault, status, refusal.take(), &payload));
                }
                Action::Finish => {
                    return end
                        .map(Driven::End)
                        .ok_or_else(|| std::io::Error::other("job stream: no end"));
                }
                Action::Detached => {
                    return Err(std::io::Error::other("job stream: closed"));
                }
            }
        }
        ev = match next.or_else(|| then.take()) {
            Some(e) => e,
            None => match s.phase {
                step::Phase::Confirming | step::Phase::Streaming => {
                    read(&mut reader, limit, &mut payload).await
                }
                // The exit was handed over and nobody holds it back.
                step::Phase::ExitHeld => Ev::ExitTaken,
                _ => return Err(std::io::Error::other("job stream: the handle stalled")),
            },
        };
    }
}

enum Opening<'k> {
    Start(&'k str),
    Attach { offset: u64, mark: Mark },
}

/// Send the request the kernel named. A 2xx opens the reader; a refusal is an `Answered` status; a
/// connection that cannot be had is `Broke`. Only a request that can never be sent is an error.
async fn open(
    h: &Handle<'_>,
    what: Opening<'_>,
    reader: &mut Option<Conn>,
    refusal: &mut Option<Refusal>,
) -> std::io::Result<Ev> {
    let sent = match what {
        Opening::Start(key) => {
            let Some(spec) = h.spec else {
                return Err(std::io::Error::other("job handle: no command to start"));
            };
            let job = NativeJobs::start_op(h.scope, h.id, !h.kept, spec, key);
            h.runner
                .send_env_beat(
                    &spec.program,
                    &spec.args,
                    spec.cwd.as_deref(),
                    if h.kept { OP_TIMEOUT } else { STREAM_DEADLINE },
                    None,
                    !h.kept,
                    Some(&job),
                    &spec.env,
                    h.beat,
                )
                .await
        }
        Opening::Attach { offset, mark } => {
            let mut extra = json!({ "id": h.id.as_str(), "offset": offset, "output": h.output });
            if mark.len > 0 {
                extra["mark"] = Value::String(mark_text(&mark).to_string());
            }
            let job = NativeJobs::op("attach", h.scope, extra);
            h.runner
                .send_env_beat(
                    INERT,
                    &[],
                    None,
                    STREAM_DEADLINE,
                    None,
                    true,
                    Some(&job),
                    &[],
                    h.beat,
                )
                .await
        }
    };
    match sent {
        Ok(resp) if h.kept => {
            // A kept start is one JSON answer, the record a held start's first frame is.
            let (body, _) = h.runner.read_capped(resp).await?;
            *reader = Some(Conn::Line(Some(body)));
            Ok(Ev::Answered {
                status: 200,
                retry_after_s: 0,
                authority: Authority::NotAuthoritative,
            })
        }
        Ok(resp) => {
            *reader = Some(Conn::Stream(FrameReader::new(resp)));
            Ok(Ev::Answered {
                status: 200,
                retry_after_s: 0,
                authority: Authority::NotAuthoritative,
            })
        }
        Err(e) => {
            if let Some(st) = endpoint_status(&e) {
                *refusal = Some(Refusal {
                    kind: e.kind(),
                    status: st.status,
                    body: st.body.clone(),
                    text: st.to_string(),
                });
                return Ok(Ev::Answered {
                    status: st.status,
                    retry_after_s: st.retry_after_s,
                    authority: authority_of(st.status, &st.body, h.runner.sandbox_id()),
                });
            }
            // A request that cannot be made (a heartbeat out of range, an endpoint that does not
            // apply the command's env) will not be made by waiting.
            if matches!(
                e.kind(),
                std::io::ErrorKind::Unsupported | std::io::ErrorKind::InvalidInput
            ) {
                return Err(e);
            }
            // Nothing reached a server: refused, or no route. The kernel ends a start nothing answered
            // (`T`) and keeps every other handle reconnecting.
            if matches!(
                e.kind(),
                std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::AddrNotAvailable
                    | std::io::ErrorKind::HostUnreachable
                    | std::io::ErrorKind::NetworkUnreachable
            ) {
                return Ok(Ev::Unreached);
            }
            // A kept start is one request with a caller waiting on it: what keeps it from an answer is the
            // caller's error to see (it may call again, the key makes that safe), not a cut to wait out.
            if h.kept {
                return Err(e);
            }
            Ok(Ev::Broke)
        }
    }
}

/// Remove the job's incarnation `mark` and report the answer as a kernel event.
async fn remove(h: &Handle<'_>, mark: &Mark) -> Ev {
    let named = [(h.id.clone(), mark_text(mark).to_string())];
    match NativeJobs::over(h.runner)
        .remove(h.scope, std::slice::from_ref(h.id), &named)
        .await
    {
        Ok(_) => Ev::Answered {
            status: 200,
            retry_after_s: 0,
            authority: Authority::NotAuthoritative,
        },
        Err(e) => match endpoint_status(&e) {
            Some(st) => Ev::Answered {
                status: st.status,
                retry_after_s: st.retry_after_s,
                authority: authority_of(st.status, &st.body, h.runner.sandbox_id()),
            },
            None => Ev::Broke,
        },
    }
}

/// What the kernel makes of a refusal (`job_client::step::authority`, proven in Verus: the one place that
/// decides whether an answer is the backend's own word that the sandbox is gone or the session has ended).
/// This only parses the body into the fields it takes: a body that is not JSON, or a field of another type,
/// is a field that is not there. The sandbox id is the endpoint's configured one (`HttpExecRunner::sandbox_id`),
/// never read out of the URL here.
///
/// The answers it recognises, as captured: E2B for a sandbox it no longer has is `502`,
/// `content-type: application/json`, `{"sandboxId":"<id>","message":"The sandbox was not found","code":502}`
/// (Beyond's execfront tests the same answer, `api/app/execfront/e2b.go` `sandboxNotFound`); Beyond for a
/// session that has ended is `401`, `{"code":"session_ended","message":"session ended"}`
/// (`api/app/execfront/front.go` `statusFor`, `serve.go` `retryLater`).
pub(super) fn authority_of(status: u16, body: &str, ours: Option<&str>) -> Authority {
    #[derive(Deserialize, Default)]
    struct Said {
        code: Option<serde_json::Value>,
        message: Option<String>,
        #[serde(rename = "sandboxId")]
        sandbox_id: Option<String>,
    }
    let said: Said = serde_json::from_str(body).unwrap_or_default();
    let (code_num, code_text) = match &said.code {
        Some(serde_json::Value::Number(n)) => (n.as_u64(), ""),
        Some(serde_json::Value::String(t)) => (None, t.as_str()),
        _ => (None, ""),
    };
    step::authority(
        status,
        said.message.as_deref().unwrap_or("").as_bytes(),
        code_num,
        code_text.as_bytes(),
        said.sandbox_id.as_deref().unwrap_or("").as_bytes(),
        ours.unwrap_or("").as_bytes(),
    )
}

/// The next kernel event from the open stream: a frame, or `Broke` when it ended or went quiet.
async fn read(reader: &mut Option<Conn>, limit: Duration, p: &mut Payload) -> Ev {
    let (line, one) = match reader.as_mut() {
        None => return Ev::Broke,
        Some(Conn::Stream(r)) => match r.next_line(limit).await {
            Ok(Some(l)) => (l, false),
            Ok(None) | Err(_) => return Ev::Broke,
        },
        Some(Conn::Line(l)) => match l.take() {
            Some(l) => (l, true),
            None => return Ev::Broke,
        },
    };
    let decoded = decode_job_frame(&line);
    // A kept start's one answer is the `started` record or it is not the protocol.
    if one && !matches!(decoded, Ok(JobFrame::Event(Event::Started(..)))) {
        p.error = Some(format!(
            "unreadable job answer: the endpoint did not report the job's start: {}",
            String::from_utf8_lossy(&line[..line.len().min(200)])
        ));
        return Ev::Frame(KFrame::Bad);
    }
    Ev::Frame(match decoded {
        Err(e) => {
            p.error = Some(e);
            KFrame::Bad
        }
        Ok(JobFrame::Heartbeat) => KFrame::Heartbeat,
        Ok(JobFrame::Error(e)) => {
            p.error = Some(e);
            KFrame::Bad
        }
        Ok(JobFrame::End(JobEnd::Exit(code), ended)) => {
            p.ended = ended;
            KFrame::Exit { code, signal: 0 }
        }
        Ok(JobFrame::End(JobEnd::Signal(signal), ended)) => {
            p.ended = ended;
            KFrame::Exit { code: 0, signal }
        }
        Ok(JobFrame::Event(Event::Started(pgid, mark, stdin, echoed, key))) => {
            p.pgid = pgid;
            p.key = key;
            p.echoed_stdin = stdin;
            p.echoed_pty = echoed.is_some();
            KFrame::Started {
                mark: as_mark(mark.as_deref(), p),
                stdin,
                pty: echoed.is_some(),
                key: p.key.as_deref() == Some(p.sent.as_str()),
            }
        }
        Ok(JobFrame::Event(Event::Attached(mark, from))) => KFrame::Attached {
            mark: as_mark(Some(&mark), p),
            from,
        },
        Ok(JobFrame::Event(Event::Output(bytes, stream))) => {
            let len = bytes.len() as u64;
            p.bytes = bytes;
            p.stream = Some(stream);
            KFrame::Output { len }
        }
        Ok(JobFrame::Event(Event::Gap(n))) => KFrame::Gap { n },
        Ok(JobFrame::Event(Event::ShellExit(code))) => KFrame::ShellExit { code },
    })
}

/// A mark as the wire spelled it: no mark (an endpoint that predates marks) is the empty one, which
/// the kernel answers `NotOffered`; a malformed one is a bad frame.
fn as_mark(text: Option<&str>, p: &mut Payload) -> Mark {
    match text {
        None => Mark::none(),
        Some(t) => Mark::from_bytes(t.as_bytes()).unwrap_or_else(|| {
            p.error = Some(format!("the job's mark is not a mark: {t:?}"));
            Mark::none()
        }),
    }
}

/// A typed failure as the error a jobs call returns.
fn fault_error(fault: Fault, status: u16, refusal: Option<Refusal>, p: &Payload) -> std::io::Error {
    let body = refusal.as_ref().map(|r| r.body.clone()).unwrap_or_default();
    match fault {
        Fault::JobGone => JobError::gone(if body.is_empty() {
            "the job does not exist, or its id now names another job".to_string()
        } else {
            body
        })
        .into_io(),
        // A start of an id under another key says so in its body.
        Fault::JobExists => JobError::classify(JobOp::Start, 409, &body)
            .unwrap_or(JobError::Exists { text: body })
            .into_io(),
        Fault::DiskFull => JobError::DiskFull { text: body }.into_io(),
        // An answer that was not a frame at all is not an endpoint that predates something.
        Fault::NotOffered if p.error.is_some() => {
            std::io::Error::other(p.error.clone().unwrap_or_default())
        }
        // Which echo was missing, for the message: the stdin or the terminal that was asked for, the key, else the mark.
        Fault::NotOffered if p.asked_stdin && !p.echoed_stdin => predates("job stdin"),
        Fault::NotOffered if p.asked_pty && !p.echoed_pty => predates("job terminals"),
        Fault::NotOffered if p.key.as_deref() != Some(p.sent.as_str()) && p.pgid != 0 => {
            predates("start keys")
        }
        Fault::NotOffered => predates("job marks"),
        // The backend said the session has ended: the job's sandbox went with it.
        Fault::SessionEnded => JobError::SessionEnded {
            text: format!(
                "job stream: the session has ended{}",
                if body.is_empty() {
                    String::new()
                } else {
                    format!(" ({body})")
                }
            ),
        }
        .into_io(),
        // The backend said the sandbox is gone: the one answer that ends a handle for an unreachable sandbox.
        Fault::SandboxGone => JobError::SandboxGone {
            text: format!(
                "job stream: the sandbox no longer exists{}",
                if body.is_empty() {
                    String::new()
                } else {
                    format!(" ({body})")
                }
            ),
        }
        .into_io(),
        // A start nothing answered: the endpoint could not be reached at all.
        Fault::Transport => std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "job stream: the endpoint could not be reached",
        ),
        // No caller sends it: a Rust caller's deadline is a dropped future.
        Fault::Deadline => {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "job stream: deadline")
        }
        Fault::Auth | Fault::NoPty | Fault::Protocol => match refusal {
            Some(r) if r.status == status => r.error(),
            _ => std::io::Error::other(format!(
                "job stream: {}",
                p.error
                    .clone()
                    .unwrap_or_else(|| format!("unexpected answer (status {status})"))
            )),
        },
    }
}
