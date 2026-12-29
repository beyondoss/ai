//! The HTTP surface: hyper (HTTP/1.1, plus prior-knowledge HTTP/2) in front of the exec handlers.
//!
//! **Bounds.** One task and one socket per open connection: freed when the client closes, when
//! hyper's header-read timeout closes an idle or stalled one, or when its peer is lost ([`peer_lost`]). One closed
//! with a request body still arriving (an early refusal) reads and drops it first ([`LINGER_TIME`], [`LINGER_BYTES`]). The number of connections is not capped by
//! execd; the file-descriptor limit ends it. Out of descriptors, the accept loop answers the waiting
//! connections `503` with a spare descriptor and closes them (see [`accept_loop`]), and any other
//! accept error pauses the loop briefly instead of spinning. HTTP/2 concurrent streams per connection are hyper's default (200). One request holds
//! at most [`crate::Options::max_request_bytes`] of body (plus the parsed copy of it) until its
//! handler returns; N concurrent cold callers hold N times that, and the callers are the agent's
//! own tool calls, which are bounded by its session.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker, ready};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt as _, Limited};
use hyper::body::{Body as HttpBody, Frame, Incoming, SizeHint};
use hyper::header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE};
use hyper::{Method, Request as HttpRequest, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, Interest, ReadBuf};
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;

use crate::fault::{self, At, Who};
use crate::{Ctx, Route, RouteBody};
use execd_jobs::retire::Admit;

/// A response body: one buffer, or a stream of frames fed through a bounded channel.
pub(crate) enum Body {
    Full(Option<Bytes>),
    Stream(mpsc::Receiver<Bytes>),
}

impl HttpBody for Body {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        match self.get_mut() {
            Body::Full(b) => Poll::Ready(b.take().map(|b| Ok(Frame::data(b)))),
            Body::Stream(rx) => rx.poll_recv(cx).map(|o| o.map(|b| Ok(Frame::data(b)))),
        }
    }

    fn is_end_stream(&self) -> bool {
        matches!(self, Body::Full(None))
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Body::Full(Some(b)) => SizeHint::with_exact(b.len() as u64),
            Body::Full(None) => SizeHint::with_exact(0),
            Body::Stream(_) => SizeHint::default(),
        }
    }
}

pub(crate) type Resp = Response<Body>;

/// A JSON answer with this status, from a body already serialized into one buffer.
pub(crate) fn json_bytes(status: u16, body: Bytes) -> Resp {
    let mut r = Response::new(Body::Full(Some(body)));
    *r.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    r.headers_mut().insert(
        CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("application/json"),
    );
    r
}

/// A JSON answer with this status.
pub(crate) fn json_response(status: u16, body: &Value) -> Resp {
    json_bytes(status, Bytes::from(body.to_string()))
}

pub(crate) fn error_response(status: u16, msg: &str) -> Resp {
    json_response(status, &json!({ "error": msg }))
}

/// A stream's response head, and the sender that feeds its body. The channel is bounded, so a
/// slow client stalls whoever sends (the pipe readers) instead of growing memory.
pub(crate) fn stream_response() -> (Resp, mpsc::Sender<Bytes>) {
    // Depth 1: the least that lets the producer build the next frame while hyper writes the last.
    // Nothing observable depends on it; backpressure holds at any depth.
    let (tx, rx) = mpsc::channel(1);
    let mut r = Response::new(Body::Stream(rx));
    let h = r.headers_mut();
    h.insert(
        CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("application/x-ndjson"),
    );
    h.insert(
        CACHE_CONTROL,
        hyper::header::HeaderValue::from_static("no-store"),
    );
    // Behind nginx: the probe refuses an endpoint whose frames arrive all at once.
    h.insert(
        "x-accel-buffering",
        hyper::header::HeaderValue::from_static("no"),
    );
    (r, tx)
}

/// A one-shot answer that has started before it is finished: the same JSON `Content-Type` as ever,
/// the body fed by the sender.
pub(crate) fn json_stream_response() -> (Resp, mpsc::Sender<Bytes>) {
    let (tx, rx) = mpsc::channel(1);
    let mut r = Response::new(Body::Stream(rx));
    let h = r.headers_mut();
    h.insert(
        CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("application/json"),
    );
    h.insert(
        CACHE_CONTROL,
        hyper::header::HeaderValue::from_static("no-store"),
    );
    h.insert(
        "x-accel-buffering",
        hyper::header::HeaderValue::from_static("no"),
    );
    (r, tx)
}

/// What the agent sends, minus the job operation, which is parsed once it is known to be one.
#[derive(Deserialize)]
pub(crate) struct Request {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    pub cwd: Option<String>,
    /// Absent: no deadline, the connection is the command's lifetime.
    pub timeout_ms: Option<u64>,
    /// Standard base64, fed to the command's stdin and then closed.
    pub stdin: Option<String>,
    /// Kept as a value: only `true` streams, and any other type is an unknown shape to ignore.
    pub stream: Option<Value>,
    pub job: Option<Value>,
    /// Per-command environment: an object of strings. Kept as a value so a bad shape is a `400`
    /// naming the rule ([`parse_env`]), not a serde message that could quote a value.
    pub env: Option<Value>,
    /// `env`, once it passed [`parse_env`] (empty until the handler has checked it).
    #[serde(skip)]
    pub env_pairs: Vec<(String, String)>,
    /// The heartbeat this request runs at: the client's `Keepalive-Ping-Interval` when it is a
    /// whole number of seconds from 1 to 240, else the server's ([`beat_of`]). Set by the handler.
    #[serde(skip)]
    pub beat: std::time::Duration,
    /// Set by `POST /v1/exec`: refusals the run itself makes (`stdin` not base64, output over the
    /// cap) are answered in REST's error shape. The run is the same code.
    #[serde(skip)]
    pub rest: bool,
    /// This request's count in [`crate::Handle::activity`], which only the op that is not work may give back
    /// ([`Hold::release`]). Weak: the response body owns it, so a stream that outlives its body never keeps a
    /// request counted.
    #[serde(skip)]
    pub hold: Option<Weak<Hold>>,
    /// Set by the handler: the embedder's [`crate::Options::log_grant`] said yes for this request's headers.
    #[serde(skip)]
    pub log_granted: bool,
}

/// The request header a client names its heartbeat interval in, whole seconds (E2B's envd takes the
/// same one). Its value is checked by [`beat_of`].
pub(crate) const INTERVAL_HEADER: &str = "keepalive-ping-interval";

/// The heartbeat a request runs at: the kernel's decision (W1b) over the header's integer, or over
/// `None` when it is absent, not UTF-8 or not an integer.
pub(crate) fn beat_of(
    headers: &hyper::HeaderMap,
    default: std::time::Duration,
) -> std::time::Duration {
    let asked = headers
        .get(INTERVAL_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<i64>().ok());
    let default_ms = u64::try_from(default.as_millis()).unwrap_or(u64::MAX);
    std::time::Duration::from_millis(crate::wire_kernel::beat_ms(asked, default_ms))
}

/// The most variables one command's `env` names.
pub(crate) const ENV_VARS_MAX: usize = 128;
/// The most bytes of names and values together: keeps the run-as helper's blob (hex, so twice this)
/// far under the single-string `execve` limit of 128 KiB.
pub(crate) const ENV_BYTES_MAX: usize = 32 * 1024;
/// The longest variable name.
pub(crate) const ENV_NAME_MAX: usize = 256;

/// The rules for a command's `env`, all checked before any process exists. The reason names the rule,
/// never a value. A name starting `EXECD_` is execd's own (its scrubbed names, the job mark, the run-as
/// blob): a request must not set one, whatever it names.
pub(crate) fn parse_env(v: &Value) -> Result<Vec<(String, String)>, String> {
    let Value::Object(map) = v else {
        return Err("env must be an object of strings".into());
    };
    if map.len() > ENV_VARS_MAX {
        return Err(format!("env has more than {ENV_VARS_MAX} variables"));
    }
    let mut total = 0usize;
    let mut out = Vec::with_capacity(map.len());
    for (name, value) in map {
        let Value::String(value) = value else {
            return Err("env values must be strings".into());
        };
        let mut chars = name.bytes();
        let first_ok = chars
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_');
        if !first_ok || !chars.all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err("an env name must match [A-Za-z_][A-Za-z0-9_]*".into());
        }
        if name.len() > ENV_NAME_MAX {
            return Err(format!("an env name is longer than {ENV_NAME_MAX} bytes"));
        }
        if name.starts_with("EXECD_") {
            return Err("env names starting EXECD_ are reserved".into());
        }
        if value.contains('\0') {
            return Err("an env value must not contain NUL".into());
        }
        total += name.len() + value.len();
        if total > ENV_BYTES_MAX {
            return Err(format!("env is larger than {ENV_BYTES_MAX} bytes"));
        }
        out.push((name.clone(), value.clone()));
    }
    Ok(out)
}

impl Request {
    /// Whether the request starts a command: a one-shot, a stream, or a job `start`.
    pub fn runs_command(&self) -> bool {
        match self.job.as_ref().filter(|j| j.is_object()) {
            None => true,
            Some(j) => j.get("op").and_then(Value::as_str) == Some("start"),
        }
    }

    pub fn wants_stream(&self) -> bool {
        self.stream == Some(Value::Bool(true))
    }
}

/// One line of the request log. Never holds a token or an argument: the command's name only.
pub(crate) struct Line {
    pub started: Instant,
    pub kind: &'static str,
    pub command: String,
}

impl Line {
    pub fn new(kind: &'static str, command: &str) -> Self {
        Self {
            started: Instant::now(),
            kind,
            command: command.rsplit('/').next().unwrap_or(command).to_string(),
        }
    }

    pub fn done(self, status: u16, outcome: &str) {
        crate::log_info!(
            "request kind={} command={:?} status={status} outcome={outcome:?} ms={}",
            self.kind,
            self.command,
            u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
        );
    }
}

/// Constant-time equality: the work done does not depend on where the inputs first differ. The
/// lengths are folded in rather than returned early on.
pub(crate) fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(x ^ y);
    }
    diff == 0
}

/// Whether the request carries the bearer. Strict, and fail closed: exactly one `Authorization`
/// header (two are ambiguous, so neither order is believed), whose value is `Bearer`, one space and
/// the token. The scheme is matched case-sensitively, as the agent sends it; `bearer <token>`,
/// `Bearer  <token>` and a token with a prefix, suffix or trailing bytes of its own are all refused.
/// (HTTP/1.1 strips optional whitespace around a header value before this sees it, so a trailing
/// space on the wire is not part of the credential; over HTTP/2 nothing is stripped.) Nothing but
/// `Authorization` is consulted: `Proxy-Authorization` is for a proxy.
pub(crate) fn authorized(ctx: &Ctx, headers: &hyper::HeaderMap) -> bool {
    if let Some(authorizer) = &ctx.opts.authorizer {
        return authorizer(headers);
    }
    let Some(want) = &ctx.opts.bearer else {
        return true;
    };
    let mut all = headers.get_all(AUTHORIZATION).iter();
    let (Some(value), None) = (all.next(), all.next()) else {
        return false;
    };
    value
        .as_bytes()
        .strip_prefix(b"Bearer ")
        .is_some_and(|got| ct_eq(got, want.as_bytes()))
}

/// What a connection is told when execd has no descriptor left for it. A connection nobody
/// answers is the worse outcome: the client waits out its own timeout with nothing to read. HTTP/1.1
/// text, since the request is never read; a client speaking h2c sees a failed handshake at once.
const OVERLOADED: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\nconnection: close\r\nretry-after: 1\r\ncontent-type: application/json\r\ncontent-length: 36\r\n\r\n{\"error\":\"out of file descriptors\"}\n";

/// The most connections one round of shedding answers, and how long each may take to send its
/// request before it is answered without one.
const SHED_MAX: usize = 64;
const SHED_WAIT: Duration = Duration::from_millis(20);

/// The spare descriptor [`accept_loop`] holds from the start (`None` when shedding is off).
pub(crate) fn open_spare(ctx: &Ctx) -> Option<std::fs::File> {
    ctx.opts
        .shed_when_out_of_fds
        .then(|| std::fs::File::open("/dev/null").ok())
        .flatten()
}

/// Accept connections until `stop`.
///
/// Out of descriptors (`EMFILE`, `ENFILE`) the kernel keeps completed connections in its queue and
/// `accept` cannot take them, so their clients would wait with no answer. A spare descriptor, held
/// from the start, is released to accept each waiting connection, answer it `503` and close it
/// (the descriptor is then free for the next), until the queue is empty; the spare is taken again
/// and the loop pauses briefly, as for any accept error. Connections already open are untouched.
///
/// The caller opens the first spare ([`open_spare`]), not this task: a spawned task opens it on its
/// first poll, and a reader of execd's descriptors just after `serve` returned would see it come.
pub(crate) async fn accept_loop(
    listener: tokio::net::TcpListener,
    ctx: Arc<Ctx>,
    stop: CancellationToken,
    mut spare: Option<std::fs::File>,
) {
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            accepted = listener.accept() => match accepted {
                Ok((sock, _)) => {
                    tokio::spawn(connection(sock, ctx.clone(), stop.clone()));
                }
                Err(e) => {
                    let exhausted = matches!(
                        rustix::io::Errno::from_io_error(&e),
                        Some(rustix::io::Errno::MFILE | rustix::io::Errno::NFILE)
                    );
                    crate::log_warn!("accept failed error={e}");
                    if exhausted && spare.take().is_some() {
                        let mut shed = 0usize;
                        while shed < SHED_MAX
                            && let Poll::Ready(Ok((mut sock, _))) =
                                std::future::poll_fn(|cx| Poll::Ready(listener.poll_accept(cx)))
                                    .await
                        {
                            // The request is read (what has arrived) before the close: a socket
                            // closed with unread data resets, and the reset takes the answer
                            // with it.
                            let _ = tokio::time::timeout(SHED_WAIT, sock.readable()).await;
                            let _ = sock.try_read(&mut [0u8; 4096]);
                            let _ = sock.try_write(OVERLOADED);
                            let _ = sock.shutdown().await;
                            shed += 1;
                        }
                        spare = std::fs::File::open("/dev/null").ok();
                        crate::log_warn!("out of file descriptors: refused {shed} connections with 503");
                    }
                    // The pause is not a limit, only the time for one open connection to close.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }
}

/// How long a connection may sit without a complete request head (a stalled client, or an idle
/// keep-alive). The agent's pool drops an idle connection after 30 s (`pool_idle_timeout`, and
/// N40), so closing at twice that never beats the client to it.
const HEAD_TIMEOUT: Duration = Duration::from_secs(60);

/// hyper's write-buffer cap: with 16 KiB frames anything past one frame only holds memory for a
/// client that is not reading (see [`crate::frame::READ_BUF`]); 16 KiB is no slower than 400 KiB.
const HTTP_BUF: usize = 16 * 1024;

/// The connection a request came on, for a response that has to know whether its client is taking it.
#[derive(Clone)]
pub(crate) struct Transport {
    /// On HTTP/1.1, closes the connection: for a response whose client takes none of it, which the connection
    /// would otherwise hold until the kernel gave up on the peer. `None` on HTTP/2, where closing it would end
    /// every other stream on it.
    cut: Option<CancellationToken>,
    /// Bytes the socket has accepted from us.
    accepted: Arc<AtomicU64>,
    ends: Option<(SocketAddr, SocketAddr)>,
    /// The socket, while the connection lives.
    peer: Weak<Mutex<tokio::net::TcpStream>>,
}

impl Transport {
    /// Whether the client's end is closed: its FIN or reset has arrived. Asked of the socket, without reading
    /// it: on HTTP/1.1 hyper reads nothing while a request's body is not asked for, so a handler that waits
    /// before it reads is not otherwise told. A FIN still behind data the client could not send yet is not
    /// seen.
    pub(crate) fn left(&self) -> bool {
        let Some(sock) = self.peer.upgrade() else {
            return true;
        };
        let sock = sock.lock().unwrap_or_else(PoisonError::into_inner);
        // What the runtime has heard of the socket, without waiting for more. Outside the task's budget, so
        // a spent one does not read as "nothing heard".
        let ready = std::pin::pin!(tokio::task::unconstrained(sock.ready(Interest::READABLE)));
        matches!(
            ready.poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(r)) if r.is_read_closed()
        )
    }

    /// Whether [`cut`](Self::cut) closes anything: HTTP/1.1 only.
    pub(crate) fn cuts(&self) -> bool {
        self.cut.is_some()
    }

    pub(crate) fn cut(&self) {
        if let Some(cut) = &self.cut {
            cut.cancel();
        }
    }

    /// Bytes the peer has taken: what the socket accepted less what it still holds unacknowledged. Accepted
    /// bytes alone would not do: a full socket accepts more only once a third of its buffer has drained, which
    /// for a slow client is many minutes. Of the whole connection, so on HTTP/2 one stream's progress is every
    /// stream's. Where the kernel's queue cannot be read, it is the accepted count. Reads `/proc`: it blocks.
    pub(crate) fn delivered(&self) -> u64 {
        let accepted = self.accepted.load(Ordering::Acquire);
        let queued = self
            .ends
            .and_then(|(local, peer)| {
                let ends = Ends::new(local, peer);
                let table = std::fs::read_to_string(ends.table).ok()?;
                let found = rows(&table).find(|(l, p, _)| (*l, *p) == (&ends.local, &ends.peer));
                found.map(|(_, _, row)| row.queued)
            })
            .unwrap_or(0);
        accepted.saturating_sub(queued)
    }
}

/// A socket's two ends as `/proc/net/tcp{,6}` prints them, and which of the two tables lists it.
struct Ends {
    table: &'static str,
    local: String,
    peer: String,
}

impl Ends {
    fn new(local: SocketAddr, peer: SocketAddr) -> Self {
        // The kernel prints an address as its 32-bit words in this machine's byte order.
        let hex = |a: SocketAddr| {
            let words = |b: &[u8]| {
                b.chunks_exact(4)
                    .map(|w| format!("{:08X}", u32::from_ne_bytes([w[0], w[1], w[2], w[3]])))
                    .collect::<String>()
            };
            let ip = match a.ip() {
                std::net::IpAddr::V4(v4) => words(&v4.octets()),
                std::net::IpAddr::V6(v6) => words(&v6.octets()),
            };
            format!("{ip}:{:04X}", a.port())
        };
        Self {
            table: if local.is_ipv4() {
                "/proc/self/net/tcp"
            } else {
                "/proc/self/net/tcp6"
            },
            local: hex(local),
            peer: hex(peer),
        }
    }
}

/// What the kernel says it still owes one socket.
#[derive(Clone, Copy)]
struct Row {
    /// Bytes written and not yet acknowledged, sent or not (`tx_queue`).
    queued: u64,
    /// The kernel has sent again and heard nothing: a retransmission (`retrnsmt`, which any new
    /// acknowledgement clears) or a probe of a closed window (`timeout`, the probes out, which any answer
    /// clears).
    unanswered: bool,
}

/// Each socket of a table: its local end, its peer, and its [`Row`].
fn rows(table: &str) -> impl Iterator<Item = (&str, &str, Row)> {
    table.lines().skip(1).filter_map(|line| {
        let f: Vec<&str> = line.split_ascii_whitespace().take(9).collect();
        let [_, local, peer, _, queues, _, retransmits, _, probes] = f[..] else {
            return None;
        };
        let (tx, _) = queues.split_once(':')?;
        let row = Row {
            queued: u64::from_str_radix(tx, 16).ok()?,
            unanswered: u64::from_str_radix(retransmits, 16).ok()? > 0 || probes != "0",
        };
        Some((local, peer, row))
    })
}

/// The tables as last read, shared by every connection watching its peer, so that the reads of `/proc`
/// follow the clock and not the number of connections.
#[derive(Default)]
pub(crate) struct Sockets(tokio::sync::Mutex<HashMap<&'static str, Snapshot>>);

struct Snapshot {
    at: Instant,
    rows: HashMap<(String, String), Row>,
}

impl Sockets {
    /// The socket's row, from a read no older than `fresh`. `None`: not listed, or the table cannot be read.
    async fn row(&self, ends: &Ends, fresh: Duration) -> Option<Row> {
        let mut tables = self.0.lock().await;
        if tables
            .get(ends.table)
            .is_none_or(|s| s.at.elapsed() >= fresh)
        {
            let table = ends.table;
            let at = Instant::now();
            let rows = tokio::task::spawn_blocking(move || {
                std::fs::read_to_string(table).map(|t| {
                    rows(&t)
                        .map(|(l, p, row)| ((l.to_owned(), p.to_owned()), row))
                        .collect()
                })
            })
            .await;
            match rows {
                Ok(Ok(rows)) => {
                    tables.insert(table, Snapshot { at, rows });
                }
                Ok(Err(e)) => {
                    crate::log_warn!("connection kind=peer_unwatched table={table} error={e}");
                    tables.remove(table);
                }
                Err(e) => crate::log_error!("connection kind=peer_unwatched task failed: {e}"),
            }
        }
        let key = (ends.local.clone(), ends.peer.clone());
        tables.get(ends.table)?.rows.get(&key).copied()
    }
}

/// How long a peer may take none of what it is owed before it is dropped, alive or not. A download has its own,
/// shorter bound (`rest::files::BODY_IDLE`).
const NOTHING_TAKEN: Duration = Duration::from_secs(60 * 60);

/// [`NOTHING_TAKEN`], or what a test says (`peer.idle`, in ms).
fn nothing_taken() -> Duration {
    fault::knob(At::PeerIdle, Who::Execd)
        .and_then(|v| v.parse().ok())
        .map_or(NOTHING_TAKEN, Duration::from_millis)
}

/// Why [`peer_lost`] gave a connection up.
enum Lost {
    /// It answers nothing.
    Gone,
    /// It is there, and has taken nothing for all of this.
    Idle(Duration),
}

/// Completes once the peer is lost. Gone: for two heartbeats the kernel has been sending to it again with nothing
/// answered. A peer that reads slowly, or not at all, answers the probes of its window and is never gone,
/// which is why this is not `TCP_USER_TIMEOUT`: Linux counts that while the window is closed, answered or
/// not. Nothing is looked at until a write, and not again once all of it is acknowledged.
///
/// A peer that vanishes with its window already closed is noticed at the next probe, which the kernel backs
/// off to two minutes apart.
///
/// Idle: bytes are owed and the peer has acknowledged none for [`NOTHING_TAKEN`]. Of the whole connection, so
/// on HTTP/2 one stream's progress is every stream's.
async fn peer_lost(
    sockets: &Sockets,
    ends: Option<(SocketAddr, SocketAddr)>,
    wrote: &Notify,
    accepted: &AtomicU64,
    heartbeat: Duration,
) -> Lost {
    let Some((local, peer)) = ends else {
        return std::future::pending().await;
    };
    let ends = Ends::new(local, peer);
    let every = (heartbeat / 2).max(Duration::from_millis(1));
    loop {
        wrote.notified().await;
        let bound = nothing_taken();
        let (mut queued, mut since) = (0, None);
        // The most the peer is known to have taken, and when that last grew. Known: what the socket had
        // accepted a look ago, less what it holds now, so a table read before the latest write cannot
        // count that write as taken.
        let (mut taken, mut took) = (0, Instant::now());
        let mut sent = accepted.load(Ordering::Acquire);
        loop {
            tokio::time::sleep(every).await;
            let Some(row) = sockets.row(&ends, every / 2).await else {
                continue;
            };
            if row.queued == 0 {
                break;
            }
            let known = sent.saturating_sub(row.queued);
            sent = accepted.load(Ordering::Acquire);
            if known > taken {
                (taken, took) = (known, Instant::now());
            } else if took.elapsed() >= bound {
                return Lost::Idle(bound);
            }
            // A queue that shrank was acknowledged, whatever the counters say at this instant.
            if !row.unanswered || row.queued < queued {
                since = None;
            } else if since.get_or_insert_with(Instant::now).elapsed() >= heartbeat * 2 {
                return Lost::Gone;
            }
            queued = row.queued;
        }
    }
}

/// The most time, and the most bytes, a closing connection spends reading what its client is still sending
/// ([`Counted::poll_shutdown`]).
const LINGER_TIME: Duration = Duration::from_secs(1);
const LINGER_BYTES: usize = 64 * 1024 * 1024;

/// What a connection's task and its socket tell each other.
#[derive(Default)]
struct Flags {
    /// Its peer is lost: close with a reset, so the kernel holds nothing for it.
    gone: AtomicBool,
    /// The last HTTP/1.1 request had a body, so bytes of it may still be on their way when the connection closes.
    body: AtomicBool,
}

/// A read-and-drop in progress: what is left of the two bounds.
struct Linger {
    until: Pin<Box<tokio::time::Sleep>>,
    bytes: usize,
}

/// A socket that counts what it accepts ([`Transport`]) and says that it was written ([`peer_lost`]).
struct Counted {
    /// Locked by the connection's task alone, but for [`Transport::left`].
    sock: Arc<Mutex<tokio::net::TcpStream>>,
    accepted: Arc<AtomicU64>,
    wrote: Arc<Notify>,
    flags: Arc<Flags>,
    /// `None` until a shutdown that lingers.
    linger: Option<Linger>,
}

impl Drop for Counted {
    fn drop(&mut self) {
        if self.flags.gone.load(Ordering::Acquire) {
            let reset = nix::libc::linger {
                l_onoff: 1,
                l_linger: 0,
            };
            let _ = nix::sys::socket::setsockopt(
                &*self.sock(),
                nix::sys::socket::sockopt::Linger,
                &reset,
            );
        }
    }
}

impl Counted {
    fn sock(&self) -> MutexGuard<'_, tokio::net::TcpStream> {
        self.sock.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn count(&self, r: Poll<std::io::Result<usize>>) -> Poll<std::io::Result<usize>> {
        if let Poll::Ready(Ok(n)) = &r {
            self.accepted.fetch_add(*n as u64, Ordering::Release);
            self.wrote.notify_one();
        }
        r
    }
}

impl AsyncRead for Counted {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut *self.sock()).poll_read(cx, buf)
    }
}

impl AsyncWrite for Counted {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let r = Pin::new(&mut *self.sock()).poll_write(cx, buf);
        self.count(r)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let r = Pin::new(&mut *self.sock()).poll_write_vectored(cx, bufs);
        self.count(r)
    }

    fn is_write_vectored(&self) -> bool {
        self.sock().is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut *self.sock()).poll_flush(cx)
    }

    /// Closing a socket with unread bytes in it sends a reset, and the client then loses the answer it was
    /// sent: an early refusal of an upload. So after a request with a body, end our side first, then read and
    /// drop until the peer ends its own, within [`LINGER_TIME`] and [`LINGER_BYTES`].
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let me = self.get_mut();
        if me.linger.is_none() {
            ready!(Pin::new(&mut *me.sock()).poll_shutdown(cx))?;
            if !me.flags.body.load(Ordering::Acquire) {
                return Poll::Ready(Ok(()));
            }
        }
        let linger = me.linger.get_or_insert_with(|| Linger {
            until: Box::pin(tokio::time::sleep(LINGER_TIME)),
            bytes: LINGER_BYTES,
        });
        let mut scratch = [0; 8 * 1024];
        while linger.until.as_mut().poll(cx).is_pending() {
            let mut buf = ReadBuf::new(&mut scratch);
            let mut sock = me.sock.lock().unwrap_or_else(PoisonError::into_inner);
            match ready!(Pin::new(&mut *sock).poll_read(cx, &mut buf)) {
                Ok(()) if !buf.filled().is_empty() && buf.filled().len() < linger.bytes => {
                    linger.bytes -= buf.filled().len();
                }
                // Its end, an error, or the bytes' bound.
                _ => break,
            }
        }
        Poll::Ready(Ok(()))
    }
}

async fn connection(sock: tokio::net::TcpStream, ctx: Arc<Ctx>, stop: CancellationToken) {
    let _ = sock.set_nodelay(true);
    let idle_timeout = ctx.opts.idle_timeout;
    let activity = Arc::new(ConnActivity::new());
    let tracked = activity.clone();
    let ctx_for_svc = ctx.clone();
    let cut = CancellationToken::new();
    let cut_by_a_request = cut.clone();
    let accepted = Arc::new(AtomicU64::new(0));
    let counted = accepted.clone();
    let accepted_so_far = accepted.clone();
    let (wrote, flags) = (Arc::new(Notify::new()), Arc::new(Flags::default()));
    let requests = flags.clone();
    let ends = sock.local_addr().ok().zip(sock.peer_addr().ok());
    let sock = Arc::new(Mutex::new(sock));
    let peer = Arc::downgrade(&sock);
    let svc = hyper::service::service_fn(move |mut req: HttpRequest<Incoming>| {
        let ctx = ctx_for_svc.clone();
        let tracked = tracked.clone();
        let http1 = req.version() < hyper::Version::HTTP_2;
        requests
            .body
            .store(http1 && !req.body().is_end_stream(), Ordering::Release);
        req.extensions_mut().insert(Transport {
            cut: http1.then(|| cut_by_a_request.clone()),
            accepted: counted.clone(),
            ends,
            peer: peer.clone(),
        });
        async move {
            let Some(origin) = ctx.cors.allow(req.headers()) else {
                return Ok::<_, Infallible>(answer(ctx, tracked, req).await);
            };
            // A preflight asks only whether the call may be made: it is not work, carries no credential and
            // reaches nothing.
            if let Some(resp) = ctx.cors.preflight(&req, &origin) {
                return Ok(resp.map(|b| Tracked::own(b, None)));
            }
            let mut resp = answer(ctx.clone(), tracked, req).await;
            ctx.cors.mark(resp.headers_mut(), origin);
            Ok(resp)
        }
    });
    let mut builder = auto::Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .max_buf_size(HTTP_BUF)
        .header_read_timeout(HEAD_TIMEOUT);
    let conn = builder.serve_connection(
        TokioIo::new(Counted {
            sock,
            accepted,
            wrote: wrote.clone(),
            flags: flags.clone(),
            linger: None,
        }),
        svc,
    );
    tokio::pin!(conn);
    // With no idle timeout this future never completes and never arms a timer.
    let idle = async {
        match idle_timeout {
            Some(t) => activity.idle_for(t).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(idle);
    // A client that is gone without a FIN, or has taken nothing for an hour, is a disconnect (streaming "Disconnect kills"): the heartbeat
    // keeps data in flight on an idle stream, so there is always something for it not to acknowledge.
    let lost = peer_lost(
        &ctx.sockets,
        ends,
        &wrote,
        &accepted_so_far,
        ctx.opts.heartbeat,
    );
    tokio::pin!(lost);
    let mut closing = false;
    loop {
        tokio::select! {
            r = conn.as_mut() => {
                if let Err(e) = r {
                    crate::log_debug!("connection ended error={e}");
                }
                return;
            }
            // Dropping the connection drops its in-flight handlers, whose guards kill their groups.
            () = stop.cancelled() => return,
            () = cut.cancelled() => return,
            why = &mut lost => {
                match why {
                    Lost::Gone => crate::log_info!("connection kind=peer_gone"),
                    Lost::Idle(bound) => {
                        crate::log_warn!("connection kind=peer_idle seconds={}", bound.as_secs());
                    }
                }
                flags.gone.store(true, Ordering::Release);
                return;
            }
            // Idle: HTTP/1.1 closes once nothing is in flight, h2 sends GOAWAY and closes when its
            // last stream ends. The connection then completes on its own.
            () = &mut idle, if !closing => {
                closing = true;
                // Nothing is in flight: a pooled client is not waited for.
                flags.body.store(false, Ordering::Release);
                conn.as_mut().graceful_shutdown();
            }
        }
    }
}

/// Everything a request gets but its CORS headers, a preflight from a listed origin excepted.
async fn answer(
    ctx: Arc<Ctx>,
    tracked: Arc<ConnActivity>,
    mut req: HttpRequest<Incoming>,
) -> Response<Tracked> {
    // The embedder's route hook sees a request after the authorizer and before anything
    // reads it. A claimed request is not execd's work and is never counted, so a stream
    // it holds open keeps neither the server nor its connection awake. A declined one is
    // counted and handled as ever, with the authorizer's verdict already in hand.
    let mut checked = false;
    if let Some(hook) = ctx.opts.route_hook.as_ref().filter(|_| {
        !is_health(&req)
            && ctx
                .opts
                .route_hook_filter
                .is_none_or(|select| select(req.uri().path()))
    }) {
        if !authorized(&ctx, req.headers()) {
            crate::log_info!("request kind=auth status=401");
            let guard = InFlight::enter(&tracked, &ctx)
                .ok()
                .map(|g| Arc::new(Hold(Mutex::new(Some(g)))));
            let resp = if crate::rest::is_rest(req.uri().path(), req.method()) {
                crate::rest::ApiError::unauthorized().into_resp()
            } else {
                error_response(401, "unauthorized")
            };
            return resp.map(|b| Tracked::own(b, guard));
        }
        match hook(req) {
            Route::Claimed(claimed) => {
                return claimed.await.map(Tracked::claimed);
            }
            Route::Declined(r) => req = r,
        }
        checked = true;
    }
    // The health paths are not work: they neither count nor keep a connection awake.
    let mut weak = None;
    let guard = if is_health(&req) {
        None
    } else {
        match InFlight::enter(&tracked, &ctx) {
            Ok(guard) => {
                let hold = Arc::new(Hold(Mutex::new(Some(guard))));
                weak = Some(Arc::downgrade(&hold));
                Some(hold)
            }
            Err(Admit::Retiring) => {
                // Intake is shut: only the host's `commit` and `reopen` are served, uncounted (they are
                // not work, and the gate is what they act on); everything else is `503`.
                let resp = route(ctx, req, checked, true, None).await;
                return resp.map(|b| Tracked::own(b, None));
            }
            Err(_) => {
                let resp = if crate::rest::is_rest(req.uri().path(), req.method()) {
                    overloaded_rest(&ctx)
                } else {
                    overloaded(&ctx)
                };
                return resp.map(|b| Tracked::own(b, None));
            }
        }
    };
    let resp = route(ctx, req, checked, false, weak).await;
    // The guard rides the body: a stream is in flight until its last frame is written.
    resp.map(|b| Tracked::own(b, guard))
}

/// The one unauthenticated answer's paths, read with GET or HEAD: `/livez` and its common name.
fn is_health<B>(req: &HttpRequest<B>) -> bool {
    matches!(req.uri().path(), "/livez" | "/healthz")
        && matches!(*req.method(), Method::GET | Method::HEAD)
}

/// What a connection has in flight, and when it last was not idle: the idle timeout's whole state.
struct ConnActivity {
    in_flight: AtomicUsize,
    /// Set when the count returns to zero; the wait re-checks instead of cancelling a timer.
    last: Mutex<Instant>,
    zero: Notify,
}

impl ConnActivity {
    fn new() -> Self {
        Self {
            in_flight: AtomicUsize::new(0),
            last: Mutex::new(Instant::now()),
            zero: Notify::new(),
        }
    }

    /// Completes once no request has been in flight for `limit`. Sleeps to the deadline the last
    /// activity implies, and again if there was more activity meanwhile: at most one timer at a time,
    /// and none while a request is in flight.
    async fn idle_for(&self, limit: Duration) {
        loop {
            if self.in_flight.load(Ordering::Acquire) > 0 {
                self.zero.notified().await;
                continue;
            }
            let deadline = *self.last.lock().unwrap_or_else(PoisonError::into_inner) + limit;
            if Instant::now() >= deadline {
                return;
            }
            tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
        }
    }
}

/// A request in flight; ends when dropped (the answer fully written, or the connection gone).
struct InFlight(Arc<ConnActivity>, Arc<Ctx>);

impl InFlight {
    /// Counted on the connection (for its idle timeout) and on the server ([`crate::Handle::activity`]),
    /// by the one guard, so the two cannot disagree. Refused, holding nothing, when the server is
    /// retiring (RT1: [`crate::admit`]) or [`crate::Options::max_in_flight`] are in already.
    fn enter(a: &Arc<ConnActivity>, ctx: &Arc<Ctx>) -> Result<Self, Admit> {
        match ctx.in_flight.enter(ctx.now_ms(), ctx.opts.max_in_flight) {
            Admit::In => {}
            refused => return Err(refused),
        }
        a.in_flight.fetch_add(1, Ordering::AcqRel);
        ctx.activity_changed();
        Ok(Self(a.clone(), ctx.clone()))
    }
}

/// The answer to a request the cap refused: `503` with `retry-after: 1`.
fn overloaded(ctx: &Ctx) -> Resp {
    let max = ctx.opts.max_in_flight.unwrap_or(0);
    crate::log_warn!("request kind=overload status=503 limit={max}");
    let mut resp = error_response(
        503,
        &format!("too many requests in flight (limit {max}); retry shortly"),
    );
    resp.headers_mut()
        .insert("retry-after", hyper::header::HeaderValue::from_static("1"));
    resp
}

/// [`overloaded`] for a `/v1` route: the same refusal in the REST error shape.
fn overloaded_rest(ctx: &Ctx) -> Resp {
    let max = ctx.opts.max_in_flight.unwrap_or(0);
    crate::log_warn!("request kind=overload status=503 limit={max}");
    crate::rest::ApiError::overloaded(format!(
        "too many requests in flight (limit {max}); retry shortly"
    ))
    .into_resp()
}

impl Drop for InFlight {
    fn drop(&mut self) {
        *self.0.last.lock().unwrap_or_else(PoisonError::into_inner) = Instant::now();
        if self.0.in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
            // A permit is kept if nobody waits yet, so the wake-up cannot be lost.
            self.0.zero.notify_one();
        }
        self.1.in_flight.leave();
        self.1.activity_changed();
    }
}

/// A request's count in flight, which its response body holds until the body is dropped, and which the one
/// op that is not work (a `logs` follower, ADR 0005 L5) gives back early with [`Hold::release`].
pub(crate) struct Hold(Mutex<Option<InFlight>>);

impl Hold {
    /// Stop counting this request now (the connection's idle clock and [`crate::Handle::activity`] see it
    /// end). Idempotent.
    pub(crate) fn release(&self) {
        let taken = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        drop(taken);
    }
}

/// A response body that keeps its request counted as in flight, or the embedder's own, which is not
/// counted at all.
struct Tracked {
    body: Inner,
    _guard: Option<Arc<Hold>>,
}

enum Inner {
    Own(Body),
    Claimed(RouteBody),
}

impl Tracked {
    fn own(body: Body, guard: Option<Arc<Hold>>) -> Self {
        Self {
            body: Inner::Own(body),
            _guard: guard,
        }
    }

    fn claimed(resp_body: RouteBody) -> Self {
        Self {
            body: Inner::Claimed(resp_body),
            _guard: None,
        }
    }
}

impl HttpBody for Tracked {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, std::io::Error>>> {
        match &mut self.body {
            Inner::Own(b) => Pin::new(b)
                .poll_frame(cx)
                .map(|o| o.map(|r| r.map_err(|e| match e {}))),
            Inner::Claimed(b) => Pin::new(b).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match &self.body {
            Inner::Own(b) => b.is_end_stream(),
            Inner::Claimed(b) => b.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.body {
            Inner::Own(b) => b.size_hint(),
            Inner::Claimed(b) => b.size_hint(),
        }
    }
}

/// `retiring`: admission refused the request because intake is shut; only a `commit` or `reopen`
/// job op is served, anything else is `503 the server is retiring`.
#[cfg(debug_assertions)]
async fn route(
    ctx: Arc<Ctx>,
    req: HttpRequest<Incoming>,
    checked: bool,
    retiring: bool,
    hold: Option<Weak<Hold>>,
) -> Resp {
    let call = req
        .headers()
        .get("x-execd-sim-call")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    crate::fault::context::of_call(call, routed(ctx, req, checked, retiring, hold)).await
}
#[cfg(not(debug_assertions))]
use routed as route;

async fn routed(
    ctx: Arc<Ctx>,
    req: HttpRequest<Incoming>,
    checked: bool,
    retiring: bool,
    hold: Option<Weak<Hold>>,
) -> Resp {
    let (parts, body) = req.into_parts();
    // The one unauthenticated answer, and only to a read: it says the process is up and nothing
    // else. `/healthz` is the same answer under the common name. A POST to either path is an exec request like any other, and is authenticated.
    if matches!(parts.uri.path(), "/livez" | "/healthz")
        && matches!(parts.method, Method::GET | Method::HEAD)
    {
        return json_response(200, &json!({ "ok": true }));
    }
    // The REST surface: one prefix check on the RPC's path. Everything else is the RPC, unchanged.
    if crate::rest::is_rest(parts.uri.path(), &parts.method) {
        return crate::rest::route(ctx, parts, body, checked, retiring, hold).await;
    }
    if parts.method != Method::POST {
        return error_response(405, "POST an exec request");
    }
    if !checked && !authorized(&ctx, &parts.headers) {
        crate::log_info!("request kind=auth status=401");
        return error_response(401, "unauthorized");
    }
    let max = ctx.opts.max_request_bytes;
    let declared = parts
        .headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<usize>().ok());
    if declared.is_some_and(|n| n > max) {
        crate::log_info!("request kind=body status=413");
        return error_response(413, "request too large");
    }
    // Read at most `max` bytes, declared or not (chunked bodies declare nothing), straight into one
    // buffer sized by the declared length: collecting the frames and joining them held the body
    // twice at once.
    let mut limited = Limited::new(body, max);
    let mut bytes: Vec<u8> = Vec::with_capacity(declared.unwrap_or(0).min(max));
    while let Some(frame) = limited.frame().await {
        match frame {
            Ok(f) => {
                if let Ok(data) = f.into_data() {
                    bytes.extend_from_slice(&data);
                }
            }
            Err(e)
                if e.downcast_ref::<http_body_util::LengthLimitError>()
                    .is_some() =>
            {
                crate::log_info!("request kind=body status=413");
                return error_response(413, "request too large");
            }
            Err(_) => return error_response(400, "request body not readable"),
        }
    }
    let mut req: Request = match serde_json::from_slice(&bytes) {
        Ok(r) => r,
        Err(e) => {
            crate::log_info!("request kind=body status=400");
            return error_response(400, &format!("bad request: {e}"));
        }
    };
    if retiring
        && !req
            .job
            .as_ref()
            .and_then(|j| j.get("op"))
            .and_then(Value::as_str)
            .is_some_and(|op| matches!(op, "commit" | "reopen"))
    {
        crate::log_warn!("request kind=retiring status=503");
        let mut resp = error_response(503, "the server is retiring");
        resp.headers_mut()
            .insert("retry-after", hyper::header::HeaderValue::from_static("1"));
        return resp;
    }
    req.beat = beat_of(&parts.headers, ctx.opts.heartbeat);
    req.hold = hold;
    // The embedder's grant is asked for the one op it governs, once, from this request's own headers.
    if req
        .job
        .as_ref()
        .and_then(|j| j.get("op"))
        .and_then(Value::as_str)
        == Some("logs")
    {
        req.log_granted = ctx
            .opts
            .log_grant
            .as_ref()
            .is_some_and(|grant| grant(&parts.headers));
    }
    if let Some(env) = req.env.take().filter(|_| req.runs_command()) {
        match parse_env(&env) {
            Ok(pairs) => req.env_pairs = pairs,
            Err(why) => {
                crate::log_info!("request kind=body status=400");
                return error_response(400, &why);
            }
        }
    }
    if let Some(observer) = &ctx.opts.observer {
        let headers: Vec<(String, String)> = parts
            .headers
            .iter()
            .map(|(n, v)| (n.as_str().to_string(), v.to_str().unwrap_or("").to_string()))
            .collect();
        let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        observer.request(&headers, &value);
    }
    drop(bytes);

    if req.job.as_ref().is_some_and(Value::is_object) {
        return crate::jobs::serve(&ctx, req).await;
    }
    if req.wants_stream() {
        crate::exec::stream(&ctx, req)
    } else {
        crate::exec::envelope(&ctx, req).await
    }
}

/// The parsing a request body goes through once the bearer is accepted, for the fuzz targets and
/// the parser test: the envelope, a `job` object's operation and `notify`, and `stdin`.
/// Whether the body was accepted (the server answers `400` for one that is not). Never panics.
pub(crate) fn fuzz_request(bytes: &[u8]) -> bool {
    use base64::Engine as _;
    let Ok(req) = serde_json::from_slice::<Request>(bytes) else {
        return false;
    };
    if let Some(job) = req.job.as_ref().filter(|j| j.is_object())
        && !crate::jobs::fuzz_job(job)
    {
        return false;
    }
    if let Some(env) = req.env.as_ref().filter(|_| req.runs_command())
        && parse_env(env).is_err()
    {
        return false;
    }
    if let Some(b) = &req.stdin {
        match base64::engine::general_purpose::STANDARD.decode(b) {
            Ok(data) => crate::frame::fuzz(&data),
            Err(_) => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::ct_eq;

    #[test]
    fn equal_only_when_every_byte_and_the_length_match() {
        assert!(ct_eq(b"token", b"token"));
        assert!(ct_eq(b"", b""));
        assert!(!ct_eq(b"token", b"tokeN"));
        assert!(!ct_eq(b"token", b"toke"));
        assert!(!ct_eq(b"toke", b"token"));
        assert!(!ct_eq(b"token\0", b"token"));
        assert!(!ct_eq(b"", b"x"));
    }
}
