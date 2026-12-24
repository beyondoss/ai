//! `GET|PUT|DELETE /v1/files`, `GET /v1/files/{stat,list,search}` (DESIGN.md "Files"). The archive routes are
//! `archive.rs`'s.
//!
//! This file translates HTTP to a [`Req`] and the answer back; the operations are `fsops.rs`'s and the commit
//! decision is `file_kernel`'s. An operation is started by [`launch`] and runs as an owned job, so the path's
//! lock (a write or a delete takes it) is held until the job has finished, including its clean-up after a
//! client that hung up mid-body.
//!
//! Where an operation runs: with `EXECD_RUN_AS` in the run-as helper, a child process that has switched to
//! the target identity before it touches a path; otherwise on a blocking thread. See `fsops.rs`.

use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::Stdio;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::BodyExt as _;
use hyper::Response;
use hyper::header::{HeaderName, HeaderValue};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::sync::{mpsc, oneshot};

use super::framed::{Framed, Trailing};
use super::fsops::{self, Download, FsErr, Head, Out, Req, Upload};
use super::pathlock::{self, PathGuard};
use super::{ApiError, Call, Op, Query};
use crate::Ctx;
use crate::fault::{self, At, Who};
use crate::file_kernel::{Conditions, parse_tags};
use crate::http::{Body, Resp, Transport};
use crate::proc;

/// `limit`'s ceiling (`fs.rs` `HARD_CAP`) and the context window's (`fs.rs` `MAX_CONTEXT`).
const MAX_LIMIT: usize = 10_000;
const MAX_CONTEXT: usize = 100;
/// How long a body may make no progress before its transfer is cut off: a write's (`408`), progress being any
/// bytes of it arriving, and a read's, whose connection is closed short of its `Content-Length`, progress being
/// the peer taking any bytes of the connection ([`Sink`]). A slow transfer that is moving is never cut.
const BODY_IDLE: Duration = Duration::from_secs(60);
/// What an in-process write gathers of its body before it takes a blocking thread to write it: a body no larger
/// is written and committed in one visit.
const WRITE_BATCH: usize = 256 * 1024;

/// [`BODY_IDLE`], or what a test says (`body.idle`, in ms).
pub(super) fn body_idle() -> Duration {
    fault::knob(At::BodyIdle, Who::Execd)
        .and_then(|v| v.parse().ok())
        .map_or(BODY_IDLE, Duration::from_millis)
}

/// The answer to a write or an archive upload whose body made no progress for [`body_idle`].
pub(super) fn upload_stalled(idle: Duration) -> ApiError {
    crate::log_warn!(
        "files kind=upload_idle status=408 seconds={}",
        idle.as_secs()
    );
    ApiError::new(
        408,
        "request_timeout",
        format!("no part of the body arrived for {} seconds", idle.as_secs()),
    )
}

pub(crate) async fn serve(call: Call, op: Op) -> Resp {
    match handle(call, op).await {
        Ok(r) => r,
        Err(e) => e.into_resp(),
    }
}

fn api(e: FsErr) -> (ApiError, Option<u64>) {
    match e {
        FsErr::NotFound => (
            ApiError::new(404, "not_found", "no such file or directory"),
            None,
        ),
        FsErr::IsDirectory => (
            ApiError::new(400, "is_directory", "the path is a directory"),
            None,
        ),
        FsErr::NotADirectory => (
            ApiError::new(
                400,
                "not_a_directory",
                "a component of the path is not a directory",
            ),
            None,
        ),
        FsErr::PermissionDenied => (
            ApiError::new(
                403,
                "permission_denied",
                "permission denied for the identity commands run as",
            ),
            None,
        ),
        FsErr::ReadOnly => (
            ApiError::new(403, "permission_denied", "read-only file system"),
            None,
        ),
        FsErr::DirectoryNotEmpty => (
            ApiError::new(
                409,
                "directory_not_empty",
                "the directory is not empty; pass recursive=true",
            ),
            None,
        ),
        FsErr::PreconditionFailed => (
            ApiError::new(
                412,
                "precondition_failed",
                "If-Match or If-None-Match does not hold for the file",
            ),
            None,
        ),
        FsErr::RangeNotSatisfiable { size } => (
            ApiError::new(
                416,
                "range_not_satisfiable",
                format!("the file is {size} bytes"),
            ),
            Some(size),
        ),
        FsErr::InvalidQuery(m) => (ApiError::new(400, "invalid_query", m), None),
        FsErr::InvalidRequest(m) => (ApiError::invalid_request(m), None),
        FsErr::DiskFull => (
            ApiError::new(507, "disk_full", "no space left on the device"),
            None,
        ),
        FsErr::CannotKeep(m) => (ApiError::new(403, "permission_denied", m), None),
        FsErr::Io(m) => (ApiError::new(500, "io_error", m), None),
    }
}

fn fs_error_resp(e: FsErr) -> Resp {
    let (err, unsatisfied) = api(e);
    let mut resp = err.into_resp();
    if let Some(size) = unsatisfied
        && let Ok(v) = HeaderValue::from_str(&format!("bytes */{size}"))
    {
        resp.headers_mut().insert("content-range", v);
    }
    resp
}

fn header<'a>(call: &'a Call, name: &str) -> Option<&'a str> {
    call.parts.headers.get(name).and_then(|v| v.to_str().ok())
}

fn flag(q: &Query, key: &str, default: bool) -> Result<bool, ApiError> {
    match q.get(key) {
        None => Ok(default),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        Some(_) => Err(ApiError::invalid_request(format!(
            "`{key}` must be true or false"
        ))),
    }
}

fn count(q: &Query, key: &str, max: usize) -> Result<Option<usize>, ApiError> {
    let Some(v) = q.get(key) else {
        return Ok(None);
    };
    let n: usize = v.parse().map_err(|_| {
        ApiError::invalid_request(format!("`{key}` must be a non-negative integer"))
    })?;
    if max > 0 && n > max {
        return Err(ApiError::invalid_request(format!(
            "`{key}` must be at most {max}"
        )));
    }
    Ok(Some(n))
}

/// `limit`: 1 to 10000, never clamped.
fn limit(q: &Query, default: usize) -> Result<usize, ApiError> {
    match count(q, "limit", 0)? {
        None => Ok(default),
        Some(n) if (1..=MAX_LIMIT).contains(&n) => Ok(n),
        Some(_) => Err(ApiError::invalid_request(format!(
            "`limit` must be between 1 and {MAX_LIMIT}"
        ))),
    }
}

async fn handle(mut call: Call, op: Op) -> Result<Resp, ApiError> {
    let allowed: &[&str] = match op {
        Op::FileRead | Op::FileStat => &["path", "etag"],
        Op::FileWrite => &["path", "framed"],
        Op::FileDelete => &["path", "recursive"],
        Op::FileList => &["path", "glob", "depth", "limit", "ignore"],
        _ => &[
            "path",
            "q",
            "literal",
            "ignore_case",
            "glob",
            "before",
            "after",
            "limit",
            "ignore",
        ],
    };
    let q = Query::parse(call.parts.uri.query(), allowed)?;
    let shown = match q.get("path") {
        None | Some("") => {
            return Err(ApiError::new(
                400,
                "missing_path",
                "the `path` query parameter is required",
            ));
        }
        Some(p) if p.contains('\0') => {
            return Err(ApiError::invalid_request("`path` contains a NUL byte"));
        }
        Some(p) => p.to_owned(),
    };
    let path = {
        let p = PathBuf::from(&shown);
        if p.is_absolute() {
            p
        } else {
            call.ctx.opts.root.join(p)
        }
    };
    let glob = q.get("glob").map(str::to_owned);
    // `etag=false` hashes nothing, so a condition on the ETag cannot be honoured: refused, never ignored.
    let etag = flag(&q, "etag", true)?;
    if !etag
        && ["if-match", "if-none-match", "if-range"]
            .iter()
            .any(|h| call.parts.headers.contains_key(*h))
    {
        return Err(ApiError::invalid_request(
            "`etag=false` cannot be used with `If-Match`, `If-None-Match` or `If-Range`",
        ));
    }
    // A body in frames says where it ends (`framed.rs`). Asked in the query, which an execd that does not know it
    // refuses: a content type it would ignore, and store the lengths as the file's bytes.
    let mut framing = flag(&q, "framed", false)?.then(Framed::default);
    let req = match op {
        Op::FileStat => Req::Stat {
            path: path.clone(),
            shown,
            etag,
        },
        Op::FileRead => Req::Read {
            path: path.clone(),
            range: header(&call, "range").map(str::to_owned),
            if_none_match: header(&call, "if-none-match")
                .map(parse_tags)
                .unwrap_or_default(),
            // One that cannot be read is still one: it matches nothing, so the whole file is answered.
            if_range: call
                .parts
                .headers
                .get("if-range")
                .map(|v| v.to_str().unwrap_or_default().to_owned()),
            etag,
        },
        Op::FileWrite => Req::Write {
            path: path.clone(),
            shown,
            cond: Conditions {
                if_match: header(&call, "if-match").map(parse_tags),
                if_none_match: header(&call, "if-none-match").map(parse_tags),
            },
        },
        Op::FileDelete => Req::Delete {
            path: path.clone(),
            recursive: flag(&q, "recursive", false)?,
        },
        Op::FileList => Req::List {
            path: path.clone(),
            glob,
            depth: match count(&q, "depth", 0)? {
                Some(0) => return Err(ApiError::invalid_request("`depth` must be at least 1")),
                d => d,
            },
            limit: limit(&q, 1000)?,
            ignore: flag(&q, "ignore", true)?,
        },
        _ => {
            let Some(text) = q.get("q") else {
                return Err(ApiError::new(
                    400,
                    "invalid_query",
                    "the `q` query parameter is required",
                ));
            };
            Req::Search {
                path: path.clone(),
                shown,
                q: text.to_owned(),
                literal: flag(&q, "literal", false)?,
                ignore_case: flag(&q, "ignore_case", false)?,
                glob,
                before: count(&q, "before", MAX_CONTEXT)?.unwrap_or(0),
                after: count(&q, "after", MAX_CONTEXT)?.unwrap_or(0),
                limit: limit(&q, 100)?,
                ignore: flag(&q, "ignore", true)?,
            }
        }
    };
    let conn = call.parts.extensions.get::<Transport>().cloned();
    // One writer at a time per path (K4): taken before the body is read, held by the job until it is done.
    let guard = match op {
        Op::FileWrite | Op::FileDelete => Some(pathlock::lock_for(&path, conn.as_ref()).await?),
        _ => None,
    };
    let Link {
        input,
        mut head,
        output,
    } = launch(&call.ctx, req, guard, conn);
    if op == Op::FileWrite {
        // The body, frame by frame, to the job. A send that fails means the job has already answered (a
        // refusal); a body that fails is a client that left. Either way the sender is dropped without `End`,
        // which tells a job still reading that the write is aborted.
        // The wait for the client is here, on no thread of the blocking pool.
        let idle = body_idle();
        let mut deadline = tokio::time::Instant::now() + idle;
        let mut whole = true;
        loop {
            let frame = match tokio::time::timeout_at(deadline, call.body.frame()).await {
                Ok(Some(frame)) => frame,
                Ok(None) => break,
                Err(_) => {
                    drop(input);
                    // A write already refused has its answer; any other ends here, and the job, its sender
                    // gone, removes what it staged before it gives up the path.
                    if let Ok(Head::Err(e)) = head.try_recv() {
                        return Ok(fs_error_resp(e));
                    }
                    return Err(upload_stalled(idle));
                }
            };
            let sent = match frame {
                Ok(f) => match f.into_data() {
                    Ok(data) if !data.is_empty() => {
                        let data = match framing.as_mut() {
                            None => data,
                            Some(f) => match f.decode(data) {
                                Ok(payload) => payload,
                                Err(Trailing) => {
                                    let why = "bytes follow the closing frame";
                                    return Ok(bad_framing(input, head, why).await);
                                }
                            },
                        };
                        // Nothing but a length is progress too, with nothing to hand on.
                        let sent = data.is_empty() || input.send(In::Data(data)).await.is_ok();
                        // After the send: the time the disk took is not the client's.
                        deadline = tokio::time::Instant::now() + idle;
                        sent
                    }
                    _ => true,
                },
                Err(_) => false,
            };
            if !sent {
                whole = false;
                break;
            }
        }
        if whole {
            // A framed body commits only with both ends: its closing frame and the transport's.
            if framing.is_some_and(|f| !f.ended()) {
                let why = "the body ended before its closing frame";
                return Ok(bad_framing(input, head, why).await);
            }
            let _ = input.send(In::End).await;
        }
    }
    drop(input);
    Ok(respond(head, output).await)
}

/// Refuse a framed body that does not end where it says, once the job has removed what it staged.
async fn bad_framing(
    input: mpsc::Sender<In>,
    mut head: oneshot::Receiver<Head>,
    why: &str,
) -> Resp {
    // Before the abort, an answer can only be the job's own refusal.
    if let Ok(Head::Err(e)) = head.try_recv() {
        return fs_error_resp(e);
    }
    drop(input);
    let _ = head.await;
    ApiError::new(400, "invalid_framing", why).into_resp()
}

/// The answer: the head, then the body as it arrives.
async fn respond(head: oneshot::Receiver<Head>, output: mpsc::Receiver<Bytes>) -> Resp {
    match head.await {
        Ok(Head::Ok { status, headers }) => {
            let body = if matches!(status, 204 | 304) {
                Body::Full(None)
            } else {
                Body::Stream(output)
            };
            let mut resp = Response::new(body);
            *resp.status_mut() =
                hyper::StatusCode::from_u16(status).unwrap_or(hyper::StatusCode::OK);
            for (k, v) in headers {
                if let (Ok(k), Ok(v)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(&v),
                ) {
                    resp.headers_mut().insert(k, v);
                }
            }
            resp
        }
        Ok(Head::Err(e)) => fs_error_resp(e),
        Err(_) => ApiError::new(
            500,
            "io_error",
            "the file operation ended without an answer",
        )
        .into_resp(),
    }
}

// ---------------------------------------------------------------------------------------------
// Running an operation
// ---------------------------------------------------------------------------------------------

/// A write's body, as it reaches the operation. A sender dropped before `End` is an abort.
enum In {
    Data(Bytes),
    End,
}

/// A started operation: where its body goes in, and its head and body come out.
struct Link {
    input: mpsc::Sender<In>,
    head: oneshot::Receiver<Head>,
    output: mpsc::Receiver<Bytes>,
}

fn launch(
    ctx: &std::sync::Arc<Ctx>,
    req: Req,
    guard: Option<PathGuard>,
    conn: Option<Transport>,
) -> Link {
    // The job is in flight until it ends, not until its handler does: a client that leaves after the last byte
    // drops the handler while the job has yet to commit (RT5).
    let held = ctx.hold();
    let (input, rx) = mpsc::channel(4);
    let (head_tx, head) = oneshot::channel();
    let (out_tx, output) = mpsc::channel(1);
    let mut out = ChanOut {
        head: Some(head_tx),
        tx: out_tx,
    };
    match ctx.opts.run_as.as_ref() {
        None => match req {
            // What waits on its client is a task, which takes a thread for each piece of work.
            req @ (Req::Write { .. } | Req::Read { .. }) => {
                let job: Pin<Box<dyn Future<Output = ()> + Send>> = match req {
                    Req::Write { path, shown, cond } => {
                        Box::pin(write_job(Upload::new(path, shown, cond), rx, out))
                    }
                    Req::Read {
                        path,
                        range,
                        if_none_match,
                        if_range,
                        etag,
                    } => Box::pin(read_job(
                        path,
                        range,
                        if_none_match,
                        if_range,
                        etag,
                        out,
                        conn,
                    )),
                    _ => Box::pin(async {}),
                };
                tokio::spawn(async move {
                    let _guard = guard;
                    let _held = held;
                    job.await;
                });
            }
            req => {
                tokio::task::spawn_blocking(crate::fault::context::carried_fn(move || {
                    let _guard = guard;
                    let _held = held;
                    if let Err(e) = fsops::run(req, &mut io::empty(), &mut out) {
                        crate::log_warn!("files kind=out error={e}");
                    }
                }));
            }
        },
        Some(run_as) => {
            let mut cmd = run_as.fs_command();
            for name in &ctx.scrub {
                // The helper runs no user code; a debug build lets it reach a test's director, so a test can
                // direct what runs in it (`fault.rs`; a release build has no points).
                if cfg!(debug_assertions) && name == fault::ENV {
                    continue;
                }
                cmd.env_remove(name);
            }
            cmd.stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let join = ctx.cgroups.join(None);
            tokio::spawn(async move {
                let _guard = guard;
                let _held = held;
                let spawned = match join {
                    Ok(join) => proc::spawn(&mut cmd, join).await,
                    Err(e) => Err(e),
                };
                let (Some(head_tx), tx) = (out.head, out.tx) else {
                    return;
                };
                helper(spawned, req, rx, head_tx, Sink::new(tx, conn)).await;
            });
        }
    }
    Link {
        input,
        head,
        output,
    }
}

/// A write run in this process. It waits for its body as a task and takes a blocking thread only to work on
/// what has arrived, so a client that sends slowly, or not at all, holds none of the pool.
async fn write_job(mut upload: Upload, mut rx: mpsc::Receiver<In>, mut out: ChanOut) {
    let mut batch: Vec<Bytes> = Vec::new();
    let mut held = 0;
    loop {
        let (last, aborted) = match rx.recv().await {
            Some(In::Data(b)) => {
                held += b.len();
                batch.push(b);
                if held < WRITE_BATCH {
                    continue;
                }
                (false, false)
            }
            Some(In::End) => (true, false),
            None => (false, true),
        };
        let chunks = std::mem::take(&mut batch);
        held = 0;
        // The path is given up only after this returns, the temporary file gone with it.
        let step = tokio::task::spawn_blocking(crate::fault::context::carried_fn(move || {
            let next = if aborted {
                upload.abort(&mut out).map(|()| None)
            } else {
                upload.step(&chunks, last, &mut out)
            };
            (next, out)
        }))
        .await;
        match step {
            Ok((Ok(Some(next)), o)) => (upload, out) = (next, o),
            Ok((Ok(None), _)) => return,
            Ok((Err(e), _)) => return crate::log_warn!("files kind=out error={e}"),
            Err(e) => return crate::log_error!("files kind=write task failed: {e}"),
        }
    }
}

/// A response body fed from a task, under the idle time: the client takes a piece, or it is cut off.
pub(super) struct Sink {
    pub(super) tx: mpsc::Sender<Bytes>,
    idle: Duration,
    conn: Option<Transport>,
}

impl Sink {
    pub(super) fn new(tx: mpsc::Sender<Bytes>, conn: Option<Transport>) -> Self {
        Self {
            tx,
            idle: body_idle(),
            conn,
        }
    }

    /// Hand over `chunk` once the response has taken the piece before. `false`: it will take no more.
    pub(super) async fn send(&self, chunk: impl Into<Bytes>) -> bool {
        match self.while_taken(self.tx.send(chunk.into())).await {
            Some(sent) => sent.is_ok(),
            None => {
                self.stalled();
                false
            }
        }
    }

    /// End the body and wait, under the same rule, for `left`: the last of its bytes to be let go of.
    pub(super) async fn finish_when<F: Future>(mut self, left: F) {
        drop(std::mem::replace(&mut self.tx, mpsc::channel(1).0));
        if self.while_taken(left).await.is_none() {
            self.stalled();
        }
    }

    /// Wait for the response to take the last piece, under the same rule.
    pub(super) async fn finish(self) {
        if self.while_taken(self.tx.reserve()).await.is_none() {
            self.stalled();
        }
    }

    /// `wait`, for as long as the client is taking bytes: `None` once the connection's peer has taken nothing
    /// for the whole idle time. Not a time per piece, which would cut a slow client that is moving.
    async fn while_taken<F: Future>(&self, wait: F) -> Option<F::Output> {
        let mut wait = std::pin::pin!(wait);
        let look = (self.idle / 4).max(Duration::from_millis(1));
        let mut since = tokio::time::Instant::now();
        let mut most = None;
        loop {
            if let Ok(done) = tokio::time::timeout(look, &mut wait).await {
                return Some(done);
            }
            let seen = match self.conn.clone() {
                Some(conn) => {
                    tokio::task::spawn_blocking(crate::fault::context::carried_fn(move || {
                        conn.delivered()
                    }))
                    .await
                    .ok()
                }
                None => None,
            };
            if seen > most {
                most = seen;
                since = tokio::time::Instant::now();
            } else if since.elapsed() >= self.idle {
                return None;
            }
        }
    }

    /// The body ends short of its `Content-Length` with the sender, so the client cannot take it for whole. An
    /// HTTP/1.1 connection, which will write nothing until its client reads, is closed as well.
    fn stalled(&self) {
        crate::log_warn!("files kind=download_idle seconds={}", self.idle.as_secs());
        if let Some(conn) = &self.conn {
            conn.cut();
        }
    }
}

/// A read run in this process. A blocking thread reads and hands over while the client keeps up; a client that
/// does not take a piece within [`PATIENCE`] is waited for by the task, with no thread. The thread is asked for
/// here, not when the task first runs.
fn read_job(
    path: PathBuf,
    range: Option<String>,
    if_none_match: Vec<String>,
    if_range: Option<String>,
    etag: bool,
    mut out: ChanOut,
    conn: Option<Transport>,
) -> impl Future<Output = ()> + Send {
    let sink = Sink::new(out.tx.clone(), conn);
    let mut left = tokio::task::spawn_blocking(crate::fault::context::carried_fn(move || {
        let cond = fsops::ReadCond {
            if_none_match: &if_none_match,
            if_range: if_range.as_deref(),
        };
        let (head, download) = fsops::begin_read(&path, range.as_deref(), cond, etag, &out);
        // The head first, so it is on its way while the first piece is read.
        out.head(&head).ok()?;
        pump(download, &out.tx)
    }));
    async move {
        loop {
            let (download, chunk) = match left.await {
                Ok(Some(l)) => l,
                Ok(None) => break,
                Err(e) => return crate::log_error!("files kind=read task failed: {e}"),
            };
            if !sink.send(chunk).await {
                return;
            }
            let tx = sink.tx.clone();
            left = tokio::task::spawn_blocking(crate::fault::context::carried_fn(move || {
                pump(download, &tx)
            }));
        }
        sink.finish().await;
    }
}

/// How long a read's blocking thread waits for its client to take a piece before it gives the thread back. A
/// client that keeps up is never handed between threads; one that does not costs the pool this much a piece.
const PATIENCE: Duration = Duration::from_millis(10);

/// On a blocking thread: read and hand over while the response takes each piece in time. `Some`: it did not,
/// and here are the piece and what follows it.
fn pump(mut download: Download, tx: &mpsc::Sender<Bytes>) -> Option<(Download, Vec<u8>)> {
    let runtime = tokio::runtime::Handle::current();
    loop {
        let chunk = match download.next() {
            Ok(Some(c)) => c,
            Ok(None) => return None,
            Err(e) => {
                crate::log_warn!("files kind=out error={e}");
                return None;
            }
        };
        match runtime.block_on(tokio::time::timeout(PATIENCE, tx.reserve())) {
            Ok(Ok(permit)) => permit.send(Bytes::from(chunk)),
            // The client left.
            Ok(Err(_)) => return None,
            Err(_) => return Some((download, chunk)),
        }
    }
}

/// The answer of an operation on a blocking thread.
struct ChanOut {
    head: Option<oneshot::Sender<Head>>,
    tx: mpsc::Sender<Bytes>,
}

impl Out for ChanOut {
    fn head(&mut self, head: &Head) -> io::Result<()> {
        let tx = self.head.take().ok_or(io::ErrorKind::InvalidInput)?;
        tx.send(head.clone())
            .map_err(|_| io::ErrorKind::BrokenPipe.into())
    }

    fn body(&mut self, bytes: Vec<u8>) -> io::Result<()> {
        self.tx
            .blocking_send(Bytes::from(bytes))
            .map_err(|_| io::ErrorKind::BrokenPipe.into())
    }

    /// The reader is gone when the request ended before the answer (the head's receiver was dropped) or the
    /// body's was.
    fn alive(&self) -> bool {
        self.head.as_ref().is_none_or(|h| !h.is_closed()) && !self.tx.is_closed()
    }
}

/// Serve an operation in the run-as helper: send the request line and the body frames, read the head line,
/// forward the body bytes. The helper's death before it answered is a `500 io_error` naming how it ended.
async fn helper(
    spawned: io::Result<proc::Proc>,
    req: Req,
    mut rx: mpsc::Receiver<In>,
    head_tx: oneshot::Sender<Head>,
    sink: Sink,
) {
    let fail = |why: String| Head::Err(FsErr::Io(why));
    // What changes nothing is stopped when its request ends.
    let cancellable = !matches!(req, Req::Write { .. } | Req::Delete { .. });
    let cancelled = std::sync::atomic::AtomicBool::new(false);
    let mut child = match spawned {
        Ok(c) => c,
        Err(e) => {
            let _ = head_tx.send(fail(format!("cannot start the file helper: {e}")));
            return;
        }
    };
    let (Some(mut stdin), Some(stdout), Some(mut stderr)) =
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    else {
        let _ = head_tx.send(fail("the file helper has no pipes".into()));
        return;
    };
    let feed = async move {
        let mut line = serde_json::to_vec(&req).unwrap_or_default();
        line.push(b'\n');
        if fault::write_all_async(At::HelperWrite, Who::Execd, &line, |b| stdin.write_all(b))
            .await
            .is_err()
        {
            return;
        }
        while let Some(m) = rx.recv().await {
            match m {
                In::Data(b) => {
                    let Ok(len) = u32::try_from(b.len()) else {
                        return;
                    };
                    let len = len.to_be_bytes();
                    if fault::write_all_async(At::HelperWrite, Who::Execd, &len, |b| {
                        stdin.write_all(b)
                    })
                    .await
                    .is_err()
                        || fault::write_all_async(At::HelperWrite, Who::Execd, &b, |b| {
                            stdin.write_all(b)
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                In::End => {
                    let end = 0u32.to_be_bytes();
                    let _ = fault::write_all_async(At::HelperWrite, Who::Execd, &end, |b| {
                        stdin.write_all(b)
                    })
                    .await;
                    break;
                }
            }
        }
        // stdin closes here: without the end frame that is an abort.
    };
    let drain = async {
        let mut out = BufReader::new(stdout);
        let mut line = String::new();
        let mut head_tx = Some(head_tx);
        // A stat, read, list or search answers only after its work. When the request ends first (the client left) nobody wants the
        // answer: stop the helper at once instead of letting it read the rest of the tree.
        let first = match head_tx.as_mut().filter(|_| cancellable) {
            Some(tx) => tokio::select! {
                r = out.read_line(&mut line) => Some(r),
                () = tx.closed() => None,
            },
            None => Some(out.read_line(&mut line).await),
        };
        let Some(first) = first else {
            cancelled.store(true, std::sync::atomic::Ordering::Relaxed);
            return head_tx;
        };
        if matches!(first, Ok(n) if n > 0)
            && let Ok(head) = serde_json::from_str::<Head>(&line)
        {
            if let Some(tx) = head_tx.take() {
                let _ = tx.send(head);
            }
            let mut whole = true;
            loop {
                let mut chunk = Vec::with_capacity(256 * 1024);
                match (&mut out).take(256 * 1024).read_to_end(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        if !sink.send(chunk).await {
                            whole = false;
                            break;
                        }
                    }
                }
            }
            // The helper is done with; what it sent is still waiting to be taken.
            drop(out);
            // A read's alone: a write's job holds its path's lock until here.
            if whole && cancellable {
                sink.finish().await;
            }
        }
        head_tx
    };
    let (_, unanswered) = tokio::join!(feed, drain);
    if cancelled.load(std::sync::atomic::Ordering::Relaxed) {
        proc::kill_group(child.pg());
    }
    let mut err = String::new();
    let _ = stderr.read_to_string(&mut err).await;
    let status = child.wait().await;
    if let Some(tx) = unanswered {
        let why = format!(
            "the file helper ended without an answer ({}): {}",
            status.map_or_else(|e| e.to_string(), |s| s.to_string()),
            err.trim()
        );
        let _ = tx.send(fail(why));
    }
}
