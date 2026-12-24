//! `GET` and `PUT /v1/files/archive` (DESIGN.md "Files", K5).
//!
//! **GET** streams `tar` of the path (a directory's contents, or one file), run as the run-as identity, so what
//! the identity may not read is `403` and nothing is read with execd's own rights. The `200` waits for the first
//! block, so a path `tar` cannot enter answers with its error; a failure after that cannot change a status that
//! is sent, so the end of the stream is withheld and replaced by a block no tar reads (a client's `tar -x` then
//! fails): a truncated archive never reads as whole.
//!
//! **PUT** is all-or-nothing, merging into the target. Under the path's write lock ([`pathlock`]) the body is
//! checked as it streams ([`tarcheck`]: unsafe or damaged tar is `400 invalid_archive`) and extracted by `tar -x`,
//! as the run-as identity, into a stage directory beside the target. The stage is then compared with the target (a
//! directory against a non-directory either way is `409 archive_conflict`) and applied by renames, the list of
//! which is committed to the journal ([`journal`]) first. The apply runs on a task of its own, so a client that
//! leaves does not cut it short, and only an execd that dies part-way leaves it to the next start. An apply that
//! ends in an error is over: the answer lists what is in place (`applied`) and what is not (`not_applied`), and
//! nothing applies the rest later. Any failure before the commit removes the stage and leaves the target as it
//! was. The lock is held until the upload is over, so the next write to the path sees the end state.
//!

mod journal;
mod tarcheck;

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use http_body_util::BodyExt as _;
use hyper::Response;
use hyper::header::{CACHE_CONTROL, CONTENT_TYPE, HeaderValue};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::files::{Sink, body_idle, upload_stalled};
use super::pathlock::{self, PathGuard};
use super::{ApiError, Call, Op, Query};
use crate::Ctx;
use crate::fault::{self, At, Who};
use crate::http::{Body, Resp, Transport};
use crate::proc;
use journal::{ApplyError, Failed, Journal, Kill, Step, command, run_cmd};

pub(crate) use journal::recover;

pub(crate) async fn serve(call: Call, op: Op) -> Resp {
    let r = match op {
        Op::ArchiveRead => get(call).await,
        _ => put(call).await,
    };
    r.unwrap_or_else(ApiError::into_resp)
}

// ---- paths and errors ----

fn missing_path() -> ApiError {
    ApiError::new(400, "missing_path", "the `path` parameter is required")
}

fn invalid_archive(why: impl std::fmt::Display) -> ApiError {
    ApiError::new(400, "invalid_archive", format!("invalid archive: {why}"))
}

fn internal(why: impl std::fmt::Display) -> ApiError {
    crate::log_error!("archive failed: {why}");
    ApiError::new(500, "internal_error", format!("archive failed: {why}"))
}

/// Said in these words so that a client need not ask the sandbox why it was refused.
fn read_only() -> ApiError {
    ApiError::new(403, "permission_denied", "read-only file system")
}

/// An I/O error as the file routes' statuses.
fn io_error(e: &std::io::Error) -> ApiError {
    use std::io::ErrorKind::{
        NotADirectory, NotFound, PermissionDenied, ReadOnlyFilesystem, StorageFull,
    };
    // ENOSPC is `StorageFull`; a quota (EDQUOT) is its own errno and the same answer.
    if e.raw_os_error() == Some(nix::errno::Errno::EDQUOT as i32) {
        return ApiError::new(507, "disk_full", "no space left on the device");
    }
    match e.kind() {
        NotFound => ApiError::new(404, "not_found", "no such file or directory"),
        ReadOnlyFilesystem => read_only(),
        PermissionDenied => ApiError::new(403, "permission_denied", "permission denied"),
        NotADirectory => ApiError::new(
            400,
            "not_a_directory",
            "a path component is not a directory",
        ),
        StorageFull => ApiError::new(507, "disk_full", "no space left on the device"),
        _ => internal(crate::exec::strip_os_code(e)),
    }
}

/// A command's stderr as the file routes' statuses.
fn stderr_error(stderr: &str) -> ApiError {
    let lower = stderr.to_ascii_lowercase();
    if lower.contains("read-only file system") {
        read_only()
    } else if lower.contains("permission denied") || lower.contains("operation not permitted") {
        ApiError::new(403, "permission_denied", "permission denied")
    } else if lower.contains("no such file") {
        ApiError::new(404, "not_found", "no such file or directory")
    } else if lower.contains("no space left")
        || lower.contains("disk quota exceeded")
        // GNU `tar` says only this of a member the disk took part of.
        || lower.contains(": wrote only ")
    {
        ApiError::new(507, "disk_full", "no space left on the device")
    } else if lower.contains("not a directory") {
        ApiError::new(
            400,
            "not_a_directory",
            "a path component is not a directory",
        )
    } else {
        internal(stderr.lines().next().unwrap_or("the command failed"))
    }
}

fn query_path(call: &Call) -> Result<PathBuf, ApiError> {
    let q = Query::parse(call.parts.uri.query(), &["path"])?;
    let raw = q
        .get("path")
        .filter(|p| !p.is_empty())
        .ok_or_else(missing_path)?;
    let p = Path::new(raw);
    Ok(if p.is_absolute() {
        p.to_path_buf()
    } else {
        call.ctx.opts.root.join(p)
    })
}

/// Run filesystem work off the runtime thread: a hung mount holds a pool thread, not the server.
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(crate::fault::context::carried_fn(f))
        .await
        .map_err(internal)
}

/// [`split_existing`], off the runtime thread.
async fn split(abs: &Path) -> Result<(PathBuf, Vec<OsString>), ApiError> {
    let abs = abs.to_path_buf();
    blocking(move || split_existing(&abs)).await?
}

/// `abs` as its deepest existing ancestor (canonical, links followed) and the names below it that do not exist.
fn split_existing(abs: &Path) -> Result<(PathBuf, Vec<OsString>), ApiError> {
    let mut cur = abs.to_path_buf();
    let mut rest = Vec::new();
    loop {
        match std::fs::canonicalize(&cur) {
            Ok(c) => {
                rest.reverse();
                if rest.iter().any(|n| n == "..") {
                    return Err(ApiError::invalid_request(
                        "a `..` component below a missing directory",
                    ));
                }
                if !rest.is_empty() && !c.is_dir() {
                    return Err(ApiError::new(
                        400,
                        "not_a_directory",
                        "a path component is not a directory",
                    ));
                }
                return Ok((c, rest));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let (Some(name), Some(parent)) = (cur.file_name(), cur.parent()) else {
                    return Err(ApiError::invalid_request(
                        "this path cannot be archived into",
                    ));
                };
                rest.push(name.to_owned());
                cur = parent.to_path_buf();
            }
            Err(e) => return Err(io_error(&e)),
        }
    }
}

fn join(anchor: &Path, rest: &[OsString]) -> PathBuf {
    rest.iter().fold(anchor.to_path_buf(), |p, n| p.join(n))
}

fn utf8(p: &Path) -> Result<String, ApiError> {
    p.to_str()
        .map(str::to_owned)
        .ok_or_else(|| ApiError::invalid_request("the path is not valid UTF-8"))
}

// ---- GET ----

/// A block no tar reads as a header: the stream's last word when `tar` failed after the `200` went out.
const POISON: [u8; 512] = [0xFF; 512];
/// The end of `tar`'s output, withheld until `tar`'s exit says the stream is whole: two zero blocks, padded to
/// its record, which is 20 blocks (10 KiB) at most by GNU's and busybox's default. No flag asks for a smaller
/// record: busybox `tar` has none.
const HOLD: usize = 12 * 1024;

/// Whether `tar -c` that exited `code` wrote the whole tree. GNU exits 1 when a file changed as it was read, and
/// the archive is complete and said so. Busybox exits 1 for any failure, an unreadable file included, so 1 is
/// whole only when every line is one of GNU's warnings.
fn wrote_it_all(code: Option<i32>, stderr: &str) -> bool {
    const CHANGED: [&str; 3] = [
        "file changed as we read it",
        "File removed before we read it",
        "File shrank by",
    ];
    match code {
        Some(0) => true,
        Some(1) => {
            !stderr.is_empty()
                && stderr
                    .lines()
                    .all(|line| CHANGED.iter().any(|w| line.contains(w)))
        }
        _ => false,
    }
}

async fn get(call: Call) -> Result<Resp, ApiError> {
    let abs = query_path(&call)?;
    let conn = call.parts.extensions.get::<Transport>().cloned();
    let probe = abs.clone();
    let meta = blocking(move || std::fs::metadata(probe))
        .await?
        .map_err(|e| io_error(&e))?;
    let (cwd, what) = if meta.is_dir() {
        (abs, ".".to_string())
    } else {
        match (abs.parent(), abs.file_name().and_then(|n| n.to_str())) {
            (Some(p), Some(n)) => (p.to_path_buf(), n.to_string()),
            _ => return Err(ApiError::invalid_request("this path cannot be archived")),
        }
    };
    let args = ["-cf", "-", "--"]
        .map(str::to_string)
        .into_iter()
        .chain([what])
        .collect::<Vec<_>>();
    let mut cmd = command(&call.ctx, "tar", &args, &cwd);
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let join = call.ctx.cgroups.join(None).map_err(|e| io_error(&e))?;
    let mut child = proc::spawn(&mut cmd, join)
        .await
        .map_err(|e| io_error(&e))?;
    let kill = Kill(child.pg());
    let (Some(mut out), Some(err)) = (child.stdout.take(), child.stderr.take()) else {
        return Err(internal("tar has no pipes"));
    };
    let stderr = tokio::spawn(read_capped(err));
    let mut first = vec![0u8; 64 * 1024];
    let n = out.read(&mut first).await.map_err(|e| io_error(&e))?;
    if n == 0 {
        let status = child.wait().await.map_err(|e| io_error(&e))?;
        let text = stderr.await.unwrap_or_default();
        return Err(if status.success() {
            internal("tar wrote nothing")
        } else {
            stderr_error(&text)
        });
    }
    first.truncate(n);
    let (tx, rx) = tokio::sync::mpsc::channel::<Bytes>(1);
    // A client that takes nothing is cut off as a file download's is, and `tar` with it.
    let sink = Sink::new(tx, conn);
    tokio::spawn(async move {
        let mut held = first;
        // Where the bytes already sent leave the stream, so a failure can end it as no tar reads as whole.
        let mut sent = tarcheck::Tracker::default();
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            if held.len() > HOLD {
                let cut = held.len() - HOLD;
                let head = Bytes::copy_from_slice(&held[..cut]);
                held.drain(..cut);
                if !sink.send(head.clone()).await {
                    break; // the client left, or takes nothing
                }
                sent.feed(&head);
            }
            match out.read(&mut buf).await {
                Ok(0) => {
                    let status = child.wait().await;
                    let text = stderr.await.unwrap_or_default();
                    let code = status.map(|s| s.code());
                    if matches!(code, Ok(c) if wrote_it_all(c, &text)) {
                        if sink.send(held).await {
                            return sink.finish().await;
                        }
                    } else {
                        crate::log_error!("archive get failed status={code:?}: {}", text.trim());
                    }
                    break;
                }
                Ok(n) => held.extend_from_slice(&buf[..n]),
                Err(e) => {
                    crate::log_error!("archive read failed: {e}");
                    break;
                }
            }
        }
        // The stream did not arrive whole. `tar` goes now, and the body is ended so that no tar reads it as whole.
        drop(child);
        drop(kill);
        spoil(sink, &sent).await;
    });
    let mut resp = Response::new(Body::Stream(rx));
    let h = resp.headers_mut();
    h.insert(CONTENT_TYPE, HeaderValue::from_static("application/x-tar"));
    h.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(resp)
}

/// End a stream that failed after its `200`: at a header boundary with a block no tar reads as a header, anywhere
/// else by stopping, which a tar reads as a member cut short. Either way the client's `tar -x` fails. A client that
/// takes nothing has had its HTTP/1.1 connection closed by now; an HTTP/2 one still gets the block if it reads
/// again, and until then this holds that block and nothing else.
async fn spoil(sink: Sink, sent: &tarcheck::Tracker) {
    if sent.at_header() {
        let _ = sink.tx.send(Bytes::from_static(&POISON)).await;
    }
}

async fn read_capped(mut r: impl tokio::io::AsyncRead + Unpin) -> String {
    let mut buf = Vec::new();
    let _ = (&mut r).take(8192).read_to_end(&mut buf).await;
    // Keep draining so the writer never blocks on a full pipe.
    let _ = tokio::io::copy(&mut r, &mut tokio::io::sink()).await;
    String::from_utf8_lossy(&buf).into_owned()
}

// ---- PUT ----

/// One upload's claim on disk before its commit: the path's lock, the stage beside the target and the journal.
/// Dropped without [`Upload::disarm`] (the request was cancelled or refused), it retires the stage and the record
/// on a thread and releases the lock last.
struct Upload {
    stage: PathBuf,
    journal: Option<Journal>,
    lock: Option<PathGuard>,
    /// In flight until the stage is gone and the apply is done, whoever ends it (RT5).
    held: Option<crate::Held>,
}

fn abandon(
    stage: PathBuf,
    journal: Option<Journal>,
    lock: Option<PathGuard>,
    held: Option<crate::Held>,
) {
    let record = journal.as_ref().map(|j| j.file().to_path_buf());
    let retired = journal::retire(&stage, record.as_deref());
    if let Some(lock) = lock {
        journal::release(lock, &retired, stage, record);
    }
    drop(held);
}

impl Upload {
    /// Remove the stage and the journal, then release the lock.
    async fn discard(mut self) {
        let (stage, journal, lock, held) = (
            std::mem::take(&mut self.stage),
            self.journal.take(),
            self.lock.take(),
            self.held.take(),
        );
        let _ = blocking(move || abandon(stage, journal, lock, held)).await;
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        if self.stage.as_os_str().is_empty() {
            return;
        }
        let (stage, journal, lock, held) = (
            std::mem::take(&mut self.stage),
            self.journal.take(),
            self.lock.take(),
            self.held.take(),
        );
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return; // the runtime is gone: the journal (if any) is for the next start
        };
        rt.spawn_blocking(crate::fault::context::carried_fn(move || {
            abandon(stage, journal, lock, held)
        }));
    }
}

async fn run(ctx: &Ctx, cmd: std::process::Command) -> Result<(), ApiError> {
    match run_cmd(ctx, cmd).await {
        Ok((st, _)) if st.success() => Ok(()),
        Ok((_, stderr)) => Err(stderr_error(&stderr)),
        Err(e) => Err(io_error(&e)),
    }
}

async fn put(mut call: Call) -> Result<Resp, ApiError> {
    let abs = query_path(&call)?;
    let conn = call.parts.extensions.get::<Transport>().cloned();
    // The lock is keyed by the canonical target. What the lock waited behind may have made the path exist, so
    // look again once it is held, and again until the key stands still.
    let (anchor, rest, lock) = loop {
        let (anchor, rest) = split(&abs).await?;
        let key = join(&anchor, &rest);
        let lock = pathlock::lock_for(&key, conn.as_ref()).await?;
        let (a2, r2) = split(&abs).await?;
        if join(&a2, &r2) == key {
            break (a2, r2, lock);
        }
    };
    let target = join(&anchor, &rest);
    // Asked of the target first: the stage is made beside it, maybe on another filesystem, where the
    // refusal would be that one's (a `permission denied` for the directory above a read-only mount).
    let on = anchor.clone();
    let flags = blocking(move || nix::sys::statvfs::statvfs(&on).map(|s| s.flags())).await?;
    if flags.is_ok_and(|f| f.contains(nix::sys::statvfs::FsFlags::ST_RDONLY)) {
        return Err(read_only());
    }
    // The stage lives beside the target (or, for a target that does not exist yet, in its deepest directory
    // that does), so the final step is a rename on one filesystem. Its name does not hold the target's, which may
    // be as long as a name can be.
    let stage_parent = if rest.is_empty() {
        let Some(parent) = anchor.parent() else {
            return Err(ApiError::invalid_request(
                "the root cannot be an archive target",
            ));
        };
        parent.to_path_buf()
    } else {
        anchor.clone()
    };
    static N: AtomicU64 = AtomicU64::new(0);
    let stage = stage_parent.join(format!(
        ".upload-{}-{}-{}",
        std::process::id(),
        journal::nanos(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let ctx = call.ctx.clone();
    let (state, key, at) = (ctx.opts.state_dir.clone(), target.clone(), stage.clone());
    let held = Some(ctx.hold());
    // The claim is made with the record it writes: a client that leaves meanwhile drops it, record and all.
    let up = blocking(move || {
        Journal::begin(state.as_deref(), &key, &at).map(|journal| Upload {
            stage: at,
            journal,
            lock: Some(lock),
            held,
        })
    })
    .await?
    .map_err(unjournaled)?;
    // The stage is made by the run-as identity: that is also the check that it may write here.
    // In a task that owns `up`: a client that leaves must not have the stage removed while the spawn of
    // `mkdir` is still under way on its thread, or `mkdir` makes it again after its removal.
    let mkdir = command(&ctx, "mkdir", &["--".into(), utf8(&stage)?], Path::new("/"));
    let theirs = ctx.clone();
    let (up, made) = tokio::spawn(crate::fault::context::carried(async move {
        let made = run(&theirs, mkdir).await;
        (up, made)
    }))
    .await
    .map_err(internal)?;
    if let Err(e) = made {
        up.discard().await;
        return Err(e);
    }
    match stage_body(&mut call, &ctx, &stage).await {
        Ok(()) => {}
        Err(e) => {
            up.discard().await;
            return Err(e);
        }
    }
    match decide(&ctx, &stage, &anchor, &rest, &target).await {
        Ok(steps) => {
            fault::point(At::UploadStaged, Who::Path(&target)).await;
            // From the commit on, the upload is its own task: a client that leaves does not cut the apply short.
            tokio::spawn(crate::fault::context::carried(commit(ctx, up, steps)))
                .await
                .map_err(internal)??;
            Ok(no_content())
        }
        Err(e) => {
            up.discard().await;
            Err(e)
        }
    }
}

fn no_content() -> Resp {
    let mut r = Response::new(Body::Full(None));
    *r.status_mut() = hyper::StatusCode::NO_CONTENT;
    r
}

/// Stream the request body through the check into `tar -x` in `stage`.
async fn stage_body(call: &mut Call, ctx: &Ctx, stage: &Path) -> Result<(), ApiError> {
    let args = ["--no-same-owner", "-xpf", "-"].map(str::to_string);
    let mut cmd = command(ctx, "tar", &args, stage);
    cmd.stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());
    let join = ctx.cgroups.join(None).map_err(|e| io_error(&e))?;
    let mut child = proc::spawn(&mut cmd, join)
        .await
        .map_err(|e| io_error(&e))?;
    let kill = Kill(child.pg());
    let (Some(mut stdin), Some(err)) = (child.stdin.take(), child.stderr.take()) else {
        return Err(internal("tar has no pipes"));
    };
    let stderr = tokio::spawn(read_capped(err));
    let mut check = tarcheck::Checker::new();
    let mut fwd = Vec::new();
    let mut tar_gone = false;
    let mut done = false;
    // A client that stalls holds the path's lock, and every later write under it waits: cut as a file write is.
    let idle = body_idle();
    let mut deadline = tokio::time::Instant::now() + idle;
    loop {
        let next = tokio::time::timeout_at(deadline, call.body.frame()).await;
        let frame = match next.map_err(|_| upload_stalled(idle))? {
            None => break,
            Some(Ok(f)) => f,
            Some(Err(_)) => {
                drop(kill);
                return Err(ApiError::invalid_request("the upload was cut short"));
            }
        };
        let Ok(data) = frame.into_data() else {
            continue;
        };
        if data.is_empty() {
            continue;
        }
        if done {
            // padding after the end marker: read to the body's real end, forward nothing
            deadline = tokio::time::Instant::now() + idle;
            continue;
        }
        fwd.clear();
        let ended = match check.feed(&data, &mut fwd) {
            Ok(e) => e,
            Err(tarcheck::Invalid(why)) => {
                drop(kill);
                return Err(invalid_archive(why));
            }
        };
        if !fwd.is_empty()
            && fault::write_all_async(At::UploadStageWrite, Who::Path(stage), &fwd, |b| {
                stdin.write_all(b)
            })
            .await
            .is_err()
        {
            tar_gone = true; // tar quit early: its own error is the answer, below
            break;
        }
        done = ended;
        // After the write: the time `tar` took is not the client's.
        deadline = tokio::time::Instant::now() + idle;
    }
    if !tar_gone {
        if !check.complete() {
            drop(kill);
            return Err(invalid_archive("it ends before its end-of-archive blocks"));
        }
        // The end marker is ours, so what tar reads is what was checked.
        let _ = fault::write_all_async(At::UploadStageWrite, Who::Path(stage), &[0u8; 1024], |b| {
            stdin.write_all(b)
        })
        .await;
    }
    drop(stdin);
    let status = child.wait().await.map_err(|e| io_error(&e))?;
    let text = stderr.await.unwrap_or_default();
    drop(kill);
    if status.success() {
        // `tar` takes a stream cut between members as a whole one: what it was not handed is missing.
        if tar_gone {
            return Err(internal("tar did not take the whole archive"));
        }
        return Ok(());
    }
    // A checked stream that tar still refuses: the disk, the rights, or a tar the check does not know.
    let e = stderr_error(&text);
    Err(if e.code == "internal_error" {
        invalid_archive(text.lines().next().unwrap_or("tar refused it"))
    } else {
        e
    })
}

enum Planned {
    Steps(Vec<Step>),
    Conflict(String),
}

/// What applying the stage means: the steps, or `409`. Also proves, as the run-as identity, that every directory
/// the steps write into can be written.
async fn decide(
    ctx: &Ctx,
    stage: &Path,
    anchor: &Path,
    rest: &[OsString],
    target: &Path,
) -> Result<Vec<Step>, ApiError> {
    let (stage_p, target_p, absent) = (stage.to_path_buf(), target.to_path_buf(), !rest.is_empty());
    let (anchor_p, rest_p) = (anchor.to_path_buf(), rest.to_vec());
    let planned = tokio::task::spawn_blocking(crate::fault::context::carried_fn(
        move || -> Result<(Planned, BTreeSet<String>), ApiError> {
            let mut steps = Vec::new();
            let mut dirs = BTreeSet::new();
            if absent {
                // A name below the anchor that is already there (a dangling symlink) is not absent.
                let mut at = anchor_p.clone();
                for n in &rest_p {
                    at.push(n);
                    if std::fs::symlink_metadata(&at).is_ok() {
                        return Ok((Planned::Conflict(utf8(&at)?), dirs));
                    }
                }
                // One step per directory that is missing, so a failed apply can say which of them it made.
                let mut dir = anchor_p.clone();
                for n in &rest_p[..rest_p.len() - 1] {
                    dir.push(n);
                    steps.push(Step::Mkdir { path: utf8(&dir)? });
                }
                let (from, to) = (utf8(&stage_p)?, utf8(&target_p)?);
                steps.push(Step::Move { from, to });
            } else {
                match std::fs::symlink_metadata(&target_p) {
                    Ok(m) if m.is_dir() => {
                        if let Some(c) = plan_dir(&stage_p, &target_p, &mut steps, &mut dirs)? {
                            return Ok((Planned::Conflict(c), dirs));
                        }
                    }
                    Ok(_) => return Ok((Planned::Conflict(utf8(&target_p)?), dirs)),
                    Err(e) => return Err(io_error(&e)),
                }
            }
            Ok((Planned::Steps(steps), dirs))
        },
    ))
    .await
    .map_err(internal)??;
    let (planned, dirs) = planned;
    let steps = match planned {
        Planned::Conflict(at) => {
            return Err(ApiError::new(
                409,
                "archive_conflict",
                format!("the archive and the target disagree on whether {at} is a directory"),
            ));
        }
        Planned::Steps(s) => s,
    };
    if !dirs.is_empty() {
        let mut args = vec![
            "-c".to_string(),
            r#"for d; do [ -d "$d" ] && [ -w "$d" ] && [ -x "$d" ] || { echo "permission denied: $d" >&2; exit 1; }; done"#.to_string(),
            "sh".to_string(),
        ];
        args.extend(dirs);
        run(ctx, command(ctx, "sh", &args, Path::new("/"))).await?;
    }
    Ok(steps)
}

/// Compare stage directory `s` with target directory `t`: a step per entry that has to move, or the path of a
/// directory/non-directory disagreement. A directory on both sides is merged; anything else is replaced whole.
fn plan_dir(
    s: &Path,
    t: &Path,
    steps: &mut Vec<Step>,
    dirs: &mut BTreeSet<String>,
) -> Result<Option<String>, ApiError> {
    let mut names: Vec<OsString> = std::fs::read_dir(s)
        .map_err(|e| io_error(&e))?
        .map(|e| e.map(|e| e.file_name()))
        .collect::<Result<_, _>>()
        .map_err(|e| io_error(&e))?;
    names.sort();
    for name in names {
        let (se, te) = (s.join(&name), t.join(&name));
        let sm = std::fs::symlink_metadata(&se).map_err(|e| io_error(&e))?;
        match std::fs::symlink_metadata(&te) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                dirs.insert(utf8(t)?);
                steps.push(Step::Move {
                    from: utf8(&se)?,
                    to: utf8(&te)?,
                });
            }
            Err(e) => return Err(io_error(&e)),
            Ok(tm) => match (sm.is_dir(), tm.is_dir()) {
                (true, true) => {
                    if let Some(c) = plan_dir(&se, &te, steps, dirs)? {
                        return Ok(Some(c));
                    }
                }
                (false, false) => {
                    dirs.insert(utf8(t)?);
                    steps.push(Step::Move {
                        from: utf8(&se)?,
                        to: utf8(&te)?,
                    });
                }
                _ => return Ok(Some(utf8(&te)?)),
            },
        }
    }
    Ok(None)
}

/// With a state directory, nothing is committed that the journal does not hold.
fn unjournaled(e: std::io::Error) -> ApiError {
    match io_error(&e) {
        full if full.status == 507 => full,
        _ => internal(format!("the apply cannot be journaled: {e}")),
    }
}

/// The answer to an apply that ended in an error: the cause, and exactly what is in place. The upload is over.
fn apply_failed(f: Failed) -> ApiError {
    let e = match f.error {
        ApplyError::Step(stderr) => stderr_error(&stderr),
        ApplyError::Spawn(e) => io_error(&e),
    };
    let state = if f.report.applied.is_empty() {
        "none of it is in place"
    } else {
        "part of it is in place"
    };
    let kept = if f.kept {
        "; execd cannot yet retire the record of this upload, so writes under the path are refused \
         (`path_stuck`) until it can; a restart before then applies the rest"
    } else {
        " and the rest will not be applied: upload it again"
    };
    let message = format!(
        "{} while applying the archive: {state} (see `applied` and `not_applied`){kept}",
        e.message
    );
    crate::log_error!("{message}");
    ApiError::new(e.status, e.code, message)
        .with("applied", f.report.applied.into())
        .with("not_applied", f.report.not_applied.into())
}

/// Journal the steps, run them, and retire the stage and the journal.
async fn commit(
    ctx: std::sync::Arc<Ctx>,
    mut up: Upload,
    steps: Vec<Step>,
) -> Result<(), ApiError> {
    let steps = std::sync::Arc::new(steps);
    if let Some(j) = up.journal.clone() {
        let s = steps.clone();
        if let Err(e) = blocking(move || j.commit(&s)).await? {
            up.discard().await;
            return Err(unjournaled(e));
        }
    }
    // The decision is durable. From here only execd's death leaves the apply for the next start.
    let stage = std::mem::take(&mut up.stage);
    let record = up.journal.take().map(|j| j.file().to_path_buf());
    let Some(lock) = up.lock.take() else {
        return Err(internal("the upload lost its lock"));
    };
    fault::point(At::UploadJournaled, Who::Path(&stage)).await;
    journal::finish(&ctx, stage, record, steps, lock)
        .await
        .map_err(apply_failed)
}

#[cfg(test)]
mod tests {
    use super::wrote_it_all;

    #[test]
    fn exit_1_is_a_whole_archive_only_with_gnu_change_warnings() {
        assert!(wrote_it_all(Some(0), ""));
        assert!(wrote_it_all(
            Some(1),
            "tar: ./log: file changed as we read it\n"
        ));
        // Busybox, on a file it may not read.
        assert!(!wrote_it_all(
            Some(1),
            "tar: can't open './secret': Permission denied\ntar: error exit delayed from previous errors\n"
        ));
        assert!(!wrote_it_all(Some(1), ""));
        assert!(!wrote_it_all(Some(2), ""));
        assert!(!wrote_it_all(None, ""));
    }
}
