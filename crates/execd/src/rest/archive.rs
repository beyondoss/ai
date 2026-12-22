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
//! which is committed to the journal ([`journal`]) first: from that record the apply is rolled forward by
//! this request, or by the next start. Any failure before the commit removes the stage and leaves the target as it
//! was, and the lock is held until that is done, so the next write to the path sees the end state.
//!
//! Fault points (debug builds, `EXECD_TEST_FAULT`): `archive_before_commit=<file>` parks the upload after its
//! checks, before the commit, while `<file>` exists; `archive_apply=exit` exits execd (86) once the apply is
//! journaled and its first step has run.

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

use super::pathlock::{self, PathGuard};
use super::{ApiError, Call, Op, Query};
use crate::Ctx;
use crate::http::{Body, Resp};
use crate::proc;
use journal::{CHUNK, Journal, Kill, Step, apply_command, command, remove_stage, run_cmd};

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

/// An I/O error as the file routes' statuses.
fn io_error(e: &std::io::Error) -> ApiError {
    use std::io::ErrorKind::{NotADirectory, NotFound, PermissionDenied, StorageFull};
    // ENOSPC is `StorageFull`; a quota (EDQUOT) is its own errno and the same answer.
    if e.raw_os_error() == Some(nix::errno::Errno::EDQUOT as i32) {
        return ApiError::new(507, "disk_full", "no space left on the device");
    }
    match e.kind() {
        NotFound => ApiError::new(404, "not_found", "no such file or directory"),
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
    if lower.contains("permission denied") || lower.contains("operation not permitted") {
        ApiError::new(403, "permission_denied", "permission denied")
    } else if lower.contains("no such file") {
        ApiError::new(404, "not_found", "no such file or directory")
    } else if lower.contains("no space left") || lower.contains("disk quota exceeded") {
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
/// The end of `tar`'s output (two zero blocks, padded to a 2-block record) plus slack: withheld until `tar`'s
/// exit says the stream is whole.
const HOLD: usize = 2048;

async fn get(call: Call) -> Result<Resp, ApiError> {
    let abs = query_path(&call)?;
    let meta = std::fs::metadata(&abs).map_err(|e| io_error(&e))?;
    let (cwd, what) = if meta.is_dir() {
        (abs, ".".to_string())
    } else {
        match (abs.parent(), abs.file_name().and_then(|n| n.to_str())) {
            (Some(p), Some(n)) => (p.to_path_buf(), n.to_string()),
            _ => return Err(ApiError::invalid_request("this path cannot be archived")),
        }
    };
    let args = ["-b", "2", "-cf", "-", "--"]
        .map(str::to_string)
        .into_iter()
        .chain([what])
        .collect::<Vec<_>>();
    let mut cmd = command(&call.ctx, "tar", &args, &cwd);
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = call
        .ctx
        .cgroups
        .join(None)
        .and_then(|join| proc::spawn(&mut cmd, join))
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
    tokio::spawn(async move {
        let _kill = kill; // the client leaving ends this task, and tar with it
        let mut held = first;
        // Where the bytes already sent leave the stream, so a failure can end it as no tar reads as whole.
        let mut sent = tarcheck::Tracker::default();
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            if held.len() > HOLD {
                let cut = held.len() - HOLD;
                let head = Bytes::copy_from_slice(&held[..cut]);
                held.drain(..cut);
                sent.feed(&head);
                if tx.send(head).await.is_err() {
                    return; // the client left: `child` drops and tar is killed
                }
            }
            match out.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => held.extend_from_slice(&buf[..n]),
                Err(e) => {
                    crate::log_error!("archive read failed: {e}");
                    spoil(&tx, &sent).await;
                    return;
                }
            }
        }
        let status = child.wait().await;
        let text = stderr.await.unwrap_or_default();
        // 0: whole. 1: tar's "a file changed as it was read" warning: the archive is complete and said so.
        match status.map(|s| s.code()) {
            Ok(Some(0 | 1)) => {
                let _ = tx.send(Bytes::from(held)).await;
            }
            other => {
                crate::log_error!("archive get failed status={other:?}: {}", text.trim());
                spoil(&tx, &sent).await;
            }
        }
    });
    let mut resp = Response::new(Body::Stream(rx));
    let h = resp.headers_mut();
    h.insert(CONTENT_TYPE, HeaderValue::from_static("application/x-tar"));
    h.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(resp)
}

/// End a stream that failed after its `200`: at a header boundary with a block no tar reads as a header, anywhere
/// else by stopping, which a tar reads as a member cut short. Either way the client's `tar -x` fails.
async fn spoil(tx: &tokio::sync::mpsc::Sender<Bytes>, sent: &tarcheck::Tracker) {
    if sent.at_header() {
        let _ = tx.send(Bytes::from_static(&POISON)).await;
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

/// One upload's claim on disk: the path's lock, the stage beside the target and the journal. Dropped without
/// [`Upload::finish`] (the request was cancelled), it cleans up, or rolls the apply forward if it was committed,
/// on a thread, and releases the lock last.
struct Upload {
    ctx: std::sync::Arc<Ctx>,
    stage: PathBuf,
    journal: Option<Journal>,
    committed: Option<Vec<Step>>,
    lock: Option<PathGuard>,
    /// In flight until the stage is gone and the apply is done, whoever ends it (RT5).
    held: Option<crate::Held>,
}

impl Upload {
    /// Remove the stage and the journal; the lock goes with `self`.
    async fn discard(&mut self) {
        let stage = self.stage.clone();
        let _ = tokio::task::spawn_blocking(move || remove_stage(&stage)).await;
        if let Some(j) = self.journal.take() {
            j.remove();
        }
        self.committed = None;
        self.stage = PathBuf::new();
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        if self.stage.as_os_str().is_empty() {
            return;
        }
        let (ctx, stage, journal, steps, lock, held) = (
            self.ctx.clone(),
            std::mem::take(&mut self.stage),
            self.journal.take(),
            self.committed.take(),
            self.lock.take(),
            self.held.take(),
        );
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return; // the runtime is gone: the journal (if any) is for the next start
        };
        rt.spawn(async move {
            if let Some(steps) = steps
                && let Err(why) = journal::apply(&ctx, &steps).await
            {
                // Journal and stage stay: the next start rolls it forward.
                crate::log_error!("archive apply failed after the client left: {why}");
                drop(lock);
                drop(held);
                return;
            }
            let _ = tokio::task::spawn_blocking(move || remove_stage(&stage)).await;
            if let Some(j) = journal {
                j.remove();
            }
            drop(lock);
            drop(held);
        });
    }
}

async fn run(ctx: &Ctx, cmd: std::process::Command) -> Result<(), ApiError> {
    run_steps(ctx, cmd).await.map_err(|(e, _)| e)
}

/// [`run`], and on failure whether a step of this command had taken effect before it failed.
async fn run_steps(ctx: &Ctx, cmd: std::process::Command) -> Result<(), (ApiError, bool)> {
    match run_cmd(ctx, cmd).await {
        Ok((st, _)) if st.success() => Ok(()),
        Ok((st, stderr)) => Err((
            stderr_error(&stderr),
            st.code() == Some(journal::EXIT_PARTIAL),
        )),
        Err(e) => Err((io_error(&e), false)),
    }
}

async fn put(mut call: Call) -> Result<Resp, ApiError> {
    let abs = query_path(&call)?;
    // The lock is keyed by the canonical target. What the lock waited behind may have made the path exist, so
    // look again once it is held, and again until the key stands still.
    let (anchor, rest, lock) = loop {
        let (anchor, rest) = split_existing(&abs)?;
        let key = join(&anchor, &rest);
        let lock = pathlock::lock(&key).await;
        let (a2, r2) = split_existing(&abs)?;
        if join(&a2, &r2) == key {
            break (a2, r2, lock);
        }
    };
    let target = join(&anchor, &rest);
    // The stage lives beside the target (or, for a target that does not exist yet, in its deepest directory
    // that does), so the final step is a rename on one filesystem.
    let (stage_parent, base) = if rest.is_empty() {
        let Some(parent) = anchor.parent() else {
            return Err(ApiError::invalid_request(
                "the root cannot be an archive target",
            ));
        };
        (parent.to_path_buf(), anchor.file_name().map(OsString::from))
    } else {
        (anchor.clone(), rest.first().cloned())
    };
    static N: AtomicU64 = AtomicU64::new(0);
    let stage = stage_parent.join(format!(
        ".{}.upload-{}-{}",
        base.as_deref()
            .and_then(|b| b.to_str())
            .unwrap_or("archive"),
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let ctx = call.ctx.clone();
    let journal = Journal::begin(&ctx, &target, &stage);
    let mut up = Upload {
        ctx: ctx.clone(),
        stage: stage.clone(),
        journal,
        committed: None,
        lock: Some(lock),
        held: Some(ctx.hold()),
    };
    // The stage is made by the run-as identity: that is also the check that it may write here.
    if let Err(e) = run(
        &ctx,
        command(&ctx, "mkdir", &["--".into(), utf8(&stage)?], Path::new("/")),
    )
    .await
    {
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
            crate::fault::park("archive_before_commit").await;
            commit(&ctx, &mut up, steps).await?;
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
    let mut child = ctx
        .cgroups
        .join(None)
        .and_then(|join| proc::spawn(&mut cmd, join))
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
    loop {
        let frame = match call.body.frame().await {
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
        if done {
            continue; // padding after the end marker: read to the body's real end, forward nothing
        }
        fwd.clear();
        let ended = match check.feed(&data, &mut fwd) {
            Ok(e) => e,
            Err(tarcheck::Invalid(why)) => {
                drop(kill);
                return Err(invalid_archive(why));
            }
        };
        if !fwd.is_empty() && stdin.write_all(&fwd).await.is_err() {
            tar_gone = true; // tar quit early: its own error is the answer, below
            break;
        }
        done = ended;
    }
    if !tar_gone {
        if !check.complete() {
            drop(kill);
            return Err(invalid_archive("it ends inside a member"));
        }
        // The end marker is ours, so what tar reads is what was checked.
        let _ = stdin.write_all(&[0u8; 1024]).await;
    }
    drop(stdin);
    let status = child.wait().await.map_err(|e| io_error(&e))?;
    let text = stderr.await.unwrap_or_default();
    drop(kill);
    if status.success() {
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
    let planned =
        tokio::task::spawn_blocking(move || -> Result<(Planned, BTreeSet<String>), ApiError> {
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
                let (from, to) = (utf8(&stage_p)?, utf8(&target_p)?);
                if let Some(parent) = target_p.parent() {
                    steps.push(Step::Mkdir {
                        path: utf8(parent)?,
                    });
                }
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
        })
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

/// A full disk while the apply runs. When a step took effect (`ran`) the target is NOT unchanged; with a journal
/// the next start finishes the apply (roll-forward), without one what ran stays. When no step ran the target is
/// as it was, and a journal still applies the whole archive at the next start.
fn apply_disk_full(journaled: bool, ran: bool) -> ApiError {
    let state = if ran {
        "part of it is in place and"
    } else {
        "none of it is in place and"
    };
    let rest = match (journaled, ran) {
        (true, true) => "the rest is applied when execd next starts",
        (true, false) => "it is applied when execd next starts",
        (false, true) => "the rest is not applied",
        (false, false) => "it is not applied",
    };
    ApiError::new(
        507,
        "disk_full",
        format!("no space left on the device while applying the archive: {state} {rest}"),
    )
}

/// Journal the steps, run them, and remove the stage and the journal.
async fn commit(ctx: &Ctx, up: &mut Upload, steps: Vec<Step>) -> Result<(), ApiError> {
    if let Some(j) = &up.journal
        && let Err(e) = j.commit(&steps)
    {
        let e = match io_error(&e) {
            full if full.status == 507 => full,
            _ => internal(format!("the apply cannot be journaled: {e}")),
        };
        up.discard().await;
        return Err(e);
    }
    up.committed = Some(steps.clone());
    if crate::fault::at("archive_apply").is_some_and(|v| v == "exit")
        && let Some(first) = steps.first()
    {
        run(ctx, apply_command(ctx, std::slice::from_ref(first))).await?;
        crate::log_error!("fault archive_apply=exit: exiting after the first step");
        std::process::exit(86);
    }
    let mut ran = false;
    for chunk in steps.chunks(CHUNK) {
        if let Err((e, ran_here)) = run_steps(ctx, apply_command(ctx, chunk)).await {
            ran |= ran_here;
            // Part of the apply may have run. The journal stays, so the next start finishes it, and this says so.
            crate::log_error!("archive apply failed, left for roll-forward: {}", e.message);
            let finished_at_restart = up.journal.is_some();
            up.stage = PathBuf::new();
            up.journal = None;
            up.committed = None;
            return Err(if e.status == 507 {
                apply_disk_full(finished_at_restart, ran)
            } else {
                e
            });
        }
        ran = true;
    }
    let stage = up.stage.clone();
    let _ = tokio::task::spawn_blocking(move || remove_stage(&stage)).await;
    if let Some(j) = up.journal.take() {
        j.remove();
    }
    up.committed = None;
    up.stage = PathBuf::new();
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    /// "Part of it is in place" is said only when a step took effect; a full disk at the first step leaves the
    /// target as it was.
    #[test]
    fn a_full_disk_says_partial_only_when_a_step_ran() {
        for journaled in [true, false] {
            let ran = apply_disk_full(journaled, true);
            let none = apply_disk_full(journaled, false);
            assert_eq!((ran.status, none.status), (507, 507));
            assert!(
                ran.message.contains("part of it is in place"),
                "{}",
                ran.message
            );
            assert!(!none.message.contains("part of it"), "{}", none.message);
            assert!(
                none.message.contains("none of it is in place"),
                "{}",
                none.message
            );
        }
    }
}
