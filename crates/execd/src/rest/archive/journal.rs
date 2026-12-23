//! The apply journal (K5): what makes an archive's apply roll forward after a crash.
//!
//! One file per upload in `<state dir>/archive/`, written before the upload's first byte is staged (so a crash
//! mid-upload leaves a record to clean the stage by) and rewritten, atomically and durably, with the apply's list
//! of steps once the archive is staged and checked. A journal with steps is a decision: a crash from there on is
//! rolled forward by [`recover`] on the next start. **Only a crash**: an apply that ends, applied or in an error,
//! is over, and [`retire`] renames its stage away before anything else happens, which is what makes the record
//! inert even if it cannot be removed ([`crate::file_kernel::archive_replays`]). A journal without steps only
//! says "remove this stage". With a state directory, an upload that cannot be journaled is refused. Without one
//! there is no journal: a crash mid-apply then leaves the apply as far as it got (the jobs ledger has the same
//! optional home).
//!
//! The steps are idempotent: `Mkdir` is `mkdir -p`, and `Move` skips a source that is already gone (it was moved
//! before the crash). They run as the run-as identity, through the same helper commands run through.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::PathGuard;
use crate::Ctx;
use crate::fault::{self, At, Who};
use crate::proc::{self, Pg};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(super) enum Step {
    Mkdir { path: String },
    Move { from: String, to: String },
}

#[derive(Serialize, Deserialize)]
struct Record {
    /// The upload's path lock: held again while a restart finishes the upload.
    lock: PathBuf,
    stage: PathBuf,
    steps: Option<Vec<Step>>,
}

#[derive(Clone)]
pub(super) struct Journal {
    file: PathBuf,
    lock: PathBuf,
    stage: PathBuf,
}

fn dir(state: &Path) -> PathBuf {
    state.join("archive")
}

impl Journal {
    /// Record that `stage` exists. `Ok(None)` without a state directory; `Err` when the record cannot be written,
    /// and then there is no upload: nothing is ever committed without its journal. Blocks.
    pub(super) fn begin(
        state: Option<&Path>,
        lock: &Path,
        stage: &Path,
    ) -> std::io::Result<Option<Self>> {
        static N: AtomicU64 = AtomicU64::new(0);
        let Some(state) = state else { return Ok(None) };
        let dir = dir(state);
        let file = dir.join(format!(
            "{}-{}-{}.json",
            std::process::id(),
            nanos(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let j = Self {
            file,
            lock: lock.to_path_buf(),
            stage: stage.to_path_buf(),
        };
        fault::io(At::UploadMkdir, Who::Path(&dir), || {
            std::fs::create_dir_all(&dir)
        })
        .and_then(|()| j.write(None, false))?;
        Ok(Some(j))
    }

    pub(super) fn file(&self) -> &Path {
        &self.file
    }

    /// The decision: from here an apply that execd dies in is rolled forward. Blocks.
    pub(super) fn commit(&self, steps: &[Step]) -> std::io::Result<()> {
        self.write(Some(steps.to_vec()), true)
    }

    fn write(&self, steps: Option<Vec<Step>>, durable: bool) -> std::io::Result<()> {
        use std::io::Write as _;
        let body = serde_json::to_vec(&Record {
            lock: self.lock.clone(),
            stage: self.stage.clone(),
            steps,
        })
        .map_err(std::io::Error::other)?;
        let tmp = self.file.with_extension("tmp");
        let mut f = fault::io(At::UploadCreate, Who::Path(&tmp), || {
            std::fs::File::create(&tmp)
        })?;
        fault::write_all(At::UploadWrite, Who::Path(&tmp), &body, |b| f.write_all(b))?;
        if durable {
            fault::sync(At::Fsync, Who::Path(&tmp), &f, || f.sync_all())?;
        }
        fault::io(At::UploadRename, Who::Path(&tmp), || {
            std::fs::rename(&tmp, &self.file)
        })?;
        if durable && let Some(parent) = self.file.parent() {
            // The record's name, and the journals' directory's own in the state directory.
            crate::durable::dir(parent)?;
            parent.parent().map_or(Ok(()), crate::durable::dir)?;
        }
        Ok(())
    }
}

pub(super) fn nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}

/// The name a stage is renamed to once its upload is over.
fn retired(stage: &Path) -> PathBuf {
    let mut s = stage.as_os_str().to_owned();
    s.push(".done");
    s.into()
}

/// Whether a path is certainly gone.
fn gone(p: &Path) -> bool {
    matches!(std::fs::symlink_metadata(p), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
}

/// What [`retire`] could not do.
pub(super) struct Retired {
    /// A restart, after a death of execd or of the machine, could still run it, so the path's lock must not be
    /// released (nothing may be written that the replay would undo).
    pub replayable: bool,
}

/// End an upload, however it went: rename its stage away (from here its record replays nothing), remove it, and
/// remove the record. A crash at any point leaves nothing a restart would run, and what is left it cleans. Where the
/// rename failed, or could not be synced, the record's removal is synced instead
/// ([`crate::file_kernel::archive_over`]); where the rename failed the record also goes before the stage. Blocks.
pub(super) fn retire(stage: &Path, record: Option<&Path>) -> Retired {
    use std::io::ErrorKind::NotFound;
    let done = retired(stage);
    // `renamed`: by this call. A stage already gone proves nothing of the earlier rename's sync.
    let (renamed, gone_now) = match fault::io(At::UploadStageRename, Who::Path(stage), || {
        std::fs::rename(stage, &done)
    }) {
        Ok(()) => (true, true),
        Err(e) if e.kind() == NotFound => (false, true),
        Err(e) => {
            crate::log_error!(
                "archive stage cannot be renamed stage={}: {e}",
                stage.display()
            );
            (false, false)
        }
    };
    // Durable before the answer goes out: the record must not outlive a stage that comes back.
    let rename_synced = renamed
        && stage.parent().is_some_and(|parent| {
            crate::durable::dir(parent)
                .map_err(|e| crate::log_error!("archive stage parent cannot be synced: {e}"))
                .is_ok()
        });
    if gone_now {
        fault::point_blocking(At::UploadStageRetired, Who::Path(stage));
        remove_stage(&done);
    }
    let record_gone = record.is_none_or(|file| {
        let removed = fault::io(At::UploadRecordRemove, Who::Path(file), || {
            std::fs::remove_file(file)
        });
        match removed {
            Ok(()) => true,
            Err(e) if e.kind() == NotFound => true,
            Err(e) => {
                crate::log_error!(
                    "archive journal cannot be removed file={}: {e}",
                    file.display()
                );
                false
            }
        }
    });
    let removal_synced = record_gone
        && crate::file_kernel::archive_syncs_removal(renamed, rename_synced)
        && record.and_then(Path::parent).is_none_or(|dir| {
            crate::durable::dir(dir)
                .map_err(|e| crate::log_error!("archive journals cannot be synced: {e}"))
                .is_ok()
        });
    let over = record.is_none()
        || crate::file_kernel::archive_over(renamed, rename_synced, record_gone, removal_synced);
    if !gone_now && record_gone {
        remove_stage(stage);
    }
    fault::point_blocking(At::UploadRetired, Who::Path(stage));
    Retired { replayable: !over }
}

/// Where in the target a step writes.
fn lands(s: &Step) -> &str {
    match s {
        Step::Mkdir { path } => path,
        Step::Move { to, .. } => to,
    }
}

/// Whether a step's effect is in place, read from the disk (the stage must still be there).
fn in_place(s: &Step) -> bool {
    match s {
        Step::Mkdir { path } => Path::new(path).is_dir(),
        Step::Move { from, to } => gone(Path::new(from)) && !gone(Path::new(to)),
    }
}

/// What is in place of an apply that failed: the paths written and the paths not, each in the order of the steps
/// (the first of `not_applied` is the one that failed).
#[derive(Debug, Default)]
pub(super) struct Report {
    pub applied: Vec<String>,
    pub not_applied: Vec<String>,
}

fn report(steps: &[Step]) -> Report {
    let mut r = Report::default();
    for s in steps {
        let to = lands(s).to_string();
        if in_place(s) {
            r.applied.push(to);
        } else {
            r.not_applied.push(to);
        }
    }
    r
}

/// How an apply ended in an error.
pub(super) enum ApplyError {
    /// A step failed; the shell's stderr.
    Step(String),
    /// The shell could not be run.
    Spawn(std::io::Error),
}

/// An apply that ended in an error, with what it left.
pub(super) struct Failed {
    pub error: ApplyError,
    pub report: Report,
    /// The upload could not be retired yet: its path is still locked, and until it is a restart runs it.
    pub kept: bool,
}

/// Run `steps` and end the upload: applied or not, its stage and record go and the lock is released. A failed apply
/// is **over**: nothing runs the rest later.
pub(super) async fn finish(
    ctx: &Ctx,
    stage: PathBuf,
    record: Option<PathBuf>,
    steps: std::sync::Arc<Vec<Step>>,
    lock: PathGuard,
) -> Result<(), Failed> {
    fault::point(At::UploadApplyBegun, Who::Path(&stage)).await;
    let failed = apply(ctx, &steps).await.err();
    if failed.is_some() {
        fault::point(At::UploadFailed, Who::Path(&stage)).await;
    }
    let broke = failed.is_some();
    // The bug the simulator must find: a failed apply stays on record, and a restart runs it over
    // whatever was written since.
    if cfg!(feature = "mut_upload_failed_kept") && broke {
        drop(lock);
        return Err(Failed {
            error: failed.unwrap_or(ApplyError::Step(String::new())),
            report: report(&steps),
            kept: false,
        });
    }
    let ended = tokio::task::spawn_blocking(crate::fault::context::carried_fn(move || {
        // Read while the stage is there: it is the evidence.
        let report = broke.then(|| report(&steps));
        let r = retire(&stage, record.as_deref());
        release(lock, &r, stage, record);
        (report.unwrap_or_default(), r)
    }))
    .await;
    // A cleanup that panicked: nothing is known to be retired.
    let (report, retired) = ended.unwrap_or_else(|e| {
        crate::log_error!("archive cleanup did not run: {e}");
        (Report::default(), Retired { replayable: true })
    });
    match failed {
        None => Ok(()),
        Some(error) => Err(Failed {
            error,
            report,
            kept: retired.replayable,
        }),
    }
}

/// Release the path's lock, unless a restart would still run this upload: then the path stays locked, refusing
/// whoever would wait for it, while a task goes on retiring the upload. Called in the runtime or on its pool.
pub(super) fn release(lock: PathGuard, r: &Retired, stage: PathBuf, record: Option<PathBuf>) {
    if !r.replayable {
        return;
    }
    crate::log_error!(
        "archive upload cannot be retired: its path refuses writes until it can be stage={}",
        stage.display()
    );
    lock.stick();
    tokio::spawn(async move {
        let mut wait = Duration::from_secs(1);
        loop {
            tokio::time::sleep(wait).await;
            let (stage, record) = (stage.clone(), record.clone());
            let retired =
                tokio::task::spawn_blocking(crate::fault::context::carried_fn(move || {
                    retire(&stage, record.as_deref())
                }))
                .await;
            if retired.is_ok_and(|r| !r.replayable) {
                break;
            }
            wait = (wait * 2).min(RETIRE_WAIT_MAX);
        }
        crate::log_warn!("archive upload retired at last: its path is unlocked");
        drop(lock);
    });
}

/// The longest wait between tries to retire an upload.
const RETIRE_WAIT_MAX: Duration = Duration::from_secs(60);

/// The arguments of the `sh` that applies `steps`: one `sh` over a chunk, its arguments the steps. It stops at
/// the first step that fails.
pub(super) fn apply_args(steps: &[Step]) -> Vec<String> {
    const SCRIPT: &str = r#"while [ "$#" -gt 0 ]; do
  case "$1" in
    m) mkdir -p -- "$2" || exit 1; shift 2;;
    v) if [ -e "$2" ] || [ -L "$2" ]; then mv -T -- "$2" "$3" || exit 1; fi; shift 3;;
    *) exit 2;;
  esac
done"#;
    let mut args = vec!["-c".to_string(), SCRIPT.to_string(), "sh".to_string()];
    for s in steps {
        match s {
            Step::Mkdir { path } => args.extend(["m".to_string(), path.clone()]),
            Step::Move { from, to } => args.extend(["v".to_string(), from.clone(), to.clone()]),
        }
    }
    args
}

/// The command that runs `steps` as the run-as identity.
pub(super) fn apply_command(ctx: &Ctx, steps: &[Step]) -> std::process::Command {
    command(ctx, "sh", &apply_args(steps), Path::new("/"))
}

/// A command as the run-as identity (execd's own when there is none), from `cwd`.
pub(super) fn command(
    ctx: &Ctx,
    program: &str,
    args: &[String],
    cwd: &Path,
) -> std::process::Command {
    command_as(ctx.opts.run_as.as_ref(), program, args, cwd)
}

fn command_as(
    run_as: Option<&crate::runas::RunAs>,
    program: &str,
    args: &[String],
    cwd: &Path,
) -> std::process::Command {
    let mut c = match run_as {
        Some(r) => r.wrap(program, args, cwd),
        None => {
            let mut c = std::process::Command::new(program);
            c.args(args).current_dir(cwd);
            c
        }
    };
    // `stderr_error` reads these commands' messages: the C locale keeps them English. The run-as helper
    // (`runas.rs`, `/proc/self/exe`) never clears its environment, so the final command inherits this.
    c.env("LC_ALL", "C");
    c
}

/// Steps per `sh`: far under the kernel's argument limit.
pub(super) const CHUNK: usize = 500;

/// Kills a spawned command's whole group when dropped: the request that owns it was cancelled.
pub(super) struct Kill(pub Pg);

impl Drop for Kill {
    fn drop(&mut self) {
        proc::kill_group(self.0);
    }
}

/// Run `cmd` to its end (stdin closed, stdout dropped): whether it succeeded, and the head of its stderr. Spawned
/// the way every command is, so execd's reaper, which collects every child, gives it its status.
pub(super) async fn run_cmd(
    ctx: &Ctx,
    mut cmd: std::process::Command,
) -> std::io::Result<(std::process::ExitStatus, String)> {
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());
    let mut p = proc::spawn(&mut cmd, ctx.cgroups.join(None)?).await?;
    let _kill = Kill(p.pg());
    let err = p.stderr.take();
    let text = async {
        match err {
            Some(e) => super::read_capped(e).await,
            None => String::new(),
        }
    };
    let (status, text) = tokio::join!(p.wait(), text);
    Ok((status?, text))
}

/// Run `steps` to completion, or to the first that fails.
pub(super) async fn apply(ctx: &Ctx, steps: &[Step]) -> Result<(), ApplyError> {
    let run = fault::knob(At::UploadChunk, Who::Execd)
        .and_then(|n| n.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(CHUNK);
    for chunk in steps.chunks(run) {
        fault::point(At::UploadStep, Who::Execd).await;
        fault::io(At::UploadApply, Who::Execd, || Ok::<_, std::io::Error>(()))
            .map_err(ApplyError::Spawn)?;
        match run_cmd(ctx, apply_command(ctx, chunk)).await {
            Ok((st, _)) if st.success() => {}
            Ok((_, why)) => return Err(ApplyError::Step(why)),
            Err(e) => return Err(ApplyError::Spawn(e)),
        }
    }
    Ok(())
}

/// Finish what a crashed execd left: roll forward every journal whose apply was interrupted, clean the stage of
/// every other. The path of each is locked from here, before the first request, and unlocked as its upload is
/// finished, so a request for that path waits for the end state. A roll-forward that fails is over like any failed
/// apply: it is logged with what it left, and not tried again.
pub(crate) fn recover(ctx: &std::sync::Arc<Ctx>) {
    let Some(state) = ctx.opts.state_dir.as_deref() else {
        return;
    };
    let entries = match std::fs::read_dir(dir(state)) {
        Ok(entries) => entries,
        // No upload was ever journalled.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
        Err(e) => {
            crate::log_error!("archive journals unreadable; unfinished uploads stay so: {e}");
            return;
        }
    };
    for e in entries.flatten() {
        let file = e.path();
        match file.extension().and_then(|x| x.to_str()) {
            Some("tmp") => {
                forget(&file);
                continue;
            }
            Some("json") => {}
            _ => continue,
        }
        let record: Record = match std::fs::read(&file)
            .map_err(|e| e.to_string())
            .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))
        {
            Ok(r) => r,
            Err(e) => {
                crate::log_error!("archive journal unreadable file={}: {e}", file.display());
                continue;
            }
        };
        let held = super::pathlock::hold(&record.lock);
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let probe = record.stage.clone();
            let present =
                tokio::task::spawn_blocking(crate::fault::context::carried_fn(move || {
                    !gone(&probe)
                }))
                .await
                .unwrap_or(true);
            let steps = record.steps.unwrap_or_default();
            // The bug the simulator must find: a restart does not finish an apply that was cut short.
            let present = present && !cfg!(feature = "mut_upload_crash_forgotten");
            let steps = if crate::file_kernel::archive_replays(!steps.is_empty(), present) {
                crate::log_warn!(
                    "archive apply rolled forward steps={} stage={}",
                    steps.len(),
                    record.stage.display()
                );
                steps
            } else {
                Vec::new()
            };
            if let Err(f) = finish(&ctx, record.stage, Some(file), steps.into(), held).await {
                let why = match f.error {
                    ApplyError::Step(s) => s.trim().to_string(),
                    ApplyError::Spawn(e) => format!("cannot run the apply: {e}"),
                };
                crate::log_error!(
                    "archive roll-forward failed and is over applied={:?} not_applied={:?}: {why}",
                    f.report.applied,
                    f.report.not_applied
                );
            }
        });
    }
}

/// Remove a journal's file. One that stays is read again at every start, so it is said.
fn forget(file: &Path) {
    match fault::io(At::UploadRecordRemove, Who::Path(file), || {
        std::fs::remove_file(file)
    }) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => crate::log_error!(
            "archive journal could not be removed file={}: {e}",
            file.display()
        ),
    }
}

/// Remove a stage directory, tolerating a writer that is still dying (a killed `tar` can add an entry as the
/// removal passes it).
pub(super) fn remove_stage(stage: &Path) {
    for _ in 0..200 {
        match fault::io(At::UploadStageRemove, Who::Path(stage), || {
            crate::rmtree::remove_dir_all(stage)
        }) {
            Ok(()) => return,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            Err(_) => std::thread::sleep(std::time::Duration::from_millis(10)),
        }
    }
    crate::log_error!(
        "archive stage could not be removed stage={}",
        stage.display()
    );
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn run_sh(steps: &[Step]) -> Option<i32> {
        std::process::Command::new("sh")
            .args(apply_args(steps))
            .status()
            .unwrap()
            .code()
    }

    /// The apply stops at the first step that fails, and the report says which paths are in place.
    #[test]
    fn a_failed_apply_stops_there_and_the_report_says_what_is_in_place() {
        let d = tempfile::tempdir().unwrap();
        let at = |n: &str| d.path().join(n).to_str().unwrap().to_string();
        std::fs::write(at("file"), b"x").unwrap();
        std::fs::write(at("s1"), b"1").unwrap();
        std::fs::write(at("s2"), b"2").unwrap();
        let steps = [
            Step::Mkdir { path: at("ok") },
            Step::Move {
                from: at("s1"),
                to: at("ok/a"),
            },
            Step::Mkdir {
                path: at("file/no"),
            },
            Step::Move {
                from: at("s2"),
                to: at("ok/b"),
            },
        ];
        assert_eq!(run_sh(&steps), Some(1));
        let r = report(&steps);
        assert_eq!(r.applied, [at("ok"), at("ok/a")]);
        assert_eq!(r.not_applied, [at("file/no"), at("ok/b")]);
    }

    /// Every command the archive runs sees the C locale, with or without the run-as helper in front of it:
    /// the helper keeps its environment (`runas::helper` execs with `envs`, never `env_clear`).
    #[test]
    fn a_command_carries_lc_all_c_with_and_without_run_as() {
        let lc = |c: &std::process::Command| {
            c.get_envs()
                .find(|(k, _)| *k == "LC_ALL")
                .and_then(|(_, v)| v.map(|v| v.to_os_string()))
        };
        let args = vec!["x".to_string()];
        let plain = command_as(None, "tar", &args, Path::new("/"));
        assert_eq!(lc(&plain), Some("C".into()));
        let ra = crate::runas::RunAs {
            uid: 65534,
            gid: 65534,
            groups: vec![65534],
        };
        let wrapped = command_as(Some(&ra), "tar", &args, Path::new("/"));
        assert_eq!(lc(&wrapped), Some("C".into()));
    }
}
