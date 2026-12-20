//! The apply journal (K5): what makes an archive's apply roll forward after a crash.
//!
//! One file per upload in `<state dir>/archive/`, written before the upload's first byte is staged (so a crash
//! mid-upload leaves a record to clean the stage by) and rewritten, atomically and durably, with the apply's list
//! of steps once the archive is staged and checked. A journal with steps is a decision: the steps are applied
//! (live, or by [`recover`] on the next start) until none is left to apply, then the stage and the journal go.
//! A journal without steps only says "remove this stage". Without a state directory there is no journal: a crash
//! mid-apply then leaves the apply as far as it got (the jobs ledger has the same optional home).
//!
//! The steps are idempotent: `Mkdir` is `mkdir -p`, and `Move` skips a source that is already gone (it was moved
//! before the crash). They run as the run-as identity, through the same helper commands run through.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::Ctx;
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

pub(super) struct Journal {
    file: PathBuf,
    lock: PathBuf,
    stage: PathBuf,
}

fn dir(state: &Path) -> PathBuf {
    state.join("archive")
}

impl Journal {
    /// Record that `stage` exists. `None` without a state directory, or when the record cannot be written
    /// (logged: the upload goes on without a crash record rather than fail for a missing nicety).
    pub(super) fn begin(ctx: &Ctx, lock: &Path, stage: &Path) -> Option<Self> {
        static N: AtomicU64 = AtomicU64::new(0);
        let dir = dir(ctx.opts.state_dir.as_deref()?);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let file = dir.join(format!(
            "{}-{nanos}-{}.json",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let j = Self {
            file,
            lock: lock.to_path_buf(),
            stage: stage.to_path_buf(),
        };
        match std::fs::create_dir_all(&dir).and_then(|()| j.write(None, false)) {
            Ok(()) => Some(j),
            Err(e) => {
                crate::log_error!(
                    "archive journal cannot be written dir={}: {e}",
                    dir.display()
                );
                None
            }
        }
    }

    /// The decision: from here the apply rolls forward, however execd ends.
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
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&body)?;
        if durable {
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.file)?;
        if durable && let Some(parent) = self.file.parent() {
            std::fs::File::open(parent)?.sync_all()?;
        }
        Ok(())
    }

    /// The upload is over, applied or abandoned: drop the record.
    pub(super) fn remove(&self) {
        let _ = std::fs::remove_file(&self.file);
    }
}

/// The command that runs `steps` as the run-as identity: one `sh` over a chunk, its arguments the steps.
pub(super) fn apply_command(ctx: &Ctx, steps: &[Step]) -> std::process::Command {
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
    command(ctx, "sh", &args, Path::new("/"))
}

/// A command as the run-as identity (execd's own when there is none), from `cwd`.
pub(super) fn command(
    ctx: &Ctx,
    program: &str,
    args: &[String],
    cwd: &Path,
) -> std::process::Command {
    let mut c = match &ctx.opts.run_as {
        Some(r) => r.wrap(program, args, cwd),
        None => {
            let mut c = std::process::Command::new(program);
            c.args(args).current_dir(cwd);
            c
        }
    };
    // `stderr_error` reads these commands' messages: the C locale keeps them English.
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
pub(super) async fn run_cmd(mut cmd: std::process::Command) -> std::io::Result<(bool, String)> {
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());
    let mut p = proc::spawn(&mut cmd)?;
    let _kill = Kill(p.pg());
    let err = p.stderr.take();
    let text = async {
        match err {
            Some(e) => super::read_capped(e).await,
            None => String::new(),
        }
    };
    let (status, text) = tokio::join!(p.wait(), text);
    Ok((status?.success(), text))
}

/// Run `steps` to completion.
pub(super) async fn apply(ctx: &Ctx, steps: &[Step]) -> Result<(), String> {
    for chunk in steps.chunks(CHUNK) {
        match run_cmd(apply_command(ctx, chunk)).await {
            Ok((true, _)) => {}
            Ok((false, why)) => return Err(why.trim().to_string()),
            Err(e) => return Err(format!("cannot run the apply: {e}")),
        }
    }
    Ok(())
}

/// Finish what a crashed execd left: roll forward every journal that holds steps, clean the stage of every one
/// that does not. The path of each is locked from here, before the first request, and unlocked as its upload is
/// finished, so a request for that path waits for the end state.
pub(crate) fn recover(ctx: &std::sync::Arc<Ctx>) {
    let Some(state) = ctx.opts.state_dir.as_deref() else {
        return;
    };
    let Ok(entries) = std::fs::read_dir(dir(state)) else {
        return;
    };
    for e in entries.flatten() {
        let file = e.path();
        match file.extension().and_then(|x| x.to_str()) {
            Some("tmp") => {
                let _ = std::fs::remove_file(&file);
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
            if let Some(steps) = &record.steps {
                crate::log_warn!(
                    "archive apply rolled forward steps={} stage={}",
                    steps.len(),
                    record.stage.display()
                );
                if let Err(why) = apply(&ctx, steps).await {
                    // Kept: the next start tries again, and the failure is loud now.
                    crate::log_error!("archive roll-forward failed file={}: {why}", file.display());
                    return;
                }
            }
            let stage = record.stage.clone();
            let _ = tokio::task::spawn_blocking(move || remove_stage(&stage)).await;
            let _ = std::fs::remove_file(&file);
            drop(held);
        });
    }
}

/// Remove a stage directory, tolerating a writer that is still dying (a killed `tar` can add an entry as the
/// removal passes it).
pub(super) fn remove_stage(stage: &Path) {
    for _ in 0..200 {
        match std::fs::remove_dir_all(stage) {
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
