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
        forget(&self.file);
    }
}

/// The exit status of the apply script when a step failed after something of this run had taken effect (an
/// earlier step, or the directories a failed `mkdir -p` made before it ran out): the target is no longer as it
/// was. A failure with nothing made exits 1.
pub(super) const EXIT_PARTIAL: i32 = 3;

/// The arguments of the `sh` that applies `steps`: one `sh` over a chunk, its arguments the steps.
pub(super) fn apply_args(steps: &[Step]) -> Vec<String> {
    const SCRIPT: &str = r#"n=0
fail() { if [ "$n" -gt 0 ]; then exit 3; fi; exit 1; }
while [ "$#" -gt 0 ]; do
  case "$1" in
    m) t=; p=$2
       while [ -n "$p" ] && [ ! -e "$p" ] && [ ! -L "$p" ]; do t=$p; p=${p%/*}; done
       mkdir -p -- "$2" || { if [ -n "$t" ] && [ -e "$t" ]; then n=1; fi; fail; }
       n=1; shift 2;;
    v) if [ -e "$2" ] || [ -L "$2" ]; then mv -T -- "$2" "$3" || fail; n=1; fi; shift 3;;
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
    let mut p = proc::spawn(&mut cmd, ctx.cgroups.join(None)?)?;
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

/// Run `steps` to completion.
pub(super) async fn apply(ctx: &Ctx, steps: &[Step]) -> Result<(), String> {
    for chunk in steps.chunks(CHUNK) {
        match run_cmd(ctx, apply_command(ctx, chunk)).await {
            Ok((st, _)) if st.success() => {}
            Ok((_, why)) => return Err(why.trim().to_string()),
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
            forget(&file);
            drop(held);
        });
    }
}

/// Remove a journal's file. One that stays is read again at every start, so it is said.
fn forget(file: &Path) {
    match std::fs::remove_file(file) {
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
        match crate::rmtree::remove_dir_all(stage) {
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

    /// A failure at the first step exits 1 (nothing ran); one after a step took effect exits `EXIT_PARTIAL`.
    #[test]
    fn the_apply_script_says_whether_a_step_ran_before_it_failed() {
        let d = tempfile::tempdir().unwrap();
        let file = d.path().join("file");
        std::fs::write(&file, b"x").unwrap();
        let bad = |n: &str| Step::Mkdir {
            path: file.join(n).to_str().unwrap().to_string(),
        };
        let good = Step::Mkdir {
            path: d.path().join("ok/dir").to_str().unwrap().to_string(),
        };
        assert_eq!(run_sh(&[bad("a")]), Some(1));
        assert_eq!(run_sh(&[good.clone(), bad("b")]), Some(EXIT_PARTIAL));
        assert_eq!(run_sh(&[good]), Some(0));
        assert!(d.path().join("ok/dir").is_dir());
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
