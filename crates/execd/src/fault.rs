//! Fault injection for the tests of a keyed start's claim (K10, K11), read in this one place.
//!
//! `EXECD_TEST_FAULT` names a file; while the file exists, each line `point=what` makes that point fail as
//! `what` says, and removing the file clears the fault, so a test can retry once it has cleared. Only a build with
//! `debug_assertions` reads the variable: a release build (what ships) has no knob.
//!
//! Points: `claim_save=full` (the claim's write fails with a full disk), `claim_save=eio` (it fails otherwise),
//! `after_spawn=exit` (execd exits between the spawn and the group's save, leaving the job's process running with
//! only its intent on disk), `attach_after_decide=<file>` ([`park`]: an attach that has chosen its offset and
//! registered its stream waits until the file goes), `attach_before_decide=<file>` (an attach that has looked its job
//! up waits before it locks it), `sweep_after_save=exit` (the retention exits between its ledger write and its
//! unlinks), `ledger_slow=<ms>` (every write of the jobs ledger costs this long, the way a slow disk does),
//! `ledger_append_crash=<n>` (the next ledger record reaches the log's file only down to its `n`th byte, and the
//! process exits: the torn tail a crash in the middle of an append leaves), `ledger_fold=1` (the next write of the
//! ledger is a fold, however small the log: what a test that must reach the fold's steps needs),
//! `start_before_spawn=<file>` ([`park`]: a start that has claimed its row waits before it spawns the process),
//! `supervise_before_release=<file>` ([`park`]: a job's supervisor that has recorded the end waits before it leaves the
//! group set), `archive_before_commit=<file>` ([`park`]: an archive upload that is staged and checked waits, holding its
//! path's lock, until the file goes), `archive_apply=exit` (execd exits, status 86, once an archive's apply is journaled
//! and its first step has run), `archive_before_apply=<file>` ([`park`]: a committed upload waits),
//! `archive_failed=exit` (exits once an archive's apply step has failed, before anything is retired),
//! `archive_retire=exit` (exits once a finished upload's stage is renamed away, before its record is removed),
//! `archive_stage_retire=fail` and `archive_record_remove=fail` (that rename, that removal fails), `lock_wait=<file>`
//! (a request that has to wait for a path lock appends the path to the file once it is waiting), `body_idle=<ms>` (a
//! write, upload or download whose body makes no progress for this long, not the minute it really is, is cut off) and
//! `ledger_fold_crash=exit` (the fold's table is renamed and the process exits before its
//! log is: the crash between
//! the two files), `patch_after_apply=<file>` and `kill_before_answer=<file>` ([`park`]: a `PATCH`'s change is applied, or a
//! `kill`'s processes are gone, and the answer is not yet made: the id can be removed and started again meanwhile) and
//! `journal_before_record=<file>` ([`park_blocking`]: a tail's batch that has pushed a chunk's bytes into the ring waits before it
//! writes the job's journal), `chunk_before_write=<file>` and `chunk_before_read=<file>` ([`park_blocking`]: a chunk's write, or a
//! read of one, waits), `journal_write=short|full` (an append lands half its record and fails; with `full` no whole rewrite
//! succeeds either), `output_thread=fail` (no thread can be made to write or sync a job's output),
//! `output_sync=<file>` ([`park_blocking`]: an ended job's output sync waits before it starts),
//! `keeper_start=<file>` ([`park_blocking`]: the start of a jobs' output keeper waits),
//! `sync=eio` (every `fsync` of the ledger and of a job's output fails), `ledger_sync=eio` or `ledger_sync=panic` (only the
//! ledger's sync thread's pass does) and `crash_shadow=<dir>` ([`synced`]: what each `fsync`
//! made durable is copied to `<dir>`, so a test can rebuild what a power loss would leave; a process kill keeps the page cache,
//! so it cannot show that).

use std::path::PathBuf;
use std::sync::OnceLock;

/// What the fault file says for `point`, if a fault is set there.
pub(crate) fn at(point: &str) -> Option<String> {
    if !cfg!(debug_assertions) {
        return None;
    }
    static FILE: OnceLock<Option<PathBuf>> = OnceLock::new();
    let file = FILE
        .get_or_init(|| std::env::var_os("EXECD_TEST_FAULT").map(PathBuf::from))
        .as_ref()?;
    let text = std::fs::read_to_string(file).ok()?;
    text.lines()
        .find_map(|l| l.strip_prefix(point)?.strip_prefix('='))
        .map(str::to_string)
}

/// The `sync=eio` fault: an `fsync` that fails.
pub(crate) fn sync_fails() -> std::io::Result<()> {
    match at("sync") {
        Some(_) => Err(std::io::Error::other("injected sync fault")),
        None => Ok(()),
    }
}

/// The `ledger_sync=eio` and `ledger_sync=panic` faults: the sync thread's pass fails, and no other sync does.
#[allow(clippy::panic)] // the fault is the panic
pub(crate) fn ledger_sync_fails() -> std::io::Result<()> {
    match at("ledger_sync").as_deref() {
        Some("panic") => panic!("injected sync panic"),
        Some(_) => Err(std::io::Error::other("injected ledger sync fault")),
        None => Ok(()),
    }
}

/// Record what an `fsync` of `f` just made durable, under `crash_shadow=<dir>`: a file's bytes as `f-<key>`,
/// a directory's entries as `d-<key>`, one `kind mode key name` line each. The key is the inode and its birth
/// time, so a reused inode number is not mistaken for the file that was synced. What no record names was
/// never durable. Best effort: a record that cannot be written reads as never synced.
pub(crate) fn synced(f: &std::fs::File) {
    use std::os::fd::AsRawFd as _;
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicU64, Ordering};
    let Some(shadow) = at("crash_shadow").map(PathBuf::from) else {
        return;
    };
    let through = PathBuf::from(format!("/proc/self/fd/{}", f.as_raw_fd()));
    let Ok(meta) = f.metadata() else { return };
    let (name, bytes) = if meta.is_dir() {
        let mut lines = String::new();
        for e in std::fs::read_dir(&through).into_iter().flatten().flatten() {
            let Ok(m) = e.metadata() else { continue };
            let kind = match () {
                () if m.is_dir() => "d",
                () if m.is_file() => "f",
                () => continue,
            };
            let mode = m.permissions().mode() & 0o7777;
            let name = e.file_name();
            lines.push_str(&format!(
                "{kind} {mode} {} {}\n",
                shadow_key(&m),
                name.to_string_lossy()
            ));
        }
        (format!("d-{}", shadow_key(&meta)), lines.into_bytes())
    } else {
        let Ok(bytes) = std::fs::read(&through) else {
            return;
        };
        (format!("f-{}", shadow_key(&meta)), bytes)
    };
    static N: AtomicU64 = AtomicU64::new(0);
    let tmp = shadow.join(format!(
        "tmp-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    if std::fs::write(&tmp, bytes).is_ok() {
        let _ = std::fs::rename(&tmp, shadow.join(name));
    }
}

fn shadow_key(m: &std::fs::Metadata) -> String {
    use std::os::unix::fs::MetadataExt as _;
    let born = m
        .created()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos());
    format!("{}-{born}", m.ino())
}

/// The longest [`park`] holds a request: longer than any test needs, short enough that a test that
/// forgets to clear the fault cannot hang a server.
pub(crate) const PARK_MAX: std::time::Duration = std::time::Duration::from_secs(5);

/// Hold this step while the fault file at `point` exists (bounded by [`PARK_MAX`]): a test's way to
/// stop a request between two steps it must not be split across, so the race the two steps could
/// lose is *forced* rather than hoped for. With no fault file this is one branch.
pub(crate) async fn park(point: &str) {
    let Some(hold) = at(point) else { return };
    crate::log_debug!("fault parked point={point}");
    // Parked, observably: a test waits for this file instead of guessing from time that the request has arrived.
    if std::path::Path::new(&hold).exists() {
        let _ = std::fs::write(format!("{hold}.parked"), b"");
    }
    let until = tokio::time::Instant::now() + PARK_MAX;
    while std::path::Path::new(&hold).exists() && tokio::time::Instant::now() < until {
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
}

/// [`park`] for a step on a blocking thread (a tail's batch, which runs off the runtime).
pub(crate) fn park_blocking(point: &str) {
    let Some(hold) = at(point) else { return };
    crate::log_debug!("fault parked point={point}");
    if std::path::Path::new(&hold).exists() {
        // Each one that waits, for a test that needs a number of them.
        static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _ = std::fs::write(format!("{hold}.parked-{n}"), b"");
        let _ = std::fs::write(format!("{hold}.parked"), b"");
    }
    let until = std::time::Instant::now() + PARK_MAX;
    while std::path::Path::new(&hold).exists() && std::time::Instant::now() < until {
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
}
