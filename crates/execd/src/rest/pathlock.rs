//! The per-path write lock K4 (file writes, deletes) and K5 (archive uploads) share: one writer at a time over a
//! path and everything under it.
//!
//! `lock(path)` waits while any held path conflicts with it. Which paths conflict is `file_kernel::lock_conflict`
//! (a path, its ancestors and its descendants; siblings do not), so an archive upload that holds `D` keeps out a
//! write to `D/sub/f` until the upload commits or cleans up, and two writes to different files of one directory
//! do not wait for each other.
//!
//! The key is the absolute path with `.` and `..` folded, the last component's symlinks followed (a write
//! through a link and a write to its target are one key) and the deepest existing ancestor canonicalised (two
//! spellings through a symlinked directory are one key). It does not order a writer outside execd. Held in one
//! process-wide table; a guard releases when dropped, wherever it is dropped: a job that owns one keeps the path
//! until it has finished cleaning up, even when the request that started it is gone.
//!
//! Fault point `lock_wait=<file>` (debug builds): a request that has to wait appends the path to `<file>` once it
//! is waiting, so a test can observe that a request arrived and is blocked, rather than guess from time.

use std::path::{Component, Path, PathBuf};
use std::sync::{Mutex, OnceLock, PoisonError};

use tokio::sync::Notify;

use crate::file_kernel::lock_conflict;

struct Table {
    held: Mutex<Vec<PathBuf>>,
    freed: Notify,
}

fn table() -> &'static Table {
    static T: OnceLock<Table> = OnceLock::new();
    T.get_or_init(|| Table {
        held: Mutex::new(Vec::new()),
        freed: Notify::new(),
    })
}

/// The lock on a path; dropping it releases the path and wakes the waiters.
#[derive(Debug)]
pub(crate) struct PathGuard {
    key: PathBuf,
}

impl Drop for PathGuard {
    fn drop(&mut self) {
        let t = table();
        {
            let mut held = t.held.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(i) = held.iter().position(|p| *p == self.key) {
                held.swap_remove(i);
            }
        }
        t.freed.notify_waiters();
    }
}

/// Take the lock on `path` at once, without waiting: for the start-up recovery, which runs before any request
/// could hold a conflicting lock.
pub(crate) fn hold(path: &Path) -> PathGuard {
    let key = key_of(path);
    table()
        .held
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(key.clone());
    PathGuard { key }
}

/// Take the write lock on `path` (absolute), waiting for every conflicting holder.
pub(crate) async fn lock(path: &Path) -> PathGuard {
    let t = table();
    let key = key_of(path);
    let mut announced = false;
    loop {
        // Register for the wake-up before looking, so a release between the look and the wait is not lost.
        let wake = t.freed.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        {
            let mut held = t.held.lock().unwrap_or_else(PoisonError::into_inner);
            if !held.iter().any(|h| lock_conflict(h, &key)) {
                held.push(key.clone());
                return PathGuard { key };
            }
        }
        if !announced {
            announced = true;
            if let Some(file) = crate::fault::at("lock_wait") {
                use std::io::Write as _;
                if let Ok(mut f) = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(file)
                {
                    let _ = writeln!(f, "{}", key.display());
                }
            }
        }
        wake.await;
    }
}

/// The lock key: lexically normal, the last component's symlinks (at most 40 hops) followed, then the deepest
/// existing ancestor canonical. Idempotent: the key of a key is itself.
pub(crate) fn key_of(path: &Path) -> PathBuf {
    let mut p = normalize(path);
    for _ in 0..40 {
        let Ok(m) = std::fs::symlink_metadata(&p) else {
            break;
        };
        if !m.file_type().is_symlink() {
            break;
        }
        let Ok(link) = std::fs::read_link(&p) else {
            break;
        };
        p = normalize(&p.parent().unwrap_or(Path::new("/")).join(link));
    }
    // Canonicalise what exists; the names below it (a path being created) stay as written.
    let mut rest = Vec::new();
    let mut cur = p.clone();
    loop {
        if let Ok(c) = std::fs::canonicalize(&cur) {
            let mut out = c;
            out.extend(rest.iter().rev());
            return out;
        }
        let Some(name) = cur.file_name().map(std::ffi::OsStr::to_os_string) else {
            return p;
        };
        rest.push(name);
        if !cur.pop() {
            return p;
        }
    }
}

fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in path.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push("..");
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn spellings_of_one_path_share_a_key() {
        assert_eq!(key_of(Path::new("/a/./b/../c")), PathBuf::from("/a/c"));
    }

    #[test]
    fn a_symlinked_directory_and_its_target_share_a_key() {
        let d = tempfile::tempdir().unwrap();
        let real = std::fs::canonicalize(d.path()).unwrap();
        std::fs::create_dir(real.join("D")).unwrap();
        std::os::unix::fs::symlink(real.join("D"), real.join("L")).unwrap();
        assert_eq!(key_of(&real.join("L/new/f")), real.join("D/new/f"));
        assert_eq!(key_of(&key_of(&real.join("L/new/f"))), real.join("D/new/f"));
    }

    #[tokio::test]
    async fn a_path_waits_for_its_ancestors_and_descendants_not_its_siblings() {
        let d = Path::new("/lock-test/D");
        let held = lock(d).await;
        let sibling = tokio::time::timeout(Duration::from_secs(5), lock(Path::new("/lock-test/E")))
            .await
            .expect("a sibling does not wait");
        for blocked in [
            d.join("sub/f"),
            PathBuf::from("/lock-test"),
            d.to_path_buf(),
        ] {
            let w = tokio::time::timeout(Duration::from_millis(100), lock(&blocked)).await;
            assert!(
                w.is_err(),
                "{} took the lock while D was held",
                blocked.display()
            );
        }
        drop(held);
        let after = tokio::time::timeout(Duration::from_secs(5), lock(&d.join("sub/f")))
            .await
            .expect("released");
        drop((after, sibling));
    }

    #[tokio::test]
    async fn a_second_spelling_waits_and_the_table_empties() {
        let g = lock(Path::new("/nonexistent-pathlock-test/x")).await;
        let waiter = tokio::spawn(async move {
            drop(lock(Path::new("/nonexistent-pathlock-test/./x")).await);
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        drop(g);
        waiter.await.unwrap();
        assert!(
            !table()
                .held
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/nonexistent-pathlock-test"))
        );
    }
}
