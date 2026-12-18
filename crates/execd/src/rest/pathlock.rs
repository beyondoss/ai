//! The per-path write lock (DESIGN.md K4/K5): one writer at a time over a path and everything under it.
//!
//! `lock(path)` waits while any held path is `path`, an ancestor of it or a descendant of it, so an archive
//! upload that holds `D` keeps out a write to `D/sub/f` until the upload commits or cleans up, and two writes to
//! different files of one directory do not wait for each other. Keys are canonical paths (the caller resolves
//! them). Held in one process-wide table, released by dropping the guard from any thread.
//!
//! Fault point `lock_wait=<file>` (debug builds): a request that has to wait appends the path to `<file>` once it
//! is waiting, so a test can observe that a request arrived and is blocked, rather than guess from time.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock, PoisonError};

use tokio::sync::Notify;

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
    path: PathBuf,
}

impl Drop for PathGuard {
    fn drop(&mut self) {
        let t = table();
        {
            let mut held = t.held.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(i) = held.iter().position(|p| *p == self.path) {
                held.swap_remove(i);
            }
        }
        t.freed.notify_waiters();
    }
}

/// Take the lock on `path` at once, without waiting: for the start-up recovery, which runs before any request
/// could hold a conflicting lock.
pub(crate) fn hold(path: &Path) -> PathGuard {
    table()
        .held
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(path.to_path_buf());
    PathGuard {
        path: path.to_path_buf(),
    }
}

/// Take the write lock on `path`, waiting for every conflicting holder.
pub(crate) async fn lock(path: &Path) -> PathGuard {
    let t = table();
    let mut announced = false;
    loop {
        // Register for the wake-up before looking, so a release between the look and the wait is not lost.
        let wake = t.freed.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        {
            let mut held = t.held.lock().unwrap_or_else(PoisonError::into_inner);
            if !held
                .iter()
                .any(|h| h.starts_with(path) || path.starts_with(h))
            {
                held.push(path.to_path_buf());
                return PathGuard {
                    path: path.to_path_buf(),
                };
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
                    let _ = writeln!(f, "{}", path.display());
                }
            }
        }
        wake.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn a_path_waits_for_its_ancestors_and_descendants_not_its_siblings() {
        let d = Path::new("/lock-test/D");
        let held = lock(d).await;
        let sibling = tokio::time::timeout(Duration::from_secs(5), lock(Path::new("/lock-test/E")))
            .await
            .expect("a sibling does not wait");
        for blocked in [d.join("sub/f"), PathBuf::from("/lock-test"), d.to_path_buf()] {
            let w = tokio::time::timeout(Duration::from_millis(100), lock(&blocked)).await;
            assert!(w.is_err(), "{} took the lock while D was held", blocked.display());
        }
        drop(held);
        let after = tokio::time::timeout(Duration::from_secs(5), lock(&d.join("sub/f")))
            .await
            .expect("released");
        drop((after, sibling));
    }
}
