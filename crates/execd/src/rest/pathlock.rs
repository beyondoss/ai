//! The per-path write lock K4 (file writes, deletes) and K5 (archive uploads) share: one writer at a time over a
//! path and everything under it.
//!
//! `lock(path)` waits while any held path conflicts with it, or any earlier waiter's does: first come, first
//! served among conflicting paths, so an upload to `D` is not overtaken for ever by later writes under `D`. The
//! table and that decision are `file_kernel::LockTable`; which paths conflict is `file_kernel::lock_conflict`
//! (a path, its ancestors and its descendants; siblings do not), so an archive upload that holds `D` keeps out a
//! write to `D/sub/f` until the upload commits or cleans up, and two writes to different files of one directory
//! do not wait for each other. A waiter that gives up leaves the queue and wakes those behind it.
//!
//! The key is the path the kernel would reach: every link followed where it stands, the last component's too (a
//! write through a link and a write to its target are one key), and `..` applied to what came before it *after*
//! that (`w/link/../f` is beside the link's target, not in `w`). Names that do not exist yet stay as written. It
//! does not order a writer outside execd. Held in one process-wide table; a guard releases when dropped,
//! wherever it is dropped: a job that owns one keeps the path until it has finished cleaning up, even when the
//! request that started it is gone.
//!
//! A holder that cannot say when it will let go (an archive upload that could not be retired) marks its guard
//! [`stick`](PathGuard::stick): whoever waits, or would, for a path that conflicts is refused with [`Stuck`]
//! rather than left waiting.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};

use tokio::sync::Notify;

use crate::fault::{self, At, Who};
use crate::file_kernel::LockTable;
use crate::http::Transport;

struct Table {
    locks: Mutex<LockTable>,
    freed: Notify,
}

impl Table {
    fn locks(&self) -> MutexGuard<'_, LockTable> {
        self.locks.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn table() -> &'static Table {
    static T: OnceLock<Table> = OnceLock::new();
    T.get_or_init(|| Table {
        locks: Mutex::new(LockTable::new()),
        freed: Notify::new(),
    })
}

/// The lock on a path; dropping it releases the path and wakes the waiters.
#[derive(Debug)]
pub(crate) struct PathGuard {
    key: PathBuf,
}

impl PathGuard {
    /// Refuse, from now until this guard is dropped, every request that would wait on its path, those already
    /// waiting too.
    pub(crate) fn stick(&self) {
        let t = table();
        t.locks().stick(&self.key);
        t.freed.notify_waiters();
    }
}

/// The path is held by a holder that is [stuck](PathGuard::stick).
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Stuck;

impl From<Stuck> for super::ApiError {
    fn from(_: Stuck) -> Self {
        crate::log_warn!("files kind=path_stuck status=503");
        Self::new(
            503,
            "path_stuck",
            "an archive upload over this path failed and execd cannot yet retire its record (it can neither \
             remove the record nor rename the stage; see execd's log), so a write here could later be undone; \
             execd is retrying",
        )
        .retry_after(1)
    }
}

impl Drop for PathGuard {
    fn drop(&mut self) {
        let t = table();
        t.locks().release(&self.key);
        t.freed.notify_waiters();
    }
}

/// A place in the queue, given up if the wait is dropped.
struct Waiting(Option<u64>);

impl Drop for Waiting {
    fn drop(&mut self) {
        if let Some(ticket) = self.0 {
            let t = table();
            t.locks().leave(ticket);
            t.freed.notify_waiters();
        }
    }
}

/// Take the lock on `path` at once, without waiting: for the start-up recovery, which runs before any request
/// could hold a conflicting lock.
pub(crate) fn hold(path: &Path) -> PathGuard {
    let key = key_of(path);
    table().locks().hold(&key);
    PathGuard { key }
}

/// Take the write lock on `path` (absolute), waiting for every conflicting holder and earlier waiter.
pub(crate) async fn lock(path: &Path) -> Result<PathGuard, Stuck> {
    let t = table();
    let key = key_of(path);
    let mut place = Waiting(None);
    let mut queued = false;
    let mut announced = false;
    loop {
        // Register for the wake-up before looking, so a release between the look and the wait is not lost.
        let wake = t.freed.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        let asked = {
            let mut locks = t.locks();
            // Its place in the queue is given up as `place` drops.
            if locks.is_stuck(&key) {
                return Err(Stuck);
            }
            locks.ask(place.0, &key)
        };
        // The place is taken (or the lock) before a point says so: a request dropped at the point gives it up.
        let granted = match asked {
            Ok(()) => {
                place.0 = None;
                true
            }
            Err(ticket) => {
                place.0 = Some(ticket);
                false
            }
        };
        let guard = granted.then(|| PathGuard { key: key.clone() });
        if !queued {
            queued = true;
            fault::point(At::PathQueued, Who::Path(&key)).await;
        }
        if let Some(guard) = guard {
            fault::point(At::PathGranted, Who::Path(&key)).await;
            return Ok(guard);
        }
        if !announced {
            announced = true;
            fault::point(At::PathWaiting, Who::Path(&key)).await;
        }
        wake.await;
    }
}

/// [`lock`] for a request: refused when its turn has come and its client is gone, so that a queue left behind
/// by clients that gave up is over without any work for them.
pub(crate) async fn lock_for(
    path: &Path,
    conn: Option<&Transport>,
) -> Result<PathGuard, super::ApiError> {
    let guard = lock(path).await?;
    if conn.is_some_and(Transport::left) {
        crate::log_info!("files kind=client_left");
        return Err(super::ApiError::invalid_request(
            "the client left before its turn at the path came",
        ));
    }
    Ok(guard)
}

/// The lock key of `path`: what the kernel would resolve it to, links followed (at most 40) as they
/// are met and `..` applied after them; a name that does not exist stays. Idempotent: the key of a key is itself.
pub(crate) fn key_of(path: &Path) -> PathBuf {
    // The bug the simulator must find: two spellings of one file have two locks.
    if cfg!(feature = "mut_lock_key_textual") {
        return std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    }
    let parts = |p: &Path| -> VecDeque<OsString> {
        p.components()
            .filter(|c| !matches!(c, Component::RootDir | Component::CurDir))
            .map(|c| c.as_os_str().to_os_string())
            .collect()
    };
    // A relative `EXECD_ROOT` gives relative paths; `absolute` leaves `..` for the walk below.
    let mut left = parts(&std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf()));
    let mut out = PathBuf::from("/");
    let mut hops = 0;
    while let Some(name) = left.pop_front() {
        if name == ".." {
            out.pop();
            continue;
        }
        out.push(&name);
        // `read_link` fails on what is not a link, and on what is not there.
        if hops < 40
            && let Ok(link) = std::fs::read_link(&out)
        {
            hops += 1;
            out.pop();
            if link.is_absolute() {
                out = PathBuf::from("/");
            }
            let mut to = parts(&link);
            to.append(&mut left);
            left = to;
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
        let held = lock(d).await.unwrap();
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

    #[test]
    fn dot_dot_is_applied_after_the_link_before_it() {
        let d = tempfile::tempdir().unwrap();
        let real = std::fs::canonicalize(d.path()).unwrap();
        std::fs::create_dir_all(real.join("w")).unwrap();
        std::fs::create_dir_all(real.join("other/sub")).unwrap();
        std::os::unix::fs::symlink("../other/sub", real.join("w/link")).unwrap();
        assert_eq!(key_of(&real.join("w/link/../f")), real.join("other/f"));
    }

    /// A waiter that gives up must not leave those behind it waiting for a release that never comes.
    #[tokio::test]
    async fn a_waiter_that_leaves_lets_the_one_behind_it_go() {
        let d = Path::new("/leave-test/D");
        let held = lock(&d.join("a")).await.unwrap();
        let upload = tokio::spawn(async move { drop(lock(d).await.unwrap()) });
        tokio::task::yield_now().await;
        let behind = tokio::spawn(async move { drop(lock(&d.join("b")).await.unwrap()) });
        tokio::task::yield_now().await;
        assert!(!behind.is_finished(), "a later write overtook the waiter");
        upload.abort();
        tokio::time::timeout(Duration::from_secs(5), behind)
            .await
            .expect("woken by the waiter that left")
            .unwrap();
        drop(held);
    }

    /// Who waits for a stuck path, or comes to, is refused; its release ends that.
    #[tokio::test]
    async fn a_stuck_path_refuses_instead_of_waiting() {
        let d = Path::new("/stuck-test/D");
        let held = lock(d).await.unwrap();
        let waiting = tokio::spawn(async move { lock(&d.join("a")).await.map(drop) });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        held.stick();
        assert_eq!(waiting.await.unwrap(), Err(Stuck));
        assert_eq!(lock(Path::new("/stuck-test")).await.err(), Some(Stuck));
        drop(lock(Path::new("/stuck-test/E")).await.unwrap());
        drop(held);
        drop(lock(&d.join("a")).await.unwrap());
    }

    #[tokio::test]
    async fn a_second_spelling_waits_and_the_table_empties() {
        let g = lock(Path::new("/nonexistent-pathlock-test/x"))
            .await
            .unwrap();
        let waiter = tokio::spawn(async move {
            drop(
                lock(Path::new("/nonexistent-pathlock-test/./x"))
                    .await
                    .unwrap(),
            );
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        drop(g);
        waiter.await.unwrap();
        assert!(
            !table()
                .locks()
                .held()
                .iter()
                .any(|p| p.starts_with("/nonexistent-pathlock-test"))
        );
    }
}
