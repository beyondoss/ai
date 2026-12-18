//! One writer at a time per path: the lock K4 (file writes, deletes) and K5 (archive uploads) share.
//!
//! The key is the absolute path with `.` and `..` folded away and a symlink at the last component
//! followed, so a write through a link and a write to its target take the same lock. It is a lexical key:
//! two spellings that reach one file through a symlinked *directory* are two keys, and the lock does not
//! order a writer outside execd. A guard releases when dropped, wherever it is dropped: a job that owns one
//! keeps the path until it has finished cleaning up, even when the request that started it is gone.

use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

type Table = Mutex<HashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>>;

fn table() -> &'static Table {
    static T: OnceLock<Table> = OnceLock::new();
    T.get_or_init(Mutex::default)
}

/// Holds one path's lock until dropped.
pub(crate) struct PathGuard {
    held: Option<tokio::sync::OwnedMutexGuard<()>>,
    key: PathBuf,
    lock: Arc<tokio::sync::Mutex<()>>,
}

impl Drop for PathGuard {
    fn drop(&mut self) {
        self.held = None;
        // Forget the entry when nobody else waits: the table and this guard are the only holders.
        let mut t = table().lock().unwrap_or_else(PoisonError::into_inner);
        if Arc::strong_count(&self.lock) == 2 {
            t.remove(&self.key);
        }
    }
}

/// Wait for the lock on `path` (absolute).
pub(crate) async fn lock(path: &Path) -> PathGuard {
    let key = key_of(path);
    let lock = {
        let mut t = table().lock().unwrap_or_else(PoisonError::into_inner);
        t.entry(key.clone()).or_default().clone()
    };
    let held = lock.clone().lock_owned().await;
    PathGuard {
        held: Some(held),
        key,
        lock,
    }
}

/// The lock key: lexically normal, the last component's symlinks (at most 40 hops) followed.
fn key_of(path: &Path) -> PathBuf {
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
    p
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
mod tests {
    use super::*;

    #[test]
    fn spellings_of_one_path_share_a_key() {
        assert_eq!(key_of(Path::new("/a/./b/../c")), PathBuf::from("/a/c"));
    }

    #[tokio::test]
    async fn the_second_locker_waits_and_the_table_empties() {
        let p = Path::new("/nonexistent-pathlock-test/x");
        let g = lock(p).await;
        let waiter =
            tokio::spawn(
                async move { drop(lock(Path::new("/nonexistent-pathlock-test/./x")).await) },
            );
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        drop(g);
        waiter.await.unwrap();
        assert!(
            table()
                .lock()
                .unwrap()
                .get(Path::new("/nonexistent-pathlock-test/x"))
                .is_none()
        );
    }
}
