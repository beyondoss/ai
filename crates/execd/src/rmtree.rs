//! Recursive removal, the one the crate uses: `DELETE /v1/files?recursive=true`, a job's spool and ring, an
//! archive's stage. Any command can make a tree tens of thousands of directories deep, and
//! `std::fs::remove_dir_all` recurses once a level with one descriptor held a level, so that tree overflows a
//! thread's stack and aborts execd. This walk keeps its position on the heap and holds at most three
//! descriptors whatever the depth.
//!
//! No link is followed: every directory is opened `O_NOFOLLOW` relative to its parent's descriptor, so a
//! directory swapped for a link while the walk runs is removed as the link it now is. The walk goes back up
//! through `..` and requires the directory it finds there to be the one it came from (device and inode), so a
//! directory moved elsewhere during the walk fails it rather than leading it outside the tree.

use std::ffi::{CStr, CString};
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::path::{Path, PathBuf};

use crate::fault::{self, At, Who};
use rustix::fs::{AtFlags, CWD, Dir, FileType, Mode, OFlags, fstat, openat, unlinkat};
use rustix::io::Errno;

/// The subdirectories of one directory held at a time; the rest are found by reading it again.
const BATCH: usize = 1024;

/// A directory the walk is inside.
struct Level {
    /// Its name in its parent (empty for the top).
    name: CString,
    /// `(st_dev, st_ino)`.
    id: (u64, u64),
    /// Subdirectories still to remove.
    pending: Vec<CString>,
    /// The listing was cut at [`BATCH`]: read it again once `pending` is done.
    more: bool,
}

fn open_dir(at: BorrowedFd<'_>, name: impl rustix::path::Arg) -> Result<OwnedFd, Errno> {
    openat(
        at,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
}

fn id_of(fd: &OwnedFd) -> Result<(u64, u64), Errno> {
    fstat(fd).map(|s| (s.st_dev, s.st_ino))
}

/// Remove `name` from `at`, gone already being done.
fn remove(at: &OwnedFd, name: &CStr, flags: AtFlags) -> Result<(), Errno> {
    match fault::io(At::TreeUnlink, Who::Execd, || unlinkat(at, name, flags)) {
        Ok(()) | Err(Errno::NOENT) => Ok(()),
        Err(e) => Err(e),
    }
}

/// Unlink everything in `dir` (the listing of the directory `fd`) that is not a directory, and note up to
/// [`BATCH`] of its subdirectories in `level`.
fn scan(fd: &OwnedFd, mut dir: Dir, level: &mut Level) -> Result<(), Errno> {
    level.more = false;
    while let Some(entry) = dir.read() {
        let entry = entry?;
        let name = entry.file_name();
        if matches!(name.to_bytes(), b"." | b"..") {
            continue;
        }
        if entry.file_type() != FileType::Directory {
            match remove(fd, name, AtFlags::empty()) {
                Ok(()) => continue,
                // A file system that reports no type in its listing.
                Err(Errno::ISDIR) => {}
                Err(e) => return Err(e),
            }
        }
        if level.pending.len() == BATCH {
            level.more = true;
            break;
        }
        level.pending.push(name.to_owned());
    }
    Ok(())
}

/// Remove the directory `path` and all it holds. A `path` that is a link is removed as a link. `NotFound` when
/// there is nothing at `path`.
pub(crate) fn remove_dir_all(path: &Path) -> io::Result<()> {
    // Without a trailing slash, which would make the open follow a link.
    let path: PathBuf = path.components().collect();
    let top = match open_dir(CWD, &path) {
        Ok(fd) => fd,
        Err(Errno::NOTDIR | Errno::LOOP) if path.is_symlink() => {
            return fault::io(At::TreeUnlink, Who::Path(&path), || {
                std::fs::remove_file(&path)
            });
        }
        Err(e) => return Err(e.into()),
    };
    empty(top)?;
    Ok(fault::io(At::TreeUnlink, Who::Path(&path), || {
        unlinkat(CWD, &path, AtFlags::REMOVEDIR)
    })?)
}

/// Remove all the directory `fd` holds.
fn empty(mut fd: OwnedFd) -> io::Result<()> {
    let read = |fd: &OwnedFd, name: CString| -> Result<Level, Errno> {
        let mut level = Level {
            name,
            id: id_of(fd)?,
            pending: Vec::new(),
            more: false,
        };
        let listing = Dir::new(
            fd.as_fd()
                .try_clone_to_owned()
                .map_err(|e| Errno::from_io_error(&e).unwrap_or(Errno::IO))?,
        )?;
        scan(fd, listing, &mut level)?;
        Ok(level)
    };
    let mut stack = vec![read(&fd, CString::default())?];
    while let Some(level) = stack.last_mut() {
        if let Some(name) = level.pending.pop() {
            match open_dir(fd.as_fd(), &*name) {
                Ok(child) => {
                    let below = read(&child, name)?;
                    if below.pending.is_empty() {
                        // Nothing to go into: removed from here, without needing to find the way back.
                        remove(&fd, &below.name, AtFlags::REMOVEDIR)?;
                    } else {
                        stack.push(below);
                        fd = child;
                    }
                }
                Err(Errno::NOENT) => {}
                // Swapped for a file or a link since the listing.
                Err(Errno::NOTDIR | Errno::LOOP) => remove(&fd, &name, AtFlags::empty())?,
                Err(e) => return Err(e.into()),
            }
        } else if level.more {
            let listing = Dir::read_from(&fd)?;
            scan(&fd, listing, level)?;
        } else {
            let Some(done) = stack.pop() else { break };
            let Some(parent) = stack.last() else { break };
            let up = open_dir(fd.as_fd(), c"..")?;
            if id_of(&up)? != parent.id {
                return Err(io::Error::other(
                    "a directory was moved while it was being removed",
                ));
            }
            fd = up;
            remove(&fd, &done.name, AtFlags::REMOVEDIR)?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    /// `depth` directories named `a`, one in the next, made through descriptors so that the path's length is
    /// no limit.
    fn chain(root: &Path, depth: usize) {
        let mut fd = open_dir(CWD, root).unwrap();
        for _ in 0..depth {
            rustix::fs::mkdirat(&fd, "a", Mode::RWXU).unwrap();
            fd = open_dir(fd.as_fd(), "a").unwrap();
        }
    }

    /// On a stack no recursion over this depth fits in.
    #[test]
    fn a_tree_far_deeper_than_the_stack_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        let top = dir.path().join("t");
        std::fs::create_dir(&top).unwrap();
        chain(&top, 30_000);
        let target = top.clone();
        std::thread::Builder::new()
            .stack_size(64 * 1024)
            .spawn(move || remove_dir_all(&target))
            .unwrap()
            .join()
            .unwrap()
            .unwrap();
        assert!(!top.exists());
    }

    #[test]
    fn no_link_is_followed() {
        let dir = tempfile::tempdir().unwrap();
        let keep = dir.path().join("keep");
        std::fs::create_dir_all(keep.join("sub")).unwrap();
        std::fs::write(keep.join("sub/f"), "x").unwrap();
        let top = dir.path().join("t");
        std::fs::create_dir_all(top.join("d")).unwrap();
        symlink(&keep, top.join("d/out")).unwrap();
        symlink(&keep, dir.path().join("link")).unwrap();
        remove_dir_all(&top).unwrap();
        assert!(!top.exists());
        // The link itself, with and without a trailing slash.
        remove_dir_all(&dir.path().join("link/")).unwrap();
        assert!(dir.path().join("link").symlink_metadata().is_err());
        assert_eq!(std::fs::read_to_string(keep.join("sub/f")).unwrap(), "x");
    }

    #[test]
    fn more_subdirectories_than_a_batch_are_all_removed() {
        let dir = tempfile::tempdir().unwrap();
        let top = dir.path().join("t");
        for i in 0..BATCH * 2 + 3 {
            std::fs::create_dir_all(top.join(format!("d{i}/e"))).unwrap();
            std::fs::write(top.join(format!("f{i}")), "x").unwrap();
        }
        remove_dir_all(&top).unwrap();
        assert!(!top.exists());
    }

    #[test]
    fn what_is_not_a_directory_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("f");
        std::fs::write(&f, "x").unwrap();
        assert_eq!(
            remove_dir_all(&f).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        assert_eq!(
            remove_dir_all(&dir.path().join("gone")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }
}
