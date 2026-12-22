//! The syncs a machine crash is answered by: every `fsync` of the jobs ledger and of a job's output goes
//! through here, so a test can record exactly what reached the disk (`fault::sync`) and rebuild the
//! directory a power loss would leave.

use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use crate::fault::{self, At, Who};

/// `fdatasync` a file's bytes and size.
pub(crate) fn file(f: &File) -> io::Result<()> {
    fault::sync(At::Fsync, Who::Execd, f, || f.sync_data())
}

/// `fsync` a directory: the names in it.
pub(crate) fn dir(path: &Path) -> io::Result<()> {
    let d = File::open(path)?;
    fault::sync(At::Fsync, Who::Path(path), &d, || d.sync_all())
}

/// The most `fsync`s of one job's output asked for at once.
const AT_ONCE: usize = 8;

/// An ended job's spool and the names that lead to it: every file that holds bytes, every directory of the spool, the
/// directory of spools and the one that names it. They are asked for together (the files, then the directories), so the filesystem shares their journal
/// commits and flushes: one after another a small job's end cost 10 ms and a start that overlapped it 8 ms at p95.
/// An empty file has no bytes to lose, and its name is its directory's sync.
pub(crate) fn output(spool: &Path) -> io::Result<()> {
    let mut all = vec![(spool.join(".."), true), (spool.join("../.."), true)];
    collect(spool, &mut all)?;
    // Files, then directories: the files' commits carry the new names with them, so the directories' syncs find little
    // left to do (all at once, a small job's end cost 1.4 ms more at p50).
    let (dirs, files): (Vec<_>, Vec<_>) = all.into_iter().partition(|(_, is_dir)| *is_dir);
    for batch in files.chunks(AT_ONCE).chain(dirs.chunks(AT_ONCE)) {
        std::thread::scope(|s| {
            let one = |(path, is_dir): &(PathBuf, bool)| {
                if *is_dir {
                    dir(path)
                } else {
                    file(&File::open(path)?)
                }
            };
            let asked: Vec<_> = batch
                .iter()
                .map(|p| {
                    fault::io(At::SyncThread, Who::Path(&p.0), || {
                        std::thread::Builder::new()
                            .stack_size(128 << 10)
                            .spawn_scoped(s, move || one(p))
                    })
                })
                .collect();
            asked.into_iter().try_for_each(|t| {
                t?.join()
                    .unwrap_or_else(|_| Err(io::Error::other("an fsync thread panicked")))
            })
        })?;
    }
    Ok(())
}

fn collect(path: &Path, all: &mut Vec<(PathBuf, bool)>) -> io::Result<()> {
    for e in fs::read_dir(path)? {
        let e = e?;
        let kind = e.file_type()?;
        if kind.is_dir() {
            collect(&e.path(), all)?;
        } else if kind.is_file() && e.metadata()?.len() > 0 {
            all.push((e.path(), false));
        }
    }
    all.push((path.to_path_buf(), true));
    Ok(())
}
