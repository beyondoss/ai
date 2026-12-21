//! The syncs a machine crash is answered by: every `fsync` of the jobs ledger and of a job's output goes
//! through here, so a test can record exactly what reached the disk (`fault::synced`) and rebuild the
//! directory a power loss would leave.

use std::fs::{self, File};
use std::io;
use std::path::Path;

/// `fdatasync` a file's bytes and size.
pub(crate) fn file(f: &File) -> io::Result<()> {
    crate::fault::sync_fails()?;
    f.sync_data()?;
    crate::fault::synced(f);
    Ok(())
}

/// `fsync` a directory: the names in it.
pub(crate) fn dir(path: &Path) -> io::Result<()> {
    crate::fault::sync_fails()?;
    let d = File::open(path)?;
    d.sync_all()?;
    crate::fault::synced(&d);
    Ok(())
}

/// A job's spool: every file that holds bytes, then every directory's names, the spool's own last.
/// An empty file has no bytes to lose, and its name is its directory's sync.
pub(crate) fn tree(path: &Path) -> io::Result<()> {
    for e in fs::read_dir(path)? {
        let e = e?;
        let kind = e.file_type()?;
        if kind.is_dir() {
            tree(&e.path())?;
        } else if kind.is_file() && e.metadata()?.len() > 0 {
            file(&File::open(e.path())?)?;
        }
    }
    dir(path)
}
