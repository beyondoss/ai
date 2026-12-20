//! Extract into a private directory before touching the destination. A merge
//! can span several renames, so retain replaced entries until all have landed.
use crate::error::ToolError;
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Mutex,
};
use tempfile::TempDir;

pub(super) struct Download {
    temp: TempDir,
    base: PathBuf,
    incoming: PathBuf,
}

struct Move {
    from: PathBuf,
    to: PathBuf,
    replace: bool,
}

fn directory(path: &Path) -> io::Result<Option<bool>> {
    match path.symlink_metadata() {
        Ok(m) => Ok(Some(m.is_dir())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

impl Download {
    pub(super) fn stage(local: &Path) -> Result<Self, ToolError> {
        // The caller checked the local root. Stage on the destination filesystem.
        let mut base = local;
        while directory(base)?.is_none() {
            base = base
                .parent()
                .ok_or_else(|| ToolError::invalid("missing local root"))?;
        }
        if !base.is_dir() {
            return Err(ToolError::new(
                "not_a_directory",
                "Download requires a directory.",
            ));
        }
        let temp = tempfile::Builder::new()
            .prefix(".download-")
            .tempdir_in(base)?;
        let incoming = temp.path().join("incoming").join(
            local
                .strip_prefix(base)
                .map_err(|_| ToolError::invalid("invalid local destination"))?,
        );
        fs::create_dir_all(&incoming)?;
        Ok(Self {
            temp,
            base: base.to_owned(),
            incoming,
        })
    }

    pub(super) fn path(&self) -> &Path {
        &self.incoming
    }

    pub(super) fn commit(self) -> Result<(), ToolError> {
        // Serialize only the local install, never the network transfer.
        static COMMIT: Mutex<()> = Mutex::new(());
        let _lock = COMMIT
            .lock()
            .map_err(|_| ToolError::new("io", "download install interrupted"))?;
        let mut moves = Vec::new();
        self.plan(&self.temp.path().join("incoming"), &self.base, &mut moves)?;
        install(self.temp, &moves)
    }

    fn plan(&self, from: &Path, to: &Path, moves: &mut Vec<Move>) -> Result<(), ToolError> {
        for entry in fs::read_dir(from)? {
            let entry = entry?;
            let target = to.join(entry.file_name());
            if target == self.temp.path() {
                return Err(ToolError::invalid(
                    "download name conflicts with the staging directory",
                ));
            }
            let dest = directory(&target)?;
            match (entry.file_type()?.is_dir(), dest) {
                (true, Some(true)) => self.plan(&entry.path(), &target, moves)?,
                (false, Some(true)) => {
                    return Err(ToolError::new(
                        "is_directory",
                        "Cannot replace a local directory with a file.",
                    ));
                }
                (true, Some(false)) => {
                    return Err(ToolError::new(
                        "not_a_directory",
                        "Cannot merge a directory over a local file or link.",
                    ));
                }
                _ => moves.push(Move {
                    from: entry.path(),
                    to: target,
                    replace: dest.is_some(),
                }),
            }
        }
        Ok(())
    }
}

fn install(temp: TempDir, moves: &[Move]) -> Result<(), ToolError> {
    let backup = |i: usize| temp.path().join(i.to_string());
    for (i, m) in moves.iter().enumerate() {
        let mut saved = false;
        let mut apply = || -> io::Result<()> {
            if m.replace {
                fs::rename(&m.to, backup(i))?;
                saved = true;
            }
            fs::rename(&m.from, &m.to)
        };
        if let Err(err) = apply() {
            let mut restored = !saved || fs::rename(backup(i), &m.to).is_ok();
            for (j, done) in moves[..i].iter().enumerate().rev() {
                restored &= fs::rename(&done.to, &done.from).is_ok()
                    && (!done.replace || fs::rename(backup(j), &done.to).is_ok());
            }
            if !restored {
                let path = temp.keep();
                return Err(ToolError::new(
                    "io",
                    format!(
                        "Download rollback incomplete. Inspect {} before retrying.",
                        path.display()
                    ),
                ));
            }
            return Err(err.into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_install_failure_restores_replacements_and_removes_additions() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let stage = Download::stage(root).unwrap();
        let incoming = stage.path();
        fs::write(root.join("old"), b"original").unwrap();
        fs::write(root.join("last"), b"last original").unwrap();
        fs::write(incoming.join("old"), b"changed").unwrap();
        fs::create_dir(incoming.join("new")).unwrap();
        fs::write(incoming.join("new/file"), b"added").unwrap();
        let moves = ["old", "new", "last"].map(|name| Move {
            from: incoming.join(name),
            to: root.join(name),
            replace: name != "new",
        });
        // Fail the third rename after saving that entry's original.
        assert!(install(stage.temp, &moves).is_err());
        assert_eq!(fs::read(root.join("last")).unwrap(), b"last original");
        assert_eq!(fs::read(root.join("old")).unwrap(), b"original");
        assert_eq!(fs::read_dir(root).unwrap().count(), 2);
    }

    #[test]
    fn abandoned_download_never_creates_destination_parents() {
        let dir = tempfile::tempdir().unwrap();
        let stage = Download::stage(&dir.path().join("a/b")).unwrap();
        fs::write(stage.path().join("partial"), b"bytes").unwrap();
        drop(stage);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn existing_directory_link_is_never_followed_during_merge() {
        let dir = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(other.path(), dir.path().join("child")).unwrap();
        let stage = Download::stage(dir.path()).unwrap();
        fs::create_dir(stage.path().join("child")).unwrap();
        fs::write(stage.path().join("child/file"), b"changed").unwrap();
        assert!(stage.commit().is_err());
        assert_eq!(fs::read_dir(other.path()).unwrap().count(), 0);
        assert_eq!(
            fs::read_link(dir.path().join("child")).unwrap(),
            other.path()
        );
    }
}
