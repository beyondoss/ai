//! Extract into a private directory before touching the destination. A merge
//! can span several renames, so retain replaced entries until all have landed.
use crate::error::ToolError;
use std::{
    collections::HashSet,
    fs, io,
    os::unix::fs::PermissionsExt,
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

    pub(super) fn commit(self, declared: &HashSet<PathBuf>) -> Result<(), ToolError> {
        // Serialize only the local install, never the network transfer.
        static COMMIT: Mutex<()> = Mutex::new(());
        let _lock = COMMIT
            .lock()
            .map_err(|_| ToolError::new("io", "download install interrupted"))?;
        let mut moves = Vec::new();
        self.plan(
            &self.temp.path().join("incoming"),
            &self.base,
            declared,
            &mut moves,
        )?;
        install(self.temp, &moves)
    }

    fn plan(
        &self,
        from: &Path,
        to: &Path,
        declared: &HashSet<PathBuf>,
        moves: &mut Vec<Move>,
    ) -> Result<(), ToolError> {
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
                (true, Some(true)) => self.plan(&entry.path(), &target, declared, moves)?,
                (false, Some(true)) => {
                    return Err(ToolError::new(
                        "is_directory",
                        "Cannot replace a local directory with a file.",
                    ));
                }
                (true, Some(false)) if !declared.contains(&entry.path()) => {
                    return Err(ToolError::new(
                        "protocol",
                        "unsafe archive member: a parent is not a directory (a link or a file)",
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
    // Moving a directory between parents changes its .. entry. Linux
    // requires write access even when the directory is already populated.
    // Retain handles to staged directories only, never follow a link.
    let mut modes = Vec::new();
    for m in moves {
        let meta = m.from.symlink_metadata()?;
        if meta.is_dir() && meta.permissions().mode() & 0o200 == 0 {
            let file = fs::File::open(&m.from)?;
            let mode = meta.permissions();
            file.set_permissions(fs::Permissions::from_mode(mode.mode() | 0o200))?;
            modes.push((file, mode));
        }
    }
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
            let restored = !saved || fs::rename(backup(i), &m.to).is_ok();
            return rollback(temp, &moves[..i], err, restored);
        }
    }
    for (file, mode) in &modes {
        if let Err(e) = file.set_permissions(mode.clone()) {
            // Relax the modes again so that rollback can move every directory.
            for (dir, perm) in &modes {
                let _ = dir.set_permissions(fs::Permissions::from_mode(perm.mode() | 0o200));
            }
            return rollback(temp, moves, e, true);
        }
    }
    Ok(())
}

fn rollback(
    temp: TempDir,
    moves: &[Move],
    err: io::Error,
    mut restored: bool,
) -> Result<(), ToolError> {
    for (j, done) in moves.iter().enumerate().rev() {
        restored &= fs::rename(&done.to, &done.from).is_ok()
            && (!done.replace || fs::rename(temp.path().join(j.to_string()), &done.to).is_ok());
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
    Err(err.into())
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
            from: incoming.join(if name == "last" { "old" } else { name }),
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
        assert!(stage.commit(&HashSet::new()).is_err());
        assert_eq!(fs::read_dir(other.path()).unwrap().count(), 0);
        assert_eq!(
            fs::read_link(dir.path().join("child")).unwrap(),
            other.path()
        );
    }
}
