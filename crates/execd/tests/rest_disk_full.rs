//! Every native write path answers a full disk as `507 disk_full`, never `500 io_error`/`internal_error`
//! (the answer the keyed start already gives, README K10), and leaves the target as it was with no temp beside it.
//!
//! Paths: `PUT /v1/files` (the body's bytes), `PUT /v1/files` creating parent directories (the directory
//! entries), `PUT /v1/files/archive` (the staged bytes) and the same with the stage's directory entry. The disk is a
//! small tmpfs (root or passwordless `sudo -n`); a test fails when it cannot mount one.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::io::Write as _;
use std::path::Path;
use std::process::{Command, Stdio};

use support::Execd;
use support::rest::{Rest, assert_error};

/// A tmpfs of `kib` KiB and at most `inodes` inodes, unmounted on drop.
struct Disk(tempfile::TempDir);

impl Disk {
    fn mount(kib: u32, inodes: u32) -> Self {
        assert!(
            Execd::can_be_root(),
            "this test needs a tmpfs mount: root or passwordless `sudo -n`"
        );
        let dir = tempfile::tempdir().unwrap();
        let ok = Command::new("sudo")
            .args(["-n", "mount", "-t", "tmpfs", "-o"])
            .arg(format!("size={kib}k,nr_inodes={inodes},mode=1777"))
            .arg("tmpfs")
            .arg(dir.path())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
        assert!(ok, "`sudo -n mount -t tmpfs` failed");
        Self(dir)
    }

    fn path(&self) -> &Path {
        self.0.path()
    }

    /// Take every free byte.
    fn fill_bytes(&self) {
        let mut f = std::fs::File::create(self.path().join("fill")).unwrap();
        let block = [0u8; 4096];
        while f.write_all(&block).is_ok() {}
    }

    /// Take every free inode.
    fn fill_inodes(&self) {
        let d = self.path().join("inodes");
        std::fs::create_dir(&d).unwrap();
        let mut i = 0;
        while std::fs::File::create(d.join(i.to_string())).is_ok() {
            i += 1;
        }
    }

    /// Take every free inode but `keep`.
    fn fill_inodes_leaving(&self, keep: usize) {
        self.fill_inodes();
        let d = self.path().join("inodes");
        for i in 0..keep {
            std::fs::remove_file(d.join(i.to_string())).unwrap();
        }
    }

    fn read_only(&self) {
        let ok = Command::new("sudo")
            .args(["-n", "mount", "-o", "remount,ro"])
            .arg(self.path())
            .status()
            .is_ok_and(|s| s.success());
        assert!(ok, "`sudo -n mount -o remount,ro` failed");
    }

    /// What is on the disk besides the fillers.
    fn names(&self) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(self.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n != "fill" && n != "inodes")
            .collect();
        v.sort();
        v
    }
}

impl Drop for Disk {
    fn drop(&mut self) {
        let _ = Command::new("sudo")
            .args(["-n", "umount", "-l"])
            .arg(self.path())
            .stderr(Stdio::null())
            .status();
    }
}

fn entry(t: &mut Vec<u8>, name: &str, typeflag: u8, data: &[u8]) {
    let mut h = [0u8; 512];
    h[..name.len()].copy_from_slice(name.as_bytes());
    h[100..107].copy_from_slice(b"0000644");
    h[108..115].copy_from_slice(b"0000000");
    h[116..123].copy_from_slice(b"0000000");
    h[124..135].copy_from_slice(format!("{:011o}", data.len()).as_bytes());
    h[136..147].copy_from_slice(b"00000000000");
    h[156] = typeflag;
    h[257..263].copy_from_slice(b"ustar\0");
    h[263..265].copy_from_slice(b"00");
    h[148..156].copy_from_slice(b"        ");
    let sum: u32 = h.iter().map(|b| u32::from(*b)).sum();
    h[148..155].copy_from_slice(format!("{sum:06o}\0").as_bytes());
    t.extend_from_slice(&h);
    t.extend_from_slice(data);
    t.resize(t.len().div_ceil(512) * 512, 0);
}

fn tar_of_file(name: &str, len: usize) -> Vec<u8> {
    let mut t = Vec::new();
    entry(&mut t, name, b'0', &vec![7u8; len]);
    t.extend_from_slice(&[0u8; 1024]);
    t
}

fn files(p: &Path) -> String {
    format!("/v1/files?path={}", p.display())
}

fn archive(p: &Path) -> String {
    format!("/v1/files/archive?path={}", p.display())
}

#[tokio::test]
async fn put_file_on_a_full_disk_is_507_and_leaves_no_trace() {
    let disk = Disk::mount(256, 1024);
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    let f = disk.path().join("f");
    std::fs::write(&f, b"before").unwrap();
    disk.fill_bytes();
    let a = r.call("PUT", &files(&f), &[], &vec![b'x'; 1 << 20]).await;
    assert_error(&a, 507, "disk_full");
    assert_eq!(std::fs::read(&f).unwrap(), b"before");
    assert_eq!(disk.names(), ["f"], "no temp is left beside the target");
}

#[tokio::test]
async fn put_file_that_must_make_parents_on_a_disk_with_no_inodes_is_507() {
    let disk = Disk::mount(1024, 16);
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    disk.fill_inodes();
    let f = disk.path().join("a/b/f");
    let a = r.call("PUT", &files(&f), &[], b"x").await;
    assert_error(&a, 507, "disk_full");
    assert!(!f.exists());
}

#[tokio::test]
async fn put_archive_on_a_full_disk_is_507_and_leaves_no_stage() {
    let disk = Disk::mount(256, 1024);
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    disk.fill_bytes();
    let t = disk.path().join("out");
    let a = r
        .call("PUT", &archive(&t), &[], &tar_of_file("big.bin", 1 << 20))
        .await;
    assert_error(&a, 507, "disk_full");
    assert!(!t.exists());
    assert_eq!(disk.names(), Vec::<String>::new(), "no stage is left");
}

/// GNU `tar` words a member the disk took part of as `Wrote only N of M bytes`.
#[tokio::test]
async fn put_archive_that_fills_the_disk_part_way_is_507_and_leaves_no_stage() {
    let disk = Disk::mount(1024, 1024);
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    let t = disk.path().join("out");
    let a = r
        .call("PUT", &archive(&t), &[], &tar_of_file("big.bin", 2 << 20))
        .await;
    assert_error(&a, 507, "disk_full");
    assert!(!t.exists());
    assert_eq!(disk.names(), Vec::<String>::new(), "no stage is left");
}

#[tokio::test]
async fn write_and_delete_on_a_read_only_disk_say_read_only() {
    let disk = Disk::mount(256, 1024);
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    let old = disk.path().join("old");
    std::fs::write(&old, b"before").unwrap();
    disk.read_only();
    for (method, target) in [
        ("PUT", old.clone()),
        ("PUT", disk.path().join("new")),
        ("PUT", disk.path().join("a/b/new")),
        ("DELETE", old.clone()),
    ] {
        let a = r.call(method, &files(&target), &[], b"x").await;
        assert_error(&a, 403, "permission_denied");
        assert_eq!(
            a.json()["error"]["message"],
            "read-only file system",
            "{method} {}",
            target.display()
        );
    }
    assert_eq!(std::fs::read(&old).unwrap(), b"before");
    assert_eq!(disk.names(), ["old"]);
}

/// The stage goes beside the target, here above the mount: the refusal has to be the target's.
#[tokio::test]
async fn put_archive_to_a_read_only_disk_says_read_only() {
    let disk = Disk::mount(256, 1024);
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    disk.read_only();
    for target in [disk.path().to_path_buf(), disk.path().join("out")] {
        let a = r
            .call("PUT", &archive(&target), &[], &tar_of_file("x", 1))
            .await;
        assert_error(&a, 403, "permission_denied");
        assert_eq!(a.json()["error"]["message"], "read-only file system");
    }
    assert_eq!(disk.names(), Vec::<String>::new());
}

#[tokio::test]
async fn put_archive_on_a_disk_with_no_inodes_is_507() {
    let disk = Disk::mount(1024, 16);
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    disk.fill_inodes();
    let t = disk.path().join("out");
    let a = r
        .call("PUT", &archive(&t), &[], &tar_of_file("f", 10))
        .await;
    assert_error(&a, 507, "disk_full");
    assert!(!t.exists());
}

/// `a/` can be made but `a/b/` cannot (one free inode): the refused write leaves no `a/` behind.
#[tokio::test]
async fn put_file_that_makes_a_parent_then_runs_out_leaves_no_parent() {
    let disk = Disk::mount(1024, 16);
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    disk.fill_inodes_leaving(1);
    let f = disk.path().join("a/b/f");
    let a = r.call("PUT", &files(&f), &[], b"x").await;
    assert_error(&a, 507, "disk_full");
    assert_eq!(
        disk.names(),
        Vec::<String>::new(),
        "no parent directory is left"
    );
}

/// A disk that fills while the archive is applied (its stage is made, the parent directories are not): the `507`
/// lists what is in place and what is not, the upload is over (no record, no stage), and a restart adds nothing.
#[tokio::test]
async fn put_archive_that_runs_out_while_applying_says_it_is_partial_and_is_over() {
    let mut partial = 0;
    for keep in 0..10 {
        let state = tempfile::tempdir().unwrap();
        let settings = [("EXECD_STATE_DIR", state.path().to_str().unwrap())];
        let disk = Disk::mount(1024, 16);
        let e = Execd::start(&settings, &[]);
        let r = Rest::new(e.addr.into(), None);
        disk.fill_inodes_leaving(keep);
        let t = disk.path().join("a/b/out");
        let a = r
            .call("PUT", &archive(&t), &[], &tar_of_file("f", 10))
            .await;
        if a.status != 507 {
            continue;
        }
        assert_error_keys(&a, &mut partial);
        assert_eq!(
            std::fs::read_dir(state.path().join("archive"))
                .unwrap()
                .count(),
            0,
            "keep={keep}: a record of a failed upload is left"
        );
        drop(e);
        std::fs::remove_dir_all(disk.path().join("inodes")).unwrap();
        let before = disk.names();
        let _e = Execd::start(&settings, &[]);
        assert!(!t.exists(), "keep={keep}: a restart applied it");
        assert_eq!(disk.names(), before);
        assert!(
            !before.iter().any(|n| n.starts_with(".upload-")),
            "keep={keep}: a stage is left: {before:?}"
        );
    }
    assert!(partial > 0, "no free-inode count reached the apply");
}

/// A `507` either says nothing of an apply (it failed before it) or lists both halves.
fn assert_error_keys(a: &support::http::Answer, partial: &mut u32) {
    let v = a.json();
    let err = &v["error"];
    assert_eq!(err["code"], "disk_full", "{v}");
    let message = err["message"].as_str().unwrap();
    let Some(applied) = err["applied"].as_array() else {
        assert!(!message.contains("in place"), "{v}");
        return;
    };
    let not = err["not_applied"].as_array().unwrap();
    assert!(!not.is_empty(), "{v}");
    assert!(message.contains("upload it again"), "{v}");
    if applied.is_empty() {
        assert!(message.contains("none of it is in place"), "{v}");
    } else {
        *partial += 1;
        assert!(message.contains("part of it is in place"), "{v}");
        for p in applied {
            assert!(Path::new(p.as_str().unwrap()).is_dir(), "{v}");
        }
    }
}

/// The mount is read-only, not the disk under it: the kernel then answers for the file's mode first (`EACCES`).
#[tokio::test]
async fn put_over_a_file_with_no_write_bit_on_a_read_only_mount_blames_the_mount() {
    use std::os::unix::fs::PermissionsExt as _;
    let disk = Disk::mount(256, 1024);
    let f = disk.path().join("f");
    std::fs::write(&f, b"before").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o444)).unwrap();
    let ok = Command::new("sudo")
        .args(["-n", "mount", "-o", "remount,bind,ro"])
        .arg(disk.path())
        .status()
        .is_ok_and(|s| s.success());
    assert!(ok, "`sudo -n mount -o remount,bind,ro` failed");
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    let a = r.call("PUT", &files(&f), &[], b"after").await;
    assert_error(&a, 403, "permission_denied");
    assert_eq!(a.json()["error"]["message"], "read-only file system");
    assert_eq!(std::fs::read(&f).unwrap(), b"before");
}
