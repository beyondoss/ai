//! REST files: concurrency and atomicity of `PUT /v1/files` (K4) and `PUT /v1/files/archive` (K5).
//!
//! Parity: there is no RPC counterpart for these guarantees. The RPC has no conditional write and no archive
//! route at all (INVENTORY-FILES §2), and the exec-based ShellFs stat-then-write has the wide race K4 closes. So
//! these tests assert the REST contract alone (DESIGN.md "Files", "New decisions" K4/K5), against a real execd.
//!
//! The K5 tests sync on the path's write lock, never on time: an upload holds the path's lock until it commits or
//! cleans up (DESIGN.md K5), so once a later write to the same path is answered, the upload is over and its end
//! state is the state to assert.
//!
//! K4 guarantees one winner among REST writers; it promises nothing against writers outside execd, so no test
//! here writes through the filesystem while a REST write is in flight.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use support::Execd;
use support::http::{Answer, request};
use support::rest::{Rest, assert_error};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const ROUNDS: usize = 200;
const BODY: usize = 256 * 1024;

fn rest(e: &Execd) -> Rest {
    Rest::new(e.addr.into(), None)
}

fn files_url(p: &Path) -> String {
    format!("/v1/files?path={}", p.display())
}

fn archive_url(p: &Path) -> String {
    format!("/v1/files/archive?path={}", p.display())
}

/// `BODY` bytes that are all `fill`, so a torn or mixed file shows as two distinct bytes.
fn blob(fill: u8) -> Vec<u8> {
    vec![fill; BODY]
}

async fn put(r: &Rest, p: &Path, headers: &[(&str, &str)], body: &[u8]) -> Answer {
    let mut h = vec![("Content-Type", "application/octet-stream")];
    h.extend_from_slice(headers);
    r.call_big("PUT", &files_url(p), &h, body).await
}

/// The ETag a GET of `p` returns.
async fn etag(r: &Rest, p: &Path) -> String {
    let a = r.call("GET", &files_url(p), &[], b"").await;
    assert_eq!(
        a.status,
        200,
        "GET {}: {}",
        p.display(),
        String::from_utf8_lossy(&a.body)
    );
    a.header("ETag").expect("GET returns an ETag").to_string()
}

/// Exactly the status a write that lost no race answers: `201` when it made the file, `200` when it replaced one.
fn assert_won(a: &Answer, status: u16) {
    assert_eq!(a.status, status, "{}", String::from_utf8_lossy(&a.body));
}

fn assert_precondition_failed(r: &Answer) {
    assert_error(r, 412, "precondition_failed");
}

/// The directory holds exactly these names, sorted: no `.tmp`-like leftovers.
fn names(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        // The harness writes execd's log into the directory it roots execd in.
        .filter(|n| n != "execd.log")
        .collect();
    v.sort();
    v
}

/// Two writers send the same `If-Match` ETag, `ROUNDS` times: one 2xx, one 412, and the file is the winner's bytes.
/// row: K4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_if_match_has_one_winner() {
    let e = Execd::start(&[], &[]);
    let a = rest(&e);
    let p = e.dir.path().join("cas.bin");
    assert_won(&put(&a, &p, &[], &blob(0)).await, 201);
    for round in 0..ROUNDS {
        let tag = etag(&a, &p).await;
        let (x, y) = (
            blob(1 + (round % 100) as u8 * 2),
            blob(2 + (round % 100) as u8 * 2),
        );
        let (px, py) = (p.clone(), p.clone());
        let (tx, ty) = (tag.clone(), tag.clone());
        let (bx, by) = (x.clone(), y.clone());
        let (ax, ay) = (a.clone(), a.clone());
        let hx = tokio::spawn(async move { put(&ax, &px, &[("If-Match", &tx)], &bx).await });
        let hy = tokio::spawn(async move { put(&ay, &py, &[("If-Match", &ty)], &by).await });
        let (rx, ry) = (hx.await.unwrap(), hy.await.unwrap());
        let x_won = rx.status == 200;
        assert_eq!(
            (rx.status == 200) as u8 + (ry.status == 200) as u8,
            1,
            "round {round}: exactly one 200, got {} and {}",
            rx.status,
            ry.status
        );
        let winner = if x_won { &x } else { &y };
        assert_precondition_failed(if x_won { &ry } else { &rx });
        assert!(
            std::fs::read(&p).unwrap() == *winner,
            "round {round}: the file is not exactly the winner's bytes"
        );
        assert_eq!(
            names(e.dir.path()),
            ["cas.bin"],
            "round {round}: no temp beside it"
        );
    }
}

/// Two `If-None-Match: *` creates of a new path: exactly one wins, and the file is the winner's bytes.
/// row: K4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_create_only_has_one_winner() {
    let e = Execd::start(&[], &[]);
    let a = rest(&e);
    for round in 0..ROUNDS {
        let p = e.dir.path().join(format!("new-{round}.bin"));
        let (x, y) = (blob(0x11), blob(0x22));
        let (px, py) = (p.clone(), p.clone());
        let (bx, by) = (x.clone(), y.clone());
        let (ax, ay) = (a.clone(), a.clone());
        let hx = tokio::spawn(async move { put(&ax, &px, &[("If-None-Match", "*")], &bx).await });
        let hy = tokio::spawn(async move { put(&ay, &py, &[("If-None-Match", "*")], &by).await });
        let (rx, ry) = (hx.await.unwrap(), hy.await.unwrap());
        let x_won = rx.status == 201;
        assert_eq!(
            (rx.status == 201) as u8 + (ry.status == 201) as u8,
            1,
            "round {round}: exactly one 201, got {} and {}",
            rx.status,
            ry.status
        );
        assert_precondition_failed(if x_won { &ry } else { &rx });
        let winner = if x_won { &x } else { &y };
        assert!(
            std::fs::read(&p).unwrap() == *winner,
            "round {round}: not exactly the winner's bytes"
        );
    }
}

/// An unconditional write racing an `If-Match` write never tears the file: after both finish it is wholly one
/// writer's bytes. The unconditional write answers `200` and its bytes are the file; the `If-Match` one answers `200`
/// (it ran first) or `412` (it ran after, with a stale tag).
/// row: K4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unconditional_write_racing_if_match_never_tears() {
    let e = Execd::start(&[], &[]);
    let a = rest(&e);
    let p = e.dir.path().join("mix.bin");
    assert_won(&put(&a, &p, &[], &blob(0)).await, 201);
    for round in 0..ROUNDS {
        let tag = etag(&a, &p).await;
        let (x, y) = (blob(0x33), blob(0x44));
        let (px, py) = (p.clone(), p.clone());
        let (bx, by) = (x.clone(), y.clone());
        let (ax, ay) = (a.clone(), a.clone());
        let hx = tokio::spawn(async move { put(&ax, &px, &[], &bx).await });
        let hy = tokio::spawn(async move { put(&ay, &py, &[("If-Match", &tag)], &by).await });
        let (rx, ry) = (hx.await.unwrap(), hy.await.unwrap());
        assert_won(&rx, 200);
        // The unconditional write always lands: an `If-Match` write that won ran before it (its tag was the file's
        // tag only until then), and one that ran after it holds a stale tag and is refused. Either way the
        // unconditional bytes are the file, whole.
        if ry.status != 200 {
            assert_precondition_failed(&ry);
        }
        let got = std::fs::read(&p).unwrap();
        assert!(
            got == x,
            "round {round}: the file is not exactly the unconditional bytes ({} bytes)",
            got.len()
        );
    }
}

// ---- K5: archive upload is all-or-nothing ----

/// One ustar entry: `kind` b'0' file, b'5' dir.
fn entry(out: &mut Vec<u8>, name: &str, kind: u8, mode: u32, data: &[u8]) {
    let mut h = [0u8; 512];
    h[..name.len()].copy_from_slice(name.as_bytes());
    let oct = |v: u64, w: usize| format!("{v:0w$o}\0", w = w - 1).into_bytes();
    h[100..108].copy_from_slice(&oct(mode as u64, 8));
    h[108..116].copy_from_slice(&oct(0, 8));
    h[116..124].copy_from_slice(&oct(0, 8));
    h[124..136].copy_from_slice(&oct(data.len() as u64, 12));
    h[136..148].copy_from_slice(&oct(1_700_000_000, 12));
    h[148..156].copy_from_slice(b"        ");
    h[156] = kind;
    h[257..263].copy_from_slice(b"ustar\0");
    h[263..265].copy_from_slice(b"00");
    let sum: u32 = h.iter().map(|b| *b as u32).sum();
    h[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
    out.extend_from_slice(&h);
    out.extend_from_slice(data);
    out.resize(out.len().div_ceil(512) * 512, 0);
}

/// A tree of many files plus one big one, so extraction is not instant.
fn tar_of(fill: u8) -> Vec<u8> {
    let mut t = Vec::new();
    entry(&mut t, "sub/", b'5', 0o755, b"");
    for i in 0..64 {
        entry(
            &mut t,
            &format!("sub/f{i}.txt"),
            b'0',
            0o640,
            format!("new {fill} {i}").as_bytes(),
        );
    }
    entry(&mut t, "big.bin", b'0', 0o600, &vec![fill; 4 * 1024 * 1024]);
    t.extend_from_slice(&[0u8; 1024]);
    t
}

/// [`tar_of`] plus an entry that replaces the seeded `keep.txt` (mode 0644 on disk before, 0604 in the tar).
fn tar_replacing(fill: u8) -> Vec<u8> {
    let mut t = tar_of(fill);
    t.truncate(t.len() - 1024);
    entry(
        &mut t,
        "keep.txt",
        b'0',
        0o604,
        format!("replaced {fill}").as_bytes(),
    );
    t.extend_from_slice(&[0u8; 1024]);
    t
}

/// path -> (mode, bytes), for every file under `dir`.
fn snapshot(dir: &Path) -> BTreeMap<PathBuf, (u32, Vec<u8>)> {
    use std::os::unix::fs::PermissionsExt;
    fn walk(base: &Path, d: &Path, out: &mut BTreeMap<PathBuf, (u32, Vec<u8>)>) {
        for e in std::fs::read_dir(d).unwrap() {
            let e = e.unwrap();
            let p = e.path();
            let rel = p.strip_prefix(base).unwrap().to_path_buf();
            let m = e.metadata().unwrap();
            if m.is_dir() {
                out.insert(
                    rel.clone(),
                    (m.permissions().mode() & 0o7777, b"<dir>".to_vec()),
                );
                walk(base, &p, out);
            } else {
                out.insert(
                    rel,
                    (m.permissions().mode() & 0o7777, std::fs::read(&p).unwrap()),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, dir, &mut out);
    out
}

fn seed(dir: &Path) {
    std::fs::create_dir_all(dir.join("old/deep")).unwrap();
    std::fs::write(dir.join("keep.txt"), b"previous keep").unwrap();
    std::fs::write(dir.join("old/a.bin"), (0..=255u8).collect::<Vec<_>>()).unwrap();
    std::fs::write(dir.join("old/deep/b.txt"), b"previous b").unwrap();
}

/// Open a connection, send the head and the first `sent` bytes of `tar` (declaring all of it), and keep it open.
async fn start_upload(
    a: std::net::SocketAddr,
    d: &Path,
    tar: &[u8],
    sent: usize,
) -> tokio::net::TcpStream {
    let head = format!(
        "PUT {} HTTP/1.1\r\nHost: execd\r\nConnection: close\r\nContent-Type: application/x-tar\r\nContent-Length: {}\r\n\r\n",
        archive_url(d),
        tar.len()
    );
    let mut sock = tokio::net::TcpStream::connect(a).await.unwrap();
    // A server that refuses the upload closes early; `until_staging` then fails with a message that says so.
    let _ = sock.write_all(head.as_bytes()).await;
    let _ = sock.write_all(&tar[..sent]).await;
    let _ = sock.flush().await;
    sock
}

/// Poll (deadline-bounded) until the server has begun the upload: it has made an entry beside `d` to stage the
/// tree in. This is observing state, not waiting for time; a drop before it would race the request's start.
fn until_staging(parent: &Path, d: &Path) {
    let dname = d.file_name().unwrap().to_string_lossy().into_owned();
    let deadline = Instant::now() + Duration::from_secs(10);
    while names(parent).iter().all(|n| *n == dname) {
        assert!(
            Instant::now() < deadline,
            "the server never began staging the upload beside {}",
            d.display()
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Wait for the path's write lock, which an upload holds until it commits or cleans up (DESIGN K5), by writing to
/// the same path and waiting for the answer. The write changes nothing: an existing directory gets an archive with
/// no entries (`204`, merged into nothing); an absent path gets a write that needs a file that is not there
/// (`412`). When this returns the earlier upload is over, so its end state is the state to assert. No time-based
/// wait.
async fn settle(r: &Rest, d: &Path, existed: bool) {
    // A path that stays locked is a failure, not a hang.
    tokio::time::timeout(Duration::from_secs(30), settle_inner(r, d, existed))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "the write lock on {} was not released within 30 s",
                d.display()
            )
        });
}

async fn settle_inner(r: &Rest, d: &Path, existed: bool) {
    if existed {
        let empty = vec![0u8; 1024];
        let a = r
            .call_big(
                "PUT",
                &archive_url(d),
                &[("Content-Type", "application/x-tar")],
                &empty,
            )
            .await;
        assert_eq!(
            a.status,
            204,
            "an empty archive: {}",
            String::from_utf8_lossy(&a.body)
        );
    } else {
        let a = put(r, d, &[("If-Match", "\"settled\"")], b"x").await;
        assert_precondition_failed(&a);
    }
}

/// `d` is exactly `prev` (`None` = absent), and nothing else is beside it in `parent` but `others`.
fn assert_all_or_nothing(
    parent: &Path,
    d: &Path,
    prev: &Option<BTreeMap<PathBuf, (u32, Vec<u8>)>>,
    others: &[String],
) {
    let dname = d.file_name().unwrap().to_string_lossy().into_owned();
    match (prev, d.exists()) {
        (Some(p), true) => assert!(
            snapshot(d) == *p,
            "the target is not exactly its previous state"
        ),
        (Some(_), false) => panic!("the target existed before and vanished"),
        (None, true) => panic!(
            "a partial tree appeared at the target: {:?}",
            snapshot(d).keys().collect::<Vec<_>>()
        ),
        (None, false) => {}
    }
    let left: Vec<String> = names(parent)
        .into_iter()
        .filter(|n| *n != dname && !others.contains(n))
        .collect();
    assert!(
        left.is_empty(),
        "a temp directory is left beside the target: {left:?}"
    );
}

/// A client that drops the connection halfway through the tar body leaves an existing target byte-for-byte as it
/// was, with no temp beside it; the next full upload still works. The check runs after a write to the same path
/// has been answered, which it cannot be before the dropped upload released the path.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_upload_leaves_existing_target_unchanged() {
    let e = Execd::start(&[], &[]);
    let r = rest(&e);
    let parent = e.dir.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let d = parent.join("D");
    seed(&d);
    let prev = Some(snapshot(&d));
    let tar = tar_of(b'N');
    for fraction in [4, 2] {
        let sock = start_upload(r.addr, &d, &tar, tar.len() / fraction).await;
        until_staging(&parent, &d);
        drop(sock);
        settle(&r, &d, true).await;
        assert_all_or_nothing(&parent, &d, &prev, &[]);
    }
    let a = r
        .call_big(
            "PUT",
            &archive_url(&d),
            &[("Content-Type", "application/x-tar")],
            &tar,
        )
        .await;
    assert_eq!(
        a.status,
        204,
        "a full upload after the drops: {}",
        String::from_utf8_lossy(&a.body)
    );
    assert_eq!(
        std::fs::read(d.join("big.bin")).unwrap().len(),
        4 * 1024 * 1024
    );
    assert_eq!(std::fs::read(d.join("sub/f3.txt")).unwrap(), b"new 78 3");
}

/// The same drop when the target does not exist leaves it absent, never a partial tree.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_upload_leaves_new_target_absent() {
    let e = Execd::start(&[], &[]);
    let r = rest(&e);
    let parent = e.dir.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let d = parent.join("D");
    let tar = tar_of(b'M');
    // A quarter, a half, and all but the last block: still short bodies.
    for sent in [tar.len() / 4, tar.len() / 2, tar.len() - 512] {
        let sock = start_upload(r.addr, &d, &tar, sent).await;
        until_staging(&parent, &d);
        drop(sock);
        settle(&r, &d, false).await;
        assert_all_or_nothing(&parent, &d, &None, &[]);
    }
    let a = r
        .call_big(
            "PUT",
            &archive_url(&d),
            &[("Content-Type", "application/x-tar")],
            &tar,
        )
        .await;
    assert_eq!(
        a.status,
        204,
        "a full upload after the drops: {}",
        String::from_utf8_lossy(&a.body)
    );
    assert_eq!(std::fs::read(d.join("sub/f3.txt")).unwrap(), b"new 77 3");
}

/// A corrupt tar is `400 invalid_archive` and leaves an existing target as it was, or an absent one absent, with no
/// temp.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_tar_is_400_invalid_archive_and_leaves_nothing() {
    let e = Execd::start(&[], &[]);
    let r = rest(&e);
    let parent = e.dir.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let existing = parent.join("D");
    seed(&existing);
    let absent = parent.join("E");
    let prev = Some(snapshot(&existing));

    let mut bad_sum = tar_of(b'C');
    bad_sum[148..156].copy_from_slice(b"0000001\0"); // wrong checksum in the first header
    let mut garbage_mid = tar_of(b'C');
    let at = 512 * 21;
    garbage_mid[at..at + 512].fill(0xAB); // a header block that is noise, after valid entries
    let junk = vec![0x5Au8; 3000];

    for (what, body) in [
        ("bad checksum", bad_sum),
        ("garbage header mid-archive", garbage_mid),
        ("not a tar", junk),
    ] {
        for target in [&existing, &absent] {
            let a = r
                .call_big(
                    "PUT",
                    &archive_url(target),
                    &[("Content-Type", "application/x-tar")],
                    &body,
                )
                .await;
            assert_error(&a, 400, "invalid_archive");
        }
        settle(&r, &existing, true).await;
        settle(&r, &absent, false).await;
        assert_all_or_nothing(&parent, &existing, &prev, &[]);
        assert!(!absent.exists(), "{what}: the absent target appeared");
        assert_eq!(
            names(&parent),
            ["D"],
            "{what}: a temp directory is left beside the target"
        );
    }
}

/// Execd dies in the middle of applying an archive (`EXECD_TEST_FAULT`, `archive_apply=exit`: after the apply is
/// journaled in the state directory and its first rename is done). The next execd on the same `EXECD_STATE_DIR`
/// rolls the apply forward: the archive is fully applied (new and replaced files exact, the target's other files
/// kept), and no staging directory remains beside the target.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_mid_apply_is_rolled_forward_on_restart() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let fault = root.path().join("fault");
    std::fs::write(&fault, "archive_apply=exit\n").unwrap();
    let settings = [("EXECD_STATE_DIR", state.to_str().unwrap())];
    let parent = root.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let d = parent.join("D");
    seed(&d);
    // `sub/` and `big.bin` are new; `keep.txt` is replaced; `old/` is the target's own and is not in the tar.
    let before = snapshot(&d);
    let tar = tar_replacing(b'R');

    let mut first = Execd::start(&settings, &[("EXECD_TEST_FAULT", fault.to_str().unwrap())]);
    {
        // The server dies mid-answer: send the whole upload and read whatever comes, which may be nothing.
        let mut sock = tokio::net::TcpStream::connect(first.addr).await.unwrap();
        let bytes = request(
            "PUT",
            &archive_url(&d),
            &[("Content-Type", "application/x-tar")],
            &tar,
        );
        let (mut rd, mut wr) = sock.split();
        let write = async {
            let _ = wr.write_all(&bytes).await;
        };
        let read = async {
            let mut sink = Vec::new();
            let _ = rd.read_to_end(&mut sink).await;
        };
        tokio::join!(write, read);
    }
    // execd exits by itself at the fault; a server that never reaches it is a failure, not a hang.
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = first.child.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "execd never reached the apply fault"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(
        status.code(),
        Some(86),
        "execd did not exit at the apply fault"
    );

    // The restart, on the same state directory and without the fault.
    let second = Execd::start(&settings, &[]);
    let r = rest(&second);
    // The path's lock is the barrier: once a write to it is answered, recovery is over.
    settle(&r, &d, true).await;
    let after = snapshot(&d);
    for (path, kept) in &before {
        if path.starts_with("sub") || path == Path::new("big.bin") || path == Path::new("keep.txt")
        {
            continue;
        }
        assert_eq!(
            after.get(path),
            Some(kept),
            "{}: the target's other files are kept",
            path.display()
        );
    }
    assert_eq!(
        after[Path::new("big.bin")],
        (0o600, vec![b'R'; 4 * 1024 * 1024]),
        "big.bin applied"
    );
    assert_eq!(
        after[Path::new("keep.txt")],
        (0o604, b"replaced 82".to_vec()),
        "keep.txt (a replaced file) applied in full"
    );
    assert_eq!(after[Path::new("sub")].0, 0o755, "sub/ applied");
    for i in 0..64 {
        let want = format!("new {} {i}", b'R');
        assert_eq!(
            after[Path::new(&format!("sub/f{i}.txt"))],
            (0o640, want.into_bytes()),
            "sub/f{i}.txt applied in full"
        );
    }
    assert_eq!(
        names(&parent),
        ["D"],
        "a staging directory remains beside the target"
    );
}

/// A write to a path inside an upload's target waits for the upload (DESIGN K5: held under the path's write lock
/// until commit). The upload is parked after it is staged and checked, just before its commit
/// (`archive_before_commit`), and the test waits for the park, not for time. A create-only `PUT` of a file the
/// archive contains is then issued; the server says it has arrived and is waiting on the path's lock
/// (`lock_wait`), and it must still be pending after an unrelated request has been answered (the server is alive
/// and serving). Then the upload is released: it answers `204`, and the held `PUT` answers `412` because it saw
/// the applied archive (its result is the final state). A lock released after staging would have let the `PUT`
/// create the file first (`201`) and the archive overwrite it, and the `PUT` would never have been seen waiting.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_inside_a_live_upload_waits_for_its_commit() {
    let scratch = tempfile::tempdir().unwrap();
    let (fault, hold, waited) = (
        scratch.path().join("fault"),
        scratch.path().join("hold"),
        scratch.path().join("waited"),
    );
    std::fs::write(&hold, b"").unwrap();
    std::fs::write(
        &fault,
        format!(
            "archive_before_commit={}\nlock_wait={}\n",
            hold.display(),
            waited.display()
        ),
    )
    .unwrap();
    let e = Execd::start(&[], &[("EXECD_TEST_FAULT", fault.to_str().unwrap())]);
    let r = rest(&e);
    let parent = e.dir.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let d = parent.join("D");
    seed(&d);
    let tar = tar_of(b'W');
    // The whole body: the upload is complete and checked, and is held at its commit.
    let mut sock = start_upload(r.addr, &d, &tar, tar.len()).await;
    let parked = scratch.path().join("hold.parked");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !parked.exists() {
        assert!(
            Instant::now() < deadline,
            "the upload never reached its commit"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    let inside = d.join("sub/f0.txt");
    let waiting = {
        let (r, inside) = (r.clone(), inside.clone());
        tokio::spawn(async move { put(&r, &inside, &[("If-None-Match", "*")], b"early").await })
    };
    // The server reports the write has arrived and is waiting for the path.
    let deadline = Instant::now() + Duration::from_secs(30);
    while !std::fs::read_to_string(&waited)
        .unwrap_or_default()
        .contains(inside.to_str().unwrap())
    {
        assert!(
            Instant::now() < deadline,
            "the write inside the target never arrived at the path's lock"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    // An unrelated request is answered while both are in flight, so the server is serving, and the write is
    // still waiting.
    let other = e.dir.path().join("other.txt");
    assert_won(&put(&r, &other, &[], b"unrelated").await, 201);
    assert!(
        !waiting.is_finished(),
        "the write inside the target answered while the upload was still open"
    );
    assert!(
        !inside.exists(),
        "the write inside the target landed before the upload committed"
    );

    // Release the upload: it commits.
    std::fs::remove_file(&hold).unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), sock.read_to_end(&mut raw))
        .await
        .expect("the upload answers within 30 s")
        .unwrap();
    let up = support::http::parse(&raw);
    assert_eq!(
        up.status,
        204,
        "the upload: {}",
        String::from_utf8_lossy(&up.body)
    );

    let w = tokio::time::timeout(Duration::from_secs(30), waiting)
        .await
        .expect("the waiting write answers within 30 s after the commit")
        .unwrap();
    assert_precondition_failed(&w);
    assert_eq!(
        std::fs::read(&inside).unwrap(),
        b"new 87 0",
        "the archive's bytes are the file"
    );
}

/// A connection cut after the archive's end marker, in the padding the declared length still owes, is a cut upload:
/// the body is read to its real end before anything commits, so nothing lands.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upload_cut_after_the_end_marker_changes_nothing() {
    let e = Execd::start(&[], &[]);
    let r = rest(&e);
    let parent = e.dir.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let d = parent.join("D");
    seed(&d);
    let prev = Some(snapshot(&d));
    let tar = tar_of(b'E');
    // The head declares 4 KiB more than is sent: the whole archive and its end marker arrive, the padding does not.
    let head = format!(
        "PUT {} HTTP/1.1\r\nHost: execd\r\nConnection: close\r\nContent-Type: application/x-tar\r\nContent-Length: {}\r\n\r\n",
        archive_url(&d),
        tar.len() + 4096
    );
    let mut sock = tokio::net::TcpStream::connect(r.addr).await.unwrap();
    sock.write_all(head.as_bytes()).await.unwrap();
    sock.write_all(&tar).await.unwrap();
    sock.write_all(&[0u8; 100]).await.unwrap();
    sock.flush().await.unwrap();
    until_staging(&parent, &d);
    drop(sock);
    settle(&r, &d, true).await;
    assert_all_or_nothing(&parent, &d, &prev, &[]);
}

/// A delete inside a live upload waits for its commit, as a write does: it is reported waiting on the path, and it
/// finds the file the archive put there.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_inside_a_live_upload_waits_for_its_commit() {
    let scratch = tempfile::tempdir().unwrap();
    let (fault, hold, waited) = (
        scratch.path().join("fault"),
        scratch.path().join("hold"),
        scratch.path().join("waited"),
    );
    std::fs::write(&hold, b"").unwrap();
    std::fs::write(
        &fault,
        format!(
            "archive_before_commit={}\nlock_wait={}\n",
            hold.display(),
            waited.display()
        ),
    )
    .unwrap();
    let e = Execd::start(&[], &[("EXECD_TEST_FAULT", fault.to_str().unwrap())]);
    let r = rest(&e);
    let parent = e.dir.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let d = parent.join("D");
    seed(&d);
    let tar = tar_of(b'D');
    let mut sock = start_upload(r.addr, &d, &tar, tar.len()).await;
    let parked = scratch.path().join("hold.parked");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !parked.exists() {
        assert!(
            Instant::now() < deadline,
            "the upload never reached its commit"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let inside = d.join("sub/f1.txt");
    let waiting = {
        let (r, inside) = (r.clone(), inside.clone());
        tokio::spawn(async move { r.call("DELETE", &files_url(&inside), &[], b"").await })
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while !std::fs::read_to_string(&waited)
        .unwrap_or_default()
        .contains(inside.to_str().unwrap())
    {
        assert!(
            Instant::now() < deadline,
            "the delete inside the target never arrived at the path's lock"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(
        !waiting.is_finished(),
        "the delete answered while the upload was open"
    );
    std::fs::remove_file(&hold).unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), sock.read_to_end(&mut raw))
        .await
        .expect("the upload answers within 30 s")
        .unwrap();
    assert_eq!(support::http::parse(&raw).status, 204);
    let w = tokio::time::timeout(Duration::from_secs(30), waiting)
        .await
        .expect("the waiting delete answers within 30 s after the commit")
        .unwrap();
    assert_eq!(w.status, 204, "{}", String::from_utf8_lossy(&w.body));
    assert!(
        !inside.exists(),
        "the delete removed the file the archive put there"
    );
}

/// A write its condition refuses is refused before it makes anything: no parent directory is left behind.
/// row: K4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_create_leaves_no_parent_directories() {
    let e = Execd::start(&[], &[]);
    let r = rest(&e);
    let p = e.dir.path().join("work/new/deeper/f.txt");
    let a = put(&r, &p, &[("If-Match", "*")], b"x").await;
    assert_precondition_failed(&a);
    assert!(
        !e.dir.path().join("work").exists(),
        "a refused write made directories"
    );
}

/// A write that is sure to hold its path's lock: its first bytes are enough to be staged, so its temporary file
/// appears in `parent`, and the rest is never sent until the caller sends it.
async fn holding(a: std::net::SocketAddr, path: &Path, parent: &Path) -> tokio::net::TcpStream {
    let head = format!(
        "PUT {} HTTP/1.1\r\nHost: execd\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        files_url(path),
        BODY + 1
    );
    let mut sock = tokio::net::TcpStream::connect(a).await.unwrap();
    sock.write_all(head.as_bytes()).await.unwrap();
    sock.write_all(&blob(b'h')).await.unwrap();
    until_file(parent, |_| {
        names(parent).iter().any(|n| n.starts_with(".execd-"))
    })
    .await;
    sock
}

async fn until_file(p: &Path, ok: impl Fn(&Path) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !ok(p) {
        assert!(Instant::now() < deadline, "waiting on {}", p.display());
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// A server whose fault file makes it report each path a request waits for.
fn reporting_waits(scratch: &Path) -> (Execd, PathBuf) {
    let (fault, waited) = (scratch.join("fault"), scratch.join("waited"));
    std::fs::write(&fault, format!("lock_wait={}\n", waited.display())).unwrap();
    let e = Execd::start(&[], &[("EXECD_TEST_FAULT", fault.to_str().unwrap())]);
    (e, waited)
}

fn waits_for(path: &Path) -> impl Fn(&Path) -> bool {
    let line = format!("{}\n", path.display());
    move |f| {
        std::fs::read_to_string(f)
            .unwrap_or_default()
            .contains(&line)
    }
}

/// `w/link/../f` is `other/f` to the kernel, and so to the lock.
/// row: K4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spelling_through_a_link_and_dot_dot_waits_for_the_files_lock() {
    let scratch = tempfile::tempdir().unwrap();
    let (e, waited) = reporting_waits(scratch.path());
    let root = std::fs::canonicalize(e.dir.path()).unwrap();
    std::fs::create_dir_all(root.join("w")).unwrap();
    std::fs::create_dir_all(root.join("other/sub")).unwrap();
    std::os::unix::fs::symlink("../other/sub", root.join("w/link")).unwrap();
    let held = holding(rest(&e).addr, &root.join("other/f"), &root.join("other")).await;
    let second = {
        let (r, p) = (rest(&e), root.join("w/link/../f"));
        tokio::spawn(async move { put(&r, &p, &[], b"through-link").await })
    };
    until_file(&waited, waits_for(&root.join("other/f"))).await;
    assert!(!second.is_finished() && !root.join("other/f").exists());
    drop(held);
    assert_won(&second.await.unwrap(), 201);
}

/// An upload waiting for `D` is not passed by a write under `D` that arrives after it.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_is_not_overtaken_by_later_writes_under_it() {
    let scratch = tempfile::tempdir().unwrap();
    let (e, waited) = reporting_waits(scratch.path());
    let d = std::fs::canonicalize(e.dir.path()).unwrap().join("D");
    std::fs::create_dir(&d).unwrap();
    let started = Instant::now();
    let mut first = holding(rest(&e).addr, &d.join("a"), &d).await;
    // Small enough to be sent whole while the server, waiting for the lock, reads none of it.
    let mut tar = Vec::new();
    entry(&mut tar, "u", b'0', 0o644, b"x");
    tar.extend_from_slice(&[0; 1024]);
    let mut upload = start_upload(rest(&e).addr, &d, &tar, tar.len()).await;
    until_file(&waited, waits_for(&d)).await;
    let later = {
        let (r, p) = (rest(&e), d.join("b"));
        tokio::spawn(async move { put(&r, &p, &[], b"later").await })
    };
    until_file(&waited, waits_for(&d.join("b"))).await;
    first.write_all(b"h").await.unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), upload.read_to_end(&mut raw))
        .await
        .expect("the upload answers")
        .unwrap();
    assert_eq!(support::http::parse(&raw).status, 204);
    // Each step here was the lock's doing: nothing waited for an upload to be given up on.
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "{:?}",
        started.elapsed()
    );
    assert_won(&later.await.unwrap(), 201);
}
