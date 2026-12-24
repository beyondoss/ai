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
use support::http::{Answer, request, send};
use support::points::{Points, assert_died};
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

/// Clients that leave while their requests wait for a path cost nothing when their turn comes: no journal, no
/// stage and no process for an upload, no temporary file for a write. One that stayed behind them is served.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_left_while_waiting_for_a_path_costs_no_disk_work() {
    const LEFT: usize = 50;
    let points = Points::new();
    let state = tempfile::tempdir().unwrap();
    let e = Execd::start(
        &[("EXECD_STATE_DIR", state.path().to_str().unwrap())],
        &[points.env()],
    );
    let r = rest(&e);
    let parent = e.dir.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let d = parent.join("D");
    seed(&d);
    let tar = tar_of(b'L');
    let f = parent.join("f");
    let body = blob(b'L');

    // Each holder has sent half its body: its path is locked until the rest arrives.
    for upload in [true, false] {
        let (path, url, content, whole) = if upload {
            (&d, archive_url(&d), "application/x-tar", &tar)
        } else {
            (&f, files_url(&f), "application/octet-stream", &body)
        };
        let head = format!(
            "PUT {url} HTTP/1.1\r\nHost: execd\r\nConnection: close\r\nContent-Type: {content}\r\n\
             Content-Length: {}\r\n\r\n",
            whole.len()
        );
        let half = &whole[..whole.len() / 2];
        let start = async || {
            let mut sock = tokio::net::TcpStream::connect(r.addr).await.unwrap();
            sock.write_all(head.as_bytes()).await.unwrap();
            sock.write_all(&half[..1024]).await.unwrap();
            sock
        };
        let waiting = || {
            points
                .arrivals("path.waiting")
                .iter()
                .filter(|a| a.who == path.display().to_string())
                .count()
        };
        let mut holder = start().await;
        points.reached_by("path.granted", path).await;
        let mut left = Vec::new();
        for _ in 0..LEFT {
            left.push(start().await);
        }
        points
            .until("every client waits", |_| waiting() == LEFT)
            .await;
        drop(left);
        let stays = {
            let (r, url, whole) = (r.clone(), url.clone(), whole.clone());
            tokio::spawn(async move {
                r.call_big("PUT", &url, &[("Content-Type", content)], &whole)
                    .await
            })
        };
        points
            .until("the one that stays waits", |_| waiting() == LEFT + 1)
            .await;
        holder.write_all(&whole[1024..]).await.unwrap();
        let mut raw = Vec::new();
        holder.read_to_end(&mut raw).await.unwrap();
        assert!(raw.starts_with(b"HTTP/1.1 20"), "the holder: {raw:?}");
        let a = tokio::time::timeout(Duration::from_secs(60), stays)
            .await
            .expect("the one that stayed was not answered")
            .unwrap();
        assert!(a.status < 300, "{}", String::from_utf8_lossy(&a.body));
    }
    // The holder's and the one that stayed, of each kind, and none for the {LEFT} that left.
    assert_eq!(points.count("upload.journal.mkdir"), 2, "journals made");
    assert_eq!(points.count("files.create"), 2, "files staged");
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

/// The hand-over of the archive to `tar` fails between two members, which `tar` reads as a whole archive: the
/// upload is an error and nothing of it is applied.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archive_not_wholly_handed_to_tar_is_not_applied() {
    let points = Points::new();
    points.short_half("upload.stage.write");
    let e = Execd::start(&[], &[points.env()]);
    let mut tar = Vec::new();
    entry(&mut tar, "f1", b'0', 0o644, b"one");
    entry(&mut tar, "f2", b'0', 0o644, b"two");
    tar.extend_from_slice(&[0u8; 1024]);
    let d = e.dir.path().join("D");
    std::fs::create_dir(&d).unwrap();
    let a = rest(&e)
        .call_big(
            "PUT",
            &archive_url(&d),
            &[("Content-Type", "application/x-tar")],
            &tar,
        )
        .await;
    assert_error(&a, 500, "internal_error");
    assert_eq!(names(&d), Vec::<String>::new());
}

/// An apply held at its point holds its own request only: the point is in a task, which gives up its thread. Red where
/// the point holds the thread, the one that serves.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_apply_holds_no_other_request() {
    let points = Points::new();
    let e = Execd::start(&[], &[points.env()]);
    let d = e.dir.path().join("D");
    seed(&d);
    points.hold("upload.apply");
    let (addr, url, tar) = (rest(&e).addr, archive_url(&d), tar_replacing(b'R'));
    let upload = tokio::spawn(async move {
        let headers = [("Content-Type", "application/x-tar")];
        send(addr, "PUT", &url, &headers, &tar).await
    });
    points.reached("upload.apply", 1).await;
    // A hang is the failure, not a slow answer.
    let up = tokio::time::timeout(
        Duration::from_secs(30),
        send(addr, "GET", "/livez", &[], b""),
    )
    .await
    .expect("livez waited behind an upload's apply");
    assert_eq!(up.status, 200);
    points.release("upload.apply");
    let done = upload.await.unwrap();
    let body = String::from_utf8_lossy(&done.body);
    assert_eq!(done.status, 204, "{body}");
}

/// Execd dies in the middle of applying an archive: after the apply is journaled in the state directory and its
/// first step is done (`upload.step`, one step a run). The next execd on the same `EXECD_STATE_DIR`
/// rolls the apply forward: the archive is fully applied (new and replaced files exact, the target's other files
/// kept), and no staging directory remains beside the target.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_mid_apply_is_rolled_forward_on_restart() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let points = Points::new();
    points.set("upload.chunk_steps", 1);
    points.die_at("upload.step", 2);
    let settings = [("EXECD_STATE_DIR", state.to_str().unwrap())];
    let parent = root.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let d = parent.join("D");
    seed(&d);
    // `sub/` and `big.bin` are new; `keep.txt` is replaced; `old/` is the target's own and is not in the tar.
    let before = snapshot(&d);
    let tar = tar_replacing(b'R');

    let mut first = Execd::start(&settings, &[points.env()]);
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
    assert_died(status);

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
    let points = Points::new();
    points.hold("upload.staged");
    let e = Execd::start(&[], &[points.env()]);
    let r = rest(&e);
    let parent = e.dir.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let d = parent.join("D");
    seed(&d);
    let tar = tar_of(b'W');
    // The whole body: the upload is complete and checked, and is held at its commit.
    let mut sock = start_upload(r.addr, &d, &tar, tar.len()).await;
    points.reached("upload.staged", 1).await;

    let inside = d.join("sub/f0.txt");
    let waiting = {
        let (r, inside) = (r.clone(), inside.clone());
        tokio::spawn(async move { put(&r, &inside, &[("If-None-Match", "*")], b"early").await })
    };
    // The server reports the write has arrived and is waiting for the path.
    points.reached_by("path.waiting", &inside).await;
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
    points.release("upload.staged");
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
    let points = Points::new();
    points.hold("upload.staged");
    let e = Execd::start(&[], &[points.env()]);
    let r = rest(&e);
    let parent = e.dir.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let d = parent.join("D");
    seed(&d);
    let tar = tar_of(b'D');
    let mut sock = start_upload(r.addr, &d, &tar, tar.len()).await;
    points.reached("upload.staged", 1).await;
    let inside = d.join("sub/f1.txt");
    let waiting = {
        let (r, inside) = (r.clone(), inside.clone());
        tokio::spawn(async move { r.call("DELETE", &files_url(&inside), &[], b"").await })
    };
    points.reached_by("path.waiting", &inside).await;
    assert!(
        !waiting.is_finished(),
        "the delete answered while the upload was open"
    );
    points.release("upload.staged");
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

// ---- K5: an apply that ends in an error is over; only a crash leaves one for the next start ----

/// An upload of `a/f1` and `b/f2` into `D`, held after its checks; a test adds its faults to `points`.
struct Parked {
    points: Points,
    scratch: tempfile::TempDir,
    target: PathBuf,
    state: PathBuf,
}

impl Parked {
    fn new() -> Self {
        let scratch = tempfile::tempdir().unwrap();
        let p = scratch.path();
        let target = p.join("D");
        for d in ["a", "b"] {
            std::fs::create_dir_all(target.join(d)).unwrap();
        }
        std::fs::write(target.join("a/f1"), "old").unwrap();
        std::fs::write(target.join("b/f2"), "old").unwrap();
        let points = Points::new();
        points.hold("upload.staged");
        let state = p.join("state");
        Self {
            points,
            target,
            state,
            scratch,
        }
    }

    fn start(&self, faulted: bool) -> Execd {
        let env = [self.points.env()];
        Execd::start(
            &[("EXECD_STATE_DIR", self.state.to_str().unwrap())],
            if faulted { &env } else { &[] },
        )
    }

    /// Send the upload and, once its stage holds both files, make the second move fail (a command in the
    /// sandbox, which no lock orders, puts a directory where it lands). The upload is still parked.
    async fn send_and_break(&self, e: &Execd) -> tokio::net::TcpStream {
        let mut tar = Vec::new();
        entry(&mut tar, "a/f1", b'0', 0o644, b"STAGED-1");
        entry(&mut tar, "b/f2", b'0', 0o644, b"STAGED-2");
        tar.extend_from_slice(&[0u8; 1024]);
        let bytes = request(
            "PUT",
            &archive_url(&self.target),
            &[("Content-Type", "application/x-tar")],
            &tar,
        );
        let mut sock = tokio::net::TcpStream::connect(e.addr).await.unwrap();
        sock.write_all(&bytes).await.unwrap();
        let parent = self.scratch.path();
        let deadline = Instant::now() + Duration::from_secs(30);
        while !stages(parent).iter().any(|s| s.join("b/f2").exists()) {
            assert!(Instant::now() < deadline, "never staged");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // The checks run after the last byte is staged; the park is after them.
        tokio::time::sleep(Duration::from_millis(1000)).await;
        std::fs::remove_file(self.target.join("b/f2")).unwrap();
        std::fs::create_dir(self.target.join("b/f2")).unwrap();
        sock
    }

    fn release(&self) {
        self.points.release("upload.staged");
    }

    /// Whether a record holds the apply's steps.
    fn committed(&self) -> bool {
        std::fs::read_dir(self.state.join("archive")).is_ok_and(|d| {
            d.flatten()
                .any(|f| std::fs::read_to_string(f.path()).is_ok_and(|s| s.contains("\"steps\":[")))
        })
    }

    fn records(&self) -> usize {
        std::fs::read_dir(self.state.join("archive")).map_or(0, Iterator::count)
    }

    /// The client's own repair, and newer content.
    fn repair_on_disk(&self) {
        std::fs::remove_dir(self.target.join("b/f2")).unwrap();
        std::fs::write(self.target.join("b/f2"), "NEWER").unwrap();
    }

    fn f2(&self) -> String {
        std::fs::read_to_string(self.target.join("b/f2")).unwrap()
    }
}

fn stages(parent: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(parent)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .contains(".upload-")
        })
        .collect()
}

/// The status and body of the answer on `sock`.
async fn answer_on(sock: &mut tokio::net::TcpStream) -> (u16, serde_json::Value) {
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(30), sock.read(&mut buf))
            .await
            .expect("an answer")
            .unwrap();
        assert!(n > 0, "the connection closed without an answer");
        raw.extend_from_slice(&buf[..n]);
        let text = String::from_utf8_lossy(&raw);
        if let Some((head, body)) = text.split_once("\r\n\r\n")
            && let Ok(v) = serde_json::from_str(body)
        {
            return (head.split(' ').nth(1).unwrap().parse().unwrap(), v);
        }
    }
}

async fn exited_at_fault(e: &mut Execd) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(status) = e.child.try_wait().unwrap() {
            assert_died(status);
            return;
        }
        assert!(Instant::now() < deadline, "execd never reached the fault");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// An apply that fails says exactly what is in place, leaves no record and no stage, and a restart changes nothing:
/// a later, acknowledged write stands. The same when the client left before the failure.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_apply_is_reported_and_never_replayed() {
    for client_stays in [true, false] {
        // The second park is past the commit, where a client that leaves no longer cancels the upload.
        let up = Parked::new();
        up.points.hold("upload.journaled");
        let e = up.start(true);
        let mut sock = up.send_and_break(&e).await;
        up.release();
        let deadline = Instant::now() + Duration::from_secs(30);
        while !up.committed() {
            assert!(Instant::now() < deadline, "never committed");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let answered = if client_stays {
            up.points.release("upload.journaled");
            Some(answer_on(&mut sock).await)
        } else {
            drop(sock);
            tokio::time::sleep(Duration::from_millis(300)).await;
            up.points.release("upload.journaled");
            // Nobody is answered: the record going is the upload being over.
            let deadline = Instant::now() + Duration::from_secs(10);
            while up.records() != 0 && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            None
        };
        std::fs::remove_dir(up.target.join("b/f2")).unwrap();
        // The path's lock is the barrier: answered once the upload is over.
        let w = put(&rest(&e), &up.target.join("b/f2"), &[], b"NEWER").await;
        assert_won(&w, 201);
        let (records, left) = (up.records(), stages(up.scratch.path()));
        drop(e);
        let e = up.start(false);
        settle(&rest(&e), &up.target, true).await;
        assert_eq!(up.f2(), "NEWER", "the restart replayed a failed upload");
        assert_eq!(records, 0, "a record of a failed upload was left");
        assert_eq!(left, Vec::<PathBuf>::new(), "a stage was left");
        assert_eq!(
            std::fs::read_to_string(up.target.join("a/f1")).unwrap(),
            "STAGED-1"
        );
        if let Some((status, body)) = answered {
            assert_eq!(status, 500, "{body}");
            let path = |p: &str| up.target.join(p).display().to_string();
            assert_eq!(body["error"]["applied"], serde_json::json!([path("a/f1")]));
            assert_eq!(
                body["error"]["not_applied"],
                serde_json::json!([path("b/f2")])
            );
            let message = body["error"]["message"].as_str().unwrap();
            assert!(message.contains("part of it is in place"), "{message}");
        }
    }
}

/// A record that cannot be removed replays nothing: its stage is gone before the answer.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_that_cannot_be_removed_replays_nothing() {
    let up = Parked::new();
    up.points.fail("upload.record.remove", nix::libc::EIO);
    let e = up.start(true);
    let mut sock = up.send_and_break(&e).await;
    up.release();
    assert_eq!(answer_on(&mut sock).await.0, 500);
    assert_eq!(up.records(), 1, "the fault left the record");
    assert!(e.log().contains("archive journal cannot be removed"));
    up.repair_on_disk();
    drop(e);
    let e = up.start(false);
    settle(&rest(&e), &up.target, true).await;
    assert_eq!(up.f2(), "NEWER", "the restart replayed a failed upload");
    assert_eq!(up.records(), 0);
}

/// The record of an apply that is over runs nothing at all: not even its `mkdir`s, which need no stage and would
/// remake a directory deleted since (`file_kernel::archive_replays`).
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_left_record_does_not_remake_a_deleted_directory() {
    let scratch = tempfile::tempdir().unwrap();
    let state = scratch.path().join("state");
    let points = Points::new();
    points.fail("upload.record.remove", nix::libc::EIO);
    let settings = [("EXECD_STATE_DIR", state.to_str().unwrap())];
    let e = Execd::start(&settings, &[points.env()]);
    let target = scratch.path().join("a/b/out");
    let mut tar = Vec::new();
    entry(&mut tar, "f", b'0', 0o644, b"x");
    tar.extend_from_slice(&[0u8; 1024]);
    let a = rest(&e).call("PUT", &archive_url(&target), &[], &tar).await;
    assert_eq!(a.status, 204, "{}", String::from_utf8_lossy(&a.body));
    std::fs::remove_dir_all(scratch.path().join("a")).unwrap();
    drop(e);
    let e = Execd::start(&settings, &[]);
    // The record going is recovery being over.
    let deadline = Instant::now() + Duration::from_secs(30);
    while std::fs::read_dir(state.join("archive")).unwrap().count() != 0 {
        assert!(Instant::now() < deadline, "the record is still there");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !scratch.path().join("a").exists(),
        "a finished upload ran again"
    );
    drop(e);
}

/// Neither the record nor the stage can be retired: the answer says so, a write that would wait on the path, or
/// already does, is refused with the reason, and once the retirement works the path is writable again.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_that_cannot_be_retired_refuses_writes_until_it_is() {
    let up = Parked::new();
    up.points.fail("upload.record.remove", nix::libc::EIO);
    up.points.fail("upload.stage.rename", nix::libc::EIO);
    let e = up.start(true);
    let mut sock = up.send_and_break(&e).await;
    let (r, f2) = (rest(&e), up.target.join("b/f2"));
    // One write is already waiting on the upload's lock when it gets stuck.
    let queued = {
        let (r, f2) = (r.clone(), f2.clone());
        tokio::spawn(async move { put(&r, &f2, &[], b"NEWER").await })
    };
    up.points.reached_by("path.waiting", &f2).await;
    up.release();
    let (status, body) = answer_on(&mut sock).await;
    assert_eq!(status, 500, "{body}");
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.contains("path_stuck"), "{message}");
    let within = |w| tokio::time::timeout(Duration::from_secs(5), w);
    let a = within(queued)
        .await
        .expect("the queued write was left hanging");
    assert_error(&a.unwrap(), 503, "path_stuck");
    let a = tokio::time::timeout(Duration::from_secs(5), put(&r, &f2, &[], b"NEWER"))
        .await
        .expect("a later write was left hanging");
    assert_error(&a, 503, "path_stuck");
    assert_eq!(up.records(), 1);

    // The cause goes: the background retry retires the upload and lets the path go.
    up.points.clear();
    std::fs::remove_dir(&f2).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let a = put(&r, &f2, &[], b"NEWER").await;
        if a.status == 201 {
            break;
        }
        assert_error(&a, 503, "path_stuck");
        assert!(Instant::now() < deadline, "the path was never unlocked");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(up.records(), 0);
    assert_eq!(stages(up.scratch.path()), Vec::<PathBuf>::new());
}

/// Execd dies after a step has failed and before the upload is retired: no answer was given, so the next start
/// takes it for interrupted and runs it, before any request for the path.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_before_the_failure_is_decided_is_an_interrupted_apply() {
    let up = Parked::new();
    up.points.die("upload.failed");
    let mut e = up.start(true);
    let _sock = up.send_and_break(&e).await;
    up.release();
    exited_at_fault(&mut e).await;
    std::fs::remove_dir(up.target.join("b/f2")).unwrap();
    let e = up.start(false);
    settle(&rest(&e), &up.target, true).await;
    assert_eq!(up.f2(), "STAGED-2");
    assert_eq!(up.records(), 0);
}

/// Execd dies with the stage renamed away and the record still there: nothing runs, and both are cleaned.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_between_retiring_the_stage_and_the_record_replays_nothing() {
    let up = Parked::new();
    up.points.die("upload.stage_retired");
    let mut e = up.start(true);
    let _sock = up.send_and_break(&e).await;
    up.release();
    exited_at_fault(&mut e).await;
    assert_eq!(up.records(), 1);
    up.repair_on_disk();
    let e = up.start(false);
    settle(&rest(&e), &up.target, true).await;
    assert_eq!(up.f2(), "NEWER");
    assert_eq!(up.records(), 0);
    let left: Vec<String> = names(up.scratch.path())
        .into_iter()
        .filter(|n| n.starts_with(".upload-"))
        .collect();
    assert_eq!(left, Vec::<String>::new());
}

/// With a state directory, an upload that cannot be journaled changes nothing and says so.
/// row: K5
#[tokio::test]
async fn an_upload_that_cannot_be_journaled_is_refused() {
    let scratch = tempfile::tempdir().unwrap();
    let state = scratch.path().join("state");
    std::fs::create_dir(&state).unwrap();
    // A file where the journal's directory goes.
    std::fs::write(state.join("archive"), "").unwrap();
    let e = Execd::start(&[("EXECD_STATE_DIR", state.to_str().unwrap())], &[]);
    let target = scratch.path().join("out");
    let mut tar = Vec::new();
    entry(&mut tar, "f", b'0', 0o644, b"x");
    tar.extend_from_slice(&[0u8; 1024]);
    let a = rest(&e).call("PUT", &archive_url(&target), &[], &tar).await;
    assert_error(&a, 500, "internal_error");
    assert!(!target.exists());
    assert_eq!(names(scratch.path()), ["state"], "no stage is left");
}

/// The stage's name does not hold the target's, so a target as long as a name can be takes an upload.
#[tokio::test]
async fn an_upload_to_the_longest_name_works() {
    let e = Execd::start(&[], &[]);
    let target = e.dir.path().join("n".repeat(255));
    let mut tar = Vec::new();
    entry(&mut tar, "f", b'0', 0o644, b"x");
    tar.extend_from_slice(&[0u8; 1024]);
    let a = rest(&e).call("PUT", &archive_url(&target), &[], &tar).await;
    assert_eq!(a.status, 204, "{}", String::from_utf8_lossy(&a.body));
    assert_eq!(std::fs::read(target.join("f")).unwrap(), b"x");
}

/// One symlink and one member whose name has 500,000 components: refused, and the server answers meanwhile
/// (checking it used to hash every prefix of the name on the runtime thread, over a minute).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_of_half_a_million_components_is_refused_without_stopping_the_server() {
    let e = Execd::start(&[], &[]);
    let body = format!(" path={}f\n", "a/".repeat(500_000));
    let mut len = body.len() + 1;
    while len.to_string().len() + body.len() != len {
        len = len.to_string().len() + body.len();
    }
    let mut tar = Vec::new();
    entry(&mut tar, "l", b'2', 0o777, b"");
    entry(
        &mut tar,
        "pax",
        b'x',
        0o644,
        format!("{len}{body}").as_bytes(),
    );
    entry(&mut tar, "f", b'0', 0o644, b"x");
    tar.extend_from_slice(&[0u8; 1024]);
    let r = rest(&e);
    let url = archive_url(&e.dir.path().join("t"));
    let upload = tokio::spawn(async move { r.call_big("PUT", &url, &[], &tar).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let health = tokio::time::timeout(
        Duration::from_secs(5),
        rest(&e).call("GET", "/healthz", &[], b""),
    )
    .await;
    assert_eq!(health.expect("the server stopped answering").status, 200);
    let a = tokio::time::timeout(Duration::from_secs(30), upload)
        .await
        .expect("the upload was not answered")
        .unwrap();
    assert_error(&a, 400, "invalid_archive");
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

/// A server that tells its director each path a request waits for.
fn reporting_waits() -> (Execd, Points) {
    let points = Points::new();
    (Execd::start(&[], &[points.env()]), points)
}

/// `w/link/../f` is `other/f` to the kernel, and so to the lock.
/// row: K4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spelling_through_a_link_and_dot_dot_waits_for_the_files_lock() {
    let (e, waited) = reporting_waits();
    let root = std::fs::canonicalize(e.dir.path()).unwrap();
    std::fs::create_dir_all(root.join("w")).unwrap();
    std::fs::create_dir_all(root.join("other/sub")).unwrap();
    std::os::unix::fs::symlink("../other/sub", root.join("w/link")).unwrap();
    let held = holding(rest(&e).addr, &root.join("other/f"), &root.join("other")).await;
    let second = {
        let (r, p) = (rest(&e), root.join("w/link/../f"));
        tokio::spawn(async move { put(&r, &p, &[], b"through-link").await })
    };
    waited
        .reached_by("path.waiting", &root.join("other/f"))
        .await;
    assert!(!second.is_finished() && !root.join("other/f").exists());
    drop(held);
    assert_won(&second.await.unwrap(), 201);
}

/// An upload waiting for `D` is not passed by a write under `D` that arrives after it.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_is_not_overtaken_by_later_writes_under_it() {
    let (e, waited) = reporting_waits();
    let d = std::fs::canonicalize(e.dir.path()).unwrap().join("D");
    std::fs::create_dir(&d).unwrap();
    let started = Instant::now();
    let mut first = holding(rest(&e).addr, &d.join("a"), &d).await;
    // Small enough to be sent whole while the server, waiting for the lock, reads none of it.
    let mut tar = Vec::new();
    entry(&mut tar, "u", b'0', 0o644, b"x");
    tar.extend_from_slice(&[0; 1024]);
    let mut upload = start_upload(rest(&e).addr, &d, &tar, tar.len()).await;
    waited.reached_by("path.waiting", &d).await;
    let later = {
        let (r, p) = (rest(&e), d.join("b"));
        tokio::spawn(async move { put(&r, &p, &[], b"later").await })
    };
    waited.reached_by("path.waiting", &d.join("b")).await;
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

/// An upload whose client stalls is cut off (`408`), its stage removed and its lock given up, so a later write
/// under the target goes through; one that is slow but moving is not cut.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_archive_upload_is_cut_off_and_a_slow_one_is_not() {
    let scratch = tempfile::tempdir().unwrap();
    let points = Points::new();
    points.set("body.idle", 1500);
    let e = Execd::start(&[], &[points.env()]);
    let parent = scratch.path().join("work");
    let d = parent.join("D");
    std::fs::create_dir_all(&d).unwrap();
    let mut tar = Vec::new();
    entry(&mut tar, "u", b'0', 0o644, &[b'u'; 4096]);
    tar.extend_from_slice(&[0; 1024]);

    let mut stalled = start_upload(rest(&e).addr, &d, &tar, 1024).await;
    let (status, body) = answer_on(&mut stalled).await;
    assert_eq!(
        (status, &body["error"]["code"]),
        (408, &"request_timeout".into())
    );
    let r = rest(&e);
    let w = tokio::time::timeout(
        Duration::from_secs(20),
        put(&r, &d.join("f"), &[], b"after"),
    )
    .await
    .expect("the stalled upload still holds its lock");
    assert_won(&w, 201);
    assert_eq!(names(&parent), ["D"], "the stage is left");
    assert!(!d.join("u").exists());

    let mut slow = start_upload(rest(&e).addr, &d, &tar, 0).await;
    let started = Instant::now();
    for piece in tar.chunks(tar.len().div_ceil(8)) {
        tokio::time::sleep(Duration::from_millis(400)).await;
        slow.write_all(piece).await.unwrap();
    }
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), slow.read_to_end(&mut raw))
        .await
        .expect("the upload answers")
        .unwrap();
    assert_eq!(support::http::parse(&raw).status, 204);
    assert!(started.elapsed() > Duration::from_millis(1500));
    assert!(d.join("u").exists());
}

/// The sockets `pid` holds.
fn sockets(pid: u32) -> usize {
    std::fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .filter_map(|f| std::fs::read_link(f.ok()?.path()).ok())
        .filter(|l| l.to_string_lossy().starts_with("socket:"))
        .count()
}

/// Whether `execd` has a `tar` child.
fn has_tar(execd: u32) -> bool {
    std::fs::read_dir("/proc").unwrap().flatten().any(|d| {
        let stat = std::fs::read_to_string(d.path().join("stat")).unwrap_or_default();
        stat.contains("(tar) ")
            && stat
                .rsplit(')')
                .next()
                .and_then(|r| r.split_whitespace().nth(1))
                == Some(execd.to_string().as_str())
    })
}

/// An archive download whose client takes nothing is cut off like a file download: `tar` goes, the connection
/// closes, and the stream does not end as whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archive_download_that_stops_being_read_ends_its_tar() {
    let points = Points::new();
    points.set("body.idle", 1500);
    let e = Execd::start(&[], &[points.env()]);
    let tree = e.dir.path().join("tree");
    std::fs::create_dir(&tree).unwrap();
    std::fs::write(tree.join("big"), vec![b'd'; 16 << 20]).unwrap();

    let idle_sockets = sockets(e.pid());
    let sock = tokio::net::TcpSocket::new_v4().unwrap();
    sock.set_recv_buffer_size(16 * 1024).unwrap();
    let mut s = sock.connect(e.addr.into()).await.unwrap();
    let head = format!(
        "GET /v1/files/archive?path={} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
        tree.display()
    );
    s.write_all(head.as_bytes()).await.unwrap();
    let mut some = vec![0u8; 4096];
    s.read_exact(&mut some).await.unwrap();
    assert!(some.starts_with(b"HTTP/1.1 200"));
    assert!(has_tar(e.pid()), "no tar to watch");
    let deadline = Instant::now() + Duration::from_secs(8);
    while has_tar(e.pid()) || sockets(e.pid()) > idle_sockets {
        assert!(
            Instant::now() < deadline,
            "tar or the stalled connection is still there"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let mut rest = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(30), s.read_to_end(&mut rest))
        .await
        .expect("the connection ends");
    some.extend(rest);
    assert!(
        !some.ends_with(b"\r\n0\r\n\r\n"),
        "a cut archive ended as a whole body"
    );
}

/// Over HTTP/2, where the connection cannot be closed for one stream: `tar` still goes, and what a client that
/// reads again gets is not a whole tar.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_archive_download_over_h2_never_reads_as_whole() {
    use http_body_util::BodyExt as _;
    use hyper_util::rt::{TokioExecutor, TokioIo};

    let scratch = tempfile::tempdir().unwrap();
    let points = Points::new();
    points.set("body.idle", 1500);
    let e = Execd::start(&[], &[points.env()]);
    let tree = e.dir.path().join("tree");
    std::fs::create_dir(&tree).unwrap();
    std::fs::write(tree.join("big"), vec![b'd'; 16 << 20]).unwrap();
    let io = TokioIo::new(tokio::net::TcpStream::connect(e.addr).await.unwrap());
    let (mut send, conn) = hyper::client::conn::http2::handshake(TokioExecutor::new(), io)
        .await
        .unwrap();
    let conn = tokio::spawn(conn);
    let url = format!("http://{}/v1/files/archive?path={}", e.addr, tree.display());
    let request = hyper::Request::get(url)
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    assert_eq!(response.status(), 200);
    tokio::time::sleep(Duration::from_millis(4000)).await;
    assert!(!has_tar(e.pid()), "tar outlived the stalled client");
    let body = tokio::time::timeout(Duration::from_secs(30), response.into_body().collect())
        .await
        .expect("the stream ends");
    if let Ok(body) = body {
        let got = scratch.path().join("got.tar");
        std::fs::write(&got, body.to_bytes()).unwrap();
        let status = std::process::Command::new("tar")
            .arg("-tf")
            .arg(&got)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(!status.success(), "a cut archive read as whole");
    }
    conn.abort();
}

/// A client taking 1 KiB a second is moving, and is not cut however many idle times pass; then it takes the rest.
/// The socket accepts nothing more from execd in all that time: only what the peer acknowledges shows progress.
/// Its segment size is small so that its window reopens many times in each idle time.
async fn read_slowly_then_all(e: &Execd, path_and_query: &str) -> Vec<u8> {
    let sock = tokio::net::TcpSocket::new_v4().unwrap();
    sock.set_recv_buffer_size(4096).unwrap();
    nix::sys::socket::setsockopt(&sock, nix::sys::socket::sockopt::TcpMaxSeg, &536).unwrap();
    let mut s = sock.connect(e.addr.into()).await.unwrap();
    let head = format!("GET {path_and_query} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    s.write_all(head.as_bytes()).await.unwrap();
    let mut all = Vec::new();
    let mut piece = [0u8; 1024];
    // Three and a half idle times of 8 s. The window reopens every few seconds here (a whole segment buffer at
    // a time must be read before its space is given back), well inside each.
    for _ in 0..28 {
        s.read_exact(&mut piece).await.expect("cut while moving");
        all.extend_from_slice(&piece);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(
        !e.log().contains("kind=download_idle"),
        "a moving download was cut: {}",
        e.log()
    );
    tokio::time::timeout(Duration::from_secs(60), s.read_to_end(&mut all))
        .await
        .expect("the rest of the body")
        .unwrap();
    all
}

fn slow_server() -> (Execd, Points) {
    let points = Points::new();
    points.set("body.idle", 8000);
    (Execd::start(&[], &[points.env()]), points)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_download_at_a_kibibyte_a_second_is_not_cut() {
    const SIZE: usize = 16 << 20;
    let (e, _points) = slow_server();
    let big = e.dir.path().join("big");
    std::fs::write(&big, vec![b'd'; SIZE]).unwrap();
    let all = read_slowly_then_all(&e, &files_url(&big)).await;
    let body = all.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    assert_eq!(all.len() - body, SIZE);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archive_download_at_a_kibibyte_a_second_is_not_cut() {
    let (e, _points) = slow_server();
    let tree = e.dir.path().join("tree");
    std::fs::create_dir(&tree).unwrap();
    std::fs::write(tree.join("big"), vec![b'd'; 16 << 20]).unwrap();
    let all = read_slowly_then_all(&e, &archive_url(&tree)).await;
    assert!(all.len() > 16 << 20);
    assert!(
        all.ends_with(b"\r\n0\r\n\r\n"),
        "the body did not end whole"
    );
}
