//! REST files: concurrency and atomicity of `PUT /v1/files` (K4) and `PUT /v1/files/archive` (K5).
//!
//! Parity: there is no RPC counterpart for these guarantees. The RPC has no conditional write and no archive
//! route at all (INVENTORY-FILES §2), and the exec-based ShellFs stat-then-write has the wide race K4 closes. So
//! these tests assert the REST contract alone (DESIGN.md "Files", "New decisions" K4/K5), against a real execd.
//!
//! K4 guarantees one winner among REST writers; it promises nothing against writers outside execd, so no test
//! here writes through the filesystem while a REST write is in flight.
mod support;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use support::Execd;
use support::http::{Answer, parse, request, send};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const ROUNDS: usize = 200;
const BODY: usize = 256 * 1024;

fn addr(e: &Execd) -> SocketAddr {
    SocketAddr::V4(e.addr)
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

async fn put(a: SocketAddr, p: &Path, headers: &[(&str, &str)], body: &[u8]) -> Answer {
    let mut h = vec![("Content-Type", "application/octet-stream")];
    h.extend_from_slice(headers);
    send(a, "PUT", &files_url(p), &h, body).await
}

/// The ETag a GET of `p` returns.
async fn etag(a: SocketAddr, p: &Path) -> String {
    let r = send(a, "GET", &files_url(p), &[], b"").await;
    assert_eq!(r.status, 200, "GET {}: {}", p.display(), String::from_utf8_lossy(&r.body));
    r.header("ETag").expect("GET returns an ETag").to_string()
}

/// [`send`] for a large body: a server that answers early and closes (a missing route, a refused upload) breaks
/// the write, which is its answer to read, not a harness failure.
async fn send_big(a: SocketAddr, method: &str, path: &str, headers: &[(&str, &str)], body: &[u8]) -> Answer {
    let mut sock = tokio::net::TcpStream::connect(a).await.unwrap();
    let _ = sock.write_all(&request(method, path, headers, body)).await;
    let mut raw = Vec::new();
    let _ = sock.read_to_end(&mut raw).await;
    parse(&raw)
}

fn is_ok(r: &Answer) -> bool {
    (200..300).contains(&r.status)
}

fn assert_precondition_failed(r: &Answer) {
    assert_eq!(r.status, 412, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(r.json()["error"]["code"], "precondition_failed");
}

/// No `.tmp`-like leftovers: the directory holds exactly `expected`.
fn names(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    v.sort();
    v
}

/// Two writers send the same `If-Match` ETag, `ROUNDS` times: one 2xx, one 412, and the file is the winner's bytes.
/// row: K4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_if_match_has_one_winner() {
    let e = Execd::start(&[], &[]);
    let a = addr(&e);
    let p = e.dir.path().join("cas.bin");
    assert!(is_ok(&put(a, &p, &[], &blob(0)).await));
    for round in 0..ROUNDS {
        let tag = etag(a, &p).await;
        let (x, y) = (blob(1 + (round % 100) as u8 * 2), blob(2 + (round % 100) as u8 * 2));
        let (px, py) = (p.clone(), p.clone());
        let (tx, ty) = (tag.clone(), tag.clone());
        let (bx, by) = (x.clone(), y.clone());
        let hx = tokio::spawn(async move { put(a, &px, &[("If-Match", &tx)], &bx).await });
        let hy = tokio::spawn(async move { put(a, &py, &[("If-Match", &ty)], &by).await });
        let (rx, ry) = (hx.await.unwrap(), hy.await.unwrap());
        assert_eq!(
            is_ok(&rx) as u8 + is_ok(&ry) as u8,
            1,
            "round {round}: exactly one 2xx, got {} and {}",
            rx.status,
            ry.status
        );
        let (winner, loser) = if is_ok(&rx) { (&x, &rx) } else { (&y, &ry) };
        let _ = loser;
        assert_precondition_failed(if is_ok(&rx) { &ry } else { &rx });
        assert!(
            std::fs::read(&p).unwrap() == *winner,
            "round {round}: the file is not exactly the winner's bytes"
        );
        assert_eq!(names(e.dir.path()).iter().filter(|n| n.contains("cas.bin")).count(), 1, "no temp beside it");
    }
}

/// Two `If-None-Match: *` creates of a new path: exactly one wins, and the file is the winner's bytes.
/// row: K4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_create_only_has_one_winner() {
    let e = Execd::start(&[], &[]);
    let a = addr(&e);
    for round in 0..ROUNDS {
        let p = e.dir.path().join(format!("new-{round}.bin"));
        let (x, y) = (blob(0x11), blob(0x22));
        let (px, py) = (p.clone(), p.clone());
        let (bx, by) = (x.clone(), y.clone());
        let hx = tokio::spawn(async move { put(a, &px, &[("If-None-Match", "*")], &bx).await });
        let hy = tokio::spawn(async move { put(a, &py, &[("If-None-Match", "*")], &by).await });
        let (rx, ry) = (hx.await.unwrap(), hy.await.unwrap());
        assert_eq!(
            is_ok(&rx) as u8 + is_ok(&ry) as u8,
            1,
            "round {round}: exactly one 2xx, got {} and {}",
            rx.status,
            ry.status
        );
        assert_precondition_failed(if is_ok(&rx) { &ry } else { &rx });
        let winner = if is_ok(&rx) { &x } else { &y };
        assert!(std::fs::read(&p).unwrap() == *winner, "round {round}: not exactly the winner's bytes");
    }
}

/// An unconditional write racing an `If-Match` write never tears the file: after both finish it is wholly one
/// writer's bytes, and an `If-Match` answer of 2xx or 412 only.
/// row: K4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unconditional_write_racing_if_match_never_tears() {
    let e = Execd::start(&[], &[]);
    let a = addr(&e);
    let p = e.dir.path().join("mix.bin");
    assert!(is_ok(&put(a, &p, &[], &blob(0)).await));
    for round in 0..ROUNDS {
        let tag = etag(a, &p).await;
        let (x, y) = (blob(0x33), blob(0x44));
        let (px, py) = (p.clone(), p.clone());
        let (bx, by) = (x.clone(), y.clone());
        let hx = tokio::spawn(async move { put(a, &px, &[], &bx).await });
        let hy = tokio::spawn(async move { put(a, &py, &[("If-Match", &tag)], &by).await });
        let (rx, ry) = (hx.await.unwrap(), hy.await.unwrap());
        assert!(is_ok(&rx), "round {round}: the unconditional write got {}", rx.status);
        if !is_ok(&ry) {
            assert_precondition_failed(&ry);
        }
        let got = std::fs::read(&p).unwrap();
        assert!(got == x || got == y, "round {round}: torn file ({} bytes, mixed fill)", got.len());
        if is_ok(&ry) {
            // Both committed; the file is whichever committed last, but one of them whole.
            assert!(got == x || got == y);
        } else {
            // The conditional lost, so the unconditional bytes stand.
            assert!(got == x, "round {round}: 412 for If-Match but the file is not the unconditional bytes");
        }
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
        entry(&mut t, &format!("sub/f{i}.txt"), b'0', 0o640, format!("new {fill} {i}").as_bytes());
    }
    entry(&mut t, "big.bin", b'0', 0o600, &vec![fill; 4 * 1024 * 1024]);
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
                out.insert(rel.clone(), (m.permissions().mode() & 0o7777, b"<dir>".to_vec()));
                walk(base, &p, out);
            } else {
                out.insert(rel, (m.permissions().mode() & 0o7777, std::fs::read(&p).unwrap()));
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

/// Send the head and the first `sent` bytes of `tar` (declaring all of it), then drop the connection.
async fn drop_mid_body(a: SocketAddr, d: &Path, tar: &[u8], sent: usize) {
    let head = format!(
        "PUT {} HTTP/1.1\r\nHost: execd\r\nContent-Type: application/x-tar\r\nContent-Length: {}\r\n\r\n",
        archive_url(d),
        tar.len()
    );
    let mut sock = tokio::net::TcpStream::connect(a).await.unwrap();
    // The server may already have refused and closed; the drop is the point.
    let _ = sock.write_all(head.as_bytes()).await;
    let _ = sock.write_all(&tar[..sent]).await;
    let _ = sock.flush().await;
    drop(sock);
}

/// Watch `parent` until execd has settled the dropped upload: every sample must show `d` as exactly `prev`
/// (`None` = absent) and, once a sibling temp has been seen, it must go away again. Deadline-bounded.
fn watch_all_or_nothing(parent: &Path, d: &Path, prev: &Option<BTreeMap<PathBuf, (u32, Vec<u8>)>>, others: &[String]) {
    let deadline = Instant::now() + Duration::from_millis(1500);
    let dname = d.file_name().unwrap().to_string_lossy().into_owned();
    let mut saw_temp = false;
    while Instant::now() < deadline {
        let now = names(parent);
        let temps: Vec<&String> = now.iter().filter(|n| **n != dname && !others.contains(n)).collect();
        match (&prev, d.exists()) {
            (Some(p), true) => assert!(snapshot(d) == *p, "the target is not exactly its previous state"),
            (Some(_), false) => panic!("the target existed before and vanished"),
            (None, true) => panic!("a partial tree appeared at the target: {:?}", snapshot(d).keys().collect::<Vec<_>>()),
            (None, false) => {}
        }
        if !temps.is_empty() {
            saw_temp = true;
        } else if saw_temp {
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    let left: Vec<String> = names(parent).into_iter().filter(|n| *n != dname && !others.contains(n)).collect();
    assert!(left.is_empty(), "a temp directory is left beside the target: {left:?}");
}

/// A client that drops the connection halfway through the tar body leaves an existing target byte-for-byte as it
/// was, with no temp beside it; the next full upload still works.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_upload_leaves_existing_target_unchanged() {
    let e = Execd::start(&[], &[]);
    let a = addr(&e);
    let parent = e.dir.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let d = parent.join("D");
    seed(&d);
    let prev = Some(snapshot(&d));
    let tar = tar_of(b'N');
    for fraction in [4, 2] {
        drop_mid_body(a, &d, &tar, tar.len() / fraction).await;
        watch_all_or_nothing(&parent, &d, &prev, &[]);
    }
    let r = send_big(a, "PUT", &archive_url(&d), &[("Content-Type", "application/x-tar")], &tar).await;
    assert!(is_ok(&r), "a full upload after the drops: {} {}", r.status, String::from_utf8_lossy(&r.body));
    assert_eq!(std::fs::read(d.join("big.bin")).unwrap().len(), 4 * 1024 * 1024);
    assert_eq!(std::fs::read(d.join("sub/f3.txt")).unwrap(), b"new 78 3");
}

/// The same drop when the target does not exist leaves it absent, never a partial tree.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_upload_leaves_new_target_absent() {
    let e = Execd::start(&[], &[]);
    let a = addr(&e);
    let parent = e.dir.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let d = parent.join("D");
    let tar = tar_of(b'M');
    for fraction in [4, 2, 1] {
        // fraction 1 sends the whole body minus its last block: still a short body.
        let sent = if fraction == 1 { tar.len() - 512 } else { tar.len() / fraction };
        drop_mid_body(a, &d, &tar, sent).await;
        watch_all_or_nothing(&parent, &d, &None, &[]);
    }
    let r = send_big(a, "PUT", &archive_url(&d), &[("Content-Type", "application/x-tar")], &tar).await;
    assert!(is_ok(&r), "a full upload after the drops: {} {}", r.status, String::from_utf8_lossy(&r.body));
}

/// A corrupt tar is `400` and leaves an existing target as it was, or an absent one absent, with no temp.
/// row: K5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_tar_is_400_and_leaves_nothing() {
    let e = Execd::start(&[], &[]);
    let a = addr(&e);
    let parent = e.dir.path().join("work");
    std::fs::create_dir(&parent).unwrap();
    let existing = parent.join("D");
    seed(&existing);
    let absent = parent.join("E");
    let prev = snapshot(&existing);

    let mut bad_sum = tar_of(b'C');
    bad_sum[148..156].copy_from_slice(b"0000001\0"); // wrong checksum in the first header
    let mut garbage_mid = tar_of(b'C');
    let at = 512 * 20;
    garbage_mid[at..at + 512].fill(0xAB); // a header block that is noise, after valid entries
    let junk = vec![0x5Au8; 3000];

    for (what, body) in [("bad checksum", bad_sum), ("garbage header mid-archive", garbage_mid), ("not a tar", junk)] {
        for target in [&existing, &absent] {
            let r = send_big(a, "PUT", &archive_url(target), &[("Content-Type", "application/x-tar")], &body).await;
            assert_eq!(r.status, 400, "{what}: {}", String::from_utf8_lossy(&r.body));
            let code = r.json()["error"]["code"].as_str().unwrap_or("").to_string();
            assert!(!code.is_empty(), "{what}: standard error shape");
        }
        assert!(snapshot(&existing) == prev, "{what}: the existing target changed");
        assert!(!absent.exists(), "{what}: the absent target appeared");
        assert_eq!(names(&parent), ["D"], "{what}: a temp directory is left beside the target");
    }
}
