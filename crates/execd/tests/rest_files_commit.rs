//! K4's last-moment decision and the search limit's edge: two behaviours of the file routes that
//! `rest_files` and `rest_files_races` cannot see (a mutation of either stayed green).
//!
//! - A conditional `PUT` decides again when its body has ended, so a change made to the file while the body was
//!   uploading (by a writer outside execd, the one case K4 only narrows) is a `412` and the change survives.
//! - A write to a directory is `400 is_directory` whatever its conditions say.
//! - A search cut at its `limit` does not carry the context lines that belonged to the match it dropped.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::path::Path;
use std::time::{Duration, Instant};

use support::Execd;
use support::http::request;
use support::points::Points;
use support::rest::{Rest, assert_error};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn names(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n != "execd.log")
        .collect();
    v.sort();
    v
}

/// row: K4
#[tokio::test]
async fn if_match_is_decided_again_when_the_upload_ends() {
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    let f = e.dir.path().join("f");
    std::fs::write(&f, b"v1").unwrap();
    let got = r
        .call("GET", &format!("/v1/files?path={}", f.display()), &[], b"")
        .await;
    let tag = got.header("etag").unwrap().to_string();
    // A body of 1 MiB, of which 512 KiB (more than execd gathers before it stages) is sent before the file
    // changes underneath.
    let body = vec![b'U'; 1 << 20];
    let head = request(
        "PUT",
        &format!("/v1/files?path={}", f.display()),
        &[
            ("If-Match", &tag),
            ("Content-Length", &body.len().to_string()),
        ],
        b"",
    );
    let mut s = tokio::net::TcpStream::connect(e.addr).await.unwrap();
    s.write_all(&head).await.unwrap();
    s.write_all(&body[..524_288]).await.unwrap();
    // The upload has begun once its temp file is beside the target (state, not time).
    let deadline = Instant::now() + Duration::from_secs(10);
    while names(e.dir.path()) == ["f"] {
        assert!(
            Instant::now() < deadline,
            "the upload's temp file never appeared"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Keep the bytes distinct in size from v1 so the new tag differs whatever the clock says.
    std::fs::write(&f, b"changed by someone else").unwrap();
    s.write_all(&body[524_288..]).await.unwrap();
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw);
    assert!(text.starts_with("HTTP/1.1 412"), "{text}");
    assert!(text.contains("precondition_failed"), "{text}");
    assert_eq!(std::fs::read(&f).unwrap(), b"changed by someone else");
    assert_eq!(names(e.dir.path()), ["f"], "the temp is gone");
}

/// row: 24
#[tokio::test]
async fn a_search_cut_at_its_limit_carries_no_context_of_the_dropped_match() {
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    let f = e.dir.path().join("f.txt");
    std::fs::write(&f, "1 needle\n2\n3\n4 needle\n5\n").unwrap();
    let a = r
        .call(
            "GET",
            &format!(
                "/v1/files/search?path={}&q=needle&limit=1&before=1&after=1",
                f.display()
            ),
            &[],
            b"",
        )
        .await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    let v = a.json();
    let lines: Vec<(u64, bool)> = v["matches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["line"].as_u64().unwrap(),
                m["is_match"].as_bool().unwrap(),
            )
        })
        .collect();
    // The kept match and its trailing context. Line 3 is the leading context of the dropped match (line 4), so
    // it is dropped with it.
    assert_eq!(lines, [(1, true), (2, false)]);
    assert_eq!(v["truncated"], true);
    // Without the cut nothing is dropped.
    let b = r
        .call(
            "GET",
            &format!(
                "/v1/files/search?path={}&q=needle&limit=2&before=1",
                f.display()
            ),
            &[],
            b"",
        )
        .await;
    // Lines 1, 3 (leading context of the second match) and 4.
    assert_eq!(b.json()["matches"].as_array().unwrap().len(), 3);
    assert_eq!(b.json()["truncated"], false);
}

/// A write of the bytes that are already there is a new ETag, so `If-Match` never passes across a commit
/// that only looks like no change: the ETag follows the commit, not only the bytes and the clock. Two commits
/// inside one clock tick (about 4 ms) are told apart by the inode alone, so the loop is fast enough to share ticks.
/// row: K4
#[tokio::test]
async fn a_write_of_identical_bytes_is_a_new_etag() {
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    let f = e.dir.path().join("same");
    let url = format!("/v1/files?path={}", f.display());
    let mut last = String::new();
    for round in 0..400 {
        let put = r.call("PUT", &url, &[], b"identical").await;
        assert!(
            put.status == 200 || put.status == 201,
            "{}",
            String::from_utf8_lossy(&put.body)
        );
        let tag = put.header("etag").unwrap().to_string();
        assert_ne!(
            tag, last,
            "round {round}: a commit that changed nothing kept the ETag"
        );
        let got = r.call("GET", &url, &[], b"").await;
        assert_eq!(
            got.header("etag"),
            Some(tag.as_str()),
            "round {round}: the write's ETag is the file's"
        );
        last = tag;
    }
}

/// A write to a directory is `400 is_directory` before any condition is looked at: `If-None-Match: *` on a path
/// that exists (a directory does) would otherwise be a `412`. Nothing is made or changed.
///
/// row: K4
#[tokio::test]
async fn a_write_to_a_directory_is_refused_as_one_whatever_the_conditions_say() {
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    let d = e.dir.path().join("d");
    std::fs::create_dir(&d).unwrap();
    std::fs::write(d.join("inside"), b"kept").unwrap();
    let url = format!("/v1/files?path={}", d.display());
    for (what, headers) in [
        ("no condition", vec![]),
        ("If-None-Match: *", vec![("If-None-Match", "*")]),
        ("If-Match: *", vec![("If-Match", "*")]),
    ] {
        let a = r.call("PUT", &url, &headers, b"bytes").await;
        assert_eq!(
            a.status,
            400,
            "{what}: {}",
            String::from_utf8_lossy(&a.body)
        );
        assert_eq!(a.json()["error"]["code"], "is_directory", "{what}");
    }
    assert!(d.is_dir());
    assert_eq!(std::fs::read(d.join("inside")).unwrap(), b"kept");
    assert_eq!(names(e.dir.path()), ["d"], "no temp file was left");
}

/// row: K4
#[tokio::test]
async fn atomic_writes_allow_the_full_filename_limit() {
    let e = Execd::start(&[], &[]);
    let r = Rest::new(e.addr.into(), None);
    for n in [227, 228, 255] {
        let leaf = "x".repeat(n);
        let f = e.dir.path().join(&leaf);
        let url = format!("/v1/files?path={}", f.display());
        let created = r
            .call("PUT", &url, &[("If-None-Match", "*")], b"first")
            .await;
        assert_eq!(created.status, 201, "{n} bytes");
        let guard = [("If-Match", created.header("etag").unwrap())];
        assert_eq!(r.call("PUT", &url, &guard, b"second").await.status, 200);
        assert_eq!(r.call("PUT", &url, &guard, b"stale").await.status, 412);
        assert_eq!(std::fs::read(&f).unwrap(), b"second");
        assert_eq!(names(e.dir.path()), [leaf]);
        std::fs::remove_file(f).unwrap();
    }
}

async fn upload_head(e: &Execd, path: &Path, length: usize) -> tokio::net::TcpStream {
    let mut s = tokio::net::TcpStream::connect(e.addr).await.unwrap();
    let head = format!(
        "PUT /v1/files?path={} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: {length}\r\n\r\n",
        path.display()
    );
    tokio::io::AsyncWriteExt::write_all(&mut s, head.as_bytes())
        .await
        .unwrap();
    s
}

async fn answer_of(mut s: tokio::net::TcpStream) -> support::http::Answer {
    let mut raw = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(30),
        tokio::io::AsyncReadExt::read_to_end(&mut s, &mut raw),
    )
    .await
    .expect("an answer within 30 s")
    .unwrap();
    support::http::parse(&raw)
}

/// More uploads waiting for their bodies than the blocking pool has threads (512): every other file operation
/// is still answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uploads_waiting_on_their_clients_hold_no_blocking_thread() {
    let e = Execd::start(&[], &[]);
    std::fs::write(e.dir.path().join("seen"), "x").unwrap();
    let mut held = Vec::new();
    for i in 0..520 {
        held.push(upload_head(&e, &e.dir.path().join(format!("u{i}")), 10).await);
    }
    let rest = Rest::new(e.addr.into(), None);
    let url = format!("/v1/files/stat?path={}/seen", e.dir.path().display());
    // All of them have reached their wait when the server has taken them in: a few seconds at most.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let a = tokio::time::timeout(Duration::from_secs(15), rest.call("GET", &url, &[], b""))
        .await
        .expect("a stat of an unrelated file while 520 uploads wait");
    assert_eq!(a.status, 200);
    drop(held);
}

/// An upload that makes no progress is cut off, leaving nothing; one that is slow but moving is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_that_stops_arriving_is_cut_off_and_a_slow_one_is_not() {
    use tokio::io::AsyncWriteExt as _;
    let points = Points::new();
    // Far longer than any gap a loaded machine puts in a client that is sending.
    points.set("body.idle", 5000);
    let e = Execd::start(&[], &[points.env()]);
    let work = e.dir.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let f = work.join("f");
    std::fs::write(&f, "old").unwrap();
    // Nothing at all, and part of a body large enough to have been staged.
    for sent in [0usize, 1 << 20] {
        let mut s = upload_head(&e, &f, 2 << 20).await;
        s.write_all(&vec![b'n'; sent]).await.unwrap();
        let a = answer_of(s).await;
        assert_error(&a, 408, "request_timeout");
    }
    // The path was given up, the temporary file first: a later write wins.
    let mut s = upload_head(&e, &f, 12).await;
    let started = std::time::Instant::now();
    for _ in 0..12 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        s.write_all(b"s").await.unwrap();
    }
    let a = answer_of(s).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert!(started.elapsed() > Duration::from_millis(5000));
    assert_eq!(std::fs::read(&f).unwrap(), b"ssssssssssss");
    assert_eq!(names(&work), ["f"]);
}

/// A client with a small receive window that asks for `path`.
async fn download(a: std::net::SocketAddr, path: &Path) -> tokio::net::TcpStream {
    let sock = tokio::net::TcpSocket::new_v4().unwrap();
    sock.set_recv_buffer_size(16 * 1024).unwrap();
    let mut s = sock.connect(a).await.unwrap();
    let head = format!(
        "GET /v1/files?path={} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
        path.display()
    );
    s.write_all(head.as_bytes()).await.unwrap();
    s
}

fn body_len(raw: &[u8]) -> usize {
    let at = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    raw.len() - at - 4
}

/// More downloads whose clients stop reading than the blocking pool has threads: every other file operation is
/// still answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn downloads_nobody_reads_hold_no_blocking_thread() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let limit = rustix::process::getrlimit(rustix::process::Resource::Nofile);
    rustix::process::setrlimit(
        rustix::process::Resource::Nofile,
        rustix::process::Rlimit {
            current: limit.maximum,
            maximum: limit.maximum,
        },
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let o = execd::Options::new(dir.path());
    let server = execd::serve(beyond_test_support::ports::tokio_listener().await, o).unwrap();
    let addr = server.local_addr();
    let big = dir.path().join("big");
    // More than the two ends' socket buffers take, so no answer finishes without its client.
    std::fs::File::create(&big)
        .unwrap()
        .set_len(8 << 20)
        .unwrap();
    std::fs::write(dir.path().join("seen"), "x").unwrap();
    let begun = Arc::new(AtomicUsize::new(0));
    let mut held = Vec::new();
    for _ in 0..520 {
        let mut s = download(addr, &big).await;
        let begun = begun.clone();
        held.push(tokio::spawn(async move {
            // The answer has begun; nothing of it is taken.
            let mut one = [0u8; 1];
            if s.peek(&mut one).await.is_ok() {
                begun.fetch_add(1, Ordering::SeqCst);
            }
            std::future::pending::<()>().await;
            s.shutdown().await
        }));
    }
    let deadline = Instant::now() + Duration::from_secs(90);
    while begun.load(Ordering::SeqCst) < 512 {
        assert!(Instant::now() < deadline, "{begun:?} downloads began");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let url = format!("/v1/files/stat?path={}/seen", dir.path().display());
    let rest = Rest::new(addr, None);
    let a = tokio::time::timeout(Duration::from_secs(60), rest.call("GET", &url, &[], b""))
        .await
        .expect("a stat of an unrelated file while 520 downloads wait");
    assert_eq!(a.status, 200);
    for h in held {
        h.abort();
    }
}

fn sockets(pid: u32) -> usize {
    std::fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .filter_map(|f| std::fs::read_link(f.ok()?.path()).ok())
        .filter(|l| l.to_string_lossy().starts_with("socket:"))
        .count()
}

fn idle_server() -> (Execd, Points) {
    let points = Points::new();
    points.set("body.idle", 3000);
    (Execd::start(&[], &[points.env()]), points)
}

/// A download whose client takes nothing is cut off short of its length, and its connection closed; one that is
/// slow but moving arrives whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_download_that_stops_being_read_is_cut_off_and_a_slow_one_is_not() {
    const SIZE: usize = 16 << 20;
    let (e, _points) = idle_server();
    let big = e.dir.path().join("big");
    std::fs::write(&big, vec![b'd'; SIZE]).unwrap();

    let idle_sockets = sockets(e.pid());
    let mut s = download(e.addr.into(), &big).await;
    let mut some = vec![0u8; 4096];
    s.read_exact(&mut some).await.unwrap();
    assert!(some.starts_with(b"HTTP/1.1 200"));
    // The server lets go of the connection while the client still reads nothing.
    let deadline = Instant::now() + Duration::from_secs(8);
    while sockets(e.pid()) > idle_sockets {
        assert!(
            Instant::now() < deadline,
            "the stalled connection is still open"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let mut rest = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(30), s.read_to_end(&mut rest))
        .await
        .expect("the connection ends");
    some.extend(rest);
    assert!(
        body_len(&some) < SIZE,
        "a cut download is short of its length"
    );

    let mut s = download(e.addr.into(), &big).await;
    let started = Instant::now();
    let mut all = Vec::new();
    let mut piece = vec![0u8; 64 * 1024];
    let mut next_pause = 0;
    loop {
        let n = tokio::time::timeout(Duration::from_secs(30), s.read(&mut piece))
            .await
            .expect("more of the body")
            .unwrap();
        if n == 0 {
            break;
        }
        all.extend_from_slice(&piece[..n]);
        if all.len() >= next_pause {
            next_pause += 256 * 1024;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    assert!(started.elapsed() > Duration::from_millis(6000));
    assert_eq!(body_len(&all), SIZE);
}

/// A client that pauses is not a vanished one: with the window closed far past two heartbeats (here 2 s), a
/// download still arrives whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_download_paused_past_the_vanished_peer_bound_arrives_whole() {
    const SIZE: usize = 16 << 20;
    let dir = tempfile::tempdir().unwrap();
    let mut o = execd::Options::new(dir.path());
    o.heartbeat = Duration::from_secs(1);
    let server = execd::serve(beyond_test_support::ports::tokio_listener().await, o).unwrap();
    let big = dir.path().join("big");
    std::fs::write(&big, vec![b'd'; SIZE]).unwrap();
    let mut s = download(server.local_addr(), &big).await;
    let mut all = vec![0u8; 4096];
    s.read_exact(&mut all).await.unwrap();
    // The pause is what is tested: far past the bound, far inside the download's own idle time.
    tokio::time::sleep(Duration::from_secs(8)).await;
    tokio::time::timeout(Duration::from_secs(60), s.read_to_end(&mut all))
        .await
        .expect("the rest of the body")
        .expect("reset while paused");
    assert_eq!(body_len(&all), SIZE);
}

/// Over HTTP/2 the stalled stream ends as an error for its client, never as a shorter body.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_download_over_h2_is_an_error_not_a_short_body() {
    use http_body_util::BodyExt as _;
    use hyper_util::rt::{TokioExecutor, TokioIo};

    let (e, _points) = idle_server();
    let big = e.dir.path().join("big");
    std::fs::write(&big, vec![b'd'; 16 << 20]).unwrap();
    let io = TokioIo::new(tokio::net::TcpStream::connect(e.addr).await.unwrap());
    let (mut send, conn) = hyper::client::conn::http2::handshake(TokioExecutor::new(), io)
        .await
        .unwrap();
    let conn = tokio::spawn(conn);
    let request = hyper::Request::get(format!("http://{}/v1/files?path={}", e.addr, big.display()))
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .unwrap();
    let response = send.send_request(request).await.unwrap();
    assert_eq!(response.status(), 200);
    // Nothing is read until well past the idle time.
    tokio::time::sleep(Duration::from_millis(7000)).await;
    let body = tokio::time::timeout(Duration::from_secs(30), response.into_body().collect())
        .await
        .expect("the stream ends");
    assert!(
        body.is_err(),
        "a short body read as whole: {} bytes",
        body.map(|b| b.to_bytes().len()).unwrap_or_default()
    );
    conn.abort();
}

/// An upload over HTTP/2 whose sender cancels the stream half way, as a proxy does when its client goes away, leaves
/// the old file and no temp file. With no declared length, only the end of the stream says the body was whole. Many
/// times over: hyper before 1.10 raced the end of the body against the end of the request.
#[tokio::test]
async fn an_upload_cancelled_over_h2_keeps_the_old_file() {
    let e = Execd::start(&[], &[]);
    let f = e.dir.path().join("f");
    std::fs::write(&f, b"old").unwrap();
    let sock = tokio::net::TcpStream::connect(e.addr).await.unwrap();
    let (client, conn) = h2::client::handshake(sock).await.unwrap();
    tokio::spawn(conn);
    for round in 0..50 {
        let deadline = Instant::now() + Duration::from_secs(10);
        let req = hyper::Request::put(format!("http://{}/v1/files?path={}", e.addr, f.display()))
            .body(())
            .unwrap();
        let mut ready = client.clone().ready().await.unwrap();
        let (_answer, mut body) = ready.send_request(req, false).unwrap();
        // More than execd gathers before it opens the temp file.
        body.send_data(bytes::Bytes::from(vec![b'n'; 512 << 10]), false)
            .unwrap();
        while names(e.dir.path()) == ["f"] {
            assert!(Instant::now() < deadline, "the upload never began");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        body.send_reset(h2::Reason::CANCEL);
        while names(e.dir.path()) != ["f"] {
            assert!(Instant::now() < deadline, "the temp file stayed");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let kept = std::fs::read(&f).unwrap();
        assert_eq!(
            kept.len(),
            3,
            "round {round}: half an upload replaced the file"
        );
    }
}

// ---- framed writes: `PUT /v1/files?framed=true` ----

/// The frames of `pieces` on the wire: each after its `u32` big-endian length, a zero length last.
fn framed(pieces: &[&[u8]]) -> Vec<u8> {
    let mut wire = Vec::new();
    for p in pieces.iter().chain([&[][..]].iter()) {
        wire.extend_from_slice(&u32::try_from(p.len()).unwrap().to_be_bytes());
        wire.extend_from_slice(p);
    }
    wire
}

/// A framed `PUT` of `f` whose body reaches execd as `parts`: each one chunk of a chunked body, so one body frame
/// of its own. The chunked body ends properly whatever its frames say.
async fn put_parts(e: &Execd, f: &Path, parts: &[&[u8]]) -> support::http::Answer {
    let mut wire = format!(
        "PUT /v1/files?framed=true&path={} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n",
        f.display()
    )
    .into_bytes();
    for part in parts.iter().filter(|p| !p.is_empty()) {
        wire.extend_from_slice(format!("{:x}\r\n", part.len()).as_bytes());
        wire.extend_from_slice(part);
        wire.extend_from_slice(b"\r\n");
    }
    wire.extend_from_slice(b"0\r\n\r\n");
    let mut s = tokio::net::TcpStream::connect(e.addr).await.unwrap();
    s.write_all(&wire).await.unwrap();
    answer_of(s).await
}

/// A framed write is the file's bytes, however its frames and lengths are split across the body's.
#[tokio::test]
async fn a_framed_write_lands_byte_for_byte_split_anywhere() {
    let e = Execd::start(&[], &[]);
    let f = e.dir.path().join("f");
    let pieces: [&[u8]; 4] = [b"ab", b"cde", &[0; 3], b"f"];
    let want = pieces.concat();
    let wire = framed(&pieces);
    let mut splits: Vec<Vec<&[u8]>> = (0..wire.len())
        .map(|i| vec![&wire[..i], &wire[i..]])
        .collect();
    splits.push(wire.chunks(1).collect());
    for parts in &splits {
        let a = put_parts(&e, &f, parts).await;
        assert!(matches!(a.status, 200 | 201), "{parts:?}: {}", a.status);
        assert_eq!(std::fs::read(&f).unwrap(), want, "{parts:?}");
    }
    assert_eq!(put_parts(&e, &f, &[&framed(&[])]).await.status, 200);
    assert_eq!(std::fs::read(&f).unwrap(), b"", "no pieces: an empty file");
    // Past what execd gathers before it writes, with lengths inside body frames.
    let big: Vec<u8> = (0..700_000u32).map(|i| (i % 251) as u8).collect();
    let wire = framed(&big.chunks(100_000).collect::<Vec<_>>());
    let a = put_parts(&e, &f, &wire.chunks(7001).collect::<Vec<_>>()).await;
    assert_eq!(a.status, 200);
    assert!(std::fs::read(&f).unwrap() == big, "bytes differ");
}

/// A framed body that does not end at its closing frame writes nothing, though the transport says it was whole.
#[tokio::test]
async fn a_framed_body_that_ends_elsewhere_keeps_the_old_file() {
    let e = Execd::start(&[], &[]);
    let f = e.dir.path().join("f");
    std::fs::write(&f, b"old").unwrap();
    let refused = |a: support::http::Answer, what: String| {
        assert_error(&a, 400, "invalid_framing");
        assert_eq!(std::fs::read(&f).unwrap(), b"old", "{what}");
        assert_eq!(names(e.dir.path()), ["f"], "{what}: something stayed");
    };
    let wire = framed(&[b"ab", b"cde"]);
    // Every cut: inside a length, inside a piece, before the closing frame.
    for cut in 0..wire.len() {
        refused(
            put_parts(&e, &f, &[&wire[..cut]]).await,
            format!("cut {cut}"),
        );
    }
    let trailing = [wire.as_slice(), b"x"].concat();
    refused(put_parts(&e, &f, &[&trailing]).await, "trailing".into());
    refused(
        put_parts(&e, &f, &[&wire, b"x"]).await,
        "trailing, apart".into(),
    );
    // A length is only a claim: nothing is sized by it.
    refused(
        put_parts(&e, &f, &[&[0xff; 4], b"few"]).await,
        "a 4 GiB claim".into(),
    );
    // Cut after execd has opened its temporary file.
    let big = framed(&[&vec![b'n'; 600_000]]);
    refused(
        put_parts(&e, &f, &[&big[..big.len() - 4]]).await,
        "a large cut".into(),
    );
}
