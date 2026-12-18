//! K4's last-moment decision and the search limit's edge: two behaviours of the file routes that
//! `rest_files` and `rest_files_races` cannot see (a mutation of either stayed green).
//!
//! - A conditional `PUT` decides again when its body has ended, so a change made to the file while the body was
//!   uploading (by a writer outside execd, the one case K4 only narrows) is a `412` and the change survives.
//! - A search cut at its `limit` does not carry the context lines that belonged to the match it dropped.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::path::Path;
use std::time::{Duration, Instant};

use support::Execd;
use support::http::request;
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
    // A body of 1 MiB, of which 64 KiB is sent before the file changes underneath.
    let body = vec![b'U'; 1 << 20];
    let head = request(
        "PUT",
        &format!("/v1/files?path={}", f.display()),
        &[("If-Match", &tag), ("Content-Length", &body.len().to_string())],
        b"",
    );
    let mut s = tokio::net::TcpStream::connect(e.addr).await.unwrap();
    s.write_all(&head).await.unwrap();
    s.write_all(&body[..65_536]).await.unwrap();
    // The upload has begun once its temp file is beside the target (state, not time).
    let deadline = Instant::now() + Duration::from_secs(10);
    while names(e.dir.path()) == ["f"] {
        assert!(Instant::now() < deadline, "the upload's temp file never appeared");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Keep the bytes distinct in size from v1 so the new tag differs whatever the clock says.
    std::fs::write(&f, b"changed by someone else").unwrap();
    s.write_all(&body[65_536..]).await.unwrap();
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
    std::fs::write(&f, "1 needle\n2\n3 needle\n4\n").unwrap();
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
        .map(|m| (m["line"].as_u64().unwrap(), m["is_match"].as_bool().unwrap()))
        .collect();
    // The kept match and its trailing context; line 2 is also the dropped match's leading context, and it is
    // kept once, as the first match's.
    assert_eq!(lines, [(1, true), (2, false)]);
    assert_eq!(v["truncated"], true);
    // Without the cut nothing is dropped.
    let b = r
        .call(
            "GET",
            &format!("/v1/files/search?path={}&q=needle&limit=2&before=1", f.display()),
            &[],
            b"",
        )
        .await;
    assert_eq!(b.json()["matches"].as_array().unwrap().len(), 3);
    assert_eq!(b.json()["truncated"], false);
    let _ = assert_error;
}
