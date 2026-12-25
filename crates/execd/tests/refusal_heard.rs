//! An answer sent before the request's body was read reaches the client: execd does not reset the connection
//! under it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use support::Execd;
use support::http::parse;

const BEARER: &str = "refusal-heard";

fn head(target: &str, bearer: &str, len: usize) -> String {
    format!(
        "PUT {target} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {bearer}\r\nContent-Length: {len}\r\n\r\n"
    )
}

/// The client that loses: it sends all of its body before it reads.
fn upload(e: &Execd, bearer: &str, body: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut sock = TcpStream::connect(e.addr)?;
    sock.set_read_timeout(Some(Duration::from_secs(20)))?;
    sock.write_all(head("/v1/files/archive?path=/", bearer, body.len()).as_bytes())?;
    sock.write_all(body)?;
    let mut answer = Vec::new();
    sock.read_to_end(&mut answer)?;
    Ok(answer)
}

#[test]
fn a_refused_upload_is_answered_whole_every_time() {
    let e = Execd::start(&[], &[("EXECD_BEARER", BEARER)]);
    let body = vec![0_u8; 4 * 1024 * 1024];
    const TIMES: usize = 50;
    for bearer in [BEARER, "wrong"] {
        let mut lost = Vec::new();
        for _ in 0..TIMES {
            match upload(&e, bearer, &body) {
                Ok(raw) => {
                    let answer = parse(&raw);
                    assert!((400..500).contains(&answer.status), "{}", answer.status);
                    assert!(answer.json()["error"]["code"].is_string());
                }
                Err(err) => lost.push(err.kind()),
            }
        }
        assert!(
            lost.is_empty(),
            "{}/{TIMES} refusals lost ({bearer}): {:?}",
            lost.len(),
            lost.first()
        );
    }
}

/// A client that sends for ever, slowly enough to stay under the bytes' bound, is cut at the time's.
#[test]
fn a_client_that_keeps_sending_is_cut() {
    let e = Execd::start(&[], &[("EXECD_BEARER", BEARER)]);
    let mut sock = TcpStream::connect(e.addr).unwrap();
    sock.write_all(head("/v1/files/archive?path=/", "wrong", 1 << 30).as_bytes())
        .unwrap();
    let start = Instant::now();
    while sock.write_all(b"x").is_ok() {
        assert!(start.elapsed() < Duration::from_secs(10), "never cut");
        std::thread::sleep(Duration::from_millis(20));
    }
    let cut = start.elapsed();
    assert!(cut > Duration::from_millis(500), "cut at once: {cut:?}");
}
