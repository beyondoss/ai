//! A client for the REST API (`/v1`), over HTTP/1.1 on a bare socket, shared by the `rest_*` suites.
//!
//! One request per connection (`Connection: close`). [`Rest::call`] reads the whole answer;
//! [`Rest::open`] reads an NDJSON body frame by frame as it arrives, and dropping the [`Stream`]
//! closes the connection, which is how a test hangs up.
#![allow(dead_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::contract;
use super::http::{Answer, parse, request, send};

/// A server's address and, when it has one, the bearer every request carries.
#[derive(Clone)]
pub struct Rest {
    pub addr: SocketAddr,
    bearer: Option<String>,
}

impl Rest {
    pub fn new(addr: SocketAddr, bearer: Option<&str>) -> Self {
        Self {
            addr,
            bearer: bearer.map(str::to_string),
        }
    }

    fn with_auth(&self, headers: &[(&str, &str)]) -> Vec<(String, String)> {
        let mut all = Vec::new();
        if let Some(b) = &self.bearer {
            all.push(("Authorization".to_string(), format!("Bearer {b}")));
        }
        all.extend(
            headers
                .iter()
                .map(|(n, v)| ((*n).to_string(), (*v).to_string())),
        );
        all
    }

    /// Any request; adds `Authorization: Bearer` when a bearer is set. `path` includes the query string.
    pub async fn call(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Answer {
        let all = self.with_auth(headers);
        let refs: Vec<(&str, &str)> = all.iter().map(|(n, v)| (n.as_str(), v.as_str())).collect();
        let a = send(self.addr, method, path, &refs, body).await;
        check(method, path, &a);
        a
    }

    /// [`Self::call`] for a body the server may refuse before reading it all (a missing route, a refused or
    /// oversized upload): the server answers and closes, so the write is allowed to break and the answer is
    /// still read. A `PUT`/`PATCH` with no body says `Content-Length: 0`.
    pub async fn call_big(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Answer {
        let mut all = self.with_auth(headers);
        if body.is_empty() && matches!(method, "PUT" | "PATCH") {
            all.push(("Content-Length".to_string(), "0".to_string()));
        }
        let refs: Vec<(&str, &str)> = all.iter().map(|(n, v)| (n.as_str(), v.as_str())).collect();
        let sock = tokio::net::TcpStream::connect(self.addr).await.unwrap();
        let (mut rd, mut wr) = sock.into_split();
        let bytes = request(method, path, &refs, body);
        let writer = tokio::spawn(async move {
            let _ = wr.write_all(&bytes).await;
            wr
        });
        let mut raw = Vec::new();
        // A server that never answers is a failure, not a hang.
        tokio::time::timeout(Duration::from_secs(30), rd.read_to_end(&mut raw))
            .await
            .unwrap_or_else(|_| panic!("{method} {path}: no answer within 30 s"))
            .ok();
        let _ = writer.await;
        let a = parse(&raw);
        check(method, path, &a);
        a
    }

    /// JSON body with `Content-Type: application/json`.
    pub async fn json(&self, method: &str, path: &str, body: &Value) -> Answer {
        self.call(
            method,
            path,
            &[("Content-Type", "application/json")],
            body.to_string().as_bytes(),
        )
        .await
    }

    /// The RPC: `POST /` with this JSON body (for parity checks).
    pub async fn rpc(&self, body: &Value) -> Answer {
        self.call(
            "POST",
            "/",
            &[("Content-Type", "application/json")],
            body.to_string().as_bytes(),
        )
        .await
    }

    /// Open a streaming request and read its NDJSON frames as they arrive.
    pub async fn open(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Stream {
        let all = self.with_auth(headers);
        let refs: Vec<(&str, &str)> = all.iter().map(|(n, v)| (n.as_str(), v.as_str())).collect();
        let mut sock = tokio::net::TcpStream::connect(self.addr).await.unwrap();
        sock.write_all(&request(method, path, &refs, body))
            .await
            .unwrap();
        let mut raw = Vec::new();
        let split = loop {
            if let Some(i) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                break i;
            }
            let mut buf = [0u8; 4096];
            let n = tokio::time::timeout(Duration::from_secs(30), sock.read(&mut buf))
                .await
                .expect("a response head within 30 s")
                .unwrap();
            assert!(n > 0, "the connection closed before a response head");
            raw.extend_from_slice(&buf[..n]);
        };
        let head = String::from_utf8_lossy(&raw[..split]).into_owned();
        let mut lines = head.split("\r\n");
        let status = lines
            .next()
            .and_then(|l| l.split(' ').nth(1))
            .and_then(|s| s.parse().ok())
            .expect("a status");
        let headers: Vec<(String, String)> = lines
            .filter_map(|l| l.split_once(':'))
            .map(|(n, v)| (n.trim().to_string(), v.trim().to_string()))
            .collect();
        let chunked = headers
            .iter()
            .any(|(n, v)| n.eq_ignore_ascii_case("transfer-encoding") && v.contains("chunked"));
        let contract = contract::begin(method, path, status, &headers);
        Stream {
            contract,
            status,
            headers,
            sock,
            chunked,
            wire: raw[split + 4..].to_vec(),
            body: Vec::new(),
            eof: false,
        }
    }
}

/// Check a whole answer against `openapi.json`.
fn check(method: &str, path: &str, a: &Answer) {
    if let Some(c) = contract::begin(method, path, a.status, &a.headers) {
        c.body(&a.body);
    }
}

/// What [`Stream::poll`] found.
pub enum Poll {
    Frame(Value),
    /// The body ended.
    End,
    /// Nothing arrived in the time given; the stream is still open.
    Quiet,
}

/// A response whose body is NDJSON, read as it arrives.
pub struct Stream {
    /// What the document says about this answer; every frame is checked against it.
    contract: Option<contract::Contract>,
    pub status: u16,
    pub headers: Vec<(String, String)>,
    sock: tokio::net::TcpStream,
    chunked: bool,
    /// Bytes off the socket not yet decoded from chunked framing.
    wire: Vec<u8>,
    /// Decoded body bytes not yet returned as a frame.
    body: Vec<u8>,
    eof: bool,
}

impl Stream {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// Move every complete chunk of `wire` into `body`.
    fn decode(&mut self) {
        if !self.chunked {
            self.body.append(&mut self.wire);
            return;
        }
        loop {
            let Some(eol) = self.wire.windows(2).position(|w| w == b"\r\n") else {
                return;
            };
            let size = usize::from_str_radix(
                std::str::from_utf8(&self.wire[..eol])
                    .unwrap()
                    .split(';')
                    .next()
                    .unwrap()
                    .trim(),
                16,
            )
            .unwrap();
            if size == 0 {
                self.eof = true;
                self.wire.clear();
                return;
            }
            if self.wire.len() < eol + 2 + size + 2 {
                return;
            }
            self.body
                .extend_from_slice(&self.wire[eol + 2..eol + 2 + size]);
            self.wire.drain(..eol + 2 + size + 2);
        }
    }

    fn line(&mut self) -> Option<Value> {
        let nl = self.body.iter().position(|b| *b == b'\n')?;
        let line: Vec<u8> = self.body.drain(..=nl).collect();
        let v = serde_json::from_slice(&line[..line.len() - 1])
            .unwrap_or_else(|e| panic!("a frame that is not JSON ({e}): {line:?}"));
        if let Some(c) = &self.contract {
            c.value(&v);
        }
        Some(v)
    }

    /// The next frame, the end of the body, or nothing yet after `within`.
    pub async fn poll(&mut self, within: Duration) -> Poll {
        let deadline = Instant::now() + within;
        loop {
            self.decode();
            if let Some(v) = self.line() {
                return Poll::Frame(v);
            }
            if self.eof {
                assert!(
                    self.body.is_empty(),
                    "a body that ends inside a frame: {:?}",
                    self.body
                );
                return Poll::End;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            let mut buf = [0u8; 65536];
            match tokio::time::timeout(left, self.sock.read(&mut buf)).await {
                Err(_) => return Poll::Quiet,
                Ok(Ok(0)) | Ok(Err(_)) => {
                    self.eof = true;
                }
                Ok(Ok(n)) => self.wire.extend_from_slice(&buf[..n]),
            }
        }
    }

    /// Next frame within `within`, `None` at end of body. Heartbeat `{}` frames are returned, not hidden.
    /// Panics when neither arrives in time: a test that expects silence uses [`Self::poll`].
    pub async fn next(&mut self, within: Duration) -> Option<Value> {
        match self.poll(within).await {
            Poll::Frame(v) => Some(v),
            Poll::End => None,
            Poll::Quiet => panic!("no frame within {within:?}"),
        }
    }

    /// The rest of the body as bytes, to its end, for a body that is not NDJSON (a one-shot's spaces and document).
    pub async fn bytes(mut self) -> Vec<u8> {
        loop {
            self.decode();
            if self.eof {
                return self.body;
            }
            let mut buf = [0u8; 65536];
            match tokio::time::timeout(Duration::from_secs(60), self.sock.read(&mut buf)).await {
                Err(_) => panic!("the body did not end within 60 s"),
                Ok(Ok(0)) | Ok(Err(_)) => self.eof = true,
                Ok(Ok(n)) => self.wire.extend_from_slice(&buf[..n]),
            }
        }
    }

    /// Every remaining frame to the end of the body (each waited for up to 60 s).
    pub async fn rest(mut self) -> Vec<Value> {
        let mut out = Vec::new();
        while let Some(f) = self.next(Duration::from_secs(60)).await {
            out.push(f);
        }
        out
    }
}

/// Assert a `/v1` error: status, `Content-Type: application/json`, body `{"error":{"code":<code>,"message":<non-empty string>}}`.
pub fn assert_error(a: &Answer, status: u16, code: &str) {
    let body = String::from_utf8_lossy(&a.body);
    assert_eq!(a.status, status, "status of {body}");
    let ct = a.header("content-type").unwrap_or("");
    assert!(
        ct.starts_with("application/json"),
        "error Content-Type {ct:?}: {body}"
    );
    let v = a.json();
    let err = v
        .get("error")
        .and_then(Value::as_object)
        .unwrap_or_else(|| panic!("an error object in {body}"));
    assert_eq!(
        err.get("code").and_then(Value::as_str),
        Some(code),
        "error code in {body}"
    );
    assert!(
        err.get("message")
            .and_then(Value::as_str)
            .is_some_and(|m| !m.is_empty()),
        "a non-empty error message in {body}"
    );
    assert_eq!(err.len(), 2, "error members in {body}");
    assert_eq!(v.as_object().unwrap().len(), 1, "body members in {body}");
}

/// [`assert_error`] for an error that carries extra members inside its `error` object (`written`,
/// `survivors`): each `(name, value)` must be present with exactly that value, and no other member may be.
pub fn assert_error_with(a: &Answer, status: u16, code: &str, extras: &[(&str, Value)]) {
    let body = String::from_utf8_lossy(&a.body);
    assert_eq!(a.status, status, "status of {body}");
    let ct = a.header("content-type").unwrap_or("");
    assert!(
        ct.starts_with("application/json"),
        "error Content-Type {ct:?}: {body}"
    );
    let v = a.json();
    let err = v
        .get("error")
        .and_then(Value::as_object)
        .unwrap_or_else(|| panic!("an error object in {body}"));
    assert_eq!(
        err.get("code").and_then(Value::as_str),
        Some(code),
        "error code in {body}"
    );
    assert!(
        err.get("message")
            .and_then(Value::as_str)
            .is_some_and(|m| !m.is_empty()),
        "a non-empty error message in {body}"
    );
    for (k, want) in extras {
        assert_eq!(err.get(*k), Some(want), "error member {k} in {body}");
    }
    assert_eq!(err.len(), 2 + extras.len(), "error members in {body}");
    assert_eq!(v.as_object().unwrap().len(), 1, "body members in {body}");
}
