//! A client that speaks HTTP/1.1 over one socket, so that a plan can leave, stall or read slowly at any
//! byte of it.

use std::net::SocketAddrV4;
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

pub struct Request {
    pub method: &'static str,
    pub target: String,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
    /// For input: the position execd must have reached for all of it to have landed.
    pub expect: u64,
}

impl Request {
    pub fn new(method: &'static str, target: impl Into<String>) -> Self {
        Self {
            method,
            target: target.into(),
            headers: Vec::new(),
            body: Vec::new(),
            expect: 0,
        }
    }

    pub fn json(method: &'static str, target: impl Into<String>, body: &serde_json::Value) -> Self {
        let mut r = Self::new(method, target);
        r.headers.push(("Content-Type", "application/json".into()));
        r.body = body.to_string().into_bytes();
        r
    }

    fn head(&self) -> Vec<u8> {
        let mut out = format!(
            "{} {} HTTP/1.1\r\nHost: execd\r\nConnection: close\r\nContent-Length: {}\r\n",
            self.method,
            self.target,
            self.body.len()
        );
        for (name, value) in &self.headers {
            out.push_str(&format!("{name}: {value}\r\n"));
        }
        out.push_str("\r\n");
        out.into_bytes()
    }
}

/// How a client behaves while it sends and reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Manner {
    #[default]
    Prompt,
    Slow,
    /// Sends the request and never reads.
    Deaf,
    /// Sends the head and half the body, and nothing more.
    Stalls,
}

/// The size of a slow reader's read, and the wait after each. The wait is the fault itself.
const SLOW_BYTES: usize = 256;
const SLOW_WAIT: Duration = Duration::from_millis(2);

pub struct Response {
    sock: TcpStream,
    /// Read and not yet decoded.
    raw: Vec<u8>,
    pub status: u16,
    pub headers: Vec<(String, String)>,
    chunked: bool,
    length: Option<usize>,
    taken: usize,
    manner: Manner,
}

fn broken(what: &str) -> std::io::Error {
    std::io::Error::other(what.to_string())
}

impl Response {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    async fn fill(&mut self) -> std::io::Result<usize> {
        let mut buf = [0u8; 16 * 1024];
        let most = if self.manner == Manner::Slow {
            tokio::time::sleep(SLOW_WAIT).await;
            SLOW_BYTES
        } else {
            buf.len()
        };
        let n = self.sock.read(&mut buf[..most]).await?;
        self.raw.extend_from_slice(&buf[..n]);
        Ok(n)
    }

    /// The next piece of the body; `None` at its end. A body cut short is an error.
    pub async fn piece(&mut self) -> std::io::Result<Option<Vec<u8>>> {
        loop {
            if self.chunked {
                if let Some(eol) = self.raw.windows(2).position(|w| w == b"\r\n") {
                    let size = std::str::from_utf8(&self.raw[..eol])
                        .ok()
                        .and_then(|s| s.split(';').next())
                        .and_then(|s| usize::from_str_radix(s.trim(), 16).ok())
                        .ok_or_else(|| broken("a chunk's size"))?;
                    if size == 0 {
                        return Ok(None);
                    }
                    let end = eol + 2 + size;
                    if self.raw.len() >= end + 2 {
                        let piece = self.raw[eol + 2..end].to_vec();
                        self.raw.drain(..end + 2);
                        return Ok(Some(piece));
                    }
                }
            } else {
                if self.length.is_some_and(|l| self.taken >= l) {
                    return Ok(None);
                }
                if !self.raw.is_empty() {
                    let piece = std::mem::take(&mut self.raw);
                    self.taken += piece.len();
                    return Ok(Some(piece));
                }
            }
            if self.fill().await? == 0 {
                return match (self.chunked, self.length) {
                    (false, None) => Ok(None),
                    _ => Err(broken("the body was cut short")),
                };
            }
        }
    }

    pub async fn body(&mut self) -> std::io::Result<Vec<u8>> {
        let mut all = Vec::new();
        while let Some(piece) = self.piece().await? {
            all.extend_from_slice(&piece);
        }
        Ok(all)
    }
}

/// Send `request` and read the answer's head. `sent` is called once the request is on its way. A deaf or
/// stalled client never returns: its task is aborted when the client goes.
pub async fn send(
    addr: SocketAddrV4,
    request: &Request,
    manner: Manner,
    sent: impl FnOnce(),
) -> std::io::Result<Response> {
    let connected = TcpStream::connect(addr).await;
    let mut sock = match connected {
        Ok(sock) => sock,
        Err(e) => {
            sent();
            return Err(e);
        }
    };
    let head = request.head();
    let stall = manner == Manner::Stalls && request.body.len() > 1;
    let body = if stall {
        &request.body[..request.body.len() / 2]
    } else {
        &request.body[..]
    };
    let written = async {
        sock.write_all(&head).await?;
        sock.write_all(body).await
    }
    .await;
    sent();
    // An execd that refused early has answered and closed: read what it said.
    let early = written.is_err();
    if manner == Manner::Deaf {
        return std::future::pending().await;
    }
    let mut r = Response {
        sock,
        raw: Vec::new(),
        status: 0,
        headers: Vec::new(),
        chunked: false,
        length: None,
        taken: 0,
        manner,
    };
    let split = loop {
        if let Some(at) = r.raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break at;
        }
        if r.fill().await? == 0 {
            return Err(broken(if early {
                "the request could not be sent"
            } else {
                "closed with no answer"
            }));
        }
    };
    let text = String::from_utf8_lossy(&r.raw[..split]).into_owned();
    r.raw.drain(..split + 4);
    let mut lines = text.split("\r\n");
    r.status = lines
        .next()
        .and_then(|l| l.split(' ').nth(1))
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| broken("no status"))?;
    r.headers = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(n, v)| (n.trim().to_string(), v.trim().to_string()))
        .collect();
    r.chunked = r
        .header("transfer-encoding")
        .is_some_and(|v| v.contains("chunked"));
    r.length = r.header("content-length").and_then(|v| v.parse().ok());
    if r.status == 204 || r.status == 304 {
        r.length = Some(0);
    }
    Ok(r)
}

/// Percent-encode a query value.
pub fn encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~/".contains(&b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}
