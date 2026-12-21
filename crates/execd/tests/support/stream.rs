//! A streaming client for the tests of a stream that stays open: the request goes out, the answer's head is read,
//! and the chunks are read as they arrive (the server's frames: one chunk is one batch of whole NDJSON lines).
#![allow(dead_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::SocketAddr;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

use super::http::request;

pub struct Stream {
    r: BufReader<tokio::net::TcpStream>,
    pub status: u16,
}

impl Stream {
    /// POST `body` to `/exec` and read the answer's head.
    pub async fn open(addr: SocketAddr, headers: &[(&str, &str)], body: &Value) -> Stream {
        let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
        sock.write_all(&request(
            "POST",
            "/exec",
            headers,
            body.to_string().as_bytes(),
        ))
        .await
        .unwrap();
        let mut r = BufReader::new(sock);
        let mut status = 0;
        loop {
            let mut line = String::new();
            r.read_line(&mut line).await.unwrap();
            if status == 0 {
                status = line.split(' ').nth(1).unwrap().parse().unwrap();
            }
            if line == "\r\n" {
                break;
            }
        }
        Stream { r, status }
    }

    /// The next chunk's lines, or `None` when the stream ended. `Err(())`: nothing arrived within `within`.
    pub async fn lines(&mut self, within: Duration) -> Result<Option<Vec<String>>, ()> {
        let read = async {
            let mut size = String::new();
            if self.r.read_line(&mut size).await.ok()? == 0 {
                return None;
            }
            let n = usize::from_str_radix(size.trim(), 16).ok()?;
            if n == 0 {
                return None;
            }
            let mut buf = vec![0u8; n + 2];
            self.r.read_exact(&mut buf).await.ok()?;
            Some(
                String::from_utf8_lossy(&buf[..n])
                    .lines()
                    .map(str::to_string)
                    .collect(),
            )
        };
        match tokio::time::timeout(within, read).await {
            Ok(v) => Ok(v),
            Err(_) => Err(()),
        }
    }

    /// Frames (heartbeats `{}` left out) until `done` says so on one of them, the stream ends, or `within` runs out
    /// with nothing new.
    pub async fn frames_until(
        &mut self,
        within: Duration,
        mut done: impl FnMut(&[Value]) -> bool,
    ) -> Vec<Value> {
        let mut out: Vec<Value> = Vec::new();
        while let Ok(Some(lines)) = self.lines(within).await {
            for l in lines {
                let v: Value = serde_json::from_str(&l).unwrap();
                if v.as_object().is_some_and(serde_json::Map::is_empty) {
                    continue;
                }
                out.push(v);
            }
            if done(&out) {
                break;
            }
        }
        out
    }
}
