//! A request body that says where it ends (`PUT /v1/files?framed=true`): frames of a `u32` big-endian length and
//! that many bytes, a zero length last, as on the run-as helper's pipe (`fsops.rs`).
//!
//! A body of undeclared length has no end a server can trust: over HTTP/2, Node ends a request body that broke
//! with `END_STREAM` and only then `RST_STREAM`.

use bytes::{Bytes, BytesMut};

/// Bytes followed the closing frame.
pub(super) struct Trailing;

/// Where a framed body stands. It holds no payload and nothing sized by a length the client claims.
#[derive(Default)]
pub(super) struct Framed {
    /// The next frame's length, its first `have` bytes arrived.
    len: [u8; 4],
    have: usize,
    /// Bytes of the current frame still to come.
    left: usize,
    ended: bool,
}

impl Framed {
    /// The payload in the body's next `data`, split anywhere. One run of it is a slice of `data`; runs that a
    /// length sits between are copied together.
    pub(super) fn decode(&mut self, mut data: Bytes) -> Result<Bytes, Trailing> {
        let mut first = Bytes::new();
        let mut joined = BytesMut::new();
        while !data.is_empty() {
            if self.ended {
                return Err(Trailing);
            }
            if self.left == 0 {
                let n = (self.len.len() - self.have).min(data.len());
                self.len[self.have..self.have + n].copy_from_slice(&data.split_to(n));
                self.have += n;
                if self.have == self.len.len() {
                    self.have = 0;
                    self.left = u32::from_be_bytes(self.len) as usize;
                    self.ended = self.left == 0;
                }
                continue;
            }
            let run = data.split_to(self.left.min(data.len()));
            self.left -= run.len();
            if first.is_empty() {
                first = run;
                continue;
            }
            if joined.is_empty() {
                joined.reserve(first.len() + run.len() + data.len());
                joined.extend_from_slice(&first);
            }
            joined.extend_from_slice(&run);
        }
        Ok(if joined.is_empty() {
            first
        } else {
            joined.freeze()
        })
    }

    /// Whether the closing frame has arrived.
    pub(super) fn ended(&self) -> bool {
        self.ended
    }
}
