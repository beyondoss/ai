//! Where a read's answer goes: the reader hands over entries and what commits them, and this is all a caller of
//! it writes. [`Stream`] is the op's and the library's NDJSON; `GET /v1/logs` gathers a document
//! (`rest/logs.rs`).

use super::super::*;
use super::entry::{Entry, Order};
use super::merge::BATCH;
use super::turn;
use serde::Serialize;

/// What commits the entries before it: a `cursor`, a page back's `before`, or both.
#[derive(Default, Serialize)]
pub(crate) struct Commit {
    /// What is older: a token, or that nothing is. In the order the frame has its members.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) before: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) cursor: Option<String>,
    /// A followed range is over.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub(crate) end: bool,
    /// The answer ends short of what there is to give.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub(crate) more: bool,
    /// Lines a search left out, for their size, since the commit before: each is counted by one commit only.
    #[serde(skip_serializing_if = "is_zero")]
    pub(crate) skipped_long_lines: u64,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// Why a read ends with no more to give.
pub(crate) enum Failure {
    /// A cursor past a job's end.
    Refused(String),
    /// Another search holds the turn.
    Busy,
    /// Kept output could not be read: what is after the last commit was not given, and is still there.
    Read(String),
}

/// The sentence of [`Failure::Busy`].
pub(crate) const BUSY_WHY: &str = "another search is running: try again";
/// The `code` of the error frame of a [`Failure::Read`].
pub(crate) const READ_FAILED: &str = "read_failed";

/// A reader's sink.
pub(crate) trait Answer: Send + 'static {
    fn entry(&mut self, e: &Entry<'_>);
    /// `false`: the sink counts lines and shows none, so no time text and no `level` or `message` is made for them.
    fn shows(&self) -> bool {
        true
    }
    fn commit(&mut self, c: Commit);
    fn fail(&mut self, f: Failure);
    /// The bytes written since the last [`Answer::hand`].
    fn held(&self) -> usize;
    /// Enough is held to be handed over: the read stops where it is, and goes on once it is taken.
    fn full(&self) -> bool {
        self.held() >= BATCH
    }
    /// Hand over what is held; `last`: it is owed even past a deadline. `Err`: no more is wanted.
    fn hand(&mut self, last: bool) -> impl Future<Output = Result<(), Cut>> + Send;
    /// A handle whose `closed` resolves when the caller leaves.
    fn caller(&self) -> tokio::sync::mpsc::Sender<Bytes>;
    /// A follow with nothing to say: wait until it must say it is there, then [`Answer::beat`] says so.
    fn quiet(&mut self) -> impl Future<Output = Result<(), Cut>> + Send;
    fn beat(&mut self);
}

/// NDJSON, in batches.
pub(super) struct Stream {
    sink: Sink,
    out: Vec<u8>,
}

impl Stream {
    pub(super) fn new(sink: Sink) -> Self {
        Self {
            sink,
            out: Vec::with_capacity(BATCH + 4096),
        }
    }

    fn frame(&mut self, v: &impl Serialize) {
        let _ = serde_json::to_writer(&mut self.out, v);
        self.out.push(b'\n');
    }
}

impl Answer for Stream {
    fn entry(&mut self, e: &Entry<'_>) {
        e.write(Order::Stream, &mut self.out);
        self.out.push(b'\n');
    }

    fn commit(&mut self, c: Commit) {
        self.frame(&c);
    }

    fn fail(&mut self, f: Failure) {
        self.frame(&match f {
            Failure::Refused(why) => json!({ "error": why }),
            Failure::Busy => json!({ "error": BUSY_WHY, "code": turn::BUSY }),
            Failure::Read(why) => json!({ "error": why, "code": READ_FAILED }),
        });
    }

    fn held(&self) -> usize {
        self.out.len()
    }

    async fn hand(&mut self, last: bool) -> Result<(), Cut> {
        let next = Vec::with_capacity(BATCH + 4096);
        let batch = Bytes::from(std::mem::replace(&mut self.out, next));
        if last {
            self.sink.put_final(batch).await
        } else {
            self.sink.put(batch).await
        }
    }

    fn caller(&self) -> tokio::sync::mpsc::Sender<Bytes> {
        self.sink.caller()
    }

    async fn quiet(&mut self) -> Result<(), Cut> {
        self.sink.quiet().await
    }

    fn beat(&mut self) {
        self.out.extend_from_slice(&frame::heartbeat());
    }
}
