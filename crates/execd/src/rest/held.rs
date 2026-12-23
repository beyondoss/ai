//! **One budget for every answer gathered whole before it is sent** (a logs document, a range of a job's output).
//!
//! A request takes the most its answer can be before anything of it exists: before anything is read, or, for a
//! count, whose read makes nothing of the answer and has its own cap, once it is counted ([`counting`]). It gives back
//! what it did not need as soon as the size is known, and holds the rest until the bytes have left execd. With none
//! to take within the time a search waits for its turn, it is told what a search is told then. A client that takes nothing for
//! [`body_idle`](super::files::body_idle) is cut off and its bytes come back (`tests/answer_budget.rs`).

use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{Semaphore, SemaphorePermit, mpsc, oneshot};

use super::files::Sink;
use super::jobs::json_bytes_ok;
use super::{ApiError, Call};
use crate::fault::{self, At, Who};
use crate::http::{Body, Resp, Transport};
use crate::jobs::logs::{BUSY_WHY, turn};

/// All that answers hold at once, in KiB.
const BUDGET_KIB: u32 = 8 << 10;
/// The most a document of logs can be: the 1 MiB it stops at, what one entry adds, and the buffer's growth.
pub(super) const DOCUMENT_KIB: u32 = 2 << 10;
/// How many searches hold room while they wait for the turn and read: the rest of the budget stays for reads
/// that take no turn.
const SEARCHES: usize = 2;
/// What is handed to the response at once.
const CHUNK: usize = 64 << 10;

fn knob(at: At) -> Option<u64> {
    fault::knob(at, Who::Execd).and_then(|v| v.parse().ok())
}

fn budget() -> u32 {
    static OF: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *OF.get_or_init(|| {
        knob(At::AnswerBudget).map_or(BUDGET_KIB, |n| u32::try_from(n).unwrap_or(BUDGET_KIB))
    })
}

fn free() -> &'static Semaphore {
    static FREE: std::sync::OnceLock<Semaphore> = std::sync::OnceLock::new();
    FREE.get_or_init(|| Semaphore::new(budget() as usize))
}

static SEARCHING: Semaphore = Semaphore::const_new(SEARCHES);
/// One count at a time holds what it counts with and the result it makes of that: so the bound of one
/// (`logs-query`'s, `tests/memory.rs` there) is the bound of all.
static COUNTING: Semaphore = Semaphore::const_new(1);

/// Room taken from the budget for one answer.
pub(super) struct Room {
    held: Option<SemaphorePermit<'static>>,
    /// A search's place, or the count's: given back when the answer is made.
    place: Option<SemaphorePermit<'static>>,
}

impl Room {
    /// For an answer of a few hundred bytes: it takes none of the budget, and so is never told it is busy.
    pub(super) fn none() -> Self {
        Self {
            held: None,
            place: None,
        }
    }
}

fn busy() -> ApiError {
    ApiError::new(503, turn::BUSY, BUSY_WHY).retry_after(1)
}

/// How long room or a place is waited for.
fn patience() -> Duration {
    knob(At::LogsWait).map_or(turn::SEARCH_WAIT, Duration::from_millis)
}

/// The count's place and no room yet: a count takes its room ([`Room::take`]) when it has counted, so that the
/// budget is others' while it reads. One request counts at a time; one that waits holds nothing.
pub(super) async fn counting() -> Result<Room, ApiError> {
    if cfg!(feature = "mut_answers_unbudgeted") {
        return Ok(Room::none());
    }
    let place = tokio::time::timeout(patience(), COUNTING.acquire())
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or_else(busy)?;
    Ok(Room {
        held: None,
        place: Some(place),
    })
}

impl Room {
    /// Take room for an answer of at most `kib`, once it can be said that there is one.
    pub(super) async fn take(&mut self, kib: u32) -> Result<(), ApiError> {
        if cfg!(feature = "mut_answers_unbudgeted") {
            return Ok(());
        }
        let held = tokio::time::timeout(patience(), free().acquire_many(kib.min(budget())))
            .await
            .ok()
            .and_then(Result::ok)
            .ok_or_else(busy)?;
        self.held = Some(held);
        Ok(())
    }

    /// Take what an answer of `bytes` needs over what was taken: for one whose size was not all known before it
    /// was made. One larger than the whole budget takes all of it.
    pub(super) async fn cover(&mut self, bytes: usize) -> Result<(), ApiError> {
        let Some(held) = &mut self.held else {
            return Ok(());
        };
        let want = u32::try_from(bytes.div_ceil(1 << 10))
            .unwrap_or(u32::MAX)
            .min(budget());
        let more = want.saturating_sub(u32::try_from(held.num_permits()).unwrap_or(u32::MAX));
        if more > 0 {
            let extra = tokio::time::timeout(patience(), free().acquire_many(more))
                .await
                .ok()
                .and_then(Result::ok)
                .ok_or_else(busy)?;
            held.merge(extra);
        }
        Ok(())
    }
}

/// Room for an answer of at most `kib`, waiting as long as a search waits for its turn. One larger than the whole
/// budget takes all of it, and so is alone.
pub(super) async fn room(kib: u32, search: bool) -> Result<Room, ApiError> {
    if cfg!(feature = "mut_answers_unbudgeted") {
        return Ok(Room::none());
    }
    let taking = async {
        let place = if search {
            Some(SEARCHING.acquire().await.ok()?)
        } else {
            None
        };
        let held = free().acquire_many(kib.min(budget())).await.ok()?;
        Some(Room {
            held: Some(held),
            place,
        })
    };
    tokio::time::timeout(patience(), taking)
        .await
        .ok()
        .flatten()
        .ok_or_else(busy)
}

/// The bytes of one answer and the room they hold, until the last piece of them is let go of.
struct Held {
    body: Vec<u8>,
    start: usize,
    _room: Option<SemaphorePermit<'static>>,
    /// Dropped with the bytes: what says they have left.
    _gone: oneshot::Sender<()>,
}

impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        &self.body[self.start..]
    }
}

/// Answer `body[start..]`, holding of `room` what it takes until it has left.
pub(super) fn send(call: &Call, mut body: Vec<u8>, start: usize, room: Room) -> Resp {
    body.shrink_to_fit();
    let len = body.len() - start;
    // The place is for reading and making the answer; what is held from here is the answer's own size.
    drop(room.place);
    let mut held = room.held;
    if let Some(all) = &mut held {
        let spare = all
            .num_permits()
            .saturating_sub(body.len().div_ceil(1 << 10));
        drop(all.split(spare));
    }
    let (gone, left) = oneshot::channel();
    let mut rest = Bytes::from_owner(Held {
        body,
        start,
        _room: held,
        _gone: gone,
    });
    let (tx, rx) = mpsc::channel(1);
    let conn = call.parts.extensions.get::<Transport>().cloned();
    // HTTP/2 keeps what a stream's client will not take for as long as the connection lasts, and it is not closed
    // under the other streams: it is handed copies, so giving the stream up lets go of the answer and its room.
    let copied = !conn.as_ref().is_some_and(Transport::cuts);
    let sink = Sink::new(tx, conn);
    let mut resp = json_bytes_ok(200, Bytes::new());
    *resp.body_mut() = Body::Stream(rx);
    resp.headers_mut().insert(
        hyper::header::CONTENT_LENGTH,
        hyper::header::HeaderValue::from(len as u64),
    );
    tokio::spawn(async move {
        while !rest.is_empty() {
            let mut piece = rest.split_to(rest.len().min(CHUNK));
            if copied && !cfg!(feature = "mut_answers_shared_over_http2") {
                piece = Bytes::copy_from_slice(&piece);
            }
            let taken = if cfg!(feature = "mut_answers_never_cut") {
                sink.tx.send(piece).await.is_ok()
            } else {
                sink.send(piece).await
            };
            if !taken {
                return;
            }
        }
        drop(rest);
        if !cfg!(feature = "mut_answers_never_cut") {
            // Handed over is not taken: what the connection still has of it is watched too.
            sink.finish_when(left).await;
        }
    });
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What an answer turns out to be over what was taken for it is taken before it is sent.
    #[tokio::test]
    async fn an_answer_over_its_estimate_holds_all_of_itself() {
        let mut room = Room::none();
        assert!(room.take(1).await.is_ok());
        assert!(room.cover((10 << 10) + 1).await.is_ok());
        assert_eq!(
            room.held.as_ref().map(SemaphorePermit::num_permits),
            Some(11)
        );
        assert!(room.cover(1).await.is_ok());
        assert_eq!(
            room.held.as_ref().map(SemaphorePermit::num_permits),
            Some(11)
        );
    }
}
