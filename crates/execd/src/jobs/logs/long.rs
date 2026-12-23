//! A line longer than a part: read whole from the log, judged once, and let go of. Every part of it goes by that
//! verdict. The decision is `execd_jobs::logs` ([`line_is`]).

use super::super::output::{self, Guard};
use super::super::*;
use super::lines::{PART_MAX, pieces};
use super::source::{CHUNK, bounds};
use bytes::BytesMut;
use execd_jobs::logs::{LINE_MAX, LineIs, item_time, line_is};
use logs_query::summarize;
use tokio::sync::Mutex;

/// One judgement at a time in the process, so what they hold is one line of [`LINE_MAX`], however many reads run.
static ONE: Mutex<()> = Mutex::const_new(());

/// The longest `level` carried to a line's other parts.
pub(super) const LEVEL_MAX: usize = 64;

/// What the frame of a part of a long line says beside its text.
pub(super) struct Said {
    pub(super) level: Option<String>,
    /// On the first part only.
    pub(super) message: Option<String>,
}

/// What a long line is to a read.
pub(super) struct Verdict {
    /// The offset the line begins at.
    pub(super) line: u64,
    pub(super) matched: bool,
    /// It is past [`LINE_MAX`], and was not searched.
    pub(super) too_long: bool,
    pub(super) level: Option<String>,
}

pub(super) enum Judged {
    /// Judged, with the line's `message` for its first part.
    Line(Verdict, Option<String>),
    /// It may still grow, `len` bytes so far.
    Unfinished { len: u64 },
}

/// The bytes of stream `s` from `line`, or from the oldest still held, up to its newline, or to [`LINE_MAX`] and a
/// little past.
struct Whole {
    text: Vec<u8>,
    ended: bool,
    /// Its start is no longer held: it cannot be judged.
    lost: bool,
}

/// Judge the line of stream `s` that begins at `line`, of the run born at `born`. `keep` is the query, over the
/// line's time and its text.
/// `Err`: output still held could not be read.
///
/// A line whose start the log has dropped is not judged: what is left of it is given (to a search too, so nothing
/// it may have asked for is hidden), unless that alone is past [`LINE_MAX`]. What was dropped unread is a gap, as
/// any eviction is.
pub(super) async fn judge(
    mut out: Guard,
    cell: &JobCell,
    s: usize,
    line: u64,
    born: u64,
    keep: impl FnOnce(u64, &[u8]) -> bool,
) -> Result<(Guard, Judged), ()> {
    // The turn is never waited for with the output held: that job writes on while another's long line is judged.
    // So whoever has the turn may wait for any output.
    let one = match ONE.try_lock() {
        Ok(one) => one,
        Err(_) => {
            let shared = locked(cell).output.clone();
            drop(out);
            let one = ONE.lock().await;
            out = shared.lock_owned().await;
            one
        }
    };
    let mut whole = Whole {
        text: Vec::with_capacity(usize::try_from(LINE_MAX).unwrap_or(0) + CHUNK),
        ended: false,
        lost: line < bounds(&locked(cell)).0,
    };
    let mut at = line.max(bounds(&locked(cell)).0);
    // When the line's first byte was read.
    let mut time = None;
    loop {
        if whole.ended || whole.text.len() as u64 > LINE_MAX {
            break;
        }
        let upto = {
            let j = locked(cell);
            if at >= bounds(&j).1 {
                whole.ended = j.k.ended();
                break;
            }
            output::Upto::of(&j)
        };
        let Some((guard, Ok(window))) =
            output::read_checked(out, upto, at, CHUNK, false, BytesMut::new()).await
        else {
            return Err(());
        };
        out = guard;
        time = time.or(window.marks.time_at(line));
        let output::Window {
            from,
            data,
            stderr: ranges,
            ..
        } = window;
        if data.is_empty() {
            whole.lost = true;
            break;
        }
        // Dropped under the read: what was gathered so far stands for nothing, start again from what is held.
        if from != at {
            whole.lost = true;
            whole.text.clear();
        }
        at = from + data.len() as u64;
        pieces(from, data, &ranges, |stream, _, piece| {
            if stream != s || whole.ended {
                return;
            }
            let end = memchr::memchr(b'\n', &piece);
            whole.ended = end.is_some();
            whole
                .text
                .extend_from_slice(&piece[..end.unwrap_or(piece.len())]);
        });
        tokio::task::yield_now().await;
    }
    let len = whole.text.len() as u64;
    let unjudged = |too_long| Verdict {
        line,
        matched: true,
        too_long,
        level: None,
    };
    let judged = match line_is(len, whole.ended) {
        LineIs::TooLong => Judged::Line(unjudged(true), None),
        _ if whole.lost => Judged::Line(unjudged(false), None),
        LineIs::Unfinished => Judged::Unfinished { len },
        LineIs::Whole => {
            let said = summarize(&whole.text);
            let verdict = Verdict {
                line,
                matched: keep(item_time(time.unwrap_or(born), born), &whole.text),
                too_long: false,
                level: said.level.filter(|l| l.len() <= LEVEL_MAX),
            };
            Judged::Line(verdict, said.message.filter(|m| m.len() <= PART_MAX))
        }
    };
    drop((whole, one));
    Ok((out, judged))
}
