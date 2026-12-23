//! A line longer than a part: read whole from the ring, judged once, and let go of. Every part of it goes by that
//! verdict. The decision is `execd_jobs::logs` ([`line_is`]).

use super::super::output::{self, Guard};
use super::super::*;
use super::lines::{PART_MAX, pieces};
use super::source::{CHUNK, bounds};
use execd_jobs::logs::{LINE_MAX, LineIs, item_time, line_is};
use logs_query::summarize;
use tokio::sync::Mutex;

/// One judgement at a time in the process, so what they hold is one line of [`LINE_MAX`], however many reads run.
static ONE: Mutex<()> = Mutex::const_new(());

/// The longest `level` carried to a line's other parts.
const LEVEL_MAX: usize = 64;

/// What the frame of a part of a long line says beside its text.
pub(super) struct Said {
    pub(super) level: Option<String>,
    /// On the first part only.
    pub(super) message: Option<String>,
    /// The line was not searched: it is given whatever was asked.
    pub(super) unsearched: bool,
}

/// What a long line is to a read.
pub(super) struct Verdict {
    /// The offset the line begins at.
    pub(super) line: u64,
    pub(super) matched: bool,
    pub(super) unsearched: bool,
    pub(super) level: Option<String>,
}

pub(super) enum Judged {
    /// Judged, with the line's `message` for its first part.
    Line(Verdict, Option<String>),
    /// It may still grow, `len` bytes so far.
    Unfinished { len: u64 },
}

/// The bytes of stream `s` from `line` up to its newline, or to [`LINE_MAX`] and a little past.
struct Whole {
    text: Vec<u8>,
    ended: bool,
    /// Some of it is no longer held, or could not be read.
    lost: bool,
}

/// Judge the line of stream `s` that begins at `line`, of the run born at `born`. `keep` is the query, over the
/// line's time and its text.
/// `Err`: output still held could not be read.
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
    let mut at = line;
    // When the line's first byte was read.
    let mut time = None;
    loop {
        if whole.lost || whole.ended || whole.text.len() as u64 > LINE_MAX {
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
        let Some((guard, Ok(window))) = output::read_checked(out, upto, at, CHUNK).await else {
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
        if from != at || data.is_empty() {
            whole.lost = true;
            break;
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
    let is = if whole.lost {
        LineIs::TooLong
    } else {
        line_is(len, whole.ended)
    };
    let unsearched = |line| Verdict {
        line,
        matched: true,
        unsearched: true,
        level: None,
    };
    let judged = match is {
        LineIs::Unfinished => Judged::Unfinished { len },
        LineIs::Whole => {
            let said = summarize(&whole.text);
            let verdict = Verdict {
                line,
                matched: keep(item_time(time.unwrap_or(born), born), &whole.text),
                unsearched: false,
                level: said.level.filter(|l| l.len() <= LEVEL_MAX),
            };
            Judged::Line(verdict, said.message.filter(|m| m.len() <= PART_MAX))
        }
        LineIs::TooLong => Judged::Line(unsearched(line), None),
    };
    drop((whole, one));
    Ok((out, judged))
}
