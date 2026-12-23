//! The `logs` op (ADR 0005, L3 to L7): the output of a scope's named jobs, as lines, merged by time, filtered,
//! resumable by a cursor, optionally followed. Nothing here is a second store: it reads each job's ring
//! ([`crate::ring::Ring`]) and its time index ([`crate::times::Times`]) where they are, under the job's output lock
//! ([`super::output`]).
//!
//! The parts, each using only those before it:
//!
//! - `lines`: bytes into lines. `order`: the keys entries sort by. `turn`: a search's budget.
//! - `long`: a line longer than a part, judged whole.
//! - `select`: whether a line counts. `context`: the lines around a match. `entry`: an entry, and its JSON.
//! - `answer`: the sink a read writes to.
//! - `source`: one job's ring as the entries that come next from it. `cursor`: what `cursor` and `before` hold.
//! - `merge`: the jobs of a read, written in order. `scan`: backwards, to where a tail begins. `commit`: the
//!   `cursor` and `before` frames. `drive`: the loop. Here: the entry points and how a request is read.
//!
//! A new kind of answer over the same lines is an [`Answer`] and leaves the reader alone.
//!
//! **A line** is the bytes of one stream (`stdout` or `stderr`) up to a newline (L7). Every job of the scope is
//! read, a named one under its name and an unnamed one under its id; a one-shot command is not a job. A line over [`lines::PART_MAX`] is split into parts of at most that many
//! bytes, each its own offset, all but the last marked `partial` (never cut short, never dropped). A line's time
//! is the time of the read that delivered its first byte ([`crate::times::Times::time_at`]). The text is the
//! raw bytes as UTF-8 text (a byte that is not UTF-8 is U+FFFD); a match ignores ANSI escapes and the line keeps
//! them.
//!
//! **One list.** A read is one list of entries: `line`, `started` (the run's start), `exited` (its end) and `gap`
//! (the time of the next line it gives). Each has a key `(time, run, place, rank)` ([`execd_jobs::logs::Key`]),
//! and a read is the entries in key order ([`execd_jobs::logs::merge_lt`]), so each run's own lines keep their
//! order and an exit never sorts before the run's last line. A run is read (one ring read of [`source::CHUNK`] bytes under
//! its lock) only when its next entry could come next, and at most [`execd_jobs::logs::LOADED_MAX`] runs hold
//! output at once: another is let go of and read again from its place. A line is held back only until it ends: an
//! unterminated last line of a running job is not delivered (the cursor stays before it), and is delivered when it
//! ends or when the job does. A line that ends after later ones were read comes then, out of time order.
//!
//! **The cursor** is opaque: URL-safe base64 of
//! `{"v":4,"q":query,"k":mark,"s":seen,"r":range,"o":[[[born, run, stdout, stderr, flags], job, mark, scope]]}`,
//! and `p`, a page's end, when it is the rest of a page back that was cut short (`cursor::Named`).
//! It says "every entry up to `k` was given" ([`execd_jobs::logs::given`]); `o` names only the runs that differ:
//! those still writing, those whose end this read did not see, and those with an entry at or before the mark still to come
//! ([`execd_jobs::logs::may_omit`]). A run is known by the stamp it was born with; one born after `s` is new. So a
//! finished run that was read costs nothing, and the cursor is bounded by the runs still open
//! ([`execd_jobs::logs::cursor_lists`]); finished runs read part of the way are named too while the text stays under
//! [`execd_jobs::logs::CURSOR_CHARS`] (`lemma_cursor_bounded`). A resume of a named run goes through
//! [`execd_jobs::logs::cursor_resume`]: a byte in the ring is read; one the ring evicted is one `gap` entry whose
//! `bytes` is the distance from where the reader was to the first line it is given (the evicted bytes and the
//! fragment of the line that was cut at the ring's edge, [`execd_jobs::logs::gap_cuts`]); one past the job's end
//! is `409`.
//!
//! **Tail** (`tail: N`, never with a cursor or a `limit`): the reader scans the rings backwards from their ends,
//! the runs with the newest output first, until no unread line could be among the newest `N + 1`
//! ([`execd_jobs::logs::tail_reads`]), keeping keys and sizes only. Then it reads forward from the `N`th as any
//! resume does ([`execd_jobs::logs::tail_start`]): every entry from the oldest of those lines on. With no more
//! than `N` lines it is everything kept. Text past [`execd_jobs::logs::TAIL_BYTES`] is not given, and the frame
//! says `more`. Nothing is written until the scan is done, and one cursor frame ends the whole answer, so a
//! reader cut off before it has been given nothing.
//!
//! **Back.** An answer read with no cursor says `before`: where its oldest line is when older lines are kept
//! ([`execd_jobs::logs::older_page`]), else null. A read given `before` is a tail of what comes before that place
//! ([`execd_jobs::logs::page_ceil`]): pages share no entry and miss none, and the gap at the oldest end is in the
//! last. A line a run had not finished at the first answer is the cursor's alone: `before` carries where that
//! cursor reads such runs on ([`execd_jobs::logs::page_holds`]). A page ends with a `before` frame and no cursor: what comes next is the first answer's cursor. A page
//! too big for one answer also gives a cursor, which reads the rest of it.
//!
//! **A time range** (`since`, `until`; [`range`]) is the entries between two keys
//! ([`execd_jobs::logs::in_span`]), and `before` a second upper one. A run is read from where its time index says
//! the range can begin ([`execd_jobs::logs::index_from`]), and no further than its first entry past the end. A
//! cursor and a `before` carry the range as it was resolved when first asked, and that wins over a `since` or
//! `until` sent with them: they are not among the filters a cursor belongs to.
//!
//! **A run that is gone** (removed, or dropped by the retention) while its reader was not done with it is one
//! `gap` with no `bytes` ([`execd_jobs::logs::vanished_owes`]): a cursor names each run with its job for this. A
//! run a cursor leaves out ([`execd_jobs::logs::may_omit`]) and that is then removed is not announced.
//!
//! **A followed range** (`follow` with `until`) ends with a cursor frame saying `end` once `until` has passed
//! and everything before it was given, a line begun before it having ended.
//!
//! **Search** (`select`, `context`, `turn`): `query` filters lines only; `started`, `exited` and `gap` are
//! always given for the runs the request selects. `context: N` gives the N lines before and after each match,
//! of the same run and stream; a line before a match that came out long ago comes with it, with its own earlier
//! `t`. A page back gives each of its matches all its lines ([`execd_jobs::logs::page_reads`]). A search reads
//! for [`turn::SEARCH_BUDGET`] an answer: then its frame says `more: true`, once that cursor is past the one it
//! was given ([`execd_jobs::logs::search_stops`]). A follow says so and goes on. The cursor's mark says every
//! entry up to it was judged, rejected ones too ([`execd_jobs::logs::judged_mark`]), and a run the cursor does
//! not name is read on from it, at the time index's place.
//!
//! **Follow** waits on the table's change signal (the tail bumps it when it has written, the same wake-up
//! `attach` waits on): no polling. A follower is not activity (L5): once it has caught up it gives its request's
//! count back ([`crate::http::Hold::release`]), so it neither keeps the server awake nor holds its connection
//! against the idle timeout. Reading a sleeping sandbox wakes it by arriving; nothing else is owed.
//!
//! **Scope** (L4): the request's own. The one exception is `all_scopes`, which only an embedder that set
//! [`crate::Options::log_grant`] can allow; otherwise it is `403`.

mod answer;
mod commit;
mod context;
mod cursor;
mod drive;
mod entry;
mod lines;
mod long;
mod merge;
mod order;
mod range;
mod scan;
mod select;
mod source;
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
pub(crate) mod turn;

pub(crate) use answer::{Answer, BUSY_WHY, Commit, Failure};
use bytes::Bytes;
pub(crate) use drive::drive;
pub(crate) use entry::{Entry, Order};

use super::*;
use crate::refused::Refused;
use cursor::{Given, decode_cursor, decode_place, query_hash};
pub(crate) use merge::Reader;
use range::Range;
use select::Want;

/// The most `tail` may ask: the most lines one REST document holds (`limit`). The text of what a tail gives is
/// bounded too ([`execd_jobs::logs::TAIL_BYTES`]).
pub(crate) const TAIL_MAX: u64 = 10_000;
/// The lines of a page back when `tail` names none.
pub(crate) const PAGE: u64 = 100;

/// Why `all_scopes` may not be asked by a request that was not granted it.
pub(crate) const NOT_GRANTED: &str =
    "all_scopes is not granted to this request: a logs request sees its own scope";

/// `logs`: the request's own scope, or every scope when granted and asked.
pub(super) fn serve(ctx: &Arc<Ctx>, req: &Request, job: JobReq) -> Resp {
    if job.all_scopes && !req.log_granted {
        return http::error_response(403, NOT_GRANTED);
    }
    if job.match_.is_some() || job.where_.is_some() {
        return http::error_response(400, "`match` and `where` are gone: send `query`");
    }
    let follow = job.follow;
    let query = crate::LogsQuery {
        scope: (!job.all_scopes).then_some(job.scope),
        names: job.names,
        run: job.run,
        stream: job.stream,
        query: job.query,
        context: job.context,
        follow,
        cursor: job.cursor,
        limit: job.limit,
        tail: job.tail,
        since: job.since,
        until: job.until,
        before: job.before,
    };
    match open(ctx, query, false) {
        Ok(reader) => stream(reader, follow, req.hold.clone(), req.beat),
        Err(e) => match refused(&e) {
            Some(r) => r.resp(),
            None => http::error_response(e.status, &e.message),
        },
    }
}

/// A refusal with a code of its own, as the library says it.
fn refusal(r: &Refused) -> crate::LogsError {
    crate::LogsError {
        status: r.status(),
        code: Some(r.code()),
        message: r.sentence(),
        at: r.at(),
    }
}

/// [`refusal`] read back.
pub(crate) fn refused(e: &crate::LogsError) -> Option<Refused> {
    e.code.map(|code| {
        if code == Refused::CursorQuery.code() {
            return Refused::CursorQuery;
        }
        Refused::InvalidQuery {
            why: e.message.clone(),
            at: e.at,
        }
    })
}

/// The reader's NDJSON as an answer's body.
pub(crate) fn stream(
    reader: Reader,
    follow: bool,
    hold: Option<std::sync::Weak<http::Hold>>,
    beat: Duration,
) -> Resp {
    let (resp, out) = http::stream_response();
    let out = answer::Stream::new(Sink::new(out, beat, None));
    tokio::spawn(drive(reader, follow, hold, out));
    resp
}

/// The library's `logs`: the same reader as the op, for a caller in this process (no grant to ask: the caller
/// chooses `scope: None` for every scope). The frames of the op, as NDJSON batches, until the query ends, or
/// the receiver is dropped.
pub(crate) fn read(
    ctx: &Arc<Ctx>,
    query: crate::LogsQuery,
) -> Result<tokio::sync::mpsc::Receiver<Bytes>, crate::LogsError> {
    let follow = query.follow;
    let reader = open(ctx, query, true)?;
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let out = answer::Stream::new(Sink::new(tx, ctx.opts.heartbeat, None));
    tokio::spawn(drive(reader, follow, None, out));
    Ok(rx)
}

/// The query's reader, its cursor checked against the jobs it names. The one place `logs` is parsed.
pub(crate) fn open(
    ctx: &Arc<Ctx>,
    q: crate::LogsQuery,
    marks: bool,
) -> Result<Reader, crate::LogsError> {
    let bad = |status, message: &str| crate::LogsError {
        status,
        code: None,
        message: message.to_string(),
        at: None,
    };
    let stream = match q.stream.as_deref() {
        None | Some("" | "both") => [true, true],
        Some("stdout") => [true, false],
        Some("stderr") => [false, true],
        Some(_) => return Err(bad(400, "stream is stdout, stderr or both")),
    };
    let cursor = q.cursor.as_deref().filter(|c| !c.is_empty());
    let resumed = cursor.is_some();
    let cin = match cursor {
        None => Given::default(),
        Some(c) => {
            decode_cursor(c).ok_or_else(|| bad(400, "cursor is not one this endpoint gave"))?
        }
    };
    let query = select::parse(q.query.as_deref()).map_err(|e| {
        let refused = Refused::InvalidQuery {
            why: e.to_string(),
            // The parser counts from 1.
            at: e.at.map(|at| at.saturating_sub(1)),
        };
        refusal(&refused)
    })?;
    let context = q.context.unwrap_or(0);
    if context > context::CONTEXT_MAX {
        return Err(bad(
            400,
            &format!("context is 0 to {}", context::CONTEXT_MAX),
        ));
    }
    // A follower that reconnects sends its first request again with the cursor: the cursor wins.
    let tail = q.tail.filter(|_| !(q.follow && resumed));
    if let Some(n) = tail {
        if !(1..=TAIL_MAX).contains(&n) {
            return Err(bad(400, &format!("tail is 1 to {TAIL_MAX}")));
        }
        if resumed {
            return Err(bad(400, "tail does not take a cursor: it gives one"));
        }
        if q.limit.is_some_and(|l| l > 0) {
            return Err(bad(400, "tail does not take a limit"));
        }
    }
    if q.follow && cin.page.is_some() {
        return Err(bad(400, "a page's cursor does not take follow"));
    }
    let asked = Range::parse(q.since.as_deref(), q.until.as_deref(), times::now_ns())
        .map_err(|why| bad(400, &why))?;
    let want = Want {
        names: q.names,
        run: q.run,
        stream,
        query,
        context,
        counted: false,
    };
    let limit = q.limit.filter(|&n| n > 0);
    let place = match q.before.as_deref().filter(|b| !b.is_empty()) {
        None => None,
        Some(_) if resumed => return Err(bad(400, "before does not take a cursor")),
        Some(_) if q.follow => return Err(bad(400, "before does not take follow")),
        Some(_) if limit.is_some() => {
            return Err(bad(400, "before takes tail, not limit"));
        }
        Some(b) => {
            Some(decode_place(b).ok_or_else(|| bad(400, "before is not one this endpoint gave"))?)
        }
    };
    let hash = query_hash(q.scope.as_deref(), &want);
    if (resumed && cin.query != hash) || place.as_ref().is_some_and(|(p, _)| p.q != hash) {
        return Err(refusal(&Refused::CursorQuery));
    }
    // A relative time was fixed by the first request: what resumes or scrolls back from it carries it.
    let times = match &place {
        Some((p, _)) => p.r,
        None if resumed => cin.range,
        None => asked.resolved().map_err(|why| bad(400, why))?,
    };
    let tail = tail.or(place.is_some().then_some(PAGE));
    let (cuts, before) = match place {
        Some((p, key)) => (p.o, Some(key)),
        None => (Vec::new(), None),
    };
    let mut reader =
        Reader::new(ctx.clone(), q.scope, want, limit, tail, cin).bounded(times, before);
    reader.cuts = cuts;
    reader.marks = marks;
    reader.discover().map_err(|why| bad(409, &why))?;
    Ok(reader)
}
