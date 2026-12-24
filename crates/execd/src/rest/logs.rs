//! `GET` and `QUERY /v1/logs` (DESIGN.md "Logs"): the RPC's `logs` op, answered as one JSON document, or with `follow=true`
//! as the op's own NDJSON stream.
//!
//! There is one reader: the `logs` op's (`jobs/logs.rs`). This handler turns the query into its
//! [`crate::LogsQuery`] and is one of its sinks ([`Answer`]): a [`Page`] writes each entry into the document as
//! the reader gives it. The order, the filters, the cursor and what an entry says are the reader's; nothing is
//! decided here beyond the bounds of one document.
//!
//! **The cursor** is the reader's: the commit after a batch names exactly what the batch gave, so an entry given
//! after the last commit is dropped, never returned, and the next read from `cursor` gives it (no gap, no
//! duplicate). A read the disk refused is `500`, and the cursor it was asked with still reads. `more`
//! is true when the answer is not all there is: it stopped at `limit` or at [`MAX_BYTES`], the reader's commit said
//! so (a search out of time, a tail cut at its bytes), or another search held the turn part way through.
//!
//! `follow_ms` is a long poll: it is the same read, and only when that has nothing to give does it wait, up to
//! that long, for an entry to come, and then read again. So a poll that is behind answers as a read without it.
//!
//! `tail=N` answers the newest N lines, the entries among them, and a cursor after them, in one document; it
//! takes neither `cursor` nor `limit`. With none of `cursor`,
//! `limit`, `since`, `before` or `tail`, the read is `tail=100`. A read with no `cursor` says `before`, null when
//! nothing older is kept; `before=` answers the page before it, with a null `cursor`.
//!
//! The request's scope is its own (`scope`, default `""`). `all_scopes=true` reads every scope's jobs, each
//! entry carrying its `scope`: the one read of another scope there is, allowed only by the embedder's
//! [`crate::Options::log_grant`] for this request's headers (else `403`), and not with `scope`.

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use hyper::Method;
use hyper::header::CONTENT_TYPE;
use serde::Deserialize;
use tokio::sync::mpsc;

use super::insight::Tally;
use super::{ApiError, Call, Op, Query, decode, held, read_body_of};
use crate::LogsQuery;
use crate::http::{self, Resp};
use crate::jobs::WRITE_MAX;
use crate::jobs::logs::{
    Answer, BUSY_WHY, Commit, Entry, Failure, NOT_GRANTED, Order, Reader, drive, open, refused,
    stream, turn,
};

/// Lines of a read that names no place to read from.
const DEFAULT_TAIL: u64 = 100;
/// Lines in one answer when `limit` is absent, and the most `limit` may ask.
const DEFAULT_LIMIT: u64 = 1000;
const MAX_LIMIT: u64 = 10_000;
/// The longest `follow_ms`: under every idle limit of a connection (`execd_wire::HEARTBEAT_MS` is its beat).
const MAX_FOLLOW_MS: u64 = 60_000;
/// A document stops at the first cursor frame past this many bytes of entries.
const MAX_BYTES: usize = 1 << 20;
/// The most a `QUERY` body may be: eight of the largest stdin write, 1 MiB. A cursor takes under 64 bytes for each
/// running program, so it holds the cursor of 16,000 of them.
const QUERY_MAX_BYTES: usize = 8 * WRITE_MAX;

pub(crate) async fn serve(mut call: Call, _op: Op) -> Resp {
    let line = http::Line::new("job", "true");
    let resp = run(&mut call).await.unwrap_or_else(ApiError::into_resp);
    line.done(resp.status().as_u16(), "answered");
    resp
}

/// The query string with a `+` in `query` read as the space a form sends it for (`curl --data-urlencode`).
fn form_query(raw: &str) -> String {
    let pairs: Vec<String> = raw
        .split('&')
        .map(|p| match p.strip_prefix("query=") {
            Some(v) => format!("query={}", v.replace('+', "%20")),
            None => p.to_owned(),
        })
        .collect();
    pairs.join("&")
}

/// A `QUERY` body: GET's parameters, a number as a number, `job` as a list. `null` is absent.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    scope: Option<String>,
    all_scopes: Option<bool>,
    job: Option<Vec<String>>,
    run: Option<u64>,
    stream: Option<String>,
    query: Option<String>,
    context: Option<u64>,
    cursor: Option<String>,
    limit: Option<u64>,
    tail: Option<u64>,
    since: Option<String>,
    until: Option<String>,
    before: Option<String>,
    follow: Option<bool>,
    follow_ms: Option<u64>,
}

/// A read's parameters and its `job`s, from where the method carries them: GET's query string, or `QUERY`'s body.
/// `allowed` is the route's parameters. Everything after this is the same for both.
pub(super) async fn params(
    call: &mut Call,
    allowed: &[&str],
) -> Result<(Query, Vec<String>), ApiError> {
    if call.parts.method == Method::QUERY {
        // Boxed: a GET's future does not carry the body's read.
        return Box::pin(body_params(call, allowed)).await;
    }
    let raw = call.parts.uri.query().map(form_query);
    Query::parse_repeating(raw.as_deref(), allowed, "job")
}

async fn body_params(call: &mut Call, allowed: &[&str]) -> Result<(Query, Vec<String>), ApiError> {
    // The body is the whole request: nothing is taken from the URI.
    Query::parse(call.parts.uri.query(), &[])?;
    let Some(kind) = call.parts.headers.get(CONTENT_TYPE) else {
        return Err(ApiError::invalid_request(
            "a QUERY needs `Content-Type: application/json`",
        ));
    };
    let kind = kind.to_str().unwrap_or("").split(';').next().unwrap_or("");
    if !kind.trim().eq_ignore_ascii_case("application/json") {
        return Err(ApiError::unsupported_media_type());
    }
    let max = QUERY_MAX_BYTES.min(call.ctx.opts.max_request_bytes);
    let b: Body = decode(&read_body_of(call, max).await?)?;
    let number = |n: Option<u64>| n.map(|n| n.to_string());
    let flag = |f: Option<bool>| f.map(|f| f.to_string());
    let given = [
        ("scope", b.scope),
        ("all_scopes", flag(b.all_scopes)),
        ("run", number(b.run)),
        ("stream", b.stream),
        ("query", b.query),
        ("context", number(b.context)),
        ("cursor", b.cursor),
        ("limit", number(b.limit)),
        ("tail", number(b.tail)),
        ("since", b.since),
        ("until", b.until),
        ("before", b.before),
        ("follow", flag(b.follow)),
        ("follow_ms", number(b.follow_ms)),
    ];
    let mut map = BTreeMap::new();
    for (name, value) in given {
        let Some(value) = value else { continue };
        // A route that has no such parameter does not know the member.
        if !allowed.contains(&name) {
            return Err(ApiError::new(
                400,
                "unknown_field",
                format!("unknown field `{name}`"),
            ));
        }
        map.insert(name.to_owned(), value);
    }
    Ok((Query(map), b.job.unwrap_or_default()))
}

/// The scope a request reads: its own (`scope`, default `""`), or `None` for every scope, which only the
/// embedder's grant for this request's headers allows. Asked once, as for the RPC.
pub(super) fn scope_of(call: &Call, q: &Query) -> Result<Option<String>, ApiError> {
    let all = match q.get("all_scopes") {
        None | Some("false") => false,
        Some("true") => true,
        Some(_) => return Err(ApiError::invalid_request("`all_scopes` is true or false")),
    };
    if !all {
        return Ok(Some(q.get("scope").unwrap_or("").to_owned()));
    }
    if q.get("scope").is_some() {
        return Err(ApiError::invalid_request(
            "`all_scopes` reads every scope: it takes no `scope`",
        ));
    }
    let granted = cfg!(feature = "mut_rest_logs_grants_all")
        || call
            .ctx
            .opts
            .log_grant
            .as_ref()
            .is_some_and(|grant| grant(&call.parts.headers));
    if !granted {
        return Err(refusal(403, NOT_GRANTED));
    }
    Ok(None)
}

pub(super) fn number(q: &Query, key: &str) -> Result<Option<u64>, ApiError> {
    q.get(key)
        .map(|v| {
            v.parse::<u64>().map_err(|_| {
                ApiError::invalid_request(format!("`{key}` is a non-negative integer"))
            })
        })
        .transpose()
}

/// What the reader refused at the open, in the REST error shape: its sentence is the message.
fn refusal(status: u16, message: &str) -> ApiError {
    match status {
        400 => ApiError::invalid_request(message),
        403 => ApiError::new(403, "forbidden", message),
        409 => ApiError::new(409, "conflict", message),
        _ => ApiError::new(
            500,
            "internal_error",
            format!("the logs op answered {status}"),
        ),
    }
}

/// The reader of `query`, or its refusal.
pub(super) fn reader(call: &Call, query: LogsQuery) -> Result<Reader, ApiError> {
    open(&call.ctx, query, false).map_err(|e| match refused(&e) {
        Some(r) => super::jobs::api(r),
        None => refusal(e.status, &e.message),
    })
}

/// The error a read that could not go on is.
pub(super) fn ended(f: Failure) -> ApiError {
    match f {
        Failure::Refused(why) => ApiError::new(409, "conflict", why),
        Failure::Busy => ApiError::new(503, turn::BUSY, BUSY_WHY).retry_after(1),
        Failure::Read(why) => ApiError::new(500, "internal_error", why),
    }
}

/// Run a read into `out` on a task of its own, to its end or until this request is dropped.
pub(super) async fn gather<A: Answer>(
    reader: Reader,
    follow: bool,
    out: impl FnOnce(mpsc::Sender<Bytes>) -> A,
) -> Result<A, ApiError> {
    // Its receiver lives as long as this request: the reader stops when it goes.
    let (caller, _here) = mpsc::channel(1);
    tokio::spawn(drive(reader, follow, None, out(caller)))
        .await
        .map_err(|_| ApiError::new(500, "internal_error", "the logs read failed"))
}

async fn run(call: &mut Call) -> Result<Resp, ApiError> {
    let (q, jobs) = params(
        call,
        &[
            "scope",
            "all_scopes",
            "job",
            "run",
            "stream",
            "query",
            "context",
            "cursor",
            "limit",
            "tail",
            "since",
            "until",
            "before",
            "follow",
            "follow_ms",
        ],
    )
    .await?;
    let call = &*call;
    let limit = number(&q, "limit")?.unwrap_or(DEFAULT_LIMIT);
    if limit == 0 || limit > MAX_LIMIT {
        return Err(ApiError::invalid_request(format!(
            "`limit` is 1 to {MAX_LIMIT}"
        )));
    }
    let follow_ms = number(&q, "follow_ms")?.unwrap_or(0);
    if follow_ms > MAX_FOLLOW_MS {
        return Err(ApiError::invalid_request(format!(
            "`follow_ms` is 0 to {MAX_FOLLOW_MS}"
        )));
    }
    let follow = match q.get("follow") {
        None | Some("false") => false,
        Some("true") => true,
        Some(_) => return Err(ApiError::invalid_request("`follow` is true or false")),
    };
    if follow && follow_ms > 0 {
        return Err(ApiError::invalid_request(
            "`follow` streams and `follow_ms` waits once: give one of them",
        ));
    }
    let given = |k: &str| q.get(k).is_some_and(|v| !v.is_empty());
    let page = given("before");
    if page && follow_ms > 0 {
        return Err(ApiError::invalid_request("before does not take follow"));
    }
    // A poll that sends its first request again with its cursor: the cursor wins.
    let tail = number(&q, "tail")?
        .filter(|_| !(follow_ms > 0 && given("cursor")))
        .or_else(|| {
            let placed = ["cursor", "since", "limit", "before"];
            (!placed.iter().any(|k| given(k))).then_some(DEFAULT_TAIL)
        });
    let scope = scope_of(call, &q)?;
    let text = |k: &str| q.get(k).map(str::to_owned);
    let number_of = |k: &str| number(&q, k);
    let query = LogsQuery {
        scope,
        names: jobs.clone(),
        run: number_of("run")?,
        stream: text("stream"),
        query: text("query"),
        context: number_of("context")?,
        follow,
        cursor: text("cursor"),
        // A tail, a page back and a stream have no default limit; one that is given goes to the reader, which
        // refuses the pairs it does not take.
        limit: ((tail.is_none() && !page && !follow) || q.get("limit").is_some()).then_some(limit),
        tail,
        since: text("since"),
        until: text("until"),
        before: text("before"),
    };
    if follow {
        let reader = reader(call, query)?;
        let beat = http::beat_of(&call.parts.headers, call.ctx.opts.heartbeat);
        return Ok(stream(reader, true, call.hold.clone(), beat));
    }
    // A read with no `cursor` also says what is older.
    let sent = q.get("cursor").filter(|c| !c.is_empty());
    let asked = Asked {
        cursor: sent,
        tail: tail.is_some() || page,
        limit: (tail.is_none() && !page).then_some(limit),
    };
    let searches = query.query.is_some();
    let room = held::room(held::DOCUMENT_KIB, searches).await?;
    let mut doc = read(reader(call, query.clone())?, asked, room).await?;
    if follow_ms > 0 && doc.entries.len() == ROOM && !doc.more {
        let mut poll = LogsQuery {
            follow: true,
            cursor: doc.cursor.clone(),
            tail: None,
            ..query
        };
        let wait = Duration::from_millis(follow_ms);
        // A reader waiting for a line holds no room.
        doc.room = None;
        let coming = gather(reader(call, poll.clone())?, true, Waiter::new);
        if let Ok(woke) = tokio::time::timeout(wait, coming).await
            && woke?.entry()?
        {
            poll.follow = false;
            poll.limit = Some(limit);
            let asked = Asked {
                cursor: doc.cursor.as_deref(),
                tail: false,
                limit: Some(limit),
            };
            let room = held::room(held::DOCUMENT_KIB, searches).await?;
            let next = read(reader(call, poll)?, asked, room).await?;
            // What the first read left out was before the cursor the second began at.
            doc = Document {
                before: doc.before,
                skipped: doc.skipped + next.skipped,
                ..next
            };
        }
    }
    // A read on from a cursor scrolls forward: it has no `before`.
    // Without room, nothing came of the wait: the empty document of before it.
    let room = doc.room.take().unwrap_or_else(held::Room::none);
    let (body, start) = doc.body(sent.is_none());
    Ok(held::send(call, body, start, room))
}

/// What one document is read with.
struct Asked<'a> {
    cursor: Option<&'a str>,
    /// The answer begins with a tail or a page, whole in one document.
    tail: bool,
    /// The most lines, for a read oldest first.
    limit: Option<u64>,
}

struct Document {
    /// [`ROOM`] bytes, then the entries' JSON, each followed by a comma.
    entries: Vec<u8>,
    cursor: Option<String>,
    before: Option<String>,
    more: bool,
    /// Lines the search left out for their size.
    skipped: u64,
    /// What `entries` holds of the budget ([`held`]).
    room: Option<held::Room>,
}

/// Kept free before the entries for what goes in front of them, so that the body is the entries where they are.
const ROOM: usize = 4 << 10;

impl Document {
    /// `{"before"?,"cursor","entries","more","skipped_long_lines"?}`, around the entries as they were written.
    fn body(self, with_before: bool) -> (Vec<u8>, usize) {
        let mut head = Vec::with_capacity(ROOM);
        head.push(b'{');
        // Writing to memory does not fail.
        if with_before {
            head.extend_from_slice(b"\"before\":");
            let _ = serde_json::to_writer(&mut head, &self.before);
            head.push(b',');
        }
        head.extend_from_slice(b"\"cursor\":");
        let _ = serde_json::to_writer(&mut head, &self.cursor);
        head.extend_from_slice(b",\"entries\":[");
        let mut out = self.entries;
        if out.len() > ROOM && out.ends_with(b",") {
            out.pop();
        }
        out.extend_from_slice(b"],\"more\":");
        out.extend_from_slice(if self.more { b"true" } else { b"false" });
        if self.skipped > 0 {
            out.extend_from_slice(b",\"skipped_long_lines\":");
            let _ = serde_json::to_writer(&mut out, &self.skipped);
        }
        out.push(b'}');
        // Tokens longer than the room are not expected; they cost a copy, not the answer.
        let start = match ROOM.checked_sub(head.len()) {
            Some(start) => {
                out[start..ROOM].copy_from_slice(&head);
                start
            }
            None => {
                out.splice(..ROOM, head);
                0
            }
        };
        (out, start)
    }
}

/// The sink of one document: the entries a commit followed, and those still waiting for theirs.
pub(super) struct Page {
    caller: mpsc::Sender<Bytes>,
    room: Option<held::Room>,
    entries: Vec<u8>,
    /// How much of `entries` is committed, and how much the reader has been told was taken.
    committed: usize,
    handed: usize,
    lines: u64,
    pending_lines: u64,
    cursor: Option<String>,
    before: Option<String>,
    more: bool,
    skipped: u64,
    /// The first commit ends a tail or a page, however big.
    tailing: bool,
    /// No more is wanted.
    full: bool,
    /// Another search held the turn.
    busy: bool,
    failed: Option<Failure>,
}

impl Answer for Page {
    fn entry(&mut self, e: &Entry<'_>) {
        e.write(Order::Document, &mut self.entries);
        self.entries.push(b',');
        self.pending_lines += u64::from(e.kind == "line");
    }

    fn commit(&mut self, c: Commit) {
        if let Some(cursor) = c.cursor {
            self.cursor = Some(cursor);
        }
        if let Some(before) = c.before {
            self.before = before;
        }
        self.more |= c.more;
        self.skipped += c.skipped_long_lines;
        self.committed = self.entries.len();
        self.lines += std::mem::take(&mut self.pending_lines);
        if !std::mem::take(&mut self.tailing) && self.committed - ROOM >= MAX_BYTES {
            (self.more, self.full) = (true, true);
        }
    }

    fn fail(&mut self, f: Failure) {
        match f {
            Failure::Busy => self.busy = true,
            f => self.failed = Some(f),
        }
    }

    fn held(&self) -> usize {
        self.entries.len() - self.handed
    }

    async fn hand(&mut self, _: bool) -> Result<(), crate::exec::Cut> {
        self.handed = self.entries.len();
        if self.full {
            return Err(crate::exec::Cut::Gone);
        }
        Ok(())
    }

    fn caller(&self) -> mpsc::Sender<Bytes> {
        self.caller.clone()
    }

    // A document is never a follow.
    async fn quiet(&mut self) -> Result<(), crate::exec::Cut> {
        std::future::pending().await
    }

    fn beat(&mut self) {}
}

/// What a read that does not follow is gathered into: a document or a count. One type for both, so that the
/// reader is compiled once for them.
pub(super) enum Gathered {
    Page(Page),
    Count(Box<Tally>),
}

impl Answer for Gathered {
    fn entry(&mut self, e: &Entry<'_>) {
        match self {
            Self::Page(p) => p.entry(e),
            Self::Count(t) => t.entry(e),
        }
    }

    fn shows(&self) -> bool {
        match self {
            Self::Page(p) => p.shows(),
            Self::Count(t) => t.shows(),
        }
    }

    fn commit(&mut self, c: Commit) {
        match self {
            Self::Page(p) => p.commit(c),
            Self::Count(t) => t.commit(c),
        }
    }

    fn fail(&mut self, f: Failure) {
        match self {
            Self::Page(p) => p.fail(f),
            Self::Count(t) => t.fail(f),
        }
    }

    fn held(&self) -> usize {
        match self {
            Self::Page(p) => p.held(),
            Self::Count(t) => t.held(),
        }
    }

    async fn hand(&mut self, last: bool) -> Result<(), crate::exec::Cut> {
        match self {
            Self::Page(p) => p.hand(last).await,
            Self::Count(t) => t.hand(last).await,
        }
    }

    fn caller(&self) -> mpsc::Sender<Bytes> {
        match self {
            Self::Page(p) => p.caller(),
            Self::Count(t) => t.caller(),
        }
    }

    async fn quiet(&mut self) -> Result<(), crate::exec::Cut> {
        match self {
            Self::Page(p) => p.quiet().await,
            Self::Count(t) => t.quiet().await,
        }
    }

    fn beat(&mut self) {}
}

/// Gather a read that does not follow into one document.
async fn read(reader: Reader, asked: Asked<'_>, room: held::Room) -> Result<Document, ApiError> {
    // The room goes with the page into the reader's task, which goes on for a moment after its caller has left.
    let sink = gather(reader, false, |caller| {
        Gathered::Page(Page {
            caller,
            room: Some(room),
            entries: vec![0; ROOM],
            committed: ROOM,
            handed: ROOM,
            lines: 0,
            pending_lines: 0,
            cursor: asked.cursor.map(str::to_owned),
            before: None,
            more: false,
            skipped: 0,
            tailing: asked.tail,
            full: false,
            busy: false,
            failed: None,
        })
    })
    .await?;
    let Gathered::Page(page) = sink else {
        return Err(ApiError::new(500, "internal_error", "the logs read failed"));
    };
    if let Some(f) = page.failed {
        return Err(ended(f));
    }
    let mut more = page.more;
    let mut entries = page.entries;
    if page.busy {
        // With nothing to give, say why; else give what was read, and that there is more.
        if page.committed == ROOM && page.before.is_none() {
            return Err(ended(Failure::Busy));
        }
        more = true;
    }
    // Entries no commit followed: the reader broke its contract.
    if !more && entries.len() > page.committed {
        return Err(ApiError::new(
            500,
            "internal_error",
            "the logs op ended without a cursor for its last frames",
        ));
    }
    entries.truncate(page.committed);
    more |= asked.limit.is_some_and(|limit| page.lines >= limit);
    Ok(Document {
        entries,
        cursor: page.cursor,
        before: page.before,
        more,
        skipped: page.skipped,
        room: page.room,
    })
}

/// The sink of a long poll: whether there is an entry to give.
pub(crate) struct Waiter {
    caller: mpsc::Sender<Bytes>,
    seen: bool,
    failed: Option<Failure>,
}

impl Waiter {
    pub(crate) fn new(caller: mpsc::Sender<Bytes>) -> Self {
        Self {
            caller,
            seen: false,
            failed: None,
        }
    }

    /// `true`: there is an entry. A search that got no turn counts: the read after it says so.
    pub(crate) fn entry(self) -> Result<bool, ApiError> {
        match self.failed {
            Some(Failure::Busy) => Ok(true),
            Some(f) if !self.seen => Err(ended(f)),
            _ => Ok(self.seen),
        }
    }
}

impl Answer for Waiter {
    fn entry(&mut self, _: &Entry<'_>) {
        self.seen = true;
    }

    fn commit(&mut self, _: Commit) {}

    fn fail(&mut self, f: Failure) {
        self.failed = Some(f);
    }

    fn held(&self) -> usize {
        usize::from(self.seen)
    }

    // The first entry ends the wait: the read after it gives what there is, so none of the rest is read here.
    fn full(&self) -> bool {
        self.seen
    }

    async fn hand(&mut self, _: bool) -> Result<(), crate::exec::Cut> {
        if self.seen {
            return Err(crate::exec::Cut::Gone);
        }
        Ok(())
    }

    fn caller(&self) -> mpsc::Sender<Bytes> {
        self.caller.clone()
    }

    async fn quiet(&mut self) -> Result<(), crate::exec::Cut> {
        std::future::pending().await
    }

    fn beat(&mut self) {}
}
