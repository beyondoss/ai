//! `GET /v1/logs` (DESIGN.md "Logs"): the RPC's `logs` op, answered as one JSON document, or with `follow=true`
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

use std::time::Duration;

use bytes::Bytes;
use tokio::sync::mpsc;

use super::jobs::json_bytes_ok;
use super::{ApiError, Call, Op, Query};
use crate::LogsQuery;
use crate::http::{self, Resp};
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

pub(crate) async fn serve(call: Call, _op: Op) -> Resp {
    let line = http::Line::new("job", "true");
    let resp = run(&call).await.unwrap_or_else(ApiError::into_resp);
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

fn number(q: &Query, key: &str) -> Result<Option<u64>, ApiError> {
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
fn reader(call: &Call, query: LogsQuery) -> Result<Reader, ApiError> {
    open(&call.ctx, query, false).map_err(|e| match refused(&e) {
        Some(r) => super::jobs::api(r),
        None => refusal(e.status, &e.message),
    })
}

/// The error a read that could not go on is.
fn ended(f: Failure) -> ApiError {
    match f {
        Failure::Refused(why) => ApiError::new(409, "conflict", why),
        Failure::Busy => ApiError::new(503, turn::BUSY, BUSY_WHY).retry_after(1),
        Failure::Read(why) => ApiError::new(500, "internal_error", why),
    }
}

/// Run a read into `out` on a task of its own, to its end or until this request is dropped.
async fn gather<A: Answer>(
    reader: Reader,
    follow: bool,
    out: impl FnOnce(mpsc::Sender<Bytes>) -> A,
) -> Result<A, ApiError> {
    // Its receiver lives as long as this request: the reader stops when it goes.
    let (caller, _here) = mpsc::channel(1);
    let work = drive(reader, follow, None, out(caller));
    // PROTOTYPE: the read on a thread of its own, named so that a bench can lower its priority.
    let task = if std::env::var_os("EXECD_PROTO_THREAD").is_some() {
        scan_thread().spawn(work)
    } else {
        tokio::spawn(work)
    };
    task.await
        .map_err(|_| ApiError::new(500, "internal_error", "the logs read failed"))
}

async fn run(call: &Call) -> Result<Resp, ApiError> {
    let raw = call.parts.uri.query().map(form_query);
    let (q, jobs) = Query::parse_repeating(
        raw.as_deref(),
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
            "tally",
        ],
        "job",
    )?;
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
    let all_scopes = match q.get("all_scopes") {
        None | Some("false") => false,
        Some("true") => true,
        Some(_) => {
            return Err(ApiError::invalid_request("`all_scopes` is true or false"));
        }
    };
    if all_scopes && q.get("scope").is_some() {
        return Err(ApiError::invalid_request(
            "`all_scopes` reads every scope: it takes no `scope`",
        ));
    }
    let text = |k: &str| q.get(k).map(str::to_owned);
    let number_of = |k: &str| number(&q, k);
    let query = LogsQuery {
        scope: (!all_scopes).then(|| q.get("scope").unwrap_or("").to_owned()),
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
    // Asked once, from this request's own headers, as for the RPC.
    let granted = all_scopes
        && (cfg!(feature = "mut_rest_logs_grants_all")
            || call
                .ctx
                .opts
                .log_grant
                .as_ref()
                .is_some_and(|grant| grant(&call.parts.headers)));
    if all_scopes && !granted {
        return Err(refusal(403, NOT_GRANTED));
    }
    if let Some(kind) = q.get("tally") {
        return tally(call, query, kind).await;
    }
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
    let mut doc = read(reader(call, query.clone())?, asked).await?;
    if follow_ms > 0 && doc.entries.len() == ROOM && !doc.more {
        let mut poll = LogsQuery {
            follow: true,
            cursor: doc.cursor.clone(),
            tail: None,
            ..query
        };
        let wait = Duration::from_millis(follow_ms);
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
            let next = read(reader(call, poll)?, asked).await?;
            doc = Document {
                before: doc.before,
                ..next
            };
        }
    }
    // A read on from a cursor scrolls forward: it has no `before`.
    Ok(json_bytes_ok(200, doc.body(sent.is_none())))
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
}

/// Kept free before the entries for what goes in front of them, so that the body is the entries where they are.
const ROOM: usize = 4 << 10;

impl Document {
    /// `{"before"?,"cursor","entries","more"}`, around the entries as they were written.
    fn body(self, with_before: bool) -> Bytes {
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
        out.extend_from_slice(if self.more { b"true}" } else { b"false}" });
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
        Bytes::from(out).slice(start..)
    }
}

/// The sink of one document: the entries a commit followed, and those still waiting for theirs.
struct Page {
    caller: mpsc::Sender<Bytes>,
    entries: Vec<u8>,
    /// How much of `entries` is committed, and how much the reader has been told was taken.
    committed: usize,
    handed: usize,
    lines: u64,
    pending_lines: u64,
    cursor: Option<String>,
    before: Option<String>,
    more: bool,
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

/// Gather a read that does not follow into one document.
async fn read(reader: Reader, asked: Asked<'_>) -> Result<Document, ApiError> {
    let page = gather(reader, false, |caller| Page {
        caller,
        entries: vec![0; ROOM],
        committed: ROOM,
        handed: ROOM,
        lines: 0,
        pending_lines: 0,
        cursor: asked.cursor.map(str::to_owned),
        before: None,
        more: false,
        tailing: asked.tail,
        full: false,
        busy: false,
        failed: None,
    })
    .await?;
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
    })
}

/// The sink of a long poll: whether there is an entry to give.
struct Waiter {
    caller: mpsc::Sender<Bytes>,
    seen: bool,
    failed: Option<Failure>,
}

impl Waiter {
    fn new(caller: mpsc::Sender<Bytes>) -> Self {
        Self {
            caller,
            seen: false,
            failed: None,
        }
    }

    /// `true`: there is an entry. A search that got no turn counts: the read after it says so.
    fn entry(self) -> Result<bool, ApiError> {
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

    // Something to hand over is what ends the wait.
    fn held(&self) -> usize {
        usize::from(self.seen)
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

// ---- PROTOTYPE: counts fed straight from the reader, and a thread of its own for reads ----

fn scan_thread() -> &'static tokio::runtime::Handle {
    static HANDLE: std::sync::OnceLock<tokio::runtime::Handle> = std::sync::OnceLock::new();
    HANDLE.get_or_init(|| {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .thread_name("logscan")
            .build()
            .unwrap_or_else(|_| std::process::abort());
        let handle = rt.handle().clone();
        let _ = std::thread::Builder::new()
            .name("logscan".into())
            .spawn(move || rt.block_on(std::future::pending::<()>()));
        handle
    })
}

enum Count {
    Fields(logs_query::FieldCatalog),
    Chart(Box<logs_query::Aggregator>),
}

struct Tally {
    caller: mpsc::Sender<Bytes>,
    count: Count,
    cursor: Option<String>,
    more: bool,
    lines: u64,
    pending: usize,
    failed: Option<Failure>,
}

impl Answer for Tally {
    fn entry(&mut self, e: &Entry<'_>) {
        if e.kind != "line" {
            return;
        }
        let line = e.line.as_deref().unwrap_or_default().as_bytes();
        self.lines += 1;
        match &mut self.count {
            Count::Fields(c) => c.add(line),
            Count::Chart(a) => a.add(
                line,
                &logs_query::Meta {
                    job: e.job,
                    run: e.run,
                    stream: e.stream.unwrap_or_default(),
                    time_ms: i64::try_from(e.ns / 1_000_000).unwrap_or(i64::MAX),
                },
            ),
        }
        self.pending += line.len();
    }
    fn shows(&self) -> bool {
        false
    }
    fn commit(&mut self, c: Commit) {
        if c.cursor.is_some() {
            self.cursor = c.cursor;
        }
        self.more |= c.more;
    }
    fn fail(&mut self, f: Failure) {
        self.failed = Some(f);
    }
    // What the reader takes as a batch: it hands, and yields, as for a sink that writes.
    fn held(&self) -> usize {
        self.pending
    }
    async fn hand(&mut self, _: bool) -> Result<(), crate::exec::Cut> {
        self.pending = 0;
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

async fn tally(call: &Call, mut query: LogsQuery, kind: &str) -> Result<Resp, ApiError> {
    use serde_json::{Value, json};
    let now = i64::try_from(crate::times::now_ns() / 1_000_000).unwrap_or(0);
    let chart = |op: &str, field: Option<&str>, by: &[&str]| {
        logs_query::Aggregator::new(logs_query::AggRequest {
            start_ms: now - 3_600_000,
            end_ms: now + 120_000,
            granularity_s: Some(60),
            calculations: vec![logs_query::Calculation {
                op: logs_query::Op::parse(op).unwrap_or(logs_query::Op::Count),
                field: field.map(str::to_owned),
            }],
            breakdowns: by.iter().map(|s| (*s).to_owned()).collect(),
        })
        .map(|a| Count::Chart(Box::new(a)))
        .map_err(|e| ApiError::invalid_request(e.to_string()))
    };
    let mut count = match kind {
        "fields" => Count::Fields(logs_query::FieldCatalog::default()),
        "count" => chart("count", None, &[])?,
        "p95" => chart("p95", Some("duration_ms"), &["path"])?,
        _ => return Err(ApiError::invalid_request("tally is fields, count or p95")),
    };
    query.tail = None;
    query.limit = None;
    let (mut lines, mut reads) = (0u64, 0u32);
    loop {
        let out = gather(reader(call, query.clone())?, false, |caller| Tally {
            caller,
            count,
            cursor: query.cursor.clone(),
            more: false,
            lines: 0,
            pending: 0,
            failed: None,
        })
        .await?;
        if let Some(f) = out.failed {
            return Err(ended(f));
        }
        (lines, reads, count) = (lines + out.lines, reads + 1, out.count);
        if !out.more {
            break;
        }
        query.cursor = out.cursor;
    }
    let doc = match count {
        Count::Fields(c) => {
            let found = c.finish();
            let fields: Vec<Value> = found
                .fields
                .into_iter()
                .map(|f| json!([f.name, f.kind.name(), f.count, f.values, f.capped]))
                .collect();
            json!({ "fields": fields })
        }
        Count::Chart(a) => {
            let r = a.finish();
            json!({ "series": r.series.iter().map(|s| json!([s.group, s.values])).collect::<Vec<_>>() })
        }
    };
    let mut doc = doc;
    doc["lines"] = json!(lines);
    doc["reads"] = json!(reads);
    Ok(json_bytes_ok(200, Bytes::from(doc.to_string())))
}
