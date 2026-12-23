//! `GET /v1/logs` (DESIGN.md "Logs"): the RPC's `logs` op, answered as one JSON document, or with `follow=true`
//! as the op's own NDJSON stream.
//!
//! There is one reader: [`crate::jobs`]'s `logs` op (`jobs/logs.rs`). This handler turns the query into the
//! request the RPC would have read, runs it through [`crate::jobs::serve`], and gathers the frames it streams
//! into `{entries, cursor, more}`, `entries` being the frames in the order they came. The order, the filters, the
//! cursor and what an entry says are the RPC's; nothing is decided here beyond the bounds of one document.
//!
//! **The cursor** is the RPC's: the cursor frame after a batch names exactly what the batch gave, so an entry
//! that arrived after the last cursor frame is dropped, never returned, and the next read from `cursor` gives it
//! (no gap, no duplicate). `more`
//! is true when the answer stopped at `limit` or at [`MAX_BYTES`]: read again from `cursor`.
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

use serde_json::{Value, json};

use super::jobs::{Answer, answer, bare, json_ok, rpc};
use super::{ApiError, Call, Op, Query};
use crate::http::{Body, Request, Resp};
use crate::jobs::logs::search;

/// Lines of a read that names no place to read from.
const DEFAULT_TAIL: u64 = 100;
/// Lines in one answer when `limit` is absent, and the most `limit` may ask.
const DEFAULT_LIMIT: u64 = 1000;
const MAX_LIMIT: u64 = 10_000;
/// The longest `follow_ms`: under every idle limit of a connection (`execd_wire::HEARTBEAT_MS` is its beat).
const MAX_FOLLOW_MS: u64 = 60_000;
/// A document stops at the first cursor frame past this many bytes of entries.
const MAX_BYTES: usize = 4 << 20;

pub(crate) async fn serve(call: Call, _op: Op) -> Resp {
    match run(&call).await {
        Ok(r) => r,
        Err(e) => e.into_resp(),
    }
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

/// What the RPC refused, in the REST error shape: its sentence is the message.
fn refusal(status: u16, doc: &Value) -> ApiError {
    let message = doc
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or("the logs read was refused");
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

/// The frames a read has committed (a cursor frame followed them), or still waiting for theirs.
#[derive(Default)]
struct Frames {
    entries: Vec<Value>,
    bytes: usize,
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
    // The op refuses the read unless it is granted. Asked once, from this request's own headers, as for the RPC.
    let granted = all_scopes
        && (cfg!(feature = "mut_rest_logs_grants_all")
            || call
                .ctx
                .opts
                .log_grant
                .as_ref()
                .is_some_and(|grant| grant(&call.parts.headers)));
    let base = || {
        let mut base = bare();
        base.log_granted = granted;
        base
    };
    let mut job = json!({
        "op": "logs",
        "scope": q.get("scope").unwrap_or(""),
        "follow": follow,
        "all_scopes": all_scopes,
    });
    // A tail, a page back and a stream have no default limit; one that is given goes to the op, which refuses
    // the pairs it does not take.
    if (tail.is_none() && !page && !follow) || q.get("limit").is_some() {
        job["limit"] = json!(limit);
    }
    if let Some(n) = tail {
        job["tail"] = json!(n);
    }
    if !jobs.is_empty() {
        job["names"] = json!(jobs);
    }
    for key in [
        "run", "stream", "query", "context", "cursor", "since", "until", "before",
    ] {
        let Some(v) = q.get(key) else { continue };
        job[key] = if key == "run" || key == "context" {
            json!(number(&q, key)?)
        } else {
            json!(v)
        };
    }
    if follow {
        let mut stream = base();
        stream.hold = call.hold.clone();
        return op(call, stream, job).await;
    }
    // A read with no `cursor` also says what is older.
    let sent = q.get("cursor").filter(|c| !c.is_empty());
    let asked = Asked {
        cursor: sent,
        tail: tail.is_some() || page,
        limit: (tail.is_none() && !page).then_some(limit),
    };
    let mut doc = read(op(call, base(), job.clone()).await?, asked).await?;
    if follow_ms > 0 && doc.entries.is_empty() && !doc.more {
        job["follow"] = json!(true);
        job["cursor"] = json!(doc.cursor);
        if let Some(j) = job.as_object_mut() {
            j.remove("tail");
        }
        let wait = Duration::from_millis(follow_ms);
        let coming = op(call, base(), job.clone()).await?;
        let woke = tokio::time::timeout(wait, has_entry(coming)).await;
        if let Ok(entry) = woke
            && entry?
        {
            job["follow"] = json!(false);
            job["limit"] = json!(limit);
            let asked = Asked {
                cursor: doc.cursor.as_deref(),
                tail: false,
                limit: Some(limit),
            };
            let next = read(op(call, base(), job).await?, asked).await?;
            doc = Document {
                before: doc.before,
                ..next
            };
        }
    }
    let mut body = json!({
        "entries": doc.entries,
        "cursor": doc.cursor,
        "more": doc.more,
    });
    // A read on from a cursor scrolls forward: it has no `before`.
    if sent.is_none() {
        body["before"] = doc.before;
    }
    Ok(json_ok(200, &body))
}

/// Run one `logs` request: the op's stream of frames, or what it refused.
async fn op(call: &Call, base: Request, job: Value) -> Result<Resp, ApiError> {
    match answer(rpc(call, base, job).await) {
        Answer::Stream(resp) => Ok(resp),
        Answer::Refused(r) => Err(super::jobs::api(r)),
        Answer::Doc(status, doc) => Err(refusal(status, &doc)),
    }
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
    entries: Vec<Value>,
    cursor: Option<String>,
    before: Value,
    more: bool,
}

/// The next frame of the op's stream that is not the heartbeat's `{}`, and its size.
struct Stream {
    rx: tokio::sync::mpsc::Receiver<Bytes>,
    buf: Vec<u8>,
}

impl Stream {
    fn new(resp: Resp) -> Result<Self, ApiError> {
        let Body::Stream(rx) = resp.into_body() else {
            return Err(ApiError::new(500, "internal_error", "unexpected body"));
        };
        Ok(Self {
            rx,
            buf: Vec::new(),
        })
    }

    async fn next(&mut self) -> Result<Option<(Value, usize)>, ApiError> {
        loop {
            if let Some(nl) = memchr::memchr(b'\n', &self.buf) {
                let raw: Vec<u8> = self.buf.drain(..=nl).collect();
                let frame = serde_json::from_slice(&raw).map_err(|_| {
                    ApiError::new(
                        500,
                        "internal_error",
                        "the logs op sent a frame that is not JSON",
                    )
                })?;
                return Ok(Some((frame, raw.len())));
            }
            let Some(chunk) = self.rx.recv().await else {
                return Ok(None);
            };
            self.buf.extend_from_slice(&chunk);
        }
    }
}

/// An `error` frame's sentence, and whether it is that another search holds the turn.
fn error(frame: &Value) -> Option<(&str, bool)> {
    let why = frame.get("error").and_then(Value::as_str)?;
    let busy = frame.get("code").and_then(Value::as_str) == Some(search::BUSY);
    Some((why, busy))
}

/// Wait for a follow to have an entry to give (`true`) or to end with none. A search that got no turn counts:
/// the read after it says so.
async fn has_entry(resp: Resp) -> Result<bool, ApiError> {
    let mut stream = Stream::new(resp)?;
    while let Some((frame, _)) = stream.next().await? {
        match error(&frame) {
            Some((why, false)) => return Err(ApiError::new(409, "conflict", why)),
            Some((_, true)) => return Ok(true),
            None if frame.get("type").is_some() => return Ok(true),
            None => {}
        }
    }
    Ok(false)
}

/// Gather a read that does not follow into one document.
async fn read(resp: Resp, asked: Asked<'_>) -> Result<Document, ApiError> {
    let mut stream = Stream::new(resp)?;
    let (mut done, mut pending) = (Frames::default(), Frames::default());
    let mut cursor = asked.cursor.map(str::to_owned);
    let mut more = false;
    let mut before = Value::Null;
    let mut tailing = asked.tail;
    while let Some((frame, len)) = stream.next().await? {
        if let Some((why, busy)) = error(&frame) {
            if !busy {
                return Err(ApiError::new(409, "conflict", why));
            }
            // With nothing to give, say why; else give what was read, and that there is more.
            if done.entries.is_empty() && before.is_null() {
                return Err(ApiError::new(503, search::BUSY, why).retry_after(1));
            }
            more = true;
            break;
        }
        // A frame that commits what came before it: a cursor, or a page back's `before`.
        if frame.get("cursor").is_some() || frame.get("before").is_some() {
            if let Some(c) = frame.get("cursor").and_then(Value::as_str) {
                cursor = Some(c.to_owned());
            }
            if let Some(b) = frame.get("before") {
                before = b.clone();
            }
            more |= frame.get("more").is_some();
            done.entries.append(&mut pending.entries);
            done.bytes += pending.bytes;
            pending.bytes = 0;
            if !std::mem::take(&mut tailing) && done.bytes >= MAX_BYTES {
                more = true;
                break;
            }
        } else if frame.get("type").is_some() {
            pending.bytes += len;
            pending.entries.push(frame);
        }
    }
    // The stream ended with frames no cursor followed: the op broke its contract.
    if !more && !pending.entries.is_empty() {
        return Err(ApiError::new(
            500,
            "internal_error",
            "the logs op ended without a cursor for its last frames",
        ));
    }
    let lines = done.entries.iter().filter(|e| e["type"] == "line").count() as u64;
    more |= asked.limit.is_some_and(|limit| lines >= limit);
    Ok(Document {
        entries: done.entries,
        cursor,
        before,
        more,
    })
}
