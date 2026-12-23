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
//! (no gap, no duplicate). `follow_ms` is a long poll: the read waits up to that long for the first batch that
//! has an entry, and answers at once with it; with nothing it answers empty, with the cursor it was given. `more`
//! is true when the answer stopped at `limit` or at [`MAX_BYTES`]: read again from `cursor`.
//!
//! `tail=N` answers the newest N lines, the entries among them, and a cursor after them, in one document; it
//! takes neither `cursor` nor `limit`, and `follow_ms` waits only if the tail is empty. With none of `cursor`,
//! `limit`, `since`, `before` or `tail`, the read is `tail=100`. A read with no `cursor` says `before`, null when
//! nothing older is kept; `before=` answers the page before it, with a null `cursor`.
//!
//! The request's scope is its own (`scope`, default `""`). `all_scopes=true` reads every scope's jobs, each
//! entry carrying its `scope`: the one read of another scope there is, allowed only by the embedder's
//! [`crate::Options::log_grant`] for this request's headers (else `403`), and not with `scope`.

use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::jobs::{Answer, answer, bare, json_ok, rpc};
use super::{ApiError, Call, Op, Query};
use crate::http::{Body, Resp};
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
    let tail = number(&q, "tail")?.or_else(|| {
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
    let mut base = bare();
    if all_scopes {
        base.log_granted = cfg!(feature = "mut_rest_logs_grants_all")
            || call
                .ctx
                .opts
                .log_grant
                .as_ref()
                .is_some_and(|grant| grant(&call.parts.headers));
    }
    let mut job = json!({
        "op": "logs",
        "scope": q.get("scope").unwrap_or(""),
        "follow": follow || follow_ms > 0,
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
        base.hold = call.hold.clone();
    }
    let deadline = (follow_ms > 0).then(|| Instant::now() + Duration::from_millis(follow_ms));
    let resp = match answer(rpc(call, base, job).await) {
        Answer::Stream(resp) => resp,
        Answer::Refused(r) => return Err(super::jobs::api(r)),
        Answer::Doc(status, doc) => return Err(refusal(status, &doc)),
    };
    if follow {
        return Ok(resp);
    }
    let Body::Stream(mut rx) = resp.into_body() else {
        return Err(ApiError::new(500, "internal_error", "unexpected body"));
    };
    let (mut done, mut pending) = (Frames::default(), Frames::default());
    let mut cursor = q.get("cursor").map(str::to_owned);
    let mut more = false;
    let mut before = Value::Null;
    // Until a tail's one frame: the tail is whole in one document, and the wait does not cut its scan.
    let mut tailing = tail.is_some() || page;
    // Likewise until a search's first frame: without one, a poll would give back the cursor it was sent and
    // never get past the backlog.
    let searching = q.get("query").is_some();
    let mut unplaced = searching;
    let mut buf: Vec<u8> = Vec::new();
    'read: loop {
        let chunk = match deadline {
            Some(d) if !tailing && !unplaced => {
                match tokio::time::timeout_at(d.into(), rx.recv()).await {
                    Ok(c) => c,
                    // The wait is over: whatever no cursor frame has followed stays for the next read.
                    Err(_) => break,
                }
            }
            _ => rx.recv().await,
        };
        let Some(chunk) = chunk else { break };
        buf.extend_from_slice(&chunk);
        while let Some(nl) = memchr::memchr(b'\n', &buf) {
            let raw: Vec<u8> = buf.drain(..=nl).collect();
            let frame: Value = serde_json::from_slice(&raw).map_err(|_| {
                ApiError::new(
                    500,
                    "internal_error",
                    "the logs op sent a frame that is not JSON",
                )
            })?;
            if let Some(why) = frame.get("error").and_then(Value::as_str) {
                if frame.get("code").and_then(Value::as_str) != Some(search::BUSY) {
                    return Err(ApiError::new(409, "conflict", why));
                }
                // With nothing to give, say why; else give what was read, and that there is more.
                if done.entries.is_empty() && before.is_null() {
                    return Err(ApiError::new(503, search::BUSY, why).retry_after(1));
                }
                more = true;
                break 'read;
            }
            // A frame that commits what came before it: a cursor, or a page back's `before`.
            if frame.get("cursor").is_some() || frame.get("before").is_some() {
                unplaced = false;
                let unfinished = frame.get("more").is_some();
                more |= unfinished;
                // A wait's frame after no entry keeps the cursor that was sent, unless it got somewhere.
                if let Some(c) = frame.get("cursor").and_then(Value::as_str)
                    && (deadline.is_none()
                        || searching
                        || unfinished
                        || !pending.entries.is_empty()
                        || cursor.is_none())
                {
                    cursor = Some(c.to_owned());
                }
                if let Some(b) = frame.get("before") {
                    before = b.clone();
                }
                done.entries.append(&mut pending.entries);
                done.bytes += pending.bytes;
                pending.bytes = 0;
                if !std::mem::take(&mut tailing) && done.bytes >= MAX_BYTES {
                    more = true;
                    break 'read;
                }
                // A long poll answers with the first batch that has something, or that ran out of time.
                if deadline.is_some() && (unfinished || !done.entries.is_empty()) {
                    break 'read;
                }
            } else if frame.get("type").is_some() {
                pending.bytes += raw.len();
                pending.entries.push(frame);
            }
            // `{}` is the heartbeat.
        }
    }
    // The stream ended (not a wait that ran out) with frames no cursor followed: the op broke its contract.
    if deadline.is_none() && !pending.entries.is_empty() {
        return Err(ApiError::new(
            500,
            "internal_error",
            "the logs op ended without a cursor for its last frames",
        ));
    }
    let lines = done.entries.iter().filter(|e| e["type"] == "line").count() as u64;
    more |= tail.is_none() && !page && lines >= limit;
    let mut doc = json!({
        "entries": done.entries,
        "cursor": cursor,
        "more": more,
    });
    // A read on from a cursor scrolls forward: it has no `before`.
    if q.get("cursor").is_none_or(str::is_empty) {
        doc["before"] = before;
    }
    Ok(json_ok(200, &doc))
}
