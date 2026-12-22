//! `GET /v1/logs` (DESIGN.md "Logs"): the RPC's `logs` op, answered as one JSON document.
//!
//! There is one reader: [`crate::jobs`]'s `logs` op (`jobs/logs.rs`). This handler turns the query into the
//! request the RPC would have read, runs it through [`crate::jobs::serve`], and gathers the frames it streams
//! into `{lines, events, cursor, more}`. The merge, the filters, the cursor, the gap and the `exited` event are
//! the RPC's; nothing is decided here beyond the bounds of one document.
//!
//! **The cursor** is the RPC's: the cursor frame after a batch names exactly what the batch gave, so a line or
//! event that arrived after the last cursor frame is dropped, never returned, and the next read from `cursor`
//! gives it (no gap, no duplicate). `follow_ms` is a long poll: the read waits up to that long for the first
//! batch that has a line or an event, and answers at once with it; with nothing it answers empty, with the
//! cursor it was given. `more` is true when the answer stopped at `limit` or at [`MAX_BYTES`]: read again from `cursor`.
//!
//! `tail=N` answers the newest N lines and a cursor after them, in one document whatever its size (`more` is
//! false); it takes neither `cursor` nor `limit`, and `follow_ms` waits only if the tail is empty.
//!
//! The request's scope is its own (`scope`, default `""`). `all_scopes=true` reads every scope's named jobs, each
//! line and event carrying its `scope`: the one read of another scope there is, allowed only by the embedder's
//! [`crate::Options::log_grant`] for this request's headers (else `403`), and not with `scope`.

use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::jobs::{Answer, answer, bare, json_ok, rpc};
use super::{ApiError, Call, Op, Query};
use crate::http::{Body, Resp};

/// Lines in one answer when `limit` is absent, and the most `limit` may ask.
const DEFAULT_LIMIT: u64 = 1000;
const MAX_LIMIT: u64 = 10_000;
/// The longest `follow_ms`: under every idle limit of a connection (`execd_wire::HEARTBEAT_MS` is its beat).
const MAX_FOLLOW_MS: u64 = 60_000;
/// A document stops at the first cursor frame past this many bytes of lines and events.
const MAX_BYTES: usize = 4 << 20;

pub(crate) async fn serve(call: Call, _op: Op) -> Resp {
    match run(&call).await {
        Ok(r) => r,
        Err(e) => e.into_resp(),
    }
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

/// The frames a read has committed (a cursor frame followed them) and those still waiting for theirs.
#[derive(Default)]
struct Frames {
    lines: Vec<Value>,
    events: Vec<Value>,
    bytes: usize,
}

impl Frames {
    fn is_empty(&self) -> bool {
        self.lines.is_empty() && self.events.is_empty()
    }
}

async fn run(call: &Call) -> Result<Resp, ApiError> {
    let q = Query::parse(
        call.parts.uri.query(),
        &[
            "scope",
            "all_scopes",
            "name",
            "run",
            "stream",
            "contains",
            "cursor",
            "limit",
            "tail",
            "follow_ms",
        ],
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
    let tail = number(&q, "tail")?;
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
        "follow": follow_ms > 0,
        "all_scopes": all_scopes,
    });
    // A tail has no default limit; one that is given goes to the op, which refuses the pair.
    if tail.is_none() || q.get("limit").is_some() {
        job["limit"] = json!(limit);
    }
    if let Some(n) = tail {
        job["tail"] = json!(n);
    }
    if let Some(n) = q.get("name") {
        job["names"] = json!([n]);
    }
    for (key, member) in [
        ("run", None),
        ("stream", None),
        ("contains", Some("match")),
        ("cursor", None),
    ] {
        let Some(v) = q.get(key) else { continue };
        job[member.unwrap_or(key)] = if key == "run" {
            json!(number(&q, "run")?)
        } else {
            json!(v)
        };
    }
    let deadline = (follow_ms > 0).then(|| Instant::now() + Duration::from_millis(follow_ms));
    let resp = match answer(rpc(call, base, job).await) {
        Answer::Stream(resp) => resp,
        Answer::Refused(r) => return Err(super::jobs::api(r)),
        Answer::Doc(status, doc) => return Err(refusal(status, &doc)),
    };
    let Body::Stream(mut rx) = resp.into_body() else {
        return Err(ApiError::new(500, "internal_error", "unexpected body"));
    };
    let (mut done, mut pending) = (Frames::default(), Frames::default());
    let mut cursor = q.get("cursor").map(str::to_owned);
    let mut more = false;
    // Until a tail's one cursor frame: the tail is whole in one document, and the wait does not cut its scan.
    let mut tailing = tail.is_some();
    let mut buf: Vec<u8> = Vec::new();
    'read: loop {
        let chunk = match deadline {
            Some(d) if !tailing => match tokio::time::timeout_at(d.into(), rx.recv()).await {
                Ok(c) => c,
                // The wait is over: whatever no cursor frame has followed stays for the next read.
                Err(_) => break,
            },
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
                return Err(ApiError::new(409, "conflict", why));
            }
            if let Some(c) = frame.get("cursor").and_then(Value::as_str) {
                cursor = Some(c.to_owned());
                done.lines.append(&mut pending.lines);
                done.events.append(&mut pending.events);
                done.bytes += pending.bytes;
                pending.bytes = 0;
                if !std::mem::take(&mut tailing) && done.bytes >= MAX_BYTES {
                    more = true;
                    break 'read;
                }
                // A long poll answers with the first batch that has something.
                if deadline.is_some() && !done.is_empty() {
                    break 'read;
                }
            } else if frame.get("line").is_some() {
                pending.bytes += raw.len();
                pending.lines.push(frame);
            } else if frame.get("event").is_some() {
                pending.bytes += raw.len();
                pending.events.push(frame);
            }
            // `{}` is the heartbeat.
        }
    }
    // The stream ended (not a wait that ran out) with frames no cursor followed: the op broke its contract.
    if deadline.is_none() && !pending.is_empty() {
        return Err(ApiError::new(
            500,
            "internal_error",
            "the logs op ended without a cursor for its last frames",
        ));
    }
    more |= tail.is_none() && done.lines.len() as u64 >= limit;
    Ok(json_ok(
        200,
        &json!({
            "lines": done.lines,
            "events": done.events,
            "cursor": cursor,
            "more": more,
        }),
    ))
}
