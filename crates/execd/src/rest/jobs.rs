//! The job routes (`/v1/jobs...`, design: `docs/rest/DESIGN.md` "Jobs").
//!
//! Every route is the RPC's own job op: the handler turns the HTTP request into the request the RPC
//! would have read ([`rpc`]), runs it through [`crate::jobs::serve`], and turns the answer into the
//! REST one (statuses, the one error shape, the row with `notify`). Nothing is decided here that the
//! RPC does not decide: a handler checks the shape of its input, asks the same functions, and renames
//! the answer. The one thing a handler learns beside the RPC's answer is read through the seam at
//! the end of `jobs.rs` (`rest_exists`, `rest_row`, `rest_notify`).
//!
//! What the RPC cannot say, the kernel's events say (K1 to K3 in DESIGN.md "New decisions"): `PATCH` is
//! one change under the job's lock (an absent `notify` is left alone), `signal` is told why a job was
//! not signalled, and `DELETE` stops and takes one incarnation as one decision. A refusal is a typed
//! value ([`Refused`]) that the RPC renders as its sentence and a route as its code.

use base64::Engine as _;
use hyper::StatusCode;
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};

use super::{ApiError, Call, Op, Query, decode, held, read_body};
use crate::http::{self, Body, Request, Resp};
use crate::job_kernel::Keeping;
use crate::jobs::{self, Deleted, NotifyPatch, Patch, Signalled, WRITE_MAX};
use crate::refused::Refused;
use std::time::Duration;

/// `max` of a non-following output read: the client's `READ_MAX` (the RPC's own default is 0).
const OUTPUT_MAX: u64 = 128 * 1024;
/// The most of one job's output there is to read, whatever `max` says.
const OUTPUT_KEPT: u64 = 8 << 20;

pub(crate) async fn serve(call: Call, op: Op) -> Resp {
    match run(call, op).await {
        Ok(resp) => resp,
        Err(e) => e.into_resp(),
    }
}

async fn run(mut call: Call, op: Op) -> Result<Resp, ApiError> {
    match op {
        Op::JobStart => start(&mut call).await,
        Op::JobList => list(&call).await,
        Op::JobWipe => wipe(&call).await,
        Op::JobGet => get(&call).await,
        Op::JobPatch => patch(&mut call).await,
        Op::JobDelete => delete(&call).await,
        Op::JobOutput => output(&call).await,
        Op::JobStdin => stdin(&mut call).await,
        Op::JobSignal => signal(&mut call).await,
        Op::JobStop => stop(&mut call).await,
        _ => Err(ApiError::not_implemented()),
    }
}

// ---------------------------------------------------------------------------------------------
// Talking to the RPC

/// The scope, the id and the query of a job route.
struct Target {
    scope: String,
    id: String,
    query: Query,
}

fn target(call: &Call, allowed: &[&str]) -> Result<Target, ApiError> {
    let mut keys = vec!["scope"];
    keys.extend_from_slice(allowed);
    let query = Query::parse(call.parts.uri.query(), &keys)?;
    Ok(Target {
        scope: query.get("scope").unwrap_or("").to_string(),
        id: call.id.clone().unwrap_or_default(),
        query,
    })
}

impl Target {
    fn exists(&self, call: &Call) -> bool {
        jobs::rest_exists(&call.ctx, &self.scope, &self.id)
    }

    /// `404 job_not_found` unless the job is in the table.
    fn require(&self, call: &Call) -> Result<(), ApiError> {
        if self.exists(call) {
            Ok(())
        } else {
            Err(not_found())
        }
    }

    /// An optional unsigned integer query parameter.
    fn number(&self, key: &str) -> Result<Option<u64>, ApiError> {
        self.query
            .get(key)
            .map(|v| {
                v.parse::<u64>().map_err(|_| {
                    ApiError::invalid_request(format!("`{key}` is a non-negative integer"))
                })
            })
            .transpose()
    }

    /// An optional boolean query parameter: `true` or `false`.
    fn flag(&self, key: &str) -> Result<Option<bool>, ApiError> {
        match self.query.get(key) {
            None => Ok(None),
            Some("true") => Ok(Some(true)),
            Some("false") => Ok(Some(false)),
            Some(_) => Err(ApiError::invalid_request(format!(
                "`{key}` is `true` or `false`"
            ))),
        }
    }
}

fn not_found() -> ApiError {
    api(Refused::NoJob)
}

/// Run `job` as the RPC would, from a request that carries `base`'s command (a job op without one
/// is refused by the RPC, so the ops that run nothing carry a placeholder, as the clients do).
pub(super) async fn rpc(call: &Call, mut req: Request, job: Value) -> Resp {
    req.job = Some(job);
    req.beat = http::beat_of(&call.parts.headers, call.ctx.opts.heartbeat);
    jobs::serve(&call.ctx, req).await
}

pub(super) fn bare() -> Request {
    Request {
        command: "true".into(),
        args: Vec::new(),
        cwd: None,
        timeout_ms: None,
        stdin: None,
        stream: None,
        job: None,
        env: None,
        env_pairs: Vec::new(),
        beat: std::time::Duration::ZERO,
        rest: false,
        hold: None,
        log_granted: false,
    }
}

/// One job op's answer: its status and JSON body, its refusal, or its stream untouched.
pub(super) enum Answer {
    Doc(u16, Value),
    Refused(Refused),
    Stream(Resp),
}

pub(super) fn answer(mut resp: Resp) -> Answer {
    if let Some(refused) = Refused::of(&mut resp) {
        return Answer::Refused(refused);
    }
    let status = resp.status().as_u16();
    match resp.body() {
        Body::Full(Some(b)) => {
            Answer::Doc(status, serde_json::from_slice(b).unwrap_or(Value::Null))
        }
        Body::Full(None) => Answer::Doc(status, Value::Null),
        Body::Stream(_) => Answer::Stream(resp),
    }
}

/// The REST error for a refusal: its code, message and extras are the variant's.
pub(super) fn api(r: Refused) -> ApiError {
    let mut e = ApiError::new(r.status(), r.code(), r.message());
    if let Some(secs) = r.retry_after() {
        e = e.retry_after(secs);
    }
    if let Some(written) = r.written() {
        e = e.with("written", json!(written));
    }
    if let Some(at) = r.at() {
        e = e.with("at", json!(at));
    }
    e
}

/// An answer that is neither a document, nor a refusal, nor a stream: the job op broke its contract.
fn unexpected(status: u16) -> ApiError {
    ApiError::new(
        500,
        "internal_error",
        format!("the job op answered {status} where it answers a document"),
    )
}

/// An op that answers a document: its body on `200`, else the REST error for what it refused.
async fn rpc_doc(call: &Call, req: Request, job: Value) -> Result<Value, ApiError> {
    match answer(rpc(call, req, job).await) {
        Answer::Doc(200, v) => Ok(v),
        Answer::Refused(r) => Err(api(r)),
        Answer::Doc(status, _) => Err(unexpected(status)),
        Answer::Stream(_) => Err(ApiError::new(500, "internal_error", "unexpected stream")),
    }
}

pub(super) fn json_ok(status: u16, v: &Value) -> Resp {
    json_bytes_ok(status, v.to_string().into())
}

/// [`json_ok`] for a document already written.
pub(super) fn json_bytes_ok(status: u16, body: bytes::Bytes) -> Resp {
    let mut r = http::json_bytes(status, body);
    r.headers_mut().insert(
        hyper::header::CACHE_CONTROL,
        hyper::header::HeaderValue::from_static("no-store"),
    );
    r
}

fn no_content() -> Resp {
    let mut r = Resp::new(Body::Full(None));
    *r.status_mut() = StatusCode::NO_CONTENT;
    r
}

/// A body that may be absent: `{}`.
fn optional<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ApiError> {
    if bytes.iter().all(u8::is_ascii_whitespace) {
        decode(b"{}")
    } else {
        decode(bytes)
    }
}

// ---------------------------------------------------------------------------------------------
// POST /v1/jobs

/// The body's members, DESIGN.md "Jobs".
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StartBody {
    id: Option<Value>,
    command: String,
    #[serde(default)]
    args: Vec<String>,
    cwd: Option<String>,
    env: Option<Value>,
    #[serde(default)]
    label: String,
    /// The job's name (ADR 0005): unique among the scope's running jobs.
    name: Option<String>,
    /// The bytes of output the job keeps.
    retain_bytes: Option<u64>,
    #[serde(default)]
    stdin_open: bool,
    pty: Option<Value>,
    #[serde(default)]
    hold: bool,
}

async fn start(call: &mut Call) -> Result<Resp, ApiError> {
    let t = target(call, &[])?;
    let bytes = read_body(call).await?;
    let b: StartBody = decode(&bytes)?;
    drop(bytes);
    let id = match b.id {
        None => String::new(),
        Some(Value::String(s)) => s,
        Some(_) => return Err(ApiError::invalid_request("`id` is a string")),
    };
    let env_pairs = match &b.env {
        None => Vec::new(),
        Some(env) => http::parse_env(env).map_err(ApiError::invalid_request)?,
    };
    let key = call
        .parts
        .headers
        .get("idempotency-key")
        .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned());
    let mut job = json!({
        "op": "start", "scope": t.scope, "id": id, "hold": b.hold,
        "label": b.label, "stdin_open": b.stdin_open,
    });
    if let Some(p) = b.pty {
        job["pty"] = p;
    }
    if let Some(n) = b.name {
        job["name"] = Value::String(n);
    }
    if let Some(r) = b.retain_bytes {
        job["retain_bytes"] = Value::from(r);
    }
    if let Some(k) = key {
        job["idempotency_key"] = Value::String(k);
    }
    let req = Request {
        command: b.command,
        args: b.args,
        cwd: b.cwd,
        env_pairs,
        ..bare()
    };
    match answer(rpc(call, req, job).await) {
        Answer::Doc(200, v) => Ok(json_ok(201, &v)),
        Answer::Refused(r) => Err(api(r)),
        Answer::Doc(status, _) => Err(unexpected(status)),
        Answer::Stream(mut resp) => {
            *resp.status_mut() = StatusCode::CREATED;
            Ok(resp)
        }
    }
}

// ---------------------------------------------------------------------------------------------
// GET /v1/jobs, GET /v1/jobs/{id}, DELETE /v1/jobs

async fn list(call: &Call) -> Result<Resp, ApiError> {
    let t = target(call, &[])?;
    let mut doc = rpc_doc(call, bare(), json!({ "op": "list", "scope": t.scope })).await?;
    if let Some(rows) = doc.get_mut("jobs").and_then(Value::as_array_mut) {
        for row in rows {
            let id = row
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            row["notify"] = jobs::rest_notify(&call.ctx, &t.scope, &id);
        }
    }
    Ok(json_ok(200, &doc))
}

async fn get(call: &Call) -> Result<Resp, ApiError> {
    let t = target(call, &[])?;
    jobs::rest_fresh(&call.ctx, &t.scope, &t.id).await;
    match jobs::rest_row(&call.ctx, &t.scope, &t.id) {
        Some(row) => Ok(json_ok(200, &row)),
        None => Err(not_found()),
    }
}

async fn wipe(call: &Call) -> Result<Resp, ApiError> {
    // A bare `DELETE /v1/jobs` must not wipe the default scope: the scope is named, even empty.
    let named = call
        .parts
        .uri
        .query()
        .is_some_and(|q| q.split('&').any(|p| p.split('=').next() == Some("scope")));
    if !named {
        return Err(ApiError::new(
            400,
            "missing_scope",
            "name the scope to wipe: `?scope=`, empty for the default scope",
        ));
    }
    let t = target(call, &["grace_ms"])?;
    let mut job = json!({ "op": "wipe", "scope": t.scope });
    if let Some(g) = t.number("grace_ms")? {
        job["grace_ms"] = json!(g);
    }
    let doc = rpc_doc(call, bare(), job).await?;
    Ok(json_ok(200, &doc))
}

// ---------------------------------------------------------------------------------------------
// GET /v1/jobs/{id}/output

async fn output(call: &Call) -> Result<Resp, ApiError> {
    let t = target(call, &["offset", "max", "follow", "output", "mark"])?;
    let follow = t.flag("follow")?.unwrap_or(false);
    let offset = t.number("offset")?.unwrap_or(0);
    let mark = t.query.get("mark");
    if follow {
        if t.query.get("max").is_some() {
            return Err(ApiError::invalid_request(
                "`max` does not apply to `follow`",
            ));
        }
        let mut job = json!({ "op": "attach", "scope": t.scope, "id": t.id, "offset": offset });
        if let Some(m) = mark {
            job["mark"] = json!(m);
        }
        if let Some(o) = t.flag("output")? {
            job["output"] = json!(o);
        }
        return match answer(rpc(call, bare(), job).await) {
            Answer::Stream(resp) => Ok(resp),
            Answer::Refused(r) => Err(api(r)),
            Answer::Doc(status, _) => Err(unexpected(status)),
        };
    }
    if t.query.get("output").is_some() {
        return Err(ApiError::invalid_request("`output` applies to `follow`"));
    }
    let max = t.number("max")?.unwrap_or(OUTPUT_MAX);
    // The mark rides the read: the job answers it under its own lock, so another incarnation's mark
    // is "gone" (404), never the replacement's bytes.
    let mut job =
        json!({ "op": "read", "scope": t.scope, "id": t.id, "offset": offset, "max": max });
    if let Some(m) = mark {
        job["mark"] = json!(m);
    }
    // The answer is the bytes as base64, and while it is made there are two of it.
    let most = max.min(OUTPUT_KEPT) / 3 * 8 + 4096;
    let room = held::room(u32::try_from(most >> 10).unwrap_or(u32::MAX), false).await?;
    let doc = rpc_doc(call, bare(), job).await?;
    // The RPC says `gone` for a job that is not there; REST says what it is.
    if doc.get("state").and_then(Value::as_str) == Some("gone") {
        return Err(not_found());
    }
    Ok(held::send(call, doc.to_string().into_bytes(), 0, room))
}

// ---------------------------------------------------------------------------------------------
// POST /v1/jobs/{id}/stdin

async fn stdin(call: &mut Call) -> Result<Resp, ApiError> {
    let t = target(call, &["at", "eof", "timeout_ms", "mark", "fence", "take"])?;
    let take = t.flag("take")?.unwrap_or(false);
    let at = t.number("at")?;
    let eof = t.flag("eof")?;
    let timeout = t.number("timeout_ms")?;
    let fence = t.number("fence")?;
    let data = read_body(call).await?;
    if data.len() > WRITE_MAX {
        return Err(ApiError::new(413, "too_large", "write too large"));
    }
    if take && (at.is_some() || eof.is_some() || fence.is_some() || !data.is_empty()) {
        return Err(ApiError::invalid_request(
            "`take` goes alone: no `at`, `eof`, `fence` or body",
        ));
    }
    let mut job = json!({
        "op": "write", "scope": t.scope, "id": t.id, "at": at.unwrap_or(0), "eof": eof.unwrap_or(false), "take": take,
        "data": base64::engine::general_purpose::STANDARD.encode(&data),
    });
    if let Some(m) = t.query.get("mark") {
        job["mark"] = json!(m);
    }
    if let Some(f) = fence {
        job["fence"] = json!(f);
    }
    let req = Request {
        timeout_ms: timeout,
        ..bare()
    };
    let doc = rpc_doc(call, req, job).await?;
    Ok(json_ok(200, &doc))
}

// ---------------------------------------------------------------------------------------------
// PATCH /v1/jobs/{id}

/// A member that may be absent, `null` or a value: `None`, `Some(None)`, `Some(Some(v))`.
fn nullable<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Option<Value>>, D::Error> {
    Ok(Some(Option::<Value>::deserialize(d)?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchBody {
    kept: Option<bool>,
    /// The incarnation the change means (the `mark` a start answered); another's is `409 mark_mismatch`.
    mark: Option<String>,
    seen: Option<u64>,
    #[serde(default, deserialize_with = "nullable")]
    notify: Option<Option<Value>>,
    pty: Option<Value>,
    num: Option<u64>,
    kind: Option<String>,
}

async fn patch(call: &mut Call) -> Result<Resp, ApiError> {
    let t = target(call, &[])?;
    let bytes = read_body(call).await?;
    let b: PatchBody = decode(&bytes)?;
    if b.kept == Some(false) {
        return Err(ApiError::invalid_request(
            "`kept` is only ever `true`: keeping a job is one-way",
        ));
    }
    // Everything is checked before the job is looked up: a malformed request is wrong wherever it goes.
    let notify = match b.notify {
        None => NotifyPatch::Keep,
        Some(None) => NotifyPatch::Clear,
        Some(Some(n)) => match crate::notify::parse_notify(&n) {
            Ok(target) => NotifyPatch::Set(target),
            Err(why) => return Err(api(Refused::BadNotify(why.to_string()))),
        },
    };
    let size = match &b.pty {
        None => None,
        Some(p) => {
            let get = |k: &str| p.get(k).and_then(Value::as_u64);
            match get("cols").zip(get("rows")) {
                Some((c, r)) if crate::job_kernel::size_ok(c, r).is_some() => Some((c, r)),
                _ => return Err(api(Refused::BadPty)),
            }
        }
    };
    t.require(call)?;
    let (scope, id) = (&t.scope, &t.id);
    if let Some((cols, rows)) = size {
        let mut job =
            json!({ "op": "resize", "scope": scope, "id": id, "cols": cols, "rows": rows });
        if let Some(m) = &b.mark {
            job["mark"] = json!(m);
        }
        rpc_doc(call, bare(), job).await?;
    }
    // One change under the job's lock: an absent `notify` is left as it is (K1). Naming `notify`, `num`
    // or `kind` keeps the job, as the RPC's `keep` does.
    let keeps = b.kept == Some(true)
        || !matches!(notify, NotifyPatch::Keep)
        || b.num.is_some()
        || b.kind.is_some();
    let patch = Patch {
        keep: keeps.then_some(Keeping {
            num: b.num,
            kind: b.kind,
        }),
        seen: b.seen,
        notify,
    };
    match jobs::rest_patch(&call.ctx, (t.scope.clone(), t.id.clone()), b.mark, patch).await {
        // The row is the patched job's own, made under the lock that patched it.
        jobs::Patched::Done { row: Some(row), .. } => Ok(json_ok(200, &row)),
        jobs::Patched::Done { row: None, .. } | jobs::Patched::NoJob => Err(not_found()),
        jobs::Patched::Mismatch => Err(mark_mismatch()),
    }
}

// ---------------------------------------------------------------------------------------------
// POST /v1/jobs/{id}/signal, POST /v1/jobs/{id}/stop, DELETE /v1/jobs/{id}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SignalBody {
    signal: String,
    /// The incarnation to signal; another's is `409 mark_mismatch` and nothing is signalled.
    mark: Option<String>,
}

async fn signal(call: &mut Call) -> Result<Resp, ApiError> {
    let t = target(call, &[])?;
    let bytes = read_body(call).await?;
    let b: SignalBody = decode(&bytes)?;
    let Some(sig) = jobs::parse_signal(&b.signal) else {
        return Err(api(Refused::BadSignal));
    };
    // The kernel says why a job was not signalled, under the job's lock (K3).
    match jobs::signal_job(&call.ctx, &(t.scope.clone(), t.id.clone()), b.mark, sig).await {
        Signalled::Sent => Ok(no_content()),
        Signalled::Ended => Err(api(Refused::Ended)),
        // The row exists, the process is not spawned yet: try again, it is not a missing job.
        Signalled::Absent => Err(api(Refused::Starting)),
        Signalled::NoJob => Err(not_found()),
        Signalled::Mismatch => Err(mark_mismatch()),
        Signalled::Unseen => Err(ApiError::overloaded(
            "the job's process group was signalled; what left it could not be looked for",
        )),
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct StopBody {
    grace_ms: Option<u64>,
    /// The incarnation to stop; another's is `409 mark_mismatch` and nothing is stopped.
    mark: Option<String>,
}

fn mark_mismatch() -> ApiError {
    api(Refused::MarkMismatch)
}

async fn stop(call: &mut Call) -> Result<Resp, ApiError> {
    let t = target(call, &[])?;
    let bytes = read_body(call).await?;
    let b: StopBody = optional(&bytes)?;
    t.require(call)?;
    // `wait_ended`: the job's own end is recorded a step after its processes are gone, and a caller that
    // reads the job after a stop must find it ended; the wait is on the stopped job, not on the id.
    let mut job = json!({ "op": "kill", "scope": t.scope, "ids": [&t.id], "wait_ended": true });
    if let Some(g) = b.grace_ms {
        job["grace_ms"] = json!(g);
    }
    if let Some(m) = &b.mark {
        job["marks"] = json!({ &t.id: m });
    }
    let doc = rpc_doc(call, bare(), job).await?;
    if doc["mismatch"].as_array().is_some_and(|m| !m.is_empty()) {
        return Err(mark_mismatch());
    }
    // Survivors: it is not going to end. Otherwise the stopped job ended, or the answer says it did not.
    if doc["unended"].as_array().is_some_and(|u| !u.is_empty()) {
        return Err(ApiError::new(
            500,
            "internal_error",
            "the job's processes are gone but the job did not end",
        ));
    }
    Ok(json_ok(200, &doc))
}

async fn delete(call: &Call) -> Result<Resp, ApiError> {
    let t = target(call, &["grace_ms", "mark"])?;
    let grace = Duration::from_millis(t.number("grace_ms")?.unwrap_or(300));
    // Stop what runs and take the entry, as one decision on the incarnation `mark` names (K2).
    let key = (t.scope.clone(), t.id.clone());
    match jobs::delete_job(
        &call.ctx,
        key,
        t.query.get("mark").map(str::to_string),
        grace,
    )
    .await
    {
        Deleted::Gone => Ok(no_content()),
        Deleted::NoJob => Err(not_found()),
        Deleted::Mismatch => Err(mark_mismatch()),
        Deleted::Survivors(pids) => Err(ApiError::new(
            409,
            "survivors",
            "processes of the job outlived the stop; the job is kept",
        )
        .with("survivors", json!([{ "id": t.id, "pids": pids }]))),
    }
}
