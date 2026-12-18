//! The job routes (`/v1/jobs...`, design: `docs/rest/DESIGN.md` "Jobs").
//!
//! Every route is the RPC's own job op: the handler turns the HTTP request into the request the RPC
//! would have read ([`rpc`]), runs it through [`crate::jobs::serve`], and turns the answer into the
//! REST one (statuses, the one error shape, the row with `notify`). Nothing is decided here that the
//! RPC does not decide: a handler checks the shape of its input, asks the same functions, and renames
//! the answer. The one thing a handler learns beside the RPC's answer is read through the seam at
//! the end of `jobs.rs` (`rest_exists`, `rest_row`, `rest_notify`).
//!
//! What today's RPC cannot say, and the kernel events of lane K will (K1 to K3 in DESIGN.md "New
//! decisions"): `PATCH` without `notify` clears the job's notify when it also keeps (the RPC's `keep`
//! does), and a `DELETE ?mark=` is a check followed by a stop and a removal, not one step.

use base64::Engine as _;
use hyper::StatusCode;
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};

use super::{ApiError, Call, Op, Query, decode, read_body};
use crate::http::{self, Body, Request, Resp};
use crate::jobs::{self, WRITE_MAX};

/// `max` of a non-following output read: the client's `READ_MAX` (the RPC's own default is 0).
const OUTPUT_MAX: u64 = 128 * 1024;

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
        Op::JobGet => get(&call),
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
    ApiError::new(404, "job_not_found", "no such job")
}

/// Run `job` as the RPC would, from a request that carries `base`'s command (a job op without one
/// is refused by the RPC, so the ops that run nothing carry a placeholder, as the clients do).
async fn rpc(call: &Call, mut req: Request, job: Value) -> Resp {
    req.job = Some(job);
    req.beat = http::beat_of(&call.parts.headers, call.ctx.opts.heartbeat);
    jobs::serve(&call.ctx, req).await
}

fn bare() -> Request {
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
        // The job ops answer in the RPC's shape; this file renames those answers.
        rest: false,
    }
}

/// One job op's answer: its status and JSON body, or its stream untouched.
enum Answer {
    Doc(u16, Value),
    Stream(Resp),
}

fn answer(resp: Resp) -> Answer {
    let status = resp.status().as_u16();
    match resp.body() {
        Body::Full(Some(b)) => Answer::Doc(status, serde_json::from_slice(b).unwrap_or(Value::Null)),
        Body::Full(None) => Answer::Doc(status, Value::Null),
        Body::Stream(_) => Answer::Stream(resp),
    }
}

/// An op that answers a document: its body on `200`, else the REST error for what it said.
async fn rpc_doc(call: &Call, req: Request, job: Value, over: &'static str) -> Result<Value, ApiError> {
    match answer(rpc(call, req, job).await) {
        Answer::Doc(200, v) => Ok(v),
        Answer::Doc(status, v) => Err(refusal(status, &v, over)),
        Answer::Stream(_) => Err(ApiError::new(500, "internal_error", "unexpected stream")),
    }
}

/// The REST error for what the RPC refused with. `server` is the code of a `500`.
fn refusal(status: u16, v: &Value, server: &'static str) -> ApiError {
    let text = v.get("error").and_then(Value::as_str).unwrap_or("").to_string();
    let written = v.get("written").cloned();
    let has = |p: &str| text.starts_with(p);
    let mut e = match (status, text.as_str()) {
        (404, _) => return not_found(),
        (400, _) if has("bad job id") => ApiError::new(400, "invalid_job_id", text),
        (400, _) if has("pty:") => ApiError::new(400, "invalid_pty", text),
        (400, _) if has("bad idempotency key") => ApiError::new(400, "invalid_idempotency_key", text),
        (400, _) if has("unsupported signal") => ApiError::new(400, "unsupported_signal", text),
        (400, _) if has("refused notify") => ApiError::new(400, "invalid_notify", text),
        (400, _) if has("a terminal has no end of input") => {
            ApiError::new(400, "terminal_has_no_eof", text)
        }
        (409, _) if v.get("code").and_then(Value::as_str) == Some("key_conflict") => {
            ApiError::new(409, "key_conflict", text)
        }
        (409, "the job exists") => ApiError::new(409, "job_exists", text),
        (409, "gap") => ApiError::new(
            409,
            "gap",
            "the write starts past the bytes written so far, and the bytes before it did not arrive in time",
        ),
        (409, "stdin is closed") => ApiError::new(409, "stdin_closed", text),
        (409, "the job has no stdin") => ApiError::new(409, "no_stdin", text),
        (409, "the terminal hung up") => ApiError::new(409, "terminal_hung_up", text),
        (409, "the job has no terminal") => ApiError::new(409, "no_terminal", text),
        (409, "the job has ended") => ApiError::new(409, "job_ended", text),
        (413, _) => ApiError::new(413, "too_large", text),
        (429, _) => ApiError::new(429, "too_many_writes", text).retry_after(1),
        (503, _) if has("the server is retiring") => {
            ApiError::new(503, "retiring", text).retry_after(1)
        }
        (503, _) if has("no pseudo-terminal") => {
            ApiError::new(503, "no_terminal_free", text).retry_after(1)
        }
        (503, _) => ApiError::new(503, "overloaded", text).retry_after(1),
        (507, _) => ApiError::new(507, "disk_full", text),
        (500, _) => ApiError::new(500, server, text),
        _ => ApiError::new(status, "internal_error", text),
    };
    if let Some(w) = written
        && matches!(e.code, "gap" | "stdin_closed" | "terminal_hung_up")
    {
        e = e.with("written", w);
    }
    e
}

fn json_ok(status: u16, v: &Value) -> Resp {
    let mut r = http::json_response(status, v);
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
        Answer::Doc(status, v) => Err(refusal(status, &v, "spawn_failed")),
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
    let mut doc = rpc_doc(
        call,
        bare(),
        json!({ "op": "list", "scope": t.scope }),
        "internal_error",
    )
    .await?;
    if let Some(rows) = doc.get_mut("jobs").and_then(Value::as_array_mut) {
        for row in rows {
            let id = row.get("id").and_then(Value::as_str).unwrap_or("").to_string();
            row["notify"] = jobs::rest_notify(&call.ctx, &t.scope, &id);
        }
    }
    Ok(json_ok(200, &doc))
}

fn get(call: &Call) -> Result<Resp, ApiError> {
    let t = target(call, &[])?;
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
    let doc = rpc_doc(call, bare(), job, "internal_error").await?;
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
            return Err(ApiError::invalid_request("`max` does not apply to `follow`"));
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
            Answer::Doc(status, v) => Err(refusal(status, &v, "internal_error")),
        };
    }
    if t.query.get("output").is_some() {
        return Err(ApiError::invalid_request("`output` applies to `follow`"));
    }
    let max = t.number("max")?.unwrap_or(OUTPUT_MAX);
    if let Some(m) = mark {
        match jobs::rest_row(&call.ctx, &t.scope, &t.id) {
            Some(row) if row["mark"] == json!(m) => {}
            _ => return Err(not_found()),
        }
    }
    let job = json!({ "op": "read", "scope": t.scope, "id": t.id, "offset": offset, "max": max });
    let doc = rpc_doc(call, bare(), job, "internal_error").await?;
    // The RPC says `gone` for a job that is not there; REST says what it is.
    if doc.get("state").and_then(Value::as_str) == Some("gone") {
        return Err(not_found());
    }
    Ok(json_ok(200, &doc))
}

// ---------------------------------------------------------------------------------------------
// POST /v1/jobs/{id}/stdin

async fn stdin(call: &mut Call) -> Result<Resp, ApiError> {
    let t = target(call, &["at", "eof", "timeout_ms"])?;
    let at = t.number("at")?.unwrap_or(0);
    let eof = t.flag("eof")?.unwrap_or(false);
    let timeout = t.number("timeout_ms")?;
    let data = read_body(call).await?;
    if data.len() > WRITE_MAX {
        return Err(ApiError::new(413, "too_large", "write too large"));
    }
    let job = json!({
        "op": "write", "scope": t.scope, "id": t.id, "at": at, "eof": eof,
        "data": base64::engine::general_purpose::STANDARD.encode(&data),
    });
    let req = Request {
        timeout_ms: timeout,
        ..bare()
    };
    let doc = rpc_doc(call, req, job, "internal_error").await?;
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
    if let Some(Some(n)) = &b.notify
        && let Err(why) = crate::notify::parse_notify(n)
    {
        return Err(ApiError::new(
            400,
            "invalid_notify",
            format!("refused notify: {why}"),
        ));
    }
    let size = match &b.pty {
        None => None,
        Some(p) => {
            let get = |k: &str| p.get(k).and_then(Value::as_u64);
            match get("cols").zip(get("rows")) {
                Some((c, r)) if crate::job_kernel::size_ok(c, r).is_some() => Some((c, r)),
                _ => {
                    return Err(ApiError::new(
                        400,
                        "invalid_pty",
                        "pty: cols and rows are integers from 1 to 1024",
                    ));
                }
            }
        }
    };
    t.require(call)?;
    let (scope, id) = (&t.scope, &t.id);
    if let Some((cols, rows)) = size {
        let job = json!({ "op": "resize", "scope": scope, "id": id, "cols": cols, "rows": rows });
        rpc_doc(call, bare(), job, "internal_error").await?;
    }
    // `keep` also records `num`, `kind` and `seen`, and a callback target; `seen` alone changes nothing else.
    let keeps = b.kept == Some(true) || b.notify.is_some() || b.num.is_some() || b.kind.is_some();
    if keeps {
        let mut job = json!({ "op": "keep", "scope": scope, "id": id });
        if let Some(n) = b.num {
            job["num"] = json!(n);
        }
        if let Some(k) = b.kind {
            job["kind"] = json!(k);
        }
        if let Some(s) = b.seen {
            job["seen"] = json!(s);
        }
        if let Some(Some(n)) = b.notify {
            job["notify"] = n;
        }
        rpc_doc(call, bare(), job, "internal_error").await?;
    } else if let Some(s) = b.seen {
        let job = json!({ "op": "seen", "scope": scope, "id": id, "offset": s });
        rpc_doc(call, bare(), job, "internal_error").await?;
    }
    match jobs::rest_row(&call.ctx, scope, id) {
        Some(row) => Ok(json_ok(200, &row)),
        None => Err(not_found()),
    }
}

// ---------------------------------------------------------------------------------------------
// POST /v1/jobs/{id}/signal, POST /v1/jobs/{id}/stop, DELETE /v1/jobs/{id}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SignalBody {
    signal: String,
}

async fn signal(call: &mut Call) -> Result<Resp, ApiError> {
    let t = target(call, &[])?;
    let bytes = read_body(call).await?;
    let b: SignalBody = decode(&bytes)?;
    t.require(call)?;
    let job = json!({ "op": "signal", "scope": t.scope, "ids": [&t.id], "signal": b.signal });
    let doc = rpc_doc(call, bare(), job, "internal_error").await?;
    let sent = doc["sent"].as_array().is_some_and(|s| s.iter().any(|i| *i == json!(t.id)));
    if sent {
        Ok(no_content())
    } else if t.exists(call) {
        // The job is there and was not signalled: it has ended, and a number may be reused.
        Err(ApiError::new(409, "job_ended", "the job has ended"))
    } else {
        Err(not_found())
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct StopBody {
    grace_ms: Option<u64>,
}

async fn stop(call: &mut Call) -> Result<Resp, ApiError> {
    let t = target(call, &[])?;
    let bytes = read_body(call).await?;
    let b: StopBody = optional(&bytes)?;
    t.require(call)?;
    let mut job = json!({ "op": "kill", "scope": t.scope, "ids": [&t.id] });
    if let Some(g) = b.grace_ms {
        job["grace_ms"] = json!(g);
    }
    let doc = rpc_doc(call, bare(), job, "internal_error").await?;
    // The stop answers once the processes are gone; the job's own end is recorded a step later, and a
    // caller that reads the job after a stop must find it ended. Survivors: it is not going to end.
    if doc["survivors"].as_array().is_some_and(Vec::is_empty)
        && !jobs::rest_wait_ended(&call.ctx, &t.scope, &t.id).await
    {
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
    let grace = t.number("grace_ms")?;
    t.require(call)?;
    if let Some(mark) = t.query.get("mark") {
        // The RPC's `remove` names the incarnation: a mismatch touches nothing, an ended job goes.
        let job = json!({
            "op": "remove", "scope": t.scope, "ids": [&t.id], "marks": { t.id.clone(): mark },
        });
        let doc = rpc_doc(call, bare(), job, "internal_error").await?;
        if doc["mismatch"].as_array().is_some_and(|m| !m.is_empty()) {
            return Err(ApiError::new(
                409,
                "mark_mismatch",
                "the job is not the incarnation named by `mark`",
            ));
        }
        if doc["running"].as_array().is_some_and(Vec::is_empty) {
            return Ok(no_content());
        }
    }
    let mut job = json!({ "op": "kill", "scope": t.scope, "ids": [&t.id], "remove": true });
    if let Some(g) = grace {
        job["grace_ms"] = json!(g);
    }
    let doc = rpc_doc(call, bare(), job, "internal_error").await?;
    match doc["survivors"].as_array() {
        Some(s) if !s.is_empty() => Err(ApiError::new(
            409,
            "survivors",
            "processes of the job outlived the stop; the job is kept",
        )
        .with("survivors", doc["survivors"].clone())),
        _ => Ok(no_content()),
    }
}
