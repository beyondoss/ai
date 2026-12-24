//! The REST surface: `/v1/...` and `GET /openapi.json` (design: `docs/rest/DESIGN.md`).
//!
//! This file is what every route shares: the router, the one error shape, strict body decoding and
//! the query parser. A route's behaviour lives in its area's file ([`exec`], [`jobs`], [`files`],
//! [`archive`], [`openapi`]), each one entry point that matches the [`Op`] the router resolved.
//! Handlers translate HTTP to the calls the RPC already makes; no decision is restated here.
//!
//! Admission, the retiring gate and the bearer are the RPC's, in the RPC's order (`http.rs`): a full
//! server answers `503 overloaded` first, then `401`, then `503 retiring` (every `/v1` route is
//! refused while intake is shut: `commit` and `reopen` are RPC-only). Only after those is the
//! path looked up, so an unauthenticated caller learns nothing about which routes exist.

pub(crate) mod archive;
pub(crate) mod exec;
pub(crate) mod files;
mod framed;
pub(crate) mod fsops;
mod held;
pub(crate) mod insight;
pub(crate) mod jobs;
pub(crate) mod logs;
pub(crate) mod openapi;
pub(crate) mod pathlock;

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt as _, Limited};
use hyper::body::Incoming;
use hyper::header::{ALLOW, CACHE_CONTROL, HeaderValue, RETRY_AFTER};
use hyper::http::request::Parts;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};

use crate::Ctx;
use crate::http::{Resp, authorized, json_bytes};

/// Whether a request belongs to the REST surface: one prefix check on the RPC's path.
#[inline]
pub(crate) fn is_rest(path: &str, method: &hyper::Method) -> bool {
    path.starts_with("/v1/") || (path == "/openapi.json" && method == hyper::Method::GET)
}

/// One route's operation, resolved from method and path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Exec,
    JobStart,
    JobList,
    JobWipe,
    JobGet,
    JobPatch,
    JobDelete,
    JobOutput,
    JobStdin,
    JobSignal,
    JobStop,
    Logs,
    LogsFields,
    LogsAggregations,
    FileRead,
    FileWrite,
    FileDelete,
    FileStat,
    FileList,
    FileSearch,
    ArchiveRead,
    ArchiveWrite,
    OpenApi,
}

/// What a handler gets: the server, the request head, the unread body and the `{id}` of a job route
/// (the raw path segment: the job lane decodes and validates it).
pub(crate) struct Call {
    pub ctx: Arc<Ctx>,
    /// The request's count in flight, which a follower of the logs gives back once it has caught up.
    pub hold: Option<std::sync::Weak<crate::http::Hold>>,
    pub parts: Parts,
    pub body: Incoming,
    #[allow(dead_code, reason = "the job lane reads it")]
    pub id: Option<String>,
}

type Table = &'static [(&'static str, Op)];

const JOBS: Table = &[
    ("GET", Op::JobList),
    ("POST", Op::JobStart),
    ("DELETE", Op::JobWipe),
];
const JOB: Table = &[
    ("GET", Op::JobGet),
    ("PATCH", Op::JobPatch),
    ("DELETE", Op::JobDelete),
];
const FILES: Table = &[
    ("GET", Op::FileRead),
    ("PUT", Op::FileWrite),
    ("DELETE", Op::FileDelete),
];
const ARCHIVE: Table = &[("GET", Op::ArchiveRead), ("PUT", Op::ArchiveWrite)];

/// The reads that also take `QUERY` (RFC 10008), with GET's parameters in a JSON body: those that name a cursor,
/// which grows with the running programs and outgrows a request head (`logs.rs` `params`).
const LOGS: Table = &[("GET", Op::Logs), ("QUERY", Op::Logs)];
const LOGS_FIELDS: Table = &[("GET", Op::LogsFields), ("QUERY", Op::LogsFields)];

/// The operation for a request, or `404 not_found` / `405 method_not_allowed` + `Allow`.
fn resolve<'p>(method: &str, path: &'p str) -> Result<(Op, Option<&'p str>), ApiError> {
    if path == "/openapi.json" {
        return Ok((Op::OpenApi, None));
    }
    let mut seg = path.strip_prefix("/v1/").unwrap_or("").split('/');
    let (a, b, c, d) = (seg.next(), seg.next(), seg.next(), seg.next());
    if seg.next().is_some() {
        return Err(ApiError::not_found());
    }
    let (table, id): (Table, Option<&str>) = match (a, b, c, d) {
        (Some("exec"), None, None, None) => (&[("POST", Op::Exec)], None),
        (Some("jobs"), None, None, None) => (JOBS, None),
        (Some("jobs"), Some(id), None, None) if !id.is_empty() => (JOB, Some(id)),
        (Some("jobs"), Some(id), Some(leaf), None) if !id.is_empty() => {
            let t: Table = match leaf {
                "output" => &[("GET", Op::JobOutput)],
                "stdin" => &[("POST", Op::JobStdin)],
                "signal" => &[("POST", Op::JobSignal)],
                "stop" => &[("POST", Op::JobStop)],
                _ => return Err(ApiError::not_found()),
            };
            (t, Some(id))
        }
        (Some("logs"), None, None, None) => (LOGS, None),
        (Some("logs"), Some("fields"), None, None) => (LOGS_FIELDS, None),
        (Some("logs"), Some("aggregations"), None, None) => {
            (&[("POST", Op::LogsAggregations)], None)
        }
        (Some("files"), None, None, None) => (FILES, None),
        (Some("files"), Some(leaf), None, None) => {
            let t: Table = match leaf {
                "stat" => &[("GET", Op::FileStat)],
                "list" => &[("GET", Op::FileList)],
                "search" => &[("GET", Op::FileSearch)],
                "archive" => ARCHIVE,
                _ => return Err(ApiError::not_found()),
            };
            (t, None)
        }
        _ => return Err(ApiError::not_found()),
    };
    match table.iter().find(|(m, _)| *m == method) {
        Some((_, op)) => Ok((*op, id)),
        None => {
            let allow: Vec<&str> = table.iter().map(|(m, _)| *m).collect();
            Err(ApiError::method_not_allowed(&allow.join(", ")))
        }
    }
}

/// Serve one REST request, after admission. `checked`: the embedder's authorizer already said yes.
/// `retiring`: admission refused it because intake is shut.
pub(crate) async fn route(
    ctx: Arc<Ctx>,
    parts: Parts,
    body: Incoming,
    checked: bool,
    retiring: bool,
    hold: Option<std::sync::Weak<crate::http::Hold>>,
) -> Resp {
    if !checked && !authorized(&ctx, &parts.headers) {
        crate::log_info!("request kind=auth status=401");
        return ApiError::unauthorized().into_resp();
    }
    if retiring {
        crate::log_warn!("request kind=retiring status=503");
        return ApiError::new(503, "retiring", "the server is retiring")
            .retry_after(1)
            .into_resp();
    }
    let (op, id) = match resolve(parts.method.as_str(), parts.uri.path()) {
        Ok(r) => r,
        Err(e) => return e.into_resp(),
    };
    let call = Call {
        ctx,
        hold,
        id: id.map(str::to_owned),
        parts,
        body,
    };
    match op {
        Op::Exec => exec::serve(call, op).await,
        Op::JobStart
        | Op::JobList
        | Op::JobWipe
        | Op::JobGet
        | Op::JobPatch
        | Op::JobDelete
        | Op::JobOutput
        | Op::JobStdin
        | Op::JobSignal
        | Op::JobStop => jobs::serve(call, op).await,
        Op::Logs => logs::serve(call, op).await,
        // Boxed, and as a `dyn` so that it is not inlined here: its future is by far the largest, and held inline
        // every request's would be as large.
        Op::LogsFields | Op::LogsAggregations => {
            let counted: Pin<Box<dyn Future<Output = Resp> + Send>> =
                Box::pin(insight::serve(call, op));
            counted.await
        }
        Op::FileRead
        | Op::FileWrite
        | Op::FileDelete
        | Op::FileStat
        | Op::FileList
        | Op::FileSearch => files::serve(call, op).await,
        Op::ArchiveRead | Op::ArchiveWrite => archive::serve(call, op).await,
        Op::OpenApi => openapi::serve(call, op).await,
    }
}

/// The one error every `/v1` route answers with:
/// `{"error":{"code","message",...extras}}`, `Content-Type: application/json`, `Cache-Control: no-store`.
#[derive(Debug)]
pub(crate) struct ApiError {
    status: u16,
    code: &'static str,
    message: String,
    extra: Map<String, Value>,
    retry_after: Option<u32>,
    allow: Option<String>,
    accept_query: bool,
}

impl ApiError {
    pub(crate) fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            extra: Map::new(),
            retry_after: None,
            allow: None,
            accept_query: false,
        }
    }

    /// A member of the error object beside `code` and `message` (`written`, `survivors`).
    #[allow(dead_code, reason = "the lanes' error extras")]
    pub(crate) fn with(mut self, key: &'static str, value: Value) -> Self {
        self.extra.insert(key.to_owned(), value);
        self
    }

    pub(crate) fn retry_after(mut self, secs: u32) -> Self {
        self.retry_after = Some(secs);
        self
    }

    pub(crate) fn unauthorized() -> Self {
        Self::new(401, "unauthorized", "unauthorized")
    }

    pub(crate) fn not_found() -> Self {
        Self::new(404, "not_found", "no such route")
    }

    pub(crate) fn method_not_allowed(allow: &str) -> Self {
        let mut e = Self::new(
            405,
            "method_not_allowed",
            format!("this route allows {allow}"),
        );
        e.allow = Some(allow.to_owned());
        e
    }

    pub(crate) fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(400, "invalid_request", message)
    }

    /// A `QUERY` body that is not said to be JSON: `415` with `Accept-Query` (RFC 10008 section 2.1).
    pub(crate) fn unsupported_media_type() -> Self {
        let mut e = Self::new(
            415,
            "unsupported_media_type",
            "a QUERY body is `application/json`",
        );
        e.accept_query = true;
        e
    }

    pub(crate) fn not_implemented() -> Self {
        Self::new(501, "not_implemented", "this route is not implemented yet")
    }

    /// The server is full: the RPC's `503` in this shape.
    pub(crate) fn overloaded(message: impl Into<String>) -> Self {
        Self::new(503, "overloaded", message).retry_after(1)
    }

    pub(crate) fn into_resp(self) -> Resp {
        let mut error = Map::new();
        error.insert("code".into(), json!(self.code));
        error.insert("message".into(), Value::String(self.message));
        error.extend(self.extra);
        let body = json!({ "error": Value::Object(error) });
        let mut resp = json_bytes(self.status, Bytes::from(body.to_string()));
        let h = resp.headers_mut();
        h.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
        if let Some(secs) = self.retry_after
            && let Ok(v) = HeaderValue::from_str(&secs.to_string())
        {
            h.insert(RETRY_AFTER, v);
        }
        if let Some(allow) = self.allow
            && let Ok(v) = HeaderValue::from_str(&allow)
        {
            h.insert(ALLOW, v);
        }
        if self.accept_query {
            h.insert("accept-query", HeaderValue::from_static("application/json"));
        }
        resp
    }
}

/// Read the whole request body, at most `max_request_bytes` (`413 too_large`).
#[allow(dead_code, reason = "the lanes' body readers")]
pub(crate) async fn read_body(call: &mut Call) -> Result<Vec<u8>, ApiError> {
    let max = call.ctx.opts.max_request_bytes;
    read_body_of(call, max).await
}

/// [`read_body`] for a route whose own bound is smaller.
pub(crate) async fn read_body_of(call: &mut Call, max: usize) -> Result<Vec<u8>, ApiError> {
    let declared = call
        .parts
        .headers
        .get(hyper::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<usize>().ok());
    if declared.is_some_and(|n| n > max) {
        return Err(too_large());
    }
    let mut limited = Limited::new(&mut call.body, max);
    let mut bytes = Vec::with_capacity(declared.unwrap_or(0).min(max));
    while let Some(frame) = limited.frame().await {
        match frame {
            Ok(f) => {
                if let Ok(data) = f.into_data() {
                    bytes.extend_from_slice(&data);
                }
            }
            Err(e)
                if e.downcast_ref::<http_body_util::LengthLimitError>()
                    .is_some() =>
            {
                return Err(too_large());
            }
            Err(_) => return Err(ApiError::invalid_request("request body not readable")),
        }
    }
    Ok(bytes)
}

fn too_large() -> ApiError {
    crate::log_info!("request kind=body status=413");
    ApiError::new(413, "too_large", "request too large")
}

/// Decode a JSON body into `T`, strictly. `T` is a struct with `#[serde(deny_unknown_fields)]`:
/// an unknown member is `400 unknown_field` naming the member; malformed JSON or a wrong type is
/// `400 invalid_request`. A message never carries a value from the body (`env` holds secrets, and
/// serde's own text for a wrong type quotes the value): it names a member or a position, nothing else.
#[allow(dead_code, reason = "the lanes' body decoders")]
pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, ApiError> {
    serde_json::from_slice(bytes).map_err(|e| decode_error(&e))
}

fn decode_error(e: &serde_json::Error) -> ApiError {
    use serde_json::error::Category;
    let text = e.to_string();
    // serde names a member (not a value) in these three; cut before its "expected ..." list.
    for (lead, code) in [
        ("unknown field `", "unknown_field"),
        ("missing field `", "invalid_request"),
        ("duplicate field `", "invalid_request"),
    ] {
        if let Some(rest) = text.strip_prefix(lead)
            && let Some(end) = rest.find('`')
        {
            let name: String = rest[..end].chars().take(64).collect();
            let what = lead.trim_end_matches(" `");
            return ApiError::new(400, code, format!("{what} `{name}`"));
        }
    }
    let (line, col) = (e.line(), e.column());
    let what = match e.classify() {
        Category::Data => "a member has the wrong type or an invalid value",
        Category::Syntax | Category::Eof | Category::Io => "the body is not valid JSON",
    };
    ApiError::invalid_request(format!("{what} (line {line}, column {col})"))
}

/// A parsed query string: each key at most once, from an allowed set.
#[derive(Debug, Default)]
#[allow(dead_code, reason = "the lanes' query readers")]
pub(crate) struct Query(BTreeMap<String, String>);

#[allow(dead_code, reason = "the lanes' query readers")]
impl Query {
    /// Parse `uri`'s query. A key outside `allowed`, or given twice, is `400 invalid_request`
    /// naming the key; a bad percent escape is too. `+` is a plus sign (RFC 3986), not a space.
    pub(crate) fn parse(query: Option<&str>, allowed: &[&str]) -> Result<Self, ApiError> {
        Self::parse_repeating(query, allowed, "").map(|q| q.0)
    }

    /// [`Self::parse`], but `many` may be given more than once: its values are answered apart.
    pub(crate) fn parse_repeating(
        query: Option<&str>,
        allowed: &[&str],
        many: &str,
    ) -> Result<(Self, Vec<String>), ApiError> {
        let mut map = BTreeMap::new();
        let mut all = Vec::new();
        for pair in query.unwrap_or("").split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let k = percent_decode(k)?;
            let v = percent_decode(v)?;
            if !allowed.contains(&k.as_str()) {
                let shown: String = k.chars().take(64).collect();
                return Err(ApiError::invalid_request(format!(
                    "unknown query parameter `{shown}`"
                )));
            }
            if k == many {
                all.push(v);
                continue;
            }
            if map.insert(k.clone(), v).is_some() {
                return Err(ApiError::invalid_request(format!(
                    "query parameter `{k}` given twice"
                )));
            }
        }
        Ok((Self(map), all))
    }

    pub(crate) fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }
}

fn percent_decode(s: &str) -> Result<String, ApiError> {
    if !s.contains('%') {
        return Ok(s.to_owned());
    }
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            let hex = b
                .get(i + 1..i + 3)
                .and_then(|h| std::str::from_utf8(h).ok());
            match hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
                Some(byte) => out.push(byte),
                None => {
                    return Err(ApiError::invalid_request(
                        "a query parameter has a bad percent escape",
                    ));
                }
            }
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out)
        .map_err(|_| ApiError::invalid_request("a query parameter is not valid UTF-8"))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize, Debug)]
    #[serde(deny_unknown_fields)]
    struct Body {
        #[allow(dead_code)]
        command: String,
        #[allow(dead_code)]
        env: Option<std::collections::HashMap<String, String>>,
    }

    fn msg(e: &ApiError) -> (&'static str, &str) {
        (e.code, &e.message)
    }

    #[test]
    fn decode_names_members_and_never_echoes_a_value() {
        let e = decode::<Body>(br#"{"command":"x","bogus":1}"#).unwrap_err();
        assert_eq!(msg(&e), ("unknown_field", "unknown field `bogus`"));
        let e =
            decode::<Body>(br#"{"command":"x","env":{"K":"hunter2-secret","L":5}}"#).unwrap_err();
        assert_eq!(e.code, "invalid_request");
        assert!(
            !e.message.contains("hunter2") && !e.message.contains('5'),
            "{}",
            e.message
        );
        let e =
            decode::<Body>(br#"{"command":"sekrit-value-as-number-expected-string"#).unwrap_err();
        assert_eq!(e.code, "invalid_request");
        assert!(!e.message.contains("sekrit"));
        let e = decode::<Body>(br#"{"command":7}"#).unwrap_err();
        assert_eq!(e.code, "invalid_request");
        let e = decode::<Body>(br#"{"env":{}}"#).unwrap_err();
        assert_eq!(msg(&e), ("invalid_request", "missing field `command`"));
    }

    #[test]
    fn query_rejects_duplicate_unknown_and_bad_escapes() {
        let ok = Query::parse(
            Some("path=%2Fa%20b&follow=true&x"),
            &["path", "follow", "x"],
        )
        .unwrap();
        assert_eq!(ok.get("path"), Some("/a b"));
        assert_eq!(ok.get("x"), Some(""));
        assert_eq!(Query::parse(None, &[]).unwrap().get("path"), None);
        for q in ["a=1&a=2", "zzz=1", "a=%zz", "a=%", "a=%ff"] {
            let e = Query::parse(Some(q), &["a"]).unwrap_err();
            assert_eq!(e.code, "invalid_request", "{q}");
        }
    }

    #[test]
    fn resolve_finds_every_route_and_names_the_rest() {
        let ok = |m, p| resolve(m, p).unwrap();
        assert_eq!(ok("POST", "/v1/exec"), (Op::Exec, None));
        assert_eq!(ok("GET", "/v1/jobs"), (Op::JobList, None));
        assert_eq!(ok("DELETE", "/v1/jobs/j1"), (Op::JobDelete, Some("j1")));
        assert_eq!(ok("POST", "/v1/jobs/j1/stop"), (Op::JobStop, Some("j1")));
        assert_eq!(ok("PUT", "/v1/files/archive"), (Op::ArchiveWrite, None));
        assert_eq!(ok("GET", "/v1/logs"), (Op::Logs, None));
        assert_eq!(ok("GET", "/openapi.json"), (Op::OpenApi, None));
        for p in [
            "/v1/",
            "/v1/nope",
            "/v1/jobs/",
            "/v1/jobs//output",
            "/v1/jobs/j/x",
            "/v1/exec/",
            "/v1/files/x",
            "/v1/jobs/a/b/c",
        ] {
            assert_eq!(resolve("GET", p).unwrap_err().status, 404, "{p}");
        }
        let e = resolve("GET", "/v1/exec").unwrap_err();
        assert_eq!((e.status, e.allow.as_deref()), (405, Some("POST")));
        assert_eq!(ok("QUERY", "/v1/logs"), (Op::Logs, None));
        let e = resolve("POST", "/v1/logs").unwrap_err();
        assert_eq!((e.status, e.allow.as_deref()), (405, Some("GET, QUERY")));
        assert_eq!(resolve("QUERY", "/v1/jobs").unwrap_err().status, 405);
        let e = resolve("POST", "/v1/files").unwrap_err();
        assert_eq!(e.allow.as_deref(), Some("GET, PUT, DELETE"));
    }
}
