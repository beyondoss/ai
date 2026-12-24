//! One operation of a plan as one request on execd's wire, and what execd said as an [`Answer`].

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read as _;
use std::net::SocketAddrV4;
use std::sync::{Arc, Mutex, MutexGuard};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use execd_sim::history::{Answer, Chunk, Line, Op, Row};
use serde_json::{Value, json};

use crate::http::{Manner, Request, Response, encode, send};
use crate::job::{LABEL, RUN};

/// The retire lease: shorter than a plan's pause and than the settle bound.
pub const LEASE_MS: u64 = 1_000;
/// The lease where the plan steps the clock: longer than any run, shorter than the step.
pub const LONG_LEASE_MS: u64 = 600_000;
/// How long a write of input waits for the job to take it.
const INPUT_WAIT_MS: u64 = 1_000;
/// The most output one read asks for.
const READ_MAX: u64 = 512 * 1024;

/// What the clients of one run know: names, positions and tags execd's wire needs.
#[derive(Debug, Default)]
pub struct Book {
    /// The job id a run was last started under, by scope.
    pub ids: BTreeMap<(String, String), String>,
    /// The run a job id names, by scope.
    pub runs: BTreeMap<(String, String), String>,
    /// The run of an incarnation.
    pub marks: BTreeMap<String, String>,
    /// Runs that are sent input, and so are started with it open.
    pub inputs: BTreeSet<String>,
    input_at: BTreeMap<String, u64>,
    /// The tag a value was written with.
    etags: BTreeMap<String, String>,
    token: Option<u64>,
    /// The cursor each logs call was answered with, by its id.
    cursors: BTreeMap<u32, String>,
    /// The token each was given for the page before it.
    befores: BTreeMap<u32, String>,
}

pub struct Wire {
    pub lease_ms: u64,
    pub book: Mutex<Book>,
    /// The simulation's run, for [`RUN`].
    pub sim: String,
    /// The program a command runs, and its socket.
    pub job_bin: String,
    pub job_sock: String,
    /// Where a callback is to go: `http://127.0.0.1:<port>`.
    pub callback: String,
}

/// What a streamed answer has given so far, for a client that leaves it.
pub type Partial = Arc<Mutex<Option<Answer>>>;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn error(code: u16) -> Answer {
    Answer::Error {
        code,
        changed: Vec::new(),
        later: Vec::new(),
    }
}

/// An error answer, with what its body says it changed all the same.
fn refused(status: u16, body: &[u8]) -> Answer {
    let doc: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let changed = doc["error"]["applied"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect();
    Answer::Error {
        code: status,
        changed,
        later: Vec::new(),
    }
}

/// A command that could not start is answered as one that exited 126 or 127 and said why, in execd's name:
/// an error, not the command's output.
fn unstarted(code: Option<i64>, stderr: &str) -> bool {
    matches!(code, Some(126 | 127)) && stderr.starts_with("execd: ")
}

fn on_job_wire(run: &str) -> bool {
    run.trim_start_matches('r')
        .parse::<u32>()
        .is_ok_and(|n| n % 2 == 0)
}

fn text(v: &Value) -> String {
    v.as_str()
        .and_then(|s| B64.decode(s).ok())
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .unwrap_or_default()
}

fn join(dir: &str, entry: &str) -> String {
    if dir.is_empty() {
        entry.to_string()
    } else {
        format!("{}/{entry}", dir.trim_end_matches('/'))
    }
}

/// A tar of `files`, with a GNU long name where a name does not fit its header, and names sent as
/// spelled (`..` included), which the `tar` crate's builder refuses to write.
fn tar_of(files: &[(String, String)]) -> Vec<u8> {
    fn entry(out: &mut Vec<u8>, name: &[u8], kind: tar::EntryType, data: &[u8]) {
        let mut h = tar::Header::new_gnu();
        let field = &mut h.as_old_mut().name;
        let n = name.len().min(field.len());
        field[..n].copy_from_slice(&name[..n]);
        h.set_entry_type(kind);
        h.set_mode(0o644);
        h.set_size(data.len() as u64);
        h.set_cksum();
        out.extend_from_slice(h.as_bytes());
        out.extend_from_slice(data);
        out.resize(out.len().next_multiple_of(512), 0);
    }
    let mut out = Vec::new();
    for (path, value) in files {
        if path.len() > 100 {
            let mut name = path.clone().into_bytes();
            name.push(0);
            entry(
                &mut out,
                b"././@LongLink",
                tar::EntryType::GNULongName,
                &name,
            );
        }
        entry(
            &mut out,
            path.as_bytes(),
            tar::EntryType::Regular,
            value.as_bytes(),
        );
    }
    out.resize(out.len() + 1024, 0);
    out
}

fn files_of(archive: &[u8], dir: &str) -> Option<Vec<(String, String)>> {
    let mut out = Vec::new();
    for entry in tar::Archive::new(archive).entries().ok()? {
        let mut entry = entry.ok()?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let path = String::from_utf8_lossy(&entry.path_bytes()).into_owned();
        let mut data = Vec::new();
        entry.read_to_end(&mut data).ok()?;
        out.push((
            join(dir, path.trim_start_matches("./")),
            String::from_utf8_lossy(&data).into_owned(),
        ));
    }
    Some(out)
}

impl Wire {
    fn id(&self, scope: &str, run: &str) -> String {
        lock(&self.book)
            .ids
            .get(&(scope.to_string(), run.to_string()))
            .cloned()
            .unwrap_or_else(|| format!("j-{run}"))
    }

    fn run_of(&self, scope: &str, id: &str) -> String {
        lock(&self.book)
            .runs
            .get(&(scope.to_string(), id.to_string()))
            .cloned()
            .unwrap_or_else(|| id.to_string())
    }

    fn env(&self, run: &str) -> Value {
        json!({ LABEL: run, RUN: self.sim })
    }

    fn job_args(&self) -> Value {
        json!(["job", self.job_sock])
    }

    fn row(&self, scope: &str, job: &Value) -> Row {
        let id = job["id"].as_str().unwrap_or_default();
        let run = job["mark"]
            .as_str()
            .and_then(|m| lock(&self.book).marks.get(m).cloned())
            .unwrap_or_else(|| self.run_of(scope, id));
        let ended = (job["state"] == "ended").then(|| {
            job["code"]
                .as_i64()
                .and_then(|c| i32::try_from(c).ok())
                .unwrap_or(-1)
        });
        Row {
            run,
            ended,
            notify_lost: job["notify_lost"] == json!(true),
        }
    }

    /// The request for `op`. Takes a position for input, so it is made once per call.
    fn request(&self, scope: &str, op: &Op) -> Request {
        let s = encode(scope);
        let job = |run: &str, tail: &str| {
            format!("/v1/jobs/{}{tail}?scope={s}", encode(&self.id(scope, run)))
        };
        let rpc = |op: Value| Request::json("POST", "/", &json!({ "command": "true", "job": op }));
        let path = |route: &str, path: &str| format!("/v1/files{route}?path={}", encode(path));
        match op {
            // Every second command is started on the job wire, the others through REST; a retry goes as the
            // first try did, the run being its own.
            Op::Start {
                run,
                key,
                pty,
                job: id,
                ..
            } if on_job_wire(run) => {
                let mut job = json!({
                    "op": "start", "scope": scope, "id": id, "hold": false,
                    "stdin_open": lock(&self.book).inputs.contains(run),
                });
                if *pty {
                    job["pty"] = json!({ "cols": 80, "rows": 24 });
                }
                if let Some(key) = key {
                    job["idempotency_key"] = json!(key);
                }
                Request::json(
                    "POST",
                    "/",
                    &json!({
                        "command": self.job_bin, "args": self.job_args(),
                        "env": self.env(run), "job": job,
                    }),
                )
            }
            Op::Start {
                run,
                key,
                pty,
                job: id,
                ..
            } => {
                let input = lock(&self.book).inputs.contains(run);
                let mut body = json!({
                    "id": id, "command": self.job_bin, "args": self.job_args(),
                    "env": self.env(run), "stdin_open": input,
                });
                if *pty {
                    body["pty"] = json!({ "cols": 80, "rows": 24 });
                }
                let mut r = Request::json("POST", format!("/v1/jobs?scope={s}"), &body);
                if let Some(key) = key {
                    r.headers.push(("Idempotency-Key", key.clone()));
                }
                r
            }
            Op::Exec { run, stream } => Request::json(
                "POST",
                "/v1/exec",
                &json!({
                    "command": self.job_bin, "args": self.job_args(),
                    "env": self.env(run), "stream": stream,
                }),
            ),
            Op::Stop { run, remove: false } => Request::json("POST", job(run, "/stop"), &json!({})),
            Op::Stop { run, remove: true } => Request::new("DELETE", job(run, "")),
            Op::Remove { run } => {
                rpc(json!({ "op": "remove", "scope": scope, "ids": [self.id(scope, run)] }))
            }
            Op::Wipe => Request::new("DELETE", format!("/v1/jobs?scope={s}")),
            Op::Keep { run, notify } => {
                let mut body = json!({ "kept": true });
                if *notify {
                    body["notify"] = json!({
                        "url": format!("{}/{}", self.callback, encode(run)), "token": "sim",
                    });
                }
                Request::json("PATCH", job(run, ""), &body)
            }
            Op::Seen { run, offset } => {
                Request::json("PATCH", job(run, ""), &json!({ "seen": offset }))
            }
            Op::List => Request::new("GET", format!("/v1/jobs?scope={s}")),
            Op::Get { run } => Request::new("GET", job(run, "")),
            Op::Input { run, data } => {
                let at = {
                    let mut book = lock(&self.book);
                    let at = book.input_at.entry(run.clone()).or_default();
                    let was = *at;
                    *at += data.len() as u64;
                    was
                };
                let mut r = Request::new(
                    "POST",
                    format!("{}&at={at}&timeout_ms={INPUT_WAIT_MS}", job(run, "/stdin")),
                );
                r.headers
                    .push(("Content-Type", "application/octet-stream".into()));
                r.body = data.clone().into_bytes();
                r.expect = at + data.len() as u64;
                r
            }
            Op::CloseInput { run } => {
                let at = lock(&self.book).input_at.get(run).copied().unwrap_or(0);
                let mut r = Request::new(
                    "POST",
                    format!(
                        "{}&at={at}&eof=true&timeout_ms={INPUT_WAIT_MS}",
                        job(run, "/stdin")
                    ),
                );
                r.headers
                    .push(("Content-Type", "application/octet-stream".into()));
                r
            }
            Op::Signal { run, signal } => {
                Request::json("POST", job(run, "/signal"), &json!({ "signal": signal }))
            }
            Op::Resize { run, cols, rows } => Request::json(
                "PATCH",
                job(run, ""),
                &json!({ "pty": { "cols": cols, "rows": rows } }),
            ),
            Op::Output { run, from } => Request::new(
                "GET",
                format!("{}&offset={from}&max={READ_MAX}", job(run, "/output")),
            ),
            Op::Attach { run, from } => Request::new(
                "GET",
                format!("{}&offset={from}&follow=true", job(run, "/output")),
            ),
            Op::Logs {
                tail,
                query,
                from,
                limit,
                before,
                follow_ms,
            } => {
                let limit = limit.unwrap_or(10_000);
                // A place that was not given is asked for all the same, and refused: the call is then no read
                // of another kind.
                let kept = |kept: &BTreeMap<u32, String>, id: &u32| {
                    kept.get(id).map_or("none", String::as_str).to_owned()
                };
                let cursor = from.map(|f| kept(&lock(&self.book).cursors, &f));
                let before = before.as_ref().map(|b| kept(&lock(&self.book).befores, b));
                // A read on from a place goes by QUERY, a first one by GET.
                if cursor.is_some() || before.is_some() {
                    let mut body = json!({ "scope": scope });
                    let cut = tail.map_or(("limit", u64::from(limit)), |n| ("tail", u64::from(n)));
                    body[cut.0] = json!(cut.1);
                    for (name, value) in [
                        ("cursor", cursor),
                        ("before", before),
                        ("query", query.clone()),
                    ] {
                        if let Some(value) = value {
                            body[name] = json!(value);
                        }
                    }
                    if let Some(ms) = follow_ms {
                        body["follow_ms"] = json!(ms);
                    }
                    Request::json("QUERY", "/v1/logs", &body)
                } else {
                    let on = follow_ms.map_or_else(String::new, |ms| format!("&follow_ms={ms}"));
                    let cut =
                        tail.map_or_else(|| format!("limit={limit}"), |n| format!("tail={n}"));
                    let query: String = query
                        .iter()
                        .flat_map(|q| {
                            "&query="
                                .chars()
                                .map(String::from)
                                .chain(q.bytes().map(|b| format!("%{b:02X}")))
                        })
                        .collect();
                    Request::new("GET", format!("/v1/logs?scope={s}&{cut}{query}{on}"))
                }
            }
            Op::Write {
                path: p,
                value,
                over,
            } => {
                let mut r = Request::new("PUT", path("", p));
                r.headers
                    .push(("Content-Type", "application/octet-stream".into()));
                if let Some(over) = over {
                    let tag = lock(&self.book).etags.get(over).cloned();
                    r.headers
                        .push(("If-Match", tag.unwrap_or_else(|| "\"unknown\"".into())));
                }
                r.body = value.clone().into_bytes();
                r
            }
            Op::Delete { path: p } => {
                Request::new("DELETE", format!("{}&recursive=true", path("", p)))
            }
            Op::Upload { files } => {
                let mut r = Request::new("PUT", path("/archive", "."));
                r.headers.push(("Content-Type", "application/x-tar".into()));
                r.body = tar_of(files);
                r
            }
            Op::Read { path: p } => Request::new("GET", path("", p)),
            Op::Stat { path: p } => Request::new("GET", path("/stat", p)),
            Op::ListDir { path: p } => Request::new(
                "GET",
                format!("{}&depth=100000&limit=10000", path("/list", p)),
            ),
            Op::Search { path: p, query } => Request::new(
                "GET",
                format!(
                    "{}&q={}&literal=true&limit=10000",
                    path("/search", p),
                    encode(query)
                ),
            ),
            Op::ReadArchive { path: p } => Request::new("GET", path("/archive", p)),
            Op::Retire => rpc(json!({ "op": "retire", "lease_ms": self.lease_ms })),
            Op::Commit => {
                rpc(json!({ "op": "commit", "token": lock(&self.book).token.unwrap_or(0) }))
            }
            Op::Reopen => {
                rpc(json!({ "op": "reopen", "token": lock(&self.book).token.unwrap_or(0) }))
            }
        }
    }

    /// Send `op` and read what execd says. An error is a request with no answer: the operation may or
    /// may not have happened.
    #[allow(clippy::too_many_arguments)] // one request, and what its client is like
    pub async fn call(
        &self,
        addr: SocketAddrV4,
        scope: &str,
        op: &Op,
        manner: Manner,
        partial: &Partial,
        step: u32,
        sent: impl FnOnce(),
    ) -> std::io::Result<Answer> {
        let mut request = self.request(scope, op);
        // Which request the work at a point is for.
        request.headers.push(("x-execd-sim-call", step.to_string()));
        let mut r = send(addr, &request, manner, sent).await?;
        if r.status >= 300 {
            let status = r.status;
            let body = r.body().await?;
            return Ok(match op {
                Op::Read { .. } if status == 404 => Answer::Value(None),
                Op::Stat { .. } if status == 404 => Answer::Size(None),
                _ => refused(status, &body),
            });
        }
        match op {
            Op::Attach { from, .. } => attached(&mut r, *from, partial).await,
            Op::Exec { stream: true, .. } => streamed(&mut r, partial).await,
            _ => {
                let body = r.body().await?;
                if matches!(op, Op::Logs { .. })
                    && let Ok(doc) = serde_json::from_slice::<Value>(&body)
                {
                    let mut book = lock(&self.book);
                    if let Some(cursor) = doc["cursor"].as_str() {
                        book.cursors.insert(step, cursor.to_string());
                    }
                    if let Some(before) = doc["before"].as_str() {
                        book.befores.insert(step, before.to_string());
                    }
                }
                Ok(self.answer(scope, op, request.expect, &r, &body))
            }
        }
    }

    fn answer(&self, scope: &str, op: &Op, expect: u64, r: &Response, body: &[u8]) -> Answer {
        let doc: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
        match op {
            Op::Start { run, .. } => {
                let Some(mark) = doc["mark"].as_str() else {
                    return error(r.status);
                };
                // A replay answers the first one's mark.
                let run = lock(&self.book)
                    .marks
                    .entry(mark.to_string())
                    .or_insert_with(|| run.clone())
                    .clone();
                Answer::Started {
                    run,
                    unsaved: doc["saved"] == json!(false),
                }
            }
            Op::Exec { .. } => {
                if unstarted(doc["exit_code"].as_i64(), &text(&doc["stderr"])) {
                    return error(422);
                }
                let mut chunks = Vec::new();
                for (stderr, key) in [(false, "stdout"), (true, "stderr")] {
                    let data = text(&doc[key]);
                    if !data.is_empty() {
                        chunks.push(Chunk { stderr, data });
                    }
                }
                Answer::Ran {
                    code: doc["exit_code"]
                        .as_i64()
                        .and_then(|c| i32::try_from(c).ok()),
                    chunks,
                }
            }
            Op::Stop { remove: false, .. } | Op::Wipe => Answer::Stopped {
                survivors: doc["survivors"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .flat_map(|s| s["pids"].as_array().cloned().unwrap_or_default())
                    .filter_map(|p| p.as_u64().and_then(|p| u32::try_from(p).ok()))
                    .collect(),
            },
            Op::Stop { remove: true, .. } => Answer::Stopped {
                survivors: Vec::new(),
            },
            Op::Remove { .. } => {
                if doc["running"].as_array().is_some_and(|a| !a.is_empty()) {
                    error(409)
                } else {
                    Answer::Ok
                }
            }
            Op::List => Answer::Rows(
                doc["jobs"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|j| self.row(scope, j))
                    .collect(),
            ),
            Op::Get { .. } => Answer::Rows(vec![self.row(scope, &doc)]),
            Op::Input { .. } => {
                if doc["written"].as_u64().is_some_and(|w| w >= expect) {
                    Answer::Ok
                } else {
                    error(408)
                }
            }
            Op::CloseInput { .. } => {
                if doc["closed"] == json!(true) {
                    Answer::Ok
                } else {
                    error(408)
                }
            }
            Op::Output { .. } => output(&doc),
            Op::Keep { .. } | Op::Seen { .. } if doc["saved"] == json!(false) => Answer::Unsaved,
            Op::Logs { .. } => {
                let mut exited = Vec::new();
                let mut lines = Vec::new();
                let (mut gaps, mut runs) = (Vec::new(), Vec::new());
                for e in doc["entries"].as_array().into_iter().flatten() {
                    let job = e["job"].as_str().unwrap_or_default();
                    match e["type"].as_str() {
                        Some("exited") => {
                            exited.push((job, e["run"].as_u64()));
                            runs.push(self.run_of(scope, job));
                        }
                        Some("gap") => gaps.push((self.run_of(scope, job), e["bytes"].as_u64())),
                        Some("line") => lines.push(Line {
                            run: self.run_of(scope, job),
                            stderr: e["stream"] == "stderr",
                            text: e["line"].as_str().unwrap_or_default().to_string(),
                            after_exit: exited.contains(&(job, e["run"].as_u64())),
                        }),
                        _ => {}
                    }
                }
                Answer::Lines {
                    lines,
                    gaps,
                    exited: runs,
                    more: doc["more"] == json!(true),
                    older: doc["before"].is_string(),
                }
            }
            Op::Write { value, .. } => {
                if let Some(tag) = r.header("etag") {
                    lock(&self.book)
                        .etags
                        .insert(value.clone(), tag.to_string());
                }
                Answer::Ok
            }
            Op::Read { .. } => Answer::Value(Some(String::from_utf8_lossy(body).into_owned())),
            // What is not a file has no size a read would give.
            Op::Stat { .. } => Answer::Size(
                (doc["kind"] == "file")
                    .then(|| doc["size"].as_u64())
                    .flatten(),
            ),
            Op::ListDir { path } | Op::Search { path, .. } => {
                if doc["truncated"] == json!(true) {
                    return error(413);
                }
                let list = if matches!(op, Op::ListDir { .. }) {
                    &doc["entries"]
                } else {
                    &doc["matches"]
                };
                let paths: BTreeSet<String> = list
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|e| e["kind"] != "directory")
                    .filter_map(|e| e["path"].as_str())
                    .map(|p| join(path, p))
                    .collect();
                Answer::Paths(paths.into_iter().collect())
            }
            Op::ReadArchive { path } => {
                files_of(body, path).map_or_else(|| error(500), Answer::Files)
            }
            Op::Retire => {
                if let Some(token) = doc["token"].as_u64() {
                    lock(&self.book).token = Some(token);
                }
                Answer::Retired {
                    idle: doc["idle"] == json!(true),
                    lease_ms: self.lease_ms,
                }
            }
            _ => Answer::Ok,
        }
    }
}

async fn attached(r: &mut Response, from: u64, partial: &Partial) -> std::io::Result<Answer> {
    let (mut start, mut chunks, mut whole) = (from, Vec::<Chunk>::new(), true);
    let mut lines = Vec::new();
    while let Some(piece) = r.piece().await? {
        lines.extend_from_slice(&piece);
        while let Some(eol) = lines.iter().position(|b| *b == b'\n') {
            let frame: Value = serde_json::from_slice(&lines[..eol]).unwrap_or(Value::Null);
            lines.drain(..=eol);
            if let Some(at) = frame["attached"]["from"].as_u64() {
                start = at;
            }
            if let Some(n) = frame["gap"].as_u64() {
                // One answer is one contiguous run of bytes: a gap inside ends what is judged.
                if chunks.is_empty() {
                    start += n;
                } else {
                    whole = false;
                }
            }
            for (stderr, key) in [(false, "stdout"), (true, "stderr")] {
                if frame.get(key).is_some() && whole {
                    chunks.push(Chunk {
                        stderr,
                        data: text(&frame[key]),
                    });
                }
            }
            let done = frame.get("exit_code").is_some() || frame.get("signal").is_some();
            if frame.get("error").is_some() && chunks.is_empty() {
                return Ok(error(404));
            }
            let now = Answer::Output {
                from: start,
                chunks: chunks.clone(),
                done: done && whole,
            };
            if done || frame.get("error").is_some() {
                return Ok(now);
            }
            *lock(partial) = Some(now);
        }
    }
    Err(std::io::Error::other("the stream ended with no status"))
}

fn output(doc: &Value) -> Answer {
    let from = doc["offset"].as_u64().unwrap_or(0);
    let data = doc["data"]
        .as_str()
        .and_then(|s| B64.decode(s).ok())
        .unwrap_or_default();
    // `[start, len]` of the window's bytes that are stderr's, in offsets of the output.
    let ranges: Vec<(u64, u64)> = doc["stderr_ranges"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| Some((r[0].as_u64()?, r[1].as_u64()?)))
        .collect();
    let stderr = |at: u64| ranges.iter().any(|(s, n)| at >= *s && at < s + n);
    let mut chunks = Vec::new();
    let mut i = 0;
    while i < data.len() {
        let mine = stderr(from + i as u64);
        let n = data[i..]
            .iter()
            .enumerate()
            .take_while(|(k, _)| stderr(from + (i + k) as u64) == mine)
            .count();
        chunks.push(Chunk {
            stderr: mine,
            data: String::from_utf8_lossy(&data[i..i + n]).into_owned(),
        });
        i += n;
    }
    // No bytes below the end is judged as an answer that says nothing follows: a client would ask for the same again,
    // for ever.
    let end = doc["end"].as_u64();
    let done = (doc["state"] == "ended" && end == Some(from + data.len() as u64))
        || (data.is_empty() && end > Some(from));
    Answer::Output { from, chunks, done }
}

async fn streamed(r: &mut Response, partial: &Partial) -> std::io::Result<Answer> {
    let mut chunks = Vec::new();
    let mut lines = Vec::new();
    while let Some(piece) = r.piece().await? {
        lines.extend_from_slice(&piece);
        while let Some(eol) = lines.iter().position(|b| *b == b'\n') {
            let frame: Value = serde_json::from_slice(&lines[..eol]).unwrap_or(Value::Null);
            lines.drain(..=eol);
            for (stderr, key) in [(false, "stdout"), (true, "stderr")] {
                if frame.get(key).is_some() {
                    chunks.push(Chunk {
                        stderr,
                        data: text(&frame[key]),
                    });
                }
            }
            let code = frame["exit_code"]
                .as_i64()
                .or_else(|| frame["signal"].as_i64().map(|s| 128 + s))
                .and_then(|c| i32::try_from(c).ok());
            if frame.get("error").is_some() {
                return Ok(error(500));
            }
            let now = Answer::Ran {
                code,
                chunks: chunks.clone(),
            };
            if code.is_some() {
                let said: String = chunks
                    .iter()
                    .filter(|c| c.stderr)
                    .map(|c| c.data.as_str())
                    .collect();
                if unstarted(code.map(i64::from), &said) {
                    return Ok(error(422));
                }
                return Ok(now);
            }
            *lock(partial) = Some(now);
        }
    }
    Err(std::io::Error::other("the stream ended with no status"))
}
