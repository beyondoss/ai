//! Test doubles shared by more than one crate.

//!
//! These lived in `crates/agent/tests/common` until the fleet simulator needed them too, and a
//! simulator is a binary in its own crate — it cannot reach another crate's test module. Nothing
//! moved *changed*: `tests/common` re-exports this wholesale, so the 77 test files that use
//! `spawn_model_server` are untouched.
//!
//! The mock model server speaks Anthropic SSE over a hand-rolled HTTP/1.1 socket — deliberately, so
//! it has no async runtime and no framework of its own to agree with the thing under test.

// Panicking *is* the failure mode here. These are test doubles: one that cannot bind a socket has
// no useful degraded behaviour, and returning a `Result` from every constructor would push that
// handling into hundreds of call sites whose response would be `.unwrap()` anyway. The crate is
// `publish = false` and reachable only from tests and the simulator.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod bundle;
pub mod exec_mock;
pub mod grant;
pub mod job_front;
pub mod ports;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use serde_json::{Value, json};

pub fn turn_tool_use(id: &str, name: &str, args_json: &str) -> String {
    sse(&[
        json!({ "type": "message_start", "message": { "usage": { "input_tokens": 10, "output_tokens": 1 } } }),
        json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "tool_use", "id": id, "name": name, "input": {} } }),
        json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "input_json_delta", "partial_json": args_json } }),
        json!({ "type": "content_block_stop", "index": 0 }),
        json!({ "type": "message_delta", "delta": { "stop_reason": "tool_use" }, "usage": { "output_tokens": 8 } }),
        json!({ "type": "message_stop" }),
    ])
}

/// An Anthropic SSE turn that emits text and ends.
pub fn turn_text(text: &str) -> String {
    sse(&[
        json!({ "type": "message_start", "message": { "usage": { "input_tokens": 12, "output_tokens": 1 } } }),
        json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }),
        json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": text } }),
        json!({ "type": "content_block_stop", "index": 0 }),
        json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" }, "usage": { "output_tokens": 6 } }),
        json!({ "type": "message_stop" }),
    ])
}

/// An OpenAI **Responses** dialect SSE turn that emits text and completes — the `gpt-4o` counterpart
/// to `turn_text`'s Anthropic shape, for tests that need to inspect a Responses-dialect-only wire
/// field (e.g. `prompt_cache_key`, which Anthropic's dialect never sends).
pub fn turn_text_responses(text: &str) -> String {
    sse(&[
        json!({ "type": "response.output_item.added", "output_index": 0, "item": { "type": "message", "id": "msg_1" } }),
        json!({ "type": "response.output_text.delta", "output_index": 0, "delta": text }),
        json!({ "type": "response.output_item.done", "output_index": 0, "item": { "type": "message", "id": "msg_1", "phase": "final_answer", "content": [{ "type": "output_text", "text": text }] } }),
        json!({ "type": "response.completed", "response": { "status": "completed", "usage": { "input_tokens": 1, "output_tokens": 1 } } }),
    ])
}

/// An Anthropic SSE turn that ends with `stop_reason: "refusal"` — a distinct terminal condition from
/// a normal end-of-turn (see `agent_core::agent::Agent::run_events_steered`).
pub fn turn_refusal(text: &str) -> String {
    sse(&[
        json!({ "type": "message_start", "message": { "usage": { "input_tokens": 12, "output_tokens": 1 } } }),
        json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }),
        json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": text } }),
        json!({ "type": "content_block_stop", "index": 0 }),
        json!({ "type": "message_delta", "delta": { "stop_reason": "refusal" }, "usage": { "output_tokens": 6 } }),
        json!({ "type": "message_stop" }),
    ])
}

/// Frame each event as its own `data: ...\n\n` SSE block — used directly by callers that build a turn
/// out of the standard shape (`turn_text`/`turn_refusal`/`turn_tool_use`) as well as ones assembling a
/// bespoke event sequence (e.g. chunked tool-call argument streaming).
pub fn sse(events: &[Value]) -> String {
    events.iter().map(|e| format!("data: {e}\n\n")).collect()
}

fn read_more(stream: &mut TcpStream, buf: &mut Vec<u8>) -> bool {
    let mut tmp = [0u8; 2048];
    let n = stream.read(&mut tmp).unwrap_or(0);
    if n == 0 {
        return false;
    }
    buf.extend_from_slice(&tmp[..n]);
    true
}

/// Drain an HTTP/1.1 chunked body starting at `cursor`. The gateway's catalog walk (and OpenAI
/// `stream_options` injection) strips `Content-Length` and forwards `transfer-encoding: chunked`,
/// so a mock that only honors `Content-Length` returns on headers and never sees the body.
fn read_chunked_body(stream: &mut TcpStream, buf: &mut Vec<u8>, mut cursor: usize) -> bool {
    loop {
        let size_end = loop {
            if let Some(i) = buf[cursor..].windows(2).position(|w| w == b"\r\n") {
                break cursor + i;
            }
            if !read_more(stream, buf) {
                return false;
            }
        };
        let size_line = std::str::from_utf8(&buf[cursor..size_end]).unwrap_or("");
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_hex, 16).unwrap_or(0);
        if size == 0 {
            // Last chunk, then optional trailers, then a terminating blank line.
            loop {
                if buf[cursor..].windows(4).any(|w| w == b"\r\n\r\n") {
                    return true;
                }
                if !read_more(stream, buf) {
                    return false;
                }
            }
        }
        let chunk_end = size_end + 2 + size + 2; // CRLF after size, data, CRLF after data
        while buf.len() < chunk_end {
            if !read_more(stream, buf) {
                return false;
            }
        }
        cursor = chunk_end;
    }
}

fn read_http_request(stream: &mut TcpStream) -> String {
    read_http_request_complete(stream).0
}

/// [`read_http_request`], also saying whether the whole request (headers and full body) arrived before
/// the peer closed. A peer killed mid-send leaves a truncated one, which is not a request at all.
fn read_http_request_complete(stream: &mut TcpStream) -> (String, bool) {
    let mut buf = Vec::new();
    loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let mut complete = true;
            let headers = String::from_utf8_lossy(&buf[..pos]).to_ascii_lowercase();
            // Keep reading until the full body has arrived, then return the WHOLE raw request
            // (headers + body) so callers can assert on both (e.g. a swapped-in pool key).
            if headers.lines().any(|l| {
                l.strip_prefix("transfer-encoding:")
                    .is_some_and(|v| v.split(',').any(|e| e.trim() == "chunked"))
            }) {
                complete = read_chunked_body(stream, &mut buf, pos + 4);
            } else {
                let len = headers
                    .lines()
                    .find_map(|l| {
                        l.strip_prefix("content-length:")
                            .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                    })
                    .unwrap_or(0);
                let need = pos + 4 + len;
                while buf.len() < need && read_more(stream, &mut buf) {}
                complete = buf.len() >= need;
            }
            return (String::from_utf8_lossy(&buf).into_owned(), complete);
        }
        if !read_more(stream, &mut buf) {
            return (String::from_utf8_lossy(&buf).into_owned(), false);
        }
    }
}

/// A phrase only the agent's session-title request carries (the opening of
/// `agent_core::session_title::SESSION_TITLE_SYSTEM`); `session_title_request_is_recognised` in the
/// agent's tests keeps it in step.
pub const SESSION_TITLE_MARKER: &str = "You write short titles for saved conversations";

/// The title a scripted server gives every session-title request.
pub const SCRIPTED_SESSION_TITLE: &str = "Scripted test session";

/// Whether a raw request is the session-title call `serve` makes after a session's first run.
pub fn is_session_title_request(req: &str) -> bool {
    req.contains(SESSION_TITLE_MARKER)
}

fn reply(stream: &mut TcpStream, resp: &str) {
    let http = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{resp}"
    );
    let _ = stream.write_all(http.as_bytes());
    let _ = stream.flush();
}

/// The next *conversation* request on a scripted server, with its raw text.
///
/// A scripted (in-order) server is a script of the conversation's turns. The session-title request
/// is not one of them: `serve` makes it once, after a session's first successful run, in the
/// background of whatever the test does next. Let it take a scripted reply and every later turn is
/// off by one — the next prompt gets the reply meant for the title, and a test written against the
/// conversation hangs waiting for a turn that already went to the title (or fails on a reply meant
/// for a different turn). So title requests are answered here, with [`SCRIPTED_SESSION_TITLE`], and
/// neither consume the script nor appear in the record, which holds the conversation's requests
/// exactly. A test about titles scripts and observes them on a routed server, matching
/// [`SESSION_TITLE_MARKER`].
fn accept_scripted(
    listener: &TcpListener,
    recorder: Option<&Mutex<Vec<String>>>,
) -> Option<(TcpStream, String)> {
    let base = listener
        .local_addr()
        .ok()
        .map(|a| format!("http://{a}"))
        .unwrap_or_default();
    loop {
        let (mut stream, _) = listener.accept().ok()?;
        // Drain the *whole* request before answering. Closing a socket with unread data in its
        // receive buffer makes the kernel send an RST instead of a FIN, which discards whatever the
        // peer had not yet read — including the response just written.
        let (req, complete) = read_http_request_complete(&mut stream);
        // A client killed mid-send (a replica taken down while its session-title request was on
        // the wire) leaves a truncated request: the title marker may be cut off, and it must not
        // be recorded as a model call or take a scripted turn.
        if !complete {
            continue;
        }
        if is_session_title_request(&req) {
            *title_counts()
                .lock()
                .unwrap()
                .entry(base.clone())
                .or_default() += 1;
            reply(&mut stream, &turn_text(SCRIPTED_SESSION_TITLE));
            continue;
        }
        if let Some(recorder) = recorder {
            recorder.lock().unwrap().push(req.clone());
        }
        return Some((stream, req));
    }
}

/// Title requests answered so far, per scripted server (by base URL).
fn title_counts() -> &'static Mutex<std::collections::HashMap<String, usize>> {
    static COUNTS: std::sync::OnceLock<Mutex<std::collections::HashMap<String, usize>>> =
        std::sync::OnceLock::new();
    COUNTS.get_or_init(Default::default)
}

/// How many session-title requests the scripted server at `base` has answered itself. They are kept
/// out of the conversation's record, so this is where a change in how often `serve` asks for a
/// title — once per session, after its first successful run — shows.
pub fn title_calls(base: &str) -> usize {
    title_counts()
        .lock()
        .unwrap()
        .get(base)
        .copied()
        .unwrap_or(0)
}

/// After a script runs out: keep answering title requests (one can arrive after the last turn),
/// and refuse anything else by closing the connection unanswered, as a closed listener would.
fn serve_titles_only(listener: TcpListener, recorder: Option<Arc<Mutex<Vec<String>>>>) {
    while let Some((stream, _)) = accept_scripted(&listener, recorder.as_deref()) {
        drop(stream);
    }
}

/// Spawn a model server answering `responses` in order, recording each full raw request (headers +
/// body). Returns the base URL and the shared record of requests.
///
/// Session-title requests do not consume a response (see [`accept_scripted`]).
pub fn spawn_model_server(responses: Vec<String>) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = crate::ports::listener();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorder = requests.clone();
    thread::spawn(move || {
        for resp in responses {
            let Some((mut stream, _)) = accept_scripted(&listener, Some(&recorder)) else {
                return;
            };
            reply(&mut stream, &resp);
        }
        serve_titles_only(listener, Some(recorder));
    });
    (format!("http://{addr}"), requests)
}

/// A model server that picks its reply by matching a substring against each request's body, rather than
/// answering in arrival order. This is what parallel `subagent` tests need: several children hit the
/// server concurrently in a nondeterministic order, so [`spawn_model_server`]'s strict FIFO queue would
/// hand child A's reply to child B. Each `routes` entry is `(needle, sse_response)`; the first entry
/// whose `needle` appears anywhere in the raw request wins. An unmatched request gets `fallback`.
///
/// A route may be used any number of times (a retry, or two children with the same marker), so this
/// serves an unbounded number of requests until the listener is dropped. Records every raw request.
pub fn spawn_model_server_routed(
    routes: Vec<(String, String)>,
    fallback: String,
) -> (String, Arc<Mutex<Vec<String>>>) {
    spawn_model_server_routed_inner(routes, fallback, true)
}

/// As [`spawn_model_server_routed`], but it does **not** keep the requests.
///
/// The recorder holds every raw request, and a request to an agent carries the entire conversation —
/// so its memory grows with the *square* of the turn count. That is exactly right for a test that
/// issues a handful of requests and then asserts on them, and exactly wrong for anything long
/// running: a 60-session soak drove this to **23.9 GB** and took the host out of memory with it,
/// having looked like an agent-side leak right up until the simulator itself turned out to be the
/// process holding the memory.
///
/// A caller that never reads the recorder should use this.
pub fn spawn_model_server_routed_unrecorded(
    routes: Vec<(String, String)>,
    fallback: String,
) -> String {
    spawn_model_server_routed_inner(routes, fallback, false).0
}

/// As [`spawn_model_server_routed_unrecorded`], bound where the caller says.
///
/// Replicas in an attached fleet are started *before* the driver and carry `--gateway-url` from then
/// on, so the model server's address has to be known in advance and reachable from another host.
pub fn spawn_model_server_routed_unrecorded_on(
    bind: &str,
    routes: Vec<(String, String)>,
    fallback: String,
) -> String {
    let listener = TcpListener::bind(bind).unwrap();
    spawn_model_server_routed_at(listener, routes, fallback, false).0
}

/// A model server whose reply is a function of each raw request (session-title requests aside,
/// which get the scripted title). For suites that drive many sessions at once and decide a reply by
/// the request's last message, which neither a FIFO script nor a substring route can do: the whole
/// conversation is in every request. Records every raw request; each connection gets its own
/// thread.
pub fn spawn_model_server_fn(
    answer: impl Fn(&str) -> String + Send + Sync + 'static,
) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = crate::ports::listener();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorder = requests.clone();
    let answer = Arc::new(answer);
    thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut stream) = conn else { break };
            let (answer, recorder) = (answer.clone(), recorder.clone());
            thread::spawn(move || {
                let req = read_http_request(&mut stream);
                if is_session_title_request(&req) {
                    reply(&mut stream, &turn_text(SCRIPTED_SESSION_TITLE));
                    return;
                }
                let resp = answer(&req);
                recorder.lock().unwrap().push(req);
                reply(&mut stream, &resp);
            });
        }
    });
    (format!("http://{addr}"), requests)
}

/// As [`spawn_model_server_fn`], bound where the caller says and keeping no record of the requests:
/// for a stand-in model that serves a long run, where a recorder would grow without bound.
pub fn spawn_model_server_fn_on(
    bind: &str,
    answer: impl Fn(&str) -> String + Send + Sync + 'static,
) {
    let listener = TcpListener::bind(bind).unwrap();
    let answer = Arc::new(answer);
    thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut stream) = conn else { break };
            let answer = answer.clone();
            thread::spawn(move || {
                let req = read_http_request(&mut stream);
                if is_session_title_request(&req) {
                    reply(&mut stream, &turn_text(SCRIPTED_SESSION_TITLE));
                    return;
                }
                let resp = answer(&req);
                reply(&mut stream, &resp);
            });
        }
    });
}

fn spawn_model_server_routed_inner(
    routes: Vec<(String, String)>,
    fallback: String,
    record: bool,
) -> (String, Arc<Mutex<Vec<String>>>) {
    spawn_model_server_routed_at(crate::ports::listener(), routes, fallback, record)
}

fn spawn_model_server_routed_at(
    listener: TcpListener,
    routes: Vec<(String, String)>,
    fallback: String,
    record: bool,
) -> (String, Arc<Mutex<Vec<String>>>) {
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorder = requests.clone();
    thread::spawn(move || {
        // Each accepted connection is served on its own thread so concurrent children don't serialize
        // behind one another (a slow child must not block a fast sibling's reply).
        for conn in listener.incoming() {
            let Ok(mut stream) = conn else { break };
            let routes = routes.clone();
            let fallback = fallback.clone();
            let recorder = recorder.clone();
            thread::spawn(move || {
                let req = read_http_request(&mut stream);
                let resp = routes
                    .iter()
                    .find(|(needle, _)| req.contains(needle.as_str()))
                    .map(|(_, r)| r.clone())
                    .unwrap_or(fallback);
                // Read before the recorder takes the request: recording is optional, stalling is
                // not a property of whether anyone is watching.
                let asked_to_stall = stall_for(&req);
                if record {
                    recorder.lock().unwrap().push(req);
                }
                // A request that asked to be stalled gets the same reply, sent in two parts.
                let (head, tail) = match asked_to_stall {
                    Some(hold) => match resp.split_once("\n\n") {
                        Some((first, rest)) => {
                            (format!("{first}\n\n"), Some((hold, rest.to_owned())))
                        }
                        None => (resp, None),
                    },
                    None => (resp, None),
                };
                let http = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{head}"
                );
                let _ = stream.write_all(http.as_bytes());
                let _ = stream.flush();
                if let Some((hold, rest)) = tail {
                    thread::sleep(hold);
                    let _ = stream.write_all(rest.as_bytes());
                    let _ = stream.flush();
                }
            });
        }
    });
    (format!("http://{addr}"), requests)
}

/// A prompt asks the model to stall by carrying `STALL_MARKER` followed by a count of milliseconds.
///
/// The turn then arrives in two parts: `message_start` at once — so the run is provably *running*,
/// which is what a caller is waiting for — and the rest of it after the hold.
///
/// Requested by the **request** rather than configured on the server, because the server is not
/// always the caller's to configure. An attached fleet's replicas carry `--gateway-url` from the
/// moment their tasks started and every scenario shares one model server at that address; a scenario
/// needing a stall could otherwise only have one by standing up a second server nowhere the replicas
/// would dial. Putting it in the prompt means the *same* scenario code stalls a local fleet and a
/// real one, which is the only way the two runs are comparable.
pub const STALL_MARKER: &str = "please-stall-ms=";

/// A prompt that stalls the model for `ms`, to be sent as a turn's message text.
pub fn stall_prompt(ms: u64) -> String {
    format!("{STALL_MARKER}{ms}")
}

/// How long a request asked to be held, if it asked.
fn stall_for(req: &str) -> Option<std::time::Duration> {
    let after = req.split_once(STALL_MARKER)?.1;
    let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok().map(std::time::Duration::from_millis)
}

/// A model server whose first `fast.len()` requests get an instant response, and whose next request
/// (e.g. the summarization call a `switch_branch{summarize:true}` triggers, or a plain `prompt`'s own
/// model call) sends only a partial SSE body — proving the request genuinely reached the server and
/// started streaming — then stalls for `stall` before completing, giving a test a reliable window to
/// `abort` (or, for pi-parity Task 4's busy-then-self-abort commands, send `compact`/`switch_session`/
/// `fork`/`clone`/`new_session` mid-run) a provably in-flight call instead of racing a near-instant
/// local round trip. Every request in `after` then gets its own instant response too, in order — for a
/// test whose busy-time command itself makes a further model call once it resumes idle (e.g. `compact`,
/// when the session has enough content to attempt a real summarization rather than short-circuiting as
/// too small).
pub fn spawn_model_server_with_stalled_response(
    fast: Vec<String>,
    stall: std::time::Duration,
    after: Vec<String>,
) -> String {
    let listener = crate::ports::listener();
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        // Session-title requests do not consume a scripted response (see [`accept_scripted`]).
        for resp in fast {
            let Some((mut stream, _)) = accept_scripted(&listener, None) else {
                return;
            };
            reply(&mut stream, &resp);
        }
        if let Some((mut stream, _)) = accept_scripted(&listener, None) {
            let preamble = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
                data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":5,\"output_tokens\":1}}}\n\n";
            let _ = stream.write_all(preamble.as_bytes());
            let _ = stream.flush();
            thread::sleep(stall);
            // Finishes the turn normally as a fallback safety net in case a test using this doesn't
            // interrupt it before `stall` elapses — a silently-hanging server would fail such a test
            // far more confusingly than a completed-but-too-late response would.
            let rest = "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n\
                data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"recap\"}}\n\n\
                data: {\"type\":\"content_block_stop\",\"index\":0}\n\n\
                data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":3}}\n\n\
                data: {\"type\":\"message_stop\"}\n\n";
            let _ = stream.write_all(rest.as_bytes());
            let _ = stream.flush();
        }
        for resp in after {
            let Some((mut stream, _)) = accept_scripted(&listener, None) else {
                return;
            };
            reply(&mut stream, &resp);
        }
        serve_titles_only(listener, None);
    });
    format!("http://{addr}")
}
