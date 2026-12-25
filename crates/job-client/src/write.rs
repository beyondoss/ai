//! A stdin write's decisions, as one pure function, [`wstep`].
//!
//! A job's stdin is positional (`exec_endpoint.rs`, "Job stdin"): a write names the position `at` of its
//! first byte, the endpoint skips what it has applied and answers how much of the stream it holds. So a
//! write is safe to send again, and this is the place that decides when and where. The shell around it
//! (TypeScript through WASM, Python through a native library, the Rust SDK) sends the request an
//! [`WAction::Send`] names (the data from `at`, to the end of the write, with the caller's `eof`), reads the
//! answer, turns it into a [`WEvent`], and calls [`wstep`] again. It holds no status table, no position
//! arithmetic, no retry counter and no constant for time.
//!
//! What the endpoint's `409` says is in its body's `error` text: [`body_of`] turns that text into a [`Body`].
//!
//! A writer that does not know whether an earlier write is still on its way takes the stream first
//! ([`WAction::Take`]): the endpoint gives it a fence nobody else has and an exact `written`, and only writes
//! naming that fence move the stream from then on. New bytes are sent only from an exact position: the
//! caller's own, an answered one, or a take's.
//!
//! See the README for the properties, each of which Verus proves on [`wstep`] with no bound and each of
//! which has a `mut_write_*` mutant that turns the proof red.

#![allow(clippy::vec_init_then_push)]

use vstd::prelude::*;

use crate::step::{Authority, Class, Fault, Op, classify, until_of, wait_ms};

verus! {

/// The most bytes one write carries: 128 KiB, the endpoint's own limit (it answers `413` beyond).
pub const WRITE_MAX: u64 = 131072;

// ---------------------------------------------------------------------------------------------
// Types.
// ---------------------------------------------------------------------------------------------

/// What the `error` text of a refusal says, as [`body_of`] reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Body {
    /// Any other text, or none.
    Unknown,
    /// `the job has no stdin`: it was started without `stdin_open`.
    NoStdin,
    /// `gap`: the bytes before this write never came.
    Gap,
    /// `the terminal hung up`.
    HungUp,
    /// `stdin is closed`: after EOF, or the job ended.
    Closed,
    /// `another writer has the job's stdin`: the fence is not this writer's.
    Stale,
}

/// A typed failure of a write, the one vocabulary every SDK maps to its own error class.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WFault {
    /// No such job, it was removed, or the id names another incarnation (`404`).
    JobGone,
    /// The job has no stdin (`409`, never opened).
    NoStdin,
    /// The stdin is closed (`409`): after EOF, or the job ended.
    Closed,
    /// The terminal hung up (`409`).
    HungUp,
    /// The bytes before this write never came (`409`).
    Gap,
    /// More than the endpoint takes in one write (`413`).
    TooLarge,
    /// The endpoint refused the request itself (`400`: a terminal has no end of input).
    Invalid,
    /// The credential is refused.
    Auth,
    /// A status or answer that is wrong and will not be right on a retry.
    Protocol,
    /// The backend says the sandbox no longer exists.
    SandboxGone,
    /// The front says the session has ended.
    SessionEnded,
    /// The caller stopped the write.
    Cancelled,
    /// Another writer has the stream (`409 stale_writer`).
    Stale,
    /// The endpoint does not know `take`.
    NotOffered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WPhase {
    /// Nothing sent yet.
    Idle,
    /// A request is in flight.
    Sending,
    /// Waiting to send the same position again.
    Waiting,
    /// Over: the write landed, or it failed.
    Done,
}

/// A write in flight: a fixed record of integers. The bytes never cross the boundary; the shell holds the
/// write's data and sends what lies from `at` to `end`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct WState {
    pub phase: WPhase,
    /// The stream position of the first byte not yet known to be applied: what the next send starts at.
    pub at: u64,
    /// The stream position after the write's last byte. Changes only when a take places the write.
    pub end: u64,
    /// Sends that made no progress in a row (saturating); the wait grows with it.
    pub misses: u32,
    /// When a [`WPhase::Waiting`] ends, milliseconds on the shell's clock.
    pub until_ms: u64,
    /// The stream must be taken before a byte is sent.
    pub take: bool,
    /// `at` and `end` are positions of the stream. When not, the take's `written` will be the first one;
    /// until then `at` is 0 and `end` the write's length.
    pub placed: bool,
    /// The fence the sends name: the handle's, or the one the take was given.
    pub fence: Option<u64>,
}

/// What the shell observed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WEvent {
    /// Send the first request.
    Go,
    /// The request was answered. `written` is what the answer's body says the stream holds (the `written`
    /// of a `200` or of a `409`), if it says; `closed` is the `200`'s `closed`; `fence` is the `200`'s
    /// `fence`, which only a take's has; `body` is [`body_of`] of the refusal's `error` text.
    Answered {
        status: u16,
        retry_after_s: u32,
        authority: Authority,
        body: Body,
        written: Option<u64>,
        closed: bool,
        fence: Option<u64>,
    },
    /// The request got no answer: reset, timeout, refused connect. What the endpoint did with it is unknown,
    /// which is why the same position is sent again.
    Broke,
    /// A sleep the kernel asked for ended.
    Tick,
    /// The caller stopped.
    Close,
}

/// What the shell does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WAction {
    /// Send the write's data from stream position `at` to its end, with the caller's `eof`, naming `fence`.
    Send { at: u64, fence: Option<u64> },
    /// Take the stream (`take=true`, no body).
    Take,
    /// Feed [`WEvent::Tick`] at this time.
    Sleep { until_ms: u64 },
    /// Finish: every byte is applied; the stream holds `written` bytes; `closed` as the endpoint said.
    Done { written: u64, closed: bool },
    /// Finish with a typed failure. `status` is the HTTP status, or 0; `written` is what the refusal's
    /// body said the stream holds.
    Fail { fault: WFault, status: u16, held: Option<u64> },
}

// ---------------------------------------------------------------------------------------------
// Specs.
// ---------------------------------------------------------------------------------------------

pub open spec fn wf(s: WState) -> bool {
    &&& s.at <= s.end
    &&& !s.placed ==> (s.take && s.at == 0)
}

/// What a state asks the endpoint for.
pub open spec fn request_of(s: WState) -> WAction {
    if s.take {
        WAction::Take
    } else {
        WAction::Send { at: s.at, fence: s.fence }
    }
}

pub open spec fn text_no_stdin() -> Seq<u8> {
    seq![116u8, 104u8, 101u8, 32u8, 106u8, 111u8, 98u8, 32u8, 104u8, 97u8, 115u8, 32u8, 110u8, 111u8, 32u8, 115u8, 116u8, 100u8, 105u8, 110u8]
}

pub open spec fn text_gap() -> Seq<u8> {
    seq![103u8, 97u8, 112u8]
}

pub open spec fn text_hung_up() -> Seq<u8> {
    seq![116u8, 104u8, 101u8, 32u8, 116u8, 101u8, 114u8, 109u8, 105u8, 110u8, 97u8, 108u8, 32u8, 104u8, 117u8, 110u8, 103u8, 32u8, 117u8, 112u8]
}

pub open spec fn text_closed() -> Seq<u8> {
    seq![115u8, 116u8, 100u8, 105u8, 110u8, 32u8, 105u8, 115u8, 32u8, 99u8, 108u8, 111u8, 115u8, 101u8, 100u8]
}

pub open spec fn text_stale() -> Seq<u8> {
    seq![97u8, 110u8, 111u8, 116u8, 104u8, 101u8, 114u8, 32u8, 119u8, 114u8, 105u8, 116u8, 101u8, 114u8, 32u8, 104u8, 97u8, 115u8, 32u8, 116u8, 104u8, 101u8, 32u8, 106u8, 111u8, 98u8, 39u8, 115u8, 32u8, 115u8, 116u8, 100u8, 105u8, 110u8]
}

/// The class of a refusal's `error` text: exactly the five texts the endpoint writes.
pub open spec fn body_class(error: Seq<u8>) -> Body {
    if error == text_no_stdin() {
        Body::NoStdin
    } else if error == text_gap() {
        Body::Gap
    } else if error == text_hung_up() {
        Body::HungUp
    } else if error == text_closed() {
        Body::Closed
    } else if error == text_stale() {
        Body::Stale
    } else {
        Body::Unknown
    }
}

/// The failure a refused write ends with: the authority first, then the credential, the job, the stdin by
/// what the `409` body says, the size, the request. A `400` to a take is an endpoint that does not know it.
pub open spec fn wfault_of(status: int, auth: Authority, body: Body, take: bool) -> WFault {
    if auth is SandboxGone {
        WFault::SandboxGone
    } else if auth is SessionEnded {
        WFault::SessionEnded
    } else if status == 401 || status == 403 {
        WFault::Auth
    } else if status == 404 {
        WFault::JobGone
    } else if status == 409 {
        match body {
            Body::NoStdin => WFault::NoStdin,
            Body::Gap => WFault::Gap,
            Body::HungUp => WFault::HungUp,
            Body::Stale => WFault::Stale,
            _ => WFault::Closed,
        }
    } else if status == 413 {
        WFault::TooLarge
    } else if status == 400 {
        if take { WFault::NotOffered } else { WFault::Invalid }
    } else {
        WFault::Protocol
    }
}

pub open spec fn ev_status(ev: WEvent) -> int {
    match ev {
        WEvent::Answered { status, .. } => status as int,
        _ => 0,
    }
}

pub open spec fn ev_authority(ev: WEvent) -> Authority {
    match ev {
        WEvent::Answered { authority, .. } => authority,
        _ => Authority::NotAuthoritative,
    }
}

pub open spec fn ev_body(ev: WEvent) -> Body {
    match ev {
        WEvent::Answered { body, .. } => body,
        _ => Body::Unknown,
    }
}

pub open spec fn ev_written(ev: WEvent) -> Option<u64> {
    match ev {
        WEvent::Answered { written, .. } => written,
        _ => None,
    }
}

pub open spec fn ev_closed(ev: WEvent) -> bool {
    match ev {
        WEvent::Answered { closed, .. } => closed,
        _ => false,
    }
}

pub open spec fn ev_retry_after_s(ev: WEvent) -> int {
    match ev {
        WEvent::Answered { retry_after_s, .. } => retry_after_s as int,
        _ => 0,
    }
}

/// An answer that says the request was taken: a `2xx` that is not the backend's own refusal.
pub open spec fn ev_ok(ev: WEvent) -> bool {
    ev is Answered && ev_authority(ev) is NotAuthoritative && 200 <= ev_status(ev) && ev_status(ev) <= 299
}

/// An answer that says "not now": the four busy statuses, from no authority.
pub open spec fn ev_busy(ev: WEvent) -> bool {
    ev is Answered && ev_authority(ev) is NotAuthoritative
        && (ev_status(ev) == 429 || ev_status(ev) == 502 || ev_status(ev) == 503 || ev_status(ev) == 504)
}

pub open spec fn ev_fence(ev: WEvent) -> Option<u64> {
    match ev {
        WEvent::Answered { fence, .. } => fence,
        _ => None,
    }
}

/// An answer that grants a take: a `2xx` with a position and a fence, and room for the write after it.
pub open spec fn ev_grants(s: WState, ev: WEvent) -> bool {
    ev_ok(ev) && ev_written(ev) is Some && ev_fence(ev) is Some
        && (s.placed || ev_written(ev)->0 as int + s.end as int <= u64::MAX as int)
}

/// The stream position a `2xx` answer says is held, when it says one.
pub open spec fn ev_held(ev: WEvent) -> int {
    match ev_written(ev) {
        Some(w) => w as int,
        None => -1,
    }
}

pub open spec fn is_send(a: WAction) -> bool {
    a is Send
}

pub open spec fn is_take(a: WAction) -> bool {
    a is Take
}

pub open spec fn min_int(a: int, b: int) -> int {
    if a < b { a } else { b }
}

/// Nothing else is in flight: the write is in a phase that takes an answer.
pub open spec fn answered_in_flight(s: WState, ev: WEvent) -> bool {
    s.phase is Sending && ev is Answered
}

// --- the properties -------------------------------------------------------------------------

/// WP, position. A write that has taken (or need not) sends from the first byte not known to be applied:
/// `at` never moves back, never passes the write's end, and moves only to what a `2xx` answer said the
/// stream holds (so a retry never sends other bytes at a position, and no byte is skipped). A send always
/// names the held `at` and fence, and nothing is sent while the stream is still to be taken; a request after
/// a wait, a cut or a busy answer is the one before it.
pub open spec fn post_position(s: WState, ev: WEvent, now: u64, s2: WState, out: Seq<WAction>) -> bool {
    &&& !s.take ==> {
        &&& !s2.take && s2.placed == s.placed && s2.fence == s.fence && s2.end == s.end
        &&& s.at <= s2.at && s2.at <= s2.end
        &&& s2.at != s.at ==> (s.phase is Sending && ev_ok(ev) && ev_held(ev) > s.at as int
            && s2.at as int == min_int(ev_held(ev), s.end as int))
    }
    &&& forall|i: int| 0 <= i < out.len() && is_send(#[trigger] out[i]) ==> (!s2.take && out[i]->Send_at == s2.at
        && out[i]->Send_fence == s2.fence)
    &&& forall|i: int| 0 <= i < out.len() && is_take(#[trigger] out[i]) ==> s2.take
    &&& (s.phase is Waiting && ev is Tick && now >= s.until_ms) ==> (s2.phase is Sending && s2.at == s.at
        && s2.take == s.take && out == seq![request_of(s)])
    &&& (!s.take && s.phase is Sending && ev_ok(ev) && s.at < ev_held(ev) && ev_held(ev) < s.end as int) ==> (
        s2.phase is Sending && s2.at as int == ev_held(ev) && out == seq![request_of(s2)])
}

/// WT, the take. Until it is granted nothing moves; it is granted only by a `2xx` with a position and a
/// fence, and the write then goes on under that fence from the caller's position, or, when it had none,
/// from the take's `written`. Such an answer always grants (completeness); a `2xx` without one is an
/// endpoint that does not know `take`, and nothing is sent without the fence.
pub open spec fn post_take(s: WState, ev: WEvent, s2: WState, out: Seq<WAction>) -> bool {
    &&& (s.take && s2.take) ==> (s2.at == s.at && s2.end == s.end && s2.placed == s.placed && s2.fence == s.fence)
    &&& (s.take && !s2.take) ==> (s.phase is Sending && ev_grants(s, ev) && s2.placed && s2.fence == ev_fence(ev)
        && (s.placed ==> s2.at == s.at && s2.end == s.end)
        && (!s.placed ==> s2.at == ev_written(ev)->0 && s2.end as int == ev_written(ev)->0 as int + s.end as int)
        && out == seq![request_of(s2)])
    &&& (s.take && s.phase is Sending && ev_grants(s, ev)) ==> !s2.take
    &&& (s.take && s.phase is Sending && ev_ok(ev) && ev_fence(ev) is None) ==> (s2.phase is Done && out == seq![
        WAction::Fail { fault: WFault::NotOffered, status: ev_status(ev) as u16, held: None },
    ])
}

/// WD, done. A write is done exactly when a `2xx` answer says the stream holds every byte of it, and says so
/// with what the endpoint said. Done is final: a done write takes no event.
pub open spec fn post_done(s: WState, ev: WEvent, s2: WState, out: Seq<WAction>) -> bool {
    &&& forall|i: int| 0 <= i < out.len() && (#[trigger] out[i]) is Done ==> (s.phase is Sending && ev_ok(ev)
        && !s.take && ev_held(ev) >= s.end as int && out[i]->Done_written as int == ev_held(ev)
        && out[i]->Done_closed == ev_closed(ev))
    &&& (!s.take && s.phase is Sending && ev_ok(ev) && ev_held(ev) >= s.end as int) ==> (s2.phase is Done && out.len() == 1
        && out[0] is Done)
    &&& s.phase is Done ==> (s2 == s && out.len() == 0)
}

/// WC, classification, one table. The four busy statuses are waited on and never end a write; every other
/// refusal ends it with `wfault_of`, carrying the status and the `written` the answer gave.
pub open spec fn post_classify(s: WState, ev: WEvent, s2: WState, out: Seq<WAction>) -> bool {
    &&& (answered_in_flight(s, ev) && !ev_ok(ev) && !ev_busy(ev)) ==> (s2.phase is Done && out == seq![
        WAction::Fail {
            fault: wfault_of(ev_status(ev), ev_authority(ev), ev_body(ev), s.take),
            status: ev_status(ev) as u16,
            held: ev_written(ev),
        },
    ])
}

/// WB, busy. A busy answer or a cut (no answer) never ends a write or its take: it waits, then asks again,
/// with the wait of the handle's backoff (at most 30 s, at least 125 ms, at least the server's `Retry-After`
/// up to 30 s). A `2xx` that took no byte is a wait too, so the write never spins; one that says the stream
/// holds less than `at` is a protocol failure, and one that says nothing of its position is too.
pub open spec fn post_busy(s: WState, ev: WEvent, now: u64, s2: WState, out: Seq<WAction>) -> bool {
    &&& (s.phase is Sending && (ev is Broke || ev_busy(ev)
        || (!s.take && ev_ok(ev) && ev_held(ev) == s.at as int && s.at < s.end)))
        ==> (s2.phase is Waiting && s2.at == s.at && s2.take == s.take && s2.until_ms >= now
            && s2.until_ms as int <= now as int + crate::step::BACKOFF_CAP_MS as int
            && s2.until_ms as int >= min_int(now as int + min_int(1000 * ev_retry_after_s(ev), crate::step::BACKOFF_CAP_MS as int), u64::MAX as int)
            && out == seq![WAction::Sleep { until_ms: s2.until_ms }])
    &&& (!s.take && s.phase is Sending && ev_ok(ev) && ev_held(ev) < s.at as int) ==> (s2.phase is Done && out == seq![
        WAction::Fail { fault: WFault::Protocol, status: ev_status(ev) as u16, held: ev_written(ev) },
    ])
}

/// WL, the limit. A write of more than `WRITE_MAX` bytes is refused `TooLarge` before anything is sent (the
/// endpoint would refuse it, `413`, after the bytes crossed the wire); one of at most `WRITE_MAX` is sent from its
/// first position.
pub open spec fn post_limit(s: WState, ev: WEvent, s2: WState, out: Seq<WAction>) -> bool {
    &&& (s.phase is Idle && ev is Go && s.end as int - s.at as int > WRITE_MAX as int) ==> (s2.phase is Done
        && out == seq![WAction::Fail { fault: WFault::TooLarge, status: 0, held: None }])
    &&& (s.phase is Idle && ev is Go && s.end as int - s.at as int <= WRITE_MAX as int)
        ==> (s2.phase is Sending && s2.at == s.at && out == seq![request_of(s)])
}

/// WX, the caller stops. A write that is not done is ended by `Close` with `Cancelled`, in that one step.
pub open spec fn post_close(s: WState, ev: WEvent, s2: WState, out: Seq<WAction>) -> bool {
    (!(s.phase is Done) && ev is Close) ==> (s2.phase is Done && out == seq![
        WAction::Fail { fault: WFault::Cancelled, status: 0, held: None },
    ])
}

pub open spec fn wstep_post(s: WState, ev: WEvent, now: u64, s2: WState, out: Seq<WAction>) -> bool {
    &&& post_position(s, ev, now, s2, out)
    &&& post_take(s, ev, s2, out)
    &&& post_done(s, ev, s2, out)
    &&& post_classify(s, ev, s2, out)
    &&& post_busy(s, ev, now, s2, out)
    &&& post_close(s, ev, s2, out)
    &&& post_limit(s, ev, s2, out)
}

// ---------------------------------------------------------------------------------------------
// The body's text.
// ---------------------------------------------------------------------------------------------

/// What the `error` text of a refusal says: exactly one of five texts the endpoint writes, or `Unknown`.
pub fn body_of(error: &[u8]) -> (b: Body)
    ensures
        b == body_class(error@),
{
    let no_stdin: [u8; 20] = [116, 104, 101, 32, 106, 111, 98, 32, 104, 97, 115, 32, 110, 111, 32, 115, 116, 100, 105, 110];
    let gap: [u8; 3] = [103, 97, 112];
    let hung: [u8; 20] = [116, 104, 101, 32, 116, 101, 114, 109, 105, 110, 97, 108, 32, 104, 117, 110, 103, 32, 117, 112];
    let closed: [u8; 15] = [115, 116, 100, 105, 110, 32, 105, 115, 32, 99, 108, 111, 115, 101, 100];
    let stale: [u8; 34] = [97, 110, 111, 116, 104, 101, 114, 32, 119, 114, 105, 116, 101, 114, 32, 104, 97, 115, 32, 116, 104, 101, 32, 106, 111, 98, 39, 115, 32, 115, 116, 100, 105, 110];
    proof {
        assert(stale@ =~= text_stale());
        assert(no_stdin@ =~= text_no_stdin());
        assert(gap@ =~= text_gap());
        assert(hung@ =~= text_hung_up());
        assert(closed@ =~= text_closed());
    }
    if crate::same(error, &no_stdin) {
        if cfg!(feature = "mut_write_no_stdin_is_closed") { Body::Closed } else { Body::NoStdin }
    } else if crate::same(error, &gap) {
        Body::Gap
    } else if crate::same(error, &hung) {
        Body::HungUp
    } else if crate::same(error, &closed) {
        Body::Closed
    } else if crate::same(error, &stale) {
        Body::Stale
    } else {
        Body::Unknown
    }
}

// ---------------------------------------------------------------------------------------------
// The function.
// ---------------------------------------------------------------------------------------------

/// The write is over with `fault`.
fn fail(s: WState, fault: WFault, status: u16, written: Option<u64>) -> (r: (WState, Vec<WAction>))
    ensures
        r.0 == (WState { phase: WPhase::Done, ..s }),
        r.1@ == seq![WAction::Fail { fault, status, held: written }],
{
    let mut out = Vec::new();
    out.push(WAction::Fail { fault, status, held: written });
    (WState { phase: WPhase::Done, ..s }, out)
}

/// Wait, then send the same `at` again.
fn wait(s: WState, retry_after_s: u32, now: u64, draw: u32) -> (r: (WState, Vec<WAction>))
    ensures
        r.0 == (WState { phase: WPhase::Waiting, misses: r.0.misses, until_ms: r.0.until_ms, ..s }),
        r.0.until_ms >= now,
        r.0.until_ms as int <= now as int + crate::step::BACKOFF_CAP_MS as int,
        r.0.until_ms as int >= min_int(
            now as int + min_int(1000 * (retry_after_s as int), crate::step::BACKOFF_CAP_MS as int),
            u64::MAX as int,
        ),
        r.1@ == seq![WAction::Sleep { until_ms: r.0.until_ms }],
{
    let n = if s.misses == u32::MAX { s.misses } else { s.misses + 1 };
    let w = wait_ms(n, retry_after_s, draw);
    let until = until_of(now, w);
    let mut out = Vec::new();
    out.push(WAction::Sleep { until_ms: until });
    (WState { phase: WPhase::Waiting, misses: n, until_ms: until, ..s }, out)
}

/// Ask the endpoint: take the stream, or send `s.at`.
fn send(s: WState) -> (r: (WState, Vec<WAction>))
    ensures
        r.0 == (WState { phase: WPhase::Sending, ..s }),
        cfg!(feature = "mut_write_take_skipped") || r.1@ == seq![request_of(s)],
{
    let mut out = Vec::new();
    if s.take && !cfg!(feature = "mut_write_take_skipped") {
        out.push(WAction::Take);
    } else {
        out.push(WAction::Send { at: s.at, fence: s.fence });
    }
    (WState { phase: WPhase::Sending, ..s }, out)
}

/// A take's `2xx`.
fn taken(s: WState, status: u16, written: Option<u64>, given: Option<u64>) -> (r: (WState, Vec<WAction>))
    requires
        wf(s),
        s.take,
        s.phase is Sending,
    ensures
        wf(r.0),
        forall|ev: WEvent, now: u64|
            #![trigger wstep_post(s, ev, now, r.0, r.1@)]
            (ev_ok(ev) && ev_status(ev) == status as int && ev_written(ev) == written && ev_fence(ev) == given)
                ==> wstep_post(s, ev, now, r.0, r.1@),
{
    let fence = if cfg!(feature = "mut_write_take_without_fence") && given.is_none() { Some(0) } else { given };
    let (Some(w), Some(f)) = (written, fence) else {
        return fail(s, WFault::NotOffered, status, None);
    };
    let (at, end) = if s.placed || cfg!(feature = "mut_write_take_ignores_written") {
        (s.at, s.end)
    } else {
        match w.checked_add(s.end) {
            Some(end) => (w, end),
            None => return fail(s, WFault::Protocol, status, None),
        }
    };
    send(WState { at, end, take: false, placed: true, fence: Some(f), misses: 0, ..s })
}

/// A request in flight was answered.
#[allow(clippy::too_many_arguments)] // the answer's fields, as the event carries them
fn answered(
    s: WState,
    status: u16,
    retry_after_s: u32,
    authority: Authority,
    body: Body,
    written: Option<u64>,
    closed: bool,
    fence: Option<u64>,
    now: u64,
    draw: u32,
) -> (r: (WState, Vec<WAction>))
    requires
        wf(s),
        s.phase is Sending,
    ensures
        wf(r.0),
        wstep_post(s, WEvent::Answered { status, retry_after_s, authority, body, written, closed, fence }, now, r.0, r.1@),
{
    let c = classify(Op::Other, status, authority);
    match c {
        Class::Ok if s.take => taken(s, status, written, fence),
        Class::Ok => match written {
            None => fail(s, WFault::Protocol, status, None),
            Some(w) => {
                let landed = if cfg!(feature = "mut_write_done_early") { w >= s.at } else { w >= s.end };
                if landed {
                    let mut out = Vec::new();
                    out.push(WAction::Done { written: w, closed });
                    (WState { phase: WPhase::Done, at: s.end, misses: 0, ..s }, out)
                } else if w < s.at {
                    if cfg!(feature = "mut_write_backwards_taken") {
                        wait(WState { at: w, ..s }, retry_after_s, now, draw)
                    } else {
                        fail(s, WFault::Protocol, status, written)
                    }
                } else if w == s.at && !cfg!(feature = "mut_write_stall_spins") {
                    wait(s, retry_after_s, now, draw)
                } else {
                    let (t, out) = send(WState { at: w, misses: 0, ..s });
                    (t, out)
                }
            },
        },
        Class::Retry => {
            if cfg!(feature = "mut_write_busy_ends") && status == 429 {
                fail(s, WFault::Protocol, status, written)
            } else {
                wait(s, retry_after_s, now, draw)
            }
        },
        Class::Terminal(f) => {
            let fault = if matches!(f, Fault::SandboxGone) {
                WFault::SandboxGone
            } else if matches!(f, Fault::SessionEnded) {
                WFault::SessionEnded
            } else if matches!(f, Fault::Auth) {
                WFault::Auth
            } else if matches!(f, Fault::JobGone) {
                WFault::JobGone
            } else if status == 409 {
                match body {
                    Body::NoStdin => WFault::NoStdin,
                    Body::Gap => {
                        if cfg!(feature = "mut_write_gap_is_closed") { WFault::Closed } else { WFault::Gap }
                    },
                    Body::HungUp => WFault::HungUp,
                    Body::Stale => {
                        if cfg!(feature = "mut_write_stale_is_closed") { WFault::Closed } else { WFault::Stale }
                    },
                    _ => WFault::Closed,
                }
            } else if status == 413 {
                WFault::TooLarge
            } else if status == 400 {
                if s.take && !cfg!(feature = "mut_write_old_endpoint_invalid") {
                    WFault::NotOffered
                } else {
                    WFault::Invalid
                }
            } else {
                WFault::Protocol
            };
            fail(s, fault, status, written)
        },
    }
}

/// What a write decides for an event: the whole of it. `now` is the shell's clock and `draw` a uniform `u32`
/// for the wait's jitter.
pub fn wstep(s: WState, ev: WEvent, now: u64, draw: u32) -> (r: (WState, Vec<WAction>))
    requires
        wf(s),
    ensures
        wf(r.0),
        post_position(s, ev, now, r.0, r.1@),
        post_take(s, ev, r.0, r.1@),
        post_done(s, ev, r.0, r.1@),
        post_classify(s, ev, r.0, r.1@),
        post_busy(s, ev, now, r.0, r.1@),
        post_close(s, ev, r.0, r.1@),
        post_limit(s, ev, r.0, r.1@),
{
    if matches!(s.phase, WPhase::Done) {
        return (s, Vec::new());
    }
    if matches!(ev, WEvent::Close) && !cfg!(feature = "mut_write_close_ignored") {
        return fail(s, WFault::Cancelled, 0, None);
    }
    match s.phase {
        WPhase::Idle => {
            if matches!(ev, WEvent::Go) {
                let over = if cfg!(feature = "mut_write_limit_off_by_one") {
                    s.end - s.at >= WRITE_MAX
                } else {
                    s.end - s.at > WRITE_MAX
                };
                if over && !cfg!(feature = "mut_write_limit_unchecked") {
                    fail(s, WFault::TooLarge, 0, None)
                } else {
                    send(s)
                }
            } else {
                (s, Vec::new())
            }
        },
        WPhase::Sending => match ev {
            WEvent::Answered { status, retry_after_s, authority, body, written, closed, fence } => {
                answered(s, status, retry_after_s, authority, body, written, closed, fence, now, draw)
            },
            WEvent::Broke => {
                if cfg!(feature = "mut_write_cut_ends") {
                    fail(s, WFault::Protocol, 0, None)
                } else if cfg!(feature = "mut_write_cut_restarts") {
                    wait(WState { at: 0, ..s }, 0, now, draw)
                } else {
                    wait(s, 0, now, draw)
                }
            },
            _ => (s, Vec::new()),
        },
        WPhase::Waiting => {
            if matches!(ev, WEvent::Tick) {
                if now >= s.until_ms {
                    if cfg!(feature = "mut_write_wait_never_reopens") {
                        return (s, Vec::new());
                    }
                    if cfg!(feature = "mut_write_retry_skips") && s.at < s.end && s.placed {
                        send(WState { at: s.at + 1, ..s })
                    } else {
                        send(s)
                    }
                } else {
                    let mut out = Vec::new();
                    out.push(WAction::Sleep { until_ms: s.until_ms });
                    (s, out)
                }
            } else {
                (s, Vec::new())
            }
        },
        WPhase::Done => (s, Vec::new()),
    }
}

// ---------------------------------------------------------------------------------------------
// Progress.
// ---------------------------------------------------------------------------------------------

/// The ranking function of the progress lemma: the bytes still to land, three steps each, a take still to
/// be granted, and the phase.
pub open spec fn wrank(s: WState) -> int {
    let left = 3 * (s.end as int - s.at as int) + if s.take { 3int } else { 0int };
    match s.phase {
        WPhase::Done => 0,
        WPhase::Sending => left + 1,
        WPhase::Waiting => left + 2,
        WPhase::Idle => left + 3,
    }
}

/// Fairness: the endpoint is reachable and not busy. A wait ends, a take is granted, and a write is
/// answered `2xx` and takes at least one byte (or all of the write).
pub open spec fn wfair(s: WState, ev: WEvent, now: u64) -> bool {
    match s.phase {
        WPhase::Idle => ev is Go && s.end as int - s.at as int <= WRITE_MAX as int,
        WPhase::Waiting => ev is Tick && now >= s.until_ms,
        WPhase::Sending => if s.take {
            ev_grants(s, ev)
        } else {
            ev_ok(ev) && (ev_held(ev) > s.at as int || ev_held(ev) >= s.end as int)
        },
        WPhase::Done => false,
    }
}

/// WP-live (the liveness partner of the busy, cut and zero-byte waits, and of WT): once the endpoint stops
/// being busy (fairness `wfair`), every step lowers the rank and none fails, so a write that waited on a
/// `429`, a cut or a short write is done, and a take granted, within `wrank` fair steps.
pub proof fn lemma_write_progress(s: WState, ev: WEvent, now: u64, s2: WState, out: Seq<WAction>)
    requires
        wf(s),
        wfair(s, ev, now),
        wstep_post(s, ev, now, s2, out),
    ensures
        wrank(s2) < wrank(s),
        forall|i: int| 0 <= i < out.len() ==> !((#[trigger] out[i]) is Fail),
{
}

} // verus!

impl WState {
    /// A write of `len` bytes, not yet sent. At `at`: from that position of the stream, after a take when
    /// `take` (the writer does not know that no earlier write is on its way). With no `at` the take says
    /// where. `fence` is the handle's. `None` when the positions run past `u64`: no write has that shape.
    pub fn new(at: Option<u64>, len: u64, take: bool, fence: Option<u64>) -> Option<WState> {
        let from = at.unwrap_or(0);
        Some(WState {
            phase: WPhase::Idle,
            at: from,
            end: from.checked_add(len)?,
            misses: 0,
            until_ms: 0,
            take: take || at.is_none(),
            placed: at.is_some(),
            fence,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(at: u64, end: u64) -> WState {
        WState {
            phase: WPhase::Idle,
            at,
            end,
            misses: 0,
            until_ms: 0,
            take: false,
            placed: true,
            fence: None,
        }
    }

    fn ok(written: u64) -> WEvent {
        WEvent::Answered {
            status: 200,
            retry_after_s: 0,
            authority: Authority::NotAuthoritative,
            body: Body::Unknown,
            written: Some(written),
            closed: false,
            fence: None,
        }
    }

    #[test]
    fn a_write_that_lands_in_two_short_writes_sends_the_rest_from_what_the_endpoint_holds() {
        let (st, out) = wstep(s(10, 30), WEvent::Go, 0, 0);
        assert_eq!(
            out,
            vec![WAction::Send {
                at: 10,
                fence: None
            }]
        );
        let (st, out) = wstep(st, ok(20), 0, 0);
        assert_eq!(
            out,
            vec![WAction::Send {
                at: 20,
                fence: None
            }]
        );
        let (_, out) = wstep(st, ok(30), 0, 0);
        assert_eq!(
            out,
            vec![WAction::Done {
                written: 30,
                closed: false
            }]
        );
    }

    #[test]
    fn a_write_with_no_position_takes_the_stream_and_goes_on_from_there() {
        let st = WState {
            take: true,
            placed: false,
            ..s(0, 4)
        };
        let (st, out) = wstep(st, WEvent::Go, 0, 0);
        assert_eq!(out, vec![WAction::Take]);
        let mut given = ok(10);
        if let WEvent::Answered { fence, .. } = &mut given {
            *fence = Some(3);
        }
        let (st, out) = wstep(st, given, 0, 0);
        assert_eq!(
            out,
            vec![WAction::Send {
                at: 10,
                fence: Some(3)
            }]
        );
        assert_eq!(st.end, 14);
    }

    #[test]
    fn the_body_text_is_the_five_the_endpoint_writes() {
        assert_eq!(body_of(b"another writer has the job's stdin"), Body::Stale);
        assert_eq!(body_of(b"the job has no stdin"), Body::NoStdin);
        assert_eq!(body_of(b"gap"), Body::Gap);
        assert_eq!(body_of(b"the terminal hung up"), Body::HungUp);
        assert_eq!(body_of(b"stdin is closed"), Body::Closed);
        assert_eq!(body_of(b"gap "), Body::Unknown);
        assert_eq!(body_of(b""), Body::Unknown);
    }
}
