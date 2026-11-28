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
    /// The stream position after the write's last byte. Never changes.
    pub end: u64,
    /// Sends that made no progress in a row (saturating); the wait grows with it.
    pub misses: u32,
    /// When a [`WPhase::Waiting`] ends, milliseconds on the shell's clock.
    pub until_ms: u64,
}

/// What the shell observed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WEvent {
    /// Send the first request.
    Go,
    /// The request was answered. `written` is what the answer's body says the stream holds (the `written`
    /// of a `200` or of a `409`), if it says; `closed` is the `200`'s `closed`; `body` is [`body_of`] of the
    /// refusal's `error` text.
    Answered {
        status: u16,
        retry_after_s: u32,
        authority: Authority,
        body: Body,
        written: Option<u64>,
        closed: bool,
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
    /// Send the write's data from stream position `at` to its end, with the caller's `eof`.
    Send { at: u64 },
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
    s.at <= s.end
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

/// The class of a refusal's `error` text: exactly the four texts the endpoint writes.
pub open spec fn body_class(error: Seq<u8>) -> Body {
    if error == text_no_stdin() {
        Body::NoStdin
    } else if error == text_gap() {
        Body::Gap
    } else if error == text_hung_up() {
        Body::HungUp
    } else if error == text_closed() {
        Body::Closed
    } else {
        Body::Unknown
    }
}

/// The failure a refused write ends with: the authority first, then the credential, the job, the stdin by
/// what the `409` body says, the size, the request.
pub open spec fn wfault_of(status: int, auth: Authority, body: Body) -> WFault {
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
            _ => WFault::Closed,
        }
    } else if status == 413 {
        WFault::TooLarge
    } else if status == 400 {
        WFault::Invalid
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

pub open spec fn min_int(a: int, b: int) -> int {
    if a < b { a } else { b }
}

/// Nothing else is in flight: the write is in a phase that takes an answer.
pub open spec fn answered_in_flight(s: WState, ev: WEvent) -> bool {
    s.phase is Sending && ev is Answered
}

// --- the properties -------------------------------------------------------------------------

/// WP, position. The next send starts at the first byte not known to be applied: `at` never moves back,
/// never passes the write's end, and moves only to what a `2xx` answer said the stream holds (so a retry
/// never sends other bytes at a position, and no byte is skipped). A send always names the held `at`; a
/// send after a wait, a cut or a busy answer names the same `at` as the one before it.
pub open spec fn post_position(s: WState, ev: WEvent, now: u64, s2: WState, out: Seq<WAction>) -> bool {
    &&& s2.end == s.end
    &&& s.at <= s2.at && s2.at <= s2.end
    &&& s2.at != s.at ==> (s.phase is Sending && ev_ok(ev) && ev_held(ev) > s.at as int
        && s2.at as int == min_int(ev_held(ev), s.end as int))
    &&& forall|i: int| 0 <= i < out.len() && is_send(#[trigger] out[i]) ==> out[i]->Send_at == s2.at
    &&& (s.phase is Waiting && ev is Tick && now >= s.until_ms) ==> (s2.phase is Sending && s2.at == s.at
        && out == seq![WAction::Send { at: s.at }])
    &&& (s.phase is Sending && ev_ok(ev) && s.at < ev_held(ev) && ev_held(ev) < s.end as int) ==> (s2.phase is Sending
        && s2.at as int == ev_held(ev) && out == seq![WAction::Send { at: s2.at }])
}

/// WD, done. A write is done exactly when a `2xx` answer says the stream holds every byte of it, and says so
/// with what the endpoint said. Done is final: a done write takes no event.
pub open spec fn post_done(s: WState, ev: WEvent, s2: WState, out: Seq<WAction>) -> bool {
    &&& forall|i: int| 0 <= i < out.len() && (#[trigger] out[i]) is Done ==> (s.phase is Sending && ev_ok(ev)
        && ev_held(ev) >= s.end as int && out[i]->Done_written as int == ev_held(ev)
        && out[i]->Done_closed == ev_closed(ev))
    &&& (s.phase is Sending && ev_ok(ev) && ev_held(ev) >= s.end as int) ==> (s2.phase is Done && out.len() == 1
        && out[0] is Done)
    &&& s.phase is Done ==> (s2 == s && out.len() == 0)
}

/// WC, classification, one table. The four busy statuses are waited on and never end a write; every other
/// refusal ends it with `wfault_of`, carrying the status and the `written` the answer gave.
pub open spec fn post_classify(s: WState, ev: WEvent, s2: WState, out: Seq<WAction>) -> bool {
    &&& (answered_in_flight(s, ev) && !ev_ok(ev) && !ev_busy(ev)) ==> (s2.phase is Done && out == seq![
        WAction::Fail {
            fault: wfault_of(ev_status(ev), ev_authority(ev), ev_body(ev)),
            status: ev_status(ev) as u16,
            held: ev_written(ev),
        },
    ])
}

/// WB, busy. A busy answer or a cut (no answer) never ends a write: it waits, then sends the same `at` again,
/// with the wait of the handle's backoff (at most 30 s, at least 125 ms, at least the server's `Retry-After`
/// up to 30 s). A `2xx` that took no byte is a wait too, so the write never spins; one that says the stream
/// holds less than `at` is a protocol failure, and one that says nothing of its position is too.
pub open spec fn post_busy(s: WState, ev: WEvent, now: u64, s2: WState, out: Seq<WAction>) -> bool {
    &&& (s.phase is Sending && (ev is Broke || ev_busy(ev) || (ev_ok(ev) && ev_held(ev) == s.at as int && s.at < s.end)))
        ==> (s2.phase is Waiting && s2.at == s.at && s2.until_ms >= now
            && s2.until_ms as int <= now as int + crate::step::BACKOFF_CAP_MS as int
            && s2.until_ms as int >= min_int(now as int + min_int(1000 * ev_retry_after_s(ev), crate::step::BACKOFF_CAP_MS as int), u64::MAX as int)
            && out == seq![WAction::Sleep { until_ms: s2.until_ms }])
    &&& (s.phase is Sending && ev_ok(ev) && ev_held(ev) < s.at as int) ==> (s2.phase is Done && out == seq![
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
        ==> (s2.phase is Sending && s2.at == s.at && out == seq![WAction::Send { at: s.at }])
}

/// WX, the caller stops. A write that is not done is ended by `Close` with `Cancelled`, in that one step.
pub open spec fn post_close(s: WState, ev: WEvent, s2: WState, out: Seq<WAction>) -> bool {
    (!(s.phase is Done) && ev is Close) ==> (s2.phase is Done && out == seq![
        WAction::Fail { fault: WFault::Cancelled, status: 0, held: None },
    ])
}

pub open spec fn wstep_post(s: WState, ev: WEvent, now: u64, s2: WState, out: Seq<WAction>) -> bool {
    &&& post_position(s, ev, now, s2, out)
    &&& post_done(s, ev, s2, out)
    &&& post_classify(s, ev, s2, out)
    &&& post_busy(s, ev, now, s2, out)
    &&& post_close(s, ev, s2, out)
    &&& post_limit(s, ev, s2, out)
}

// ---------------------------------------------------------------------------------------------
// The body's text.
// ---------------------------------------------------------------------------------------------

/// What the `error` text of a refusal says: exactly one of four texts the endpoint writes, or `Unknown`.
pub fn body_of(error: &[u8]) -> (b: Body)
    ensures
        b == body_class(error@),
{
    let no_stdin: [u8; 20] = [116, 104, 101, 32, 106, 111, 98, 32, 104, 97, 115, 32, 110, 111, 32, 115, 116, 100, 105, 110];
    let gap: [u8; 3] = [103, 97, 112];
    let hung: [u8; 20] = [116, 104, 101, 32, 116, 101, 114, 109, 105, 110, 97, 108, 32, 104, 117, 110, 103, 32, 117, 112];
    let closed: [u8; 15] = [115, 116, 100, 105, 110, 32, 105, 115, 32, 99, 108, 111, 115, 101, 100];
    proof {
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

/// Send `s.at`.
fn send(s: WState) -> (r: (WState, Vec<WAction>))
    ensures
        r.0 == (WState { phase: WPhase::Sending, ..s }),
        r.1@ == seq![WAction::Send { at: s.at }],
{
    let mut out = Vec::new();
    out.push(WAction::Send { at: s.at });
    (WState { phase: WPhase::Sending, ..s }, out)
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
    now: u64,
    draw: u32,
) -> (r: (WState, Vec<WAction>))
    requires
        wf(s),
        s.phase is Sending,
    ensures
        wf(r.0),
        post_position(s, WEvent::Answered { status, retry_after_s, authority, body, written, closed }, now, r.0, r.1@),
        post_done(s, WEvent::Answered { status, retry_after_s, authority, body, written, closed }, r.0, r.1@),
        post_classify(s, WEvent::Answered { status, retry_after_s, authority, body, written, closed }, r.0, r.1@),
        post_busy(s, WEvent::Answered { status, retry_after_s, authority, body, written, closed }, now, r.0, r.1@),
        post_close(s, WEvent::Answered { status, retry_after_s, authority, body, written, closed }, r.0, r.1@),
        post_limit(s, WEvent::Answered { status, retry_after_s, authority, body, written, closed }, r.0, r.1@),
{
    let c = classify(Op::Other, status, authority);
    match c {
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
                    _ => WFault::Closed,
                }
            } else if status == 413 {
                WFault::TooLarge
            } else if status == 400 {
                WFault::Invalid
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
            WEvent::Answered { status, retry_after_s, authority, body, written, closed } => {
                answered(s, status, retry_after_s, authority, body, written, closed, now, draw)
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
                    if cfg!(feature = "mut_write_retry_skips") && s.at < s.end {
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

/// The ranking function of the progress lemma: the bytes still to land, three steps each, and the phase.
pub open spec fn wrank(s: WState) -> int {
    match s.phase {
        WPhase::Done => 0,
        WPhase::Sending => 3 * (s.end as int - s.at as int) + 1,
        WPhase::Waiting => 3 * (s.end as int - s.at as int) + 2,
        WPhase::Idle => 3 * (s.end as int - s.at as int) + 3,
    }
}

/// Fairness: the endpoint is reachable and not busy. A wait ends, a request is answered `2xx` and takes at
/// least one byte (or all of the write).
pub open spec fn wfair(s: WState, ev: WEvent, now: u64) -> bool {
    match s.phase {
        WPhase::Idle => ev is Go && s.end as int - s.at as int <= WRITE_MAX as int,
        WPhase::Waiting => ev is Tick && now >= s.until_ms,
        WPhase::Sending => ev_ok(ev) && (ev_held(ev) > s.at as int || ev_held(ev) >= s.end as int),
        WPhase::Done => false,
    }
}

/// WP-live (the liveness partner of the busy, cut and zero-byte waits): once the endpoint stops being busy
/// (fairness `wfair`), every step lowers the rank and none fails, so a write that waited on a `429`, a cut or
/// a short write is done within `wrank` fair steps.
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
    /// A write of the stream positions `at` to `end`, not yet sent. `None` when `end` is before `at`: no
    /// write has that shape.
    pub fn new(at: u64, end: u64) -> Option<WState> {
        (at <= end).then_some(WState {
            phase: WPhase::Idle,
            at,
            end,
            misses: 0,
            until_ms: 0,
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
        }
    }

    #[test]
    fn a_write_that_lands_in_two_short_writes_sends_the_rest_from_what_the_endpoint_holds() {
        let (st, out) = wstep(s(10, 30), WEvent::Go, 0, 0);
        assert_eq!(out, vec![WAction::Send { at: 10 }]);
        let (st, out) = wstep(st, ok(20), 0, 0);
        assert_eq!(out, vec![WAction::Send { at: 20 }]);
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
    fn the_body_text_is_the_four_the_endpoint_writes() {
        assert_eq!(body_of(b"the job has no stdin"), Body::NoStdin);
        assert_eq!(body_of(b"gap"), Body::Gap);
        assert_eq!(body_of(b"the terminal hung up"), Body::HungUp);
        assert_eq!(body_of(b"stdin is closed"), Body::Closed);
        assert_eq!(body_of(b"gap "), Body::Unknown);
        assert_eq!(body_of(b""), Body::Unknown);
    }
}
