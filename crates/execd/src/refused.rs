//! What a job op refuses with: one typed value, rendered twice.
//!
//! The RPC answers `{"error": sentence}` (plus the members a refusal carries); a REST route answers
//! `{"error": {"code", "message", ...}}`. Both come from the variant, so a REST code never depends on
//! the RPC's wording: the sentence is the RPC's contract, the code is the REST contract, and this table
//! is the only place that pairs them. A refusal rides its RPC response as an extension
//! ([`Refused::resp`]), which a REST handler takes off ([`Refused::of`]) instead of reading the body.

use serde_json::{Value, json};

use crate::http::{self, Resp};

/// A job op that did not happen, and why.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// The table has no such job (or a `mark` names another incarnation).
    NoJob,
    /// The request's `mark` names another incarnation of the id (M1): nothing was done.
    MarkMismatch,
    BadId,
    BadPty,
    BadKey,
    /// `name` is not 1 to 64 characters of `[0-9a-z_-]`.
    BadName,
    /// A log cursor used with other filters than the query that gave it.
    CursorQuery,
    /// A log `query` that is not one: what is wrong with it, and where when that is certain, as a count of
    /// characters from 0.
    InvalidQuery {
        why: String,
        at: Option<usize>,
    },
    /// `retain_bytes` is outside what a job may keep.
    BadRetain {
        floor: u64,
        cap: u64,
    },
    /// `retain_bytes` does not fit beside the running jobs; `fits` is the most that would.
    RetainOver {
        fits: u64,
    },
    /// A running job of the scope already has the name.
    NameTaken,
    BadSignal,
    /// The `notify` grammar refused the token's target; the reason never quotes the token.
    BadNotify(String),
    /// A write's `data` is not base64 (the RPC's wire; a REST write sends raw bytes).
    BadData,
    NoEnd,
    KeyConflict,
    Exists,
    /// The write starts past the bytes written so far, and the bytes before it did not arrive in time.
    Gap {
        written: u64,
        fence: Option<u64>,
    },
    /// The job's stdin is closed (`written` is where it stopped).
    StdinClosed {
        written: u64,
        fence: Option<u64>,
    },
    /// The write's fence is below the stdin's: another writer has it now.
    StaleWriter {
        written: u64,
        fence: Option<u64>,
    },
    NoStdin,
    /// The terminal hung up; a write says how much of the stream landed, a resize has nothing to say.
    HungUp {
        written: Option<u64>,
        fence: Option<u64>,
    },
    NoTerminal,
    Ended,
    /// The terminal's keeper is not reading; a write says how much of the stream landed.
    Stalled {
        written: Option<u64>,
        fence: Option<u64>,
    },
    /// The job's row exists but its process is not spawned yet (a start in flight): nothing to signal.
    Starting,
    TooLarge,
    TooManyWrites,
    NoPty,
    /// No descriptor is left for one more program: another that ends gives its own back.
    Full,
    /// The disk is full; the sentence says for what.
    DiskFull(&'static str),
    /// A start that could not run, with the reason (no job is left behind).
    StartFailed(String),
    /// An answer that could not be written.
    Failed,
    /// Output that is held and the disk would not give back.
    Unreadable,
}

impl Refused {
    pub(crate) fn status(&self) -> u16 {
        match self {
            Self::NoJob => 404,
            Self::MarkMismatch => 409,
            Self::BadId
            | Self::BadPty
            | Self::BadKey
            | Self::BadName
            | Self::CursorQuery
            | Self::InvalidQuery { .. }
            | Self::BadRetain { .. }
            | Self::BadSignal
            | Self::BadNotify(_)
            | Self::BadData
            | Self::NoEnd => 400,
            Self::KeyConflict
            | Self::RetainOver { .. }
            | Self::NameTaken
            | Self::Exists
            | Self::Gap { .. }
            | Self::StdinClosed { .. }
            | Self::StaleWriter { .. }
            | Self::NoStdin
            | Self::HungUp { .. }
            | Self::NoTerminal
            | Self::Ended
            | Self::Starting => 409,
            Self::TooLarge => 413,
            Self::TooManyWrites => 429,
            Self::NoPty | Self::Full | Self::Stalled { .. } => 503,
            Self::DiskFull(_) => 507,
            Self::StartFailed(_) | Self::Failed | Self::Unreadable => 500,
        }
    }

    /// The REST error code (DESIGN.md "Jobs": the job error codes).
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::NoJob => "job_not_found",
            Self::MarkMismatch => "mark_mismatch",
            Self::BadId => "invalid_job_id",
            Self::BadPty => "invalid_pty",
            Self::BadKey => "invalid_idempotency_key",
            Self::BadName => "invalid_job_name",
            Self::CursorQuery => "cursor_query_mismatch",
            Self::InvalidQuery { .. } => "invalid_query",
            Self::BadRetain { .. } => "invalid_retain_bytes",
            Self::RetainOver { .. } => "retain_over_budget",
            Self::NameTaken => "name_taken",
            Self::BadSignal => "unsupported_signal",
            Self::BadNotify(_) => "invalid_notify",
            Self::BadData => "invalid_request",
            Self::NoEnd => "terminal_has_no_eof",
            Self::KeyConflict => "key_conflict",
            Self::Exists => "job_exists",
            Self::Gap { .. } => "gap",
            Self::StdinClosed { .. } => "stdin_closed",
            Self::StaleWriter { .. } => "stale_writer",
            Self::NoStdin => "no_stdin",
            Self::HungUp { .. } => "terminal_hung_up",
            Self::NoTerminal => "no_terminal",
            Self::Ended => "job_ended",
            Self::Stalled { .. } => "terminal_stalled",
            Self::Starting => "job_starting",
            Self::TooLarge => "too_large",
            Self::TooManyWrites => "too_many_writes",
            Self::NoPty => "no_terminal_free",
            Self::Full => "overloaded",
            Self::DiskFull(_) => "disk_full",
            Self::StartFailed(_) => "spawn_failed",
            Self::Failed | Self::Unreadable => "internal_error",
        }
    }

    /// The RPC's sentence: its `error` member, byte for byte.
    pub(crate) fn sentence(&self) -> String {
        match self {
            Self::NoJob => "no such job".into(),
            Self::MarkMismatch => "the job is not the incarnation named by `mark`".into(),
            Self::BadId => "bad job id: 1 to 64 characters of [0-9a-z_-]".into(),
            Self::BadPty => "pty: cols and rows are integers from 1 to 1024".into(),
            Self::BadKey => "bad idempotency key".into(),
            Self::BadName => "bad job name: 1 to 64 characters of [0-9a-z_-]".into(),
            Self::CursorQuery => {
                "the cursor was made by a different query: start again without it".into()
            }
            Self::InvalidQuery { why, .. } => why.clone(),
            Self::BadRetain { floor, cap } => {
                format!("retain_bytes: an integer from {floor} to {cap}")
            }
            Self::RetainOver { fits } => {
                format!("retain_bytes: the running jobs' output leaves room for at most {fits}")
            }
            Self::NameTaken => "a running job has the name".into(),
            Self::BadSignal => "unsupported signal".into(),
            Self::BadNotify(why) => format!("refused notify: {why}"),
            Self::BadData => "data is not base64".into(),
            Self::NoEnd => "a terminal has no end of input: write 0x04 (Ctrl-D)".into(),
            Self::KeyConflict => "the key was used for a different command or id".into(),
            Self::Exists => "the job exists".into(),
            Self::Gap { .. } => "gap".into(),
            Self::StdinClosed { .. } => "stdin is closed".into(),
            Self::StaleWriter { .. } => "a writer with a higher fence has the job's stdin".into(),
            Self::NoStdin => "the job has no stdin".into(),
            Self::HungUp { .. } => "the terminal hung up".into(),
            Self::NoTerminal => "the job has no terminal".into(),
            Self::Ended if cfg!(feature = "mut_refused_sentence_renamed") => {
                "the job is over".into()
            }
            Self::Ended => "the job has ended".into(),
            Self::Stalled { .. } => "the terminal's keeper is not reading".into(),
            Self::Starting => "the job has not started yet".into(),
            Self::TooLarge => "write too large".into(),
            Self::TooManyWrites => "too many writes waiting on this job".into(),
            Self::NoPty => "no pseudo-terminal is free".into(),
            Self::Full => {
                "too many programs are running: no file descriptor is free for one more".into()
            }
            Self::DiskFull(why) => (*why).into(),
            Self::StartFailed(why) => why.clone(),
            Self::Failed => "the answer could not be written".into(),
            Self::Unreadable => "cannot read the output".into(),
        }
    }

    /// The REST message: the sentence, but for a gap, whose one word is the RPC's and not a reader's.
    pub(crate) fn message(&self) -> String {
        match self {
            Self::Gap { .. } => "the write starts past the bytes written so far, and the bytes before it did not arrive in time".into(),
            other => other.sentence(),
        }
    }

    /// `Retry-After` seconds of a refusal that is "try again".
    pub(crate) fn retry_after(&self) -> Option<u32> {
        matches!(
            self,
            Self::TooManyWrites | Self::NoPty | Self::Full | Self::Starting | Self::Stalled { .. }
        )
        .then_some(1)
        .filter(|_| !cfg!(feature = "mut_retry_after_dropped"))
    }

    /// How much of the stream landed, for the refusals that say so.
    pub(crate) fn written(&self) -> Option<u64> {
        match self {
            Self::Gap { written, .. }
            | Self::StdinClosed { written, .. }
            | Self::StaleWriter { written, .. } => Some(*written),
            Self::HungUp { written, .. } | Self::Stalled { written, .. } => *written,
            _ => None,
        }
    }

    /// The stdin's fence, for the refusals that say `written`, once one was named.
    pub(crate) fn fence(&self) -> Option<u64> {
        match self {
            Self::Gap { fence, .. }
            | Self::StdinClosed { fence, .. }
            | Self::StaleWriter { fence, .. }
            | Self::HungUp { fence, .. }
            | Self::Stalled { fence, .. } => *fence,
            _ => None,
        }
    }

    /// Where in a `query` the mistake is, for the refusal that knows.
    pub(crate) fn at(&self) -> Option<usize> {
        match self {
            Self::InvalidQuery { at, .. } => *at,
            _ => None,
        }
    }

    /// The RPC's body.
    fn body(&self) -> Value {
        let mut body = self.members();
        if let Some(fence) = self.fence() {
            body["fence"] = json!(fence);
        }
        body
    }

    fn members(&self) -> Value {
        let error = self.sentence();
        match self {
            Self::Gap { written, .. } | Self::StaleWriter { written, .. } => {
                json!({ "written": written, "error": error })
            }
            Self::StdinClosed { written, .. } => {
                json!({ "written": written, "closed": true, "error": error })
            }
            Self::HungUp {
                written: Some(written),
                ..
            }
            | Self::Stalled {
                written: Some(written),
                ..
            } => {
                json!({ "error": error, "written": written })
            }
            Self::KeyConflict => json!({ "error": error, "code": "key_conflict" }),
            Self::CursorQuery | Self::InvalidQuery { at: None, .. } => {
                json!({ "error": error, "code": self.code() })
            }
            Self::InvalidQuery { at: Some(at), .. } => {
                json!({ "error": error, "code": self.code(), "at": at })
            }
            _ => json!({ "error": error }),
        }
    }

    /// The RPC's answer, carrying the refusal for a REST handler to take.
    pub(crate) fn resp(self) -> Resp {
        let mut r = http::json_response(self.status(), &self.body());
        r.extensions_mut().insert(self);
        r
    }

    /// The refusal an answer carries, if it is one.
    pub(crate) fn of(resp: &mut Resp) -> Option<Self> {
        resp.extensions_mut().remove::<Self>()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::http::Body;

    fn wire(r: Refused) -> (u16, String) {
        let resp = r.resp();
        let status = resp.status().as_u16();
        match resp.body() {
            Body::Full(Some(b)) => (status, String::from_utf8(b.to_vec()).unwrap()),
            _ => panic!("a refusal is a document"),
        }
    }

    /// The RPC's sentences are its contract, byte for byte: a client matches on them, and no REST code
    /// is read from one. Reword a sentence and this goes red (and no REST code moves: they are `code()`).
    #[test]
    fn the_rpc_wire_is_every_variants_sentence_and_members() {
        let table: Vec<(Refused, u16, &str)> = vec![
            (Refused::NoJob, 404, r#"{"error":"no such job"}"#),
            (
                Refused::MarkMismatch,
                409,
                r#"{"error":"the job is not the incarnation named by `mark`"}"#,
            ),
            (
                Refused::BadId,
                400,
                r#"{"error":"bad job id: 1 to 64 characters of [0-9a-z_-]"}"#,
            ),
            (
                Refused::BadPty,
                400,
                r#"{"error":"pty: cols and rows are integers from 1 to 1024"}"#,
            ),
            (Refused::BadKey, 400, r#"{"error":"bad idempotency key"}"#),
            (
                Refused::CursorQuery,
                400,
                r#"{"code":"cursor_query_mismatch","error":"the cursor was made by a different query: start again without it"}"#,
            ),
            (
                Refused::InvalidQuery {
                    why: "expected a value after `a:>` at character 4".into(),
                    at: Some(3),
                },
                400,
                r#"{"at":3,"code":"invalid_query","error":"expected a value after `a:>` at character 4"}"#,
            ),
            (
                Refused::BadName,
                400,
                r#"{"error":"bad job name: 1 to 64 characters of [0-9a-z_-]"}"#,
            ),
            (
                Refused::BadRetain {
                    floor: 8_388_608,
                    cap: 268_435_456,
                },
                400,
                r#"{"error":"retain_bytes: an integer from 8388608 to 268435456"}"#,
            ),
            (
                Refused::RetainOver { fits: 100 },
                409,
                r#"{"error":"retain_bytes: the running jobs' output leaves room for at most 100"}"#,
            ),
            (
                Refused::NameTaken,
                409,
                r#"{"error":"a running job has the name"}"#,
            ),
            (Refused::BadSignal, 400, r#"{"error":"unsupported signal"}"#),
            (
                Refused::BadNotify("url missing".into()),
                400,
                r#"{"error":"refused notify: url missing"}"#,
            ),
            (Refused::BadData, 400, r#"{"error":"data is not base64"}"#),
            (
                Refused::NoEnd,
                400,
                r#"{"error":"a terminal has no end of input: write 0x04 (Ctrl-D)"}"#,
            ),
            (
                Refused::KeyConflict,
                409,
                r#"{"code":"key_conflict","error":"the key was used for a different command or id"}"#,
            ),
            (Refused::Exists, 409, r#"{"error":"the job exists"}"#),
            (
                Refused::Gap {
                    written: 3,
                    fence: None,
                },
                409,
                r#"{"error":"gap","written":3}"#,
            ),
            (
                Refused::StdinClosed {
                    written: 3,
                    fence: None,
                },
                409,
                r#"{"closed":true,"error":"stdin is closed","written":3}"#,
            ),
            (
                Refused::Stalled {
                    written: Some(3),
                    fence: None,
                },
                503,
                r#"{"error":"the terminal's keeper is not reading","written":3}"#,
            ),
            (Refused::NoStdin, 409, r#"{"error":"the job has no stdin"}"#),
            (
                Refused::HungUp {
                    written: Some(3),
                    fence: None,
                },
                409,
                r#"{"error":"the terminal hung up","written":3}"#,
            ),
            (
                Refused::HungUp {
                    written: None,
                    fence: None,
                },
                409,
                r#"{"error":"the terminal hung up"}"#,
            ),
            (
                Refused::NoTerminal,
                409,
                r#"{"error":"the job has no terminal"}"#,
            ),
            (Refused::Ended, 409, r#"{"error":"the job has ended"}"#),
            (
                Refused::Starting,
                409,
                r#"{"error":"the job has not started yet"}"#,
            ),
            (Refused::TooLarge, 413, r#"{"error":"write too large"}"#),
            (
                Refused::TooManyWrites,
                429,
                r#"{"error":"too many writes waiting on this job"}"#,
            ),
            (
                Refused::NoPty,
                503,
                r#"{"error":"no pseudo-terminal is free"}"#,
            ),
            (
                Refused::Full,
                503,
                r#"{"error":"too many programs are running: no file descriptor is free for one more"}"#,
            ),
            (
                Refused::DiskFull("the disk is full"),
                507,
                r#"{"error":"the disk is full"}"#,
            ),
            (
                Refused::StartFailed("cannot start".into()),
                500,
                r#"{"error":"cannot start"}"#,
            ),
            (
                Refused::Failed,
                500,
                r#"{"error":"the answer could not be written"}"#,
            ),
            (
                Refused::Unreadable,
                500,
                r#"{"error":"cannot read the output"}"#,
            ),
        ];
        for (refused, status, body) in table {
            let what = format!("{refused:?}");
            assert_eq!(wire(refused), (status, body.to_string()), "{what}");
        }
    }

    /// A refusal rides its RPC answer as the variant; a REST handler takes it off, and its code is the
    /// variant's own, whatever the sentence says.
    #[test]
    fn the_answer_carries_the_variant_and_the_code_is_the_variants() {
        let mut r = Refused::Ended.resp();
        assert_eq!(Refused::of(&mut r), Some(Refused::Ended));
        assert_eq!(Refused::Ended.code(), "job_ended");
        assert_eq!(Refused::Ended.status(), 409);
    }
}
