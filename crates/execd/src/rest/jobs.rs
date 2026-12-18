//! `POST /v1/jobs`. Not built yet: the body's members are checked (an unknown one is
//! `400 unknown_field`, the suite's proof that the route is REST and not the RPC's exec), then
//! `501 not_implemented`. Lane J replaces `serve`.

use serde::Deserialize;
use serde_json::Value;

use super::{ApiError, Call, Op, decode, read_body};
use crate::http::Resp;

/// The body's members, DESIGN.md "Jobs". Types are the lane's to check.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code, reason = "lane J types and uses them")]
struct Body {
    id: Option<Value>,
    command: Option<Value>,
    args: Option<Value>,
    cwd: Option<Value>,
    env: Option<Value>,
    label: Option<Value>,
    stdin_open: Option<Value>,
    pty: Option<Value>,
    hold: Option<Value>,
}

pub(crate) async fn serve(mut call: Call, op: Op) -> Resp {
    if op != Op::JobStart {
        return ApiError::not_implemented().into_resp();
    }
    let bytes = match read_body(&mut call).await {
        Ok(b) => b,
        Err(e) => return e.into_resp(),
    };
    match decode::<Body>(&bytes) {
        Ok(_) => ApiError::not_implemented().into_resp(),
        Err(e) => e.into_resp(),
    }
}
