//! `POST /v1/exec`. Not built yet: the body's members are checked (an unknown one is
//! `400 unknown_field`, the suite's proof that the route is REST and not the RPC's exec), then
//! `501 not_implemented`. Lane E replaces `serve`.

use serde::Deserialize;
use serde_json::Value;

use super::{ApiError, Call, Op, decode, read_body};
use crate::http::Resp;

/// The body's members, DESIGN.md "Exec". Types are the lane's to check.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code, reason = "lane E types and uses them")]
struct Body {
    command: Option<Value>,
    args: Option<Value>,
    cwd: Option<Value>,
    env: Option<Value>,
    timeout_ms: Option<Value>,
    stdin: Option<Value>,
    stream: Option<Value>,
}

pub(crate) async fn serve(mut call: Call, _op: Op) -> Resp {
    let bytes = match read_body(&mut call).await {
        Ok(b) => b,
        Err(e) => return e.into_resp(),
    };
    match decode::<Body>(&bytes) {
        Ok(_) => ApiError::not_implemented().into_resp(),
        Err(e) => e.into_resp(),
    }
}
