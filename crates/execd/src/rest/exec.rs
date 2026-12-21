//! `POST /v1/exec`: the RPC's one-shot and stream (`crate::exec`), behind a strict body.
//!
//! The body's members are the RPC's fields with the RPC's rules (`env` through `parse_env`, `stdin`
//! base64, `timeout_ms` kills the group, the heartbeat from `Keepalive-Ping-Interval`). Everything
//! after the body is decoded is the RPC's code: the envelope with its early-committed `200`, the
//! stream's frames, the group kill on hang-up. What REST changes is the error shape (the request's
//! `rest` flag) and that a typo is `400 unknown_field`.

use serde::Deserialize;
use serde_json::Value;

use super::{ApiError, Call, Op, decode, read_body};
use crate::http::{Request, Resp, beat_of, parse_env};

/// The body's members, DESIGN.md "Exec".
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    command: String,
    #[serde(default)]
    args: Vec<String>,
    cwd: Option<String>,
    env: Option<Value>,
    timeout_ms: Option<u64>,
    stdin: Option<String>,
    #[serde(default)]
    stream: bool,
}

pub(crate) async fn serve(mut call: Call, _op: Op) -> Resp {
    let bytes = match read_body(&mut call).await {
        Ok(b) => b,
        Err(e) => return e.into_resp(),
    };
    let body: Body = match decode(&bytes) {
        Ok(b) => b,
        Err(e) => return e.into_resp(),
    };
    if body.stream && body.stdin.is_some() {
        return ApiError::invalid_request("stdin is for a one-shot exec, not a stream").into_resp();
    }
    let env_pairs = match body.env.as_ref().map(parse_env).transpose() {
        Ok(p) => p.unwrap_or_default(),
        Err(why) => {
            crate::log_info!("request kind=body status=400");
            return ApiError::invalid_request(why).into_resp();
        }
    };
    if let Some(observer) = &call.ctx.opts.observer {
        let headers: Vec<(String, String)> = call
            .parts
            .headers
            .iter()
            .map(|(n, v)| (n.as_str().to_string(), v.to_str().unwrap_or("").to_string()))
            .collect();
        let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        observer.request(&headers, &value);
    }
    drop(bytes);
    let req = Request {
        command: body.command,
        args: body.args,
        cwd: body.cwd,
        timeout_ms: body.timeout_ms,
        stdin: body.stdin,
        stream: body.stream.then_some(Value::Bool(true)),
        job: None,
        env: None,
        env_pairs,
        beat: beat_of(&call.parts.headers, call.ctx.opts.heartbeat),
        rest: true,
        hold: None,
        log_granted: false,
    };
    if body.stream {
        crate::exec::stream(&call.ctx, req)
    } else {
        crate::exec::envelope(&call.ctx, req).await
    }
}
