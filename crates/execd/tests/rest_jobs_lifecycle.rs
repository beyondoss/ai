//! The life of a job over `/v1` (rows 3-6, 14-16 and the correctness rows K2, K3): start, held start,
//! idempotent start, list and get, stop, delete, wipe. Every case runs against the real binary, asserts the
//! effect on real processes (`/proc`, side-effect files), and runs the same thing through the RPC (`POST /`)
//! on the same server to compare the process effects and the resulting job state.
//!
//! The RPC answers every POST path today, so a `/v1/jobs` request is only REST's when the answer says
//! something the RPC never says. Every server here is made by [`start`], which first sends a start with a
//! field the REST route does not know: `400 unknown_field`.
//!
//! Answers the design leaves open are fixed here, so the design can name them:
//! - `POST /v1/jobs` answers `201`, held or not, and a replay answers `201` with the first answer's body;
//!   a held start's `Content-Type` is `application/x-ndjson`.
//! - `POST .../stop` and `DELETE /v1/jobs?scope=` answer `200 {"survivors":[{"id","pids"}]}`; `DELETE /v1/jobs/{id}`
//!   answers `204` and no body; stopping or deleting an ended job is a success.
//! - `DELETE /v1/jobs/{id}` of an id that is not there is `404 job_not_found` (the RPC's `remove` is silent).
//! - A `409 survivors` carries its list as `error.survivors`, inside the error object.
//! - `GET /v1/jobs` answers `{"jobs":[row,..][,"more":N]}` and `GET /v1/jobs/{id}` the row itself; the row is
//!   the RPC's `list` row, and a job the list leaves out (past the 512 ended rows) is still a `200`.
//! - A bad body (not JSON, a missing `command`, a wrong type, an env rule) is `400 invalid_request`;
//!   a spawn failure is `500 spawn_failed` and its message is the RPC's error sentence.
//! - A job row (`GET /v1/jobs`, `GET /v1/jobs/{id}`, the `PATCH` answer) is the RPC `list` row plus `notify`
//!   (`null` when none is set; DESIGN.md "Job response shapes"): `PATCH {"kept":true}` answers `200` with that row.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::http::Answer;
use support::points::Points;
use support::rest::{Rest, Stream, assert_error};

const BEARER: &str = "rest-jobs-life-bearer-Zt4";

struct Fix {
    execd: Execd,
    rest: Arc<Rest>,
}

async fn start() -> Fix {
    probe(Execd::start(&[], &[("EXECD_BEARER", BEARER)])).await
}

/// A server that cannot kill what a job leaves behind as root: execd runs as the test's own user with no
/// cgroup to make (so no `cgroup.kill`), and a job that runs its work through `sudo` leaves a root process
/// no signal of execd's reaches. The only way to make `survivors` non-empty without a stuck kernel thread.
async fn start_survivor() -> Fix {
    assert!(Execd::can_be_root(), "this test needs root or `sudo -n`");
    let uid = std::os::unix::fs::MetadataExt::uid(&std::fs::metadata("/proc/self").unwrap());
    let gid = std::os::unix::fs::MetadataExt::gid(&std::fs::metadata("/proc/self").unwrap());
    let wrap = format!(
        "mount --bind /sys/fs/cgroup /sys/fs/cgroup && mount -o remount,bind,ro /sys/fs/cgroup && exec setpriv --reuid={uid} --regid={gid} --init-groups \"$0\""
    );
    let execd = Execd::start_as_root_with(
        None,
        &["unshare", "-m", "sh", "-c", &wrap],
        &[],
        &[("EXECD_BEARER", BEARER)],
    );
    probe(execd).await
}

async fn probe(execd: Execd) -> Fix {
    let rest = Arc::new(Rest::new(execd.addr.into(), Some(BEARER)));
    // Only the REST route is strict about its fields.
    let a = rest
        .json(
            "POST",
            "/v1/jobs",
            &json!({ "id": "probe", "command": "true", "no_such_field": 1 }),
        )
        .await;
    assert_error(&a, 400, "unknown_field");
    Fix { execd, rest }
}

// ------------------------------------------------------------------ small helpers

fn enc(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// `path` with `?scope=` (left out for the default scope) and the extra query pairs.
fn url(path: &str, scope: &str, extra: &str) -> String {
    let mut q = Vec::new();
    if !scope.is_empty() {
        q.push(format!("scope={}", enc(scope)));
    }
    if !extra.is_empty() {
        q.push(extra.to_string());
    }
    if q.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{}", q.join("&"))
    }
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn unb64(v: &Value) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(
            v.as_str()
                .unwrap_or_else(|| panic!("a base64 string, got {v}")),
        )
        .unwrap()
}

/// A REST start body running `script` under `sh -c`.
fn job(id: &str, script: &str) -> Value {
    json!({ "id": id, "command": "sh", "args": ["-c", script] })
}

fn with(mut body: Value, extra: Value) -> Value {
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    body
}

/// The RPC's start of the same job.
fn rpc_start(scope: &str, id: &str, script: &str, extra: Value) -> Value {
    let mut j = json!({ "op": "start", "scope": scope, "id": id, "hold": false });
    for (k, v) in extra.as_object().unwrap() {
        j[k] = v.clone();
    }
    json!({ "command": "sh", "args": ["-c", script], "job": j })
}

fn gone(pid: i32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(_) => true,
        Ok(s) => s
            .rsplit(')')
            .next()
            .is_some_and(|r| r.trim_start().starts_with('Z')),
    }
}

/// The process group of `pid`, from `/proc`.
fn pgrp(pid: i64) -> Option<i64> {
    let s = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    s.rsplit(')')
        .next()?
        .split_whitespace()
        .nth(2)?
        .parse()
        .ok()
}

async fn until(what: &str, mut f: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !f().await {
        assert!(Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_gone(pid: i32, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !gone(pid) {
        assert!(
            Instant::now() < deadline,
            "{what}: process {pid} still runs"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn lines(path: &Path) -> usize {
    std::fs::read_to_string(path).map_or(0, |s| s.lines().count())
}

/// The started object's members: `started`, `mark`, `fenced`, and `extra`.
fn assert_started(v: &Value, extra: &[&str]) {
    let mut want: BTreeSet<&str> = ["started", "mark", "fenced"].into_iter().collect();
    want.extend(extra.iter().copied());
    let got: BTreeSet<&str> = v
        .as_object()
        .unwrap_or_else(|| panic!("an object, got {v}"))
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(got, want, "members of {v}");
    assert!(
        v["started"].as_i64().is_some_and(|p| p > 1),
        "started in {v}"
    );
    assert!(
        v["mark"].as_str().is_some_and(|m| !m.is_empty()),
        "mark in {v}"
    );
    assert!(v["fenced"].is_boolean(), "fenced in {v}");
}

/// An RPC `list` answer as REST shows it: the same rows, each with `"notify": null` (no test here sets one).
fn as_rest_rows(mut list: Value) -> Value {
    for row in list["jobs"].as_array_mut().unwrap() {
        row.as_object_mut()
            .unwrap()
            .insert("notify".into(), Value::Null);
    }
    list
}

/// The `200` answer of `PATCH {"kept":true}` is the job's row: exactly the RPC row, `kept` now true, `notify` null.
async fn assert_kept_row(f: &Fix, a: &Answer, scope: &str, id: &str) {
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert_json(a);
    let mut want = f.rpc_row(scope, id).await.unwrap();
    assert_eq!(want["kept"], true, "{id}: the RPC row says kept");
    want.as_object_mut()
        .unwrap()
        .insert("notify".into(), Value::Null);
    assert_eq!(a.json(), want, "{id}: the PATCH answer is the job row");
}

fn assert_json(a: &Answer) {
    let ct = a.header("content-type").unwrap_or("");
    assert!(ct.starts_with("application/json"), "Content-Type {ct:?}");
}

impl Fix {
    async fn post_job(&self, scope: &str, body: &Value, headers: &[(&str, &str)]) -> Answer {
        let mut h = vec![("Content-Type", "application/json")];
        h.extend_from_slice(headers);
        self.rest
            .call(
                "POST",
                &url("/v1/jobs", scope, ""),
                &h,
                body.to_string().as_bytes(),
            )
            .await
    }

    /// A start that must succeed; the started object.
    async fn started(&self, scope: &str, body: &Value) -> Value {
        let a = self.post_job(scope, body, &[]).await;
        assert_eq!(a.status, 201, "{}", String::from_utf8_lossy(&a.body));
        a.json()
    }

    async fn get(&self, path: &str) -> Answer {
        self.rest.call("GET", path, &[], b"").await
    }

    async fn row(&self, scope: &str, id: &str) -> Answer {
        self.get(&url(&format!("/v1/jobs/{id}"), scope, "")).await
    }

    async fn stop(&self, scope: &str, id: &str, body: &Value) -> Answer {
        self.rest
            .json(
                "POST",
                &url(&format!("/v1/jobs/{id}/stop"), scope, ""),
                body,
            )
            .await
    }

    async fn delete(&self, scope: &str, id: &str, extra: &str) -> Answer {
        self.rest
            .call(
                "DELETE",
                &url(&format!("/v1/jobs/{id}"), scope, extra),
                &[],
                b"",
            )
            .await
    }

    async fn rpc_job(&self, op: Value) -> Answer {
        self.rest
            .rpc(&json!({ "command": "true", "job": op }))
            .await
    }

    async fn rpc_ok(&self, op: Value) -> Value {
        let a = self.rpc_job(op).await;
        assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
        a.json()
    }

    async fn rpc_list(&self, scope: &str) -> Value {
        self.rpc_ok(json!({ "op": "list", "scope": scope })).await
    }

    async fn rpc_row(&self, scope: &str, id: &str) -> Option<Value> {
        self.rpc_list(scope).await["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|j| j["id"] == id)
            .cloned()
    }

    async fn rpc_ids(&self, scope: &str) -> Vec<String> {
        let mut v: Vec<String> = self.rpc_list(scope).await["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|j| j["id"].as_str().unwrap().to_string())
            .collect();
        v.sort();
        v
    }

    /// Wait (reading through the RPC) until the job's row says it ended; the row.
    async fn ended(&self, scope: &str, id: &str) -> Value {
        let mut last = Value::Null;
        until(&format!("job {id} ended"), async || {
            last = self.rpc_row(scope, id).await.unwrap_or(Value::Null);
            last["state"] == "ended"
        })
        .await;
        last
    }

    /// The job's REST row, which must exist.
    async fn row_json(&self, scope: &str, id: &str) -> Value {
        let r = self.row(scope, id).await;
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        r.json()
    }
}

/// A script that leaves a grandchild (`sleep`) in the job's group and writes its pid, then waits.
fn grandchild(pidfile: &Path) -> String {
    format!(
        "sleep 300 & echo $! > {}; echo ready; wait",
        pidfile.display()
    )
}

/// A script that ignores SIGTERM, writes `ready`, and waits: only a SIGKILL ends it.
fn stubborn(ready: &Path) -> String {
    format!(
        "trap '' TERM; echo ready > {}; while :; do sleep 0.05; done",
        ready.display()
    )
}

async fn read_until_stdout(s: &mut Stream, needle: &str) {
    let mut seen = Vec::new();
    loop {
        let f = s
            .next(Duration::from_secs(20))
            .await
            .expect("the stream ended");
        if let Some(b) = f.get("stdout") {
            seen.extend(unb64(b));
            if String::from_utf8_lossy(&seen).contains(needle) {
                return;
            }
        }
    }
}

async fn open_held(f: &Fix, scope: &str, body: &Value, headers: &[(&str, &str)]) -> Stream {
    let mut h = vec![("Content-Type", "application/json")];
    h.extend_from_slice(headers);
    f.rest
        .open(
            "POST",
            &url("/v1/jobs", scope, ""),
            &h,
            body.to_string().as_bytes(),
        )
        .await
}

async fn open_held_rpc(f: &Fix, body: &Value) -> Stream {
    f.rest
        .open(
            "POST",
            "/",
            &[("Content-Type", "application/json")],
            body.to_string().as_bytes(),
        )
        .await
}

// ------------------------------------------------------------------ row 3: start

/// row: 3
#[tokio::test]
async fn start_answers_201_with_the_started_object() {
    let f = start().await;
    let a = f.post_job("", &job("a1", "sleep 300"), &[]).await;
    assert_eq!(a.status, 201, "{}", String::from_utf8_lossy(&a.body));
    assert_json(&a);
    let v = a.json();
    assert_started(&v, &[]);
    // `started` is the job's process group, and that process runs.
    let pg = v["started"].as_i64().unwrap();
    assert!(!gone(pg as i32), "the job's leader runs");
    assert_eq!(
        pgrp(pg),
        Some(pg),
        "started is the leader's own process group"
    );
    // The mark is the incarnation `GET` and `list` name.
    let r = f.row_json("", "a1").await;
    assert_eq!(r["mark"], v["mark"]);
    assert_eq!(r["state"], "running");

    // The RPC's start has the same members.
    let p = f
        .rest
        .rpc(&rpc_start("", "a2", "sleep 300", json!({})))
        .await;
    assert_eq!(p.status, 200);
    assert_started(&p.json(), &[]);

    // stdin_open adds "stdin":true; a terminal adds "pty" and "stdin":true.
    let s = f
        .started("", &with(job("a3", "cat"), json!({ "stdin_open": true })))
        .await;
    assert_started(&s, &["stdin"]);
    assert_eq!(s["stdin"], true);
    let t = f
        .started(
            "",
            &with(
                job("a4", "sleep 300"),
                json!({ "pty": { "cols": 100, "rows": 30 } }),
            ),
        )
        .await;
    assert_started(&t, &["stdin", "pty"]);
    assert_eq!(t["stdin"], true);
    assert_eq!(t["pty"], json!({ "cols": 100, "rows": 30 }));
    let p = f
        .rest
        .rpc(&rpc_start(
            "",
            "a5",
            "sleep 300",
            json!({ "pty": { "cols": 100, "rows": 30 } }),
        ))
        .await;
    assert_eq!(p.json()["pty"], t["pty"]);
}

/// row: 3
#[tokio::test]
async fn a_job_id_is_one_to_64_characters_of_lowercase_digits_underscore_and_dash() {
    let f = start().await;
    let long = "a".repeat(65);
    for bad in [
        "",
        long.as_str(),
        "UPPER",
        "has space",
        "a/b",
        "a.b",
        "é",
        "a%b",
    ] {
        let a = f.post_job("", &job(bad, "touch ran"), &[]).await;
        assert_error(&a, 400, "invalid_job_id");
        let p = f.rest.rpc(&rpc_start("", bad, "true", json!({}))).await;
        assert_eq!(p.status, 400, "the RPC refuses {bad:?} too");
        assert!(
            p.json()["error"]
                .as_str()
                .is_some_and(|e| e.starts_with("bad job id")),
            "{:?}",
            p.json()
        );
    }
    // No id at all is an id that is not 1 to 64 characters.
    let a = f.post_job("", &json!({ "command": "true" }), &[]).await;
    assert_error(&a, 400, "invalid_job_id");
    // A number is not a string.
    let a = f
        .post_job("", &json!({ "id": 5, "command": "true" }), &[])
        .await;
    assert_error(&a, 400, "invalid_request");
    assert!(f.rpc_ids("").await.is_empty(), "nothing started");

    let max = "a".repeat(64);
    for good in [max.as_str(), "a-b_0", "0", "-", "_"] {
        let a = f.post_job("", &job(good, "true"), &[]).await;
        assert_eq!(
            a.status,
            201,
            "{good:?}: {}",
            String::from_utf8_lossy(&a.body)
        );
    }
    let mut want = vec![
        max.clone(),
        "-".into(),
        "0".into(),
        "_".into(),
        "a-b_0".into(),
    ];
    want.sort();
    assert_eq!(f.rpc_ids("").await, want);
}

/// row: 3
#[tokio::test]
async fn a_duplicate_id_in_a_scope_is_409_job_exists_and_the_first_job_stays() {
    let f = start().await;
    let dir = f.execd.dir.path();
    let first = f
        .started(
            "",
            &job(
                "dup",
                &format!("echo run >> {}/dup; sleep 300", dir.display()),
            ),
        )
        .await;
    // Running, ended and RPC-started jobs all hold their id.
    let a = f
        .post_job(
            "",
            &job("dup", &format!("echo again >> {}/dup", dir.display())),
            &[],
        )
        .await;
    assert_error(&a, 409, "job_exists");
    let p = f.rest.rpc(&rpc_start("", "dup", "true", json!({}))).await;
    assert_eq!(p.status, 409);
    assert_eq!(p.json(), json!({ "error": "the job exists" }));
    f.rest.rpc(&rpc_start("", "rpc1", "true", json!({}))).await;
    f.ended("", "rpc1").await;
    let a = f.post_job("", &job("rpc1", "true"), &[]).await;
    assert_error(&a, 409, "job_exists");
    f.started("", &job("rest1", "true")).await;
    f.ended("", "rest1").await;
    let p = f.rest.rpc(&rpc_start("", "rest1", "true", json!({}))).await;
    assert_eq!(
        p.status, 409,
        "an ended REST job holds its id against the RPC"
    );

    // The first job is the one still there, and ran once.
    let r = f.row_json("", "dup").await;
    assert_eq!(r["mark"], first["mark"]);
    assert_eq!(r["state"], "running");
    until("the first run", async || lines(&dir.join("dup")) >= 1).await;
    assert_eq!(std::fs::read_to_string(dir.join("dup")).unwrap(), "run\n");

    // The same id in another scope is another job.
    let other = f.started("other", &job("dup", "sleep 300")).await;
    assert_ne!(other["mark"], first["mark"]);
    assert_eq!(f.rpc_ids("other").await, vec!["dup".to_string()]);
    let p = f
        .rest
        .rpc(&rpc_start("third", "dup", "sleep 300", json!({})))
        .await;
    assert_eq!(p.status, 200, "the RPC starts the same id in a third scope");
}

/// row: 3
#[tokio::test]
async fn a_start_that_cannot_spawn_is_500_spawn_failed_and_leaves_no_job() {
    let f = start().await;
    let script = f.execd.dir.path().join("not-executable");
    std::fs::write(&script, "#!/bin/sh\necho hi\n").unwrap();
    std::fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o644)).unwrap();
    let cases = [
        json!({ "command": "no-such-program-xyz" }),
        json!({ "command": "true", "cwd": "/no/such/dir-xyz" }),
        json!({ "command": script.to_str().unwrap() }),
    ];
    for (i, mut body) in cases.into_iter().enumerate() {
        let id = format!("bad{i}");
        body["id"] = json!(id);
        let a = f.post_job("", &body, &[]).await;
        assert_error(&a, 500, "spawn_failed");
        // The message is the RPC's own sentence.
        let mut rb = body.clone();
        rb.as_object_mut().unwrap().remove("id");
        rb["job"] = json!({ "op": "start", "scope": "", "id": format!("rpc{i}"), "hold": false });
        let p = f.rest.rpc(&rb).await;
        assert_eq!(p.status, 500, "{:?}", p.json());
        assert_eq!(
            a.json()["error"]["message"],
            p.json()["error"],
            "the REST message is the RPC's error"
        );
        // Nothing is left behind, and the id is free.
        assert_eq!(f.row("", &id).await.status, 404);
        assert!(f.rpc_row("", &id).await.is_none());
        assert!(f.rpc_row("", &format!("rpc{i}")).await.is_none());
    }
    assert!(f.rpc_ids("").await.is_empty());
    let a = f.post_job("", &job("bad0", "true"), &[]).await;
    assert_eq!(a.status, 201, "the id of a failed spawn is free");
}

/// row: 3
#[tokio::test]
async fn a_job_outlives_the_connection_that_started_it() {
    let f = start().await;
    let dir = f.execd.dir.path();
    for (name, via_rest) in [("rest", true), ("rpc", false)] {
        let ticks = dir.join(format!("ticks-{name}"));
        let script = format!(
            "while :; do echo x >> {}; sleep 0.02; done",
            ticks.display()
        );
        if via_rest {
            f.started("", &job(name, &script)).await;
        } else {
            let p = f.rest.rpc(&rpc_start("", name, &script, json!({}))).await;
            assert_eq!(p.status, 200);
        }
        // The request is over (its connection closed). The job keeps writing, and is listed running.
        until("ticks", async || lines(&ticks) >= 3).await;
        let seen = lines(&ticks);
        until("more ticks", async || lines(&ticks) > seen + 2).await;
        assert_eq!(
            f.rpc_row("", name).await.unwrap()["state"],
            "running",
            "{name}"
        );
    }
    assert_eq!(f.row_json("", "rest").await["state"], "running");
}

/// row: 3
#[tokio::test]
async fn start_env_reaches_the_command_and_the_env_rules_refuse_before_anything_runs() {
    let f = start().await;
    let dir = f.execd.dir.path();
    let out = dir.join("env-out");
    f.started(
        "",
        &with(
            job(
                "e1",
                &format!("printf '%s:%s' \"$FOO\" \"$HOME\" > {}", out.display()),
            ),
            json!({ "env": { "FOO": "bar", "HOME": "/request-home" } }),
        ),
    )
    .await;
    f.ended("", "e1").await;
    assert_eq!(std::fs::read_to_string(&out).unwrap(), "bar:/request-home");

    let marker = dir.join("env-ran");
    let touch = format!("touch {}", marker.display());
    let many: serde_json::Map<String, Value> =
        (0..129).map(|i| (format!("V{i}"), json!("x"))).collect();
    let big: serde_json::Map<String, Value> = (0..5)
        .map(|i| (format!("V{i}"), json!("x".repeat(7000))))
        .collect();
    let long_name = "N".repeat(257);
    let cases: Vec<(&str, Value)> = vec![
        ("not an object", json!("A=1")),
        ("more than 128", Value::Object(many)),
        ("value not a string", json!({ "A": 1 })),
        ("name starts with a digit", json!({ "1A": "x" })),
        ("name has a space", json!({ "A B": "x" })),
        ("name over 256 bytes", json!({ long_name: "x" })),
        ("EXECD_ prefix", json!({ "EXECD_X": "1" })),
        ("NUL in a value", json!({ "A": "a\u{0}b" })),
        ("over 32768 bytes", Value::Object(big)),
    ];
    for (i, (what, env)) in cases.into_iter().enumerate() {
        let id = format!("env{i}");
        let a = f
            .post_job(
                "",
                &with(job(&id, &touch), json!({ "env": env.clone() })),
                &[],
            )
            .await;
        assert_error(&a, 400, "invalid_request");
        let mut rb = rpc_start("", &format!("r{id}"), &touch, json!({}));
        rb["env"] = env;
        let p = f.rest.rpc(&rb).await;
        assert_eq!(p.status, 400, "{what}: the RPC refuses too: {:?}", p.json());
        assert!(f.rpc_row("", &id).await.is_none(), "{what}: no job left");
    }
    assert!(!marker.exists(), "no refused start ran its command");
    assert_eq!(f.rpc_ids("").await, vec!["e1".to_string()]);
}

/// row: 3
#[tokio::test]
async fn start_refuses_a_bad_pty_a_bad_body_and_any_field_it_does_not_know() {
    let f = start().await;
    let marker = f.execd.dir.path().join("body-ran");
    let touch = format!("touch {}", marker.display());
    for (what, pty) in [
        ("zero cols", json!({ "cols": 0, "rows": 10 })),
        ("cols 1025", json!({ "cols": 1025, "rows": 10 })),
        ("not an object", json!("80x24")),
        ("a float", json!({ "cols": 1.5, "rows": 10 })),
        ("missing rows", json!({ "cols": 80 })),
    ] {
        let a = f
            .post_job(
                "",
                &with(job("p1", &touch), json!({ "pty": pty.clone() })),
                &[],
            )
            .await;
        assert_error(&a, 400, "invalid_pty");
        let p = f
            .rest
            .rpc(&rpc_start("", "p1", &touch, json!({ "pty": pty })))
            .await;
        assert_eq!(p.status, 400, "{what}");
        assert_eq!(
            p.json()["error"],
            "pty: cols and rows are integers from 1 to 1024"
        );
    }
    // Not JSON; JSON that is not an object; no command; a wrong type.
    let a = f
        .rest
        .call(
            "POST",
            "/v1/jobs",
            &[("Content-Type", "application/json")],
            b"{not json",
        )
        .await;
    assert_error(&a, 400, "invalid_request");
    let a = f
        .rest
        .call(
            "POST",
            "/v1/jobs",
            &[("Content-Type", "application/json")],
            b"[1]",
        )
        .await;
    assert_error(&a, 400, "invalid_request");
    let a = f.post_job("", &json!({ "id": "p2" }), &[]).await;
    assert_error(&a, 400, "invalid_request");
    let a = f
        .post_job("", &with(job("p3", &touch), json!({ "hold": "yes" })), &[])
        .await;
    assert_error(&a, 400, "invalid_request");
    let a = f
        .post_job("", &with(job("p4", &touch), json!({ "args": "-c" })), &[])
        .await;
    assert_error(&a, 400, "invalid_request");
    // Fields that belong to the RPC, or to another route, are not accepted: a typo never changes behaviour.
    for (field, value) in [
        ("timeout_ms", json!(1000)),
        ("stdin", json!("")),
        ("stream", json!(true)),
        ("scope", json!("s")),
        ("idempotency_key", json!("k")),
        ("job", json!({ "op": "list" })),
        ("hold ", json!(true)),
    ] {
        let a = f
            .post_job("", &with(job("p5", &touch), json!({ field: value })), &[])
            .await;
        assert_error(&a, 400, "unknown_field");
    }
    assert!(!marker.exists(), "nothing ran");
    assert!(f.rpc_ids("").await.is_empty());
}

/// row: 3
#[tokio::test]
async fn the_scope_query_names_the_job_namespace_and_the_rpc_sees_the_same_scopes() {
    let f = start().await;
    let a = f.started("ws", &job("j", "sleep 300")).await;
    assert_started(&a, &[]);
    assert_eq!(f.rpc_ids("ws").await, vec!["j".to_string()]);
    assert!(f.rpc_ids("").await.is_empty(), "not in the default scope");
    assert_eq!(f.row("ws", "j").await.status, 200);
    assert_error(&f.row("", "j").await, 404, "job_not_found");
    assert_error(&f.row("other", "j").await, 404, "job_not_found");
    // An RPC-started job in a scope is found through the query.
    let p = f
        .rest
        .rpc(&rpc_start("rs", "k", "sleep 300", json!({})))
        .await;
    assert_eq!(p.status, 200);
    let r = f.row("rs", "k").await;
    assert_eq!(r.status, 200);
    assert_eq!(r.json()["mark"], p.json()["mark"]);
    // The query is percent-decoded: the scope is opaque text.
    f.started("team a/b", &job("t", "sleep 300")).await;
    assert_eq!(f.rpc_ids("team a/b").await, vec!["t".to_string()]);
    // The default scope is the empty one, written or not.
    f.started("", &job("d", "sleep 300")).await;
    let w = f.get("/v1/jobs?scope=").await;
    assert_eq!(w.status, 200);
    let wj = w.json();
    let ids: Vec<&str> = wj["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|j| j["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["d"]);
}

/// A named start says its name and which run it is, held or not, and so does its row. Every answer here is also
/// checked against `openapi.json` (`support/contract.rs`), which allows no member it does not list.
#[tokio::test]
async fn a_named_job_says_its_name_and_its_run() {
    let f = start().await;
    let named = |id: &str| with(job(id, "true"), json!({ "name": "web" }));
    let mut runs = Vec::new();
    let first = f.started("", &named("n1")).await;
    runs.push(first["run"].as_u64().unwrap());
    assert_eq!(first["name"], "web");
    f.ended("", "n1").await;
    let row = f.row_json("", "n1").await;
    assert_eq!((&row["name"], &row["run"]), (&first["name"], &first["run"]));
    let list = f.get("/v1/jobs").await.json();
    assert_eq!(list["jobs"][0]["run"], first["run"], "{list}");
    let mut held = open_held(&f, "", &with(named("n2"), json!({ "hold": true })), &[]).await;
    let frame = held.next(Duration::from_secs(10)).await.unwrap();
    assert_eq!(frame["name"], "web", "{frame}");
    runs.push(frame["run"].as_u64().unwrap());
    held.rest().await;
    assert!(runs[0] < runs[1], "{runs:?}");
}

// ------------------------------------------------------------------ row 4: hold

/// row: 4
#[tokio::test]
async fn a_held_start_streams_the_started_object_first_then_the_job_frames() {
    let f = start().await;
    let mut s = open_held(
        &f,
        "",
        &with(job("h1", "printf hello; exit 3"), json!({ "hold": true })),
        &[],
    )
    .await;
    assert_eq!(s.status, 201);
    let ct = s.header("content-type").unwrap_or("");
    assert!(ct.starts_with("application/x-ndjson"), "{ct}");
    let first = s.next(Duration::from_secs(20)).await.unwrap();
    assert_started(&first, &[]);
    let mut frames = s.rest().await;
    // The final frame says how it ended, and when.
    let last = frames.pop().unwrap();
    assert_eq!(last["exit_code"], 3);
    assert!(last["ended"].as_i64().is_some_and(|t| t > 0), "{last}");
    assert_eq!(last.as_object().unwrap().len(), 2, "{last}");
    assert_eq!(frames, vec![json!({ "stdout": b64(b"hello") })]);
    // The job is in the table with its mark.
    let r = f.row_json("", "h1").await;
    assert_eq!(r["mark"], first["mark"]);

    // The RPC's held start streams the same frames.
    let mut p = open_held_rpc(
        &f,
        &rpc_start("", "h2", "printf hello; exit 3", json!({ "hold": true })),
    )
    .await;
    assert_eq!(p.status, 200);
    let pfirst = p.next(Duration::from_secs(20)).await.unwrap();
    assert_started(&pfirst, &[]);
    let mut pframes = p.rest().await;
    let plast = pframes.pop().unwrap();
    assert_eq!(plast["exit_code"], 3);
    assert_eq!(pframes, frames);
}

/// The hang-up case through the REST route or the RPC: (leader alive?, grandchild alive?, the row).
async fn hangup_unvouched(f: &Fix, via_rest: bool, id: &str) -> Value {
    let pidfile = f.execd.dir.path().join(format!("pid-{id}"));
    let script = grandchild(&pidfile);
    let mut s = if via_rest {
        open_held(f, "", &with(job(id, &script), json!({ "hold": true })), &[]).await
    } else {
        open_held_rpc(f, &rpc_start("", id, &script, json!({ "hold": true }))).await
    };
    let first = s.next(Duration::from_secs(20)).await.unwrap();
    assert_started(&first, &[]);
    read_until_stdout(&mut s, "ready").await;
    let gc = support::number_in::<i32>(&pidfile).await;
    assert!(!gone(gc));
    drop(s);
    wait_gone(gc, id).await;
    wait_gone(first["started"].as_i64().unwrap() as i32, id).await;
    f.ended("", id).await
}

/// row: 4
#[tokio::test]
async fn hanging_up_a_held_start_kills_the_whole_group() {
    let f = start().await;
    let r = hangup_unvouched(&f, true, "k1").await;
    let p = hangup_unvouched(&f, false, "k2").await;
    // Killed by SIGKILL, as the RPC's is; and still in the table, ended.
    assert_eq!(r["signal"], 9, "{r}");
    assert_eq!(r["code"], 137, "{r}");
    assert_eq!(p["signal"], r["signal"]);
    assert_eq!(p["code"], r["code"]);
    assert_eq!(f.row_json("", "k1").await["state"], "ended");
}

/// row: 4
#[tokio::test]
async fn keeping_a_held_job_first_means_the_hang_up_kills_nothing() {
    let f = start().await;
    for (name, via_rest) in [("rest", true), ("rpc", false)] {
        let pidfile = f.execd.dir.path().join(format!("kept-{name}"));
        let script = grandchild(&pidfile);
        let kept = format!("kept-{name}");
        let mut s = if via_rest {
            open_held(
                &f,
                "",
                &with(job(&kept, &script), json!({ "hold": true })),
                &[],
            )
            .await
        } else {
            open_held_rpc(&f, &rpc_start("", &kept, &script, json!({ "hold": true }))).await
        };
        let first = s.next(Duration::from_secs(20)).await.unwrap();
        read_until_stdout(&mut s, "ready").await;
        let gc = support::number_in::<i32>(&pidfile).await;
        if via_rest {
            let k = f
                .rest
                .json(
                    "PATCH",
                    &format!("/v1/jobs/{kept}"),
                    &json!({ "kept": true }),
                )
                .await;
            assert_kept_row(&f, &k, "", &kept).await;
        } else {
            f.rpc_ok(json!({ "op": "keep", "scope": "", "id": kept }))
                .await;
        }
        drop(s);

        // A held job that is not kept, hung up after the kept one, dies: the server has seen both hang-ups.
        let sentinel = format!("sentinel-{name}");
        let spid = f.execd.dir.path().join(&sentinel);
        let mut t = open_held(
            &f,
            "",
            &with(job(&sentinel, &grandchild(&spid)), json!({ "hold": true })),
            &[],
        )
        .await;
        t.next(Duration::from_secs(20)).await.unwrap();
        read_until_stdout(&mut t, "ready").await;
        let sgc = support::number_in::<i32>(&spid).await;
        drop(t);
        wait_gone(sgc, "the un-kept sentinel").await;

        assert!(!gone(gc), "{name}: the kept job's grandchild runs");
        assert!(
            !gone(first["started"].as_i64().unwrap() as i32),
            "{name}: its leader runs"
        );
        let row = f.rpc_row("", &kept).await.unwrap();
        assert_eq!(row["state"], "running", "{name}");
        assert_eq!(row["kept"], true, "{name}");
    }
}

// ------------------------------------------------------------------ row 5: Idempotency-Key

/// row: 5
#[tokio::test]
async fn a_replayed_start_returns_the_same_mark_and_spawns_nothing() {
    let f = start().await;
    let dir = f.execd.dir.path();
    let runs = dir.join("runs");
    let script = format!("echo run >> {}; sleep 300", runs.display());
    let body = job("i1", &script);
    let key = [("Idempotency-Key", "deploy-1")];
    let first = f.post_job("", &body, &key).await;
    assert_eq!(
        first.status,
        201,
        "{}",
        String::from_utf8_lossy(&first.body)
    );
    assert_started(&first.json(), &["key"]);
    assert_eq!(first.json()["key"], "deploy-1");
    let again = f.post_job("", &body, &key).await;
    assert_eq!(again.status, 201);
    assert_eq!(again.json(), first.json(), "the same answer, mark included");
    // The RPC, with the same key, replays the REST job: one table, one key space.
    let p = f
        .rest
        .rpc(&rpc_start(
            "",
            "i1",
            &script,
            json!({ "idempotency_key": "deploy-1" }),
        ))
        .await;
    assert_eq!(p.status, 200);
    assert_eq!(p.json(), first.json());
    // And a REST replay of an RPC-keyed start.
    let p = f
        .rest
        .rpc(&rpc_start(
            "",
            "i2",
            &script,
            json!({ "idempotency_key": "from-rpc" }),
        ))
        .await;
    assert_eq!(p.status, 200);
    let r = f
        .post_job("", &job("i2", &script), &[("Idempotency-Key", "from-rpc")])
        .await;
    assert_eq!(r.status, 201);
    assert_eq!(r.json(), p.json());

    // Two jobs ran, once each; a sentinel proves nothing is still starting.
    let done = dir.join("sentinel");
    f.started(
        "",
        &job("sentinel", &format!("echo s >> {}", done.display())),
    )
    .await;
    until("sentinel", async || lines(&done) == 1).await;
    until("both first runs", async || lines(&runs) >= 2).await;
    assert_eq!(lines(&runs), 2, "one spawn per key");
    assert_eq!(
        f.rpc_ids("").await,
        vec!["i1".to_string(), "i2".to_string(), "sentinel".to_string()]
    );
}

/// row: 5
#[tokio::test]
async fn the_same_key_for_another_command_or_id_is_409_key_conflict_and_spawns_nothing() {
    let f = start().await;
    let dir = f.execd.dir.path();
    let runs = dir.join("runs");
    let script = format!("echo run >> {}; sleep 300", runs.display());
    let base = with(
        job("c1", &script),
        json!({ "env": { "A": "1", "B": "2" }, "cwd": "/" }),
    );
    let key = [("Idempotency-Key", "k")];
    let first = f.post_job("", &base, &key).await;
    assert_eq!(
        first.status,
        201,
        "{}",
        String::from_utf8_lossy(&first.body)
    );

    // Order of the env, the label and the pty are not part of what was asked.
    let same_env = with(
        base.clone(),
        json!({ "env": { "B": "2", "A": "1" }, "label": "other" }),
    );
    let r = f.post_job("", &same_env, &key).await;
    assert_eq!(r.status, 201, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(r.json()["mark"], first.json()["mark"]);

    // Every other field is.
    let mut other_script = base.clone();
    other_script["args"] = json!(["-c", format!("{script}; echo more")]);
    let variants = [
        ("command", with(base.clone(), json!({ "command": "bash" }))),
        ("args", other_script),
        ("cwd", with(base.clone(), json!({ "cwd": "/tmp" }))),
        (
            "env",
            with(base.clone(), json!({ "env": { "A": "1", "B": "3" } })),
        ),
        (
            "stdin_open",
            with(base.clone(), json!({ "stdin_open": true })),
        ),
        ("hold", with(base.clone(), json!({ "hold": true }))),
        ("id", with(base.clone(), json!({ "id": "c2" }))),
    ];
    for (what, body) in variants {
        let a = f.post_job("", &body, &key).await;
        assert_error(&a, 409, "key_conflict");
        // The RPC says the same, with its code member.
        let mut rb = rpc_start(
            "",
            body["id"].as_str().unwrap(),
            "x",
            json!({ "idempotency_key": "k" }),
        );
        rb["command"] = body["command"].clone();
        rb["args"] = body["args"].clone();
        rb["cwd"] = body["cwd"].clone();
        rb["env"] = body["env"].clone();
        rb["job"]["hold"] = body.get("hold").cloned().unwrap_or(json!(false));
        rb["job"]["stdin_open"] = body.get("stdin_open").cloned().unwrap_or(json!(false));
        let p = f.rest.rpc(&rb).await;
        assert_eq!(p.status, 409, "{what}: {:?}", p.json());
        assert_eq!(p.json()["code"], "key_conflict", "{what}");
    }
    until("first run", async || lines(&runs) >= 1).await;
    let done = dir.join("sentinel");
    f.started(
        "",
        &job("sentinel", &format!("echo s >> {}", done.display())),
    )
    .await;
    until("sentinel", async || lines(&done) == 1).await;
    assert_eq!(lines(&runs), 1, "no conflict spawned");
    assert_eq!(
        f.rpc_ids("").await,
        vec!["c1".to_string(), "sentinel".to_string()]
    );
}

/// row: 5
#[tokio::test]
async fn an_idempotency_key_is_one_to_128_characters_of_alnum_dot_underscore_colon_dash() {
    let f = start().await;
    let long = "k".repeat(129);
    for bad in ["", long.as_str(), "a b", "a/b", "é", "a,b", "a=b", "a;b"] {
        let a = f
            .post_job("", &job("kk", "touch ran"), &[("Idempotency-Key", bad)])
            .await;
        assert_error(&a, 400, "invalid_idempotency_key");
        let p = f
            .rest
            .rpc(&rpc_start(
                "",
                "kk",
                "true",
                json!({ "idempotency_key": bad }),
            ))
            .await;
        assert_eq!(p.status, 400, "the RPC refuses {bad:?} too");
        assert_eq!(p.json()["error"], "bad idempotency key");
    }
    assert!(
        f.rpc_ids("").await.is_empty(),
        "no refused key started a job"
    );
    assert!(!f.execd.dir.path().join("ran").exists());
    let max = "k".repeat(128);
    for (i, good) in [max.as_str(), "A.b_c:d-9", "0"].into_iter().enumerate() {
        let a = f
            .post_job(
                "",
                &job(&format!("g{i}"), "true"),
                &[("Idempotency-Key", good)],
            )
            .await;
        assert_eq!(
            a.status,
            201,
            "{good:?}: {}",
            String::from_utf8_lossy(&a.body)
        );
        assert_eq!(a.json()["key"], good);
    }
}

/// row: 5
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_starts_with_one_key_spawn_once() {
    let f = Arc::new(start().await);
    let dir = f.execd.dir.path().to_path_buf();
    for (name, rest_share) in [("all-rest", 8usize), ("mixed", 4), ("all-rpc", 0)] {
        let runs = dir.join(format!("runs-{name}"));
        let script = format!("echo run >> {}; sleep 300", runs.display());
        let mut set = tokio::task::JoinSet::new();
        for n in 0..8usize {
            let f = f.clone();
            let script = script.clone();
            let id = format!("cc-{name}");
            let key = format!("same-{name}");
            set.spawn(async move {
                if n < rest_share {
                    let a = f
                        .post_job("", &job(&id, &script), &[("Idempotency-Key", &key)])
                        .await;
                    (true, a.status, a.json())
                } else {
                    let a = f
                        .rest
                        .rpc(&rpc_start(
                            "",
                            &id,
                            &script,
                            json!({ "idempotency_key": key }),
                        ))
                        .await;
                    (false, a.status, a.json())
                }
            });
        }
        let mut answers = Vec::new();
        while let Some(r) = set.join_next().await {
            answers.push(r.unwrap());
        }
        // REST answers a start and every replay `201`; the RPC answers its own `200`.
        for (rest, status, body) in &answers {
            assert_eq!(
                *status,
                if *rest { 201 } else { 200 },
                "{name}: {} answered {status} {body}",
                if *rest { "REST" } else { "the RPC" }
            );
            assert_eq!(
                body, &answers[0].2,
                "{name}: every answer is the first job's"
            );
        }
        let rest_n = answers.iter().filter(|(rest, _, _)| *rest).count();
        assert_eq!(rest_n, rest_share, "{name}");
        until("the run", async || lines(&runs) >= 1).await;
        let done = dir.join(format!("done-{name}"));
        f.started(
            "",
            &job(
                &format!("s-{name}"),
                &format!("echo s >> {}", done.display()),
            ),
        )
        .await;
        until("sentinel", async || lines(&done) == 1).await;
        assert_eq!(lines(&runs), 1, "{name}: one spawn");
    }
}

/// row: 5
#[tokio::test]
async fn a_held_replay_streams_from_offset_zero() {
    let f = start().await;
    let dir = f.execd.dir.path();
    let go = dir.join("go");
    let runs = dir.join("runs");
    let script = format!(
        "echo run >> {}; printf one; while [ ! -e {} ]; do sleep 0.02; done; printf two",
        runs.display(),
        go.display()
    );
    let body = with(job("hr", &script), json!({ "hold": true }));
    let key = [("Idempotency-Key", "hk")];
    let mut first = open_held(&f, "", &body, &key).await;
    assert_eq!(first.status, 201);
    let started = first.next(Duration::from_secs(20)).await.unwrap();
    assert_started(&started, &["key"]);
    read_until_stdout(&mut first, "one").await;
    // Keep the job, hang up, and ask again with the same key.
    let k = f
        .rest
        .json("PATCH", "/v1/jobs/hr", &json!({ "kept": true }))
        .await;
    assert_kept_row(&f, &k, "", "hr").await;
    drop(first);
    let mut again = open_held(&f, "", &body, &key).await;
    assert_eq!(again.status, 201);
    assert_eq!(again.next(Duration::from_secs(20)).await.unwrap(), started);
    // "one" arrives again, from offset 0, although the first stream read it already.
    read_until_stdout(&mut again, "one").await;
    std::fs::write(&go, "").unwrap();
    let rest = again.rest().await;
    let last = rest.last().unwrap();
    assert_eq!(last["exit_code"], 0, "{rest:?}");
    let mut out = Vec::new();
    for fr in &rest {
        if let Some(b) = fr.get("stdout") {
            out.extend(unb64(b));
        }
    }
    assert_eq!(
        out, b"two",
        "the rest of the output follows the replayed prefix"
    );
    assert_eq!(lines(&runs), 1, "the replay spawned nothing");
}

// ------------------------------------------------------------------ row 6: list and get

/// row: 6
#[tokio::test]
async fn list_and_get_rows_are_the_rpc_list_rows_field_for_field() {
    let f = start().await;
    f.started(
        "",
        &with(
            job("done", "printf out; printf err >&2; exit 3"),
            json!({ "label": "build", "args": ["-c", "printf out; printf err >&2; exit 3"] }),
        ),
    )
    .await;
    f.ended("", "done").await;
    f.started(
        "",
        &with(
            job("live", "sleep 300"),
            json!({ "env": { "A": "1" }, "label": "server" }),
        ),
    )
    .await;
    f.started(
        "",
        &with(
            job("term", "sleep 300"),
            json!({ "pty": { "cols": 90, "rows": 20 } }),
        ),
    )
    .await;
    f.rest
        .rpc(&rpc_start("", "viarpc", "true", json!({})))
        .await;
    f.ended("", "viarpc").await;

    let l = f.get("/v1/jobs").await;
    assert_eq!(l.status, 200, "{}", String::from_utf8_lossy(&l.body));
    assert_json(&l);
    let rest = l.json();
    let rpc = as_rest_rows(f.rpc_list("").await);
    assert_eq!(
        rest, rpc,
        "the collection is the RPC's list answer, rows with `notify`"
    );
    assert_eq!(
        rest.as_object().unwrap().len(),
        1,
        "no `more` under the cap: {rest}"
    );
    let rows = rest["jobs"].as_array().unwrap();
    let order: Vec<&str> = rows.iter().map(|r| r["id"].as_str().unwrap()).collect();
    assert_eq!(order, vec!["done", "live", "term", "viarpc"], "table order");

    let want_keys: BTreeSet<&str> = [
        "args",
        "code",
        "command",
        "ended",
        "fenced",
        "id",
        "kept",
        "kind",
        "label",
        "mark",
        "notify",
        "num",
        "outputEnd",
        "outputStart",
        "seen",
        "started",
        "state",
    ]
    .into_iter()
    .collect();
    for row in rows {
        assert_eq!(row["notify"], Value::Null, "no notify set");
        let id = row["id"].as_str().unwrap();
        let g = f.row("", id).await;
        assert_eq!(g.status, 200, "{id}");
        assert_json(&g);
        assert_eq!(&g.json(), row, "GET /v1/jobs/{id} is its list row");
        let keys: BTreeSet<&str> = row
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let extra: BTreeSet<&str> = keys.difference(&want_keys).copied().collect();
        let allowed: BTreeSet<&str> = ["pty", "signal"].into_iter().collect();
        assert!(
            extra.is_subset(&allowed),
            "{id}: unexpected members {extra:?}"
        );
    }
    let done = &rows[0];
    assert_eq!(done["state"], "ended");
    assert_eq!(done["code"], 3);
    assert_eq!(done["label"], "build");
    assert_eq!(done["command"], "sh");
    assert_eq!(done["outputStart"], 0);
    assert_eq!(done["outputEnd"], 6);
    assert!(done["ended"].as_i64().unwrap() > 0);
    let live = &rows[1];
    assert_eq!(live["state"], "running");
    assert_eq!(live["code"], Value::Null);
    assert_eq!(live["ended"], 0);
    assert_eq!(live["kept"], true, "a plain start is kept from the start");
    let term = &rows[2];
    assert_eq!(term["pty"]["cols"], 90);
    assert_eq!(term["pty"]["rows"], 20);
}

/// row: 6
#[tokio::test]
async fn scopes_are_isolated_in_list_and_get() {
    let f = start().await;
    f.started("a", &job("one", "sleep 300")).await;
    f.started("a", &job("two", "sleep 300")).await;
    f.started("b", &job("one", "sleep 300")).await;
    f.started("", &job("three", "sleep 300")).await;
    for (scope, want) in [
        ("a", vec!["one", "two"]),
        ("b", vec!["one"]),
        ("", vec!["three"]),
        ("nobody", vec![]),
    ] {
        let l = f.get(&url("/v1/jobs", scope, "")).await;
        assert_eq!(l.status, 200);
        let mut ids: Vec<String> = l.json()["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].as_str().unwrap().to_string())
            .collect();
        ids.sort();
        assert_eq!(ids, want, "scope {scope:?}");
        assert_eq!(
            l.json(),
            as_rest_rows(f.rpc_list(scope).await),
            "scope {scope:?} against the RPC"
        );
    }
    let a = f.row("a", "one").await.json();
    let b = f.row("b", "one").await.json();
    assert_ne!(a["mark"], b["mark"], "two scopes, two jobs");
    assert_error(&f.row("b", "two").await, 404, "job_not_found");
}

/// row: 6
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn list_shows_the_newest_512_ended_rows_and_counts_the_rest_in_more() {
    let f = Arc::new(start().await);
    const N: usize = 520;
    let mut set = tokio::task::JoinSet::new();
    let mut next = 0usize;
    let mut started = 0usize;
    while started < N {
        while next < N && set.len() < 16 {
            let f = f.clone();
            let id = format!("j{next:03}");
            set.spawn(async move { f.post_job("", &job(&id, "true"), &[]).await.status });
            next += 1;
        }
        if let Some(r) = set.join_next().await {
            assert_eq!(r.unwrap(), 201);
            started += 1;
        }
    }
    until("every job ended", async || {
        f.rpc_list("").await["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["state"] == "ended")
            && f.rpc_list("").await["more"] == 8
    })
    .await;
    let l = f.get("/v1/jobs").await;
    assert_eq!(l.status, 200);
    let v = l.json();
    assert_eq!(v["jobs"].as_array().unwrap().len(), 512);
    assert_eq!(v["more"], 8);
    assert_eq!(
        v,
        as_rest_rows(f.rpc_list("").await),
        "the same rows and the same `more`"
    );
    // A job the list leaves out is still a job.
    let shown: BTreeSet<String> = v["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_string())
        .collect();
    let hidden: Vec<String> = (0..N)
        .map(|i| format!("j{i:03}"))
        .filter(|id| !shown.contains(id))
        .collect();
    assert_eq!(hidden.len(), 8);
    for id in hidden {
        let g = f.row("", &id).await;
        assert_eq!(g.status, 200, "{id} is in the table");
        assert_eq!(g.json()["state"], "ended");
    }
}

/// row: 6
#[tokio::test]
async fn an_unknown_job_is_404_where_the_rpc_read_says_gone() {
    let f = start().await;
    let a = f.row("", "nobody").await;
    assert_error(&a, 404, "job_not_found");
    // The RPC: `read` of the same id is `200 gone`; REST's error is the design's difference.
    let r = f
        .rpc_ok(json!({ "op": "read", "scope": "", "id": "nobody", "offset": 0, "max": 1 }))
        .await;
    assert_eq!(r["state"], "gone");
    // An id that could never be a job is just as absent.
    assert_error(&f.row("", "NOT%20AN%20ID").await, 404, "job_not_found");
    // A job removed is absent afterwards.
    f.started("", &job("x", "true")).await;
    f.ended("", "x").await;
    assert_eq!(f.delete("", "x", "").await.status, 204);
    assert_error(&f.row("", "x").await, 404, "job_not_found");
}

// ------------------------------------------------------------------ row 14: stop

/// A job in the default scope, ready to be stopped: `(ready file path)`.
async fn start_stubborn(f: &Fix, scope: &str, id: &str) -> Value {
    let ready = f.execd.dir.path().join(format!("ready-{scope}-{id}"));
    let a = f.started(scope, &job(id, &stubborn(&ready))).await;
    until("ready", async || ready.exists()).await;
    a
}

async fn start_stubborn_rpc(f: &Fix, scope: &str, id: &str) {
    let ready = f.execd.dir.path().join(format!("ready-{scope}-{id}"));
    let p = f
        .rest
        .rpc(&rpc_start(scope, id, &stubborn(&ready), json!({})))
        .await;
    assert_eq!(p.status, 200);
    until("ready", async || ready.exists()).await;
}

/// row: 14
#[tokio::test]
async fn stop_sends_term_then_kill_after_the_default_grace_of_300_ms() {
    let f = start().await;
    // A job that obeys SIGTERM ends by it.
    f.started("", &job("polite", "sleep 300")).await;
    let polite_pid = f.row_json("", "polite").await;
    assert_eq!(polite_pid["state"], "running");
    let a = f.stop("", "polite", &json!({})).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert_json(&a);
    assert_eq!(a.json(), json!({ "survivors": [] }));
    let r = f.row("", "polite").await.json();
    assert_eq!(r["state"], "ended");
    assert_eq!(r["signal"], 15, "{r}");

    // A job that ignores it lives for the grace, then dies by SIGKILL.
    start_stubborn(&f, "", "stubborn").await;
    let t = Instant::now();
    let a = f.stop("", "stubborn", &json!({})).await;
    let took = t.elapsed();
    assert_eq!(a.status, 200);
    assert_eq!(a.json(), json!({ "survivors": [] }));
    assert!(
        took >= Duration::from_millis(280),
        "stopped after only {took:?}"
    );
    assert!(took < Duration::from_secs(8), "stopped after {took:?}");
    let r = f.row("", "stubborn").await.json();
    assert_eq!(r["state"], "ended");
    assert_eq!(r["signal"], 9, "{r}");
    assert_eq!(r["code"], 137);

    // The RPC `kill` does the same to the same kind of job.
    start_stubborn_rpc(&f, "", "rpcstub").await;
    let t = Instant::now();
    let k = f
        .rpc_ok(json!({ "op": "kill", "scope": "", "ids": ["rpcstub"] }))
        .await;
    assert!(t.elapsed() >= Duration::from_millis(280));
    assert_eq!(k, json!({ "survivors": [] }));
    let p = f.rpc_row("", "rpcstub").await.unwrap();
    assert_eq!(
        (p["state"].clone(), p["signal"].clone(), p["code"].clone()),
        (json!("ended"), json!(9), json!(137))
    );
}

/// row: 14
#[tokio::test]
async fn stop_takes_grace_ms_from_the_body() {
    let f = start().await;
    start_stubborn(&f, "", "long").await;
    let t = Instant::now();
    let a = f.stop("", "long", &json!({ "grace_ms": 1500 })).await;
    let took = t.elapsed();
    assert_eq!(a.status, 200);
    assert_eq!(a.json(), json!({ "survivors": [] }));
    assert!(
        took >= Duration::from_millis(1400),
        "grace_ms 1500 stopped after {took:?}"
    );
    assert_eq!(f.row("", "long").await.json()["signal"], 9);

    // The RPC's grace_ms is the same knob.
    start_stubborn_rpc(&f, "", "rpclong").await;
    let t = Instant::now();
    f.rpc_ok(json!({ "op": "kill", "scope": "", "ids": ["rpclong"], "grace_ms": 1500 }))
        .await;
    assert!(t.elapsed() >= Duration::from_millis(1400));

    // A job that obeys SIGTERM does not wait for the grace.
    f.started("", &job("quick", "sleep 300")).await;
    let t = Instant::now();
    let a = f.stop("", "quick", &json!({ "grace_ms": 20000 })).await;
    assert_eq!(a.status, 200);
    assert!(
        t.elapsed() < Duration::from_secs(10),
        "waited {:?}",
        t.elapsed()
    );
    assert_eq!(f.row("", "quick").await.json()["signal"], 15);

    // grace_ms must be a non-negative integer, and nothing else is a field.
    f.started("", &job("keep", "sleep 300")).await;
    for bad in [
        json!({ "grace_ms": "300" }),
        json!({ "grace_ms": -1 }),
        json!({ "grace_ms": 1.5 }),
    ] {
        assert_error(&f.stop("", "keep", &bad).await, 400, "invalid_request");
    }
    assert_error(
        &f.stop("", "keep", &json!({ "grace": 1 })).await,
        400,
        "unknown_field",
    );
    assert_eq!(
        f.row("", "keep").await.json()["state"],
        "running",
        "refused stops touched nothing"
    );
}

/// A job a non-root execd cannot kill: its work runs as root through `sudo`, ignoring SIGTERM, and
/// leaves its pid in a file. The guard kills it, as root, when dropped.
struct Unkillable {
    pid_file: std::path::PathBuf,
}

impl Unkillable {
    fn script(&self) -> String {
        format!(
            "sudo -n sh -c 'trap \"\" TERM; echo $$ > {}; while :; do sleep 1; done'",
            self.pid_file.display()
        )
    }

    async fn pid(&self) -> i32 {
        support::number_in(&self.pid_file).await
    }

    fn release(&self) {
        if let Ok(p) = std::fs::read_to_string(&self.pid_file) {
            let _ = std::process::Command::new("sudo")
                .args(["-n", "kill", "-9", p.trim()])
                .status();
        }
    }
}

impl Drop for Unkillable {
    fn drop(&mut self) {
        self.release();
    }
}

fn unkillable(f: &Fix, name: &str) -> Unkillable {
    Unkillable {
        pid_file: f.execd.dir.path().join(format!("unkillable-{name}")),
    }
}

/// row: 14
#[tokio::test]
async fn stop_reports_the_survivors_it_could_not_kill() {
    let f = start_survivor().await;
    let u = unkillable(&f, "stop");
    f.started("", &job("sv", &u.script())).await;
    let pid = u.pid().await;
    let a = f.stop("", "sv", &json!({ "grace_ms": 200 })).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    let v = a.json();
    let list = v["survivors"].as_array().unwrap();
    assert_eq!(list.len(), 1, "{v}");
    assert_eq!(list[0]["id"], "sv");
    let pids: Vec<i64> = list[0]["pids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p.as_i64().unwrap())
        .collect();
    assert!(pids.contains(&(pid as i64)), "{pid} in {pids:?}");
    assert!(!gone(pid), "the survivor really runs");
    // The job is still there, still not ended.
    let r = f.row("", "sv").await.json();
    assert_ne!(r["state"], "ended", "{r}");

    // The RPC reports the same survivor for the same kind of job.
    let u2 = unkillable(&f, "stop-rpc");
    let p = f
        .rest
        .rpc(&rpc_start("", "svrpc", &u2.script(), json!({})))
        .await;
    assert_eq!(p.status, 200);
    let u2_pid = u2.pid().await;
    let k = f
        .rpc_ok(json!({ "op": "kill", "scope": "", "ids": ["svrpc"], "grace_ms": 200 }))
        .await;
    assert_eq!(k["survivors"][0]["id"], "svrpc");
    assert!(
        k["survivors"][0]["pids"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p.as_i64() == Some(u2_pid as i64)),
        "{k}"
    );
    u.release();
    u2.release();
    wait_gone(pid, "released").await;
    // With the survivor gone the job ends, and the stop is a plain success.
    let again = f.stop("", "sv", &json!({ "grace_ms": 200 })).await;
    assert_eq!(again.json(), json!({ "survivors": [] }));
    f.ended("", "sv").await;
}

/// row: 14
#[tokio::test]
async fn a_stopped_job_and_its_output_stay_readable() {
    let f = start().await;
    let ready = f.execd.dir.path().join("ready-out");
    f.started(
        "",
        &job(
            "out",
            &format!("printf last-words; touch {}; sleep 300", ready.display()),
        ),
    )
    .await;
    until("ready", async || ready.exists()).await;
    let a = f.stop("", "out", &json!({})).await;
    assert_eq!(a.json(), json!({ "survivors": [] }));
    // Still listed, ended by SIGTERM.
    let row = f.row("", "out").await;
    assert_eq!(row.status, 200);
    let r = row.json();
    assert_eq!(r["state"], "ended");
    assert_eq!(r["signal"], 15);
    assert_eq!(r["outputEnd"], 10);
    // Its output reads back, as the RPC reads it.
    let rpc = f
        .rpc_ok(json!({ "op": "read", "scope": "", "id": "out", "offset": 0, "max": 4096 }))
        .await;
    assert_eq!(unb64(&rpc["data"]), b"last-words");
    assert_eq!(rpc["state"], "ended");
    let o = f.get("/v1/jobs/out/output?offset=0&max=4096").await;
    assert_eq!(o.status, 200, "{}", String::from_utf8_lossy(&o.body));
    assert_eq!(unb64(&o.json()["data"]), b"last-words");
}

/// row: 14
#[tokio::test]
async fn stopping_an_ended_job_or_stopping_twice_is_not_an_error() {
    let f = start().await;
    f.started("", &job("done", "exit 3")).await;
    f.ended("", "done").await;
    let before = f.row("", "done").await.json();
    for _ in 0..2 {
        let a = f.stop("", "done", &json!({})).await;
        assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
        assert_eq!(a.json(), json!({ "survivors": [] }));
    }
    // Nothing about the ended job changed: it was never signalled.
    assert_eq!(f.row("", "done").await.json(), before);
    assert_eq!(before["code"], 3);
    assert!(before.get("signal").is_none());
    // The RPC's kill of an ended job is the same quiet success.
    let k = f
        .rpc_ok(json!({ "op": "kill", "scope": "", "ids": ["done"] }))
        .await;
    assert_eq!(k, json!({ "survivors": [] }));

    // A running job stopped twice: the second is the ended-job answer.
    f.started("", &job("twice", "sleep 300")).await;
    assert_eq!(
        f.stop("", "twice", &json!({})).await.json(),
        json!({ "survivors": [] })
    );
    let r1 = f.row("", "twice").await.json();
    assert_eq!(
        f.stop("", "twice", &json!({})).await.json(),
        json!({ "survivors": [] })
    );
    assert_eq!(f.row("", "twice").await.json(), r1);
}

/// row: 14
#[tokio::test]
async fn stopping_an_unknown_job_is_404_where_the_rpc_kill_is_silent() {
    let f = start().await;
    assert_error(
        &f.stop("", "nobody", &json!({})).await,
        404,
        "job_not_found",
    );
    f.started("a", &job("elsewhere", "sleep 300")).await;
    assert_error(
        &f.stop("", "elsewhere", &json!({})).await,
        404,
        "job_not_found",
    );
    assert_eq!(f.row("a", "elsewhere").await.json()["state"], "running");
    let k = f
        .rpc_ok(json!({ "op": "kill", "scope": "", "ids": ["nobody"] }))
        .await;
    assert_eq!(k, json!({ "survivors": [] }));
}

// ------------------------------------------------------------------ row 15: delete one

/// row: 15
#[tokio::test]
async fn delete_stops_a_running_job_then_removes_it_and_frees_the_id() {
    let f = start().await;
    for (name, via_rest) in [("rest", true), ("rpc", false)] {
        let pidfile = f.execd.dir.path().join(format!("gc-{name}"));
        let id = format!("del-{name}");
        let started = f.started("", &job(&id, &grandchild(&pidfile))).await;
        let gc = support::number_in::<i32>(&pidfile).await;
        if via_rest {
            let a = f.delete("", &id, "").await;
            assert_eq!(a.status, 204, "{}", String::from_utf8_lossy(&a.body));
            assert!(a.body.is_empty());
        } else {
            let r = f
                .rpc_ok(json!({ "op": "kill", "scope": "", "ids": [&id], "remove": true }))
                .await;
            assert_eq!(r, json!({ "survivors": [] }));
        }
        wait_gone(gc, name).await;
        wait_gone(started["started"].as_i64().unwrap() as i32, name).await;
        assert_error(&f.row("", &id).await, 404, "job_not_found");
        assert!(
            f.rpc_row("", &id).await.is_none(),
            "{name}: gone from the table"
        );
        // The id is reusable, and the new job is a new incarnation.
        let again = f.started("", &job(&id, "sleep 300")).await;
        assert_ne!(again["mark"], started["mark"]);
        assert_eq!(f.row("", &id).await.json()["state"], "running");
    }
}

/// row: 15
#[tokio::test]
async fn delete_removes_an_ended_job() {
    let f = start().await;
    f.started("", &job("e", "printf x; exit 2")).await;
    f.ended("", "e").await;
    let a = f.delete("", "e", "").await;
    assert_eq!(a.status, 204);
    assert_error(&f.row("", "e").await, 404, "job_not_found");
    assert!(f.rpc_ids("").await.is_empty());
    // An id that was never there is a 404 (the RPC's `remove` of it is silent).
    assert_error(&f.delete("", "e", "").await, 404, "job_not_found");
    let r = f
        .rpc_ok(json!({ "op": "remove", "scope": "", "ids": ["e"] }))
        .await;
    assert_eq!(r, json!({ "running": [], "mismatch": [] }));
    // Another scope's job of that id is not touched.
    f.started("o", &job("e", "sleep 300")).await;
    assert_error(&f.delete("", "e", "").await, 404, "job_not_found");
    assert_eq!(f.row("o", "e").await.json()["state"], "running");
}

/// row: 15
#[tokio::test]
async fn delete_with_a_wrong_mark_is_409_mark_mismatch_and_the_job_stays_running() {
    let f = start().await;
    let s = f.started("", &job("m", "sleep 300")).await;
    let mark = s["mark"].as_str().unwrap();
    let pg = s["started"].as_i64().unwrap() as i32;
    let a = f.delete("", "m", "mark=not-the-mark").await;
    assert_error(&a, 409, "mark_mismatch");
    assert!(!gone(pg), "a mismatched delete stopped nothing");
    assert_eq!(f.row("", "m").await.json()["state"], "running");
    // The RPC leaves it too, and says so.
    let r = f
        .rpc_ok(
            json!({ "op": "remove", "scope": "", "ids": ["m"], "marks": { "m": "not-the-mark" } }),
        )
        .await;
    assert_eq!(r, json!({ "running": [], "mismatch": ["m"] }));
    assert!(!gone(pg));
    // The right mark stops and removes it.
    let a = f.delete("", "m", &format!("mark={mark}")).await;
    assert_eq!(a.status, 204, "{}", String::from_utf8_lossy(&a.body));
    wait_gone(pg, "the job").await;
    assert_error(&f.row("", "m").await, 404, "job_not_found");
}

/// row: 15
#[tokio::test]
async fn delete_honours_grace_ms_and_a_job_that_will_not_die_is_409_survivors_and_stays() {
    let f = start_survivor().await;
    // The grace applies to the stop that precedes the removal.
    start_stubborn(&f, "", "slow").await;
    let t = Instant::now();
    let a = f.delete("", "slow", "grace_ms=1500").await;
    assert_eq!(a.status, 204);
    assert!(
        t.elapsed() >= Duration::from_millis(1400),
        "{:?}",
        t.elapsed()
    );

    // Survivors: the job stays, the error lists them.
    let u = unkillable(&f, "del");
    f.started("", &job("sv", &u.script())).await;
    let pid = u.pid().await;
    let a = f.delete("", "sv", "grace_ms=200").await;
    assert_eq!(a.status, 409, "{}", String::from_utf8_lossy(&a.body));
    assert_json(&a);
    let v = a.json();
    assert_eq!(v["error"]["code"], "survivors", "{v}");
    assert!(
        v["error"]["message"]
            .as_str()
            .is_some_and(|m| !m.is_empty())
    );
    assert_eq!(
        v["error"].as_object().unwrap().len(),
        3,
        "code, message, survivors: {v}"
    );
    assert_eq!(v.as_object().unwrap().len(), 1, "{v}");
    let list = v["error"]["survivors"].as_array().unwrap();
    assert_eq!(list.len(), 1, "{v}");
    assert_eq!(list[0]["id"], "sv");
    assert!(
        list[0]["pids"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p.as_i64() == Some(pid as i64))
    );
    assert_eq!(
        f.rpc_row("", "sv").await.unwrap()["id"],
        "sv",
        "the job stays in the table"
    );
    assert_eq!(f.row("", "sv").await.status, 200);
    // The RPC's `kill remove:true` also keeps it.
    let u2 = unkillable(&f, "del-rpc");
    f.rest
        .rpc(&rpc_start("", "svrpc", &u2.script(), json!({})))
        .await;
    let _ = u2.pid().await;
    let k = f
        .rpc_ok(
            json!({ "op": "kill", "scope": "", "ids": ["svrpc"], "grace_ms": 200, "remove": true }),
        )
        .await;
    assert_eq!(k["survivors"][0]["id"], "svrpc");
    assert!(f.rpc_row("", "svrpc").await.is_some());
    // Once the survivor is gone the delete succeeds.
    u.release();
    u2.release();
    wait_gone(pid, "released").await;
    until("the job ends", async || {
        f.rpc_row("", "sv")
            .await
            .is_some_and(|r| r["state"] == "ended")
    })
    .await;
    assert_eq!(f.delete("", "sv", "").await.status, 204);
    assert_error(&f.row("", "sv").await, 404, "job_not_found");
}

// ------------------------------------------------------------------ row 16: wipe a scope

async fn fill_scope(f: &Fix, scope: &str, via_rest: bool) -> Vec<i32> {
    let mut pgs = Vec::new();
    for id in ["r1", "r2"] {
        let s = if via_rest {
            f.started(scope, &job(id, "sleep 300")).await
        } else {
            let p = f
                .rest
                .rpc(&rpc_start(scope, id, "sleep 300", json!({})))
                .await;
            assert_eq!(p.status, 200);
            p.json()
        };
        pgs.push(s["started"].as_i64().unwrap() as i32);
    }
    let e = if via_rest {
        f.started(scope, &job("done", "true")).await
    } else {
        f.rest
            .rpc(&rpc_start(scope, "done", "true", json!({})))
            .await
            .json()
    };
    let _ = e;
    f.ended(scope, "done").await;
    pgs
}

/// row: 16
#[tokio::test]
async fn wipe_stops_and_removes_every_job_in_the_scope_and_touches_no_other() {
    let f = start().await;
    let rest_pgs = fill_scope(&f, "wipe-rest", true).await;
    let rpc_pgs = fill_scope(&f, "wipe-rpc", false).await;
    let keep_a = fill_scope(&f, "keep-a", true).await;
    let keep_default = fill_scope(&f, "", true).await;

    let a = f
        .rest
        .call("DELETE", "/v1/jobs?scope=wipe-rest&grace_ms=200", &[], b"")
        .await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert_json(&a);
    assert_eq!(a.json(), json!({ "survivors": [] }));
    let w = f
        .rpc_ok(json!({ "op": "wipe", "scope": "wipe-rpc", "grace_ms": 200 }))
        .await;
    assert_eq!(w, json!({ "survivors": [] }));

    for pg in rest_pgs.iter().chain(&rpc_pgs) {
        wait_gone(*pg, "a wiped job").await;
    }
    for scope in ["wipe-rest", "wipe-rpc"] {
        assert!(f.rpc_ids(scope).await.is_empty(), "{scope} is empty");
        assert_eq!(
            f.get(&url("/v1/jobs", scope, "")).await.json(),
            json!({ "jobs": [] })
        );
    }
    // The rest are exactly as they were.
    for pg in keep_a.iter().chain(&keep_default) {
        assert!(!gone(*pg), "another scope's job was killed");
    }
    assert_eq!(f.rpc_ids("keep-a").await, vec!["done", "r1", "r2"]);
    assert_eq!(f.rpc_ids("").await, vec!["done", "r1", "r2"]);
    // The ids are free again.
    assert_eq!(
        f.post_job("wipe-rest", &job("r1", "true"), &[])
            .await
            .status,
        201
    );
}

/// row: 16
#[tokio::test]
async fn wipe_honours_grace_ms() {
    let f = start().await;
    start_stubborn(&f, "w", "s1").await;
    let t = Instant::now();
    let a = f
        .rest
        .call("DELETE", "/v1/jobs?scope=w&grace_ms=1500", &[], b"")
        .await;
    assert_eq!(a.status, 200);
    assert_eq!(a.json(), json!({ "survivors": [] }));
    assert!(
        t.elapsed() >= Duration::from_millis(1400),
        "{:?}",
        t.elapsed()
    );
    start_stubborn(&f, "w", "s2").await;
    let t = Instant::now();
    let a = f.rest.call("DELETE", "/v1/jobs?scope=w", &[], b"").await;
    assert_eq!(a.json(), json!({ "survivors": [] }));
    let took = t.elapsed();
    assert!(
        took >= Duration::from_millis(280) && took < Duration::from_secs(8),
        "{took:?}"
    );
    assert!(f.rpc_ids("w").await.is_empty());
}

/// row: 16
#[tokio::test]
async fn wipe_without_a_scope_parameter_is_400_missing_scope_and_removes_nothing() {
    let f = start().await;
    let pgs = fill_scope(&f, "", true).await;
    let other = fill_scope(&f, "s", true).await;
    for path in ["/v1/jobs", "/v1/jobs?grace_ms=100", "/v1/jobs?Scope=s"] {
        let a = f.rest.call("DELETE", path, &[], b"").await;
        assert_error(&a, 400, "missing_scope");
    }
    for pg in pgs.iter().chain(&other) {
        assert!(!gone(*pg), "a refused wipe killed something");
    }
    assert_eq!(f.rpc_ids("").await, vec!["done", "r1", "r2"]);
    assert_eq!(f.rpc_ids("s").await, vec!["done", "r1", "r2"]);
    // The RPC's wipe of an unnamed scope is the default scope's wipe: the difference REST exists to remove.
    let w = f.rpc_ok(json!({ "op": "wipe", "grace_ms": 100 })).await;
    assert_eq!(w, json!({ "survivors": [] }));
    assert!(f.rpc_ids("").await.is_empty());
}

/// row: 16
#[tokio::test]
async fn wipe_with_an_empty_scope_wipes_only_the_default_scope() {
    let f = start().await;
    let default = fill_scope(&f, "", true).await;
    let named = fill_scope(&f, "named", true).await;
    let a = f
        .rest
        .call("DELETE", "/v1/jobs?scope=&grace_ms=200", &[], b"")
        .await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert_eq!(a.json(), json!({ "survivors": [] }));
    for pg in &default {
        wait_gone(*pg, "default scope job").await;
    }
    assert!(f.rpc_ids("").await.is_empty());
    for pg in &named {
        assert!(
            !gone(*pg),
            "a named scope's job was killed by the default wipe"
        );
    }
    assert_eq!(f.rpc_ids("named").await, vec!["done", "r1", "r2"]);
}

/// row: 16
#[tokio::test]
async fn wipe_reports_survivors_and_keeps_the_job_that_will_not_die() {
    let f = start_survivor().await;
    let u = unkillable(&f, "wipe");
    f.started("ws", &job("sv", &u.script())).await;
    f.started("ws", &job("fine", "sleep 300")).await;
    let pid = u.pid().await;
    let a = f
        .rest
        .call("DELETE", "/v1/jobs?scope=ws&grace_ms=200", &[], b"")
        .await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    let v = a.json();
    let list = v["survivors"].as_array().unwrap();
    assert_eq!(list.len(), 1, "{v}");
    assert_eq!(list[0]["id"], "sv");
    assert!(
        list[0]["pids"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p.as_i64() == Some(pid as i64))
    );
    assert_eq!(
        f.rpc_ids("ws").await,
        vec!["sv".to_string()],
        "only the survivor's job is left"
    );
    u.release();
    wait_gone(pid, "released").await;
}

// ------------------------------------------------------------------ K2

/// The interleaving K2 is about, forced: `x` (M1) ends and is removed, `x` starts again (M2); a delete that
/// names M1 now must not touch M2.
///
/// row: K2
#[tokio::test]
async fn k2_a_delete_naming_an_old_mark_never_touches_the_job_restarted_under_the_id() {
    let f = start().await;
    let m1 = f.started("", &job("x", "true")).await;
    f.ended("", "x").await;
    let old = m1["mark"].as_str().unwrap().to_string();
    // The right mark removes the ended incarnation.
    assert_eq!(f.delete("", "x", &format!("mark={old}")).await.status, 204);
    let m2 = f.started("", &job("x", "sleep 300")).await;
    assert_ne!(m2["mark"], m1["mark"]);
    let pg2 = m2["started"].as_i64().unwrap() as i32;

    // The stale delete, with and without a grace.
    for extra in [format!("mark={old}"), format!("mark={old}&grace_ms=0")] {
        let a = f.delete("", "x", &extra).await;
        assert_error(&a, 409, "mark_mismatch");
        assert!(!gone(pg2), "the second incarnation's process was killed");
        let r = f.row("", "x").await.json();
        assert_eq!(r["state"], "running");
        assert_eq!(r["mark"], m2["mark"]);
    }
    // The RPC's remove with the old mark leaves it too.
    let r = f
        .rpc_ok(json!({ "op": "remove", "scope": "", "ids": ["x"], "marks": { "x": old } }))
        .await;
    assert_eq!(r, json!({ "running": [], "mismatch": ["x"] }));
    assert!(!gone(pg2));
    // Its own mark does remove it, and kills it.
    let a = f
        .delete("", "x", &format!("mark={}", m2["mark"].as_str().unwrap()))
        .await;
    assert_eq!(a.status, 204);
    wait_gone(pg2, "the second incarnation").await;
}

/// Many rounds of start, delete and restart racing, with stale deletes in flight throughout.
///
/// row: K2
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn k2_racing_delete_and_restart_never_kills_a_later_incarnation() {
    let f = Arc::new(start().await);
    let first = f.started("", &job("x", "sleep 300")).await;
    let mut cur = (
        first["mark"].as_str().unwrap().to_string(),
        first["started"].as_i64().unwrap() as i32,
    );
    for round in 0..30 {
        // Three deletes naming the current incarnation start now, racing the restart below.
        let mut early = tokio::task::JoinSet::new();
        for _ in 0..3 {
            let f = f.clone();
            let mark = cur.0.clone();
            early.spawn(async move {
                f.delete("", "x", &format!("mark={mark}&grace_ms=100"))
                    .await
            });
        }
        // A restart: tries to start `x` until the old one is out of the way.
        let starter = {
            let f = f.clone();
            tokio::spawn(async move {
                let deadline = Instant::now() + Duration::from_secs(20);
                loop {
                    let a = f.post_job("", &job("x", "sleep 300"), &[]).await;
                    match a.status {
                        201 => {
                            let v = a.json();
                            return (
                                v["mark"].as_str().unwrap().to_string(),
                                v["started"].as_i64().unwrap() as i32,
                            );
                        }
                        409 => {
                            assert_eq!(a.json()["error"]["code"], "job_exists");
                            assert!(Instant::now() < deadline, "the old job never went");
                            tokio::task::yield_now().await;
                        }
                        s => panic!("start answered {s}: {}", String::from_utf8_lossy(&a.body)),
                    }
                }
            })
        };
        let next = starter.await.unwrap();
        // Stale deletes naming the old mark, after the restart: each must be refused.
        let mut late = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let f = f.clone();
            let mark = cur.0.clone();
            late.spawn(async move {
                f.delete("", "x", &format!("mark={mark}&grace_ms=100"))
                    .await
            });
        }
        let mut wins = 0;
        while let Some(r) = early.join_next().await {
            let a = r.unwrap();
            match a.status {
                204 => wins += 1,
                404 => assert_eq!(a.json()["error"]["code"], "job_not_found"),
                409 => assert_eq!(a.json()["error"]["code"], "mark_mismatch"),
                s => panic!("round {round}: early delete answered {s}"),
            }
        }
        while let Some(r) = late.join_next().await {
            let a = r.unwrap();
            // The old incarnation is gone and the new one has another mark.
            assert_error(&a, 409, "mark_mismatch");
        }
        assert_eq!(
            wins, 1,
            "round {round}: the old incarnation is deleted once"
        );
        assert!(
            !gone(next.1),
            "round {round}: a stale delete killed the new incarnation"
        );
        let r = f.row("", "x").await.json();
        assert_eq!(r["mark"], json!(next.0), "round {round}");
        assert_eq!(r["state"], "running", "round {round}");
        wait_gone(cur.1, "the deleted incarnation").await;
        cur = next;
    }
    assert_eq!(
        f.delete("", "x", &format!("mark={}", cur.0)).await.status,
        204
    );
    wait_gone(cur.1, "the last incarnation").await;
}

// ------------------------------------------------------------------ K3

/// row: K3
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn k3_a_stop_racing_the_jobs_own_exit_answers_consistently() {
    let f = Arc::new(start().await);
    let mut set = tokio::task::JoinSet::new();
    for i in 0..60u64 {
        let f = f.clone();
        set.spawn(async move {
            let id = format!("r{i}");
            let s = f.started("", &job(&id, "sleep 0.03")).await;
            // A staggered stop: from before the exit to well after it.
            tokio::time::sleep(Duration::from_micros(i * 900)).await;
            let a = f.stop("", &id, &json!({ "grace_ms": 100 })).await;
            assert_eq!(
                a.status,
                200,
                "{id}: a stop of a job that exists answered {}",
                String::from_utf8_lossy(&a.body)
            );
            assert_eq!(a.json(), json!({ "survivors": [] }), "{id}");
            // The answer agrees with the final state: the job has ended, by its own exit or by the stop.
            let r = f.row("", &id).await;
            assert_eq!(r.status, 200, "{id}");
            let r = r.json();
            assert_eq!(r["state"], "ended", "{id}: {r}");
            assert_eq!(r["mark"], s["mark"]);
            let stopped = r["signal"] == 15 && r["code"] == 143;
            let exited = r["code"] == 0 && r.get("signal").is_none();
            assert!(stopped || exited, "{id}: ended in neither way: {r}");
            (stopped, exited)
        });
    }
    let (mut stopped, mut exited) = (0, 0);
    while let Some(r) = set.join_next().await {
        let (s, e) = r.unwrap();
        stopped += usize::from(s);
        exited += usize::from(e);
    }
    assert_eq!(stopped + exited, 60);
}

// ------------------------------------------------------------------- start refusals (503, 507)

/// A server that is retiring refuses a start: REST `503 retiring` with `Retry-After: 1`, and the RPC's own
/// `503 "the server is retiring"` with the same header, on the same server. Nothing is spawned either way.
/// row: 3
#[tokio::test]
async fn a_start_on_a_retiring_server_is_503_retiring() {
    let f = start().await;
    let r = f
        .rest
        .rpc(&json!({ "command": "true", "job": { "op": "retire", "lease_ms": 60_000 } }))
        .await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(r.json()["idle"], true);
    let ran = f.execd.dir.path().join("ran");
    let body = job("r1", &format!("touch {}", ran.display()));
    let a = f.post_job("", &body, &[]).await;
    assert_error(&a, 503, "retiring");
    assert_eq!(a.header("retry-after"), Some("1"));
    let rpc = f
        .rest
        .rpc(&rpc_start(
            "",
            "r2",
            &format!("touch {}", ran.display()),
            json!({}),
        ))
        .await;
    assert_eq!(
        rpc.status,
        503,
        "the RPC: {}",
        String::from_utf8_lossy(&rpc.body)
    );
    assert_eq!(rpc.json()["error"], "the server is retiring");
    assert_eq!(rpc.header("retry-after"), Some("1"));
    assert!(!ran.exists(), "nothing was spawned");
}

/// A keyed start whose claim cannot be saved for want of disk is `507 disk_full` and spawns nothing; the RPC's
/// keyed start answers its own `507`. Once the fault clears, the same key starts.
/// row: 3
#[tokio::test]
async fn a_start_on_a_full_disk_is_507_disk_full() {
    let state = tempfile::tempdir().unwrap();
    let ledger = state.path().join("ledger");
    std::fs::create_dir_all(&ledger).unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let points = Points::new();
    points.fail("ledger.claim", nix::libc::ENOSPC);
    let f = probe(Execd::start(
        &[("EXECD_STATE_DIR", ledger.to_str().unwrap()), points.env()],
        &[("EXECD_BEARER", BEARER)],
    ))
    .await;
    let ran = scratch.path().join("ran");
    let script = format!("echo run >> {}", ran.display());
    let a = f
        .post_job("", &job("d1", &script), &[("Idempotency-Key", "k1")])
        .await;
    assert_error(&a, 507, "disk_full");
    let rpc = f
        .rest
        .rpc(&rpc_start(
            "",
            "d2",
            &script,
            json!({ "idempotency_key": "k2" }),
        ))
        .await;
    assert_eq!(
        rpc.status,
        507,
        "the RPC: {}",
        String::from_utf8_lossy(&rpc.body)
    );
    assert!(
        rpc.json()["error"]
            .as_str()
            .unwrap()
            .contains("disk is full"),
        "{}",
        rpc.json()
    );
    assert!(!ran.exists(), "nothing was spawned");
    assert_eq!(
        f.get("/v1/jobs").await.json(),
        json!({ "jobs": [] }),
        "the refused starts left no job"
    );
    points.clear();
    let ok = f
        .post_job("", &job("d1", &script), &[("Idempotency-Key", "k1")])
        .await;
    assert_eq!(
        ok.status,
        201,
        "the retry, once the fault clears: {}",
        String::from_utf8_lossy(&ok.body)
    );
}

/// With no pseudo-terminal free (`EXECD_TERMINALS_MAX=2`, as the RPC's own test reaches it) a terminal start is
/// `503 no_terminal_free` with `Retry-After: 1` and leaves no job; the RPC's equivalent is `503` "no
/// pseudo-terminal is free". A job without a terminal is not counted.
/// row: 3
#[tokio::test]
async fn a_terminal_start_with_none_free_is_503_no_terminal_free() {
    let f = probe(Execd::start(
        &[("EXECD_TERMINALS_MAX", "2")],
        &[("EXECD_BEARER", BEARER)],
    ))
    .await;
    for id in ["t1", "t2"] {
        let b = with(
            job(id, "exec sleep 300"),
            json!({ "pty": { "cols": 80, "rows": 24 } }),
        );
        f.started("", &b).await;
    }
    let b = with(
        job("t3", "exec sleep 300"),
        json!({ "pty": { "cols": 80, "rows": 24 } }),
    );
    let a = f.post_job("", &b, &[]).await;
    assert_error(&a, 503, "no_terminal_free");
    assert_eq!(a.header("retry-after"), Some("1"));
    let rpc = f
        .rest
        .rpc(&rpc_start(
            "",
            "t4",
            "exec sleep 300",
            json!({ "pty": { "cols": 80, "rows": 24 } }),
        ))
        .await;
    assert_eq!(
        rpc.status,
        503,
        "the RPC: {}",
        String::from_utf8_lossy(&rpc.body)
    );
    assert!(String::from_utf8_lossy(&rpc.body).contains("no pseudo-terminal is free"));
    let mut ids: Vec<String> = f.get("/v1/jobs").await.json()["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|j| j["id"].as_str().unwrap().to_string())
        .collect();
    ids.sort();
    assert_eq!(ids, ["t1", "t2"], "the refused starts left no job");
    f.started("", &job("plain", "true")).await;
}

// ------------------------------------------------------------------ a stop of a job still spawning is owed

/// A server whose starts are held between their claim and their spawn.
async fn start_parked() -> (Fix, Points) {
    let points = Points::new();
    points.hold("start.before_spawn");
    let execd = Execd::start(&[], &[("EXECD_BEARER", BEARER), points.env()]);
    (probe(execd).await, points)
}

/// A start of `sleep 60` in `scope` that has claimed its row and is parked before the spawn.
async fn park_a_start(
    f: &Fix,
    points: &Points,
    scope: &str,
    id: &str,
) -> tokio::task::JoinHandle<Answer> {
    let rest = f.rest.clone();
    let (path, body) = (url("/v1/jobs", scope, ""), job(id, "exec sleep 60"));
    let before = points.count("start.before_spawn");
    let starting = tokio::spawn(async move { rest.json("POST", &path, &body).await });
    points.reached("start.before_spawn", before + 1).await;
    starting
}

/// `fut` has not answered after a grace long enough for the request to have arrived and decided.
async fn still_waiting<T>(fut: &mut (impl std::future::Future<Output = T> + Unpin), what: &str) {
    assert!(
        tokio::time::timeout(Duration::from_millis(600), fut)
            .await
            .is_err(),
        "{what} answered while the job was still spawning"
    );
}

/// The RPC `kill` of a job parked before its spawn is owed, not lost: it answers once the job has
/// ended, with no survivors, and the job never runs (it ends killed, long before its `sleep 60`).
///
/// row: 14
#[tokio::test]
async fn an_rpc_kill_of_a_job_still_spawning_ends_it_once_it_is_spawned() {
    let (f, hold) = start_parked().await;
    let starting = park_a_start(&f, &hold, "", "sp").await;
    let rest = f.rest.clone();
    let mut kill = Box::pin(async move {
        rest.rpc(&json!({ "command": "true", "job":
            { "op": "kill", "scope": "", "ids": ["sp"], "grace_ms": 300 } }))
            .await
    });
    still_waiting(&mut kill, "the kill").await;
    hold.release("start.before_spawn");
    let a = kill.await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert_eq!(a.json(), json!({ "survivors": [] }));
    let row = f.ended("", "sp").await;
    assert_eq!(row["state"], "ended");
    assert_eq!(
        row["signal"], 9,
        "it ended killed, never by its own end: {row}"
    );
    starting.await.unwrap();
}

/// `POST .../stop` of a job still spawning is the same: it answers once the job has ended.
///
/// row: 14
#[tokio::test]
async fn a_rest_stop_of_a_job_still_spawning_answers_once_it_has_ended() {
    let (f, hold) = start_parked().await;
    let starting = park_a_start(&f, &hold, "", "sp").await;
    let rest = f.rest.clone();
    let mut stop = Box::pin(async move {
        rest.json("POST", "/v1/jobs/sp/stop", &json!({ "grace_ms": 300 }))
            .await
    });
    still_waiting(&mut stop, "the stop").await;
    hold.release("start.before_spawn");
    let a = stop.await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert_eq!(a.json(), json!({ "survivors": [] }));
    assert_eq!(f.ended("", "sp").await["state"], "ended");
    starting.await.unwrap();
}

/// `DELETE /v1/jobs/{id}` of a job still spawning is `204` once the job has ended and its entry is
/// gone, never a `409 survivors` with no pids.
///
/// row: 15
#[tokio::test]
async fn a_delete_of_a_job_still_spawning_is_204_once_it_has_ended() {
    let (f, hold) = start_parked().await;
    let starting = park_a_start(&f, &hold, "", "sp").await;
    let rest = f.rest.clone();
    let mut del = Box::pin(async move {
        rest.call("DELETE", "/v1/jobs/sp?grace_ms=300", &[], b"")
            .await
    });
    still_waiting(&mut del, "the delete").await;
    hold.release("start.before_spawn");
    let a = del.await;
    assert_eq!(a.status, 204, "{}", String::from_utf8_lossy(&a.body));
    assert_error(&f.row("", "sp").await, 404, "job_not_found");
    assert!(f.rpc_ids("").await.is_empty());
    starting.await.unwrap();
}

/// A `wipe` of a scope with a job still spawning ends it too.
///
/// row: 16
#[tokio::test]
async fn a_wipe_of_a_scope_with_a_job_still_spawning_ends_and_removes_it() {
    let (f, hold) = start_parked().await;
    let starting = park_a_start(&f, &hold, "w", "sp").await;
    let rest = f.rest.clone();
    let mut wipe = Box::pin(async move {
        rest.call("DELETE", "/v1/jobs?scope=w&grace_ms=300", &[], b"")
            .await
    });
    still_waiting(&mut wipe, "the wipe").await;
    hold.release("start.before_spawn");
    let a = wipe.await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    assert_eq!(a.json(), json!({ "survivors": [] }));
    assert!(f.rpc_ids("w").await.is_empty(), "the wiped job is gone");
    starting.await.unwrap();
}

/// A start whose client hangs up before its spawn leaves no row behind: nothing will ever spawn it, and a row
/// that stays "starting" forever is one no stop could answer (S1).
///
/// row: 15
#[tokio::test]
async fn a_start_abandoned_before_its_spawn_leaves_no_row() {
    let (f, hold) = start_parked().await;
    let starting = park_a_start(&f, &hold, "", "sp").await;
    assert_eq!(
        f.row("", "sp").await.status,
        200,
        "the row exists while parked"
    );
    starting.abort();
    until("the abandoned row went", async || {
        f.row("", "sp").await.status == 404
    })
    .await;
    hold.release("start.before_spawn");
    assert!(f.rpc_ids("").await.is_empty());
    // The id is free again.
    f.started("", &job("sp", "true")).await;
}
