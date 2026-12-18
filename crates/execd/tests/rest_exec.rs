//! `POST /v1/exec` against the real binary: the one-shot (rows 1) and the stream (row 2), each run
//! through the RPC (`POST /`) on the same server and compared byte for byte.
//!
//! `POST /v1/exec` is executed by the RPC today (any POST path is exec), so every server here is
//! started through [`start`], which first asks `/v1/exec` something only the REST route answers:
//! a body with a field it does not know is `400 unknown_field`.
//!
//! Error codes the design leaves open are fixed here, so the design can name them: `invalid_request`
//! (a body that does not parse, a bad `stdin`, an env rule), `output_too_large` (`422`).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::path::Path;
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::http::Answer;
use support::rest::{Rest, assert_error};

const BEARER: &str = "rest-exec-bearer-Kq3";
const CAP: usize = 16 * 1024 * 1024;

struct Fix {
    execd: Execd,
    rest: Rest,
}

async fn start() -> Fix {
    let execd = Execd::start(&[], &[("EXECD_BEARER", BEARER)]);
    let rest = Rest::new(execd.addr.into(), Some(BEARER));
    // Only the REST route is strict about its fields.
    let a = rest
        .json(
            "POST",
            "/v1/exec",
            &json!({ "command": "true", "no_such_field": 1 }),
        )
        .await;
    assert_error(&a, 400, "unknown_field");
    Fix { execd, rest }
}

fn sh(script: &str) -> Value {
    json!({ "command": "sh", "args": ["-c", script] })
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

#[derive(Debug, PartialEq)]
struct Out {
    exit: i64,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

fn out(a: &Answer) -> Out {
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    let ct = a.header("content-type").unwrap_or("");
    assert!(ct.starts_with("application/json"), "{ct}");
    let v = a.json();
    Out {
        exit: v["exit_code"].as_i64().unwrap_or_else(|| panic!("{v}")),
        stdout: unb64(&v["stdout"]),
        stderr: unb64(&v["stderr"]),
    }
}

/// The same one-shot over `/v1/exec` and the RPC: both answer `200`, with the same document.
async fn both(f: &Fix, body: Value) -> Out {
    let r = f.rest.json("POST", "/v1/exec", &body).await;
    let p = f.rest.rpc(&body).await;
    let (ro, po) = (out(&r), out(&p));
    assert_eq!(ro, po, "REST and RPC differ");
    assert_eq!(r.json(), p.json(), "the documents differ");
    ro
}

/// The same request over both, expecting the same non-200 status; the REST body is the error shape.
async fn both_refused(f: &Fix, body: Value, status: u16, code: &str) -> Answer {
    let r = f.rest.json("POST", "/v1/exec", &body).await;
    assert_error(&r, status, code);
    let p = f.rest.rpc(&body).await;
    assert_eq!(p.status, status, "the RPC's status: {:?}", p.json());
    assert!(
        p.json()["error"].is_string(),
        "the RPC's error stays a sentence: {:?}",
        p.json()
    );
    r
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

async fn read_pid(path: &Path) -> i32 {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(p) = std::fs::read_to_string(path)
            .ok()
            .and_then(|t| t.trim().parse().ok())
        {
            return p;
        }
        assert!(Instant::now() < deadline, "no pid in {}", path.display());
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

/// A command that leaves a grandchild (`sleep`) in its group and writes the grandchild's pid.
fn grandchild(pidfile: &Path) -> Value {
    sh(&format!(
        "sleep 300 & echo $! > {}; echo ready; wait",
        pidfile.display()
    ))
}

// ---------------------------------------------------------------- one-shot (row 1)

/// row: 1
#[tokio::test]
async fn one_shot_returns_stdout_and_stderr_bytes_exactly() {
    let f = start().await;
    let o = both(&f, sh(r"printf '\377\376\000a'; printf 'e\303' >&2")).await;
    assert_eq!(o.exit, 0);
    assert_eq!(o.stdout, b"\xff\xfe\x00a");
    assert_eq!(o.stderr, b"e\xc3");
    // Nothing printed: both strings are still there, empty.
    let r = f.rest.json("POST", "/v1/exec", &sh("true")).await;
    assert_eq!(
        r.json(),
        json!({ "exit_code": 0, "stdout": "", "stderr": "" })
    );
}

/// row: 1
#[tokio::test]
async fn one_shot_exit_codes_and_signals() {
    let f = start().await;
    for code in [0, 1, 7, 126, 255] {
        let o = both(&f, sh(&format!("exit {code}"))).await;
        assert_eq!(o.exit, code);
    }
    // Killed by signal S: 128 + S.
    assert_eq!(both(&f, sh("kill -KILL $$")).await.exit, 137);
    assert_eq!(both(&f, sh("kill -TERM $$")).await.exit, 143);
    assert_eq!(both(&f, sh("kill -SEGV $$")).await.exit, 139);
}

/// row: 1
#[tokio::test]
async fn one_shot_timeout_is_124_and_kills_the_group() {
    let f = start().await;
    for (name, via_rest) in [("rest", true), ("rpc", false)] {
        let pidfile = f.execd.dir.path().join(format!("pid-{name}"));
        let mut body = sh(&format!(
            "sleep 300 & echo $! > {}; echo before; wait",
            pidfile.display()
        ));
        body["timeout_ms"] = json!(500);
        let started = Instant::now();
        let a = if via_rest {
            f.rest.json("POST", "/v1/exec", &body).await
        } else {
            f.rest.rpc(&body).await
        };
        assert!(started.elapsed() < Duration::from_secs(10));
        let o = out(&a);
        assert_eq!(o.exit, 124, "{name}");
        assert_eq!(o.stdout, b"before\n", "{name}");
        assert_eq!(o.stderr, b"command exceeded its timeout", "{name}");
        wait_gone(read_pid(&pidfile).await, name).await;
    }
    // The error shape is REST's only: a timeout is not an error, it is a 200 with 124 (checked above);
    // and a finished command is never 124.
    let r = f
        .rest
        .json(
            "POST",
            "/v1/exec",
            &json!({ "command": "true", "timeout_ms": 5000 }),
        )
        .await;
    assert_eq!(out(&r).exit, 0);
}

/// row: 1
#[tokio::test]
async fn one_shot_spawn_failures_are_127_and_126() {
    let f = start().await;
    let o = both(&f, json!({ "command": "no-such-program-xyz" })).await;
    assert_eq!(o.exit, 127);
    assert_eq!(o.stdout, b"");
    assert_eq!(o.stderr, b"execd: no-such-program-xyz: command not found\n");

    let o = both(&f, json!({ "command": "true", "cwd": "/no/such/dir-xyz" })).await;
    assert_eq!(o.exit, 127);
    assert_eq!(
        o.stderr,
        b"execd: cwd /no/such/dir-xyz: No such file or directory\n"
    );

    // Exists, cannot run.
    let script = f.execd.dir.path().join("not-executable");
    std::fs::write(&script, "#!/bin/sh\necho hi\n").unwrap();
    std::fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o644)).unwrap();
    let cmd = script.to_str().unwrap();
    let o = both(&f, json!({ "command": cmd })).await;
    assert_eq!(o.exit, 126);
    assert_eq!(
        o.stderr,
        format!("execd: {cmd}: Permission denied\n").as_bytes()
    );
}

/// row: 1
#[tokio::test]
async fn one_shot_stdin_is_base64_and_defaults_to_nothing() {
    let f = start().await;
    let bytes: Vec<u8> = (0..=255u8).chain(0..=255u8).collect();
    let mut body = json!({ "command": "cat" });
    body["stdin"] = json!(b64(&bytes));
    let o = both(&f, body).await;
    assert_eq!(o.stdout, bytes);
    // Absent stdin is /dev/null: `cat` ends at once.
    let o = both(&f, json!({ "command": "cat" })).await;
    assert_eq!(o.stdout, b"");
    // Not base64 (and unpadded base64): refused before anything runs.
    for bad in ["not base64!", "YQ", "YQ=\n="] {
        let marker = f.execd.dir.path().join("stdin-ran");
        let mut body = sh(&format!("touch {}; cat", marker.display()));
        body["stdin"] = json!(bad);
        both_refused(&f, body, 400, "invalid_request").await;
        assert!(!marker.exists(), "{bad:?}: the command ran");
    }
}

/// row: 1
#[tokio::test]
async fn one_shot_cwd_defaults_to_the_root() {
    let f = start().await;
    let root = f.execd.dir.path().canonicalize().unwrap();
    let o = both(&f, sh("pwd -P")).await;
    assert_eq!(o.stdout, format!("{}\n", root.display()).into_bytes());
    let sub = root.join("sub dir");
    std::fs::create_dir(&sub).unwrap();
    let mut body = sh("pwd -P");
    body["cwd"] = json!(sub.to_str().unwrap());
    let o = both(&f, body).await;
    assert_eq!(o.stdout, format!("{}\n", sub.display()).into_bytes());
    // Arguments reach the program as given, with no shell between.
    let o = both(
        &f,
        json!({ "command": "printf", "args": ["%s|", "a b", "$HOME", ""] }),
    )
    .await;
    assert_eq!(o.stdout, b"a b|$HOME||");
}

/// row: 1
#[tokio::test]
async fn one_shot_env_reaches_the_command_and_the_server_keeps_its_own() {
    let f = start().await;
    let mut body = sh("printf '%s,%s,%s' \"$A\" \"$HOME\" \"$_EMPTY-set\"");
    body["env"] = json!({ "A": "b c", "HOME": "/request/home", "_EMPTY": "" });
    let o = both(&f, body).await;
    // The request's env wins over HOME; an empty value is set.
    assert_eq!(o.stdout, b"b c,/request/home,-set");
    // No EXECD_* of the server's (the bearer among them) reaches a command.
    let o = both(&f, sh("env | grep '^EXECD_'; echo done")).await;
    assert_eq!(o.stdout, b"done\n");
    // The most the rules allow, accepted: 128 variables, a 256-byte name.
    let many: serde_json::Map<String, Value> = (0..128)
        .map(|i| (format!("V{i}"), json!(i.to_string())))
        .collect();
    let mut body = sh("printenv V0 V127");
    body["env"] = Value::Object(many);
    assert_eq!(both(&f, body).await.stdout, b"0\n127\n");
    let long = format!("N{}", "x".repeat(255));
    let mut body = sh(&format!("printenv {long}"));
    body["env"] = json!({ long.clone(): "v" });
    assert_eq!(both(&f, body).await.stdout, b"v\n");
}

/// row: 1
#[tokio::test]
async fn one_shot_env_rules_each_refuse_without_running_or_quoting() {
    let f = start().await;
    let secret = "sekret-value-Zz9";
    let too_many: serde_json::Map<String, Value> =
        (0..129).map(|i| (format!("V{i}"), json!("x"))).collect();
    let cases: Vec<(&str, Value)> = vec![
        ("not an object", json!("A=b")),
        ("an array", json!([["A", "b"]])),
        ("more than 128", Value::Object(too_many)),
        ("value not a string", json!({ "A": 1 })),
        ("value null", json!({ "A": null })),
        ("name starts with a digit", json!({ "1A": "b" })),
        ("name has a dash", json!({ "A-B": "b" })),
        ("empty name", json!({ "": "b" })),
        ("name has a space", json!({ "A B": "b" })),
        ("name over 256 bytes", json!({ "N".repeat(257): "b" })),
        ("reserved EXECD_ name", json!({ "EXECD_BEARER": secret })),
        ("reserved EXECD_ prefix", json!({ "EXECD_X": secret })),
        ("NUL in a value", json!({ "A": format!("{secret}\u{0}x") })),
        (
            "over 32768 bytes",
            json!({ "A": secret.repeat(32768 / secret.len() + 1) }),
        ),
    ];
    for (name, env) in cases {
        let marker = f.execd.dir.path().join("env-ran");
        let mut body = sh(&format!("touch {}", marker.display()));
        body["env"] = env;
        let r = both_refused(&f, body, 400, "invalid_request").await;
        let text = String::from_utf8_lossy(&r.body);
        assert!(
            !text.contains(secret),
            "{name}: the error quotes a value: {text}"
        );
        assert!(!marker.exists(), "{name}: the command ran");
    }
}

/// row: 1
#[tokio::test]
async fn one_shot_output_cap_is_16_mib_across_both_pipes() {
    let f = start().await;
    // Exactly the cap is an answer.
    let r = f
        .rest
        .json(
            "POST",
            "/v1/exec",
            &json!({ "command": "head", "args": ["-c", CAP.to_string(), "/dev/zero"] }),
        )
        .await;
    assert_eq!(out(&r).stdout.len(), CAP);
    // One byte more is a 422 whose command ran, on stdout alone, and across the two pipes.
    for (name, script) in [
        ("stdout", format!("head -c {} /dev/zero", CAP + 1)),
        (
            "both",
            format!(
                "head -c {} /dev/zero; head -c {} /dev/zero >&2",
                CAP / 2,
                CAP / 2 + 1
            ),
        ),
    ] {
        let marker = f.execd.dir.path().join(format!("cap-{name}"));
        let body = sh(&format!("touch {}; {script}", marker.display()));
        let r = f.rest.json("POST", "/v1/exec", &body).await;
        assert_error(&r, 422, "output_too_large");
        assert!(marker.exists(), "{name}: the command did not run");
        let msg = r.json()["error"]["message"].as_str().unwrap().to_string();
        assert!(msg.contains(&CAP.to_string()), "{name}: {msg}");
        let p = f.rest.rpc(&body).await;
        assert_eq!(p.status, 422, "{name}: the RPC");
        assert!(p.json()["error"].is_string());
    }
}

/// row: 1
#[tokio::test]
async fn one_shot_longer_than_a_beat_commits_200_and_spaces_first() {
    let f = start().await;
    let hdr = [("Keepalive-Ping-Interval", "1")];
    let body = sh("sleep 2.5; echo done; exit 3").to_string();
    for (path, name) in [("/v1/exec", "rest"), ("/", "rpc")] {
        let t = Instant::now();
        let s = f
            .rest
            .open(
                "POST",
                path,
                &[hdr[0], ("Content-Type", "application/json")],
                body.as_bytes(),
            )
            .await;
        assert_eq!(s.status, 200, "{name}");
        assert!(
            t.elapsed() < Duration::from_millis(2000),
            "{name}: the headers waited for the command: {:?}",
            t.elapsed()
        );
        assert!(
            s.header("content-type")
                .unwrap()
                .starts_with("application/json"),
            "{name}"
        );
        assert_eq!(s.header("cache-control"), Some("no-store"), "{name}");
        assert_eq!(s.header("x-accel-buffering"), Some("no"), "{name}");
        let bytes = s.bytes().await;
        let spaces = bytes.iter().take_while(|b| **b == b' ').count();
        assert_eq!(
            spaces, 1,
            "{name}: headers at 1 s, one space at 2 s, the answer at 2.5 s"
        );
        let v: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["exit_code"], 3, "{name}");
        assert_eq!(unb64(&v["stdout"]), b"done\n", "{name}");
    }
    // A command that answers within the beat gets its answer with no spaces.
    let r = f.rest.json("POST", "/v1/exec", &sh("echo quick")).await;
    assert!(r.body.starts_with(b"{"), "{:?}", r.body);
    // After the headers a status cannot change: a 422's answer is the error body under 200, in
    // REST's error shape; the RPC's stays a sentence.
    let big = sh(&format!("sleep 1.5; head -c {} /dev/zero", CAP + 1)).to_string();
    let s = f
        .rest
        .open("POST", "/v1/exec", &[hdr[0]], big.as_bytes())
        .await;
    assert_eq!(s.status, 200);
    let v: Value = serde_json::from_slice(&s.bytes().await).unwrap();
    assert_eq!(v["error"]["code"], "output_too_large", "{v}");
    assert!(!v["error"]["message"].as_str().unwrap().is_empty());
    let s = f.rest.open("POST", "/", &[hdr[0]], big.as_bytes()).await;
    assert_eq!(s.status, 200);
    let v: Value = serde_json::from_slice(&s.bytes().await).unwrap();
    assert!(v["error"].is_string(), "{v}");
}

/// row: 1
#[tokio::test]
async fn one_shot_client_that_leaves_kills_the_group() {
    let f = start().await;
    let pidfile = f.execd.dir.path().join("oneshot-pid");
    let body = grandchild(&pidfile).to_string();
    let s = f
        .rest
        .open(
            "POST",
            "/v1/exec",
            &[
                ("Keepalive-Ping-Interval", "1"),
                ("Content-Type", "application/json"),
            ],
            body.as_bytes(),
        )
        .await;
    assert_eq!(s.status, 200);
    let pid = read_pid(&pidfile).await;
    assert!(!gone(pid));
    drop(s);
    wait_gone(pid, "one-shot hang-up").await;
}

/// row: 1
#[tokio::test]
async fn one_shot_body_errors_use_the_error_shape() {
    let f = start().await;
    // Not JSON, not an object, no command, wrong types: 400, and the RPC refuses the same bodies.
    for (name, raw) in [
        ("not json", &b"{"[..]),
        ("an array", b"[]"),
        ("no command", b"{}"),
        ("args not strings", br#"{"command":"true","args":[1]}"#),
        (
            "timeout a string",
            br#"{"command":"true","timeout_ms":"5"}"#,
        ),
    ] {
        let r = f
            .rest
            .call(
                "POST",
                "/v1/exec",
                &[("Content-Type", "application/json")],
                raw,
            )
            .await;
        assert_error(&r, 400, "invalid_request");
        let p = f.rest.call("POST", "/", &[], raw).await;
        assert_eq!(p.status, 400, "{name}: the RPC");
    }
    // A typo is refused by name; the RPC runs it and ignores it.
    let body = json!({ "command": "true", "timeout": 5 });
    let r = f.rest.json("POST", "/v1/exec", &body).await;
    assert_error(&r, 400, "unknown_field");
    assert!(
        r.json()["error"]["message"]
            .as_str()
            .unwrap()
            .contains("timeout")
    );
    assert_eq!(f.rest.rpc(&body).await.status, 200);
}

// ---------------------------------------------------------------- stream (row 2)

#[derive(Debug, PartialEq)]
struct Run {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    /// Every frame that is not output or a heartbeat, in order.
    ends: Vec<Value>,
}

fn fold(frames: &[Value]) -> Run {
    let (mut stdout, mut stderr, mut ends) = (Vec::new(), Vec::new(), Vec::new());
    for f in frames {
        let o = f.as_object().unwrap();
        if o.is_empty() {
            continue;
        }
        assert_eq!(o.len(), 1, "a frame has one member: {f}");
        if let Some(b) = o.get("stdout") {
            let b = unb64(b);
            assert!(
                !b.is_empty() && b.len() <= 16 * 1024,
                "frame of {} bytes",
                b.len()
            );
            stdout.extend(b);
        } else if let Some(b) = o.get("stderr") {
            let b = unb64(b);
            assert!(
                !b.is_empty() && b.len() <= 16 * 1024,
                "frame of {} bytes",
                b.len()
            );
            stderr.extend(b);
        } else {
            ends.push(f.clone());
        }
    }
    Run {
        stdout,
        stderr,
        ends,
    }
}

fn stream_body(mut body: Value) -> Value {
    body["stream"] = json!(true);
    body
}

/// The same stream over `/v1/exec` and the RPC; the REST response is NDJSON with the stream headers.
async fn stream_both(f: &Fix, body: Value) -> Run {
    let body = stream_body(body);
    let s = f
        .rest
        .open(
            "POST",
            "/v1/exec",
            &[("Content-Type", "application/json")],
            body.to_string().as_bytes(),
        )
        .await;
    assert_eq!(s.status, 200);
    assert_eq!(s.header("content-type"), Some("application/x-ndjson"));
    assert_eq!(s.header("cache-control"), Some("no-store"));
    assert_eq!(s.header("x-accel-buffering"), Some("no"));
    let r = fold(&s.rest().await);
    let p = f.rest.rpc(&body).await;
    assert_eq!(p.status, 200);
    let rpc = fold(&p.frames());
    assert_eq!(r, rpc, "REST and RPC streams differ");
    r
}

/// row: 2
#[tokio::test]
async fn stream_carries_output_frames_then_one_exit_code() {
    let f = start().await;
    let r = stream_both(
        &f,
        sh(r"printf '\377\376\000a'; printf 'e\303' >&2; exit 7"),
    )
    .await;
    assert_eq!(r.stdout, b"\xff\xfe\x00a");
    assert_eq!(r.stderr, b"e\xc3");
    assert_eq!(r.ends, vec![json!({ "exit_code": 7 })]);
    let r = stream_both(&f, sh("true")).await;
    assert_eq!((r.stdout.len(), r.stderr.len()), (0, 0));
    assert_eq!(r.ends, vec![json!({ "exit_code": 0 })]);
}

/// row: 2
#[tokio::test]
async fn stream_frames_are_at_most_16_kib_and_the_final_frame_is_last() {
    let f = start().await;
    let n = 300 * 1024;
    let body = stream_body(sh(&format!(
        "head -c {n} /dev/zero; head -c {n} /dev/zero >&2"
    )));
    let s = f
        .rest
        .open("POST", "/v1/exec", &[], body.to_string().as_bytes())
        .await;
    assert_eq!(s.status, 200);
    let frames = s.rest().await;
    let run = fold(&frames); // asserts every output frame is 1..=16 KiB
    assert_eq!((run.stdout.len(), run.stderr.len()), (n, n));
    assert_eq!(frames.last().unwrap(), &json!({ "exit_code": 0 }));
    assert_eq!(run.ends.len(), 1);
}

/// row: 2
#[tokio::test]
async fn stream_signal_frame_and_timed_out_frame_are_final() {
    let f = start().await;
    let r = stream_both(&f, sh("echo hi; kill -KILL $$")).await;
    assert_eq!(r.stdout, b"hi\n");
    assert_eq!(r.ends, vec![json!({ "signal": 9 })]);
    let r = stream_both(&f, sh("kill -TERM $$")).await;
    assert_eq!(r.ends, vec![json!({ "signal": 15 })]);

    let pidfile = f.execd.dir.path().join("timeout-pid");
    let mut body = stream_body(grandchild(&pidfile));
    body["timeout_ms"] = json!(500);
    let t = Instant::now();
    let s = f
        .rest
        .open("POST", "/v1/exec", &[], body.to_string().as_bytes())
        .await;
    assert_eq!(s.status, 200);
    let run = fold(&s.rest().await);
    assert!(t.elapsed() < Duration::from_secs(10));
    assert_eq!(run.stdout, b"ready\n");
    assert_eq!(run.ends, vec![json!({ "timed_out": true })]);
    wait_gone(read_pid(&pidfile).await, "stream timeout").await;
}

/// row: 2
#[tokio::test]
async fn stream_spawn_failure_is_a_stderr_frame_and_127_or_126() {
    let f = start().await;
    let r = stream_both(&f, json!({ "command": "no-such-program-xyz" })).await;
    assert_eq!(r.stderr, b"execd: no-such-program-xyz: command not found\n");
    assert_eq!(r.ends, vec![json!({ "exit_code": 127 })]);
    let r = stream_both(&f, json!({ "command": "true", "cwd": "/no/such/dir-xyz" })).await;
    assert_eq!(r.ends, vec![json!({ "exit_code": 127 })]);
    let script = f.execd.dir.path().join("not-executable");
    std::fs::write(&script, "#!/bin/sh\n").unwrap();
    std::fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o644)).unwrap();
    let r = stream_both(&f, json!({ "command": script.to_str().unwrap() })).await;
    assert_eq!(r.ends, vec![json!({ "exit_code": 126 })]);
}

/// row: 2
#[tokio::test]
async fn stream_says_shell_exit_when_the_group_outlives_the_shell() {
    let f = start().await;
    let body = stream_body(sh("echo out; sleep 2 & exit 3"));
    let t = Instant::now();
    let mut s = f
        .rest
        .open("POST", "/v1/exec", &[], body.to_string().as_bytes())
        .await;
    assert_eq!(s.status, 200);
    let mut frames = Vec::new();
    let mut shell_exit_at = None;
    while let Some(fr) = s.next(Duration::from_secs(10)).await {
        if fr.get("shell_exit").is_some() {
            shell_exit_at = Some(t.elapsed());
        }
        frames.push(fr);
    }
    let run = fold(&frames);
    assert_eq!(run.stdout, b"out\n");
    assert_eq!(
        run.ends,
        vec![json!({ "shell_exit": 3 }), json!({ "exit_code": 3 })]
    );
    assert!(
        shell_exit_at.unwrap() < Duration::from_millis(1800),
        "shell_exit waited for the group: {shell_exit_at:?}"
    );
    // The RPC says the same.
    let p = f.rest.rpc(&body).await;
    assert_eq!(fold(&p.frames()).ends, run.ends);
}

/// row: 2
#[tokio::test]
async fn stream_refuses_before_streaming_with_the_error_shape() {
    let f = start().await;
    let marker = f.execd.dir.path().join("stream-ran");
    let mut body = stream_body(sh(&format!("touch {}", marker.display())));
    body["env"] = json!({ "EXECD_X": "1" });
    let r = f.rest.json("POST", "/v1/exec", &body).await;
    assert_error(&r, 400, "invalid_request");
    assert!(!marker.exists());
    body["env"] = json!({});
    body["typo"] = json!(1);
    let r = f.rest.json("POST", "/v1/exec", &body).await;
    assert_error(&r, 400, "unknown_field");
    assert!(!marker.exists());
}

/// row: 2
#[tokio::test]
async fn stream_cwd_and_env_apply() {
    let f = start().await;
    let sub = f.execd.dir.path().canonicalize().unwrap().join("s");
    std::fs::create_dir(&sub).unwrap();
    let mut body = sh("pwd -P; printf %s \"$A\"");
    body["cwd"] = json!(sub.to_str().unwrap());
    body["env"] = json!({ "A": "x y" });
    let r = stream_both(&f, body).await;
    assert_eq!(r.stdout, format!("{}\nx y", sub.display()).into_bytes());
}

/// row: 2
#[tokio::test]
async fn stream_hang_up_kills_the_whole_process_group() {
    let f = start().await;
    let pidfile = f.execd.dir.path().join("stream-pid");
    let body = stream_body(grandchild(&pidfile));
    let mut s = f
        .rest
        .open("POST", "/v1/exec", &[], body.to_string().as_bytes())
        .await;
    assert_eq!(s.status, 200);
    let first = s.next(Duration::from_secs(10)).await.unwrap();
    assert_eq!(first, json!({ "stdout": b64(b"ready\n") }));
    let pid = read_pid(&pidfile).await;
    assert!(!gone(pid), "the grandchild should be running");
    drop(s);
    wait_gone(pid, "stream hang-up").await;
}

/// row: 2
#[tokio::test]
async fn stream_refuses_stdin_by_name_and_does_not_run() {
    let f = start().await;
    let marker = f.execd.dir.path().join("stream-stdin-ran");
    let mut body = stream_body(sh(&format!("touch {}", marker.display())));
    body["stdin"] = json!(b64(b"x"));
    let r = f.rest.json("POST", "/v1/exec", &body).await;
    assert_error(&r, 400, "invalid_request");
    assert!(
        r.json()["error"]["message"]
            .as_str()
            .unwrap()
            .contains("stdin")
    );
    assert!(!marker.exists());
}
