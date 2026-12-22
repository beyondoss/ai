//! A one-shot command is one-shot: when its answer is sent, everything it started is stopped (in its
//! group, or gone from it by `setsid`), and the answer names each in `background`. A command that
//! left nothing running has no such field.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::time::Duration;

use serde_json::{Value, json};
use support::Execd;
use support::http::post;

async fn run(e: &Execd, script: &str) -> Value {
    let a = post(
        std::net::SocketAddr::V4(e.addr),
        &[],
        &json!({ "command": "sh", "args": ["-c", script], "timeout_ms": 30000 }),
    )
    .await;
    assert_eq!(a.status, 200);
    a.json()
}

/// The live (non-zombie) processes whose command line holds `needle`.
fn alive(needle: &str) -> Vec<u32> {
    let me = std::process::id();
    std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter_map(|e| e.file_name().to_str()?.parse::<u32>().ok())
        .filter(|&p| p != me)
        .filter(|&p| {
            let cmd = std::fs::read(format!("/proc/{p}/cmdline")).unwrap_or_default();
            let stat = std::fs::read_to_string(format!("/proc/{p}/stat")).unwrap_or_default();
            let zombie = stat
                .rsplit_once(')')
                .is_some_and(|(_, r)| r.trim_start().starts_with('Z'));
            !zombie && String::from_utf8_lossy(&cmd).contains(needle)
        })
        .collect()
}

async fn check(e: &Execd, tag: &str, bg: &str) {
    // The server is a shell loop whose argv0 is `sh`; its command line carries `tag`.
    let loop_ =
        format!("i=0; while [ $i -lt 2000 ]; do echo {tag}$i; i=$((i+1)); sleep 0.05; done");
    let body = run(e, &format!("{bg}sh -c '{loop_}' & echo launched")).await;
    let named = body["background"]
        .as_array()
        .unwrap_or_else(|| panic!("no `background` in {body}"));
    assert!(!named.is_empty(), "{body}");
    for n in named {
        assert!(n["pid"].as_u64().unwrap() > 0, "{body}");
        assert!(!n["argv0"].as_str().unwrap().is_empty(), "{body}");
    }
    // `setsid` execs the server, and the answer may catch it either side of that.
    assert!(
        named
            .iter()
            .any(|n| n["argv0"] == "sh" || n["argv0"] == "setsid"),
        "{body}"
    );
    // It is gone when the answer arrives; allow the reaper a moment, not a second.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        alive(tag).is_empty(),
        "the server is still running: {:?}",
        alive(tag)
    );
}

#[tokio::test]
async fn a_backgrounded_server_is_stopped_and_named() {
    // Fenced: execd as root makes the command a cgroup.
    check(&Execd::start_as_root(&[], &[]), "fateplain", "").await;
}

#[tokio::test]
async fn a_setsid_server_is_stopped_and_named() {
    check(&Execd::start_as_root(&[], &[]), "fatesetsid", "setsid ").await;
}

/// Where no cgroup can be made, what stays in the command's group is still stopped and named.
#[tokio::test]
async fn an_unfenced_one_shot_still_stops_and_names_its_group() {
    check(&Execd::start_unfenced(&[], &[]), "fateunfenced", "").await;
}

#[tokio::test]
async fn a_command_that_leaves_nothing_has_no_background_field() {
    let body = run(&Execd::start(&[], &[]), "echo hi").await;
    assert_eq!(body["exit_code"], 0);
    assert!(body.get("background").is_none(), "{body}");
}

fn unb64(v: &Value) -> String {
    use base64::Engine as _;
    let b = base64::engine::general_purpose::STANDARD
        .decode(v.as_str().unwrap())
        .unwrap();
    String::from_utf8(b).unwrap()
}

async fn ask(e: &Execd, body: Value) -> Value {
    let a = post(std::net::SocketAddr::V4(e.addr), &[], &body).await;
    assert_eq!(a.status, 200);
    a.json()
}

/// The command is born in the cgroup it was lent: `/proc/self/cgroup` of its own process names a
/// job's.
#[tokio::test]
async fn a_fenced_one_shot_is_born_in_a_cgroup_of_its_own() {
    let e = Execd::start_as_root(&[], &[]);
    let body = ask(
        &e,
        json!({ "command": "cat", "args": ["/proc/self/cgroup"] }),
    )
    .await;
    assert_eq!(body["exit_code"], 0, "{body}");
    assert!(unb64(&body["stdout"]).contains("/job-"), "{body}");
    // The one before it left its cgroup empty and lent again: the next is born in it, alone.
    let again = ask(
        &e,
        json!({ "command": "cat", "args": ["/proc/self/cgroup"] }),
    )
    .await;
    assert!(unb64(&again["stdout"]).contains("/job-"), "{again}");
}

/// What a command's spawn can say, fenced as it was before: the program is looked for along the
/// request's `PATH`, the environment and the directory are the request's, a program that is not
/// there is 127 and one that cannot run is 126.
#[tokio::test]
async fn a_fenced_one_shots_spawn_is_a_spawns() {
    let e = Execd::start_as_root(&[], &[]);
    let dir = e.dir.path().to_path_buf();
    let nope = ask(&e, json!({ "command": "no-such-program-fate" })).await;
    assert_eq!(nope["exit_code"], 127, "{nope}");
    let no_path = ask(
        &e,
        json!({ "command": "cat", "env": { "PATH": "/nonexistent" } }),
    )
    .await;
    assert_eq!(no_path["exit_code"], 127, "{no_path}");
    let on_path = ask(
        &e,
        json!({ "command": "env", "env": { "PATH": "/usr/bin:/bin", "FATE_X": "1" } }),
    )
    .await;
    assert!(unb64(&on_path["stdout"]).contains("FATE_X=1"), "{on_path}");
    let no_cwd = ask(&e, json!({ "command": "true", "cwd": dir.join("missing") })).await;
    assert_eq!(no_cwd["exit_code"], 127, "{no_cwd}");
    assert!(unb64(&no_cwd["stderr"]).contains("cwd"), "{no_cwd}");
    let plain = dir.join("plain");
    std::fs::write(&plain, "x").unwrap();
    let denied = ask(&e, json!({ "command": plain })).await;
    assert_eq!(denied["exit_code"], 126, "{denied}");
    let cwd = ask(&e, json!({ "command": "pwd", "cwd": "/tmp" })).await;
    assert_eq!(unb64(&cwd["stdout"]), "/tmp\n", "{cwd}");
    // Standard input reaches it; and a command that closes its output is not a hang.
    let cat = ask(&e, json!({ "command": "cat", "stdin": "aGk=" })).await;
    assert_eq!(unb64(&cat["stdout"]), "hi", "{cat}");
}
