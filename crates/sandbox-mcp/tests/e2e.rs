//! sandbox-mcp driven the way an outside agent drives it: a generic MCP client launches the real
//! binary, lists its tools, and uses a sandbox through them. The sandbox is the exec double
//! (`beyond_test_support::exec_mock`), which runs real commands on this host under a temp root.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use beyond_test_support::exec_mock::ExecMock;
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ReadResourceRequestParams, ResourceContents,
};
use rmcp::service::{Peer, RunningService};
use rmcp::transport::TokioChildProcess;
use rmcp::{RoleClient, ServiceExt as _};
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_sandbox-mcp");
/// Nothing in these tests may take longer than this; a hang is a failure.
const DEADLINE: Duration = Duration::from_secs(60);

fn server_command(url: &str) -> tokio::process::Command {
    let mut cmd = tokio::process::Command::new(BIN);
    for k in [
        "SANDBOX_TOKEN",
        "SANDBOX_TRAFFIC_TOKEN",
        "SANDBOX_TOKEN_CMD",
        "SANDBOX_CAPS",
        "SANDBOX_MCP_LISTEN",
        "SANDBOX_LOCAL_ROOT",
    ] {
        cmd.env_remove(k);
    }
    cmd.env("SANDBOX_URL", url).kill_on_drop(true);
    cmd
}

async fn connect(url: &str) -> RunningService<RoleClient, ()> {
    let transport = TokioChildProcess::new(server_command(url)).unwrap();
    ().serve(transport).await.unwrap()
}

async fn call(peer: &Peer<RoleClient>, tool: &str, args: Value) -> CallToolResult {
    let params = CallToolRequestParams::new(tool.to_string())
        .with_arguments(args.as_object().unwrap().clone());
    peer.call_tool(params).await.unwrap()
}

fn ok(r: &CallToolResult) -> &Value {
    assert_ne!(
        r.is_error,
        Some(true),
        "tool failed: {:?}",
        r.structured_content
    );
    r.structured_content.as_ref().unwrap()
}

fn error_kind(r: &CallToolResult) -> String {
    assert_eq!(
        r.is_error,
        Some(true),
        "expected a tool error: {:?}",
        r.structured_content
    );
    r.structured_content
        .as_ref()
        .unwrap_or_else(|| panic!("no structured error: {r:?}"))["error"]["kind"]
        .as_str()
        .unwrap()
        .to_string()
}

async fn sandbox() -> (tempfile::TempDir, ExecMock) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let mock = ExecMock::start(&root).await;
    (dir, mock)
}

#[tokio::test]
async fn upload_collision_preserves_every_destination_entry() {
    let (remote, mock) = sandbox().await;
    let local = tempfile::tempdir().unwrap();
    let dest = remote.path().canonicalize().unwrap().join("dst +?");
    std::fs::create_dir_all(dest.join("z.txt")).unwrap();
    std::fs::write(dest.join("z.txt/keep"), "keep").unwrap();
    std::fs::write(dest.join("a.txt"), "old").unwrap();
    for name in ["a.txt", "b.txt", "z.txt"] {
        std::fs::write(local.path().join(name), "new").unwrap();
    }
    let mut cmd = server_command(&mock.url);
    cmd.env("SANDBOX_LOCAL_ROOT", local.path());
    let client = ().serve(TokioChildProcess::new(cmd).unwrap()).await.unwrap();
    let result = call(
        client.peer(),
        "upload",
        json!({"local":".","remote_dir":dest}),
    )
    .await;
    assert_eq!(std::fs::read(dest.join("a.txt")).unwrap(), b"old");
    assert!(!dest.join("b.txt").exists());
    assert_eq!(std::fs::read(dest.join("z.txt/keep")).unwrap(), b"keep");
    assert_eq!(error_kind(&result), "conflict");
    let clean = call(
        client.peer(),
        "upload",
        json!({"local":".","remote_dir":dest,"only":["a.txt"]}),
    )
    .await;
    assert_eq!(ok(&clean)["files"], 1);
    assert_eq!(std::fs::read(dest.join("a.txt")).unwrap(), b"new");
    assert!(!dest.join("b.txt").exists());
}

#[tokio::test]
async fn upload_aborts_when_the_local_source_fails_after_multiple_chunks() {
    let (remote, mock) = sandbox().await;
    let local = tempfile::tempdir().unwrap();
    let dest = remote.path().canonicalize().unwrap().join("dst");
    std::fs::create_dir(&dest).unwrap();
    std::fs::write(dest.join("first"), "original").unwrap();
    std::fs::write(local.path().join("first"), vec![42u8; 1024 * 1024]).unwrap();
    let mut cmd = server_command(&mock.url);
    cmd.env("SANDBOX_LOCAL_ROOT", local.path());
    let client = ().serve(TokioChildProcess::new(cmd).unwrap()).await.unwrap();
    let result = call(
        client.peer(),
        "upload",
        json!({"local":".","remote_dir":dest,"only":["first","missing"]}),
    )
    .await;
    assert_eq!(result.is_error, Some(true));
    assert_eq!(std::fs::read(dest.join("first")).unwrap(), b"original");
}

#[tokio::test]
async fn upload_refuses_a_missing_route_and_never_replays_after_a_lost_reply() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for (respond, kind) in [(true, "unsupported"), (false, "transport")] {
        let local = tempfile::tempdir().unwrap();
        let listener = beyond_test_support::ports::tokio_listener().await;
        let mut cmd = server_command(&format!("http://{}/exec", listener.local_addr().unwrap()));
        cmd.env("SANDBOX_LOCAL_ROOT", local.path());
        let client = ().serve(TokioChildProcess::new(cmd).unwrap()).await.unwrap();
        let endpoint = async {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut req = Vec::new();
            while !req.ends_with(b"\r\n0\r\n\r\n") {
                assert!(sock.read_buf(&mut req).await.unwrap() > 0);
            }
            assert!(req.starts_with(b"PUT /v1/files/archive?path=%2Ftmp%2Fdst "));
            if respond {
                sock.write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            }
            drop(sock);
            assert!(
                tokio::time::timeout(Duration::from_millis(300), listener.accept())
                    .await
                    .is_err()
            );
        };
        let action = call(
            client.peer(),
            "upload",
            json!({"local":".","remote_dir":"/tmp/dst"}),
        );
        let (result, ()) = tokio::time::timeout(DEADLINE, async { tokio::join!(action, endpoint) })
            .await
            .unwrap();
        assert_eq!(error_kind(&result), kind);
    }
}

#[tokio::test]
async fn an_agent_lists_the_tools_writes_a_file_runs_cat_and_reads_it_back() {
    tokio::time::timeout(DEADLINE, async {
        let (dir, mock) = sandbox().await;
        let root = dir.path().canonicalize().unwrap();
        let file = format!("{}/hello.txt", root.display());
        let client = connect(&mock.url).await;
        let peer = client.peer();

        let tools = peer.list_all_tools().await.unwrap();
        assert!(
            tools.iter().any(|t| t.name == "exec"),
            "exec is always present"
        );
        assert_eq!(
            tools.len(),
            18,
            "upload and download need SANDBOX_LOCAL_ROOT"
        );

        let w = call(
            peer,
            "write_file",
            json!({"path": file, "content": "héllo\n"}),
        )
        .await;
        assert_eq!(ok(&w)["bytes"], 7);

        let cat = call(peer, "exec", json!({ "command": format!("cat {file}") })).await;
        let cat = ok(&cat);
        assert_eq!(cat["exit_code"], 0);
        assert_eq!(cat["stdout"], "héllo\n");

        let r = call(peer, "read_file", json!({ "path": file })).await;
        let r = ok(&r);
        assert_eq!(r["content"], "héllo\n");
        assert_eq!(r["encoding"], "utf8");
        assert_eq!(r["eof"], true);

        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn files_edit_list_search_and_stat_work_through_the_tools() {
    tokio::time::timeout(DEADLINE, async {
        let (dir, mock) = sandbox().await;
        let root = dir.path().canonicalize().unwrap();
        let p = |name: &str| format!("{}/{name}", root.display());
        let client = connect(&mock.url).await;
        let peer = client.peer();

        ok(&call(peer, "mkdir", json!({"path": p("src/deep")})).await);
        ok(&call(
            peer,
            "write_file",
            json!({"path": p("src/a.txt"), "content": "one\ntwo\nthree\n"}),
        )
        .await);
        ok(&call(
            peer,
            "write_file",
            json!({"path": p("src/.hidden"), "content": "x"}),
        )
        .await);

        let e = call(
            peer,
            "edit_file",
            json!({"path": p("src/a.txt"), "old_str": "two", "new_str": "2"}),
        )
        .await;
        assert_eq!(ok(&e)["replacements"], 1);
        let r = call(peer, "read_file", json!({"path": p("src/a.txt")})).await;
        assert_eq!(ok(&r)["content"], "one\n2\nthree\n");

        // An edit that does not match exactly once is an error the agent can read, and writes nothing.
        let none = call(
            peer,
            "edit_file",
            json!({"path": p("src/a.txt"), "old_str": "zzz", "new_str": "y"}),
        )
        .await;
        assert_eq!(error_kind(&none), "invalid_request");
        let twice = call(
            peer,
            "edit_file",
            json!({"path": p("src/a.txt"), "old_str": "e", "new_str": "E"}),
        )
        .await;
        assert_eq!(error_kind(&twice), "invalid_request");

        let l = call(peer, "list_dir", json!({"path": p("src")})).await;
        let names: Vec<&str> = ok(&l)["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["a.txt", "deep"]);
        let l = call(
            peer,
            "list_dir",
            json!({"path": p("src"), "include_hidden": true, "limit": 1}),
        )
        .await;
        assert_eq!(ok(&l)["truncated"], true);

        let s = call(
            peer,
            "search",
            json!({"pattern": "thr", "path": p("src"), "context": 1}),
        )
        .await;
        let s = ok(&s);
        assert!(
            ["rg", "grep", "busybox-grep"].contains(&s["search_engine"].as_str().unwrap()),
            "{s}"
        );
        let hits = s["hits"].as_array().unwrap();
        assert!(
            hits.iter()
                .any(|h| h["is_match"] == true && h["text"] == "three")
        );
        assert!(
            hits.iter()
                .any(|h| h["is_match"] == false && h["text"] == "2")
        );

        let st = call(peer, "stat", json!({"path": p("src/a.txt")})).await;
        let st = ok(&st);
        assert_eq!(
            (st["exists"].clone(), st["kind"].clone(), st["size"].clone()),
            (json!(true), json!("file"), json!(12))
        );
        let gone = call(peer, "stat", json!({"path": p("nope")})).await;
        assert_eq!(ok(&gone)["exists"], false);

        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn write_file_guarded_by_the_mtime_from_stat_refuses_a_lost_update() {
    tokio::time::timeout(DEADLINE, async {
        let (dir, mock) = sandbox().await;
        let root = dir.path().canonicalize().unwrap();
        let f = format!("{}/g.txt", root.display());
        let client = connect(&mock.url).await;
        let peer = client.peer();

        // create_only: the first write makes the file, the second finds it there.
        ok(&call(
            peer,
            "write_file",
            json!({"path": f, "content": "v1", "create_only": true}),
        )
        .await);
        let r = call(
            peer,
            "write_file",
            json!({"path": f, "content": "x", "create_only": true}),
        )
        .await;
        assert_eq!(error_kind(&r), "conflict");

        let detail = r.structured_content.as_ref().unwrap()["error"]["detail"]
            .as_str()
            .unwrap();
        assert!(detail.contains("already exists") && detail.contains("create_only"));
        assert_eq!(std::fs::read_to_string(&f).unwrap(), "v1");

        // The mtime stat returns is fractional, and writing against it works.
        let st = call(peer, "stat", json!({ "path": f })).await;
        let m = ok(&st)["mtime"].as_f64().unwrap();
        assert!(m > 1.0e9);
        ok(&call(
            peer,
            "write_file",
            json!({"path": f, "content": "v2", "if_unchanged_since": m}),
        )
        .await);

        // The file changed, so the same (now stale) mtime is a conflict that writes nothing.
        let r = call(
            peer,
            "write_file",
            json!({"path": f, "content": "v3", "if_unchanged_since": m}),
        )
        .await;
        assert_eq!(error_kind(&r), "conflict");
        let r = call(peer, "read_file", json!({ "path": f })).await;
        assert_eq!(ok(&r)["content"], "v2");

        // A removed file is a conflict too; the two guards do not combine; a negative mtime is refused.
        let gone = format!("{}/none.txt", root.display());
        let r = call(
            peer,
            "write_file",
            json!({"path": gone, "content": "x", "if_unchanged_since": m}),
        )
        .await;
        assert_eq!(error_kind(&r), "conflict");
        let r = call(
            peer,
            "write_file",
            json!({"path": f, "content": "x", "if_unchanged_since": m, "create_only": true}),
        )
        .await;
        assert_eq!(error_kind(&r), "invalid_request");
        let r = call(
            peer,
            "write_file",
            json!({"path": f, "content": "x", "if_unchanged_since": -1.0}),
        )
        .await;
        assert_eq!(error_kind(&r), "invalid_request");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn binary_files_travel_as_base64_and_a_cut_character_is_left_for_the_next_read() {
    tokio::time::timeout(DEADLINE, async {
        let (dir, mock) = sandbox().await;
        let file = format!("{}/bin", dir.path().canonicalize().unwrap().display());
        let client = connect(&mock.url).await;
        let peer = client.peer();

        // "é" is two bytes; a 2-byte window starting at "a" ends inside it.
        ok(&call(peer, "write_file", json!({"path": file, "content": "aé"})).await);
        let r = call(peer, "read_file", json!({"path": file, "max": 2})).await;
        let r = ok(&r);
        assert_eq!(
            (
                r["content"].clone(),
                r["bytes"].clone(),
                r["next_offset"].clone(),
                r["eof"].clone()
            ),
            (json!("a"), json!(1), json!(1), json!(false))
        );
        let r = call(peer, "read_file", json!({"path": file, "offset": 1})).await;
        assert_eq!(ok(&r)["content"], "é");

        ok(&call(
            peer,
            "write_file",
            json!({"path": file, "content_base64": "/wCA"}),
        )
        .await);
        let r = call(peer, "read_file", json!({ "path": file })).await;
        let r = ok(&r);
        assert_eq!(
            (r["encoding"].clone(), r["content"].clone()),
            (json!("base64"), json!("/wCA"))
        );

        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failures_are_tool_results_with_the_spec_kind_never_protocol_errors() {
    tokio::time::timeout(DEADLINE, async {
        let (dir, mock) = sandbox().await;
        let root = dir.path().canonicalize().unwrap();
        let client = connect(&mock.url).await;
        let peer = client.peer();

        let r = call(
            peer,
            "read_file",
            json!({ "path": format!("{}/missing", root.display()) }),
        )
        .await;
        assert_eq!(error_kind(&r), "not_found");
        let r = call(
            peer,
            "read_file",
            json!({"path": root.display().to_string()}),
        )
        .await;
        assert_eq!(error_kind(&r), "is_directory");
        let r = call(
            peer,
            "search",
            json!({"pattern": "(", "path": root.display().to_string()}),
        )
        .await;
        assert_eq!(error_kind(&r), "invalid_query");
        let r = call(peer, "job_output", json!({"id": "Not Valid"})).await;
        assert_eq!(error_kind(&r), "invalid_request");
        // Both content forms, and neither, are the agent's mistake to read, not a protocol error.
        let r = call(peer, "write_file", json!({"path": "/x"})).await;
        assert_eq!(error_kind(&r), "invalid_request");
        // A wrongly typed argument (the schema says a string) is also a result.
        let r = call(peer, "stat", json!({"path": 7})).await;
        assert_eq!(error_kind(&r), "invalid_request");

        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

/// Friction found driving the server with an off-the-shelf agent (OpenAI Agents SDK): each of these
/// cost it several tool calls.
#[tokio::test]
async fn write_file_makes_missing_parents_by_default_and_names_a_missing_one_when_asked_not_to() {
    tokio::time::timeout(DEADLINE, async {
        let (dir, mock) = sandbox().await;
        let root = dir.path().canonicalize().unwrap();
        let p = |name: &str| format!("{}/{name}", root.display());
        let client = connect(&mock.url).await;
        let peer = client.peer();

        // The default: `pkg/tests/test_a.py` needs no mkdir first, and a second write into the
        // directory just made takes the plain path.
        let w = call(
            peer,
            "write_file",
            json!({"path": p("pkg/tests/test_a.py"), "content": "x\n"}),
        )
        .await;
        assert_eq!(ok(&w)["bytes"], 2);
        let r = call(peer, "read_file", json!({"path": p("pkg/tests/test_a.py")})).await;
        assert_eq!(ok(&r)["content"], "x\n");
        ok(&call(
            peer,
            "write_file",
            json!({"path": p("pkg/tests/test_b.py"), "content": "y"}),
        )
        .await);
        // The guarded forms make parents too: create_only into a new tree.
        ok(&call(
            peer,
            "write_file",
            json!({"path": p("new/deep/f"), "content": "z", "create_only": true}),
        )
        .await);

        // Opting out: not_found, in plain words, naming the directory and no temp file.
        let r = call(
            peer,
            "write_file",
            json!({"path": p("nope/f"), "content": "x", "create_parents": false}),
        )
        .await;
        assert_eq!(error_kind(&r), "not_found");
        let detail = r.structured_content.as_ref().unwrap()["error"]["detail"]
            .as_str()
            .unwrap();
        assert!(
            detail.contains(&format!("parent directory {} does not exist", p("nope"))),
            "{detail}"
        );
        assert!(!detail.contains(".tmp."), "{detail}");
        let st = call(peer, "stat", json!({"path": p("nope")})).await;
        assert_eq!(ok(&st)["exists"], false, "a refused write made nothing");

        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn exec_takes_one_shell_command_line_and_refuses_an_argument_list() {
    tokio::time::timeout(DEADLINE, async {
        let (dir, mock) = sandbox().await;
        let root = dir.path().canonicalize().unwrap();
        let client = connect(&mock.url).await;
        let peer = client.peer();

        // The call models make: a whole command line, with a pipe, a quote and `&&`.
        let r = call(
            peer,
            "exec",
            json!({"command": "echo 'a b' | tr a-z A-Z && echo done >&2; exit 3", "cwd": root.display().to_string()}),
        )
        .await;
        let r = ok(&r);
        assert_eq!(
            (r["exit_code"].clone(), r["stdout"].clone(), r["stderr"].clone()),
            (json!(3), json!("A B\n"), json!("done\n"))
        );
        // A program that is not there is 127 and the shell names it.
        let r = call(peer, "exec", json!({"command": "no-such-program-xyz -q"})).await;
        let r = ok(&r);
        assert_eq!(r["exit_code"], 127);
        assert!(
            r["stderr"].as_str().unwrap().contains("no-such-program-xyz"),
            "{r}"
        );
        // stdin reaches the command.
        let r = call(peer, "exec", json!({"command": "cat", "stdin": "in"})).await;
        assert_eq!(ok(&r)["stdout"], "in");

        // The old shape is refused by name, with the fields that exist, instead of half-working.
        for tool in ["exec", "job_start"] {
            let r = call(peer, tool, json!({"command": "pytest", "args": ["-q"]})).await;
            assert_eq!(error_kind(&r), "invalid_request");
            let detail = r.structured_content.as_ref().unwrap()["error"]["detail"]
                .as_str()
                .unwrap();
            assert!(detail.contains("unknown field `args`"), "{tool}: {detail}");
        }
        // The schema says so too: a closed object whose `command` is a command line.
        let tools = peer.list_all_tools().await.unwrap();
        let exec = tools.iter().find(|t| t.name == "exec").unwrap();
        assert_eq!(exec.input_schema["additionalProperties"], false);
        assert!(exec.input_schema["properties"].get("args").is_none());

        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

/// The real execd behind the server: when a command cannot start the agent reads which part was
/// wrong (here the directory), not a bare OS error.
#[tokio::test]
async fn a_command_that_cannot_start_through_the_real_execd_names_what_failed() {
    tokio::time::timeout(DEADLINE, async {
        let dir = tempfile::tempdir().unwrap();
        let server = execd::serve(
            beyond_test_support::ports::tokio_listener().await,
            execd::Options::new(dir.path()),
        )
        .unwrap();
        let client = connect(&format!("http://{}/exec", server.local_addr())).await;
        let peer = client.peer();

        let r = call(
            peer,
            "exec",
            json!({"command": "pwd", "cwd": "/no/such/dir"}),
        )
        .await;
        let r = ok(&r);
        assert_eq!(r["exit_code"], 127);
        assert_eq!(
            r["stderr"],
            "execd: cwd /no/such/dir: No such file or directory\n"
        );
        // Through `sh -c` a missing program is the shell's 127, which also names it.
        let r = call(peer, "exec", json!({"command": "pytest -q"})).await;
        let r = ok(&r);
        assert_eq!(r["exit_code"], 127);
        assert!(
            r["stderr"].as_str().unwrap().contains("pytest: not found"),
            "{r}"
        );

        client.cancel().await.unwrap();
        server
            .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
            .await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn one_encoding_vocabulary_in_every_tool_what_a_result_says_is_what_a_call_accepts() {
    tokio::time::timeout(DEADLINE, async {
        let (dir, mock) = sandbox().await;
        let root = dir.path().canonicalize().unwrap();
        let file = format!("{}/t.txt", root.display());
        let client = connect(&mock.url).await;
        let peer = client.peer();

        ok(&call(peer, "write_file", json!({"path": file, "content": "hé\n"})).await);
        let e = call(peer, "exec", json!({"command": "echo out"})).await;
        let said = ok(&e)["stdout_encoding"].as_str().unwrap().to_string();
        assert_eq!(said, "utf8");

        let j = call(
            peer,
            "job_start",
            json!({ "command": format!("cat {file}") }),
        )
        .await;
        let id = ok(&j)["id"].as_str().unwrap().to_string();
        // Wait for the job to end.
        let mut o;
        loop {
            o = call(peer, "job_output", json!({"id": id, "encoding": said})).await;
            if ok(&o)["state"] == "ended" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            (ok(&o)["encoding"].clone(), ok(&o)["content"].clone()),
            (json!("utf8"), json!("hé\n"))
        );
        for tool in ["read_file", "job_output"] {
            let args = if tool == "read_file" {
                json!({"path": file, "encoding": "base64"})
            } else {
                json!({"id": id, "encoding": "base64"})
            };
            let r = call(peer, tool, args).await;
            assert_eq!(ok(&r)["encoding"], "base64", "{tool}");
            let r = call(
                peer,
                tool,
                if tool == "read_file" {
                    json!({"path": file, "encoding": "utf8"})
                } else {
                    json!({"id": id, "encoding": "utf8"})
                },
            )
            .await;
            assert_eq!(ok(&r)["encoding"], "utf8", "{tool}");
            // Words nobody says are refused with the two that exist.
            let bad = if tool == "read_file" {
                json!({"path": file, "encoding": "auto"})
            } else {
                json!({"id": id, "encoding": "auto"})
            };
            let r = call(peer, tool, bad).await;
            assert_eq!(error_kind(&r), "invalid_request", "{tool}");
        }
        // Invalid UTF-8 falls back to base64 and says so.
        let b = call(peer, "exec", json!({"command": "printf '\\377'"})).await;
        assert_eq!(
            (ok(&b)["stdout_encoding"].clone(), ok(&b)["stdout"].clone()),
            (json!("base64"), json!("/w=="))
        );
        let b = call(
            peer,
            "write_file",
            json!({"path": format!("{}/bin", root.display()), "content_base64": "/w=="}),
        )
        .await;
        ok(&b);
        let r = call(
            peer,
            "read_file",
            json!({"path": format!("{}/bin", root.display()), "encoding": "utf8"}),
        )
        .await;
        assert_eq!(ok(&r)["encoding"], "base64");

        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn jobs_start_report_output_and_stop() {
    tokio::time::timeout(DEADLINE, async {
        let (_dir, mock) = sandbox().await;
        let client = connect(&mock.url).await;
        let peer = client.peer();

        let s = call(
            peer,
            "job_start",
            json!({"command": "echo started; sleep 300", "label": "waiter"}),
        )
        .await;
        let id = ok(&s)["id"].as_str().unwrap().to_string();

        let mut out = String::new();
        let mut offset = 0;
        while !out.contains("started") {
            let o = call(peer, "job_output", json!({"id": id, "offset": offset})).await;
            let o = ok(&o);
            out.push_str(o["content"].as_str().unwrap());
            offset = o["next_offset"].as_u64().unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let l = call(peer, "job_list", json!({})).await;
        let job = ok(&l)["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|j| j["id"] == id.as_str())
            .unwrap()
            .clone();
        assert_eq!(
            (job["state"].clone(), job["label"].clone()),
            (json!("running"), json!("waiter"))
        );

        let k = call(peer, "job_kill", json!({"ids": [id], "remove": true})).await;
        assert_eq!(ok(&k)["survivors"], json!([]));
        let l = call(peer, "job_list", json!({})).await;
        assert!(
            ok(&l)["jobs"]
                .as_array()
                .unwrap()
                .iter()
                .all(|j| j["id"] != id.as_str())
        );

        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn an_unreachable_sandbox_starts_the_server_and_fails_each_call_with_a_kind() {
    tokio::time::timeout(DEADLINE, async {
        // Nothing listens on port 1.
        let client = connect("http://127.0.0.1:1/").await;
        let peer = client.peer();
        assert_eq!(peer.list_all_tools().await.unwrap().len(), 18);
        let r = call(peer, "exec", json!({"command": "true"})).await;
        assert_eq!(error_kind(&r), "transport");

        // The capabilities resource reports the same, as content rather than a protocol error.
        let caps = peer
            .read_resource(ReadResourceRequestParams::new(
                "sandbox://capabilities".to_string(),
            ))
            .await
            .unwrap();
        let ResourceContents::TextResourceContents { text, .. } = &caps.contents[0] else {
            panic!("not text")
        };
        assert_eq!(
            serde_json::from_str::<Value>(text).unwrap()["error"]["kind"],
            "transport"
        );

        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn the_capabilities_resource_says_what_the_sandbox_supports() {
    tokio::time::timeout(DEADLINE, async {
        let (_dir, mock) = sandbox().await;
        let client = connect(&mock.url).await;
        let caps = client
            .peer()
            .read_resource(ReadResourceRequestParams::new(
                "sandbox://capabilities".to_string(),
            ))
            .await
            .unwrap();
        let ResourceContents::TextResourceContents { text, .. } = &caps.contents[0] else {
            panic!("not text")
        };
        let v: Value = serde_json::from_str(text).unwrap();
        assert!(["rg", "grep", "busybox-grep"].contains(&v["search_engine"].as_str().unwrap()));
        assert!(v["find_printf"].is_boolean() && v["read_window"].is_boolean());
        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_token_command_supplies_the_bearer_and_both_token_variables_together_are_refused() {
    tokio::time::timeout(DEADLINE, async {
        let (_dir, mock) = sandbox().await;
        let mut cmd = server_command(&mock.url);
        cmd.env("SANDBOX_TOKEN_CMD", "echo secret-from-command");
        let client = ().serve(TokioChildProcess::new(cmd).unwrap()).await.unwrap();
        ok(&call(client.peer(), "exec", json!({"command": "true"})).await);
        client.cancel().await.unwrap();
        let sent: Vec<Option<String>> = mock
            .requests()
            .iter()
            .map(|r| r.header("authorization").map(str::to_string))
            .collect();
        assert!(!sent.is_empty());
        assert!(
            sent.iter()
                .all(|h| h.as_deref() == Some("Bearer secret-from-command")),
            "{sent:?}"
        );

        let out = server_command(&mock.url)
            .env("SANDBOX_TOKEN", "a")
            .env("SANDBOX_TOKEN_CMD", "echo b")
            .output()
            .await
            .unwrap();
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("not both"));
    })
    .await
    .unwrap();
}

/// The server over streamable HTTP on a port it picked: its process and the `/mcp` URL it announced.
async fn spawn_http(mock_url: &str) -> (tokio::process::Child, String) {
    use tokio::io::{AsyncBufReadExt as _, BufReader};
    let mut cmd = server_command(mock_url);
    // port-0: the child binds it, keeps it, and announces the port it got on stderr.
    cmd.env("SANDBOX_MCP_LISTEN", "127.0.0.1:0")
        .stderr(std::process::Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let first = lines.next_line().await.unwrap().unwrap();
    let url = first
        .split("listening on ")
        .nth(1)
        .unwrap()
        .trim()
        .to_string();
    (child, url)
}

#[tokio::test]
async fn streamable_http_serves_the_same_tools_on_loopback_and_refuses_a_public_address() {
    tokio::time::timeout(DEADLINE, async {
        use rmcp::transport::StreamableHttpClientTransport;

        let _ = rustls::crypto::ring::default_provider().install_default();
        let (_dir, mock) = sandbox().await;

        let (mut child, url) = spawn_http(&mock.url).await;
        let client = ().serve(StreamableHttpClientTransport::from_uri(url)).await.unwrap();
        assert_eq!(client.peer().list_all_tools().await.unwrap().len(), 18);
        let r = call(client.peer(), "exec", json!({"command": "echo over http"})).await;
        assert_eq!(ok(&r)["stdout"], "over http\n");
        client.cancel().await.unwrap();
        child.kill().await.unwrap();

        let out = server_command(&mock.url)
            .env("SANDBOX_MCP_LISTEN", "0.0.0.0:1")
            .output()
            .await
            .unwrap();
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("not a loopback address"));
    })
    .await
    .unwrap();
}

/// One raw `initialize` POST to the HTTP server, with an optional `Origin`; returns the status line.
async fn post_initialize(addr: &str, origin: Option<&str>) -> String {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"0"}}}"#;
    let origin = origin
        .map(|o| format!("Origin: {o}\r\n"))
        .unwrap_or_default();
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: {addr}\r\n{origin}Content-Type: application/json\r\n\
         Accept: application/json, text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    // The SSE body may stay open; the status line is all that is read.
    let mut buf = [0u8; 256];
    let n = s.read(&mut buf).await.unwrap();
    out.push_str(&String::from_utf8_lossy(&buf[..n]));
    out.lines().next().unwrap_or_default().to_string()
}

#[tokio::test]
async fn streamable_http_refuses_a_foreign_origin_and_allows_none_or_loopback() {
    tokio::time::timeout(DEADLINE, async {
        let (_dir, mock) = sandbox().await;
        let (mut child, url) = spawn_http(&mock.url).await;
        let addr = url
            .trim_start_matches("http://")
            .split('/')
            .next()
            .unwrap()
            .to_string();

        let evil = post_initialize(&addr, Some("https://evil.example")).await;
        assert!(evil.contains(" 403"), "{evil}");
        let none = post_initialize(&addr, None).await;
        assert!(none.contains(" 200"), "{none}");
        let local = post_initialize(&addr, Some("http://localhost:5173")).await;
        assert!(local.contains(" 200"), "{local}");
        child.kill().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn an_unknown_tool_is_a_jsonrpc_error_and_bad_arguments_are_an_error_result() {
    tokio::time::timeout(DEADLINE, async {
        let (_dir, mock) = sandbox().await;
        let client = connect(&mock.url).await;
        let peer = client.peer();

        let params = CallToolRequestParams::new("no_such_tool".to_string())
            .with_arguments(serde_json::Map::new());
        match peer.call_tool(params).await {
            Err(rmcp::ServiceError::McpError(e)) => {
                assert_eq!(e.code, rmcp::model::ErrorCode::INVALID_PARAMS, "{e:?}");
            }
            other => panic!("unknown tool must be a protocol error, got {other:?}"),
        }

        // Arguments that do not fit stay a tool result the agent can read.
        let r = call(peer, "exec", json!({"command": 5})).await;
        assert_eq!(r.is_error, Some(true));
        assert_eq!(error_kind(&r), "invalid_request");
        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_wrong_token_is_an_auth_error_and_a_token_command_is_asked_again_after_a_401() {
    tokio::time::timeout(DEADLINE, async {
        use beyond_test_support::exec_mock::MockOptions;
        let dir = tempfile::tempdir().unwrap();
        let mock = ExecMock::start_with(
            &dir.path().canonicalize().unwrap(),
            MockOptions {
                require_bearer: Some("good".to_string()),
                ..MockOptions::default()
            },
        )
        .await;

        // A fixed wrong token: the server starts, and every call says `auth`.
        let mut cmd = server_command(&mock.url);
        cmd.env("SANDBOX_TOKEN", "bad");
        let client = ().serve(TokioChildProcess::new(cmd).unwrap()).await.unwrap();
        assert_eq!(
            error_kind(&call(client.peer(), "exec", json!({"command": "true"})).await),
            "auth"
        );
        client.cancel().await.unwrap();

        // A token command that hands out a stale token first and a good one after: the client
        // library asks again once on the 401, and the call succeeds.
        let state = dir.path().join("asked");
        let script = format!(
            "if [ -e {0} ]; then echo good; else touch {0}; echo stale; fi",
            state.display()
        );
        let mut cmd = server_command(&mock.url);
        cmd.env("SANDBOX_TOKEN_CMD", script);
        let client = ().serve(TokioChildProcess::new(cmd).unwrap()).await.unwrap();
        ok(&call(client.peer(), "exec", json!({"command": "true"})).await);
        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

/// With `SANDBOX_LOCAL_ROOT` the server offers `upload` and `download`, confined to that directory.
#[tokio::test]
async fn upload_and_download_copy_trees_below_the_local_root_only() {
    tokio::time::timeout(DEADLINE, async {
        let (dir, mock) = sandbox().await;
        let remote = dir.path().canonicalize().unwrap();
        let local = tempfile::tempdir().unwrap();
        let lroot = local.path().canonicalize().unwrap();
        std::fs::create_dir_all(lroot.join("src/sub")).unwrap();
        std::fs::write(lroot.join("src/a.txt"), b"alpha\n").unwrap();
        std::fs::write(lroot.join("src/sub/b.bin"), [0u8, 1, 2, 255]).unwrap();
        std::os::unix::fs::symlink("a.txt", lroot.join("src/link")).unwrap();
        std::fs::create_dir_all(lroot.join("outside-link-target")).unwrap();
        std::os::unix::fs::symlink("/etc", lroot.join("escape")).unwrap();

        let mut cmd = server_command(&mock.url);
        cmd.env("SANDBOX_LOCAL_ROOT", &lroot);
        let client = ().serve(TokioChildProcess::new(cmd).unwrap()).await.unwrap();
        let peer = client.peer();
        assert_eq!(peer.list_all_tools().await.unwrap().len(), 20);

        let dest = format!("{}/dst", remote.display());
        let up = call(peer, "upload", json!({"local": "src", "remote_dir": dest})).await;
        assert_eq!(ok(&up)["files"], 2);
        assert_eq!(ok(&up)["links"], 1);
        let down = call(
            peer,
            "download",
            json!({"remote_path": dest, "local_dir": "back/here"}),
        )
        .await;
        assert_eq!(ok(&down)["bytes"], 10);
        assert_eq!(
            std::fs::read(lroot.join("back/here/a.txt")).unwrap(),
            b"alpha\n"
        );
        assert_eq!(
            std::fs::read_link(lroot.join("back/here/link"))
                .unwrap()
                .to_str(),
            Some("a.txt")
        );

        // A late collision must not leave any of the earlier entries behind,
        // whichever order the guest chose for the archive.
        let conflicts = ["a.txt", "sub/b.bin", "link"];
        for (i, collision) in conflicts.iter().enumerate() {
            let name = format!("conflict-{i}");
            let dir = lroot.join(&name);
            std::fs::create_dir_all(dir.join(collision)).unwrap();
            std::fs::write(dir.join(collision).join("keep"), "unrelated").unwrap();
            let reply = call(
                peer,
                "download",
                json!({"remote_path":dest, "local_dir":name}),
            )
            .await;
            assert_eq!(reply.is_error, Some(true));
            assert_eq!(
                std::fs::read(dir.join(collision).join("keep")).unwrap(),
                b"unrelated"
            );
            for other in conflicts.iter().filter(|p| *p != collision) {
                assert_eq!(
                    dir.join(other).symlink_metadata().unwrap_err().kind(),
                    std::io::ErrorKind::NotFound
                );
            }
        }
        let existing = lroot.join("back/here");
        std::fs::write(existing.join("keep"), "untouched").unwrap();
        std::fs::write(existing.join("a.txt"), "replace me").unwrap();
        let merged = call(
            peer,
            "download",
            json!({"remote_path":dest, "local_dir":"back/here"}),
        )
        .await;
        assert_eq!(ok(&merged)["files"], 2);
        assert_eq!(std::fs::read(existing.join("keep")).unwrap(), b"untouched");
        assert_eq!(std::fs::read(existing.join("a.txt")).unwrap(), b"alpha\n");

        // Nothing outside the root is reachable: `..`, an absolute path, a link out.
        for bad in ["../x", "/etc", "escape/x"] {
            let r = call(peer, "upload", json!({"local": bad, "remote_dir": dest})).await;
            assert_eq!(error_kind(&r), "invalid_request", "{bad}");
            let r = call(
                peer,
                "download",
                json!({"remote_path": dest, "local_dir": bad}),
            )
            .await;
            assert_eq!(error_kind(&r), "invalid_request", "{bad}");
        }
        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn offline_catalog_matches_the_guest_session() {
    for transfer in [false, true] {
        let mut catalog_cmd = tokio::process::Command::new(BIN);
        catalog_cmd.env_clear();
        let mut live = server_command("http://127.0.0.1:1");
        if transfer {
            for cmd in [&mut catalog_cmd, &mut live] {
                cmd.env("SANDBOX_LOCAL_ROOT", std::env::temp_dir());
            }
        }
        let output = catalog_cmd.arg("--catalog").output().await.unwrap();
        assert!(output.status.success());
        let catalog: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(catalog["version"], 1);
        assert_eq!(catalog["private_traffic"], true);
        let client = ().serve(TokioChildProcess::new(live).unwrap()).await.unwrap();
        let mut tools = client.peer().list_all_tools().await.unwrap();
        assert_eq!(tools.len(), if transfer { 20 } else { 18 });
        tools.sort_by_key(|t| t.name.clone());
        let mut offline = catalog["tools"].as_array().unwrap().clone();
        offline.sort_by_key(|t| t["name"].as_str().unwrap().to_owned());
        assert_eq!(json!(offline), json!(tools));
    }
}

#[tokio::test]
async fn private_exec_sends_both_credentials_and_refuses_redirects() {
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        time::timeout,
    };
    timeout(DEADLINE,async {
        let listener = beyond_test_support::ports::tokio_listener().await;
        let url=format!("http://{}",listener.local_addr().unwrap());
        let mut cmd=server_command(&url);
        cmd.env("SANDBOX_TOKEN","test-exec").env("SANDBOX_TRAFFIC_TOKEN","test-ingress");
        let client=().serve(TokioChildProcess::new(cmd).unwrap()).await.unwrap();
        let request=async {
            let (stream,_)=listener.accept().await.unwrap();
            let mut reader=BufReader::new(stream);
            let mut headers=String::new();
            while !headers.ends_with("\r\n\r\n"){assert!(reader.read_line(&mut headers).await.unwrap()>0);}
            let headers=headers.to_ascii_lowercase();
            assert!(headers.contains("\r\nauthorization: bearer test-exec\r\n"));
            assert!(headers.contains("\r\nbeyond-traffic-access-token: test-ingress\r\n"));
            reader.get_mut().write_all(b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /other\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
            assert!(timeout(Duration::from_millis(500),listener.accept()).await.is_err());
        };
        let (result,())=tokio::join!(call(client.peer(),"exec",json!({"command":"true"})),request);
        assert_eq!(result.is_error,Some(true));
    }).await.unwrap();
}

/// The job wait starts only once the remote endpoint acknowledges the mark.
/// A cold connection can easily take longer than a short status poll.
#[tokio::test]
async fn slow_handshake_does_not_consume_job_wait() {
    tokio::time::timeout(DEADLINE, async {
        let root = tempfile::tempdir().unwrap();
        let server = execd::serve(
            beyond_test_support::ports::tokio_listener().await,
            execd::Options::new(root.path()),
        )
        .unwrap();
        let addr = server.local_addr();
        let first = connect(&format!("http://{addr}/exec")).await;
        let started = call(
            first.peer(),
            "job_start",
            json!({"command":"echo ready; sleep 15"}),
        )
        .await;
        let id = ok(&started)["id"].clone();
        let mark = ok(&started)["mark"].clone();
        first.cancel().await.unwrap();

        let listener = beyond_test_support::ports::tokio_listener().await;
        let url = format!("http://{}/exec", listener.local_addr().unwrap());
        let slow = tokio::spawn(async move {
            loop {
                let (mut downstream, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(350)).await;
                    let mut upstream = tokio::net::TcpStream::connect(addr).await.unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await;
                });
            }
        });
        let client = connect(&url).await;
        let answer = call(
            client.peer(),
            "job_attach",
            json!({"id":id,"mark":mark,"timeout_ms":200}),
        )
        .await;
        let cleanup = call(client.peer(), "job_kill", json!({"ids":[id],"remove":true})).await;
        slow.abort();
        assert_eq!(ok(&cleanup)["survivors"], json!([]));
        assert_eq!(ok(&answer)["mark"], mark);
        assert_eq!(ok(&answer)["state"], "running");
        assert_eq!(ok(&answer)["content"], "ready\n");
        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

async fn paged_stderr(tool: &str) {
    tokio::time::timeout(DEADLINE, async {
        let (_dir, mock) = sandbox().await;
        let client = connect(&mock.url).await;
        let peer = client.peer();
        let start = call(
            peer,
            "job_start",
            json!({"command":"printf 'AπZ' >&2; exit 7"}),
        )
        .await;
        let id = &ok(&start)["id"];
        let mark = &ok(&start)["mark"];
        // Finish before attaching so the last frame and exit may arrive together.
        loop {
            let full = call(peer, "job_output", json!({ "id": id })).await;
            if ok(&full)["state"] == "ended" {
                assert_eq!(ok(&full)["content"], "AπZ");
                assert_eq!(ok(&full)["stderr_ranges"], json!([[0, 4]]));
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        for (offset, text, next) in [(0, "A", 1), (1, "π", 3), (3, "Z", 4)] {
            let mut args = json!({"id":id,"max":2,"offset":offset});
            if tool == "job_attach" {
                args["mark"] = mark.clone();
            }
            let reply = call(peer, tool, args).await;
            let row = ok(&reply);
            assert_eq!(row["content"], text);
            assert_eq!(row["next_offset"], next);
            assert_eq!(
                row["stderr_ranges"],
                json!([[offset, next - offset]]),
                "{tool} at {offset}"
            );
            if tool == "job_attach" && next < 4 {
                assert_eq!(row["state"], "running");
                assert!(row["code"].is_null());
            }
        }
        let end = call(peer, "job_attach", json!({"id":id,"mark":mark,"offset":4})).await;
        assert_eq!(ok(&end)["state"], "ended");
        assert_eq!(ok(&end)["code"], 7);
        assert!(ok(&end).get("stderr_ranges").is_none());
        client.cancel().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn job_output_limits_stderr_to_returned_bytes() {
    paged_stderr("job_output").await;
}

#[tokio::test]
async fn job_attach_limits_stderr_to_returned_bytes() {
    paged_stderr("job_attach").await;
}

#[tokio::test]
async fn guarded_files_refuse_an_exec_only_endpoint_without_mutation() {
    // The default mock embeds current execd. Force the one-shot implementation.
    let dir = tempfile::tempdir().unwrap();
    let mock = ExecMock::start_with(
        dir.path(),
        beyond_test_support::exec_mock::MockOptions {
            bare_spawn_errors: true,
            ..Default::default()
        },
    )
    .await;
    let client = connect(&mock.url).await;
    let p = client.peer();
    let file = dir.path().join("plain");
    let missing = dir.path().join("new");
    ok(&call(p, "write_file", json!({"path":file,"content":"plain"})).await);
    let st = call(p, "stat", json!({ "path": file })).await;
    assert!(
        ok(&call(p, "read_file", json!({ "path": file })).await)
            .get("version")
            .is_none()
    );
    for (tool, args) in [
        (
            "write_file",
            json!({"path":file,"if_version":"a".repeat(32),"content":"edited"}),
        ),
        ("remove_path", json!({ "path": file })),
        (
            "edit_file",
            json!({"path":file,"old_str":"plain","new_str":"edited"}),
        ),
        (
            "write_file",
            json!({"path":missing,"create_only":true,"content":"created"}),
        ),
        (
            "write_file",
            json!({"path":file,"if_unchanged_since":ok(&st)["mtime"],"content":"edited"}),
        ),
    ] {
        let r = call(p, tool, args).await;
        assert_eq!(error_kind(&r), "unsupported");
        assert_eq!(std::fs::read(&file).unwrap(), b"plain");
        assert!(!missing.exists());
    }
}

#[tokio::test]
async fn guarded_files_concurrent_and_encoded_paths() {
    let dir = tempfile::tempdir().unwrap();
    let server = execd::serve(
        beyond_test_support::ports::tokio_listener().await,
        execd::Options::new(dir.path()),
    )
    .unwrap();
    let url = format!("http://{}/", server.local_addr());
    let a = connect(&url).await;
    let b = connect(&url).await;
    let path = "deep/a +&?π#%.txt";
    let file = dir.path().join(path);
    let missing = call(
        a.peer(),
        "write_file",
        json!({"path":path,"content":"x","create_only":true,"create_parents":false}),
    )
    .await;
    assert_eq!(error_kind(&missing), "not_found");
    assert!(!dir.path().join("deep").exists());
    let create = |text| json!({"path":path,"content":text,"create_only":true});
    let (first, second) = tokio::join!(
        call(a.peer(), "write_file", create("red red")),
        call(b.peer(), "write_file", create("blue blue"))
    );
    let winner = if first.is_error == Some(true) {
        assert_eq!(error_kind(&first), "conflict");
        ok(&second);
        "blue"
    } else {
        ok(&first);
        assert_eq!(error_kind(&second), "conflict");
        "red"
    };
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        format!("{winner} {winner}")
    );
    let edit = |new| json!({"path":path,"old_str":winner,"new_str":new,"replace_all":true});
    let (first, second) = tokio::join!(
        call(a.peer(), "edit_file", edit("one")),
        call(b.peer(), "edit_file", edit("two"))
    );
    let (success, refusal, expected) = if first.is_error == Some(true) {
        (second, first, "two two")
    } else {
        (first, second, "one one")
    };
    assert_eq!(ok(&success)["replacements"], 2);
    assert!(matches!(
        error_kind(&refusal).as_str(),
        "conflict" | "invalid_request"
    ));
    assert_eq!(std::fs::read_to_string(&file).unwrap(), expected);
}

#[tokio::test]
async fn guarded_files_preserve_conflicts_and_missing_parent_errors() {
    let (dir, mock) = sandbox().await;
    let client = connect(&mock.url).await;
    let file = dir.path().join("parent");
    let directory = dir.path().join("d");
    std::fs::write(&file, b"preserve").unwrap();
    std::fs::create_dir(&directory).unwrap();
    for (path, expected) in [
        (directory.clone(), "conflict"),
        (file.join("a"), "not_found"),
        (file.join("a/b"), "not_found"),
        (dir.path().join("missing/a"), "not_found"),
    ] {
        let r = call(
            client.peer(),
            "write_file",
            json!({"path":path,"create_only":true,"create_parents":false,"content":""}),
        )
        .await;
        assert_eq!(error_kind(&r), expected, "{path:?}");
        if expected == "not_found" {
            let detail = r.structured_content.as_ref().unwrap()["error"]["detail"]
                .as_str()
                .unwrap();
            assert!(detail.contains(path.parent().unwrap().to_str().unwrap()));
        }
    }
    let r = call(
        client.peer(),
        "write_file",
        json!({"path":file.join("a"),"if_unchanged_since":1.0,"content":"x"}),
    )
    .await;
    assert_eq!(error_kind(&r), "conflict");
    let r = call(
        client.peer(),
        "edit_file",
        json!({"path":directory,"old_str":"one","new_str":"two"}),
    )
    .await;
    assert_eq!(error_kind(&r), "is_directory");
    assert_eq!(std::fs::read(&file).unwrap(), b"preserve");
    assert!(directory.is_dir() && !dir.path().join("missing").exists());
}

#[tokio::test]
async fn remove_path_requires_explicit_recursion_and_removes_only_the_named_entry() {
    let dir = tempfile::tempdir().unwrap();
    let server = execd::serve(
        beyond_test_support::ports::tokio_listener().await,
        execd::Options::new(dir.path()),
    )
    .unwrap();
    let client = connect(&format!("http://{}/", server.local_addr())).await;
    let peer = client.peer();
    let tools = peer.list_all_tools().await.unwrap();
    let removal = tools.iter().find(|t| t.name == "remove_path").unwrap();
    let annotations = removal.annotations.as_ref().unwrap();
    assert_eq!(annotations.destructive_hint, Some(true));
    assert_eq!(annotations.idempotent_hint, Some(false));
    assert_eq!(annotations.read_only_hint, Some(false));
    let keep = dir.path().join("keep");
    let tree = dir.path().join("build");
    std::fs::create_dir(&tree).unwrap();
    std::fs::write(&keep, b"untouched").unwrap();
    std::fs::write(tree.join("item"), b"item").unwrap();
    std::os::unix::fs::symlink("../keep", tree.join("link")).unwrap();
    std::os::unix::fs::symlink("build", dir.path().join("alias")).unwrap();
    std::os::unix::fs::symlink("missing", dir.path().join("dangling")).unwrap();
    for name in ["", ".", "..", "/", "alias/", "build/.", "build/.."] {
        assert_eq!(
            error_kind(&call(peer, "remove_path", json!({ "path": name })).await),
            "invalid_request"
        );
    }
    for args in [
        json!({"path":"build"}),
        json!({"path":"build","recursive":false}),
    ] {
        assert_eq!(
            error_kind(&call(peer, "remove_path", args).await),
            "directory_not_empty"
        );
        assert!(tree.join("item").exists());
    }
    for name in ["alias", "dangling"] {
        ok(&call(peer, "remove_path", json!({"path":name,"recursive":true})).await);
        assert!(!dir.path().join(name).is_symlink());
        assert!(tree.join("item").exists());
    }
    let name = "-old +&?π#%.txt";
    let neighbor = dir.path().join(name.replace(' ', "+"));
    std::fs::write(&neighbor, b"neighbor").unwrap();
    std::fs::write(dir.path().join(name), b"old").unwrap();
    let result = call(peer, "remove_path", json!({ "path": name })).await;
    assert_eq!(ok(&result), &json!({"path":name,"removed":true}));
    assert!(!dir.path().join(name).exists());
    assert_eq!(std::fs::read(&neighbor).unwrap(), b"neighbor");
    assert_eq!(
        error_kind(&call(peer, "remove_path", json!({ "path": name })).await),
        "not_found"
    );
    ok(&call(
        peer,
        "remove_path",
        json!({"path":"build","recursive":true}),
    )
    .await);
    assert!(!tree.exists());
    assert_eq!(std::fs::read(&keep).unwrap(), b"untouched");
    std::fs::create_dir(&tree).unwrap();
    ok(&call(peer, "remove_path", json!({"path":"build"})).await);
    assert!(!tree.exists());
}

#[tokio::test]
async fn marked_output_never_reads_a_reused_id() {
    let root = tempfile::tempdir().unwrap();
    let server = execd::serve(
        beyond_test_support::ports::tokio_listener().await,
        execd::Options::new(root.path()),
    )
    .unwrap();
    let client = connect(&format!("http://{}/exec", server.local_addr())).await;
    let peer = client.peer();
    let mut previous = None;
    for text in ["first", "other"] {
        let start = call(
            peer,
            "job_start",
            json!({"id":"same","command":format!("printf {text} >&2; exit 7")}),
        )
        .await;
        let mark = &ok(&start)["mark"];
        let done = call(peer, "job_attach", json!({"id":"same","mark":mark})).await;
        assert_eq!(ok(&done)["code"], 7);
        let page = call(
            peer,
            "job_output",
            json!({"id":"same","mark":mark,"offset":1,"max":2}),
        )
        .await;
        assert_eq!(ok(&page)["content"], &text[1..3]);
        assert_eq!(ok(&page)["mark"], *mark);
        assert_eq!(ok(&page)["stderr_ranges"], json!([[1, 2]]));
        assert_eq!(ok(&page)["next_offset"], 3);
        if let Some(old) = previous {
            let stale = call(peer, "job_output", json!({"id":"same","mark":old})).await;
            assert_eq!(error_kind(&stale), "not_found");
            assert!(
                !stale
                    .structured_content
                    .unwrap()
                    .to_string()
                    .contains("other")
            );
        }
        previous = Some(mark.clone());
        let remove = call(
            peer,
            "job_remove",
            json!({"ids":["same"],"marks":{"same":mark}}),
        )
        .await;
        assert_eq!(ok(&remove)["mismatch"], json!([]));
    }
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn marked_poll_recovers_running_output_and_rejects_empty_mark() {
    let root = tempfile::tempdir().unwrap();
    let server = execd::serve(
        beyond_test_support::ports::tokio_listener().await,
        execd::Options::new(root.path()),
    )
    .unwrap();
    let client = connect(&format!("http://{}/exec", server.local_addr())).await;
    let peer = client.peer();
    let start = call(
        peer,
        "job_start",
        json!({"id":"live","stdin_open":true,"command":"printf ready; read line; printf done"}),
    )
    .await;
    let mark = &ok(&start)["mark"];
    let ready = call(
        peer,
        "job_attach",
        json!({"id":"live","mark":mark,"max":5,"timeout_ms":3000}),
    )
    .await;
    assert_eq!(ok(&ready)["content"], "ready");
    let args = json!({"id":"live","mark":mark,"offset":2});
    let page = call(peer, "job_output", args).await;
    assert_eq!(ok(&page)["content"], "ady");
    assert_eq!(ok(&page)["next_offset"], 5);
    assert_eq!(ok(&page)["state"], "running");
    let bad = call(peer, "job_output", json!({"id":"live","mark":""})).await;
    assert_eq!(error_kind(&bad), "invalid_request");
    let sent = call(
        peer,
        "job_write",
        json!({"id":"live","content":"ok\n","at":0}),
    )
    .await;
    assert_eq!(ok(&sent)["written"], 3);
    let tail = call(
        peer,
        "job_attach",
        json!({"id":"live","mark":mark,"offset":5}),
    )
    .await;
    assert_eq!(ok(&tail)["content"], "done");
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn keyed_job_start_recovers_the_run_across_clients() {
    tokio::time::timeout(DEADLINE, async {
        let root = tempfile::tempdir().unwrap();
        let server = execd::serve(
            beyond_test_support::ports::tokio_listener().await,
            execd::Options::new(root.path()),
        )
        .unwrap();
        let url = format!("http://{}/exec", server.local_addr());
        let a = connect(&url).await;
        let b = connect(&url).await;
        let args = json!({"command":"printf x >> receipt","idempotency_key":"first.request:123"});
        let first = call(a.peer(), "job_start", args.clone()).await;
        let second = call(b.peer(), "job_start", args.clone()).await;
        assert_eq!(ok(&first)["id"], ok(&second)["id"]);
        assert_eq!(ok(&first)["mark"], ok(&second)["mark"]);
        let mut changed = args.clone();
        changed["command"] = json!("printf y >> receipt");
        assert_eq!(
            call(b.peer(), "job_start", changed).await.is_error,
            Some(true)
        );
        let mut explicit = args;
        explicit["id"] = json!("explicit");
        explicit["idempotency_key"] = json!("another-key");
        assert_eq!(
            ok(&call(b.peer(), "job_start", explicit).await)["id"],
            "explicit"
        );
        let one = call(a.peer(), "job_start", json!({"command":"true"})).await;
        let two = call(a.peer(), "job_start", json!({"command":"true"})).await;
        assert_ne!(ok(&one)["id"], ok(&two)["id"]);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn job_list_reports_omissions() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    tokio::time::timeout(DEADLINE,async {
        for (body,expected) in [(r#"{"jobs":[],"more":3}"#,json!(3)),(r#"{"jobs":[]}"#,json!(0))] {
            let listener=beyond_test_support::ports::tokio_listener().await;
            let client=connect(&format!("http://{}/exec",listener.local_addr().unwrap())).await;
            let request=async {
                let (stream,_)=listener.accept().await.unwrap();
                let mut reader=BufReader::new(stream);
                let mut h=String::new();
                while !h.ends_with("\r\n\r\n"){assert!(reader.read_line(&mut h).await.unwrap()>0);}
                reader.get_mut().write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
            };
            let (reply,())=tokio::join!(call(client.peer(),"job_list",json!({})),request);
            assert_eq!(ok(&reply)["more"],expected);
        }
    }).await.unwrap();
}

#[tokio::test]
async fn exec_reports_service_unavailable_delay_without_replaying() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    tokio::time::timeout(DEADLINE, async {
        for (status, delay, expected) in [(503, "5", json!(5)), (503, "invalid", Value::Null), (403, "5", Value::Null)] {
            let listener = beyond_test_support::ports::tokio_listener().await;
            let client = connect(&format!("http://{}",listener.local_addr().unwrap())).await;
            let request = async {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    assert!(reader.read_line(&mut headers).await.unwrap()>0);
                }
                let response = format!("HTTP/1.1 {status} Error\r\nRetry-After: {delay}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                reader.get_mut().write_all(response.as_bytes()).await.unwrap();
            };
            let (result,()) = tokio::join!(call(client.peer(),"exec",json!({"command":"true"})),request);
            assert_eq!(result.is_error,Some(true));
            let error = &result.structured_content.unwrap()["error"];
            assert_eq!(error["retry_after_s"],expected);
            assert!(tokio::time::timeout(Duration::from_millis(100),listener.accept()).await.is_err());
        }
    }).await.unwrap();
}

fn embedded_control(url: String) -> sandbox_mcp::SandboxMcp {
    sandbox_mcp::SandboxMcp::new(sandbox_mcp::Config {
        url,
        token: sandbox_mcp::config::Token::None,
        traffic_token: None,
        jobs_scope: "mcp".into(),
        caps: Default::default(),
        listen: None,
        insecure_no_auth: false,
        local_root: None,
    })
}

#[tokio::test]
async fn controls_leave_a_reused_job_alone() {
    use sandbox_mcp::server::RunAction::{Remove, Stop};
    tokio::time::timeout(DEADLINE, async {
        let root = tempfile::tempdir().unwrap();
        let server = execd::serve(
            beyond_test_support::ports::tokio_listener().await,
            execd::Options::new(root.path()),
        )
        .unwrap();
        let url = format!("http://{}/exec", server.local_addr());
        let a = connect(&url).await;
        let embedded = embedded_control(url);
        let args = json!({"scope":"run","id":"worker","command":"sleep 60"});
        let first = call(a.peer(), "job_start", args.clone()).await;
        let old = ok(&first)["mark"].as_str().unwrap();
        assert_eq!(
            embedded
                .control_run("run", "worker", old, Remove)
                .await
                .unwrap_err()
                .kind,
            "running"
        );
        assert_eq!(
            embedded
                .control_run("run", "worker", old, Stop)
                .await
                .unwrap()["state"],
            "ended"
        );
        assert_eq!(
            embedded
                .control_run("run", "worker", old, Remove)
                .await
                .unwrap()["state"],
            "removed"
        );
        let next = call(a.peer(), "job_start", args).await;
        let new = ok(&next)["mark"].as_str().unwrap();
        assert_ne!(old, new);
        for action in [Remove, Stop] {
            assert_eq!(
                embedded
                    .control_run("run", "worker", old, action)
                    .await
                    .unwrap_err()
                    .kind,
                "stale_run"
            );
        }
        let listed = call(a.peer(), "job_list", json!({"scope":"run"})).await;
        assert_eq!(ok(&listed)["jobs"][0]["state"], "running");
        embedded
            .control_run("run", "worker", new, Stop)
            .await
            .unwrap();
        assert_eq!(
            embedded
                .control_run("run", "worker", old, Remove)
                .await
                .unwrap_err()
                .kind,
            "stale_run"
        );
        embedded
            .control_run("run", "worker", new, Remove)
            .await
            .unwrap();
        assert_eq!(
            embedded
                .control_run("run", "worker", new, Stop)
                .await
                .unwrap_err()
                .kind,
            "run_not_found"
        );
        a.cancel().await.unwrap();
        server
            .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
            .await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unsupported_or_ambiguous_run_controls_never_fall_back() {
    use sandbox_mcp::server::RunAction::{Remove, Stop};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    tokio::time::timeout(DEADLINE, async {
        for (action,status,body,expected) in [
            (Remove,404,json!({"error":{"code":"not_found"}}),"unsupported"),
            (Stop,400,json!({"error":{"code":"invalid_request"}}),"unsupported"),
            (Stop,200,json!({"survivors":["worker"]}),"survivors"),
            (Stop,200,json!({}),"transport"),
            (Stop,503,json!({}),"transport"),
        ] {
            let listener=beyond_test_support::ports::tokio_listener().await;
            let client=embedded_control(format!("http://{}/exec",listener.local_addr().unwrap()));
            let request=async {
                let (stream,_)=listener.accept().await.unwrap();
                let mut reader=BufReader::new(stream);
                let mut h=String::new();
                while !h.ends_with("\r\n\r\n"){ assert!(reader.read_line(&mut h).await.unwrap()>0); }
                match action{
                    Remove=>assert!(h.starts_with("GET /v1/jobs/worker?scope=run ")),
                    Stop=>{
                        assert!(h.starts_with("POST /v1/jobs/worker/stop?scope=run "));
                        let mut payload=[0;14];
                        reader.read_exact(&mut payload).await.unwrap();
                        assert_eq!(&payload,br#"{"mark":"abc"}"#);
                    }
                }
                let text=body.to_string();
                let response=format!("HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",text.len());
                reader.get_mut().write_all(response.as_bytes()).await.unwrap();
            };
            let (result,())=tokio::join!(client.control_run("run","worker","abc",action),request);
            assert_eq!(result.unwrap_err().kind,expected);
            assert!(tokio::time::timeout(Duration::from_millis(100),listener.accept()).await.is_err());
        }
    }).await.unwrap();
}

#[tokio::test]
async fn exact_file_version_tracks_read_bytes_even_when_mtime_matches() {
    let dir = tempfile::tempdir().unwrap();
    let server = execd::serve(
        beyond_test_support::ports::tokio_listener().await,
        execd::Options::new(dir.path()),
    )
    .unwrap();
    let client = connect(&format!("http://{}/", server.local_addr())).await;
    let p = client.peer();
    let path = "a +?.txt";
    let file = dir.path().join(path);
    std::fs::write(&file, "first").unwrap();
    let time = file.metadata().unwrap().modified().unwrap();
    let read = call(p, "read_file", json!({ "path": path })).await;
    let version = &ok(&read)["version"];
    assert_eq!(version.as_str().unwrap().len(), 32);
    let page = call(p, "read_file", json!({"path":path,"offset":1,"max":3})).await;
    assert_eq!(ok(&page)["version"], *version);
    assert_eq!(ok(&page)["content"], "irs");
    for guard in [
        json!({"if_version":"*"}),
        json!({"if_version":""}),
        json!({"if_version":version,"create_only":true}),
        json!({"if_version":version,"if_unchanged_since":1}),
    ] {
        let mut args = guard;
        args["path"] = json!(path);
        args["content"] = json!("wrong");
        assert_eq!(call(p, "write_file", args).await.is_error, Some(true));
        assert_eq!(std::fs::read(&file).unwrap(), b"first");
    }
    std::fs::write(&file, "other").unwrap();
    std::fs::File::open(&file)
        .unwrap()
        .set_modified(time)
        .unwrap();
    let stale = call(
        p,
        "write_file",
        json!({"path":path,"if_version":version,"content":"lost"}),
    )
    .await;
    assert_eq!(error_kind(&stale), "conflict");
    assert_eq!(std::fs::read(&file).unwrap(), b"other");
    let fresh = call(p, "read_file", json!({ "path": path })).await;
    ok(&call(
        p,
        "write_file",
        json!({"path":path,"if_version":ok(&fresh)["version"],"content":""}),
    )
    .await);
    let empty = call(p, "read_file", json!({ "path": path })).await;
    assert_eq!(ok(&empty)["content"], "");
    assert!(ok(&empty)["version"].is_string());
    std::fs::remove_file(&file).unwrap();
    let deleted = call(
        p,
        "write_file",
        json!({"path":path,"if_version":ok(&empty)["version"],"content":"wrong"}),
    )
    .await;
    assert_eq!(error_kind(&deleted), "conflict");
    assert!(!file.exists());
}

#[tokio::test]
async fn read_distinguishes_an_invisible_child_from_a_visible_unreadable_file() {
    use std::os::unix::fs::PermissionsExt;
    let (dir, mock) = sandbox().await;
    let client = connect(&mock.url).await;
    let parent = dir.path().join("private");
    let child = parent.join("file");
    std::fs::create_dir(&parent).unwrap();
    std::fs::write(&child, b"test").unwrap();
    for (path, expected) in [(&parent, "not_found"), (&child, "permission_denied")] {
        let mode = path.metadata().unwrap().permissions();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o000)).unwrap();
        // A privileged test runner may still be able to open it.
        let denied = std::fs::File::open(&child).is_err();
        let result = call(client.peer(), "read_file", json!({ "path": child })).await;
        std::fs::set_permissions(path, mode).unwrap();
        if denied {
            assert_eq!(error_kind(&result), expected);
        }
    }
}

// ---- job_logs: the execd `logs` op through the tool, against the real execd --------------------

async fn real_execd() -> (tempfile::TempDir, execd::Handle) {
    let dir = tempfile::tempdir().unwrap();
    let server = execd::serve(
        beyond_test_support::ports::tokio_listener().await,
        execd::Options::new(dir.path()),
    )
    .unwrap();
    (dir, server)
}

fn exec_url(server: &execd::Handle) -> String {
    format!("http://{}/exec", server.local_addr())
}

/// Start `command` as the named job `name` of `scope`; its answer.
async fn start_named(peer: &Peer<RoleClient>, scope: &str, name: &str, command: &str) -> Value {
    let r = call(
        peer,
        "job_start",
        json!({"command": command, "name": name, "id": format!("log-{name}"), "scope": scope}),
    )
    .await;
    ok(&r).clone()
}

async fn wait_ended(peer: &Peer<RoleClient>, scope: &str, name: &str) {
    loop {
        let l = call(peer, "job_list", json!({ "scope": scope })).await;
        let ended = ok(&l)["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|j| j["id"] == format!("log-{name}") && j["state"] == "ended");
        if ended {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn texts(page: &Value) -> Vec<String> {
    events_of(page, "line")
        .iter()
        .map(|l| l["line"].as_str().unwrap().to_string())
        .collect()
}

fn events_of<'a>(page: &'a Value, kind: &str) -> Vec<&'a Value> {
    page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == kind)
        .collect()
}

/// A page, a new server process (a reconnect: nothing is kept between them but the cursor), the next page: every
/// line once, in order, none missing, and `started` and `exited` once each.
#[tokio::test]
async fn job_logs_resumes_by_cursor_across_reconnects_with_no_gap_and_no_duplicate() {
    tokio::time::timeout(DEADLINE, async {
        let (_dir, server) = real_execd().await;
        let url = exec_url(&server);
        let first = connect(&url).await;
        let started = start_named(
            first.peer(),
            "alpha",
            "web",
            "for i in $(seq 1 50); do echo line$i; done",
        )
        .await;
        assert_eq!(
            (started["name"].clone(), started["run"].clone()),
            (json!("web"), json!(1))
        );
        wait_ended(first.peer(), "alpha", "web").await;

        let mut seen = Vec::new();
        let (mut started_n, mut exited_n) = (0, 0);
        let mut cursor: Option<String> = None;
        let mut client = first;
        let mut pages = 0;
        loop {
            let mut args = json!({"scope": "alpha", "name": "web", "limit": 20});
            if let Some(c) = &cursor {
                args["cursor"] = json!(c);
            }
            let r = call(client.peer(), "job_logs", args).await;
            let page = ok(&r).clone();
            assert!(texts(&page).len() <= 20, "{page}");
            seen.extend(texts(&page));
            started_n += events_of(&page, "started").len();
            exited_n += events_of(&page, "exited").len();
            cursor = page["cursor"].as_str().map(str::to_string);
            pages += 1;
            if page["more"] != true {
                break;
            }
            // The reconnect: the next page is asked by another server process.
            client.cancel().await.unwrap();
            client = connect(&url).await;
        }
        let want: Vec<String> = (1..=50).map(|i| format!("line{i}")).collect();
        assert_eq!(seen, want, "every line once, in order");
        assert_eq!((started_n, exited_n), (1, 1));
        assert!(pages >= 3, "{pages} pages of at most 20 lines");

        // Caught up: a resume is empty, tells nothing again and keeps its place.
        let r = call(
            client.peer(),
            "job_logs",
            json!({"scope": "alpha", "name": "web", "cursor": cursor.clone().unwrap()}),
        )
        .await;
        let again = ok(&r);
        assert!(again["entries"].as_array().unwrap().is_empty(), "{again}");

        client.cancel().await.unwrap();
        server
            .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
            .await;
    })
    .await
    .unwrap();
}

/// `run` is the endpoint's filter: its pages hold that run only, and reading until `more` is false gets every line
/// of it.
#[tokio::test]
async fn job_logs_of_one_run_gives_every_line_of_it() {
    tokio::time::timeout(DEADLINE, async {
        let (_dir, server) = real_execd().await;
        let client = connect(&exec_url(&server)).await;
        let peer = client.peer();
        start_named(
            peer,
            "alpha",
            "web",
            "for i in $(seq 1 50); do echo old$i; done",
        )
        .await;
        wait_ended(peer, "alpha", "web").await;
        let r = call(
            peer,
            "job_start",
            json!({"command": "echo new1; echo new2", "name": "web", "id": "log-web2", "scope": "alpha"}),
        )
        .await;
        assert_eq!(ok(&r)["run"], 2);
        wait_ended(peer, "alpha", "web2").await;

        let mut seen = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let mut args = json!({"scope": "alpha", "name": "web", "run": 2, "limit": 20});
            if let Some(c) = &cursor {
                args["cursor"] = json!(c);
            }
            let r = call(peer, "job_logs", args).await;
            let page = ok(&r).clone();
            seen.extend(texts(&page));
            cursor = page["cursor"].as_str().map(str::to_string);
            if page["more"] != true {
                break;
            }
        }
        assert_eq!(seen, ["new1", "new2"]);

        client.cancel().await.unwrap();
        server.shutdown(std::time::Instant::now() + execd::STOP_DEADLINE).await;
    })
    .await
    .unwrap();
}

/// The ring keeps the last 8 MiB: a 15 MB flood read afterwards is one `gap` event whose `bytes` is the offset of the
/// first line kept, told once across the resumes.
#[tokio::test]
async fn job_logs_tells_a_gap_with_its_byte_count_once() {
    tokio::time::timeout(DEADLINE, async {
        let (_dir, server) = real_execd().await;
        let client = connect(&exec_url(&server)).await;
        let peer = client.peer();
        let script = "awk 'BEGIN{p=sprintf(\"%85s\",\"\");gsub(/ /,\"x\",p);for(i=1;i<=150000;i++)printf \"flood#%07d%s\\n\",i,p}'";
        start_named(peer, "alpha", "flood", script).await;
        wait_ended(peer, "alpha", "flood").await;

        let r = call(peer, "job_logs", json!({"scope": "alpha", "name": "flood", "limit": 7})).await;
        let page = ok(&r).clone();
        let gaps = events_of(&page, "gap");
        assert_eq!(gaps.len(), 1, "{page}");
        let first: u64 = texts(&page)[0][6..13].parse().unwrap();
        assert!(first > 1, "{page}");
        assert_eq!(gaps[0]["bytes"], (first - 1) * 99, "the gap is the lines dropped");
        assert_eq!(texts(&page).len(), 7);
        assert_eq!(page["more"], true);

        let r = call(
            peer,
            "job_logs",
            json!({"scope": "alpha", "name": "flood", "limit": 7, "cursor": page["cursor"]}),
        )
        .await;
        let next = ok(&r);
        assert!(events_of(next, "gap").is_empty(), "a gap is told once: {next}");
        assert_eq!(
            texts(next)[0][..13],
            format!("flood#{:07}", texts(&page)[6][6..13].parse::<u64>().unwrap() + 1)
        );

        client.cancel().await.unwrap();
        server.shutdown(std::time::Instant::now() + execd::STOP_DEADLINE).await;
    })
    .await
    .unwrap();
}

/// A scope reads its own jobs only: another scope's jobs and cursor give nothing, and the tool has no way to ask
/// for every scope.
#[tokio::test]
async fn job_logs_never_reads_another_scope() {
    tokio::time::timeout(DEADLINE, async {
        let (_dir, server) = real_execd().await;
        let client = connect(&exec_url(&server)).await;
        let peer = client.peer();
        start_named(peer, "alpha", "web", "echo mine").await;
        wait_ended(peer, "alpha", "web").await;

        let r = call(peer, "job_logs", json!({"scope": "alpha"})).await;
        let mine = ok(&r).clone();
        assert_eq!(texts(&mine), ["mine"]);

        let r = call(peer, "job_logs", json!({"scope": "beta"})).await;
        assert!(texts(ok(&r)).is_empty(), "{:?}", ok(&r));
        let r = call(peer, "job_logs", json!({"scope": "beta", "name": "web"})).await;
        assert!(texts(ok(&r)).is_empty());
        let r = call(
            peer,
            "job_logs",
            json!({"scope": "beta", "cursor": mine["cursor"]}),
        )
        .await;
        // A cursor of another scope's query is refused, and the refusal says what to do.
        assert_eq!(error_kind(&r), "endpoint", "{:?}", r.structured_content);
        assert!(
            format!("{:?}", r.structured_content).contains("start again without it"),
            "{:?}",
            r.structured_content
        );

        let r = call(
            peer,
            "job_logs",
            json!({"scope": "alpha", "all_scopes": true}),
        )
        .await;
        assert_eq!(error_kind(&r), "invalid_request");
        let r = call(peer, "job_logs", json!({"scope": "Not A Scope"})).await;
        assert_eq!(error_kind(&r), "invalid_request");
        let r = call(peer, "job_logs", json!({"stream": "both-ish"})).await;
        assert_eq!(error_kind(&r), "invalid_request");

        client.cancel().await.unwrap();
        server
            .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
            .await;
    })
    .await
    .unwrap();
}

/// `follow_ms` waits for lines written after the call began, then answers with them and a cursor.
#[tokio::test]
async fn job_logs_follows_a_job_that_writes_later() {
    tokio::time::timeout(DEADLINE, async {
        let (_dir, server) = real_execd().await;
        let client = connect(&exec_url(&server)).await;
        let peer = client.peer();
        start_named(
            peer,
            "alpha",
            "slow",
            "sleep 1; echo late; echo err >&2; sleep 300",
        )
        .await;

        let r = call(
            peer,
            "job_logs",
            json!({"scope": "alpha", "follow_ms": 20000, "stream": "stdout", "limit": 1}),
        )
        .await;
        let page = ok(&r);
        assert_eq!(texts(page), ["late"], "{page}");
        assert!(page["cursor"].is_string());

        let k = call(
            peer,
            "job_kill",
            json!({"scope": "alpha", "ids": ["log-slow"], "remove": true}),
        )
        .await;
        ok(&k);
        client.cancel().await.unwrap();
        server
            .shutdown(std::time::Instant::now() + execd::STOP_DEADLINE)
            .await;
    })
    .await
    .unwrap();
}
