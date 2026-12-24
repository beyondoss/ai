# beyond-sandbox-mcp architecture

An MCP server over one sandbox. It is a thin mapping from MCP tool calls to `beyond-sandbox` (raw exec, the file helpers,
jobs) and back. See `sdk/conformance/FILES-OVER-EXEC.md` for shell operations and `src/conditional.rs` for
native file preconditions on edits and guarded writes.

## Modules

| file                            | what                                                                                                                                                           |
| ------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/lib.rs`                    | the library root: `Config`, `SandboxMcp`, and the modules below                                                                                                |
| `src/main.rs`                   | reads the environment, serves stdio or streamable HTTP, exits on SIGTERM / SIGINT / stdin closing                                                              |
| `src/conditional.rs`            | enforce file versions and handle native removal, conflicts and uncertain outcomes                                                                              |
| `src/download.rs`               | stage downloads, check local merge conflicts and restore displaced entries on installation errors                                                              |
| `src/config.rs`                 | `Config::from_env`: every variable parsed in one place, errors name the variable                                                                               |
| `src/server.rs`                 | `SandboxMcp`: the eighteen tools (and `upload`/`download` when `SANDBOX_LOCAL_ROOT` is set), the `sandbox://capabilities` resource, the lazily made connection |
| `src/logs.rs`                   | `Collector`: the frames of one `logs` answer, kept only up to the last cursor frame                                                                            |
| `src/error.rs`                  | `ToolError` and `classify`: the spec's error kinds, as a tool result                                                                                           |
| `src/http.rs`                   | the streamable-HTTP listener (loopback unless told otherwise)                                                                                                  |
| `src/bin/sandbox-driver-mcp.rs` | the conformance driver: DRIVER.md on stdin/stdout, every op a tool call over a real MCP session to a spawned `sandbox-mcp`                                     |
| `tests/tools_snapshot.rs`       | pins the tools' names, descriptions and input schemas (`tests/tools.snapshot.json`)                                                                            |
| `tests/e2e.rs`                  | a generic MCP client driving the real binary: list tools, write, `cat`, read back; errors; jobs; HTTP; token command                                           |

## One connection, made on first use

`SandboxMcp` holds `Option<Target>` behind an async mutex. The first tool call (or capabilities read) builds the
`HttpExec`, probes the sandbox through `Sandbox::over`, and keeps the result; a failed attempt is not kept, so the next call
retries. The server therefore starts, answers `initialize` and `tools/list`, and reports an unreachable sandbox or a
wrong token as that call's `transport` or `auth` error, instead of exiting before the agent can read why.

`SANDBOX_TOKEN_CMD` becomes `TokenSource::command(["sh", "-c", cmd])`: the client library runs it before the first request
and once more after a `401`. That is the whole of the server's auth logic. Streamable HTTP shares the one `Target` across
MCP sessions; there is no per-session state, because the sandbox holds the state (files, jobs).

## Tools

`exec`, `read_file`, `write_file`, `edit_file`, `list_dir`, `stat`, `search`, `mkdir`, `remove_path`, `job_start`, `job_list`,
`job_output`, `job_attach`, `job_logs`, `job_remove`, `job_write`, `job_signal`, `job_kill`; with `SANDBOX_LOCAL_ROOT`, also `upload` and `download` (staged archive PUT for upload, tar over exec for download with staged local installation, links that lead out skipped and reported, confined to that directory: paths are relative, `..` is refused, and an existing component that is a link leaving the root is refused). Without it the two routes are removed from the router, so the model never sees a tool that reads or writes its host. Each is one `do_*` method returning `Result<Value, ToolError>`; `reply` turns it into
`CallToolResult::structured` (`isError: false`) or `structured_error` with `{"error": {"kind", "detail"}}`.

- **MCP annotations.** Every tool carries `readOnlyHint` / `destructiveHint` / `idempotentHint` / `openWorldHint`
  (sandbox is a closed world). Clients that honour them can confirm writes and skip confirmation on reads.
- **Optional args are omit-or-value.** Schemas use an `Opt<T>` wrapper so optional fields are typed as `T` and left out of
  `required`, never `type: [T, "null"]` — models omit keys instead of sending null.
- **Errors are results.** `kind` is the DRIVER.md vocabulary. Arguments that do not fit a tool's schema are caught in
  `call_tool` (rmcp rejects them as `invalid_params`) and re-issued as `invalid_request` results, so the agent sees and
  fixes them.
- **`exec` and `job_start` take a command line, not an argv.** Models call a bash tool with one string (`cd app && pytest -q`);
  given `command` and `args` they put the whole line in `command` and get exit 127. So `command` is the line, run as
  `sh -c <line>` (`do_exec`, `do_job_start`), and the args structs are `deny_unknown_fields`: a stray `args` is refused as
  `invalid_request: unknown field`args``, and the schema is a closed object. Raw argv exec stays one layer down, in the client
  library; the conformance driver quotes each argv word into a line.
- **One encoding vocabulary.** Every result that carries bytes says `encoding` (or `stdout_encoding` / `stderr_encoding`) as `utf8`
  or `base64`, and every `encoding` argument accepts exactly those. `read_file` and `job_output` return text when the bytes are
  UTF-8 and base64 otherwise (`encoding` says which; `encoding: "base64"` forces it). A window that ends inside a multi-byte character gives that character up and
  reports `bytes` / `next_offset` for what it returned, so a client that follows `next_offset` never sees a split
  character. `exec` output is text: the client library already decodes it.
- **`remove_path`** uses native `DELETE /v1/files` directly. A preceding stat could miss a dangling symlink.
  Only a 204 confirms removal. The adapter never retries the request or escalates to recursive deletion.
- **`edit_file`** reads UTF-8 and a strong ETag together from `GET /v1/files`. It checks the match count
  and sends one `PUT` with `If-Match`. An incomplete or unversioned read cannot trigger a write.
- **`search` returns `search_engine`.** Every successful search names the engine (`rg`, `grep`, or `busybox-grep`) so an
  agent that never reads `sandbox://capabilities` still knows whether `.gitignore` is honoured.
- **Plain writes** use the shell helper and can create a missing parent and retry once.
- **Guarded writes** use the same pooled HTTP client, private headers and token source as exec.
  `create_only` checks the parent first and sends `If-None-Match: *`. The parent check for
  `create_parents: false` is best effort if a directory disappears during the call.
  `if_unchanged_since` pins a version before comparing the existing stat tool's fractional time and
  sends `If-Match`. Both guards together are invalid. A 412 is a conflict. Never retry a conditional
  write on an ambiguous response or fall back to a shell write. See `src/conditional.rs`.
- **Jobs** are kept jobs (`start_kept`): the sandbox owns them, so they outlive the MCP server and are found again by the
  next one with the same `SANDBOX_JOBS_SCOPE`. `scope` and `id` are optional arguments only so a harness can pick them.

- **`job_logs`** is the execd `logs` op (ADR 0005) as one call: `send_job` with `"op": "logs"` in the job's own scope, read
  as NDJSON by the client library's `FrameReader`, and no new auth path. Every job of the scope is read, a named one under its name and another under its id. A named job is one started with
  (`job_start` with `name`, a raw `start` with `hold: false`: the client library's `JobSpec` has no name, and an endpoint that does
  not echo `run` is `unsupported`, never a silently unnamed job). The endpoint's cursor frame "names exactly what the batch gave",
  so `logs::Collector` commits entries only when a cursor frame arrives, and the answer's `cursor` is the last one: what
  followed it (a batch cut by the page size, the `follow_ms` deadline or a broken connection) is read again by the next call.
  A broken answer is reported as `interrupted` beside the committed page, never swallowed. `all_scopes` is not an argument.
  `run` filters after the read (the endpoint filters by name); the cursor moves past the runs it hides.

Defaults that bound a response: `read_file` / `job_output` 128 KiB (`READ_MAX`, the size the exec client already
reads in), `list_dir` 1000 entries, `search` 100 hits, `job_logs` 200 lines (at most 1000) and about 128 KiB of text. Each is a default for the argument, not a ceiling.

## Capabilities

`sandbox://capabilities` (JSON): `search_engine`, `find_printf`,
`read_window`: what the one probe found, which tells an agent whether `search` honours `.gitignore` (`rg`). A resource rather than a tool because it describes the connection, not an action. When the sandbox
cannot be reached the content is `{"error": {...}}`.

`SANDBOX_CAPS` overrides the probe results the same way the conformance harness's `CONFORMANCE_CAPS` does, so one sandbox
can walk every rung of the file helpers' fallback ladder. `override_caps` builds a second `ShellFs` with the changed
`Capabilities` over the same exec.

## Transports

stdio by default. `SANDBOX_MCP_LISTEN=host:port` serves streamable HTTP at `/mcp` (rmcp's `StreamableHttpService` under
hyper). The choice is an environment variable, not a flag, as in execd: the server is started from an MCP client's `env`
block, and flags would be a second place to say the same thing. The server holds the sandbox's token, so a listener that is
not loopback is refused unless `SANDBOX_MCP_INSECURE_NO_AUTH=1` (an authenticating proxy is then the caller's job), and
rmcp's default `Host` check (loopback names only) stays on for a loopback listener, which stops DNS rebinding from a
browser. `Origin` is validated too (the streamable-http MUST): a request with no `Origin` (a non-browser client) or a
loopback one passes, any other gets 403. `SANDBOX_MCP_INSECURE_NO_AUTH` lifts only the `Host` check, never the `Origin`
one.

HTTP mode has no client authentication (the spec says SHOULD). Loopback binding and the `Origin` check are the only
protection; anything that can open a loopback connection can run commands in the sandbox. A non-loopback listener
relies entirely on the authenticating proxy in front of it.

An unknown tool name is a JSON-RPC `-32602` error, as the tools spec says; arguments that do not fit a tool's schema stay
`isError` results with `invalid_request`.

## The conformance driver

`sandbox-driver-mcp` lives here, not in `crates/sandbox-conformance`: it needs rmcp's client and the `sandbox-mcp` binary
built beside it, and the harness crate should not depend on the thing it judges. It reports `driver: "sandbox-mcp"` in
`hello` and implements each op by calling a tool; `CONFORMANCE_*` is translated to `SANDBOX_*` for the child it spawns.

| op                                                                                                                 | how                                                                                                                                                                                    |
| ------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `exec`, `stat`, `mkdir`, `write`, `list`, `search`, `job_start`, `job_list`, `job_write`, `job_signal`, `job_kill` | one tool call                                                                                                                                                                          |
| `read`, `job_read`                                                                                                 | `read_file` / `job_output` asking for base64; `read` loops until `max` bytes or EOF                                                                                                    |
| `job_attach`                                                                                                       | the `job_attach` tool: the sandbox's attach, waiting at most `timeout_ms` a call (the driver attaches again from `next_offset` while the job runs); `mark` and `output` are the wire's |
| `job_remove`                                                                                                       | the `job_remove` tool: the sandbox's remove, with `marks`, answering `running` and `mismatch`                                                                                          |
| `job_wipe`                                                                                                         | `job_list`, then `job_kill` with `remove` on every job                                                                                                                                 |
| `capabilities`                                                                                                     | the `sandbox://capabilities` resource                                                                                                                                                  |
| `exec_stream`                                                                                                      | `job_start` (stderr to a file of its own), `job_output` to the end, `job_kill` at the deadline, `read_file` of the stderr, remove                                                      |
| `extract`                                                                                                          | `write_file` of the archive into a private `execd` whose `tar` prints it, then `download` from there                                                                                   |
| `write_if_unchanged`                                                                                               | `write_file` with `if_unchanged_since` (a number) or `create_only` (null)                                                                                                              |

**The handle ops (`handle_*`, `job-handle` suite).** MCP has no job handle: a tool call is stateless and names a job by its
scope, id and mark (and an offset). The driver keeps those four as the handle a scenario named and offers what the tools express:
`handle_start`/`handle_get` (`job_start`, `job_list`), `handle_output`/`handle_collect` (`job_attach` from an offset, the two pipes
told apart by `stderr_ranges`), `handle_wait` (`job_attach` with `output: false`, and `timeout_ms` kills nothing), `handle_info`
(`job_list`), `handle_kill`, `handle_signal`, `handle_remove` (`job_remove` with the handle's mark), `handle_stdin_*`
(`job_write`) and the scope ops. What no tool expresses is reported missing, each with its reason in `hello.missing`:
`job_handle_cursor` (no tool encodes or resumes a cursor), `job_handle_keep` (no keep or seen tool), `job_handle_remove_on_exit`
(no tool removes a job when its end is read), `job_handle_gap` and `job_errors` (a tool result carries a message, not a typed
error) and `job_pty`.

The driver lists every op and the `exit_signal` feature (`job_output` and `job_list` carry `signal`, which `exec_stream` maps to
`{"signal": N}` in place of `exit_code`), and lacks `frames` and `unbounded_stream`, so the three scenarios that need one are
`unsupported` with the driver's reason: a tool result has no frames, and a job keeps the last 8 MiB of its output. `extract` runs the real
`download` tool and its extractor under `SANDBOX_LOCAL_ROOT`; only the sandbox's `tar` is a stand-in.

## Release

`.github/workflows/release-sandbox-mcp.yml` builds a static musl `sandbox-mcp` for linux/amd64 and linux/arm64 on a tag
and attaches `sandbox-mcp-<tag>-linux-<arch>.tar.gz`, its `.sha256`, and `deploy/sandbox-mcp/install-sandbox-mcp.sh`,
the same way `release-execd.yml` does for execd.
