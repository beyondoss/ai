# sandbox-mcp

Give an MCP agent access to a sandbox through the [exec protocol](../execd/README.md).
Use execd with native file routes for edits and guarded writes. One-shot endpoints still support plain writes.

```json
{
  "mcpServers": {
    "sandbox": {
      "command": "sandbox-mcp",
      "env": { "SANDBOX_URL": "http://127.0.0.1:8080", "SANDBOX_TOKEN": "..." }
    }
  }
}
```

Paste that into `.mcp.json` (Claude Code), `claude_desktop_config.json`, or any client's MCP config. Install the binary with
`curl -fsSL https://github.com/beyondoss/ai/releases/latest/download/install-sandbox-mcp.sh | sh`, or
`cargo install --path crates/sandbox-mcp`.

It passes the shared conformance matrix (`mise run test:clients`) with 0 failures on every backend, through a real MCP
session, with 3 scenarios reported `unsupported` (those that need frames, or a stream beyond 8 MiB). `exec_stream` runs as `job_start` plus
`job_output` and reports a signal death as `signal`; `extract` runs the real `download` tool against a private `execd` that serves the archive.

## Tools

| tool          | what it does                                                                                                                                                                                                                                                                               |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `exec`        | run a shell command line (`sh -c`) and wait: `command`, `cwd`, `timeout_ms`, `stdin`. Always present: the escape hatch                                                                                                                                                                     |
| `read_file`   | bytes of a file from `offset`, at most `max` (default 128 KiB); `encoding` `utf8` (default; base64 when the bytes are not UTF-8) or `base64`                                                                                                                                               |
| `write_file`  | create or replace a file atomically, from `content` or `content_base64`; creates missing parent directories (`create_parents: false` to fail instead); keeps an existing file's permissions; `if_unchanged_since` (the `stat` mtime) or `create_only` refuse a lost update with `conflict` |
| `edit_file`   | replace `old_str` (must match once, or `replace_all`) with `new_str` in a UTF-8 file that fits in memory; checks the version before replacing                                                                                                                                              |
| `list_dir`    | entries with name, kind and size; `include_hidden`, `limit`                                                                                                                                                                                                                                |
| `stat`        | exists, kind, size, mtime, writable                                                                                                                                                                                                                                                        |
| `search`      | regular-expression search under a directory, with `context`, `glob`, `literal`, `ignore_case`, `limit`; result includes `search_engine` (`rg` / `grep` / `busybox-grep`)                                                                                                                   |
| `mkdir`       | create a directory and its parents                                                                                                                                                                                                                                                         |
| `remove_path` | remove one current entry. Nonempty directories require explicit recursive intent.                                                                                                                                                                                                          |
| `upload`      | copy a directory or file of this machine into a sandbox directory as tar (needs `SANDBOX_LOCAL_ROOT`)                                                                                                                                                                                      |
| `download`    | copy a sandbox directory or file to a directory of this machine, never writing through a link (same)                                                                                                                                                                                       |
| `job_start`   | start a shell command line that outlives the call; the sandbox keeps it and its output (`name` makes it a `job_logs` source)                                                                                                                                                               |
| `job_list`    | jobs and their state: `running`, `exited`, `ended`, `lost`; `code`, and `signal` when a signal killed the job                                                                                                                                                                              |
| `job_output`  | a job's output from an offset; follow it by passing back `next_offset`; `encoding` as for `read_file`                                                                                                                                                                                      |
| `job_attach`  | wait for a job to end and return its output from an offset; `mark` (from `job_start` or `job_list`) makes a job that reused the id not found; `output: false` only reports how it ended                                                                                                    |
| `job_logs`    | the jobs' output as one list in time order, with a `cursor` to resume with no gap or repeat; `gap` events say how many bytes the sandbox no longer held; `follow_ms` waits for new lines                                                                                                   |
| `job_remove`  | delete ended jobs; `marks` (`{id: mark}`) leaves a job of another mark alone and reports `running` and `mismatch`                                                                                                                                                                          |
| `job_kill`    | SIGTERM, a grace, SIGKILL; `remove` also deletes the job                                                                                                                                                                                                                                   |

`job_logs` reads lines, not bytes: its sources are the scope's jobs (`job_start` with `name`; each start of a name is the
next `run`; an unnamed job is listed under its id). A call returns `entries` (`line`, `started`, `gap` with `bytes`,
`exited`), `cursor` and `more`. Pass `cursor` back to
continue: the answer only counts what a cursor frame covered, so a dropped connection repeats nothing and skips nothing. A call is
bounded (`limit` lines, default 200, at most 1000, and about 128 KiB of text); `follow_ms` (at most 120000) keeps waiting for new
lines once caught up. It reads only the `scope` it is given: another scope's jobs are never returned, and a cursor from another
scope moves nothing.

Pass the `mark` returned by `job_start` or `job_list` to `job_output` to read that exact run. This uses a marked
attachment and returns a `job_attach` page, including `from`, `gap` and `mark`. A stale mark gives `not_found`. A
poll returns when bytes arrive, the run ends, or 250 ms pass after acknowledgement. Continue from `next_offset`
while running, including after an empty page. Omitting the mark selects the current job by ID and returns
`offset` and `end`.

`job_output` and `job_attach` report `stderr_ranges` as absolute byte offset and length pairs within the returned content.
Read again at `next_offset`. A page may be shorter than `max` to keep a UTF-8 character intact.
With output enabled, `job_attach` reports `running` while captured bytes remain to be read, then returns the exit status.
`job_output` reports process state independently. Compare `next_offset` with `end` to check for unread bytes.

`exec` and `job_start` take the one string you would type at a prompt, run by `sh -c`: pipes, `&&`, redirects and quotes work, and
there is no `args`. The schema is closed (`additionalProperties: false`), so a call that still sends `args` is refused by name. A
command that is not found exits 127 with the shell's `sh: 1: pytest: not found`. One encoding vocabulary runs through every
tool: results say `utf8` or `base64` (`stdout_encoding`, `encoding`), and `encoding` arguments take exactly those two words.

A failed call is a tool result with `isError: true` and `structuredContent.error = {kind, detail}`, never a protocol error.
`kind` is one of `not_found`, `is_directory`, `not_a_directory`, `permission_denied`, `io`, `invalid_query`, `conflict`
(`edit_file`: the file changed after it was read; nothing was written), `too_large`, `auth`, `timeout`, `transport`,
`directory_not_empty`, `unsupported`, `protocol`, `endpoint`, `not_offered`, `invalid_request`. An unreachable sandbox or a wrong token does not stop the server:
the tools are listed, and each call says `transport` or `auth`.

The resource `sandbox://capabilities` reports what the connected sandbox has: `search_engine` (`rg` honours `.gitignore`; `grep` does not), `find_printf`, `read_window`. Every `search` result also includes `search_engine`, so an agent that never reads the resource still sees it.

Optional tool arguments are omit-or-value in the schema (no JSON `null`). Tools carry MCP annotations (`readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`).

## Configuration

Run `sandbox-mcp --catalog` to print the version 1 JSON catalog offline. Its
`tools` match the guest tools served over MCP without a local root. When given an absolute `SANDBOX_LOCAL_ROOT` the catalog also includes `upload` and `download`.
`private_traffic` indicates support for a separate ingress credential.

Launch without arguments to serve. Set `SANDBOX_TRAFFIC_TOKEN` for a private
Beyond endpoint. This sends `Beyond-Traffic-Access-Token` alongside the
execution bearer. Use a trusted HTTPS endpoint. Redirects are refused.

| variable                       | meaning                                                                                               |
| ------------------------------ | ----------------------------------------------------------------------------------------------------- |
| `SANDBOX_URL`                  | the sandbox's exec endpoint (required)                                                                |
| `SANDBOX_TOKEN`                | the bearer token                                                                                      |
| `SANDBOX_TOKEN_CMD`            | a shell command whose stdout is a fresh token; run again once after a `401`. Not with `SANDBOX_TOKEN` |
| `SANDBOX_JOBS_SCOPE`           | the name jobs are kept under (default `mcp`); a later server with the same scope sees them            |
| `SANDBOX_MCP_LISTEN`           | `127.0.0.1:PORT`: serve streamable HTTP at `/mcp` instead of stdio                                    |
| `SANDBOX_MCP_INSECURE_NO_AUTH` | allow a non-loopback `SANDBOX_MCP_LISTEN`; the server then checks nobody (default 0)                  |
| `SANDBOX_LOCAL_ROOT`           | an absolute directory of this machine; turns on `upload` and `download`, confined to it               |
| `SANDBOX_CAPS`                 | JSON that overrides the probe (`find_printf`, `search_engine`), to test a search rung                 |

The server holds the sandbox's token, so over HTTP it listens on loopback only unless told otherwise, and rejects a `Host`
that is not a loopback name.

## What is not offered

`exec` returns the whole output at once: there is no streaming tool, because an MCP tool result is not streamed. Use
`job_start` and `job_output` for anything long or noisy. A job keeps the last 8 MiB of its output, so a command that writes more than that
faster than it is read loses the head. A job's `code` is the shell's, 128 + N for a command killed by signal N; `job_output` and
`job_list` also return `signal` (N) for such a job, and omit it for one that exited, so a kill by signal 9 and an exit of 137 differ.
The conformance matrix reports the scenarios that depend on frames or on a stream longer than 8 MiB as `unsupported` for this driver.

Guarded changes require an execd endpoint with native conditional files at the same origin.
An older guest returns `unsupported`. Plain `write_file` remains available. Never drop a guard automatically.

- `remove_path` sends one direct DELETE. Name the entry without a trailing slash. A symlink is removed without following
  its target. A missing entry returns `not_found`. A nonempty directory returns `directory_not_empty` unless you pass
  `recursive: true`. The request has no version guard. Never replay a lost reply since the name could already refer
  to new work. An old guest returns `unsupported`.
- `edit_file` uses the version of the bytes it read. Its input file limit is 16 MiB.
- `write_file` with `create_only` requires an absent file.
- `write_file` with `if_unchanged_since` checks the fractional `mtime` from `stat`, then commits against a pinned version. A prior rewrite with an identical timestamp cannot be distinguished by this argument.

On `conflict`, reread the file and apply only changes that still make sense. The guest serializes competing native writes. Shell commands and external editors operate outside that lock.

More: [ARCHITECTURE.md](ARCHITECTURE.md), the file helpers' spec
[FILES-OVER-EXEC.md](../../sdk/conformance/FILES-OVER-EXEC.md).

HTTP mode (`SANDBOX_MCP_LISTEN`) has no client authentication. Only loopback binding and the `Origin` check (no `Origin` or a loopback one passes, any other gets 403) protect it.
