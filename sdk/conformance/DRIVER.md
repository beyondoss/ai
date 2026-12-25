# The driver contract

Every client (the Rust crate, the MCP server, the TypeScript package, the Python
package) ships a small **driver**: a process that reads operations as JSON lines
on stdin and writes results as JSON lines on stdout. A harness feeds the same
scenario files to every driver against every backend and compares the answers.
The behaviour behind each op is specified in
[FILES-OVER-EXEC.md](FILES-OVER-EXEC.md) and in the exec protocol. The reference
driver and harness are in `crates/sandbox/tests/sdk_conformance*.rs`; where this
document is unclear, they are the answer.

The key words MUST, MUST NOT, SHOULD and MAY are used as in RFC 2119.

## 1. Process lifecycle

The harness starts one driver process per (backend, scenario connection) and
talks to it over its stdin and stdout. The driver:

- MUST read its configuration from the environment:

| variable                | meaning                                                                                                                                                                                                                                                                                                                                                                                                                               |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `CONFORMANCE_URL`       | the exec endpoint's URL (required)                                                                                                                                                                                                                                                                                                                                                                                                    |
| `CONFORMANCE_BEARER`    | the bearer token; absent or empty means no `Authorization` header                                                                                                                                                                                                                                                                                                                                                                     |
| `CONFORMANCE_TOKEN_CMD` | optional: a shell command (`sh -c`) whose stdout, trimmed, is the bearer. The driver hands the client a token _source_ over it, so the client runs it before its first request and again after a `401`. The harness never sets it together with `CONFORMANCE_BEARER`; if both are present the command wins. A command that exits non-zero or prints nothing is the source failing, and must surface as the client reports it (`auth`) |
| `CONFORMANCE_CAPS`      | optional JSON object overriding probe results: `find_printf` (bool), `search_engine` (`rg`, `grep`, `busybox-grep`)                                                                                                                                                                                                                                                                                                                   |

- MUST read requests one line at a time, answer each with exactly one line on
  stdout, **in order**, and never have two requests in flight. stdout carries
  only protocol lines; logs go to stderr.
- MUST connect (and probe) on the first request that needs it, and MUST exit
  cleanly when stdin closes.
- MUST apply `CONFORMANCE_CAPS` after probing, so that one sandbox can walk
  every rung of the search ladder (`search_engine: "grep"` the POSIX rung,
  `find_printf: false` the two-pass listing). A harness that cannot force a rung runs only the scenarios
  whose `requires` the real backend meets.
- MUST NOT retry failed requests or hide an error.

## 2. Envelope

Request, one JSON object per line:

```json
{ "id": 7, "op": "read", "path": "/work/a.txt", "offset": 0, "max": 4096 }
```

`id` is any JSON value the driver echoes. Unknown fields are ignored; a missing
or mistyped required field is `invalid_request` and nothing is sent to the
endpoint. Integers are JSON integers (`-1` and `1.5` are not counts).

Response, exactly one of:

```json
{"id": 7, "ok": {"data_b64": "aGVsbG8="}}
{"id": 7, "error": {"kind": "not_found", "detail": "read /work/a.txt: No such file or directory (os error 2)"}}
```

`ok` is always an object (`{}` when there is nothing to say). `error.kind` is
from the vocabulary below; `detail` is free text for humans.

**Bytes** are base64 (RFC 4648, standard alphabet, padding) in fields ending
`_b64`. Text that is not bytes (names, paths, pattern, `text` of a search hit)
is a JSON string.

## 3. Ops

Layer 1 (transport) and layer 2 (helpers). "Unknown" optional fields are
absent or `null`.

### Meta

| op             | request | result                                                                                                                                                |
| -------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `hello`        |         | `{driver, protocol: 1, ops: [names], features?: [names], missing?: {name: reason}}`: the ops and features this driver has, and why it lacks a feature |
| `capabilities` |         | `{search_engine, find_printf, read_window}`                                                                                                           |

`hello` MUST succeed without reaching the endpoint. `capabilities` reports what
the environment probe found (after `CONFORMANCE_CAPS`), or the connection error
if the endpoint cannot be used (for example `auth`).

### Exec (layer 1)

| op            | request                                                                                      | result                                                                                  |
| ------------- | -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `exec`        | `command`, `args` (default `[]`), `cwd?`, `env?`, `timeout_ms?` (default none), `stdin_b64?` | `{exit_code, stdout_b64, stderr_b64}`                                                   |
| `exec_stream` | `command`, `args`, `cwd?`, `timeout_ms?`                                                     | `{stdout_b64, stderr_b64}` plus exactly one of `exit_code`, `signal`, `timed_out: true` |

`exec` is the one-shot call: a non-zero `exit_code` is a normal result; a
timeout is `exit_code` 124 (stderr ending `command exceeded its timeout`), a
command killed by signal N is `128 + N`. `stdout_b64` and `stderr_b64` are the
**bytes** the command wrote, unaltered. `exec_stream` collects output until the
final frame. Without `timeout_ms` the stream has no deadline of its own. (The
reference driver puts both streams in `stdout_b64` when `timeout_ms` is given,
because the call it uses then merges them.)

### Jobs (layer 1)

Every job op carries `scope`, a string of 1 to 64 characters of `[0-9a-z-]`
naming one session's jobs; the harness sends a scope unique to the scenario.
`job` is the job id, 1 to 64 characters of `[0-9a-z_-]`, chosen by the caller.

| op               | request                                                                                                                                       | result                                                                                                                                                                                                                                                                                                                                                                                                                  |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `job_start`      | `scope`, `job`, `command`, `args`, `cwd?`, `env?`, `stdin_open?`, `label?`, `pty?`, `idempotency_key?`                                        | `{pgid, mark, pty?}`: the job is kept by the sandbox from the start; `mark` names this incarnation of the id. `idempotency_key` (1 to 128 characters of `[0-9A-Za-z._:-]`; omitted, the driver sends a fresh one): a start that repeats an earlier one's key and command answers that job and runs nothing; the key of another command is `conflict` (`key_conflict`); an endpoint that echoes no key is `not_offered`. |
| `job_list`       | `scope`                                                                                                                                       | `{jobs: [{id, mark, command, args, output_start, output_end, state, code, signal?, kept, num, kind, seen, started, ended, label, pty?}]}`: `output_start` and `output_end` are the offsets of the oldest and the next byte of output the sandbox holds                                                                                                                                                                  |
| `job_read`       | `scope`, `job`, `offset` (0), `max` (131072)                                                                                                  | `{state, code, signal?, offset, end, data_b64, stderr_ranges?, pty?}`                                                                                                                                                                                                                                                                                                                                                   |
| `job_attach`     | `scope`, `job`, `offset` (0), `mark?`, `output?` (true)                                                                                       | `{attached: {mark, from}, exit_code \| signal, output_b64, stderr_b64?, gap}`: follows to the job's end, ending as `exec_stream` does (`signal` in place of `exit_code` for a shell a signal killed); `gap` is bytes dropped                                                                                                                                                                                            |
| `job_kill`       | `scope`, `jobs: [ids]`, `remove?`                                                                                                             | `{survivors: [{id, detail}]}`: groups still alive after TERM, grace and KILL                                                                                                                                                                                                                                                                                                                                            |
| `job_remove`     | `scope`, `jobs: [ids]`, `marks?: {id: mark}`                                                                                                  | `{running: [ids], mismatch: [ids]}`: `running` jobs are left (their group is not empty); `mismatch` jobs are left (their mark is not the one named in `marks`); an id with no job is in neither                                                                                                                                                                                                                         |
| `job_resize`     | `scope`, `job`, `cols`, `rows`                                                                                                                | `{cols, rows}`: sets a terminal job's size (`job_pty`)                                                                                                                                                                                                                                                                                                                                                                  |
| `job_write`      | `scope`, `job`, `at`, `data_b64`, `eof?`                                                                                                      | `{written, closed?}`: positional stdin write                                                                                                                                                                                                                                                                                                                                                                            |
| `job_signal`     | `scope`, `jobs: [ids]`, `signal`                                                                                                              | `{sent: [ids]}`                                                                                                                                                                                                                                                                                                                                                                                                         |
| `job_start_held` | `scope`, `job`, `command`, `args`, `cwd?`, `env?`, `stdin_open?`, `label?`, `pty?`, `idempotency_key?`, `keep?` (false), `heartbeat_seconds?` | `{pgid, mark, pty?}`: starts the job held (`hold: true`), reads the first frame, calls `keep` when `keep` is true, then closes the stream; a job nobody kept dies with it                                                                                                                                                                                                                                               |
| `job_keep`       | `scope`, `job`, `num?`, `kind?`, `seen?`                                                                                                      | `{}`: `list` then reports the job as kept with these                                                                                                                                                                                                                                                                                                                                                                    |
| `job_seen`       | `scope`, `job`, `offset`                                                                                                                      | `{}`: `list` then reports `seen`                                                                                                                                                                                                                                                                                                                                                                                        |
| `job_wipe`       | `scope`                                                                                                                                       | `{survivors: [..]}`                                                                                                                                                                                                                                                                                                                                                                                                     |

`state` is `running`, `exited` (the shell exited, its group runs on), `ended`,
`lost` or `gone`; `code` is null unless `exited` or `ended`. `signal` is present
only then, and only when a signal killed the job's shell (`code` is 128 + `signal`);
a job that exited reports no `signal`, whatever its code. An invalid job id
is `invalid_request` without sending anything.

**The mark** (`job_marks`). Every incarnation of a job id has a `mark`, answered by `job_start`,
`job_start_held` and `job_list`, and echoed first by `job_attach` (`attached`). A `job_attach` that
names a `mark` which is not the job's current one is `job_gone` (`not_found`): it streams nothing, so a
client never reads a later job that reused the id. `output: false` is a status-only attach: it sends no
output and no gap, `attached.from` is the end of the job's output when it attached, and `output_b64` is
empty. An attach with output has `attached.from` equal to its `offset`. `job_remove` with `marks` skips
(and reports in `mismatch`) every id whose job's mark differs from the one named for it; an id that
`marks` does not name is removed whatever its mark. A driver whose endpoint does not echo the mark
(`started`, `attached`, `list`) or does not report `running` and `mismatch` fails closed:
`not_offered`. The feature `job_marks` marks the scenarios that need these.

`env` (on `exec` and `job_start`) is an object of strings: the command's own
environment. `stdin_open: true` keeps the job's stdin open for `job_write`; a job started without it
reads EOF. `job_write` puts `data_b64` (at most 128 KiB) at position `at` of the job's stdin stream
and answers how many bytes of the stream have been applied (`written`); bytes below `written` are
skipped, so a repeated write changes nothing; `eof: true` closes the stdin after the data. A write
the job cannot take (no stdin, closed, a gap that never filled) is `conflict`, a job that is not
there `not_found`, and one over 128 KiB `invalid_request` with nothing sent. `job_signal` sends the
named signal (`SIGHUP`, `SIGINT`, `SIGQUIT`, `SIGUSR1`, `SIGUSR2`, `SIGTERM`, `SIGKILL`; any other
name is `invalid_request`) and answers the ids that were running. `stderr_ranges` in `job_read` is
`[[from, len], ...]`, absolute offsets of the window's bytes that came from stderr, absent when there
are none; `stderr_b64` in `job_attach` is the bytes of its stderr frames. The features `exec_env`,
`job_streams`, `job_stdin` and `job_signal_op` mark the scenarios that need these.

**Terminals** (`job_pty`). `pty: {cols, rows}` on `job_start` and `job_start_held` runs the command on a pseudo-terminal
of that size (both integers from 1 to 1024; any other value is `invalid_request` and nothing is sent). The result
echoes it as `pty`. A client whose endpoint did not echo the terminal (an endpoint that predates it ran the job
without one) stops the job and answers `not_offered`: it never drops `pty` quietly. A terminal's stdin is open
(`stdin_open` is implied), its output is one stream (every byte is stdout: no `stderr_ranges` in `job_read`, no
`stderr_b64` in `job_attach`, and a `\n` the program prints reads `\r\n`), and `job_write` takes no `eof`:
`eof: true` is `invalid_request` and applies nothing (write `0x04`, Ctrl-D, instead). `job_resize` sets the size
(`{cols, rows}`, absolute, so a retry changes nothing): a size outside the bounds is `invalid_request` with nothing
sent, a job that is not there `not_found`, and a job with no terminal, an ended one or a terminal whose keeper is
gone `conflict`. `job_list` and `job_read` carry `pty: {cols, rows, open}` for terminal jobs only (`open` is false
once the terminal's keeper is gone, and input and resize are then `conflict`). An `error` of a refused `job_write`
carries `written`, the stream's length applied so far, when the endpoint says. MCP has no terminal and reports the
feature missing.

`job_kill` and `job_wipe` take `grace_ms?` (default 300): the time between SIGTERM and SIGKILL. `job_attach`
and `job_start_held` take `heartbeat_seconds?`: whole seconds 1 to 240, sent as the `Keepalive-Ping-Interval`
request header; any other value is `invalid_request` and nothing is sent. `job_read` takes `gone_as_error?`: a job
that does not exist answers `{state: "gone", ...}` (the wire's answer) unless it is set, when the answer is the
client's typed error. The features `job_errors` and `job_options` mark the scenarios that need these.

**Typed job errors** (`job_errors`). An `error` may carry `code` beside `kind`: the job condition, a finer type of
`kind` (a client that has the typed class, such as `JobGoneError extends NotFoundError`, reports both). A driver
reports `code` only for these, and a scenario may expect it:

| `code`               | `kind`        | when                                                                                                                 |
| -------------------- | ------------- | -------------------------------------------------------------------------------------------------------------------- |
| `job_gone`           | `not_found`   | `job_attach`, `job_write`, `job_keep` or `job_seen` of no job; `job_read` of a removed job with `gone_as_error`      |
| `job_exists`         | `conflict`    | `job_start` of an id that exists (409)                                                                               |
| `key_conflict`       | `conflict`    | `job_start` with a key used for another command or under another id (409)                                            |
| `disk_full`          | `io`          | `job_start` on a full disk (507)                                                                                     |
| `job_running`        | `conflict`    | `handle_remove` of a running job                                                                                     |
| `output_lost`        | `output_lost` | `handle_output` with `gaps: "error"` when output was lost                                                            |
| `stdin_never_opened` | `conflict`    | `job_write` to a job started without `stdin_open`                                                                    |
| `stdin_closed`       | `conflict`    | `job_write` after EOF, or to a job that ended: retrying cannot succeed                                               |
| `stdin_gap`          | `conflict`    | `job_write` ahead of the stream whose earlier bytes never came (after 30 s)                                          |
| `stdin_taken`        | `conflict`    | a stdin write of a handle whose stream another writer took                                                           |
| `sandbox_gone`       | `not_found`   | a handle's stream got the backend's own answer that the sandbox no longer exists (the client kernel's `SandboxGone`) |
| `session_ended`      | `not_found`   | a handle's stream got the front's own answer that the session has ended (`SessionEnded`)                             |

`disk_full` needs a full spool disk, which the clients' own tests cover against a scripted endpoint. `stdin_gap` is a
30 s wait (`jobs.stdin.a-write-ahead-of-the-stream-is-a-gap-and-the-fill-lets-it-land`). A busy endpoint (429, 16
writes already wait) is not an error: the client kernel (`crates/job-client`, `write.rs`) waits and sends the same
position again, so no scenario can see it (17 concurrent writes are needed to cause one); the clients' own tests
cover it against a scripted endpoint, and `job_write` returns once the write has landed, short writes included.

### Job handles

The public `Job` surface of each client (`sb.jobs.start(...)` and the methods of what it returns), as ops. A scenario names
each handle with `h`, a string; the driver keeps the handle it built under that name for the life of its process, so one
step starts a job and another reads it, kills it or resumes it. Every op carries `scope`. A handle that was never made is
`invalid_request`. An end is `{exit_code, signal, status}`: `exit_code` is null when a signal killed the shell, `signal` is
its Linux name (`"SIGKILL"`) and null otherwise, and `status` is the wire's (the exit code, or 128 plus the signal).

| op                      | request                                                                                                               | result                                                                                                                                                                                                                                                                                                       |
| ----------------------- | --------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `handle_start`          | `h`, `scope`, `command`, `args`, `job?`, `cwd?`, `env?`, `label?`, `stdin?`, `pty?`, `hold?`, `idempotency_key?`      | `{id, pid, mark, cursor?, pty?}`: `job` is the id (omitted: the client picks one); `stdin: true` keeps stdin open; `pty` runs a terminal; `hold: true` ties the job to the handle's connection until `handle_keep` (`job_handle_hold`)                                                                       |
| `handle_get`            | `h`, `scope`, `job`                                                                                                   | `{id, mark, cursor?}`: the current incarnation of `job`, from offset 0                                                                                                                                                                                                                                       |
| `handle_resume`         | `h`, `scope`, `cursor`                                                                                                | `{id, mark, cursor}`: exactly the incarnation and offset the cursor names (`job_handle_cursor`); a job that is gone or whose id was reused is `job_gone`, a cursor that is not a cursor is `invalid_request`                                                                                                 |
| `handle_output`         | `h`, `scope`, `from?` (the handle's position, or `"seen"`), `text?`, `gaps?` (`report`, `error`), `stop_after_bytes?` | `{output_b64 \| text, stderr_b64?, chunks, streams, dropped, first_offset, end_offset, cursor?, end?}`: `output_b64` is stdout (all of a terminal's output), `streams` the sorted names of the streams seen; `end` is absent when `stop_after_bytes` stopped it first (the handle detached; the job runs on) |
| `handle_collect`        | `h`, `scope`, `from?`, `remove?`                                                                                      | `{end, output_b64, stdout_b64, stderr_b64, dropped, cursor?}`: `remove` deletes the incarnation once its end was taken (`job_handle_remove_on_exit`)                                                                                                                                                         |
| `handle_wait`           | `h`, `scope`, `timeout_ms?`, `remove?`                                                                                | an end; memoized, never consumes output; a deadline is `timeout` and kills nothing                                                                                                                                                                                                                           |
| `handle_info`           | `h`, `scope`                                                                                                          | `{id, state, mark, command, args, label, pty, end, kept, num, kind, seen, output_start, output_end, started_at, ended_at}`: `started_at` and `ended_at` are the epoch seconds the sandbox recorded, `ended_at` null while it runs (`job_handle_times`); `job_gone` when it was removed or its id was reused  |
| `handle_kill`           | `h`, `scope`, `grace_ms?`, `remove?`                                                                                  | `{survivors: [{id, detail}]}`                                                                                                                                                                                                                                                                                |
| `handle_signal`         | `h`, `scope`, `name`                                                                                                  | `{sent}`: true if the job was running and was signalled; a name outside the seven is `invalid_request`                                                                                                                                                                                                       |
| `handle_remove`         | `h`, `scope`                                                                                                          | `{}`: a running job is `conflict` (`job_running`), an id that names another job now `not_found` (`job_gone`), an id with no job a no-op                                                                                                                                                                      |
| `handle_keep`           | `h`, `scope`, `num?`, `kind?`, `seen?`, `notify?` (`{url, token}`)                                                    | `{}` (`job_handle_keep`); a `notify` the sandbox's grammar refuses refuses the keep as `invalid_request` and records nothing (`job_handle_notify`)                                                                                                                                                           |
| `handle_mark_seen`      | `h`, `scope`, `offset`                                                                                                | `{}` (`job_handle_keep`)                                                                                                                                                                                                                                                                                     |
| `handle_stdin_write`    | `h`, `scope`, `data_b64`, `at?`                                                                                       | `{written, closed?}`: appended at the handle's position (a handle from `handle_get` asks the sandbox first), or at `at`                                                                                                                                                                                      |
| `handle_stdin_end`      | `h`, `scope`                                                                                                          | `{}`: closes stdin                                                                                                                                                                                                                                                                                           |
| `handle_stdin_position` | `h`, `scope`                                                                                                          | `{written}`                                                                                                                                                                                                                                                                                                  |
| `handle_resize`         | `h`, `scope`, `cols`, `rows`                                                                                          | `{}`: a terminal job only; the handle keeps this size and sends it again after every reattach, before any output (`jobs.pty.resize-on-reattach`)                                                                                                                                                             |
| `handles_list`          | `scope`                                                                                                               | `{jobs: [handle_info results]}`                                                                                                                                                                                                                                                                              |
| `handles_remove_ended`  | `scope`                                                                                                               | `{removed: [ids]}`                                                                                                                                                                                                                                                                                           |
| `handles_wipe`          | `scope`, `grace_ms?`                                                                                                  | `{survivors: [..]}`                                                                                                                                                                                                                                                                                          |

`code` joins `kind` for the two conditions of a handle (`job_errors`): `job_running` (`conflict`: `handle_remove` of a running
job) and `output_lost` (kind `output_lost`: output lost with `gaps: "error"`). A stdin write's retry (`429`, a gap) is still the
wire's answer here: it moves into the client kernel with the stdin slice.

The Rust driver reports a terminal's stream as `"pty"` like the others; it has no text mode, so `text: true` is the lossy UTF-8
decoding of the bytes, and `gaps: "error"` is the driver's own check of `Chunk.dropped`. MCP has no handle object, only the
arguments each tool call repeats, so its driver builds a handle from them and offers what the tools express: start, get, output,
collect, wait, info, kill, signal, remove, stdin and the scope ops. It reports `job_handle_cursor`, `job_handle_keep`,
`job_handle_remove_on_exit`, `job_handle_gap`, `job_errors` and `job_pty` missing, each with its reason in `hello.missing`.

### Files (layer 2)

| op                   | request                                                                                                                          | result                                                                                                                                                                    |
| -------------------- | -------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `stat`               | `path`                                                                                                                           | `{exists: false}` or `{exists: true, kind, size, mtime, writable}` (`kind` `file`/`dir`/`other`; `mtime` epoch seconds, fractional: a JSON number such as `981173106.25`) |
| `read`               | `path`, `offset?` (0), `max?` (to end of file)                                                                                   | `{data_b64}`                                                                                                                                                              |
| `write`              | `path`, `data_b64`                                                                                                               | `{}`                                                                                                                                                                      |
| `write_if_unchanged` | `path`, `data_b64`, `expected_mtime` (**required**; a number as `stat` gave it, fraction included, or null for "must not exist") | `{}`, or error `conflict`                                                                                                                                                 |
| `mkdir`              | `path`                                                                                                                           | `{}`                                                                                                                                                                      |
| `list`               | `path`, `include_hidden?` (false), `limit?` (10000)                                                                              | `{entries: [{name, kind, size}]}` (order unspecified)                                                                                                                     |
| `search`             | `pattern`, `root`, `literal?`, `ignore_case?`, `glob?`, `glob_exclude?`, `limit?` (100), `before?`, `after?`                     | `{hits: [{path, line, text, is_match}], truncated, note}`                                                                                                                 |
| `remove`             | `path`                                                                                                                           | planned: no counterpart in the reference                                                                                                                                  |
| `upload`             | `path` (remote dir), `entries` (a tree), `sources?` (names in the tree), `chunk_bytes?`                                          | `{files, dirs, links, bytes, skipped_links, skipped_link_count}`: section 5.8                                                                                             |
| `download`           | `path` (remote path), `prefill?` (a tree)                                                                                        | `{files, dirs, links, bytes, skipped_links, skipped_link_count, entries}`: what was extracted, as a tree listing                                                          |
| `extract`            | `tar_b64`, `prefill?`                                                                                                            | as `download`, for an archive the harness supplies: the local half of a download, with a hostile archive standing in for a hostile sandbox. No endpoint is reached        |

A write that fails its precondition is an error, never `{written: false}`: the
reference returns a boolean, and the driver turns `false` into `conflict`.

### Trees (bulk copy)

The driver's own machine is the _local_ side of a copy. A request describes a
local tree and the driver builds it in a fresh temporary directory, calls the
client's `upload` on it, or extracts into a fresh temporary directory and
reports what it finds. A **tree** is a list of entries:

```json
{ "path": "d/f.txt", "type": "file", "mode": "0644", "data_b64": "aGk=", "mtime": 1500000000 }
{ "path": "big.bin", "type": "file", "pattern_b64": "AAEC", "size": 52428800 }
{ "path": "d", "type": "dir", "mode": "0755" }
{ "path": "l", "type": "symlink", "target": "d/f.txt" }
{ "path": "pipe", "type": "fifo" }
```

`type` is `file` (the default), `dir`, `symlink` or `fifo`. `mode` is an octal
string (files default `0644`, directories `0755`). A file's content is
`data_b64`, or `pattern_b64` repeated and cut to `size` bytes (so a 50 MB file
is not a 67 MB line). `mtime` is epoch seconds. Parent directories not listed
are created `0755`. In a symlink `target`, `${OUTSIDE}` is the absolute path of
an empty directory beside the extraction directory (see below). Directory modes
are applied last, deepest first.

`upload`'s `sources`, when present, is a list of paths in the tree to upload by
base name instead of the whole tree's contents; `chunk_bytes` lowers the chunk
size (at least 512) so a small tree walks the staged path. `download` and
`extract` extract into an empty directory `local`, first building `prefill`
(a tree) in it, and answer with the counts and `entries`, a listing of `local`
sorted by path:

```json
{ "path": "d/f.txt", "type": "file", "mode": "0644", "size": 2, "sha256": "...", "mtime": 1500000000 }
{ "path": "d", "type": "dir", "mode": "0755", "mtime": 1500000000 }
{ "path": "l", "type": "symlink", "target": "d/f.txt" }
```

The directory holding `local` also holds `outside`, empty. **After the call, a
driver MUST fail the op with `io` if anything else is in that directory or if
`outside` is not empty**: that is how a scenario sees a write that escaped its
target, whatever the client answered.

## 4. Errors

| kind                                                                      | when                                                                                |
| ------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| `not_found`, `is_directory`, `not_a_directory`, `permission_denied`, `io` | a command ran and failed (FILES-OVER-EXEC section 3.3)                              |
| `invalid_query`                                                           | the search pattern or glob was rejected                                             |
| `conflict`                                                                | `write_if_unchanged`: the mtime is not the expected one                             |
| `too_large`                                                               | the endpoint's answer exceeded the response cap                                     |
| `auth`                                                                    | HTTP 401 or 403                                                                     |
| `timeout`                                                                 | the request deadline passed                                                         |
| `transport`                                                               | unreachable, reset, or a stream that broke                                          |
| `protocol`                                                                | the answer is not the protocol; a tar from the sandbox is unsafe or malformed (5.8) |
| `endpoint`                                                                | any other non-2xx status                                                            |
| `output_lost`                                                             | `handle_output` with `gaps: "error"`: output was lost before it could be read       |
| `invalid_request`                                                         | the **request** cannot be formed; nothing was sent                                  |
| `unsupported`                                                             | the **driver** does not implement the op                                            |

`unsupported` is how a driver reports a capability it does not have. It is never
a pass: see section 6.

## 5. Scenarios

A scenario file is `{suite, version, description, scenarios: [...]}` and is
named `<suite>.json`. A scenario:

```json
{
  "id": "files.write.through-symlink",
  "description": "...",
  "requires": {"find_printf": true},
  "planned": "T7",
  "connect": {"bearer": "wrong"},
  "setup": [ {step}, ... ],
  "steps": [ {step}, ... ]
}
```

Only `id`, `description` and `steps` are required. IDs are stable, unique and
start with the suite name. A **step** is an op request plus harness fields:

```json
{
  "id": "stat",
  "op": "stat",
  "path": "${ROOT}/f",
  "expect": { "ok": { "size": 5 } },
  "save": { "m": "mtime" }
}
```

`id` (unique in the scenario; a **check** is `<scenario id>/<step id>`), `op`
and the op's own fields go to the driver. The harness fields are not sent:
`expect`, `save`, `poll`, `xfail`, `note`, `via` (see Relay).

### Running a scenario

1. If `planned`, skip it and print `skipped: planned (<value>) <id>`.
2. Evaluate `requires` (below); if unmet, print `skipped: <why>: <id>`.
3. If the driver does not list every op the scenario uses in `hello.ops`, the
   checks that need the op are **unsupported**, never passes (except that a step
   expecting `error.kind` `unsupported` for an op the driver lacks is fine). A
   missing op in `setup`, or in a step that `save`s a value, makes the whole
   scenario unsupported; otherwise only the steps that use the op are, and the
   rest run.
4. Use the backend's driver, or if `connect` is present a fresh driver whose
   `CONFORMANCE_BEARER` and `CONFORMANCE_URL` are replaced by `connect.bearer`
   (`null` meaning none) and `connect.url`, or, with `connect.edge`, by an edge
   (below).
5. Make the scenario's directory `${ROOT}` (`mkdir -p` through `exec`), run
   `setup` steps (each must reach the driver and return `ok` or `error`;
   `setup` is not counted), then the `steps` in order, each a check.
6. Afterwards, best effort: `job_wipe` the scope and remove `${ROOT}`.

### Variables

Any string in a step is substituted before sending. `${ROOT}` is an absolute,
unique, empty directory in the sandbox, `${WORK}` its parent, `${SCOPE}` a
unique job scope (`[0-9a-z]`). `save: {"name": "dotted.path"}` stores a value
from the step's `ok` result (array indices are numbers in the path) as
`${name}`. A string that is exactly one variable becomes the saved value with
its type; otherwise the text is interpolated.

`{"$repeat": {"b64": "...", "times": N, "len": L}}` anywhere a base64 string is
wanted stands for the base64 of the decoded chunk repeated `N` times and, if
`len` is given, cut to `L` bytes.

### Derived views

For every field `X_b64` in an `ok` result, the harness also exposes `X_utf8`
(decoded as UTF-8, bad bytes as U+FFFD), `X_len` (byte count) and `X_sha256`
(lowercase hex), so an expectation can speak of text or of a digest.

### Expectations

`expect` is `{"ok": E}` or `{"error": E}` (default `{"ok": {}}`); the response
must have that key. `E` matches the value:

- an **object** matches when every key in `E` matches the same key of the value
  (extra keys in the value are fine; a missing key is `null`);
- an **array** matches when it has the same length and every element matches;
- a scalar matches when equal (numbers compare as numbers);
- an object with a single key starting with `$` is a matcher: `$any` (present),
  `$absent` (null or missing), `$type` (`null boolean number string array object`),
  `$re` (regular expression, unanchored), `$contains` (substring), `$gt`, `$gte`,
  `$lt`, `$lte`, `$oneof` (list of alternatives), `$not`, `$len` (array length
  or string byte length), `$unordered` (an array with the same elements in any
  order), `$includes` (an array containing elements that match each item).

### poll

`"poll": {"timeout_ms": 5000, "interval_ms": 50}` repeats the step until the
expectation matches or the time runs out (then the last mismatch is the
failure). Used for job state.

### requires

All of: `find_printf`, `read_window` (booleans, compared with `capabilities`);
`search_engine` (a value or a list of acceptable values); `auth` (true when the
backend demands a bearer); `not_root` (the sandbox user is not uid 0, so
permission checks mean something); `commands` (a list that `command -v` finds in
the sandbox); `vars` (a list of variable names the backend defines, see below); `host` (a list of host
actions, see Host steps: a backend that cannot do one makes the scenario unsupported).

`backend` (a list of backend names, such as `local-plain`) limits a scenario that does not depend on
the sandbox, only on the client (its own deadline), to those backends; it is skipped elsewhere.

`features` (a list of names) is judged against the **driver**, not the backend: a scenario
whose `requires.features` names a feature that the driver's `hello.features` lacks is
**unsupported** as a whole (never skipped, never a pass), with the driver's reason from
`hello.missing`. A driver that lists no `features` lacks them all. A feature marks a
scenario whose point is something a driver's transport cannot show, however the outcome reads:

| feature                     | the scenario needs                                                                                                                                        |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `frames`                    | the stream's own frames (heartbeats, splitting of output into frames), not only its final answer                                                          |
| `unbounded_stream`          | a stream longer than any retention window: output beyond 8 MiB arrives whole, with no head lost                                                           |
| `exit_signal`               | a kill by signal N told apart from an exit of 128+N (`signal` in place of `exit_code`; for jobs, `signal` beside `code`)                                  |
| `exec_env`                  | a command's own `env` on `exec` and `job_start`                                                                                                           |
| `job_streams`               | a job's stderr told from its stdout: `stderr_ranges` in `job_read`, `stderr_b64` in `job_attach`                                                          |
| `job_stdin`                 | `job_start`'s `stdin_open` and `job_write`                                                                                                                |
| `job_signal_op`             | `job_signal`                                                                                                                                              |
| `job_errors`                | `error.code`: the typed job errors above                                                                                                                  |
| `job_marks`                 | `mark` on `job_start`, `job_start_held`, `job_list` and `job_attach`; `output`, `marks`; `command`, `args`, `output_start`, `output_end`                  |
| `job_options`               | `job_start_held`, `job_keep`, `job_seen`, `grace_ms` on `job_kill` and `job_wipe`, `heartbeat_seconds`                                                    |
| `job_pty`                   | `pty` on `job_start` and `job_start_held`, `job_resize`, and `pty` in `job_list` and `job_read`                                                           |
| `job_start_key`             | `idempotency_key` on `job_start` and `job_start_held`                                                                                                     |
| `job_handle_cursor`         | `handle_resume`, and `cursor` in the handle results                                                                                                       |
| `job_handle_keep`           | `handle_keep`, `handle_mark_seen`, and `from: "seen"` on `handle_output`                                                                                  |
| `job_handle_remove_on_exit` | `remove` on `handle_wait` and `handle_collect`                                                                                                            |
| `job_handle_gap`            | `gaps: "error"` on `handle_output`, and output the sandbox no longer holds                                                                                |
| `job_handle_hold`           | `hold` on `handle_start`                                                                                                                                  |
| `job_handle_notify`         | `notify` on `handle_keep`                                                                                                                                 |
| `job_handle_times`          | `started_at` and `ended_at` in `handle_info`, and `ended_at` in the end of `handle_wait`, `handle_collect` and `handle_output` (equal to `handle_info`'s) |

A scenario with `"connect": {"sandbox": "own"}` runs against a throwaway sandbox that the harness starts for it (a
fresh driver is connected to it), so it may destroy it: the `delete_sandbox` host step is the backend's own delete of
that sandbox, after which nothing answers. A backend that cannot start one (everything but `e2b`) **skips** the scenario,
visibly, as it skips one that needs a variable it lacks. The sandbox is deleted when the scenario ends, whatever its outcome.

### Host steps

A step with a `host` key in place of `op` acts on the machine under the backend, between driver operations. It is
not sent to the driver and needs no `hello.ops`; its answer is `{}` (or an object) for `ok`, and a failure is an
`io` error. `requires.host` lists the actions a scenario uses, and a backend that cannot do one makes the whole
scenario **unsupported** there (never skipped quietly, never a pass). The actions:

| action           | does                                                                                                                                                                                                                                                                                                 | backends               |
| ---------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------- |
| `restart_execd`  | Restarts the endpoint's process (SIGHUP, execd's restart, which leaves its jobs running; then starts a new one on the same URL, root, job directory and state directory), so what a job's keeper holds outlives it. The first request after it may hit a connection the old process closed: poll it. | the `local-*` backends |
| `delete_sandbox` | Deletes the sandbox the scenario started for itself (`connect.sandbox: "own"`) with the backend's own delete, so that the endpoint answers as the backend answers for a sandbox it no longer has. Never the backend's shared sandbox.                                                                | the `e2b` backend      |
| `kill_keepers`   | SIGKILLs every terminal keeper process whose spool is under the endpoint's job directory; answers `{killed: N}`.                                                                                                                                                                                     | the `local-*` backends |

The container backends and `beyond` do not offer them: nothing there supervises the endpoint's process (a
container ends with it), so a restart would need a supervisor the backend does not have. The `e2b` backend does:
it signals the VM's execd as root and starts a new one with the command that started the first.

A backend may define directories beyond `${ROOT}` and `${WORK}`, as variables:
`${RO}` (a read-only mount holding one file, `existing`, with content `old`),
`${LOCKED}` (a directory the sandbox user may not write, holding the same file)
and `${TINY}` (a 1 MiB filesystem). The `environments` suite uses them and is
skipped, visibly, where a backend does not provide them.
The `e2b` backend also defines `${EXECD_RESTART}`, a command that restarts its execd on the same jobs ledger (a `SIGHUP`:
the jobs run on): `${EXECD_RESTART} MARKER` returns at once, and `MARKER` exists once the new execd answers. The
`jobs-key` suite's restart scenario `requires.vars` it.

The `spool` suite needs `${SPOOL_STATE}` (execd's `EXECD_STATE_DIR`, on a tmpfs) and `${SPOOL_JOBS}`
(`EXECD_JOBS_DIR`, on disk), and a sandbox user that is not root. Only the `e2b` backend defines them: it
launches execd as Beyond deploys it, with `EXECD_STATE_DIR=/run/execd-state` and
`EXECD_JOBS_DIR=/var/tmp` (so every E2B scenario runs with the ledger on). The scenario fails unless the state
directory is a tmpfs, then asserts that a kept job's 8 MiB of output is on disk under `${SPOOL_JOBS}`,
that `${SPOOL_STATE}` holds only the ledger, and that `Shmem` in `/proc/meminfo` grew by under 1 MiB.

### Edge

`"connect": {"edge": {...}}` puts a proxy owned by the harness between a fresh driver and the
backend's endpoint (plain `http://` only; a scenario is skipped where the backend has no such
endpoint). The edge talks to the backend with the backend's own bearer, so the same scenario runs on
every backend. Configuration:

- `tokens`: the edge issues the bearer. The driver gets `CONFORMANCE_TOKEN_CMD` (no
  `CONFORMANCE_BEARER`), and the edge answers `401` to every token but the current one. `true` is a
  command that prints it, `"fail"` one that exits 1, `"empty"` one that prints nothing. Without
  `tokens` the driver sends no bearer and the edge accepts anything.

A step with an `edge` key in place of `op` drives the edge between driver operations; it is not sent to
the driver and needs no `hello.ops`. Its keys, all optional, and its answer:

- `expire`: the current token stops working. `true` also makes the token command print a new one;
  `{"mint": false}` leaves it printing the dead one.
- `set`: `delay_ms` (wait this long before passing each request on: a sandbox waking up) and
  `fault`, applied to every request until changed (or, with `for_ms` inside the fault, for that long and then
  cleared by the edge itself: an endpoint that is down for seconds), `null` clearing it: `{"kind": "status", "status",
  "body"}` answers that status; `{"kind": "garbage", "body", "ndjson"}` answers `200` with a body that
  is not the protocol; `{"kind": "drop"}` closes the connection without an answer; `{"kind": "hang"}`
  never answers; `{"kind": "cut", "body_bytes": N}` passes the answer's head and N bytes of its body,
  then closes.
- `reset`: zero the counters after reading them.

The answer (`ok`) is the counters since the last `reset`: `requests` (received), `rejected` (answered
`401`), `faulted`, `forwarded`, `mints` (runs of the token command), to be matched like any result.
Setup should send one op first (`capabilities`) so the client's one-time probe is not counted.

### Relay

A scenario whose steps (or `setup`) carry `"via": "A"` or `"via": "B"` is a **relay
scenario**: it proves that two clients working on one sandbox agree. `via` is a harness
field, not sent. A step without `via` goes to A. The harness:

- starts one process of every registered driver against the backend, as for the
  ordinary scenarios, and binds A and B to **every ordered pair of distinct
  drivers**: with N drivers, N(N-1) pairs, each running every relay scenario once.
  Both drivers address the same sandbox, share `${ROOT}` and `${SCOPE}`, and run
  one step at a time (a step completes before the next is sent, whichever driver
  it goes to);
- runs a pair of a driver with itself (A and B two separate processes of it) only
  for the scenarios that say `"same_driver": true`;
- requires every op of the scenario in the `hello.ops` of the driver the step goes
  to (else the scenario is `unsupported` for that pair), evaluates `requires`
  against both, and matches `xfail.drivers` against the driver the step goes to;
- skips relay scenarios in the ordinary single-driver runs, and on backends that
  run only some suites;
- reports each pair as its own cell, `relay:A>B`, per backend, counted like any
  other cell. `connect` is not allowed in a relay scenario.

A client that is wrong about a shared fact fails in the pair that exposes it: the
cell name says which direction (A wrote, B read).

### xfail

`"xfail": {"drivers": ["agent-reference"], "reason": "...", "when": {requires}}`
marks a check the named driver (the `driver` its `hello` reports) is known to fail because of a reference defect
listed in FILES-OVER-EXEC. For that driver (and only when `when` holds) the
check **must fail** and is counted as a known defect; if it passes, the harness
reports an error so the mark is removed. Every other driver treats the check as
an ordinary check and must pass it.

## 6. Outcomes

Per check: `pass`, `fail`, `skip` (planned or `requires` unmet), `unsupported`
(the driver lacks an op), `known defect` (xfail failed as expected). A run
succeeds only with no `fail`. Counts are reported separately and `skip` and
`unsupported` are never added to `pass`. A driver may declare the ops it knows
it does not implement yet; any other `unsupported` fails the run.

## 7. Backends

A backend is a URL (and optionally a bearer) of an exec endpoint, plus a way for
the harness to make a writable directory in it (`${WORK}`). `execd`, started
anywhere, is the reference backend; any endpoint that speaks the protocol can be
tested, and `requires` skips what its sandbox cannot do (the environment probe
decides `find_printf`, `search_engine` and the rest).
