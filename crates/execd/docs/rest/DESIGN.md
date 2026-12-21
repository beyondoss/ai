# execd REST API: design

Status: proposed, 2026-12-18. Inputs: [REVIEW.md](REVIEW.md), [INVENTORY-RPC.md](INVENTORY-RPC.md), [INVENTORY-FILES.md](INVENTORY-FILES.md).

**Rule: the best part is no part.** Every route, field and default below names the job it serves (J1–J13 in
REVIEW.md) and its evidence in code. Anything without both is cut, and the cut is listed with its reason. Lenses: **JTBD** (a job
with code evidence), **Jakob** (what a developer already knows from HTTP/Stripe/k8s/S3), **DOET** (signifiers,
feedback, constraints).

## What does not change

- **The RPC.** `POST` to any path outside `/v1/` behaves byte-for-byte as today. REST handlers call the same
  internal functions and job kernel. No kernel decision is added, so no proof changes.
- **Health.** `GET|HEAD /livez`, `/healthz` stay where they are. Probes are configured against them, and a `/v1` copy would be a second part doing the same job.
- **Auth.** The same bearer (or embedder authorizer) on every route, failing closed. `401` before anything else.

## Cross-cutting

| Element         | Decision                                                                                                                                                                                                                                                                                                                                                 | Justification                                                                                                                                                      |
| --------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Prefix          | `/v1/`                                                                                                                                                                                                                                                                                                                                                   | Today every POST path is exec (`http.rs:637`); a prefix is the one namespace no real client posts exec to. Jakob: Stripe, GitHub.                                  |
| Errors          | `{"error":{"code":"job_not_found","message":"..."}}`, one shape on every `/v1` route                                                                                                                                                                                                                                                                     | DOET feedback: a stable `code` to branch on and a `message` for humans. Jakob: Stripe. Replaces today's two shapes (`"sentence"` vs `"code"`).                     |
| Statuses        | `404` missing, `409` state conflict, `400` invalid input, `413` too large, `422` command ran but its answer can't be returned, `429`/`503` + `Retry-After`                                                                                                                                                                                               | One meaning per status, unlike today (`read` of a missing job is `200 gone`, `attach` is `404`).                                                                   |
| Generic codes   | `400 invalid_request` (malformed body, wrong types; Stripe's name), `400 unknown_field`, `401 unauthorized`, `404 not_found` (no such `/v1` route; there is no `/v1` health copy), `405 method_not_allowed` + `Allow`, `422 output_too_large` (also delivered as the body under an early-committed `200`), `503 overloaded` / `retiring` + `Retry-After` | One name per meaning across every area                                                                                                                             |
| Command outcome | HTTP status is the request's outcome; `exit_code` in the body is the command's                                                                                                                                                                                                                                                                           | DOET: a failing command is not a failed request. Unavoidable for long runs: headers are committed before the end (heartbeat).                                      |
| Binary in JSON  | Standard padded base64 (`stdout`, `stderr`, `stdin`, job output)                                                                                                                                                                                                                                                                                         | JSON can't carry bytes; exactness is the job (J1, J4). Wherever the body _is_ the bytes (files, job stdin), it's raw `application/octet-stream`.                   |
| Streams         | NDJSON, today's frame vocabulary, chosen by an explicit visible parameter (`stream` in a POST body, `follow` in a GET query)                                                                                                                                                                                                                             | DOET signifier: the choice shows up in the schema. An `Accept` header is invisible to agents reading the spec. One frame vocabulary for RPC and REST: one decoder. |
| Heartbeats      | `Keepalive-Ping-Interval` header, as today                                                                                                                                                                                                                                                                                                               | Silent command ≠ hung connection (J2). No new knob.                                                                                                                |
| Scope           | `?scope=` query on every job route, default `""`                                                                                                                                                                                                                                                                                                         | Scope is the job namespace (`id` is unique per scope). Simple users never see it (progressive disclosure); the URL still names one resource.                       |
| Unknown fields  | `400 unknown_field`                                                                                                                                                                                                                                                                                                                                      | DOET constraint: today a typo (`"timeout"`) silently changes behaviour (INVENTORY-RPC §5.3). Strict input is free for a new surface.                               |
| Contract        | `GET /openapi.json` (root), a checked-in document (see "OpenAPI: decisions"); describes `/v1` and the RPC (`POST /`)                                                                                                                                                                                                                                     | J13. Root is where tools look (Jakob). GET on the root is free: the RPC is POST-only. An embedder's hook still wins if it claims the path.                         |

## Exec

| Route           | Job                                       | Evidence                       |
| --------------- | ----------------------------------------- | ------------------------------ |
| `POST /v1/exec` | J1 run a command; J2 with `"stream":true` | RPC one-shot/stream, `exec.rs` |

Body: `command` (required), `args`, `cwd`, `env`, `timeout_ms`, `stdin` (base64; one-shot only: with `stream:true` it is `400 invalid_request` and nothing runs, where the RPC's stream drops it silently, INVENTORY-RPC limitation 6), `stream`. Each is an
existing RPC field with the same rules (env limits, base64, timeout kills the group). Responses as the RPC:
`200 {"exit_code","stdout","stderr"}`; NDJSON frames when streaming; hang-up kills the group.

Cut: `job` (jobs are their own resource), the `command:"true"` filler (no route needs a dummy command).

## Jobs

| Route                                                 | Job                                                                                                                                                                                                                                                                                          | Replaces RPC                  | Why this shape                                                                                                                                                                                                                                                                                                |
| ----------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `POST /v1/jobs`                                       | J3 start; J8 safe retry via `Idempotency-Key` header                                                                                                                                                                                                                                         | `start`                       | Jakob: Stripe's header. Body: `id` (required: callers name jobs, `jobs_native.rs`), `command`, `args`, `cwd`, `env`, `label`, `name`, `retain_bytes`, `stdin_open`, `pty{cols,rows}`, `hold`. `name` is unique among the scope's running jobs (`409 name_taken`), the started object and a list row carry it with its `run`. `201` + started object; `hold:true` streams it as the first NDJSON frame (the bash tool's "hand a slow command back as a job", README). |
| `GET /v1/jobs`                                        | J4 find my jobs                                                                                                                                                                                                                                                                              | `list`                        | Collection GET. Same rows, same 512 ended-row cap + `more`.                                                                                                                                                                                                                                                   |
| `GET /v1/jobs/{id}`                                   | J4 "is my build done?"                                                                                                                                                                                                                                                                       | `list` row / `read max=0`     | Jakob: every resource you can create you can GET. Returns that job's list row. `404` if absent.                                                                                                                                                                                                               |
| `GET /v1/jobs/{id}/output`                            | J4 read from an offset (`offset`, `max` default 128 KiB = the client's `READ_MAX`, `sandbox/src/exec_endpoint/jobs.rs:22`; the RPC's default of 0 returns no bytes, a DOET trap); `follow=true` streams (attach); `follow=true&output=false` waits for the end only; `mark=` guards ID reuse | `read`, `attach`              | One resource: the output. Following is a way of reading it (Jakob: `kubectl logs -f`). `404` for a missing job, including `read` (fixes `200 gone`).                                                                                                                                                          |
| `POST /v1/jobs/{id}/stdin?at=N&eof=true&timeout_ms=T` | J5 feed input                                                                                                                                                                                                                                                                                | `write`                       | `timeout_ms` bounds the wait as the RPC's top-level field does (short write on expiry). Body is raw bytes, not base64-in-JSON: the body _is_ the input. `at` keeps positional, idempotent writes. Same `409 gap`/`stdin closed`, `429`, 128 KiB cap.                                                          |
| `PATCH /v1/jobs/{id}`                                 | J3/J7/J5: `kept:true`, `seen`, `notify{url,token}\|null`, `pty{cols,rows}`, `num`, `kind`                                                                                                                                                                                                    | `keep`, `seen`, `resize`      | One place to change a job's attributes. Absent field = unchanged (Jakob PATCH), so setting `seen` never drops `notify`, unlike RPC `keep`. `kept:false` is `400`: keeping is one-way.                                                                                                                         |
| `POST /v1/jobs/{id}/signal`                           | J6 interrupt/reload                                                                                                                                                                                                                                                                          | `signal`                      | Body `{"signal":"SIGINT"}`, same 7 names; `204` when delivered. `404` if the job is absent, `409 job_ended` if it has ended (the RPC drops it from `sent` silently; one job per request can say why).                                                                                                         |
| `POST /v1/jobs/{id}/stop`                             | J6 stop but keep its output to read                                                                                                                                                                                                                                                          | `kill`                        | `{"grace_ms":300}` default as today; returns `survivors`. Separate from DELETE because "stop the runaway server, then read its last logs" is a real sequence.                                                                                                                                                 |
| `DELETE /v1/jobs/{id}`                                | J6 make it gone                                                                                                                                                                                                                                                                              | `kill remove:true` / `remove` | Stops it if running (`grace_ms` query), then removes. `mark=` = RPC `marks`. A survivor → `409` with `survivors`, job kept (fail loud).                                                                                                                                                                       |
| `DELETE /v1/jobs?scope=S&grace_ms=G`                  | J6 clean a scope                                                                                                                                                                                                                                                                             | `wipe`                        | `grace_ms` default 300 as today. `scope` must be present, even empty: a bare `DELETE /v1/jobs` is `400`. DOET constraint against an accidental wipe of the default scope.                                                                                                                                     |

Job error codes (standard shape): `400 invalid_job_id`, `invalid_job_name`, `invalid_retain_bytes`, `409 name_taken`, `invalid_idempotency_key`, `invalid_pty`, `unsupported_signal`,
`invalid_notify`, `terminal_has_no_eof`, `missing_scope`, `unknown_field`, `invalid_request` (malformed JSON or wrong types); `404 job_not_found` (also an `attach`/`read`
`mark` mismatch); `409 job_exists`, `key_conflict`, `job_ended`, `no_stdin`, `stdin_closed` (+`written`), `gap` (+`written`),
`no_terminal`, `terminal_hung_up` (+`written`), `mark_mismatch` and `survivors` (+`survivors` list) on DELETE; `413 too_large`;
`429 too_many_writes`; `500 spawn_failed` (+ the execd message, no job left behind); `503 no_terminal_free`, `retiring`,
`overloaded`, each with `Retry-After: 1` (every 503 is "try again": a terminal frees when a job ends, a load
peak passes, a retiring execd's successor takes requests); `507 disk_full` (a job's spool, and every file or archive write that hits `ENOSPC` or `EDQUOT`; the target is unchanged and no temp or new parent directory is left, except an archive whose apply ran out of room part-way: part of it is in place (the message says "part of it" only when a step ran, "none of it" when the first failed), and the kept journal lets the next start of execd apply the rest).

Job response shapes (exact):

- `POST /v1/jobs` → `201`, the RPC's started object (`started`, `mark`, `fenced`, `stdin`?, `pty`?, `key`?). Held: the same object as the first NDJSON frame.
- Job row (`GET /v1/jobs` entries, `GET /v1/jobs/{id}`, `PATCH` response `200`): the RPC `list` row plus `"notify":{"url":"..."}` or
  `null`, never the token. DOET feedback: a caller can see whether a callback is set (the RPC can't), and tests prove a removed or
  refused notify by state, not by waiting for a callback that shouldn't come.
- `GET .../output` → the RPC `read` document, same keys (`state` is never `gone`: a missing job is `404`).
- `POST .../signal` → `204`, no body: a delivered signal has nothing else to report.
- `POST .../stop` and `DELETE /v1/jobs?scope=` → `200 {"survivors":[{"id","pids"}]}`; `DELETE /v1/jobs/{id}` → `204`. Stopping or deleting an ended job succeeds; an unknown id is `404 job_not_found`; a `409 survivors` carries `error.survivors`.
- Held starts and idempotent replays also answer `201`; a replay's body is identical to the first answer (incl. `key`), as Stripe replays a stored response. Held `Content-Type: application/x-ndjson`.
- `GET /v1/jobs/{id}` is the job's row even when the 512-row list cap leaves it out of `GET /v1/jobs`.
- Wrong types anywhere (incl. `id`) and `env` rule violations → `400 invalid_request`; a start that can't spawn → `500 spawn_failed` with the RPC's sentence as `message`.
- Error extras live inside the error object: `{"error":{"code":"gap","message":"...","written":N}}`.
- `429 too_many_writes` carries `Retry-After: 1`. A signal to a job whose row exists but whose process is not spawned yet (the kernel's `Unsent::Absent`: a start in flight, visible to a concurrent client's `GET`) is `409 job_starting` with `Retry-After: 1`, never `404`: `404` means no such job, and `GET /v1/jobs/{id}` answers that job's row. A stop of such a job is not refused: it is owed (the kernel's `Act::StopOwed`, S1). The spawn honours it by killing the group at once, so the job never runs, and the stop (`POST .../stop`, `DELETE /v1/jobs/{id}`, `DELETE /v1/jobs?scope=`, the RPC's `kill` and `wipe`, and a server's shutdown) answers once the job has ended, as for a running job: `200`, or `204` with the entry gone. One that does not end within its grace plus 10 s is `409 survivors` with no pids. Resizing an ended terminal → `409 job_ended`. Invalid `PATCH` values (incl. `kept:false`) → `400 invalid_request`. A `PATCH` body is validated before the job is looked up, so an invalid body on a missing job is `400 invalid_request`, not `404` (the RPC's `keep` checks `notify` before the lookup; one answer per request, and a malformed request is wrong wherever it is sent).
- `PATCH {notify}` triggers the RPC `keep`'s proof-of-reach callback (same `job_ended` body), then the one at the job's end.

Ordering guarantee REST relies on: a job's end and its callback obligation are recorded in one step, before the end is
visible (`jobs.rs:2855-2878`: `Ev::GroupEmpty` → `notify::change` → `bump`). So once a row reads `ended`, an owed callback
is already counted in `Handle::activity().callbacks_owed`.

Notify callbacks (J7): unchanged wire, retry table and redaction; set through `PATCH notify`.

Cut:

- **Multi-id `kill`/`signal`/`remove`.** REST is per job; "all of them" is the scope DELETE. N parallel calls cost round trips only.
- **`stream` on start.** `hold` already decides streaming (INVENTORY-RPC §5.4), so a second flag that is ignored is a false signifier.
- **Separate `keep`/`seen`/`resize` routes.** They're all attribute changes, so one PATCH.

## Files

Rule for a file route: (a) the job has code evidence (a sandbox-mcp tool, a ShellFs op, a Beyond route, or the
FILES-OVER-EXEC spec), **and** (b) exec is a bad tool for it: bytes would cross as base64 through a shell, or the write
must be atomic/conditional, or the answer must be structured. Paths are absolute, or relative to execd's root, follow
symlinks, and every operation runs as the identity commands run as (`EXECD_RUN_AS`).

| Route                                                         | Job                                                                                                                 | Evidence                                                                                                                | Why exec isn't enough                                                                                                                                                             |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /v1/files?path=`                                         | J9 read; `Range: bytes=` for part of a file                                                                         | MCP `read_file`, ShellFs `read_bytes`, Beyond `GET /files`                                                              | Exact bytes, streamed, no 32 MiB cap. `ETag` returned for J10. Jakob: HTTP Range.                                                                                                 |
| `PUT /v1/files?path=`                                         | J10 write atomically, keep mode, make parents; `If-None-Match: *` create-only; `If-Match: <etag>` only-if-unchanged | MCP `write_file` (`create_only`, `if_unchanged_since`), ShellFs `write_bytes`/`write_if_unchanged`, Beyond `PUT /files` | Atomic temp+rename and compare-and-set can't be done safely in one exec. Jakob: HTTP conditional requests.                                                                        |
| `DELETE /v1/files?path=`                                      | J13 remove what you wrote                                                                                           | FILES-OVER-EXEC §5.9 (surfaces run `rm -rf --`)                                                                         | Uniform interface: a resource you can PUT you can DELETE (DOET affordance, Jakob). No new route, just a method. `recursive=true` required for a non-empty directory (constraint). |
| `GET /v1/files/stat?path=`                                    | J11 does it exist, what is it                                                                                       | MCP `stat`, ShellFs `stat`, Beyond `/files/stat`                                                                        | Structured: kind (file/dir/symlink/other), size, mtime, mode, writable, etag.                                                                                                     |
| `GET /v1/files/list?path=`                                    | J11 explore; `glob=` and `depth=` for a tree                                                                        | MCP `list_dir`, ShellFs `list_dir` + `glob`, agent `ls`/`find`                                                          | Structured entries. Glob is listing with a filter, so it's a parameter, not a route. `.gitignore`-aware, `.git` skipped, sorted, `truncated`.                                     |
| `GET /v1/files/search?path=&q=`                               | J12 find text                                                                                                       | MCP `search`, ShellFs `search`, Beyond `/files/search`                                                                  | Structured hits with text and context; regex default, `literal`, `ignore_case`, `glob`, `before`/`after`, `limit`.                                                                |
| `GET /v1/files/archive?path=` / `PUT /v1/files/archive?path=` | J9/J10 move a whole tree in or out                                                                                  | MCP `upload`/`download`, `sandbox/src/bulk.rs`                                                                          | Today tar crosses as base64 in 16 MiB exec chunks. A streamed `application/x-tar` body is the job. Modes and mtimes kept, as bulk.rs does.                                        |

Response shapes (exact; tests assert these and nothing looser):

- **Stat object** (`GET /v1/files/stat`, `PUT` response body): `{"path","kind","size","mtime","mode","writable","etag"}` plus
  `"symlink":"<link text>"` when the path itself is a symlink. `kind` ∈ `file|directory|other`, describing the target (paths
  follow symlinks); a dangling symlink is `404`. `mtime` is RFC 3339 UTC with nanoseconds (the timestamp format Beyond's APIs
  use; precision so an agent can compare). `mode` is a 4-digit octal string, `"0755"` (what `chmod` and `ls` users read;
  `493` signifies nothing). `size` is bytes. `etag` is a quoted strong ETag, also sent as the `ETag` header. It is the SHA-256 (128 bits) of the file's bytes joined to its device, inode, size, mtime and ctime: it follows the bytes (a same-size rewrite in the same clock tick with the mtime put back is a new ETag) and it follows the commit (a REST write puts a new inode in place, so a write of identical bytes is also a new ETag and compare-and-set has no ABA case). A path that is not a readable regular file is tagged by its metadata alone.
- **List** (`GET /v1/files/list`): `{"entries":[{"path","kind","size","symlink"?}],"truncated"}`. `path` relative to the
  requested directory (`a/b.rs` under `depth`/`glob`), sorted component by component in byte order (the order a depth-first walk
  visits names sorted within each directory); a `glob` lists files only. Without `glob`, depth 1; with `glob`, unlimited
  unless `depth` is given. `limit` default 1000 (sandbox-mcp `list_dir`), max 10000 (`fs.rs` `HARD_CAP`). Hidden entries
  included; `.git` skipped; `.gitignore` honoured with or without a repo (ShellFs `--no-require-git`). A glob without `/`
  matches the base name at any depth (ShellFs `basename_only`). Dangling symlinks skipped (ShellFs).
- **Search** (`GET /v1/files/search`): `{"matches":[{"path","line","text","is_match"}],"truncated"}`, one flat list sorted
  by (path, line), context lines `is_match:false`, `line` 1-based, `text` clipped at 500 characters (fs.rs `MAX_LINE`).
  `limit` default 100 (agent `grep`), max 10000. Binary files skipped. `glob=!x` excludes.
  **Bounded scan (F5):** one search reads at most 256 MiB of file content and reads at most 200,000 directory entries (counts, not
  time: the same tree ends at the same place on every host). Fixed, not a parameter: the caller narrows `path` or `glob`.
  An entry counts when the walk reads it, whether it is searched, gitignored or hidden by `glob`: the root, every name of every
  directory it lists (an ignored directory is counted, not entered), and one more for each directory it cannot list or entry it
  cannot type. `ignore::Walk` drops ignored entries and errors before any hook sees them, so the walk is our own (`walk_paid`) with
  the same rules (`.ignore`, `.gitignore`, `.git/info/exclude` of the root, its parents and each directory; `.git` skipped; one class at a time across levels, deepest first, as `ignore` decides, proven against `ignore::Walk` over generated trees by `tests/search_walk.rs`) and
  the client's presence is asked before every paid entry. A directory the budget ends mid-listing is not searched (its ignore
  files may be unread). Bounded: bytes read, entries read. Not bounded: the time one entry takes to read.
  When the budget ends the walk the answer is `200`, `truncated:true`, `truncated_by:"scan"`, the matches found so far kept;
  `truncated_by:"limit"` is the hit limit (it wins when both apply). A line the byte cut falls inside is dropped whole, so a
  character is never split. A client that disconnects stops the search (in the run-as helper the helper is killed). Chosen from
  E2B `execd-rest-c2` (2 vCPU), release execd, n=30, no-match query over a 200 MiB node_modules-shaped tree (6,806 files):
  warm p50 162 ms / p95 206 ms literal (1,236 MiB/s), regex 185 / 224 ms; 100,000 tiny files p50 465 / p95 647 ms (215k entries/s),
  so 200,000 entries is about 1.3 s p95; 4x128 MiB cut at 256 MiB p50 70 / p95 73 ms literal, 103 / 118 ms regex. Page cache dropped
  (n=1, one sample only): the 200 MiB tree took 1.63 s (122 MiB/s), so the byte budget on cold disk is about 2 s. Target: a
  worst-case no-match search ends within 3 s p95 warm and about 2 s of read time cold. `rg` has only a per-file `--max-bytes`
  and no whole-search cap (ripgrep GUIDE.md); Daytona's `files/find` documents no limit (daytona.io/docs/en/file-system-operations).
  E2B's and Modal's file APIs were not read.
- **Success statuses**: `PUT /v1/files` `201` when it created the file, `200` when it replaced it, body = stat object. A write is atomic (a temporary file beside the target, renamed over it) and is not `fsync`ed, as Beyond's `PUT /files` is not: a power loss on the host may lose a write that was answered.
  `DELETE /v1/files` `204`. `PUT /v1/files/archive` `204`. `GET /v1/files` sends `Accept-Ranges: bytes`, `ETag`,
  `Content-Length`; `206` + `Content-Range` for a range. Archive `GET` is `application/x-tar`, chunked.
- **Paths and sizes**: `path` in a stat or `PUT` answer echoes the request's `path` as written. A directory's `size` is
  `st_size`. Search `path` is relative to the requested directory (as list), or the path as requested when the root is a file.
  Search `text` is `fs.rs` `clip`'s output exactly (500 characters plus its `… [truncated]` suffix), so agents see that a line
  was cut, as ShellFs shows them today.
- **Query errors**: missing `q`, bad regex or bad glob → `400 invalid_query`; a malformed number (`depth`, `limit`, `before`,
  `after`, `offset`, `max`) → `400 invalid_request`. A `limit` above its max (10000) or below 1 → `400 invalid_request`, its
  `message` naming the bound. It is never clamped silently: as with Stripe's `limit`, the agent learns the ceiling once instead of
  reading a partial answer as the whole.
- **Symlinks on write/delete**: `PUT` writes through a symlink (ShellFs); `DELETE` removes the link itself, never its target.

File statuses: `404 not_found` missing path; `400 is_directory` / `not_a_directory` wrong kind; `403 permission_denied` as
the run-as user; `409 directory_not_empty` (DELETE without `recursive=true`); `412 precondition_failed` (`If-Match` /
`If-None-Match`); `416 range_not_satisfiable`; `400 invalid_query` (bad regex/glob); `400 invalid_archive` (unreadable or unsafe tar); `409 archive_conflict`; `400 missing_path` (no `path` parameter); `400 not_a_directory` (a path through a file); `403 permission_denied` also for a write the run-as user may not make; `412` for `If-Match` on a missing file; `416` carries `Content-Range: bytes */<size>`. All in the standard error shape.

Not built, with reasons:

| Operation                                    | Reason                                                                                                                                                                         |
| -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| mkdir                                        | PUT makes parents. An empty directory alone is `mkdir -p` via exec, which is exact. Its only code evidence (MCP `mkdir`, `create_dir_all`) exists to make parents for a write. |
| move / rename                                | No evidence beyond raw exec, and `mv` via exec (argv, no shell) is exact and atomic within a filesystem.                                                                       |
| chmod                                        | No sandbox surface sets modes. Write keeps an existing mode and archive keeps modes; `chmod +x` via exec is exact.                                                             |
| watch                                        | No code evidence of the job. The "live file tree" was invented, which `jtbd` forbids.                                                                                          |
| copy, append, truncate, symlink create, edit | `cp -a`/`ln -s` via exec are exact; no caller appends; truncate is an empty PUT; edit is agent-tool logic over GET + `If-Match` PUT.                                           |
| `/capabilities`                              | The OpenAPI document is the capability list. A second list would be a second part to keep in sync.                                                                             |

## Coverage of the public RPC

Every user-facing RPC field and behaviour (INVENTORY-RPC.md) and where REST carries it. The e2e suite has a test per row.

| RPC                                                                                  | REST                                                                    |
| ------------------------------------------------------------------------------------ | ----------------------------------------------------------------------- |
| one-shot `command,args,cwd,env,timeout_ms,stdin`                                     | `POST /v1/exec` body, same rules                                        |
| `stream:true`, every exec frame, early-headers 200 + spaces                          | `POST /v1/exec` `stream:true`; same frames; same early-headers rule     |
| `Keepalive-Ping-Interval`                                                            | same header on exec, held start, follow                                 |
| `start` `scope,id,hold,label,stdin_open,pty` + `command,args,cwd,env`                | `POST /v1/jobs?scope=` body                                             |
| `start` `idempotency_key`, replay, `key_conflict`                                    | `Idempotency-Key` header, same replay and `409 key_conflict`            |
| `list` (512 ended cap, `more`)                                                       | `GET /v1/jobs`; one row: `GET /v1/jobs/{id}`                            |
| `read` `offset,max`, clamped offset, `stderr_ranges`, `gap`                          | `GET /v1/jobs/{id}/output?offset&max`                                   |
| `attach` `offset,mark,output`, `attached` frame, disconnect never kills              | `GET .../output?follow=true&offset&mark&output`                         |
| `write` `at,data,eof` + top-level `timeout_ms`, 128 KiB cap, `409 gap/closed`, `429` | `POST .../stdin?at&eof&timeout_ms`, raw body                            |
| `resize` `cols,rows`                                                                 | `PATCH {pty}`                                                           |
| `keep` `num,kind,seen,notify`; held stream then kills nothing                        | `PATCH {kept:true,num,kind,seen,notify}`                                |
| `seen` `offset`                                                                      | `PATCH {seen}`                                                          |
| `signal` `ids,signal`                                                                | `POST .../signal` per job                                               |
| `kill` `ids,grace_ms`, survivors                                                     | `POST .../stop {grace_ms}` per job                                      |
| `kill remove:true`; `remove` `ids,marks`, `running`, `mismatch`                      | `DELETE /v1/jobs/{id}?grace_ms&mark` (`409` with survivors or mismatch) |
| `wipe` `scope,grace_ms`                                                              | `DELETE /v1/jobs?scope&grace_ms`                                        |
| notify callback (body, auth, retry table, redaction)                                 | unchanged wire, set by `PATCH {notify}`                                 |
| `GET /livez`, `/healthz`                                                             | unchanged                                                               |
| auth, `401`, admission/retiring `503` + `retry-after`                                | same, on every `/v1` route                                              |

Deliberately not on REST, and still served by the RPC exactly as today:

- **`retire`/`commit`/`reopen`**: host lifecycle controls (INVENTORY-RPC §4), not user jobs. Putting them on a discoverable REST surface would advertise a way for any bearer holder to shut intake.
- **`job_op_hook`**: an embedder extension for unknown `job.op` values. It only means something on the RPC's tagged union. An embedder adds REST routes with the existing `route_hook`.
- **Multi-id `kill`/`signal`/`remove`**: cut above. The scope DELETE covers "all", N parallel calls cover "some".

## New decisions: kernels, proofs, models

REST calls the existing job kernel for everything except these. Each new decision is a pure function in a product
kernel (`execd-jobs` or a new file kernel), called by production and by its model, with a Verus proof where the kernel
is proven, a mutant red in a test calling the real kernel, and the model run in the same change.

| #  | Decision                                                                                                                                          | Why it can't live in a handler                                                        | Evidence of the race                                                                  | Check                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| -- | ------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| K1 | `PATCH` keep with `notify` keep/set/clear                                                                                                         | Read-current-then-`keep` loses a concurrent PATCH's notify                            | RPC `keep` without `notify` clears it, decided in the handler (`jobs.rs:1776`)        | kernel event + Stateright model of concurrent PATCHes                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| K2 | `DELETE ?mark=`: stop and remove only that incarnation, atomically                                                                                | Check, kill, remove as three steps kills a job restarted under the same id in between | INVENTORY-RPC §5.11, known limitation "a mark does not protect kill against ID reuse" | kernel event, Verus, model with the ID-reuse interleaving                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| K3 | per-job `signal`/`stop` outcome reason (`sent` / `ended` / `absent`)                                                                              | A post-hoc table lookup races the job ending                                          | `Ev::Signal` returns only the `sent` list                                             | kernel return value, Verus + mutant                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| K4 | `If-Match`/`If-None-Match` write commit                                                                                                           | Compare-and-set across concurrent writers                                             | ShellFs's stat-then-write has a wider race (INVENTORY-FILES §2)                       | per-path lock + commit kernel; model with world (disk, external writer) separate from execd's belief; proves one winner among REST writers, documents no guarantee against writers outside execd                                                                                                                                                                                                                                                                                                                                                          |
| K5 | Archive upload is all-or-nothing, merging into the target like `bulk.rs` (which extracts over an existing dir, so a caller's other files survive) | A dropped connection mid-tar leaves half a tree                                       | bulk.rs extracts in place                                                             | stage the whole archive in a sibling dir, check it against the target (a file over a dir → `409 archive_conflict`), then apply by renames. Any failure before apply leaves the target untouched. Apply is journaled in the state dir and rolled forward on restart (fault-injection test via `EXECD_TEST_FAULT`). Held under the path's write lock (K4) until commit or cleanup, so the next write to the path observes the final state: tests sync on it, not on time. Corrupt or unsafe tar (`..`, absolute, through a symlink) → `400 invalid_archive` |

## Implementation decisions (each answered by measurement or the tests)

- **Decided (lane F, 2026-12-18): running file operations as `EXECD_RUN_AS`.** One short-lived helper process per operation
  (`--execd-run-as-helper fs`, `runas.rs`, `rest/fsops.rs`): execd's own binary, switched to the target's uid, gid and
  supplementary groups before it reads its request, so the kernel makes every permission decision (read, write, search, `stat`'s
  `writable`) as the target. The alternative, a per-operation thread that calls `setfsuid`/`setfsgid`, is 20 to 40 times cheaper
  and was rejected on security: the workspace forbids `unsafe`, so the only way to set a thread's supplementary groups is
  `setgroups`, which glibc applies to the whole process. The thread would keep execd's groups (a file readable only by group 0 is
  readable: measured, a `setfsuid(65534)` thread read a mode-0040 `root:root` file that the helper, as the same uid, was refused) and lack the target's, so a file operation could act with privilege `EXECD_RUN_AS` withholds from a command. Measured
  on the homelab (release build, root, `nobody`, n=100 per cell, 3 runs while the host's load average was 40 to 58, so read the
  ranges as noisy): helper per operation p50 1.1 to 3.6 ms, p95 1.6 to 10.7 ms for `stat`, a 4 KiB read and a 4 KiB write
  (a spawn, the switch, the operation; the three differ by less than the noise); `setfsuid` thread p50 31 to 109 us, p95 50 us to 3.2 ms
  for `stat` and a 4 KiB read, 0.1 to 0.3 ms for the write. The helper adds about 1 to 3 ms to a file operation under `EXECD_RUN_AS` and nothing without it
  (without `EXECD_RUN_AS` the operation runs on a blocking thread of execd itself).
- **Decided (lane AF, 2026-12-18): archive extraction stays a `tar` spawn, through the same run-as helper (`run` mode); it is not an `fs`-mode operation.**
  Both modes are one binary and one switch (`setgroups`, `setresgid`, `setresuid`, proof it cannot be undone, all before the
  helper reads anything), so every byte an upload writes (the stage, `tar -x`, the `mkdir`/`mv` apply steps) is written by the
  target's uid, gid and groups, as a file write is, and the kernel decides every permission. An `fs`-mode apply would mean
  reimplementing tar's member types, modes and long names in execd, with no gain in identity; what makes unpacking safe is not
  the extractor but that nothing unsafe reaches it: `archive/tarcheck.rs` checks every header (checksum, absolute or `..`
  names, a path through an archive-made symlink, hard links, devices, sparse files) on the stream before `tar` is fed, and `tar`
  sees only checked bytes plus our own end marker (`400 invalid_archive` before anything lands outside the stage). The lock is the
  one thing the two share: `pathlock`, whose conflict decision is `file_kernel::lock_conflict`, modelled in `tests/file_commit_model.rs`.
- **Decided (lane F): the list/search engine is native** (`ignore` for the walk and ignore files, `grep-regex` and `grep-searcher`
  for the match: the crates `rg` is made of), run inside execd (or its helper), so the image needs no `rg`. Measured on this
  repository's `crates/` (1,311 files, 32 MB; release build; one keep-alive HTTP connection for execd, a process spawn per call for
  `rg`; n=31): search for a rare string over the whole tree p50 16.4 ms / p95 19.0 ms native against 8.7 / 12.8 ms for `rg`
  (which walks on every core; the native walk is one thread and ordered); search with `limit=100` p50 6.9 / p95 8.5 ms native against
  8.3 / 10.1 ms for `rg -m 100`; list of `**/*.rs` (974 files) p50 7.7 / p95 9.3 ms native against 5.8 / 7.1 ms for `rg --files`;
  list of one directory p50 0.20 ms; `stat` p50 0.10 ms. The worst case is 1.9 times `rg`'s wall time, on a query that reads every
  file; the typical, limited query is faster. A parallel walk is the next step if a deployment needs it, and it changes no shape.
- **Decided (lane O): OpenAPI 3.0.3, checked in, not generated.** See "OpenAPI: decisions" below.

## OpenAPI: decisions

- **Version 3.0.3.** Beyond's published guest document is 3.0.3, the widest code generator and client support is 3.0, and the one Rust
  validator that parses a whole document into the spec's types (`openapiv3`) is 3.0. 3.1 adds nothing this API needs (`nullable: true` covers
  the few nullable members).
- **Checked in, not generated.** `src/rest/openapi.json` is the contract, served as `include_bytes!` static bytes (no schema library in the
  default runtime graph, nothing built per request). A schema generator (utoipa) would link a second description of every type into the
  build to produce a document that still needs hand-written summaries, error codes and shapes the handlers do not type (NDJSON frames, raw bodies).
  The tests keep the file honest instead: it parses as OpenAPI 3.0 (`openapiv3`, a dev-dependency only), every `$ref` resolves, every operation has
  a summary and description, every `/v1` error response lists its codes (`x-error-codes`), and the routes it lists are exactly the router's
  (`resolve`): every `Op` documented once, and every other method on a documented path is `405` with the documented `Allow`.
- **Left out on purpose:** `retire`/`commit`/`reopen` (see "Deliberately not on REST"): the RPC entry describes the other twelve job ops.
- **An embedder may replace the served bytes** (`Options::openapi`, `&'static [u8]`, so compile-time embedded): the route, its authorization and its admission are unchanged, execd does not parse them, and the embedder owns their truth. The checked-in document stays the upstream contract.
- A change to a route, field or code edits `openapi.json` in the same change; the route-set test fails if a route is added without it.
