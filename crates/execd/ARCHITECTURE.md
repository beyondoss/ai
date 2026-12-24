# execd architecture

execd is the exec endpoint that runs inside a sandbox. The agent POSTs a command to a URL; execd runs it as a real process and
answers. It implements the whole of the agent's exec protocol: one-shot (one request, one JSON answer: stdin and the output are base64), streaming,
sandbox jobs and job-end notify. The normative spec is the module doc of `crates/sandbox/src/exec_endpoint.rs`; this
file says how execd meets it and what bounds every resource it holds.

It is one crate: a library (`execd`) that embeds in a test or a larger host, and a thin `execd` binary configured by environment
variables alone ([Configuration](#configuration)).

## Modules

| file                           | role                                                                                                                                                                                                                                                                                        |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/lib.rs`                   | `Options`, the `Observer` trait, `serve` and `Handle`, and the derived limits                                                                                                                                                                                                               |
| `src/main.rs`                  | the binary: bearer sources and the environment scrub, fail-closed start, subreaper, signals                                                                                                                                                                                                 |
| `src/config.rs`                | the binary's settings: every `EXECD_*` variable, parsed once at startup, and the usage text                                                                                                                                                                                                 |
| `src/log.rs`                   | the logger: one text line per event to stderr, level via `EXECD_LOG` / `log::set_level`, no subscriber                                                                                                                                                                                      |
| `src/decided.rs`               | the keepers' state, which only the kernel can write: reads through `Deref`, changes by `step`/`pstep`                                                                                                                                                                                       |
| `src/durable.rs`               | the `fsync`s of the ledger and of an ended job's output                                                                                                                                                                                                                                     |
| `src/fault.rs`                 | test points (debug builds only): `point` between two steps, `io` and `write` around every effect; see "Test points"                                                                                                                                                                         |
| `src/fault/table.rs`           | every point by name, the words it obeys and whether a task or a thread waits there                                                                                                                                                                                                          |
| `src/fault/channel.rs`         | the wire to a test's director: one connection to its socket for each arrival                                                                                                                                                                                                                |
| `src/runas.rs`                 | `EXECD_RUN_AS`: resolving the user, proving execd can switch, the switch helper                                                                                                                                                                                                             |
| `src/admit.rs`                 | the count of requests in flight, its admission against `max_in_flight`, and the retirement gate: one `execd_jobs::retire::Intake` under one lock (RT1-RT4; loom models)                                                                                                                     |
| `src/http.rs`                  | hyper (HTTP/1.1 and h2c), routing, `/livez`, the bearer check, the request limit, the log line                                                                                                                                                                                              |
| `src/rest/jobs.rs`             | the `/v1/jobs` routes: each turns its HTTP request into the RPC's own job op (`jobs::serve`) and the answer into REST's statuses, codes and rows; reads a job's `notify` and row through the seam at the end of `src/jobs.rs` (`rest_exists`, `rest_row`, `rest_notify`, `rest_wait_ended`) |
| `src/rest/exec.rs`             | `POST /v1/exec`: the RPC's exec with REST's errors; the body's members are the RPC's fields with the RPC's rules, and everything after decoding is the RPC's code                                                                                                                           |
| `src/rest/openapi.rs`          | `GET /openapi.json`: `openapi.json` beside it (OpenAPI 3.0.3, checked in), served as static bytes (an embedder may replace them with `Options::openapi`; the checked-in document stays the upstream contract); its unit test parses it and checks the route set against the router          |
| `src/rest/archive/tarcheck.rs` | the streaming check an uploaded tar passes before any byte reaches `tar -x` (K5, `400 invalid_archive`): header checksums, names, links                                                                                                                                                     |
| `src/rest/archive/journal.rs`  | the archive apply journal (K5): one file per upload, written before staging, so a crash rolls the apply forward                                                                                                                                                                             |
| `src/refused.rs`               | what a job op refuses with: one typed value, rendered as the RPC's byte-identical sentence and as REST's status and code (no string matching)                                                                                                                                               |
| `src/rest/mod.rs`              | the REST surface's seam: the `/v1` router, the one error shape, strict body decoding, the query parser; `exec.rs`, `jobs.rs`, `files.rs`, `archive.rs`, `openapi.rs` beside it hold the routes                                                                                              |
| `src/rest/logs.rs`             | `GET /v1/logs`: the `logs` op's reader into one document `{entries, cursor, more}`: a sink of it, no second reader                                                                                                                                                                          |
| `src/rest/insight.rs`          | `GET /v1/logs/fields`, `POST /v1/logs/aggregations`: `logs_query`'s catalog and aggregator as sinks of the one reader; whether a count is whole is `insight_step`                                                                                                                           |
| `src/rest/files.rs`            | the file routes' HTTP side: query and header parsing, the path lock, the body in and the answer out, the run-as helper's pipes                                                                                                                                                              |
| `src/rest/fsops.rs`            | the file operations (`stat`, read, write, delete, list, search) as synchronous functions over `std::fs`, run by whoever holds the identity (a blocking thread, or the run-as helper's `fs` mode)                                                                                            |
| `src/rest/pathlock.rs`         | the per-path write lock K4 (writes, deletes) and K5 (archive) share: first come, first served among conflicting paths (`file_kernel::LockTable`)                                                                                                                                            |
| `src/rmtree.rs`                | recursive removal, the only one: iterative, three descriptors at any depth, follows no link (file deletes, job spools and rings, archive stages)                                                                                                                                            |
| `src/file_kernel.rs`           | K4's decision: (the file's ETag now, `If-Match`/`If-None-Match`) to commit or refuse; pure, called by `fsops.rs` and by `tests/file_commit_model.rs`                                                                                                                                        |
| `src/rest/held.rs`             | one 8 MiB budget for the answers gathered whole before they are sent: room taken before anything of the answer exists, given back when the bytes have left                                                                                                                                  |
| `src/rest/archive.rs`          | `GET`/`PUT /v1/files/archive` (K5): a streamed `tar`, and an all-or-nothing merge of an uploaded tar into a path; `archive/tarcheck.rs` is the streaming check of the upload (checksums, names, links), `archive/journal.rs` the apply journal and its recovery                             |
| `src/term.rs`                  | a terminal job's keeper (the process that holds the pty master), its session helper, the keeper's socket frames, and execd's connection to it                                                                                                                                               |
| `src/exec.rs`                  | one-shot envelope and streams: pumps, the sink, heartbeat, leftovers, timeout, disconnect                                                                                                                                                                                                   |
| `src/jobs.rs`                  | jobs: the table, the supervisor, job streams                                                                                                                                                                                                                                                |
| `src/jobs/logs.rs`             | the `logs` op (ADR 0005, T1b): the named jobs' output as one list of entries; how a request is read                                                                                                                                                                                         |
| `src/jobs/logs/long.rs`        | a line longer than a part, judged whole                                                                                                                                                                                                                                                     |
| `src/jobs/logs/lines.rs`       | lines from bytes: a ring read cut by stream and newline, long lines into parts                                                                                                                                                                                                              |
| `src/jobs/logs/order.rs`       | where an entry sorts and what a read is between, in the kernel's keys                                                                                                                                                                                                                       |
| `src/jobs/logs/select.rs`      | whether a line counts: the filters and `query=`                                                                                                                                                                                                                                             |
| `src/jobs/logs/context.rs`     | the lines around each match (`context`)                                                                                                                                                                                                                                                     |
| `src/jobs/logs/source.rs`      | one job's ring read into the entries that come next from it                                                                                                                                                                                                                                 |
| `src/jobs/logs/merge.rs`       | the jobs of a read, their entries written in order                                                                                                                                                                                                                                          |
| `src/jobs/logs/scan.rs`        | the scan backwards for a tail and a page back                                                                                                                                                                                                                                               |
| `src/jobs/logs/commit.rs`      | the `cursor` and `before` frames, and when a search may end on them                                                                                                                                                                                                                         |
| `src/jobs/logs/cursor.rs`      | what `cursor` and `before` hold, written and read                                                                                                                                                                                                                                           |
| `src/jobs/logs/entry.rs`       | an entry, typed and borrowed, and the one place its JSON is written                                                                                                                                                                                                                         |
| `src/jobs/logs/answer.rs`      | the sink a read writes to, and the NDJSON one                                                                                                                                                                                                                                               |
| `src/jobs/logs/drive.rs`       | the loop of one read, until it ends or its caller leaves                                                                                                                                                                                                                                    |
| `src/jobs/logs/turn.rs`        | a search's time budget, and the turn searches take                                                                                                                                                                                                                                          |
| `src/jobs/logs/range.rs`       | `since` and `until` as written, resolved once to nanoseconds                                                                                                                                                                                                                                |
| `src/jobs/budget.rs`           | the running jobs' output budget: their wants and the level each ring reads (`execd_jobs::running`)                                                                                                                                                                                          |
| `src/jobs/output.rs`           | a job's output and its lock: ring, time index, journal and spool under one owner, never locked with a cell's lock held                                                                                                                                                                      |
| `src/kept.rs`                  | a job the output keeper starts, with a ledger: the spawn it is sent, how it starts it, and the status it leaves in the spool                                                                                                                                                                |
| `src/pipes.rs`                 | the output keeper: holds jobs' stdout and stderr pipes and copies them into the spool, and execd's side of it                                                                                                                                                                               |
| `src/ring.rs`                  | the job output ring's I/O: the pack (one file a job, a stride a chunk), the tail, the bits' storage; every decision is `crates/execd-ring`                                                                                                                                                  |
| `src/times.rs`                 | a job's time index: for each read its tail made, the ring offset of its first byte and the unix time; a line's time is that of the read that delivered its first byte (ADR 0005, L3)                                                                                                        |
| `crates/execd-ring`            | the ring's offset, retention and stderr-label decisions, pure and proven in Verus (R1 to R6, `execd::ring`)                                                                                                                                                                                 |
| `crates/execd-jobs`            | the job table's decisions, pure and proven in Verus (`execd::job_kernel`); `tests/job_model.rs` model-checks them                                                                                                                                                                           |
| `crates/execd-wire`            | the heartbeat wait (W1), the one-shot's first answer (W2) and which processes a job's signal reaches (W3), pure and proven in Verus (`execd::wire_kernel`); `exec.rs` and `proc.rs` call them                                                                                               |
| `crates/execd-sim`             | the simulator's pure half (not published): plan, history, and the oracle of `docs/PROMISES.md`                                                                                                                                                                                              |
| `src/notify.rs`                | notify: the sender that drives the `exec-notify` kernel                                                                                                                                                                                                                                     |
| `src/reads.rs`                 | the threads a job's output on disk is read on: kept, execd's own, bounded (64 places)                                                                                                                                                                                                       |
| `src/proc.rs`                  | spawning, the reaper that collects every child, process groups by syscall, the subreaper                                                                                                                                                                                                    |
| `src/wall.rs`                  | a wait for a moment on the wall clock (a `CLOCK_REALTIME` `timerfd`): what a deadline that must outlast a sleep is waited with                                                                                                                                                              |
| `src/fence.rs`                 | a job's cgroup: made at its start, its members, `populated`, `cgroup.kill`, adopted at a restart, removed at the end (one that will not go is tried again at each later removal, and by the next start); every decision is `execd-jobs::fence`                                              |
| `crates/execd-cgroup`          | the `unsafe` steps of the fence: a child writes itself into its cgroup before it execs, a job's in a `pre_exec` closure, a one-shot's as the first step of a `CLONE_VM \| CLONE_VFORK` clone (`spawn_joined`)                                                                               |
| `src/spool.rs`                 | the jobs directory: where a kept job's retained output lives, the hole-punch probe and punch, and stale-directory cleanup                                                                                                                                                                   |
| `src/tail.rs`                  | a job's output spool: the two `O_APPEND` files its stdout and stderr are kept in, execd's tail of them (woken by one `inotify`), and the spool's directory                                                                                                                                  |
| `src/ledger.rs`                | the jobs ledger: the one typed value kept across a restart of execd — the table as one file and a log of the changes since, appended per life change and folded when it outgrows the table, and each name's run high-water mark (`marks`), which outlives the rows                          |
| `src/frame.rs`                 | streaming frame encoding                                                                                                                                                                                                                                                                    |
| `src/answer.rs`                | the `list` and `read` answers, serialized straight into one buffer: their shapes, and how their bytes are pinned                                                                                                                                                                            |

## Configuration

execd has no command-line flags. It is configured by `EXECD_*` environment variables, each read once at startup in
`src/config.rs` and nowhere else: `EXECD_LISTEN`, `EXECD_ROOT`, `EXECD_HOME`, `EXECD_BEARER_FILE`, `EXECD_BEARER`,
`EXECD_INSECURE_NO_AUTH`, `EXECD_RUN_AS`, `EXECD_MAX_RESPONSE_BYTES`, `EXECD_JOBS_DIR`, `EXECD_STATE_DIR`, `EXECD_CGROUP_PARENT`,
`EXECD_LOG`, `EXECD_WORKER_THREADS`, `EXECD_IDLE_TIMEOUT_MS`, and the four retention knobs `EXECD_JOB_OUTPUT_MS`,
`EXECD_JOBS_ENDED_BYTES`, `EXECD_JOBS_ENDED_MAX` and `EXECD_JOB_ENTRY_MS` (the table is in the README; see "Ended jobs: retention").
The pool that bounds off-loop disk work is not a variable: it is the constant `DISK_WRITERS` (eight), and the reasons for the number
are under "Job output is written off the runtime". A value that does not parse is an error
naming the variable and the value, with exit status 2; a boolean is `1`, `true`, `0` or `false`; an empty variable is unset.
Any argument other than the internal `--execd-run-as-helper` re-exec marker (handled before anything else) prints the variable
list to stderr and exits 2. There is no `--help` or `--version`: the startup line carries the version.

Why not flags: a flag parser was 284 KiB of the resident memory of a process whose floor is under a megabyte, and a sandbox is
configured by its launcher's environment anyway (a Dockerfile `ENV`, a task definition, a supervisor unit). The settings are not
secrets, with one exception, so they stay in execd's own `/proc/<pid>/environ`; the bearer does not (see below). No `EXECD_*`
variable reaches a command's environment.

## REST surface

`/v1/...` and `GET /openapi.json` are a second surface on the same listener, specified in `docs/rest/DESIGN.md` (plan: `docs/rest/PLAN.md`).
`http.rs` sends a request to `rest::route` after `/livez` and before the RPC's method check, on one prefix test
(`rest::is_rest`); every other path is the RPC, unchanged. Admission and authentication are the RPC's, in the RPC's order: a full
server answers `503 overloaded` (+ `Retry-After: 1`), then the bearer is checked (`401 unauthorized`), then a retiring server
answers `503 retiring` to every `/v1` route (`commit` and `reopen` are RPC-only). Only then is the path looked up: an unknown
path is `404 not_found`, a wrong method `405 method_not_allowed` with `Allow`.

Every error is `{"error":{"code","message",...extras}}` with `Content-Type: application/json` and `Cache-Control: no-store`
(`rest::ApiError`). Bodies decode through `rest::decode` into a `deny_unknown_fields` struct: an unknown member is `400 unknown_field`,
anything else wrong is `400 invalid_request`, and a message names a member or a position, never a value (`env` holds secrets).
Queries parse through `rest::Query`: an unknown or repeated key is `400 invalid_request`. Each area's file has one `serve(call, op)`;
a route not yet built answers `501 not_implemented`.

`POST /v1/exec` (`rest/exec.rs`) is the RPC's one-shot and stream with a strict body (`command`, `args`, `cwd`, `env`,
`timeout_ms`, `stdin`, `stream`; `stdin` with `stream` is `400 invalid_request`). It builds the same `http::Request` the RPC
parses (same `parse_env`, base64, heartbeat from `Keepalive-Ping-Interval`) with `rest: true` and calls `exec::envelope` or
`exec::stream`: nothing after the body is restated. The flag only changes the shape of the refusals the run itself makes (`stdin` not
base64 is `400 invalid_request`, output over the cap is `422 output_too_large`, which under an early-committed `200` is that
error object as the body).

**Job routes** (`rest/jobs.rs`). A handler decides nothing the RPC does not: it checks the shape of its input (typed body, query keys,
`Idempotency-Key`), builds the request the RPC would have read, runs it through `jobs::serve`, and renames the answer. A refusal is a
typed `refused::Refused` (status, REST `code`, the RPC's sentence, extras such as `written`): the RPC renders `{"error": sentence}`
from it and carries the value on the response as an extension, a route takes it off and renders `{"error":{code,message,...}}`, so no
REST code is read from a sentence. A start answers `201` (held: the same first NDJSON frame), a `read` of a job that is not there is
`404` instead of `gone`, `stop` answers once the job itself has ended (`rest_wait_ended`: the processes are gone a step before the
table says so), and a row is the RPC `list` row plus `notify` (`{"url"}` or `null`, never the token), also for a job the list's
512-ended-row bound leaves out. Three routes call the kernel's functions instead of an RPC op: `PATCH` is `jobs::patch_job` (one
`Ev::Patch`, an absent `notify` is left alone, `null` clears), `signal` is `jobs::signal_job` (`204` when sent, `409 job_ended`
when the kernel refused as ended, `409 job_starting` with `Retry-After: 1` when the kernel refused it as absent (the row exists, the process is not spawned yet: `Refused::Starting`, not rendered by the RPC, whose `signal` skips the id), `404` when the table has no job) and `DELETE` is `jobs::delete_job` (the
mark is checked against the very job stopped and taken, under its lock). A stop of a job still spawning (S1) is owed, never lost or refused: the kernel records it (`Ev::Stop` answers `Act::StopOwed`), the spawn that follows answers it with `Kill{marked}` before the job runs on, and `kill`, `wipe`, `DELETE` and `stop_all` wait (`await_owed`: the job has ended or left the table; the grace plus 10 s at most, then `survivors` with no pids; `stop_all` no longer than the stop's deadline allows) so each answers as for a running job. A start whose handler is dropped before its spawn (its client hung up, or the server is stopping) takes its row out (`ClaimGuard`), since nothing would ever spawn it.

### Files (`rest/files.rs`, `rest/fsops.rs`, `file_kernel.rs`, `rest/pathlock.rs`)

`files.rs` turns a request into one `fsops::Req` (absolute path, the path as written, conditions, limits) and starts it with
`launch`. Every file operation is a synchronous function over `std::fs` that reads a write's body from a `Read` and answers
through an `Out` (a head: status and headers, or a structured error; then body bytes). Where it runs is the one place identity
is decided. Without `EXECD_RUN_AS` it runs on a blocking thread of execd, the body and the answer crossing bounded channels.
With it, it runs in the run-as helper's `fs` mode (`runas.rs`): a child of execd's own binary that has done the whole switch
(`setgroups`, `setresgid`, `setresuid`, proof it cannot be undone) before it reads its request, so every permission decision,
`stat`'s `writable` included, is the target's, and a file operation can never act with more privilege than a command. Its
stdin is one JSON request line, then for a write the body as length-prefixed frames ended by a zero-length frame; a stdin that ends
before the end frame aborts the write, which removes its temporary file. Its stdout is one JSON head line, then the body. The
choice and its numbers are in `docs/rest/DESIGN.md` ("Open implementation questions").

The operation runs as an owned job (a blocking thread or a task) that holds the path's lock, so a client that hangs up mid-body
releases the path only after its temporary file is gone. `pathlock.rs` is the lock: a process-wide `file_kernel::LockTable` (held paths, and waiters in arrival order), waiters woken on every release
and on a waiter giving up. Among conflicting paths it is first come, first served, so an upload to `D` is not passed for ever by writes under `D`.
The key is the path the kernel would reach: every link followed where it stands, the last component's included (so a write through a link and a
write to its target are one key), and `..` applied after that (`w/link/../f` is beside the link's target). A write and a delete take it; reads do not (a replace is
a rename, so a reader sees the old file or the new one). The archive routes (K5) take the same lock: a path waits for every held ancestor and descendant (`file_kernel::lock_conflict`; `tests/file_commit_model.rs` drives the table production holds), so an upload holding `D` until it commits keeps out a write to `D/sub/f`. Archive extraction stays a `tar` spawn through the run-as helper's `run` mode, the same switch as the `fs` mode (DESIGN.md, lane AF).

A write (K4): resolve the last component's symlinks; refuse a directory (`400 is_directory`) and anything else that is not a
regular file (`400 invalid_request`, the read's answer); read the file's ETag if a condition
names one and ask `file_kernel::decide`, so a refused write leaves nothing behind; refuse a replace the identity may not make
(`access(W_OK)`: `403`); create the temporary file beside the target (making parents, `400 not_a_directory` when one is a file);
copy the body into it, hashing as it goes; read the ETag again and `decide` again, now that the body has ended (a writer outside
execd that changed the file during the upload is seen, though K4 promises nothing against one: the window left is the few
microseconds between that read and the rename); give the temporary what the old file has (below); rename over the target. Both
decisions are the kernel's, which sees only the ETag it is given and never a remembered one. The ETag is the SHA-256 (128 bits) of
the bytes joined to device, inode, size, mtime and ctime (`fsops::make_etag`): it follows the bytes and it follows the commit (a
rename puts a new inode in place, so a write of identical bytes is a new ETag too). `tests/file_commit_model.rs` runs
`decide` under concurrent writers and an outside writer, with the world (the disk) separate from each writer's belief (the ETag it read);
the outside writer's overwrite is a trace the model finds, the documented non-guarantee. A write is not `fsync`ed.

What a replacement keeps (`fsops::keep`), in this order: owner and group (first, because a change of owner clears mode bits), the
extended attributes, the mode, the POSIX ACL (after the mode, whose group bits are its mask; an ACL the directory's default gave
the temporary file, and the old file lacked, is removed). `setuid`, `setgid` and `security.*` (file capabilities, labels) are not
carried to new content. If any of the rest cannot be given, the write is `403 permission_denied` and nothing is replaced: a root
execd does not take a user's file, and an unprivileged one does not take another's that it may only write.

A recursive delete, like every recursive removal in the crate, is `rmtree::remove_dir_all`: `std`'s recurses a level of the tree on
the stack, and a command can make a tree deep enough to abort execd.

**Waiting on the client.** An in-process write is a task, not a blocking thread: it gathers up to 256 KiB of body (or all of it)
and only then takes a thread to stage it, so a small write is one visit to the pool and a client that sends nothing holds none of
it. A body that makes no progress for 60 s is cut off (`408 request_timeout`), the temporary file removed before the path is given
up; any non-empty frame restarts the clock, so a slow upload that moves is never cut (and holds its path while it does). The
run-as helper is fed by a task too, under the same clock.

A read's thread reads and hands over 256 KiB pieces while the client keeps up (one visit, no handing between threads); when a
piece is not taken within 10 ms the thread goes back to the pool and a task waits, then takes a thread again for the rest. A client whose connection takes nothing for 60 s is cut off (`files kind=download_idle`): the
body ends short of its `Content-Length`, and an HTTP/1.1 connection, which writes nothing until its client reads, is closed
(`http::CutConnection`). An HTTP/2 connection is not, for the sake of its other streams: the stalled stream stays until its
client reads or resets it. The measure is a whole piece plus what the kernel buffers, so a client must take some tens of KiB a
second.

**Waiting on the file system.** Search and list open everything, ignore files included, `O_NONBLOCK` and require a regular file,
so a FIFO holds nothing; `list` walks with `walk_paid` for that reason (`ignore`'s walker opens ignore files itself) and is held to
it by `tests/search_walk.rs`. A read of a file that states no size (`/proc`) reads it to its end first, to 16 MiB, so its length
and ETag are of the bytes sent. Stat, read, list and search stop when their client leaves.

A killed execd can leave a write's `.execd-<hex>.tmp` beside its target. Nothing sweeps them: execd keeps no record of where it
wrote, another execd may own a live one, and a record per write would cost every write for the sake of a rare kill.

**Bounds.** A stat, delete, list or search holds one blocking thread (or one helper process and one task) until its answer is
made; a read and a write hold a thread only while they have bytes to move. At most 256 KiB of answer, or of body
(plus one frame), is in flight per request; a write streams to disk, so no request size is buffered, and `max_request_bytes` does
not apply to it. The number of requests is bounded by `max_in_flight`. A client that stalls a read or a write holds no
thread, and is cut off after 60 s without progress (a stalled write holds its path until then). List and search read at most 200,000 entries
(`truncated_by: "scan"`); search at most 256 MiB.

List and search honour `.gitignore`/`.ignore` files with or without a repository (no global ignore file) and skip `.git`
(with `ignore=false` they read no ignore file and walk `.git` too), and give
entries in depth-first order sorted by name, as `ignore` does; search matches with `grep-regex`/`grep-searcher` (`rg`'s own engine, binary files skipped). Both walk with `walk_paid` instead of `ignore::Walk`, with the same rules, because `ignore` drops ignored entries and errors before any hook sees them (the scan budget must count them) and opens ignore files in a way a FIFO blocks. A
`glob` is tested after the walk, not given to it as an override, because an override that matches beats the ignore files. An
unreadable subdirectory below the requested root is skipped as `rg` skips it; the root itself is checked first (`403`). A search
counts what it could not read below the root, directories and files (`skipped_unreadable`, absent when none; what is gone is
not counted); a list does not.

**Download progress** (`files::Sink`, file and archive reads). The idle time is not per piece handed to hyper, which a slow client
takes minutes over: it expires only when the connection's peer has taken nothing for all of it. `http::Transport` measures that as
the bytes the socket accepted (a counting wrapper on it) less the bytes it holds unacknowledged (`tx_queue` in `/proc/net/tcp{,6}`,
read only while a piece has waited a quarter of the idle time); accepted bytes alone move only when a third of the send buffer has
drained. A peer's kernel gives room back a buffered packet at a time (up to 64 KiB), so a client is safe if it takes that much each
idle time: at 60 s, about 1 KiB a second in the worst case. The measure
is the connection's: on HTTP/2 another stream's progress keeps a stalled one waiting. Uploads need none of this: their idle time
restarts on every read of the body (on HTTP/2, every `DATA` frame).

The idle time is the only bound on a download whose client is there and takes nothing. A client that is gone is dropped
sooner, as on any answer ("A vanished peer, and a slow one").

The ETag hashes the whole file before the first byte, so a read's first byte waits for it: `sha2`'s `asm` feature on arm64.
A read or stat with `etag=false` hashes nothing and sends no ETag, for a caller that will put no condition on it (with a
condition header it is `400`). A `Range` with `If-Range` is served only when it names the current ETag exactly (`fsops::select`);
anything else is the whole file, so a resumed download never joins two versions.

### Archive (`rest/archive.rs`, K5)

`GET /v1/files/archive?path=` runs `tar -cf -` as the run-as identity (`command` in `archive/journal.rs` wraps through `RunAs::wrap`, as
every command is) and streams its stdout, chunked. The `200` waits for the first block, so a path `tar` cannot enter answers `403`/`404`.
A failure after that cannot change the sent status, so the last 2 KiB of the stream are held until `tar` exits 0 (or 1, "a file changed
as it was read"). A client whose connection takes nothing for 60 s is cut off (`files::Sink`, as a file download is): `tar` is
killed and an HTTP/1.1 connection closed. On any other exit the held tail is dropped and the stream ends in a `0xFF` block when it stands at a header
(`tarcheck::Tracker`), or simply stops inside a member's data: both fail a client's `tar -x`.

`PUT /v1/files/archive?path=` runs, under `pathlock::lock(canonical target)`:

1. the stage: a `.upload-<pid>-<nanos>-<n>` directory (the name does not hold the target's, which may be as long as a name can be)
   beside the target, or in its deepest existing ancestor when the target is absent, made by the run-as identity, so the identity's
   right to write there is checked by the kernel. With `EXECD_STATE_DIR` a journal record (`<state>/archive/*.json`, `steps: null`)
   is written first and says "remove this stage" for a crash mid-upload; a record that cannot be written refuses the upload
   (`507`, else `500`);
2. the body streams through `tarcheck::Checker` into `tar --no-same-owner -xpf -` in the stage. The checker verifies each header's checksum,
   resolves the member's effective name (ustar prefix, GNU `L`/`K`, pax `path`/`linkpath`/`size`) and refuses a name that is absolute,
   has `..`, is not UTF-8 or is longer than the kernel takes (`PATH_MAX`, `NAME_MAX`), a member whose path goes through a symlink the
   archive made, hard links out of the root, devices, fifos, sparse files and unknown types; `tar` is only fed checked bytes and our
   own end marker. `400 invalid_archive`; the body is read to its real end, so a connection cut after the end marker is still a cut
   upload. A body that makes no progress for 60 s is `408 request_timeout`, the same cutoff as a file write's
   (`files::body_idle`): a stalled client does not keep the lock. The check is linear (the symlinks are a tree of components) and each call does no more than one frame of the body and one
   metadata member, so it stays on the runtime thread;
3. the plan: the stage against the target. A directory on both sides merges; a file or symlink replaces its counterpart; a directory
   against a non-directory (or the target itself a file, or a dangling link in the way) is `409 archive_conflict`. A preflight, as the
   run-as identity, proves every directory the plan writes into is writable (`403`);
4. the commit, from here on a task of its own, so a client that leaves does not cut it short: the steps (`Mkdir`, one per missing
   directory, and `Move`) are written to the journal, durably (file and directory fsync). `archive_before_commit` parks before it,
   `archive_before_apply` after it;
5. the apply: `sh` over chunks of 500 steps, as the run-as identity (`mkdir -p`; `mv -T` of a source that still exists, so a step run
   twice is the same as once), stopping at the first that fails.

**An upload ends once** (`journal::finish`), applied or failed: the stage is renamed to `<stage>.done` (its parent fsynced), removed,
and then the record removed; only then is the client answered and the lock released. Where the rename or its sync failed, the
record's removal is synced instead (`file_kernel::archive_over`): otherwise a power loss brings back both, and the next start would
run an upload already answered. Until one of the two is on disk the path stays locked. A failed apply (`507 disk_full`, `500`, `403`)
is over: there is no rollback (a `mv -T` replace cannot be undone) and nothing applies the rest later. Its error carries `applied` and
`not_applied`, the target paths in step order, read from the disk before the stage goes (a directory stands for everything under it;
the first of `not_applied` failed, and on another filesystem it may be partly written).

**Only a crash leaves an apply for the next start.** `archive::recover` (before the first request) takes each record's lock and runs
its steps only if it has them **and its stage is still there** (`file_kernel::archive_replays`; `tests/file_commit_model.rs` models
the end of an upload against deaths of execd, power losses and failed renames, removals and syncs). So:

| execd dies or a step fails                                                                                                   | a restart                                                                                  |
| ---------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------ |
| before the commit                                                                                                            | removes the stage; the target is untouched                                                 |
| during the apply, or after a step failed and before the stage was renamed (no answer was given, the lock was never released) | rolls the apply forward (a failure there ends it, logged with `applied` and `not_applied`) |
| after the stage was renamed, or with a record that could not be removed                                                      | runs nothing; cleans up                                                                    |
| neither the rename nor the record's removal works                                                                            | if execd dies meanwhile, rolls it forward                                                  |

An upload that neither step can retire keeps its path's lock, **stuck**: a write, delete or upload that would wait on it, or already
does, is `503 path_stuck` (`pathlock::PathGuard::stick`), and a task retries the retirement (1 s, doubling to 60 s) until it works and
the lock is released.

Before the commit any failure, or the client leaving (the future dropping), retires the stage and the journal, then releases the lock,
so the target is as it was. Without `EXECD_STATE_DIR` there is no journal, and a crash mid-apply leaves the apply as far as it got.
Every child runs through `proc::spawn` (execd's reaper collects every child, so nothing here may use `tokio::process` or
`std::process::Child::wait`); `Kill` ends a command's group when its request goes. Path resolution, `stat`, the journal's writes and
the removals run on the blocking pool, so a hung mount holds a pool thread and not the server.

## Request flow

```text
accept ──► hyper (HTTP/1.1, or prior-knowledge HTTP/2 on the same port)
              │
   /livez ◄───┤ GET or HEAD only (also /healthz): 200, no auth
              ▼
   (route_hook set: authorize, then the hook may claim the request, uncounted; see Embedding)
              ▼
   not POST ──► 405
              ▼
   POST ──► bearer check (one header, constant time), or `Options::authorizer` ──► 401
              ▼
   read the body, at most `max_request_bytes` ──► 413
              ▼
   parse the JSON envelope ──► 400
              ▼
   observer.request(headers, body)            (only when an observer is set)
              ▼
   ┌──────────┴────────────┬─────────────────────────┐
   │ `job` object          │ `"stream": true`        │ otherwise
   ▼                       ▼                         ▼
 jobs::serve            exec::stream              exec::envelope
 (jobs, and the         (streaming: the connection     (one-shot: run to the end,
  notify `keep`)           is the command's life)    one JSON object)
```

A request that is none of those fails before a process exists. A command that cannot be spawned is an ordinary result (exit
127 when the program or the `cwd` is not there, 126 when the program is there and cannot be run, as a shell reports them) whose stderr names what failed, as the caller sent it (`execd: pytest -q: command not found`, `execd: cwd /x: No such
file or directory`): `exec::spawn_failure` for the direct path, the helper's own `exec` failure under `EXECD_RUN_AS`.

### one-shot: `exec::envelope`

The command runs as the leader of a new process group. `timeout_ms` is enforced here too (the spec's "Timeouts"): at the
deadline the whole group is killed and the answer is `200` with `exit_code` 124 (`timeout(1)`'s status), the output read so far, and
stderr ending in `command exceeded its timeout`, plus `timed_out: true`, since a program can exit 124 by itself. A request without `timeout_ms` has no deadline but the connection. Its stdout and stderr are read into buffers capped at 16 MiB across both
(`EXECD_MAX_RESPONSE_BYTES`; see the bounds table). The two pipes reserve from that one cap by an atomic compare-and-exchange, so a runtime with more than one worker cannot count the same remainder twice and then keep every later byte. If output went past the cap it was drained and dropped, and the answer is a `422` (the agent treats 400 and 422 as a refusal of this request, not a dead sandbox) whose message says the command ran and its output exceeded the cap, so the model narrows it instead of rerunning. The answer is sent when the command exits and the pipes have been read, with a 100 ms grace for pipes
that a descendant holds open. The command is born in a cgroup of its own (`fence`, the one a job gets, lent from a pool of empty ones; its child writes itself in before it runs anything, from a clone that copies no page tables, because `pre_exec` makes `std` `fork`; with none available, only its process group is found: no `EXECD_*` reaches a command, so there is no mark to find an escapee by, and the cgroup's absence is logged once). When it has ended, before its pipes are drained (a chatty one would hold them open), every process it started that is still alive, in its group or gone from it by `setsid`, `timeout` or a double fork, is `SIGKILL`ed (`exec::stop_background`) and the answer carries `background`: `[{"pid","argv0"}]`, one per process stopped. A command that left nothing has no such field. So a one-shot never leaves a process behind and never loses a late line to a closed pipe: a server is a job (`POST /jobs`), whose output is kept. The group is then killed (the spec's SHOULD for one-shot), and it is killed if the client leaves
first.

**The beat is the request's.** `Keepalive-Ping-Interval` (whole seconds) names a request's own heartbeat; `http::beat_of` reads it and
`execd_wire::beat_ms` (W1b, proven in Verus) decides: 1 to 240 s is the client's, anything else (absent, 0, negative, not an integer,
over 240) is `Options::heartbeat`. It rides on `Request::beat` to the one-shot envelope, the stream and a job's stream. 240 s is below the
gateway's 295 s, the edge's 300 s and the load balancer's 350 s; the front lengthens its own stall limit for the request. A longer
interval means a vanished client is noticed later: the heartbeat write is what gives it something not to acknowledge.

**A vanished peer, and a slow one** (`http::peer_lost`, every answer, HTTP/1.1 and HTTP/2). A **disconnect** is the client
closing or resetting the connection, or a peer that is gone without saying so: for two `Options::heartbeat`s (10 s) the
kernel has been retransmitting to it, or probing its closed window, with nothing answered. A client that is alive and reads
slowly, or pauses, answers the probes, and is not disconnected. `TCP_USER_TIMEOUT` is not set: Linux counts it while the
window is closed, answered or not, so it reset live clients (10 kB/s with default buffers, after about 13 s; a paused
`| less` killed its command). execd reads the two counters from the socket's row in `/proc/net/tcp{,6}`: `retrnsmt`, cleared
by any new acknowledgement, and `timeout`, the probes out, cleared by any answer. It looks every half heartbeat from a write
until everything written is acknowledged, from one read of the table shared by all connections, and closes a lost peer with a
reset.

- A peer that is there and takes none of what it is owed for an hour (`http::NOTHING_TAKEN`, by bytes acknowledged)
  is disconnected too, logged `kind=peer_idle`; a download's idle time is shorter and cuts first. Of the whole
  connection: an HTTP/2 client that reads its socket and never one stream is not covered.
- A peer that vanishes with its window already closed is noticed at the next probe, then two heartbeats later. The kernel
  doubles the probe interval up to two minutes, so after a long pause that is the delay.
- A receiver that shrinks its window under bytes in flight is retransmitted to with nothing acknowledged while it is there,
  and is dropped as it was before.
- Once a finished answer's connection is closed, what is left in the socket is under the kernel's rules for orphans.

**A long command's answer starts early.** A command that answers within one heartbeat (`Options::heartbeat`, 5 s) gets
its answer as ever, status included. One still running then gets `200` headers at that first silence and one space per
heartbeat after it, then the answer: instd's gateway cuts a response with no headers at 295 s, which ended every longer
one-shot with a `502`. Leading whitespace is JSON's own (RFC 8259), so the body is still one document and every client's
decoder (serde_json, `JSON.parse`, `json.loads`, Go's `encoding/json`) reads it unchanged. After the headers a status can no longer change: an
output over the cap arrives as its `{"error"}` body under `200` (a client reports an answer with no `exit_code`). A client that
leaves ends the command. `tests/oneshot_headers.rs` pins all of it.

**Output is bytes.** `stdout` and `stderr` are always standard base64 of the bytes the command wrote, both always present
(the empty string for none). The cap is on the raw bytes across both pipes, so it is on the decoded bytes, as the spec says.
`answer` is the one place that builds the object, and it never converts. The note a deadline appends to stderr is appended
to the bytes. `tests/output.rs` pins every byte value on both streams, the empty answer, the deadline, a command that
cannot start, stdin (and a stdin that is not base64: `400`) and the cap; the verifier's `every byte value round-trips`
check runs against the binary in `tests/conformance.rs`.

### streaming: `exec::stream`

```text
child ──stdout──► pump ─┐
                        ├─► channel(1) ─► drive ─► Sink::put ─► channel(1) ─► hyper body ─► socket
child ──stderr──► pump ─┘                  │
                                           ├─ heartbeat when nothing was written for 5 s
                                           ├─ deadline timer (`timeout_ms`)
                                           └─ the receiver's death (the client left)
```

Both channels are bounded. A client that stops reading stalls `Sink::put`, which stalls the pumps, which fills the pipes, which
blocks the command on its own write. Nothing grows. There are four ways out of a stream, and `run_stream` ends in exactly one:

A streamed command is born in a cgroup of its own, lent from the same pool as a one-shot's, and everything in it is killed
on every way out of the exchange, so nothing it started outlives the stream by leaving its group.

- **Finished.** The shell exits. If its group has no live member, what left the group (`setsid`, `timeout`, a double fork) is
  `SIGKILL`ed and named in the final frame's `background`, the pipes are settled (read until they close, go quiet for
  100 ms, or one pipe-capacity of further bytes has gone by) and the final frame follows. A server is a job (`POST /jobs`).
- **Leftovers.** If the group still has a live member, the pipes are settled, `{"shell_exit": N}` is sent, and the stream stays
  open (output, heartbeats, the deadline and disconnect kills all still apply) until the group is empty. Then the final frame
  carries the shell's own status.
- **Timed out.** At `timeout_ms` the group and the cgroup are killed and `{"timed_out": true}` is sent, ignoring the deadline for that frame.
- **Disconnect.** The client left: the response body is dropped, the sender's `closed()` resolves, and the group and the
  cgroup are killed at once. This does not wait for a heartbeat write to fail.

### jobs and notify: `jobs`, `notify`

A job is a command in its own process group whose output is kept by byte offset. `start` registers the job and spawns a
supervisor task; `hold: true` answers with a job stream, `hold: false` answers `{"started": pgid}`. Every operation is scoped:
it only ever sees the jobs of its own scope.

The supervisor waits for the shell, and when the shell exits leaving its group alive records `shell_exit`, waits for the group to
empty, and records the end. Each of those is a state change that notify calls back about.

The supervisor keeps the shell's real wait status, not only a number: when a signal killed the shell the job records `signal: S`
beside `code` 128 + S, set in the same step as `shell_exit` or the end, so no reader can see a code without its signal. `read` and
`list` answer `signal` only for such a job (absent for an exit, even of 137), and the job stream's final frame is `{"signal": S}`
in place of `{"exit_code": 128 + S}`, as a one-shot stream's is. Either final frame also carries `"ended"`, the epoch second
`list` reports (one read of the same kernel phase), so a client learns the end's time from the end itself. A job stopped by `kill` therefore reports the signal that
killed its shell (15, or 9 after the grace). Nothing is persisted: a job lives in the table and is gone with execd.

**How the two answers are written** (`src/answer.rs`). `list` and `read` serialize their answer straight into one `Vec<u8>`, one
allocation per answer, and hand it to the same response path (`http::json_bytes`); there is no `serde_json::Value` and so no map
per row and no key `String` per field. The row, the `pty` and the `read` body are `Serialize` structs whose fields are declared in
the order the wire carries them, which is the sorted order the `Value` maps used to produce (a `serde_json` map is a `BTreeMap`),
and every value goes through the same serializer, so escaping, numbers and the `null`s a `None` becomes are unchanged; `more` is
the last field and absent when nothing was left out, and `stderr_ranges` is absent when the window holds no stderr byte. A
base64 payload is encoded into the answer's own buffer as it is written (`answer::B64`, through `Display`), so the window is
copied once, not three times. `jobs::answer_tests` holds these bytes to the exact builders this replaced, over a fixture of every
shape the two ops answer, and `mise run test:execd-answer-mutants` runs eight mutants of the wire against it (a field dropped, a
key renamed, keys reordered, a value retyped, a number reformatted, a `null` lost, `more` dropped, empty `stderr_ranges` sent),
each of which must go red. Measured in "The `list` and `read` answers" under Performance.

**The start key.** `start` may carry `idempotency_key` (1 to 128 characters of `[0-9A-Za-z._:-]`, else `400`; `execd_jobs::key_valid`, K12 and K13): a start retried
after its answer was lost never runs a second job. What `start` does is `Table::begin`'s decision (`start_decision`, K1 to K5, proven in
`crates/execd-jobs`): a key already used for this command, by a job still in the table, answers that job (`200`, its process group, `stdin`
as the first answer had it, and `key`, the key echoed: the answer, or a held start's first frame, says the endpoint kept the key, and a client that
sent one and got no echo fails closed with `not_offered`; a held start streams the job from its first byte) and runs nothing; the same key for another command is `409`
"the key was used for a different command or id" (`"code": "key_conflict"`; the id is part of what the client asked for); an id in the table with no key that names it (no key, or another) is `409` "the job exists".
"The same command" is a SHA-256 digest of command, args, cwd, env (as a set), `stdin_open` and `hold` (`jobs::spec_digest`); only the
digest is kept, never the env, which can hold secrets, and the label and the id are not in it.

_Where the record lives, and how long._ The key's record (`Rec`: scope, key, id, digest) is the table's, written under its lock with the entry
(K7), saved in the job's ledger entry (`Idem`, `execd-jobs.json`, a field older files do not carry) and put back by `recover` for
every job it brings back (K6, `keeps_record`), so a retry after a restart of execd replays. It leaves only with its job, in `Table::take`
(K8: exactly that job's records, no other's, never one a successor of the id could be mistaken for). The retention (see "Ended jobs:
retention") drops a keyed job's _output_ like anyone's, and never its _entry_: no ceiling, clock or budget reaps a keyed job, so a job
that ended, even one whose group the restart found gone, is still answered by its key until a client removes it
(`tests/retention.rs`, `a_keyed_job_replays_after_every_deadline`, red under `mut_retention_reaps_keyed`).

_The claim comes first (K9, K10)._ A keyed start's ledger entry is written as an intent (phase `spawning`, the key, digest and id) before
anything is spawned, then rewritten with the group. The write of the claim is durable: the file is written aside, synced, renamed, and
its directory synced (`Ledger::claim`; every other change is synced after its answer, "What a machine crash keeps"). How it came out goes to the kernel
(`launch(Option<Persist>)`, K10 and its liveness partner K16): a claim that is not durable is a start that does not run, `507` when the disk is full and
`500` otherwise, with nothing spawned and the entry taken out of the table (its key's record with it, K8), so the retry, once the disk takes the
claim, starts. A server with no state directory keeps nothing across a restart, so there is no claim to lose.

_The restart (K9, K11)._ A restart that finds an intent with no group (a crash between the claim and the group's save) asks
`recover(.., keyed = true)`: the job comes back ended with the lost status (`-1`, no group), in the table, its record kept, and `recover`
returns the action `Sweep::KillMarked`, whatever the OS saw: the shell kills every process carrying the intent's mark (`proc::job_members`
then `SIGKILL`, looking again until a pass finds none), because the spawn may have happened and nobody can find those processes by a group.
A process between its fork and its exec carries execd's environment and not the mark yet; the repeated look catches it once it execs.
The retry replays the lost job (`started` is `0`: there is no group), and no restart sequence runs the command twice. An unkeyed start with no group is not saved (R4), except where no cgroup could be made for it
(`job_kernel::fence::unnamed_intent`, F6): there nothing else would name the process, so its row is written (not synced: a
machine crash kills the process too) before the spawn. A restart kills what carries its mark and drops the row: the start was
never answered. A host with cgroups writes nothing extra; its sweep finds the process (F5). A disk that refuses that row does not
refuse the start.

_The replay's wait (K14, K15, K17)._ A replay that arrives while the original is still spawning polls for its group; what each poll answers
(`replay_poll`: answer, wait, start again, or refuse with `500` "the job did not start") is the kernel's, over the group, whether the job ended, whether it was removed
and how many polls were made. A job that has a group or has ended is always answered; a refusal is only for a job that never started, and the wait is bounded.
A replay whose original left the table without spawning (its client went before the spawn, or it failed) has its row and key to
itself again, and starts the job as a first send would (K17): another client leaving is no `500` for this one.

_Test points._ A debug build reads `EXECD_POINTS`, the Unix socket of a test's director. Each time execd reaches a
point it connects, says which point and who (a job's mark, a path or a scope) and waits for one word: `go`,
`fail <errno>`, `short <n>` or `torn <n>` (only `n` bytes are written; `torn` then dies), `die` (as by `SIGKILL`),
`panic`, or `set <value>` for a limit or a choice. Not answering holds the point, for as long as the director likes;
closing releases it. Without the variable a point costs one relaxed atomic load. A release build has none of it: each
wrapper is its effect alone and no name is in the binary. Every write, sync, rename, unlink, mkdir, owner or mode
change and spawn goes through `fault::io` or `fault::write` (`tests/points.rs` fails on a direct call), so a fault or
a hold can be put on any of them. The two keepers and the file helper are processes of their own that reach the same
socket, handed on to them where their environment is cleared. `src/fault/table.rs` is the list.

**Output streams.** (`src/ring.rs` does the I/O; which offsets are held, where a read starts, which chunks retention drops and which bytes are stderr are the Verus-proven kernel `crates/execd-ring`, R1 to R6 in its docs, and `ring.rs`'s tests hold the whole to a plain `Vec` under random pushes, reads and refused chunks.) The ring keeps which pipe each byte came from, one bit per byte: an in-memory bitmap for the unfinished tail,
allocated at the job's first stderr byte, and 8 KiB of bits for each full chunk — in the chunk's stride in the job's pack, or,
where the jobs directory cannot punch a hole, in a `.e` sidecar (same `0600`, `O_NOFOLLOW`) beside the chunk's own file. Only a
chunk that holds a stderr byte gets its bits written, and the ring remembers which chunks have any (one byte each, in memory) so a
stdout-only chunk is one `pread`; a hole where the bits would be is zeros, which is "no stderr", so the memory is an optimisation
and never a source of truth. Eviction takes the bits with the chunk (the stride is punched, or the sidecar unlinked); bits that
cannot be written turn the chunk into a gap, so bytes are never read back mislabelled. `read` answers
`stderr_ranges` (absolute `[from, len]`, ascending, disjoint, at most `RANGES_MAX` = 1024: the window is cut before the range that
would exceed it, so an alternating writer cannot grow an answer), and a job stream's frames are keyed `stdout` or `stderr` and
never span a change of stream. Arrival order between the two files is the order the job's tail read them: a buffer from each in turn (see "A job's output is a file").

**Stdin.** `start` with `stdin_open` spawns with a piped stdin (default `/dev/null`: a job that reads to EOF must not hang) and
the answer echoes `stdin: true`. The job holds a `JobStdin`: the pipe behind an async (FIFO) mutex, `written` (a `watch`), a
cancel token and a waiter count. `write` is positional (`at`): bytes below `written` are skipped, a write ahead waits on the
`watch` without holding the pipe (so the write that fills the gap can run), then applies under the mutex, advancing `written`
after every `write(2)`. So writes are ordered, idempotent and exact when cut off. Every decision of the write is the job kernel's (`execd_jobs::stdin_plan`: wait, refuse, already applied, or apply from `written`; `admit_waiter`; `advance`), proven in Verus: bytes below `written` are never applied again (W2a), `written` only grows (W2b) and an apply starts exactly at `written` (W2c); EOF closes only after every byte landed (`remaining`, `closes`), nothing lands on an ended job (W3) or after EOF (W4), a write ahead waits rather than applies (W5), the 17th waiter is refused (W1), and a refused or waiting write is always answered within `stdin_rank` steps (W1-live, `lemma_stdin_progress`). The shell only does the pipe's I/O, the `watch` and the mutex. There is no queue and no polling: a full pipe
parks the request on the reactor, `timeout_ms` bounds the wait (short write), a dropped connection cancels it. `WRITE_MAX`
128 KiB, `WAITERS_MAX` 16 per job (429). The token cancels and the pipe is dropped when the job ends or is removed, so no fd
outlives the job. The std `Mutex<Job>` is never held across an await.

**Terminals** (`src/term.rs`). `start` with `pty: {cols, rows}` makes the job a terminal: its stdin, stdout and stderr are one
pseudo-terminal (`TERM=xterm-256color` unless the request sets it), the command leads a session of its own with the terminal as
its controlling one, and `write`, `resize`, `read`, `attach`, `signal`, `kill` and a restart all work on it as on a job. The
master is held by a **keeper**, one small process per terminal (execd's own binary again: `--execd-run-as-helper keep ...`), so
a restart or crash of execd does not hang the terminal up, as it does not end a kept job. The keeper opens the pty, spawns the
**session helper** (`... session ...`: `setsid`, `TIOCSCTTY` on the slave before any user switch, the slave on 0, 1 and 2, then
`exec`; under `EXECD_RUN_AS` the command is the `run` helper, which switches after the terminal is the command's, and the slave is
chowned to the target), copies the master into the job's `out` spool file (its own stdout: the same spool, ring, offsets,
journal and resume as every job; `err` has no writer, so a terminal's output is stdout alone), and serves execd on
`<spool>/term.sock` (the spool directory is `0700`; a peer must be execd's uid, `SO_PEERCRED`; the first frame, `Ready`,
carries a format version, the session's group, the count of input that landed and the size). It blocks in `poll` with no
timeout, so an idle terminal costs no wakeups, and holds one 64 KiB buffer and at most one write in flight.

The keeper owns the **input count** (`written`): execd sends `Write{at, bytes}`, the keeper plans it with the kernel's
`stdin_plan` (bytes below `written` are skipped) and answers `Written{n}`, so a write retried across a restart of execd lands
once. The keeper tries the write on the master as soon as the frame arrives (the master is almost always writable) and
answers once, with the count that landed; a master that cannot take it yet is written when `poll` says it can. On the shell's exit the keeper drains the master, writes `<spool>/status` (aside and renamed) and sends `Exit`, then ends
when the master reads `EIO` (no slave open anywhere). A restarted execd asks each saved terminal's keeper (`recover`: the
ledger entry has the keeper's pid and the size): an answer is adopted open at the keeper's size; none is hung up
(`pty.open: false`; input and resize 409), and a dead keeper's `status` is the shell's real code where a plain job's is lost.
Who may talk to whom is the kernel's `admit_peer` (P1), asked at both ends: the keeper admits a peer of execd's uid, execd a
peer of its uid whose pid is the keeper's (the ledger's `keeper_pid`); a failed credential read, another uid or another pid is
refused, and nothing is read from a refused peer. Which answer counts as the keeper's is `keeper_of` (T6a): an admitted peer's
`Ready` in a version execd knows (`KEEPER_VERSION`). Adoption and the start's own wait for `Ready` both call it. A keeper
whose spool cannot be written (no space, no device) fails closed (Q6): the kernel kills the shell's session once, and the
status the keeper writes and tells is `SPOOL_FAILED_CODE` (74, no signal), so the reader sees an end with that code instead
of a terminal that looks alive with its output gone. A start refused for want of a pty is `pty_cap` / `keeper_ended` (Q1: 503
when a keeper exits 124 or the test cap is passed, else 500). A resize is idempotent (T14): asked twice at one size it leaves
the job as asked once.
A hung-up terminal is still a job: it ends when its processes do. A held terminal nobody kept dies with its client, every
process of its session included (`Kill{marked}`).

**Behaviour change for every held job.** A held start nobody kept that loses its client dies with the group and every process that carries its mark (`Kill{marked}`), on a dropped stream and when a restarted execd finds one in the ledger. Before, a restart's recovery killed the group alone. One guarantee for every job; for a terminal it is what makes a shell's job-control groups die with it.

**execd's end of the socket** (`term::Link`). One writer task per terminal owns the socket and writes each frame whole: a request
that is dropped half-way leaves its frame in the queue or nowhere, never half on the wire (the keeper would type the next frame's
header into the terminal). The queue holds 4 frames, so a keeper that stops reading pins at most 5 (about 640 KiB). The keeper
answers every write frame at once, so a write that hears nothing for 10 s, and a frame that finds the queue full that long, answer
`503 terminal_stalled` (with `written` for a write; `Retry-After: 1`) and are logged; the queued frames are still delivered if the
keeper reads again, and a write retried at the same `at` lands once. The connection closes only with the job or a failed write.

**For an embedding host.** `Handle::activity().terminals` lists each kept terminal that has not ended: `{scope, id, pgid, pts_rdev, pts_fs, attached, members}` (the slave's `st_rdev` and the `st_dev` of its devpts, whether a stream is open on it, and the job's processes: its group plus the marked ones that left it, the set `kill` signals). `Options::helper_exe` names the binary a keeper is started from when the host is not execd's own binary (a test binary); `EXECD_TERMINALS_MAX` caps open terminals (503 beyond it) and exists so a test can reach that refusal without filling the machine's ptys. A write refused because the terminal hung up is `409 {"error": "the terminal hung up", "written": N}`; the SDKs type it `StdinClosed` with reason `hung_up`.

Every decision is the kernel's: `size_ok`, `write_gate` (a terminal has no end of input; nothing goes to one that hung up),
`resizable`, `Ev::Resize` (applied at once if the job runs, at the spawn if it is still spawning), `Ev::Hangup`, `recover`'s
`Keeper`, `sinks`, and the keeper's own `execd_jobs::keeper::step` (what it copies, applies, writes and tells, and when it
ends). `tests/job_model.rs` (`faithful_terminal`: T1, T1-live, T6 to T10, T12) and `tests/keeper_model.rs` (K1, K2, T5) call
those functions; `tests/pty.rs` drives the real binary. Each `mut_*` of `crates/execd-jobs` listed below turns its property
red in Verus (`mise run verify:kernels -- --features <mut>`), and the ones the models name turn them red too.

**Signal.** `signal` sends one of seven named signals with `proc::signal_job` (the group, plus marked processes that left
it: each process of the job hears it once) off the runtime, never to a job that has ended (its group number may be reused), and
answers the ids it signalled. No grace, no table change; a signal that kills the shell is seen by the supervisor like any death.

**Per-command env.** `Request.env` is parsed once, before dispatch, by `http::parse_env` (names, 128 variables, 32 KiB, no NUL,
`EXECD_` prefix refused, a `400` that names the rule and never a value). `exec::command_for` applies it last (after the scrub
and `HOME`); the job mark is set after that. Under `EXECD_RUN_AS` it travels in one reserved variable `EXECD_CMD_ENV` (hex JSON)
that the helper reads and removes before it switches users and applies only to the final `Command`, so a request's `LD_PRELOAD`
takes effect at the exec, as the target, never in the root helper. An embedder's `Observer.request` receives the raw body, env
included.

notify is the `notify` module driving `crates/exec-notify`, the pure timing kernel every endpoint shares. The kernel says when an
attempt begins, when to wait, and when to stop; `notify` makes the request (one `POST`, no redirect, the server's certificate
verified, 30 s at most) and feeds back what happened. A job's latest `keep` governs, a `keep` abandons the attempt in flight,
and a removed job's timers are dropped with it. The token is held in the job and in the request header, and appears in no log,
no answer, no argument and no environment; `Debug` for it prints `<redacted>`.

**A restart drops the target, and says so.** The target is held in memory only: the token is a secret, and writing it beside the
ledger would be a new place a secret lives (and a URL can carry one too). The saved row says only that a callback was wanted
(`notify`, `execd_jobs::notify_record`), and a job recovered from such a row answers `"notify_lost": true` in `list` and `GET
/v1/jobs/{id}`, across later restarts, until a `keep` or `PATCH` gives a target or clears it (`notify_lost_after`). Its end is not
called back; the caller that polls learns it has to set the target again. Red under `mut_restart_forgets_notify`,
`mut_keep_leaves_notify_lost`.

The notifier lives in the job's cell and is tied to the cell, never to its `(scope, id)`: an attempt and a timer hold the cell, and
the key only names the callback's body, so a later job of the same id is never settled by an old job's answer. When the table lets a
job go, `Jobs::remove` leaves its notifier as the kernel's removed job (`Notifier::removed`, `exec_notify::Event::Removed`), which
owes nothing and answers every later event with no action. A `keep` looks its job up by id and takes the job's lock afterwards, so
it can meet a job that left in between; the removed notifier is what keeps it from calling back about a job that is gone. Before this,
removal reset the notifier to its default and such a `keep` began a callback for the removed job. The agent's fleet model
(`crates/agent/tests/notify_model.rs`, properties X1 to X4) runs this table's kernel next to the notifier to hold that seam.

**A client that leaves.** hyper drops a request's handler when its client goes, so an operation that changes a job (`start`, `signal`,
`keep`, `seen`, `kill`, `wipe`, `remove`; RPC and REST alike, `DELETE` and `PATCH` included) runs on a task of its own (`jobs::owned`), which the handler
only waits on. It ends whether or not anyone reads its answer: a spawned job always gets its supervisor and its tail, and an accepted
`kill` sends the `SIGKILL` its grace promised. A `start` can still be called off until the moment it spawns, and then its row goes
(`ClaimGuard`). It counts as in flight, once, until it ends, so a retire answers busy meanwhile. REST's `signal` stays in its handler: it is one step, on a thread that runs whether or not it is awaited. Red under `mut_op_in_handler`
(`tests/faults.rs`).

### The job kernel: `job_kernel`

The job table's decisions are pure functions in `crates/execd-jobs` (re-exported as `execd::job_kernel`, so the model and production call the same code; written inside `verus!` and proven for every J and L below with no bound, see its README): no I/O, no async, no clock (a time arrives in the event),
no closure in a decision. `jobs.rs` takes a lock, calls the kernel, and performs the action it returns, in the same order as
before. The two locks stay as they were, and the kernel follows them:

- the table's (`Jobs::map`): `Table` (`admit`, `begin`, `insert`, `record`, `get`, `in_scope`, `take`). A key in the table is `Exists` (409), a lookup
  never leaves its scope, and `take` is the only way out. `begin` is what a start asks: `Start`, `Replay(id)` or `Refuse` (K1 to K5, the start key above), over the table and the key records it holds.
- one job's (`Job`'s mutex): `State` (`Phase`: `Spawning`, `Running`, `Exited`, `Ended`, one way only; `Claim`: `Held` or `Kept`,
  never back; `seen`; `removed`, final), changed only by `step(&mut State, Ev) -> Act`.
- output offsets: `follow` (a stream's next frame: gap, data,
  the shell's exit, the end, or wait; where a read starts is `execd_ring::window`, the ring kernel's). The ring's bytes stay in the shell.

| event                                | what the kernel decides                                                                                                                                                                                                                     |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Spawned`, `ShellExit`, `GroupEmpty` | the phase advances once; an ended job never changes; a callback is owed for the end only if the job is not removed                                                                                                                          |
| `Keep`, `Seen`                       | `Held` becomes `Kept` for good; `seen` is what the model was shown                                                                                                                                                                          |
| `Taken`                              | the table let the job go: removed, final                                                                                                                                                                                                    |
| `Push`                               | a pump's bytes are stored unless the job is removed                                                                                                                                                                                         |
| `Signal`, `Stop`                     | a group is signalled only while the job has a group and has not ended (its number may be reused); a `Stop` of a job still spawning has no group, so it is owed (`StopOwed`, `stop_owed`) and its `Spawned` answers with `Kill{marked}` (S1) |
| `Remove`                             | out of the table only with its group observed empty, or, for `remove`, once ended                                                                                                                                                           |
| `Disconnect`                         | a held job nobody kept, still running, dies with its client's connection; a kept one never does                                                                                                                                             |

A stream is bound to the job it attached to (`bound`): after that job is removed it is gone to the stream, and a later job of the same id is never followed or killed by it (the model found the by-key lookup that did, J9).

`remove`, and `kill` with `remove` or `wipe`, check a job (`removable`, which may await its group) and take it later. The take is bound to the job checked (J10, `takes`, `Table::take` with the shell's `Arc::ptr_eq`): if the key was freed and started again in between, the successor stays, signalled by nobody and checked by nobody. So does the spawn failure's take, which names the cell it created.

**The mark on the wire.** A job's mark (`EXECD_JOB_MARK`, its spool directory's name) names one incarnation of an id, and the wire says it, so a client never mistakes a later job that reused the id for the one it knew. `start` answers `{"started": pgid, "mark": m, "fenced": f}` and a held start's first frame is the same value (`fenced`: the job has a cgroup of its own, see "The job's cgroup" in the process model; an additive field, which a client that does not know it ignores); `list` carries each job's `mark`, `fenced`, `command`, `args` (never the environment; the ledger keeps them too), `outputStart` and `outputEnd`. `attach` answers first with `{"attached": {"mark": m, "from": n}}` (`from` is the request's `offset`); it takes an optional `mark`, and a job whose mark differs is refused as `404 no such job` (`mark_ok`, M1, then `attach_plan`, M4; the refusal is not a state, so the retry with the right mark streams, M4-live). `attach` with `"output": false` is status-only: it starts at the output's current end whatever `offset` it names (`from`, M6) and sends no byte and no gap, only the shell's exit and the end (`stream_next`, M7, applied at every frame). `remove` takes an optional `marks` (id to mark) and answers `{"running": [ids], "mismatch": [ids]}`: a job whose mark is not the one named stays (M2) and is reported as a mismatch, a job whose group is not empty stays and is reported as running (M3), an id with no job is in neither, and the retry with the right mark takes it (M2-live). A start's id is 1 to 64 bytes of `[0-9a-z_-]` (`id_ok`, I1, I2; `400` otherwise). This is a clean break: execd used to accept any id. `list` reports each job's argv (`command`, `args`), which the 0600 ledger stores, within the job's scope; never its environment, and past `LIST_ENDED_MAX` ended rows it answers the count it left out as `"more"` ("The `list` bound", under retention). Every decision above is in `execd-jobs`, proven in Verus with a mutant per row (`mise run verify:execd-jobs-mark-mutants`); `job_model` runs them over the table (`M1`, `M3`, `M7` red under `mut_mark_ignored`, `mut_remove_ignores_mark`, `mut_attach_ignores_mark`, `mut_running_unreported`, `mut_status_only_streams`, `mut_status_only_sends`) and `tests/jobmark.rs` drives them against the binary.

**The mark guards every op that reaches one job.** `read`, `keep`/`seen`, `kill` (`marks`, per id) and the REST `output?mark=`, `PATCH` and `stop` (`mark` in the body) check the mark against the very job, under its lock (`jobs::guard_ok`, the kernel's `mark_ok`), never against the id before or after. Their answers come from that job too: `PATCH` answers the row it built from the patched cell under the same lock (`Patched::Done(row)`), and a `stop` (`kill` with `wait_ended`) waits for the cells it stopped to end (`await_ended`), never `rest_row` or a wait by id; a replacement started under the id meanwhile is not the answer. A stale mark answers `read` `gone` (REST 404), `keep` no such job, `kill` a `mismatch` list (REST `409 mark_mismatch`) and changes nothing; a `kill` that removes takes the cells the guard let through, not the id again, so a job started under the id meanwhile is never looked up. `tests/rest_markguard.rs`, red under `mut_mark_guard_skipped`; its two answer tests park the request after its effect (`patch_after_apply`, `kill_before_answer`) and replace the job meanwhile.

A client frees a job with `remove`, `kill` with `remove` or `wipe`; a job no client frees is bounded by the retention below.

#### Running jobs: one total

The running jobs keep `Options::running_bytes` (`EXECD_JOBS_RUNNING_BYTES`, 256 MiB; 0: no total) of output between
them, apart from the ended jobs' budget. A job **wants** 8 MiB (`job_output_retention`) or its start's `retain_bytes`.
The decisions are `execd_jobs::running` (Verus); `src/jobs/budget.rs` holds the running jobs' wants.

- **A claim.** A start asking for more than 8 MiB is taken only if everything wanted, its own included, fits in the
  total, else `409 retain_over_budget` naming the most that would (`claim`). A start asking for no more is never
  refused.
- **The level.** When the wants pass the total (more defaults than fit, around claims already taken), no job keeps
  more than the level (`water_level`): max-min fair, so the largest loses first, down to an even share `total / n`,
  with no floor under it. A claim is honoured when taken and shrinks like any job if later starts crowd it. A ring
  given a level under its want keeps at most the level, or its unfinished chunk (`ring_retain`, then
  `execd_ring::evict`). What goes is a gap with its size.
- **When.** The level is computed when a job starts, ends or is removed, and after a restart, never on a write. A ring
  reads it at each push. A start that lowers it trims every job holding more before its own command runs
  (`jobs::shrink`); a job whose output is locked just then (a disk not answering, a read) is trimmed when it is free.
  A level that rises lets a job keep more from then on; nothing dropped comes back.
- **The end.** A job that ends gives its want back and its output is the ended budget's.

**The worst case on disk.** `576 MiB + 384 KiB × running jobs + output not yet read`:

- 256 MiB running and 256 MiB ended, × 9/8 for the stderr labels (8 KiB beside each 64 KiB chunk): 576 MiB.
- Per running job: the chunk being written before the oldest goes (72 KiB), the chunk a job under its want keeps over
  it (72 KiB), the journal's copy of the unfinished chunk (64 KiB), and the part of each spool file read but not yet a
  whole 64 KiB to punch (2 × 64 KiB): 336 KiB, and the time index and `chunks.ends` in the rest.
- What a job has written and the tail has not read sits in its spool, and **nothing bounds it**: it is the tail's lag
  behind the writers.

The ended budget's own exceptions remain: the sweep leaves a job with a stream open, a callback owed or a sync under
way, and it runs after the end, so for that moment an ended job's output is in neither total.

#### Ended jobs: retention (`jobs::sweep`)

An ended job a client never removes used to stay until execd exited: up to its 8 MiB of output (plus stderr labels and the unfinished
chunk in memory) and one table entry, forever. `Options::retention` bounds both, in two tiers, with **no protocol change**:

**Ages and waits are on the wall clock.** A job's age is wall-clock seconds since its end, so the sweeper's wait for the next
deadline is a `CLOCK_REALTIME` `timerfd` with an absolute time (`src/wall.rs`), which the kernel re-arms when the clock is set. A
monotonic sleep would not do: a machine that slept wakes with its wall clock set forward and its monotonic clock possibly where
it was, so output would outlive its time and then vanish when another job ended.

| knob                     | default             | tier  | what it does                                                                       |
| ------------------------ | ------------------- | ----- | ---------------------------------------------------------------------------------- |
| `EXECD_JOB_OUTPUT_MS`    | 900000 (15 min)     | 1, on | drop an ended job's output this long after its end; keep its entry                 |
| `EXECD_JOBS_ENDED_BYTES` | 268435456 (256 MiB) | 1, on | past this much output over ended jobs, drop the oldest's output first; never reaps |
| `EXECD_JOBS_ENDED_MAX`   | 4096                | 2, on | past this many ended entries, reap the oldest reapable one (a backstop)            |
| `EXECD_JOB_ENTRY_MS`     | 86400000 (24 h)     | 2, on | reap an ended job's entry this long after its end (a predictable lifetime)         |

`0` is off for each, and **all four at `0` is exactly the behaviour before**: the sweeper task is never started
(`Retention::enabled`, `start_retention`), so nothing is dropped or reaped and nothing wakes (`every_knob_off_is_todays_behaviour`).

**Why 4096 and 24 h, and what a full table costs.** The clock is the deadline and the ceiling is its backstop: 4096 entries is one
job every 21 seconds for a day, so the ceiling does not undercut the promise until a sandbox runs faster than that, while 256 (one
every 5.6 minutes) did undercut it constantly — a ceiling smaller than the clock's rate is a ceiling that fires first and reaps
entries the clock promised to keep. The costs, measured with `benches/retention_scale.py` (release binary, this 2-CPU host, a
synthetic ledger a restart adopts — the rows execd writes, realistic ids and argv, no spool):

| ended entries | `list` before -> now (bytes, p50 / p95)         | `/livez` in a `list`, before -> now | a life change's own write | `/livez` during that write, before -> now | start with that ledger, before -> now | RSS     |
| ------------- | ----------------------------------------------- | ----------------------------------- | ------------------------- | ----------------------------------------- | ------------------------------------- | ------- |
| 256           | 90.9 KB, 2.2 / 3.4 ms -> the same               | 4.0 -> 1.0 ms                       | 2.2 ms                    | 601 -> 0.4 ms                             | 0.45 s -> 0.02 s                      | 7.0 MB  |
| 1024          | 363.5 KB, 11.3 / 13.2 -> 181.8 KB, 5.2 / 6.2 ms | 11.5 -> 6.4 ms                      | 3.9 ms                    | 1206 -> 0.4 ms                            | 1.9 s -> 0.04 s                       | 9.5 MB  |
| 4096          | 1.45 MB, 36.9 / 45.7 -> 181.8 KB, 3.0 / 5.7 ms  | 46.6 -> 3.0 ms                      | 14.7 ms                   | 3917 -> 0.4 ms                            | 7.0 s -> 0.11 s                       | 14.6 MB |

Each of the three costs that scales with the table is answered here:

- **`list` is bounded** (`LIST_ENDED_MAX`, below), and a first sweep after a restart reaps a full table in 64 passes
  (`SWEEP_ACTIONS_MAX`), which leaves the ledger and the table empty and every reaped id answering `gone`/`404`.
- **A ledger write that fails is retried** (`jobs::start_ledger_retry`), 100 ms later and then doubling to every 5 s, until
  one succeeds, and is logged at ERROR each time. Without it the row waited for the next change of some job's life, and a
  restart before that killed the job as unknown. A start whose row did not reach the files
  answers `"saved": false` (RPC and REST; the first frame of a held start too; a replayed keyed start asks the ledger again),
  decided by `execd_wire::unsaved_start`. Absent otherwise, and always with no ledger. A change to a job (`keep`, `PATCH`)
  answers `"saved": false` the same way (`tests/faults.rs`, red under `mut_keep_hides_unsaved`); `remove` still answers as
  it did. A restart while every retry still fails loses the change (`tests/cleanup.rs`, red under
  `mut_ledger_no_retry`; `tests/silent.rs`, red under `mut_start_hides_unsaved`).
- **The ledger write is off the runtime** (`Ctx::save_jobs`): one of the `DISK_WRITERS` turns, the write and the rename on a thread
  of its own (`proc::off_runtime`), one write per change of a job's life, and the change's own answer awaits it. What that keeps is
  the promise the inline write made — when a `start` answers, the file names the job; when a `remove` answers, it does not — and
  what it gives back is everybody else's latency: with every ledger write held 300 ms, an unrelated `GET /livez` waited 601 ms
  before and 0.4 ms after at 256 (1206 -> 0.4 at 1024, 3917 -> 0.4 at 4096). The request that asked still waits for its own
  write, as it must: 14.7 ms at a full table on tmpfs, 3.9 s on that disk.
  **Ordering against the sweep's write, or another life change's:** `Ledger::save` takes the file's writer lock and only then
  snapshots the table, so writes are serialized and the last file written is the last state snapshotted, whichever thread wrote
  it; a write asked for earlier can never land over a newer one. A keyed start's claim keeps its stronger promise the same way:
  written, synced, renamed and its directory synced off the runtime, its result awaited before the start spawns (`claim_jobs`,
  K10).
- **Recovery does not scan `/proc` for a row already saved as `ended`** (`jobs::may_be_alive`). A job ends only with its group and
  every marked process gone, so such a row's processes cannot exist, and `execd_jobs::recover` discards the answer for that phase
  anyway (an ended state comes back `Restore`, unchanged). Scanning anyway cost one pass over `/proc` per row: 63,000 opens and
  7.0 s of start at 4096 rows on an 86-process host, 10.3 s at 4000 rows on this one once the scan is put back, and it scales with
  the host's process count. With the skip, a 4096-row start is 0.11 s: the ledger's parse and the table's insert.

- **A life change writes one record, not the table** (`ledger.rs`). The ledger is two files: `execd-jobs.json`, the table
  alone, and `execd-jobs.log`, one framed record per change of a job's life since — the job's whole row, or the fact that it is
  gone. A change appends its record; the log is folded back into a new file when it outgrows the table (`LOG_MIN` = 64 KiB, or
  the size the table takes, whichever is more), so the pair never holds more than two tables. Measured on the release binary, one
  start→end→remove cycle (three life changes) at 256 / 1024 / 4096 ended entries:

  | ended entries | table   | bytes written per cycle, before → now | per cycle p50, before → now | cycles/s, before → now |
  | ------------- | ------- | ------------------------------------- | --------------------------- | ---------------------- |
  | 256           | 94 KB   | 284 443 → 1 850                       | 7.6 → 6.7 ms                | 132 → 149              |
  | 1024          | 377 KB  | 1 132 236 → 1 778                     | 13.3 → 12.6 ms              | 76 → 80                |
  | 4096          | 1.51 MB | 4 523 581 → 1 617                     | 60.8 → 35.9 ms              | 16 → 28                |

  The before column is the release binary at `87347af`, built in its own worktree and run by the same harness
  (`handoffs/CAPY-12/ledger_cycles.py --before-bin`); the byte counts move by a few hundred bytes with where the fold lands,
  the timings by about 15% run to run.

  On a disk that bills 300 ms a write _and_ a rename (the `handoffs/CAPY-8/slowdisk.c` shim), a cycle is 912 / 915 / 640 ms
  against 1813 / 1825 / 1885 ms: the old path paid three renames a cycle, the new one none. Every guarantee the whole-file write
  made is kept, and each is a test in `tests/ledger.rs` that goes red when it is taken out:
  - **A record is framed** by a length and a CRC-32, and a replay stops at the first record that does not hold together — a
    record cut short by a crash is dropped, not believed (`a_record_cut_short_is_dropped_and_the_log_folded`,
    `a_record_that_does_not_checksum_is_not_applied`). The load marks such a log for a fold, so the next write rewrites it rather
    than appending behind the fragment, where every later record would be unreadable.
  - **The fold is the old state or the new one, never a mix.** `execd-jobs.json` is written aside, synced, renamed, its
    directory synced; then `execd-jobs.log` is replaced by a new one whose header names that file by its number, length and checksum. The number is new at every
    whole write, so a table that holds what an earlier one did (jobs added and then removed) is still another table. A crash
    between the two leaves the new table with a log that names the old one, and the log is dropped
    (`a_crash_between_the_fold_and_its_log_leaves_the_new_table`). The log in force therefore always names its table.
  - **The answer still implies the change is written.** The change's own record is written (and, for a keyed start's claim, the
    whole file is written, synced, renamed and its directory synced) before the answer goes out: a `keep` answers with the ledger
    already holding it, and a kill of execd the instant the answer arrives recovers it (a machine crash: "What a machine
    crash keeps")
    (`a_life_change_is_on_disk_when_its_answer_arrives`; `tests/startkey.rs` for the claim, K10).
  - **Ordering against a sweep is the writer lock, and the log no longer needs it for ordering.** `Ledger::save` reads the table
    under the file's writer lock and appends what differs from what the log says, so each record is a row as of the moment of the
    write and the last record for a row is the newest state; two writers cannot lose each other's fact
    (`a_write_that_overlaps_a_sweep_loses_nothing`). The lock is still what a fold needs exclusively.
  - **The write that must leave the table whole still does.** A retention sweep's one pass is `save_whole` (a fold): the file
    is the table and the log is empty, so the ledger-then-unlink order of the retention and its crash test
    (`a_crash_after_the_ledger_write_leaves_no_spool_behind`) are unchanged. A restart's write is a fold too: it never
    appends to the log it read ("What a machine crash keeps"), which also repairs a torn tail
    (`a_record_cut_short_is_dropped_and_the_log_folded`).
  - **No version to serve.** A sandbox gets the binary it was built for, so the ledger owes no older execd anything and
    there is no compatibility flag to keep. `execd-jobs.json` keeps the version-1 shape and the log names it by length and
    checksum because those are the cheap whole-table form and the fold's identity check, not because a rollback reads them; the
    version markers stay as a diagnostic. What is mandatory is same-build recovery, and it is what the four guarantees above
    are: a restarted execd reads exactly what it wrote, a torn tail is dropped rather than resurrecting or losing a job, and a
    crash mid-fold leaves one consistent pair.

**The `list` bound.** `list` answers with every job of its scope that has not ended, and with the newest `LIST_ENDED_MAX` (512)
ended ones; past that it adds `"more": n`, the number it did not list. The newest are the rows it keeps, because the count ceiling
reaps the oldest first and a client that reattaches wants what just happened, and the response carries the count instead of silently
dropping rows: a client that ignores an unknown field sees the defined answer for a table today's ceiling already bounds (256 ended
rows, byte for byte what execd answered before), and one that reads `more` knows to ask for less or wait. Rows that have not ended
are not bounded — the table cannot hold many, since each needs processes and a spool, and the byte budget governs a job's output,
not its existence — and the cap covers ended entries only, which are what a ceiling raises.

**Tier 1, the tombstone.** The entry keeps its mark, argv, `state: "ended"`, code, signal, end time and offset; the ring goes to
`base == end` (`Ring::evict_all`) and its spool is deleted. A late client gets the existing gap semantics: `read` answers the
status with `offset == end` and no data; `attach` from an older offset streams one `{"gap": n}` and the final frame; `list` keeps
the row with `outputStart == outputEnd`. That is the answer a job past the 8 MiB floor already gives, applied to the whole ring. The
ledger records it (`Entry::out`, serde-default), so a restart rebuilds an empty ring at the same offset (`Ring::evicted`).

**Tier 2, the reap.** Only a count ceiling or an operator's clock takes an entry, through **the gate `remove` takes**:
`kernel::step(Ev::Remove { empty: false, ended_counts: true })` must answer `Take` (L1/J7), `Table::take` with `Arc::ptr_eq` takes only the
cell that was gated (J10), and `Ev::Taken` sets `removed` — all in one critical section, map lock then cell lock (the order
`entries` takes). Only then does a client see `read` → `gone` and `attach` → `404 no such job`.

**The vetoes** (`jobs::candidate`), each checked under the job's lock in the same critical section as the change, each with a test
that is red when it is deleted (`tests/retention.rs`, the `mut_retention_*` / `mut_attach_*` features):

| veto                                | why                                                                                                    | in the gate before?                                         | test, and the feature that turns it red                                                                             |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| not `Phase::Ended`                  | a `Running`/`Exited` job can still gain bytes; `removable`'s "group observed empty" step is not enough | partly (J7 refuses a live group, not an observed-empty one) | `only_an_ended_job_is_a_candidate` (unit, every phase), `a_running_job_is_never_touched`; `mut_retention_any_phase` |
| an open stream (`streams > 0`)      | the ring is the only copy of its last bytes; a take ends it early (J9)                                 | no                                                          | `an_attached_stream_holds_its_job_past_every_deadline`; `mut_retention_ignores_streams`                             |
| an owed callback (`Notifier::owes`) | a take abandons the count; the fleet never learns the end                                              | no                                                          | `an_owed_callback_holds_its_job` (a silent receiver and a 503); `mut_retention_ignores_owed`                        |
| a keyed job (never reaped)          | its key's record leaves with it (K8): a retry would run the command twice                              | no, the opposite                                            | `a_keyed_job_replays_after_every_deadline`; `mut_retention_reaps_keyed`                                             |

**The attach window.** `attach` used to decide (`attach_plan`, under the job's lock) and register its stream later
(`Watching::new` in the spawned stream task), so a sweep could see `streams == 0` between the two. The stream is now registered in
the critical section that computes `from` (`Watching::open`, handed to `stream_job`), and an attach that finds its cell already
`removed` answers `404`. Debug-only fault seams (`fault::park`, `start_before_spawn` holds a start between its claim and its spawn, `attach_after_decide`, `attach_before_decide`) park an attach
on each side of that lock so the race is forced, not hoped for: `an_attach_mid_decision_is_never_reaped` (red under
`mut_attach_registers_late`) and `an_attach_that_loses_to_a_take_is_404` (red under `mut_attach_ignores_removed`).

**When it runs.** One task, asleep until a job ends, a veto lifts (the last stream closes, a callback stops being owed), a restart
recovers, or the nearest deadline of an unvetoed job arrives (`next_wake`). A vetoed job never sets a timer, so nothing polls. A
pass acts on at most 64 jobs (`SWEEP_ACTIONS_MAX`) and wakes itself if it hit that; the shortest sleep is 50 ms. Deadlines resolve
in whole seconds (`Phase::Ended.at` is epoch seconds) and follow the wall clock: a clock step moves them.

**Atomic and idempotent.** The decision and the state change are one critical section per job; the filesystem and the ledger are one
pass **off the runtime thread** (`proc::off_runtime`), one ledger write per sweep, ledger first: the entry stops naming the spool and
names the offset, then the spool and chunk files are unlinked. A crash between the two leaves a spool no entry names, which the next
start deletes (`Spool::retain`; `a_crash_after_the_ledger_write_leaves_no_spool_behind`, through the `sweep_after_save` seam). A
second sweep finds nothing held and nothing due (`a_tombstone_keeps_the_status_and_answers_a_gap_across_a_restart` compares the ledger
row across one). Against a concurrent `remove`, `kill`, `wipe` or a failed start's take, both sides take the map lock and
`Table::take` with `Arc::ptr_eq`: the loser finds no cell (`a_sweep_concurrent_with_remove_and_start_leaves_one_state`).

`tests/job_model.rs` is a Stateright model that calls these functions, never a copy, and an environment (the shell dying with or
without a descendant, `kill`, pumps, eviction, a held connection dropping at any point). Five bounded configs, each under ten
seconds (CI kills a test at 180s): `REUSE` (one scope, one id, two jobs, one client, a one-byte ring: an id reused after a removal),
`SCOPES` (two scopes that both use one id), `IDS` (two ids in one scope), `STREAMS` (one job, two clients, a two-byte ring), `SLOW` (a `remove`/`wipe` that decides and takes as two steps, other clients' removals and restarts of the id between), `KEYED` (two keys, two specs, two ids, two jobs: a keyed start sent again at any later point, which is the retry of a lost answer, across a restart of execd, a removal and another key's record). Properties: J1 an id is the claim (a start never replaces a job in the table), J2 no
operation resolves another scope's job, J3 a removed job never answers again (and a stream never follows a later job of its id),
J4 an ended job never changes, J5 output offsets only move forward over what is held, J6 a kept job never dies with a held client,
J7 a job leaves only with its group empty, J8 no signal reaches an ended job, PT1 a patch's `keep`, `seen` and `notify` land together as sent (a `seen` never drops a `notify`; `Ev::Patch`, one event for the RPC's `keep` and `seen` and REST's `PATCH`), PT2 a `DELETE ?mark=` stops and takes only the incarnation named (`Ev::Stop { mark_ok }`, decided with the job's mark under its lock, taken by the cell), PT3 a refused `signal` or `stop` says why (`Act::Refused { why: Ended | Absent }`, `Act::Mismatch`) as the world was, J9 a stream follows the job it attached to, never a later job of its id, J10 a take removes only the job that was checked, never its key's successor, J11 (OS boundary, below), K1 a keyed start never runs a second job for its key and spec, K2 a replay names the job started under its key and spec and a key used for another spec never starts, K3 (liveness, `k = 1`) a retry of a keyed start whose job is in the table is answered with it and a fresh key on a free id starts, K4 a start with no key never replays, L1 an ended job can always be removed, L2 an ended
job's stream sends its final frame. **A client that leaves** is an event of `LEAVES` (and of its variant with REST `DELETE`s, `LEAVES_DELETE`): the
spawn and the supervisor are two steps, and a `kill` is `SIGTERM`, `SIGKILL` and answer. O1 every spawned job gets a
supervisor, and O2 an accepted kill ends its job or reports a survivor, both liveness under weak fairness on execd's own
tasks, checked in every state where execd has no step left; both are red under `mut_op_in_handler`. What the model does not cover of this is in its module doc. **execd dying** at any step of those, an owned operation still finishing and two stops of one job at once included, is `CRASHES`: P1 (a process that runs is a supervised job's), and the kernels' own rows across the restart. What execd promises, and what checks each promise, is [docs/PROMISES.md](docs/PROMISES.md); `crates/execd-sim` judges a run's history by it. `crates/execd-jobs/tests/production.rs` fails if `execd::job_kernel` stops being that crate, a decision leaves its `verus!` block, or a second copy of the state machine appears.

The kernel is a crate of its own because Verus verifies a crate whole, and execd's async stack is not Verus's to build. `mise run verify:kernels` proves it (CI's `verus` job); `mise run verify:kernels -- --features mut_x` must go red for each mutation below (the table's storage is a `Vec` inside `verus!`, so `mut_remove_keeps_entry` and `mut_scope_ignored` are proven too; the crate README names what stays outside).

```sh
cargo test -p beyond-execd --test job_model faithful          # both bounds, all properties
cargo test -p beyond-execd --features <mut> --test job_model the_mutation   # each MUST pass only if its property is red
```

| mutation                              | property it turns red                                                                 |
| ------------------------------------- | ------------------------------------------------------------------------------------- |
| `mut_start_overwrites`                | J1                                                                                    |
| `mut_scope_ignored`                   | J2                                                                                    |
| `mut_remove_keeps_entry`              | J3                                                                                    |
| `mut_end_rewritten`                   | J4 (`ended_is_final`, over every phase and event)                                     |
| `mut_disconnect_kills_kept`           | J6                                                                                    |
| `mut_remove_live`                     | J7                                                                                    |
| `mut_signal_ended`                    | J8                                                                                    |
| `mut_patch_drops_notify`              | PT1 (K1; `patch_signal_and_stop_say_what_they_did`; Verus `post_life`)                |
| `mut_patch_feeds_a_bare_keep`         | K1 (`patch_signal_and_stop_say_what_they_did`; Verus `post_act`)                      |
| `mut_stop_ignores_mark`               | PT2 (K2; same test; Verus `post_act`)                                                 |
| `mut_refusal_reason_swapped`          | PT3 (K3; same test; Verus `post_act`)                                                 |
| `mut_stop_owed_dropped`               | S1 (`job_model`: a stop asked before the spawn is never lost; Verus `post_act`)       |
| `mut_op_in_handler`                   | O1, O2 (`job_model` `LEAVES`; `tests/faults.rs`)                                      |
| `mut_fence_orphan_survives`           | P1 (`job_model` `CRASHES`: an unsaved spawn outlives a restart)                       |
| `mut_ended_not_removable`             | L1                                                                                    |
| `mut_stream_follows_key`              | J9                                                                                    |
| `mut_take_by_key`                     | J10                                                                                   |
| `mut_follow_waits_after_end`          | L2                                                                                    |
| `mut_signal_after_reap`               | J11 (`os_model`, and Verus on `may_deliver`)                                          |
| `mut_held_forgets`                    | J11-live (`os_model`, and Verus on `Held::insert`)                                    |
| `mut_stdin_replays`                   | W2 (Verus on `stdin_plan`)                                                            |
| `mut_stdin_written_shrinks`           | W2b (Verus on `advance`)                                                              |
| `mut_stdin_apply_off_start`           | W2c (Verus on `stdin_plan`)                                                           |
| `mut_stdin_wait_sticks`               | W5-live (progress lemma)                                                              |
| `mut_stdin_closes_early`              | W4 (Verus on `closes`)                                                                |
| `mut_stdin_applies_ahead`             | W5 (Verus on `stdin_plan`)                                                            |
| `mut_stdin_writes_ended`              | W3 (Verus on `stdin_plan`)                                                            |
| `mut_stdin_writes_after_eof`          | W4 (Verus on `stdin_plan`)                                                            |
| `mut_stdin_waiters_unbounded`         | W1 (Verus on `admit_waiter`)                                                          |
| `mut_stdin_waiter_stuck`              | W1-live (Verus on `admit_waiter`)                                                     |
| `mut_stdin_waits_at_written`          | W5-live (Verus on `stdin_plan`)                                                       |
| `mut_resize_ended`                    | T1 (Verus on `step`; `job_model` `PTY`)                                               |
| `mut_resize_lost_while_spawning`      | T1-live (Verus on `step`, `lemma_resize_progress`; `job_model` `PTY`)                 |
| `mut_size_unbounded`                  | T3 (Verus on `size_ok`)                                                               |
| `mut_size_off_by_one`                 | T4 (Verus on `size_ok`, the completeness half)                                        |
| `mut_pty_err_sink`                    | T5 (Verus on `sinks`)                                                                 |
| `mut_recover_hangs_up_live_terminal`  | T6 (Verus on `recover`; `job_model` `PTY`)                                            |
| `mut_recover_opens_silent_terminal`   | T7 (Verus on `recover`; `job_model` `PTY`)                                            |
| `mut_recover_drops_status`            | T7b (Verus on `recover`)                                                              |
| `mut_end_keeps_terminal`              | T8 (Verus on `step`; `job_model` `PTY`)                                               |
| `mut_pty_kill_group_only`             | T9 (Verus on `step`; `job_model` `PTY`)                                               |
| `mut_pty_eof_closes`                  | T10 (Verus on `write_gate`; `job_model` `PTY`)                                        |
| `mut_gate_refuses_open`               | T11 (Verus on `write_gate`, the completeness half)                                    |
| `mut_write_after_hangup`              | T12 (Verus on `write_gate`; `job_model` `PTY`)                                        |
| `mut_exit_before_drain`               | K1 (Verus on `keeper::step`; `keeper_model`)                                          |
| `mut_keeper_waits_forever`            | K2 (Verus on `keeper::step`; `keeper_model`)                                          |
| `mut_keeper_reconnect_resets_written` | T5b (Verus on `keeper::step`; `keeper_model`)                                         |
| `mut_hangup_keeps_terminal`           | T7 (Verus on `step`; `job_model` `PTY`; conformance `jobs.pty.keeper-killed-is-gone`) |
| `mut_admit_any_peer`                  | P1 (Verus on `admit_peer`)                                                            |
| `mut_pty_cap_ignored`                 | Q1 (Verus on `pty_cap`)                                                               |
| `mut_keeper_no_pty_is_500`            | Q1 (Verus on `keeper_ended`)                                                          |
| `mut_keeper_answer_unchecked`         | T6a (Verus on `keeper_of`)                                                            |
| `mut_resize_not_idempotent`           | T14 (Verus on `step`, `resized`)                                                      |
| `mut_spool_failure_silent`            | Q6 (Verus on `keeper::step`; `keeper_model`; `tests/pty.rs`)                          |
| `mut_spool_failure_keeps_code`        | Q6 (Verus on `keeper::exit_status`; `keeper_model`; `tests/pty.rs`)                   |
| `mut_start_overwrites`                | J1                                                                                    |
| `mut_scope_ignored`                   | J2                                                                                    |
| `mut_remove_keeps_entry`              | J3                                                                                    |
| `mut_end_rewritten`                   | J4 (`ended_is_final`, over every phase and event)                                     |
| `mut_disconnect_kills_kept`           | J6                                                                                    |
| `mut_remove_live`                     | J7                                                                                    |
| `mut_signal_ended`                    | J8                                                                                    |
| `mut_patch_drops_notify`              | PT1 (K1; `patch_signal_and_stop_say_what_they_did`; Verus `post_life`)                |
| `mut_patch_feeds_a_bare_keep`         | K1 (`patch_signal_and_stop_say_what_they_did`; Verus `post_act`)                      |
| `mut_stop_ignores_mark`               | PT2 (K2; same test; Verus `post_act`)                                                 |
| `mut_refusal_reason_swapped`          | PT3 (K3; same test; Verus `post_act`)                                                 |
| `mut_stop_owed_dropped`               | S1 (`job_model`: a stop asked before the spawn is never lost; Verus `post_act`)       |
| `mut_ended_not_removable`             | L1                                                                                    |
| `mut_stream_follows_key`              | J9                                                                                    |
| `mut_take_by_key`                     | J10                                                                                   |
| `mut_follow_waits_after_end`          | L2                                                                                    |
| `mut_signal_after_reap`               | J11 (`os_model`, and Verus on `may_deliver`)                                          |
| `mut_held_forgets`                    | J11-live (`os_model`, and Verus on `Held::insert`)                                    |
| `mut_stdin_replays`                   | W2 (Verus on `stdin_plan`)                                                            |
| `mut_stdin_written_shrinks`           | W2b (Verus on `advance`)                                                              |
| `mut_stdin_apply_off_start`           | W2c (Verus on `stdin_plan`)                                                           |
| `mut_stdin_wait_sticks`               | W5-live (progress lemma)                                                              |
| `mut_stdin_closes_early`              | W4 (Verus on `closes`)                                                                |
| `mut_stdin_applies_ahead`             | W5 (Verus on `stdin_plan`)                                                            |
| `mut_stdin_writes_ended`              | W3 (Verus on `stdin_plan`)                                                            |
| `mut_stdin_writes_after_eof`          | W4 (Verus on `stdin_plan`)                                                            |
| `mut_stdin_waiters_unbounded`         | W1 (Verus on `admit_waiter`)                                                          |
| `mut_stdin_waiter_stuck`              | W1-live (Verus on `admit_waiter`)                                                     |
| `mut_stdin_waits_at_written`          | W5-live (Verus on `stdin_plan`)                                                       |
| `mut_id_length_unbounded`             | I1 (Verus on `id_ok`)                                                                 |
| `mut_id_any_byte`                     | I2 (Verus on `id_ok`)                                                                 |
| `mut_id_rejects_dash`                 | I1-live (Verus on `id_ok`)                                                            |
| `mut_mark_ignored`                    | M1 (Verus on `mark_ok`, and `job_model`)                                              |
| `mut_mark_refuses`                    | M1-live (Verus on `mark_ok`)                                                          |
| `mut_remove_ignores_mark`             | M2 (Verus on `removal`, and `job_model`)                                              |
| `mut_remove_never_takes`              | M2-live (Verus on `removal`)                                                          |
| `mut_running_unreported`              | M3 (Verus on `removal`)                                                               |
| `mut_attach_ignores_mark`             | M4 (Verus on `attach_plan`, and `job_model`)                                          |
| `mut_attach_refuses`                  | M4-live (Verus on `attach_plan`)                                                      |
| `mut_attach_offset_shifted`           | M5 (Verus on `attach_plan`)                                                           |
| `mut_status_only_streams`             | M6 (Verus on `quiet_from`)                                                            |
| `mut_status_only_sends`               | M7 (Verus on `stream_next`)                                                           |
| `mut_key_replay_starts`               | K1 (`job_model`, Verus on `start_decision`)                                           |
| `mut_key_digest_ignored`              | K2 (`job_model`, Verus on `start_decision`)                                           |
| `mut_key_fresh_refused`               | K3 (`job_model`, Verus on `start_decision`)                                           |
| `mut_unkeyed_replays`                 | K4 (`job_model`, Verus on `Table::begin`)                                             |
| `mut_key_forgotten_on_restart`        | K6 (`job_model` K3, Verus on `keeps_record`)                                          |
| `mut_key_record_clears`               | K7 (`job_model` K3, Verus on `Table::record`)                                         |
| `mut_key_take_forgets_none`           | K8 (`job_model` K2, Verus on `Table::forget`)                                         |
| `mut_intent_respawns`                 | K9 (`job_model` K1, Verus on `recover`)                                               |
| `mut_key_id_ignored`                  | K1, K2 (`job_model` K2, Verus on `Table::lookup`)                                     |
| `mut_key_held_starts`                 | K5 (`job_model` J1, Verus on `start_decision`)                                        |
| `mut_spawn_without_claim`             | K10 (`job_model` K10, Verus on `launch`)                                              |
| `mut_orphan_survives`                 | K11 (`job_model` K11, Verus on `recover`)                                             |
| `mut_durable_claim_refused`           | K16 (`job_model` K16, Verus on `launch`)                                              |
| `mut_bad_key_accepted`                | K12 (Verus on `key_valid`)                                                            |
| `mut_valid_key_refused`               | K13 (Verus on `key_valid`)                                                            |
| `mut_replay_refuses_started`          | K14 (Verus on `replay_poll`)                                                          |
| `mut_replay_waits_forever`            | K15 (Verus on `replay_poll`)                                                          |
| `mut_replay_refuses_abandoned`        | K17 (Verus on `replay_poll`; `tests/startkey.rs`)                                     |
| `mut_end_told_before_output`          | D1 (Verus on `withhold_end`; `job_model` J4; `tests/restart.rs`)                      |
| `mut_stop_forgotten_on_restart`       | S2 (Verus on `step`; `job_model` O2; `tests/restart.rs`)                              |

### The OS boundary (J11)

A group's number is free for any process the moment its last member is collected, and execd is the subreaper, so the reaper
can collect it between the kernel's decision to signal (`Ev::Signal`, `Ev::Stop`, `Ev::Disconnect`) and the `kill` by number
(the pump drain, the `kill` grace wait). Signalling it then would hit a group that is not the job's. So the numbers execd
holds are a kernel ledger (`job_kernel::Held`, keyed by the number and the spawn): a spawn inserts its group as soon as
the child exists; each reaper pass, under `REAPING` exclusive, frees every held number whose group no longer exists;
every send by number (`proc::signal_job`, `proc::kill_group`) checks `may_deliver` under `REAPING` shared, so the group
cannot be freed between the check and the `kill`. A refusal means the group is gone and nothing is left to signal
(J11-live: a group with a member is always held). `tests/os_model.rs` model-checks the real ledger against an OS actor
(about 500 states, under a second); its first version keyed the ledger by number only and the model found a stale decision
reaching a later job's group on the same number, hence the spawn in the key. Not covered: a host without the subreaper,
where init reaps orphans outside the exclusion; and the supervisor's end of a job whose number a foreign group now holds
(`job_gone` observes by number, so the end waits for that group; a delay, not a stray signal).

```sh
cargo test -p beyond-execd --test os_model                              # J11, J11-live
cargo test -p beyond-execd --features mut_signal_after_reap --test os_model the_mutation
```

### A restart of execd: the jobs ledger (R1-R5)

A job's processes outlive execd when it is killed or crashes; what died is the table that knew them. With
`EXECD_STATE_DIR` (`Options::state_dir`) set, execd keeps one typed value across its own restart, in two files
(`src/ledger.rs`): `execd-jobs.json`, the table's jobs that have a group and are not removed, each as the job kernel's
`State` plus its address, label and mark, and `marks` (each name's greatest run ever, kept after its rows are gone: LG2), and `execd-jobs.log`, one framed record per change of a job's life since that
file was written (spawn, the shell's exit, the end, `keep`, removal), never marker files. A change appends its record; the
log is folded into a new `execd-jobs.json` when it outgrows the table ("the ledger", under retention, has the cost and the
guarantees). A new execd reads both before it serves (`jobs::recover`) — the file, then the log's records over it, up to the
first that does not hold together — and asks the pure `job_kernel::recover(state, alive, now)` what each job becomes, where
`alive` is whether any process of the group or carrying the mark runs, and never true for a row another boot saved
(`alive_in_boot`, R3b: each row names the boot that wrote it, `/proc/sys/kernel/random/boot_id`; a cold boot ends every
process, and the group number may be an unrelated group's, so a different boot's row is `gone` whatever the OS says):

| saved                    | group | becomes                                                                        |
| ------------------------ | ----- | ------------------------------------------------------------------------------ |
| ended                    | any   | in the table exactly as it ended: code, signal and time (R1)                   |
| running or exited        | alive | adopted as saved, its group held for signals and watched until it empties (R2) |
| running                  | gone  | ended with the status its parent left (R6), else `-1` (`LOST_CODE`) (R3)       |
| exited                   | gone  | ended with the shell's saved code and signal (R3)                              |
| no group yet, or removed |       | not in the table (R4)                                                          |

A job's spool follows the table: every job `recover` brings back, running or restored ended (a job lost at a memory-loss wake,
`-1`, included), keeps it (`keeps_spool`; red under `mut_lost_job_drops_output`), so its output is read like any ended job's until
the retention drops it; only a dropped job's spool is swept (`Spool::retain`).
A job that comes back lost and whose row names no spool (a keyed start's claim, saved before the row that names one) may
have run and written, so its reader is told a gap of unknown size (`loses_unsaid`; red under `mut_claim_says_nothing_lost`).

A file that is there and **cannot be read** stops the start with an error: read as empty, every job it names would be killed as
nobody's and its output deleted. A file or a log that names another version also stops the start and changes nothing: another execd wrote it (a change of
either format changes its version). A file that does not parse is read as empty (logged at ERROR); a log of a file that is not the one there (a fold renamed its file and died
before its log) is dropped, which costs nothing because the file it names already holds those records.

**The job's parent outlives execd (R6).** With a ledger, execd does not start a job: it sends the output keeper the
spool's files and the whole spawn (program, arguments, environment, directory, its stdin and its `cgroup.procs`;
`src/kept.rs`) in one message, and the keeper makes the job's pipes, starts it, answers with the pid or the spawn's own
errno, and collects it. It writes the
shell's status to `<spool>/status` (aside and renamed) before it tells anyone, then sends it to the execd that started
the job. An execd that adopted the job asks the keeper first, which collects what has exited, and reads the file:
`job_kernel::adopted_status` takes the row's status, else that one (Verus; red under `mut_adopted_status_lost`). So a
job that lives through a restart ends with its own status, and `-1` is left for what nobody saw: the keeper ended (its
jobs run on, parentless, with their pipes closed), the machine did, or an execd without this started the job. A keeper
that does not answer at a start leaves the job adopted, not ended. The keeper is its descendants' subreaper, so a job's
orphans are collected as before; it tells execd when it collects one, which wakes what waits for a group to empty.
Without a ledger, execd starts its jobs itself. A terminal's parent is its own keeper, as before.

The keeper is started with execd's `PATH` and leaves it unnamed on a job that has the same one, so std spawns with
`posix_spawn` as execd would. A start's answer (release, `true`, unfenced, 12 alternating rounds of 300 starts on one
E2B VM, medians): p50 1.80 ms before and 1.84 after, p95 2.34 and 2.41.

R5: recovering what recovery returned changes nothing, so a restart during a restart is safe. Proven in Verus
(`execd-jobs`, `recover` and `lemma_recover_idempotent`), run by production, and driven through the real binary by
`tests/restart.rs`; five mutations (`mut_recover_drops_live`, `mut_recover_adopts_gone`, `mut_recover_trusts_other_boot`, `mut_recover_reends_ended`,
`mut_recover_forgets_shell_status`) are red in both. A held start no one kept dies with its client, whose connection went
with the old process: recovery sends it the same `Disconnect` any client leaving does.

**An accepted stop outlives execd (S2).** `Ev::Stop` marks the job (`stop_owed`), and `kill`, `wipe` and `DELETE` save the table
before they signal, waiting at most 250 ms for it (`STOP_SAVE_WAIT`): a hung disk never holds a stop back, and only then may
a restart forget one. A restart that adopts the group asks `Ev::Resume` and carries the stop out again: `SIGTERM`, the default grace,
`SIGKILL`. A removal the stop asked for is not saved. A stop that left no survivor is carried out (`Ev::Stopped`): nothing is owed.

A job a restart answered as lost (K9) has no group: a stop that removes and `DELETE` take it, as `remove` does, though no group
can be observed empty.

What does not survive: a `notify` target (the row says it was lost, above) and a job's open stdin (a pipe: a job that reads stdin sees EOF). A job's output does
(below): its ledger entry names its spool directory.

### What a machine crash keeps

A crash of execd loses nothing the kernel holds. A crash of the machine (power loss, a killed VM, a panic) keeps what was
`fsync`ed. This needs `EXECD_STATE_DIR` and the jobs directory on a disk: a ledger on tmpfs is gone with the memory.

| what                                             | kept after a machine crash                                                             |
| ------------------------------------------------ | -------------------------------------------------------------------------------------- |
| a keyed start's claim (K10)                      | always: synced before the start answers                                                |
| any other change of the table (start, end, keep, | within two syncs of its append (milliseconds on a healthy disk; as long as the disk    |
| removal, a name's mark)                          | takes on a slow one)                                                                   |
| an ended job's output (`out`, `err`, ring,       | all of it once the ledger says it ended: synced, with its directory entries, before    |
| `journal`, `times`)                              | that row is written. The end is announced first (below)                                |
| a running job's output                           | best effort: no periodic `fsync`, so what the kernel had not written back (seconds) is |
|                                                  | lost                                                                                   |

**The ledger's sync** is a thread of its own (`ledger.rs`): every append and fold asks for a pass, the request channel
holds one, so one pass runs and at most one is pending and any number of changes during a pass cost one more. A pass
`fdatasync`s the log, then `fsync`s the directory if a name in it changed (and, once, the directory's parent). No start
answers after it, and no lock is held across it.

**A job's end does not wait for the disk.** The supervisor announces the end (the kernel's `GroupEmpty` step:
`list`, streams, `kill`, callbacks) as soon as the last read of the spool is done. Then, in this order (`jobs::settle`):

1. the output is synced, off the runtime, on a sync turn of its own (`OUTPUT_SYNCS`, 8: never a disk writer's, so an
   `fsync` a disk hangs stops no start): every file with bytes, the spool's directories, then the directories that name
   the spool, up to eight `fsync`s at once so they share journal commits;
2. the ledger's row is written as ended.

Until step 2 the ledger keeps the job as **running, with the status its end was announced with** (`Entry::unended`,
`Job::unsynced`), so the log, which the kernel may write back at any moment, never holds an ended row ahead of its
output. So an end a caller has seen:

- survives a crash or restart of execd with its status and output: the next execd ends the job with the row's status
  (the page cache of this boot still holds the output), and syncs before saving it ended;
- can, after a **machine** crash before the row is durable, come back as ended `-1` (lost). The window is the output's
  sync and then the ledger's: the first is about 16 ms at p50 and 24 ms at p95 on a sandbox's disk (what waiting for it
  added to an end, n=150) and about 5 ms on an EC2 gp3 root volume, and as long as the disk takes on a slow one. It comes
  back with whatever of the output reached the disk. A start has the same window. A job whose shell had exited before its
  group did, and whose row already said so durably, comes back with the shell's status instead, its output best effort
  like a running job's.

Waiting for the sync before the announcement cost every job's end that much (p50 2.2 to 18.2 ms, p95 3.1 to 26.6 ms),
and the agent runs each foreground command as a held job. The sync holds the output's files (`Output::files`), not its
lock: reads go on, and a removal or the retention unlinks only after it. The retention leaves a job being synced.

**A job a restart finds over** (its processes died while no execd watched them, or the one that did died before its row
said ended) has output nothing vouches for. The server answers that it ended and syncs the output, but **no row
says it ended** (`persist::found_over_unvouched`): the dead execd may have seen a sync of it fail, and after a failed
`fsync` another one succeeds and writes nothing. So a machine crash later brings it back as lost (`-1`), whatever status
its row carried, with the output the sync could put down.

**Its end is told with its final offset (D1, D2).** Recovery reads no output file, to keep startup bounded. Where a keeper has not
answered, or says output is lost and no read has recorded it, or a file holds bytes past what was read, `withhold_end` puts the job in `Phase::Draining`: listed, read, attached to and
followed as not ended (no signal reaches it; a stop finds nothing to stop; a removal takes it). The task that finishes its output
then steps `Ev::Drained`, which tells the end, with the saved status and time, and owes the callback. The ledger's row is the
end itself throughout. With nothing unread the end is told at once. Then the output is synced.

**A failed sync is loud.** It is logged at error with a running count (`Handle::save_failures`). The ledger's is retried
by the one retry that retries a failed write ("A ledger write that fails is retried"): the next attempt rewrites the whole table,
never syncs the same pages again (Linux may drop what a failed `fsync` could not write), and the ledger is unsaved until
a pass over the rewrite succeeds. A pass that panics is a pass that failed, and a sync thread that is gone is said at
every change. An ended job's output is not retried, since execd has no other copy to write; the job still ends, and its
row never says ended (`persist::says_ended`), so a machine crash says it lost the job instead of answering its status
over output that is gone.

**A restart writes the table whole before it appends** (`persist::load_repair`): the log it read may have lost pages to a
sync that failed, which the execd that died had not yet answered with a rewrite, and what is appended behind them never
reaches the disk.

The order of save, retry, fold, sync and "ended only after its output is synced" is `execd_jobs::persist` (Verus, PS1 to
PS8). `tests/persist_model.rs` drives those functions through failed writes and syncs and deaths of execd and of the
machine, and checks that whatever a caller was told reaches the disk or is said lost.

`tests/ledger_durability.rs` records what each `fsync` made durable and rebuilds the disk from that alone before the next
execd starts (`sync.shadow`; a process kill keeps the page cache and shows nothing). Red under `mut_ledger_sync_skipped`,
`mut_end_before_output_synced`, `mut_end_waits_for_output_sync`, `mut_recover_drops_announced_status`,
`mut_recover_trusts_unsynced_status`, `mut_recover_vouches_found_over`, `mut_unvouched_output_ended`,
`mut_ledger_appends_after_restart`, `mut_output_sync_holds_disk_turn` and `mut_ledger_no_retry`.

### A job's output is kept in files; a shutdown leaves its groups (S1-S5)

**Output.** A job's stdout and stderr are two **pipes**; the job never holds the files its output is kept in. A file on fd 2
is truncated by `> /dev/stderr` (which opens what `/proc/self/fd/2` names afresh), and nothing could tell: the file refills to
the same length. The pipes' read ends are held by the **output keeper** (`src/pipes.rs`), which appends what it reads to the
spool's `out` and `err`, opened by execd with `O_APPEND`. Everything from those files onwards (tail, ring, journal, recovery) is
described below. `job_kernel::output_sink` decides where output lands (S1: a job's is `Spool`; S2: a command's is a pipe execd
reads, which ends with its client). A terminal is unchanged: its own keeper writes `out`.

**The output keeper.** execd's own binary re-exec'd (`--execd-run-as-helper keep-pipes`), one process for all of an execd's
jobs, started at the first job and again if it ends. It is in execd's cgroup, never a job's: `cgroup.kill`, `signal`, the
survivors a `kill` reports, `list` and the orphan sweep do not see it. A start passes it the spool directory, `out`, `err` and
the two read ends over `SOCK_SEQPACKET` (`SCM_RIGHTS`); the job gets the write ends, chowned to the `EXECD_RUN_AS` user so that
user can reopen them. (With a ledger the keeper makes the pipes and starts the job itself: "The job's parent outlives
execd".) It is single-threaded over `epoll`, holds 64 KiB of buffer for all jobs and costs no wakeups when idle.

- **End of a job.** A job ends by today's rule (its cgroup, or group and mark, is empty). Before the end is recorded execd asks
  the keeper (`C`), which reads what the pipes held at that moment (`FIONREAD`) into the files and answers. So the end is never
  seen before the last byte, and a process that left the job and still holds a pipe does not keep the job running: what it
  writes later is read and dropped, not `SIGPIPE`. `shell_exit` with a live group is preceded by the same read without the
  verdict (`S`).
- **Start.** The keeper answers each assignment before the job is spawned: one it cannot take (its descriptor limit) fails the
  start. A replacement for a keeper that ended starts off the runtime, one for all the starts that wait. It runs in a session of
  its own, so a signal to execd's process group does not reach it, and it logs with a write whose failure is ignored.
- **A restart never waits for the disk.** `S` is answered at once (`b`: held, not lost). Everything the server's start asks of
  old keepers shares one bound of 1 s; an ended job whose keeper has not answered is finished once the server serves, before
  its last read and sync. A journal that cannot be rewritten for want of room is kept as it is and rewritten later
  (`Journal::resume`; red under `mut_resume_needs_room`).
- **When it ends.** No execd connected (it stopped or restarted: the connection is closed) and every job it holds has its
  verdict. A job that outlives execd keeps its keeper; the next execd reaches it through the socket the job's ledger row
  names (`pipes`; in the spool base, peer uid checked), and starts its own keeper for new jobs. A job that ended meanwhile has
  its verdict in its spool: an empty file, `whole` or `lost` (no data, so the `fsync` of an ended job's output waits for
  nothing more).
- **Loss is said, never silent.** If the keeper dies, each job it held gets `SIGPIPE` at its next write, an ERROR names the job
  at once, and its output ends in a **gap** past what was read, as for any output execd could not read (`lost` in the ledger
  row; declared with the job's last read, or at the restart that finds the keeper gone). Its size is unknown: one byte.
  `keeper::output_lost` decides it (K9: no answer and no verdict is a loss).
- **Full disk.** The keeper holds the bytes the file refused and stops reading that pipe, so the job blocks at 64 KiB and goes
  on when there is room (before, its own `write` failed with `ENOSPC`). A job that ends while the disk still takes nothing
  waits 5 s, then ends with that gap.
- **Backpressure.** A job now waits when the keeper falls behind (a slow disk, or one busy core). One keeper serves every job,
  so a write to the spool that hangs holds them all; it is the same disk each job wrote to itself before.
- **What a job sees.** `isatty` is false, as before. `/dev/stdout`, `/dev/stderr` and `/proc/self/fd/N` open with `>`, `>>` or
  read-write and erase nothing. `lseek` and `pwrite` on fd 1 fail with `ESPIPE`, as for a one-shot.
- **Order.** Each stream is in order and labelled; how the two interleave is approximate, as it was with two files.
- **Upgrade in place.** A job started by an execd without pipes has no keeper in its row: its stdout is the spool file, the tail
  reads it as before and no keeper is asked. No separate read path exists; the case lasts until the last such job is removed.
- **Embedding.** The keeper is a process when the binary can be re-exec'd (the host called `helper_main`, or set
  `Options::helper_exe`). A host with neither and no `state_dir` runs the same loop on a thread: its jobs could not be adopted
  after it anyway. With a `state_dir` and neither, a job's start fails (500).

Decisions are `execd_jobs::keeper::pstep` (K6 to K8) and `output_lost` (K9), proven in Verus and run by `tests/keeper_model.rs`;
`tests/job_pipes.rs` drives the binary.

The files are always under the jobs directory (`EXECD_JOBS_DIR`, a disk), never the state directory (S7: `job_kernel::spool_root`,
which `spool_base` calls: with a ledger the stable directory, else the server's own, and there is no variant for the state directory). With `EXECD_STATE_DIR` they are in `<jobs>/execd-spool-<tag>/<mark>/` (`<tag>` hashes the state directory's path, so two ledgers in one jobs directory never clean up each other; `0700`, files `0600`, `O_EXCL`,
`O_NOFOLLOW`), a directory no execd removes when it stops, which survives the process: the ledger names each job's spool by its
path, so a restart finds it there. That name does not match `execd-jobs-<uid>-<pid>-<random>`, so the stale-directory cleanup at
start never reads it. Without a state directory they are in this execd's own `execd-jobs-...` directory and die with it, as the
jobs' ledger would not have kept them anyway. The state directory holds the ledger and nothing else: in a sandbox it is a tmpfs,
where 8 MiB per job would be RAM and part of every memory snapshot. The spool's directory goes when the job is removed, and at a
restart for every spool no recovered job names (`Spool::retain` over `<jobs>/execd-spool-<tag>`).

**The stable directory is a trust boundary.** Its name is predictable and the jobs directory is shared (`/var/tmp` is world-writable), while execd (root) deletes inside it. `JobsDir::open` makes it non-recursively with mode `0700` and, every start, `lstat`s it: a real directory (never a link), owned by execd's uid, mode `0700`; anything else is refused and execd does not start (fail closed, logged). The directory is opened once (`O_DIRECTORY|O_NOFOLLOW`) and checked with `fstat` on the descriptor, and that descriptor is the only handle used afterwards: `Spool::create` makes a job's directory and files with `mkdirat` and `openat(O_NOFOLLOW|O_CREAT|O_EXCL)`, `Spool::at` and `Spool::retain` open and remove by name relative to it, and the opens that remain path-based (the tail, the journal, the ring) go through `/proc/self/fd/<n>` of the job's own held directory. A link swapped in at the stable directory's name after start is never followed (`a_link_swapped_in_after_start_is_not_followed`). The ledger still records the real name. A process that plants a link or a directory there gets a refusal, and nothing outside is touched.

**The tail.** One task per job reads each file from its own offset into the job's ring (offsets, stderr labels and retention
are still `crates/execd-ring`'s, R1-R6), a buffer from each file in turn, and does all of it (reads, chunk and journal writes, punching) on a thread off the runtime (`proc::off_runtime`), 16 rounds per batch, so a slow disk stalls that job's tail and no connection (one exception, below: a hot lane for a job with a reader attached). The tail never slows the job: the keeper writes to disk, never to the tail, so a tail that falls behind lets the file grow, one batch in flight per job. A file gives
no readiness, so one `inotify` instance per server (`tail::Hub`) wakes the job's tail on `IN_MODIFY`: a write reaches the ring
as soon as it reached it through a pipe, with no polling. The task always reads to the end before it waits, so a lost or doubled
wake costs nothing, and a queue overflow wakes every tail. Bytes read are returned to the filesystem in 64 KiB steps
(`FALLOC_FL_PUNCH_HOLE`), so between batches a spool holds what execd has not read plus under 64 KiB per stream.
**Both punches are once a batch** (the spool's read prefix, and the pack's evicted strides): a punch writes its
range to disk first (ext4), so one a piece made one disk write of 64 KiB, waited for, per 64 KiB of output. During
a batch up to what it read stays held (2 MiB of spool, as much of pack), and every batch holds a `DISK_WRITERS` turn
(a hot lane's permit is one, and the batch run on the runtime when no thread can be made keeps its caller's), so all
jobs together hold back at most 8 × 4 MiB = 32 MiB, under `RECLAIM_ROOM`. With under `RECLAIM_ROOM` (128 MiB) free,
or none known, each piece is punched as it goes, so a chunk is never refused for room a punch would have made
(`tail::reclaim_now`, TR7, TR8). A crash mid-batch leaves evicted strides unpunched; recovery cuts the ring to the
journal's end, then applies retention and punches (`Ring::settle`), in that order, so nothing is punched above the cut.
**A chunk the disk will not give back is not a gap.** A `read` or a stream answers every byte before it; one that starts
at it is refused (`read`, `/output`: `500`, `attach`: a last frame) with `cannot read the output`, and the caller asks again
from the offset it reached (`tests/faults.rs`). A `read` that finds no byte below the end with no error (a short or
missing file) is refused the same way; a stream tells those bytes as a gap.
**A read that fails is not the end of the file.** The offset stays, the failure is logged with the job's mark, and the read is
tried again (20 ms, doubling to 1 s) for as long as the job lives: the bytes are in the file. Once the job has ended, after
`READ_TRIES` (8, about 1.3 s) failures the rest is declared lost (`execd_jobs::tail`, TR4 to TR6): the output ends that many
bytes past what was read (the file's length less the offset; 1 when even that cannot be asked), a read, a stream and `logs`
answer it as a **gap**, an ERROR names the job, and the ledger row keeps the count (`lost`) so a restart does not answer a
complete output. A batch that panics is the same loss. So is a recovered job whose named spool cannot be opened. Red under
`mut_read_error_is_eof` (`tests/silent.rs`).

A job needs no settle of its pipes (read until they close, go quiet 100 ms, or one pipe's worth of late bytes): when the shell
exits or the group empties, the keeper is asked for what they hold, then execd reads the files to their ends. A restarted execd opens a recovered job's files and reads from the
exact byte it stopped at (X1-X3, below), so what the job wrote while execd was down, on each stream and labelled, is read back.

**A job's output has its own lock, and no I/O happens under a cell's** (`jobs/output.rs`). The ring, the time index, the journal and the spool
are one `Output` behind an async mutex. The job's cell keeps only memory: the kernel state, the streams, and the output's `out_base` and `out_end` as
last published. **Lock order: map, then cell; output, then cell; a cell's lock is a leaf** (nothing holding a cell or the map takes an output).
The runtime thread only ever _awaits_ an output lock; only a thread of its own blocks on it (`output::try_thread`). Where no
thread can be made (a process at its limit) the runtime does the work itself so that a job can still end, with the lock awaited
first and the tail's only tried: it never blocks on a lock a waiting reader needs the runtime to release. This matters because the one runtime
thread takes every cell's lock (`Jobs::alive`, `list`): a write that never returned under a cell would stop the whole server.

- The tail takes the output, asks the kernel's `Push` of the cell, lets the cell go, writes times, ring and journal, then publishes `out_base` and
  `out_end` to the cell. Publishing comes after the journal, so no client learns of a byte a restart could put at another offset, and a published
  `out_end` always has its bytes behind it.
- `read`, a stream and `logs` answer from the cell alone when there are no bytes to send. Otherwise they await the output and look at the cell
  again (under the output's lock its numbers are the ring's). Bytes in the unfinished chunk are copied on the runtime; a window with bytes on
  disk is read on a thread of execd's own that is kept for the next read (`src/reads.rs`), and a stream reads up to 512 KiB a hop
  (`READ_AHEAD`) and cuts its frames from that: a hop a 64 KiB frame cost `attach` a third of its rate. The thread is kept because one
  made for each piece waits for its first turn on a busy CPU, some milliseconds each time, where one that was asleep runs at once: a
  search over 8 MiB beside a program that uses the CPU took 1.5 s for 40 ms of work, and takes 45 ms. A read the disk never answers
  cannot be cancelled. It keeps its thread, one of 64 places and its job's output lock until the disk does, so a job has at most one
  such read, and a stream of that job keeps sending heartbeats while it waits. It takes nothing of the runtime's blocking pool (the
  archive, the journal and the listener), and no stop or restart waits for it. With every place taken, a read fails after 5 s as one
  the disk refused does, and nothing is moved past. A caller that leaves while its read waits never has it begun. Where no thread can
  be made, a read takes a kept one when it is free, and with none it fails the same way: it is never made on the runtime, which a
  disk that hangs would hang (`tests/reads.rs`, `tests/logs_search.rs`; `mut_read_thread_per_piece`,
  `mut_read_on_runtime_pool`, `mut_read_no_place_bound`).
- A removal and the retention mark the cell (`removed`, `tombstoned` with `out_base = out_end`) and delete the files on a thread, under the output's
  lock. A removal's answer waits for that; a handler dropped meanwhile does not stop it, and it counts as work in flight (RT5).

**The sync of an ended job's output** (`jobs::sync_output`, `durable.rs`) holds that output's files (`Output::files`), no
output's or cell's lock, on a thread of its own, after its sync turn is taken. A removal and the retention take the files
before they unlink, so neither takes them from under the sync (`a_removal_waits_for_an_output_sync_in_flight`, red under
`mut_output_sync_unlocked`); reads do not wait for it. With no thread to sync on it is a failed sync (logged, counted),
never an `fsync` on the runtime.

`tests/faults.rs` holds one job's journal write, chunk write and chunk read and is served `list`, another job's `read` and `/livez`
(`a_stuck_journal_write_does_not_stall_list_or_another_jobs_read`, `..._chunk_write_...`, `..._chunk_read_...`, the last red under
`mut_ring_read_inline`).

Measured (release builds, one 8-CPU builder, both sides alternating, medians of 5 rounds of `benches/jobs_io.py` and
`benches/jobs_first_byte.py`): write to an attached client p50/p95 0.49/0.68 ms before and 0.46/0.72 after; `read` of 8 MiB 232 and
229 MB/s; `true` while 16 jobs write flat out p99 1.04 and 1.01 ms. `attach` from the oldest offset is slower, 1,240 to 1,090 MB/s
(-12%): the bytes on disk are now read on another thread and cross to the runtime's core. The live path adds no copy and no
allocation a piece; a stream catching up holds one read of up to 512 KiB.

**Resuming at an offset (X1-X3).** Each ledger entry names its job's spool directory (`spool`), and in it, beside the two files,
are the ring's chunks (`ring/chunks`, one file: see "One file a job's chunks" below) and `journal`: the cursors of `out` and `err` at its start, then every piece execd consumed
and has not yet written to a chunk, in the order it ring-ed it, with its stream. It is appended before the bytes read are returned
to the filesystem and replaced (written aside, renamed) whenever the ring flushes a chunk, so it never holds more than the
unfinished chunk and a byte is always in a spool file or the journal. A batch holds the job's **output** lock from before the kernel's `Push`
through the journal write, and a removal marks the job (`let_go`) and then deletes its directory under that lock (`output::delete`), so no journal
write runs against a directory being removed: a write that did could re-create `journal` after `remove_dir_all` had listed it and leave the
directory behind (`a_removal_waits_for_the_journal_write_of_a_batch_in_flight`).

**A journal write that fails** (a full disk, a short write) leaves the file with a fragment or without pieces. The next record rewrites it whole
(written aside, renamed) before anything is appended to it again, and until a write succeeds the tail returns none of the spool's bytes to the
filesystem, so what the journal does not hold is still in `out` and `err`: a crash then recovers the exact bytes, or, where chunks outran the
journal, restarts from the files with the logged gap below (`tests/restart.rs`; red under `mut_journal_appends_behind_fragment` and
`mut_journal_punches_while_broken`). Logged once a job.

A restarted execd takes the chunks, then replays the
journal, then reads each file from `execd_jobs::resume`: each stream resumes at its cursor plus its journalled bytes (X1), and the
ring ends at the bytes consumed, `out + err` (X2), so a client's offset names the same byte before and after the restart, with
the same stderr labels, and `read` at that offset answers the next byte with no gap. A journalled byte a chunk already holds is
skipped (`replay_skip`, X3), so none is served twice; a crash between the journal's record of a chunk and its replacement
is that case. A crash between a chunk's write and the journal's record leaves chunks ahead of the journal: they are cut back to
its first byte (`chunks_kept`, X5; `Ring::cut`), the journal rebuilds what it holds, and the files, which give back only
what the journal holds, give the rest again. Nothing past the journal's end was told to a client, so no offset moves and
there is no gap (`mut_chunks_past_journal_kept`).
With no journal, or one that disagrees with the chunks (`restart_cold`), the ring starts empty at the first chunk boundary past
every offset the last one can have told (`cold_base`, X4) and the files are read from what they still hold: every reader is
told one gap, bytes may repeat after it, and no offset goes back. The ring's offsets are then ahead of the file cursors by a
`skew`, 8 bytes beside the journal, which `rebuild` adds and the next cold restart counts. Where the files replay the last ring
exactly (nothing punched, one stream only, no skew) offsets stay where they were and there is no gap. A time index that cannot
be read or written back never costs output: it is removed and the job's times are lost (LG21). Logged. Proven in Verus (`resume`, `replay_skip`; `mut_resume_cursor_lags`, `mut_resume_end_drops_journal`,
`mut_resume_replays_chunked` are red); `tests/restart.rs` drives a crash mid-write and compares the answer before and after.

**A pack that cannot be opened for writing at a restart is still recovered**, read through a read-only open, and the next
chunk opens it again. Recovering nothing would start the output over and delete what the pack holds
(`tests/restart.rs`).

**After a power cut a file can have a hole where the next read starts.** The punch of what was read is metadata and can
reach the disk when the journal appends that allowed it did not. A row saved by another boot whose `out` or `err` has a hole
there is not read further: the ring keeps what the chunks and journal give back, and the output ends in a gap of the bytes
the files hold past that point (`Tail::holed`; `tests/restart.rs`). No offset moves. On the same boot the page cache holds
every append, so nothing is checked.

A job's ring chunks therefore live in its spool (`<jobs>/execd-spool-<tag>/<mark>/ring/chunks` with a ledger), and the disk under it is a
dependency: a job needs room to start (`507` when the disk is full, `500` for any other reason its spool cannot be made), and a job writing to a full disk blocks (above).

**One file a job's chunks (`ring/chunks`).** A chunk file a 64 KiB means one inode per 64 KiB of output, and a create plus a close per chunk and an open plus a close per chunk read: 129 names for an 8 MiB job, and a chunk's creation measured at 36-45 us on this host, more than the 7 us it takes to copy the bytes into it (`reports/CAPY-13.md` in the crew's drive counts it). So a job's chunks are one file, at a stride of 72 KiB: chunk _k_'s bytes at `k * 72 KiB` and its 8 KiB of bits at `+ 64 KiB`. A chunk's offset is arithmetic on its index, never a table and never anything a client sends (`ring.rs`, `slot`), and:

- **A chunk's bytes go down first and its bits after them, so the file's length is the record of which chunks are whole.** Chunk _k_ is whole when the length reaches the end of its payload (bits or not); a length that stops inside a payload is a chunk the crash cut short, and it is not counted — its offsets read back as the gap they are, never as zeros. A crash between a chunk's bytes and its bits is the window a chunk file and its sidecar have today: the bytes are there and the labels are missing, which reads as stdout. A chunk the disk refuses takes the file back to where the ring's window starts (`set_len`), so no half-written stride survives it.
- **Eviction is a punch**, of all the strides a batch evicted at once. `FALLOC_FL_PUNCH_HOLE` of the chunk's stride frees its blocks and leaves its length, which is the stream's byte count. A hole reads as zeros, so **recovery takes the base from the file's first data byte** (`lseek(SEEK_DATA)`, rounded up to a stride), never from the length alone: a chunk the ring no longer holds is never served as data that never existed. The ring holds one descriptor for it while it writes (so a flush is one `pwrite`, not a create and a close) and drops it when the job ends, so an ended job holds none and a `read` opens the file once, not once a chunk (`Ring::close_pack`).
- **The capability is probed once.** Its eviction is a punch, so on a filesystem without `FALLOC_FL_PUNCH_HOLE` (NFS, SMB, some FUSE) the pack would grow with the job's whole output. `spool::punch_hole_supported` asks the jobs directory's filesystem once — a two-page scratch file, one page punched, removed — and remembers the answer per directory; where it says no, the ring writes one file a chunk (and its `.e`), exactly the layout this build had before, with an `unlink` for eviction, and execd logs why at start. There is no flag to ask for the fallback: it is the filesystem's answer, not an operator's.
- **How each chunk ends is recorded (`ring/chunks.ends`).** One version byte, then two bytes per chunk index (stdout's and stderr's last-byte kind: none, newline, other; `0` is not recorded), one `pwrite` a chunk, never punched. A recovered ring reads it: the chunks held get their endings back and the evicted bytes end as the nearest earlier chunk with a byte of the stream says, so a line at the base is served and a `gap` counts exactly the evicted bytes after a restart too (LOG5; `gap_cuts` decides, the record is only its input). A chunk with no record (a crash between its bytes and its record, a refused write, or the walk running into one) ends mid-line, the old answer. A ring directory an older build wrote has no such file: it recovers with the old behaviour (a fragment-or-line at the base is skipped to the next newline) and logs it. `mut_ring_recovers_blind` (the record not read) turns the ring's `a_recovered_ring_knows_whether_its_base_is_a_line_start` and `job_logs_op`'s `a_line_at_the_ring_edge_is_served_after_a_restart_too` red.
- **A restart reads what is on disk, whatever this build prefers.** A `ring/chunks` file is the pack; a run of `%010x` files is the per-chunk layout, which a job that spanned an upgrade keeps for its life. Either way the journal's first byte (`floor`) is where the ring has to reach: a pack that stops short of it lost a chunk the journal had advanced past (a machine crash can order the journal's rename before the chunk's bytes; a process crash cannot), and everything before the journal's byte is the gap it was before the crash — the same gap a per-chunk file cut short leaves.

Measured on this host, one 8 MiB job (`head -c 8388608 /dev/zero`, 128 chunks, `strace -f -y -ff`): 4 names in the spool instead of 129, 11.2 execd syscalls per 64 KiB instead of 13.2, and a chunk's 8 KiB of labels no longer a file each. `tests/pack.rs` holds it: one file for 8 MiB, the punchless fallback (a fault seam, since an NFS mount is not available here) across a restart, the torn stride rebuilt from the journal, a pack the journal had outrun declared as a gap with no zeros served, `read` and `attach` answering the same bytes, and the stride keeping every chunk's bytes and labels its own. `ring.rs` runs its differential test over both layouts, checks that no held chunk sits on a hole, and recovers a ring directory an older build wrote — served as it is and continued as it is, so a job that spans the upgrade keeps the layout it started with. The mutations, each red: `mut_pack_keeps_short_tail` (a torn stride counted as a chunk: the torn test and the ring's own go red), `mut_pack_ignores_punch_probe` (the pack used where the filesystem cannot punch: the fallback test goes red), `mut_pack_stride_overlap` (the bits where the next chunk's bytes go: the stride test goes red), `mut_pack_ignores_journal_floor` (a pack that stops short of the journal's first byte kept as it is, its chunk served as zeros: the journal-outran test and the ring's own go red).

### A job's name, run, retention and time index (LG1-LG9, ADR 0005)

A job's output is the log store (ADR 0005, L1): what a reader of several jobs needs from execd besides the bytes is a
name to filter by, a time for each read, a cursor that resumes exactly, and one order for lines of many jobs. The
decisions are `execd_jobs::logs` (Verus, no bound; each property has a `mut_*` that is red in the proof and in
`crates/execd-jobs/tests/logs.rs`), and `jobs.rs`, `times.rs` and `ledger.rs` call them.

**Name and run (LG1, LG2).** `start` takes an optional `name`: the grammar of an `id` (1 to 64 of `[0-9a-z_-]`, else
`400`). It is unique among the scope's jobs that have not ended: a start of a name another job holds is `409` and runs
nothing. The check is made with the id's own, under the table's lock, so two starts of a name cannot both be admitted.
`run` is one more than the name's **high-water mark** in the scope: the greatest run ever issued for it (1 for the
first), so a start of a name whose last run ended is the next run, and a `(scope, name, run)` is never issued twice. A
reader of the log tells one run from another by it, so the mark is never lowered: not by a client's `remove` or `wipe`, not by the retention reaping an entry (the
take, `Map::take`, calls `mark_take`, which returns the mark it was given), not by a restart or a stop. It is
`Map::marks` in memory (`Map::insert` raises it with `mark_raise`) and `marks` in `execd-jobs.json` (`ledger.rs`;
a record's row carries its run, so replaying a `Put` raises it, and a fold writes the marks whole). `jobs::recover`
seeds `Map::marks` from `Ledger::marks`, which `mark_restore` makes at least the saved mark and at least the runs of the
rows the files hold. It lives where the job table's durable state lives, so it survives every event the table does
(`SIGHUP`, a crash, `SIGTERM`). Without `EXECD_STATE_DIR` no ledger exists, nothing of the table survives a restart, and a
restart begins at run 1. The mark is one number per `(scope, name)` ever used, and is not bounded by the table; a
bound that keeps uniqueness is a per-scope floor (raise it to the evicted mark, start unknown names above it), not
done. `name` and `run` are in the ledger, so a restart puts a running job's name back (still held) and the next start
is the next run (`tests/job_logs.rs`: `a_removed_name_continues_its_runs`, `a_swept_name_continues_its_runs`,
`a_restart_of_execd_does_not_forget_a_removed_name`; `tests/job_logs_op.rs`: a cursor of a removed run never continues
into the next). `label` is not this: it is a free-form note `list` echoes, not unique, not validated; it is kept
as it was.

**What a crash can lose (LG2).** The mark rides the ledger's ordinary persistence: a saved row's run raises it, and a
fold writes it whole (an atomic write and rename, no per-start fsync). A named start claims nothing before its spawn, so
a run whose row was never saved (execd or the host dying between the spawn and the group's save) can be issued again by
the restart, as can the runs of a ledger that cannot be read. The only visible effect is that a "run N" label repeats
after such a crash: a cursor is keyed by the job's spool mark and never continues into another run, and the rows differ
by id. A saved row is durable only once synced ("What a machine crash keeps"). Where the ledger lives on tmpfs, a loss of memory loses the marks with the rows; on disk they survive.

**Retention (LG3, L10).** `start` takes `retain_bytes`, the bytes of output this job's ring keeps, from the server's
retention (`job_output_retention`, 8 MiB: the floor) to the ended-jobs byte budget (`EXECD_JOBS_ENDED_BYTES`, 256 MiB;
1 GiB when the budget is off), else `400` (`retain_admit`); above 8 MiB it must also fit beside the running jobs, else
`409` ("Running jobs: one total"). It is in the ledger, so a restart rebuilds the ring at the
same size. The last run of a name (`Job::last`: the greatest run of the name in the table, set under the table's lock at
a start and at recovery) is kept until the next run: `decide` gives it no output deadline, no entry deadline and no
count reaping (and `next_wake` no deadline to wake for), so its logs outlive the ordinary 15 minutes and a restarted
server's last logs are there to read. The byte budget still takes it, oldest first, as a tombstone: the budget is the
bound, and an ended name's entry stays (it is what the next run counts from). The run before stops being the last only
once the later run has really started (`demoted_by`, called after the spawn and at recovery, never at admission): a start
that fails after admission (spawn error, full disk, spool failure) removes its own entry and leaves the run before it the
last, its output protected. The start of a later run then wakes the retention, which treats the run before as any ended
job. The last runs are bounded in every configuration: with the ended-jobs budget set they are ended jobs inside it; with
it off (`0`) they may hold `LAST_RUNS_BYTES_MAX` between them (1 GiB, the most one job may ask for, so one always fits),
past which the sweep tombstones the oldest last run first (`Why::LastBytes`, logged at warn).

The scope's names are indexed (`Map::names`: scope, name, the runs the table holds), in the same mutex as the table and
changed only through `Map::insert` and `Map::take`, so a start's admission, its name decision and its insert are one
critical section, and a named start reads the name's runs, not the table.

**The time index (LG4-LG6).** For every read the tail makes into a job's ring, `times.rs` records (ring offset of the
first byte, unix ns): a line's time is the entry with the greatest offset at or below its first byte, so it is the time of
the read that delivered that byte. The record is a 16-byte append to `times` in the job's spool, in the same batch,
under the same output lock, as the journal's piece, and before it: the order is index, ring, journal, so every byte
on disk anywhere has its entry on disk or is covered by the one before it. There is no fsync and no second write path:
a read within a millisecond (`INDEX_GAP_NS`) of the last indexed one shares its record, and a line's time, the time
execd read it, is early by less than that. Once the index holds 65,536 records (`INDEX_DENSE`, 1 MiB) a read takes one
only if 64 bytes (`INDEX_BYTES`) have been read since the last or a second (`INDEX_WAIT_NS`) has passed, so a time can
then be early by under a second; eviction brings the count, and the precision, back. So the index of a ring of `R`
bytes holds at most `65,536 + (R + 64 KiB) / 64` records, and one for each second it spans in which under 64 bytes were
read: for the 8 MiB ring 197,632 records, 3.02 MiB; for a larger `retain_bytes`, 1 MiB + (`R` + 64 KiB) / 4. The vector
may have reserved up to twice that, and the file holds up to twice the records before it is folded. In memory it
is a sorted `Vec` bounded by the ring's window: when the ring evicts, `trim` drops all but the entry that covers the new
base (`index_cover`), and the file is folded (written aside, renamed) when it holds more than twice the index and 256
records.

The index is synced only with an ended job's output ("What a machine crash keeps"), so after a machine crash mid-job (power loss or a kernel panic, not a crash of execd, which loses
nothing the kernel holds) the file may be missing its newest records, or hold records for bytes the ring's or journal's
files did not keep. `index_load` takes the file through the sorted rule and cuts it at the ring's end, so what survives
is always sorted and never past the bytes; the cost is that a line whose own record was lost takes the time of the
nearest earlier surviving entry (its time is early, never later than the true one, and its order among the job's lines
is unchanged). That is acceptable: a running job's output has no fsync either, so a machine crash already loses a tail of
the log, and the time is a display and merge key accurate to the read, not a record of truth; an fsync per record would
add a disk flush to every millisecond of output, the hottest path, for a value the lost bytes make moot.

It survives a restart as the ring does (X1-X3): `rebuild` loads the file after the ring and journal are back, takes it
through `index_load` cut at the ring's end (an entry for a read whose bytes were not recovered is dropped, and the read
that returns them indexes it again; a torn record, a repeated one or a clock that stepped back cannot unsort it), and
writes the result back so what is appended next is in order with it. A job restarted without a journal (`restart_cold`)
starts an empty index at its empty ring. A file that cannot be written back (a full disk) is removed: the lines keep
their times until the next restart, and the job is one with lost times. No failure of the index drops output. A job whose output the retention dropped drops its index with the spool.
Proven in Verus (`index_push`, `index_load`, `index_cover`): the index is sorted, offsets strictly increasing and times
never decreasing, for every input and after any number of restarts; a read a millisecond on is never dropped while the
index is under `INDEX_DENSE` records, nor one with 64 new bytes or a second on after (LG4-live); and a restart keeps
every record of a sorted file (LG5-live). A write the disk refuses is logged once and stops the file (an append after a short write would
misalign every record after it); the in-memory index goes on, and a restart reads the records that landed.

**Cursor, order and tail (LG7-LG9, LG13-LG20).** `cursor_resume(at, base, end)` is where a read that names an offset
starts: its own byte when the ring holds it, a gap of exactly `base - at` bytes then `base` when it does not, a refusal
only for an offset past the end. Every entry of a read has a key `(time, run, place, rank)`, and `merge_lt` is the one
order. A cursor says "every entry up to this key was given" (`given`, `mark_advance`) and names only the runs that differ
(`may_omit`, `cursor_lists`): `lemma_omitted_run_resumes_exactly` is why a run left out resumes exactly, and
`lemma_cursor_bounded` why the cursor is bounded by the runs still open. A run is known to a cursor by the stamp it was
born with (`log_stamp`: never shared, never earlier than an earlier one), taken under the table's lock as it is inserted,
so a reader that has seen a stamp has seen every run born before it.

| property                                                                                                                                                                                                                                              | `execd_jobs::logs`                                      | red under                                                                                                                                           |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| LG1 a bad name is `400`, a held one `409`                                                                                                                                                                                                             | `name_start`                                            | `mut_name_bad_accepted`, `mut_name_held_admitted`                                                                                                   |
| LG2 the run is exactly one more than the name's high-water mark, so a `(scope, name, run)` is never issued twice; the mark only rises: an issued run raises it, a take (remove, sweep) and a restart never lower it; a free name always starts (live) | `name_start`, `mark_raise`, `mark_take`, `mark_restore` | `mut_name_run_reused`, `mut_mark_take_lowers`, `mut_mark_restart_forgets`                                                                           |
| LG3 `retain_bytes` is from the floor to the budget, and every such value is taken (live)                                                                                                                                                              | `retain_admit`                                          | `mut_retain_below_floor`, `mut_retain_over_cap`                                                                                                     |
| LG10 a run stops being its name's last exactly when a later run has started                                                                                                                                                                           | `demoted_by`                                            | `mut_last_demoted_unstarted`                                                                                                                        |
| LG4 the index is sorted and bounded; a read is taken (live)                                                                                                                                                                                           | `index_push`                                            | `mut_index_offsets_not_strict`, `mut_index_time_may_decrease`, `mut_index_every_gap`, `mut_index_sparse_from_start`, `mut_index_forgets_the_second` |
| LG5 a restart's index is sorted, ends before the ring's end, and loses no record                                                                                                                                                                      | `index_load`                                            | `mut_index_load_keeps_past_end`, `mut_index_load_thins`                                                                                             |
| LG6 trimming keeps the entry that covers the ring's base                                                                                                                                                                                              | `index_cover`                                           | `mut_index_cover_overdrops`                                                                                                                         |
| LG7 a cursor resumes exactly, or says exactly what was lost; none at or below the end is refused (live)                                                                                                                                               | `cursor_resume`                                         | `mut_cursor_duplicates`, `mut_cursor_skips_silently`, `mut_cursor_gap_off_by_one`                                                                   |
| LG11 a line that begins at the ring's first byte is served and a cut fragment never is: a read skips to a newline exactly when bytes were evicted and the first byte held begins no line (live)                                                       | `gap_cuts`                                              | `mut_gap_drops_line_at_base`, `mut_gap_serves_fragment`                                                                                             |
| LG8 the order over (time, run, place, rank) is a strict total order                                                                                                                                                                                   | `merge_lt`, `lemma_key_order`                           | `mut_merge_time_descending`, `mut_merge_ignores_run`                                                                                                |
| LG12 a tail keeps the newest `n` lines that fit in 1 MiB as written (live: all of fewer)                                                                                                                                                              | `tail_holds`                                            | `mut_tail_keeps_one_more`, `mut_tail_keeps_one_less`, `mut_tail_ignores_bytes`                                                                      |
| LG13 a run's stamp is never at or before an earlier one                                                                                                                                                                                               | `log_stamp`                                             | `mut_log_stamp_follows_clock`                                                                                                                       |
| LG14 no line is timed before its run was born                                                                                                                                                                                                         | `item_time`                                             | `mut_item_time_before_start`                                                                                                                        |
| LG15 the mark says which entries were given and never goes back                                                                                                                                                                                       | `given`, `mark_advance`                                 | `mut_mark_follows_last`                                                                                                                             |
| LG16 a run left out of a cursor resumes exactly                                                                                                                                                                                                       | `may_omit`                                              | `mut_cursor_omits_unsealed`, `mut_cursor_omits_pending`                                                                                             |
| LG43 the mark covers only what every run is past, and a run resumed by it holds nothing at or before it                                                                                                                                               | `judged_mark`, `to_come`, `after_read`                  | `mut_mark_passes_the_unread`, `mut_logs_names_a_skipped_run`                                                                                        |
| LG17 a cursor names the open runs, and finished part-read ones only while its text stays under 2,048 characters                                                                                                                                       | `cursor_lists`, `lemma_cursor_bounded`                  | `mut_cursor_lists_done`, `mut_cursor_hints_unbounded`                                                                                               |
| LG18 a tail reads every run that could hold one of its lines                                                                                                                                                                                          | `tail_reads`                                            | `mut_tail_stops_when_full`                                                                                                                          |
| LG19 a full tail reads on from exactly its oldest line                                                                                                                                                                                                | `tail_start`                                            | `mut_tail_start_past_oldest`                                                                                                                        |
| LG21 a run whose time index was refused is never resumed by time                                                                                                                                                                                      | `by_mark`, `may_omit`                                   | `mut_cursor_trusts_lost_times`                                                                                                                      |
| LG20 a read holds the output of at most `LOADED_MAX` runs                                                                                                                                                                                             | `over_budget`                                           | `mut_read_holds_every_run`                                                                                                                          |
| LG22 a page back and the read from where it began share no entry and miss none                                                                                                                                                                        | `page_ceil`, `tail_start`                               | `mut_page_loses_the_gap`                                                                                                                            |
| LG23 a page says there is an older one exactly when there is (live)                                                                                                                                                                                   | `older_page`                                            | `mut_page_older_when_full`, `mut_page_never_older`                                                                                                  |
| LG24 `since` is in a range and `until` is not                                                                                                                                                                                                         | `time_floor`, `time_ceil`, `in_span`                    | `mut_since_excludes_its_time`, `mut_until_includes_its_time`, `mut_span_ignores_ceil`                                                               |
| LG25 a read since a time begins at or before the first byte of it                                                                                                                                                                                     | `index_from`                                            | `mut_since_jumps_too_far`                                                                                                                           |
| LG26 a run gone before its end was given is announced                                                                                                                                                                                                 | `vanished_owes`                                         | `mut_vanished_run_silent`                                                                                                                           |
| LG27 a reader past a run's end is told of a gap only when bytes were dropped                                                                                                                                                                          | `rewind_owes`                                           | `mut_rewind_always_gaps`                                                                                                                            |
| LG28 a page back gives no line the first answer left to its cursor                                                                                                                                                                                    | `page_holds`, `page_cuts`                               | `mut_page_takes_open_line`, `mut_page_forgets_open_line`                                                                                            |
| LG29 an answer that says more comes with a later cursor (live: past its budget and later, it stops)                                                                                                                                                   | `search_stops`                                          | `mut_search_stops_unprogressed`, `mut_search_never_stops`                                                                                           |
| LG30 every answer ended early says `more`                                                                                                                                                                                                             | `answer_more`                                           | `mut_search_stop_not_more`                                                                                                                          |
| LG31 context gives exactly the lines within N of a match, each once                                                                                                                                                                                   | `context_step`                                          | `mut_context_after_one_more`, `mut_context_drops_after`                                                                                             |
| LG32 held lines are the newest N that fit in 256 KiB                                                                                                                                                                                                  | `context_keeps`                                         | `mut_context_keeps_one_less`, `mut_context_ignores_bytes`                                                                                           |
| LG34 after a tail a new match brings every line before it; else each line goes by what was given                                                                                                                                                      | `window_owes`                                           | `mut_context_lead_by_own_place`                                                                                                                     |
| LG39 the rest of a cut line is read once, and a cursor keeps that it was met                                                                                                                                                                          | `fragment_resume`                                       | `mut_fragment_read_again`, `mut_fragment_forgets_seen`                                                                                              |
| LG38 a gap is entered before every line after its loss                                                                                                                                                                                                | `gap_upto`                                              | `mut_gap_at_the_first_line_closed`                                                                                                                  |
| LG37 a cursor never passes a loss that was not told                                                                                                                                                                                                   | `cursor_before_loss`                                    | `mut_cursor_passes_an_untold_gap`                                                                                                                   |
| LG35 a part of a long line ends between characters                                                                                                                                                                                                    | `part_end`                                              | `mut_part_cuts_a_character`                                                                                                                         |
| LG42 a search leaves out a line over the cap and counts it once                                                                                                                                                                                       | `long_part`                                             | `mut_long_line_silent`                                                                                                                              |
| LG43 a chart or a list of fields is called whole only when its read ran to the end                                                                                                                                                                    | `insight_step`                                          | `mut_insight_partial_looks_whole`                                                                                                                   |
| LG36 a line longer than a part is judged whole, up to `LINE_MAX`                                                                                                                                                                                      | `line_is`                                               | `mut_long_line_unbounded`, `mut_long_line_judged_early`                                                                                             |
| LG33 a page back reads past its end only the context owed to its matches                                                                                                                                                                              | `page_reads`                                            | `mut_page_drops_context`                                                                                                                            |
| LG9 a job's own lines keep their order in the merge                                                                                                                                                                                                   | `lemma_job_order`                                       | (follows from LG4 and LG8)                                                                                                                          |
| L10 the last run of a name is kept until the next run has started (`demoted_by`)                                                                                                                                                                      | `decide`, `Job::last`                                   | `mut_retention_drops_last_run`, `mut_last_demoted_unstarted` (`tests/job_logs.rs`)                                                                  |

```sh
cargo test -p beyond-execd-jobs --test logs
cargo test -p beyond-execd-jobs --features mut_cursor_skips_silently --test logs   # red
cargo test -p beyond-execd --lib times::
cargo test -p beyond-execd --test job_logs
mise run verify:kernels -- --features mut_cursor_skips_silently                  # red
```

### The `logs` op (L3-L7, L10, ADR 0005; `src/jobs/logs.rs`, `tests/job_logs_op.rs`, `tests/logs_scope.rs`)

`{"job": {"op": "logs", "scope", "names"?, "run"?, "stream"?, "query"?, "context"?, "follow"?, "cursor"?, "limit"?, "tail"?, "since"?, "until"?, "before"?}}` answers NDJSON:
entry frames, `{"cursor"?, "before"?, "more"?}` frames (a page back ends with `{"before"}`, and with a `cursor` only
when it was cut short), and the stream's `{}` heartbeat while it follows. An entry is
`{"type": "line", "t", "job", "run", "stream", "offset", "level"?, "message"?, "match"?, "context_cut"?, "line", "partial"?}`, or `{"type": "started"|"exited"|"gap", "t", "job",
"run", "code"?, "signal"?, "bytes"?}`. `job` is the job's name, or its id when it has none (`run` 0); `names` selects by
the same. Every job of the table is read, where its ring and time index are (no second store); a one-shot command is not
a job, so its output is not there.

**Order.** `t` is, for a line, the time of the read that delivered its first byte and never before the run was born; for
`started`, the run's birth; for `exited`, its end (at or after its last read); for `gap`, the next line it gives. Entries
come in `(t, run, place, rank)` order, so a run's lines keep their order and an exit follows them. One limit: a line that
ends after later entries were read (a prompt with no newline does not hold the others back) comes when it ends, with its
own `t`.

**Back, ranges and gone runs.** A read with no cursor says `before`: null when nothing older is kept, else the place its
page ends at. `before` reads the `tail` (100) newest lines older than that. A tail searches for one line more than asked,
which is how it knows there is an older one. `since` and `until` bound the keys of a read; a run is read from where its
time index says the range can begin, after finding that stream's line start from the chunks' recorded endings, and not
past its first entry at or after `until`. A stream with no line start between the ring's first byte and that place, whose first byte
held is inside a line, has the run read from the start, which drops the cut line. A stream that lost output inside a line
drops it up to its newline, also when the reader is caught up with none of it held: the rest may be written later. A cursor and a `before` carry the range as resolved. A cursor names each open
run with its job, so one that is removed before it was all given is a `gap` with no `bytes`. A run is left out only on what the read saw of it, never on what the job is by the time the cursor is made: one found with no more for now is named, since what it wrote afterwards may be timed behind the mark. A run the cursor leaves out
(finished, everything left of it past the mark) and then removed is not announced. A `before` also carries where the first answer's cursor reads each run still
writing, so a line not finished then comes from that cursor only (`page_holds`).

**Over REST** (`GET /v1/logs`, `src/rest/logs.rs`, `tests/rest_logs.rs`). The same op, run through `jobs::serve` with the
request's own scope, its frames gathered into one document `{"entries", "cursor", "more", "before"?}`, or with `follow=true`
passed through as they are.
A followed range ends with a cursor frame saying `end`. With no `cursor`, `limit`, `since`, `before` or `tail` it is `tail=100`. Query: `job`
(repeatable; the op's `names`), `run`, `stream`, `query` (a `+` is a space), `context`, `cursor`, `limit` (lines; default 1000,
at most 10000), `tail` (at most 10000), `since`, `until`, `before`, `follow` and `follow_ms` (0 to 60000). `follow_ms` is the same read, and only when that has nothing does it follow from
its cursor until an entry comes, then reads again. The wait stops at that first entry (`Answer::full`): it reads none of what
is behind it. The cursor is the last cursor frame the document
took: an entry that arrived after it is dropped, never returned, so the next read from `cursor` gives it once. `more` is
true when the answer stopped at `limit`, at 1 MiB of entries, or because the op's frame said `more`. An `error` frame is `409 conflict`; the op's `400` and
`403` are `invalid_request` and `forbidden`.

**Lines.** A line is the bytes of one stream up to a newline, its identity `(job, run, stream, offset of its first byte)`
(L7); `line` is them as text (a byte that is not UTF-8 is
U+FFFD). A line over 64 KiB is parts of at most 64 KiB, cut between characters
(`part_end`), all but the last `"partial": true`. Such a line is judged whole (`jobs/logs/long.rs`): read from the ring
once a reader, up to `LINE_MAX` (1 MiB), one at a time in the process, and every part goes by that verdict; a search
holds none of it back and gives none of it until it has ended (`line_is`). A search leaves out a line past the cap
(`long_part`): an empty marker is queued in its place and counted as the merge passes it, so the commit after it says
`skipped_long_lines`, a cursor from before reads it again and one from after does not. Context does not reach across it,
and a tail's scan records them so that those newer than its oldest match are passed. The rest of a line whose start was
evicted between two answers cannot be searched: a search gives its bytes as a `gap`.
Context counts it as one line; each part is known inside
the cursor by the output offset of its own first byte, so a resume between parts is exact however the streams
interleave. An unterminated last line of a running job is not delivered until it ends or the job does.

**Tail** (`tail: N`, not with `cursor` or `limit`). The reader finds where the newest `N` matching lines begin by
scanning rings backwards from their ends (8 KiB, then doubling), the runs with the newest output first, and stops when no
unread line could be newer than the oldest it holds (`tail_reads`); it keeps keys and sizes, not text. From there it
reads forward as any resume does, so the answer is every entry from the oldest of those lines on, `started` and `exited`
among them whether or not the job printed; with fewer than `N` lines it is everything kept. Lines past 1 MiB of text are
left out, and the cursor frame says where the answer begins (`before`; REST also says `more`). No parameter takes
`before` yet. One cursor frame ends the whole tail, so a reader cut off has been given nothing. Each job's end is taken
when the tail begins, so a job that writes without stopping cannot keep it scanning.

**The reader and its sinks** (`entry.rs`, `answer.rs`). The reader hands typed entries, borrowed from its own
buffers, and `Commit`s to an `Answer`: the op's and the library's NDJSON, REST's one document (`rest/logs.rs`, each
entry written into it once) or a long poll's wait. `Entry::write` is the one place an entry's JSON is written. A
matching line whose JSON the query read is not read again for its `level` and `message`.

**Charts and fields** (`rest/insight.rs`). A counted read is one more sink: `shows()` is false, so no time text and no
`level` or `message` are made, and each line is counted borrowed. It takes a search's turn, query or none, and holds it
to its end (`Reader::count`), so one request counts at a time and those that wait hold nothing they have read. It reads
for ten search budgets, then answers what it counted with `more` and a cursor.

Counting a line allocates and copies nothing that is not new: the line's object is read into buffers used again
(`logs-query`'s `tree.rs`), of which a chart keeps only the members it names, and a chart that names none parses no
line. A count takes its answer's room (`rest/held.rs`) when it has counted and made its result, not before: it can
count for seconds, and pages go on meanwhile.

All of execd's counting holds at most 8 MiB. One request counts at a time, from its first line until its answer is
made (`rest/held.rs`; another is told `search_busy` if that takes too long), and one count at every cap holds
under that: cells of 16 bytes, and the distinct values and percentile points in two tables of 8 bytes a slot
(`logs-query`'s `slots.rs`), given back with the answer. `logs-query`'s `tests/memory.rs` holds it by the
process's resident memory.

**A read the disk refused** (`Ring::read_checked`) ends the answer: what was given is committed, then an `error` frame
with `code: read_failed` (REST `500`), and no cursor moves past the bytes that were not read. They are not a gap. A file
that is not there is one: its bytes are gone.

**Code layout.** A touched page of the binary brings its 64 KiB neighbourhood into memory, so code that sits between
the functions a busy sandbox runs is paid for whether or not it is called. The code only the two counting routes call
(`rest/insight.rs`, `logs-query`'s aggregator and field catalog) is linked into one section after the rest
(`cold.ld`, passed by `build.rs` on Linux). The names are matched by glob: code renamed out of them costs memory, which
the `execd memory` check measures, and nothing else.

**Memory.** All reads share `LOADED_POOL` (4 MiB) to load output with: one ring read takes the reader's share over its
runs (`read_piece`, 4 to 64 KiB), so a read alone takes 64 KiB and many at once take less. A run is read (one such
ring read under its output lock) only when its next entry could come next, and at
most `LOADED_MAX` runs hold output at once (`over_budget`); another lets go and is read again from its place. A batch is
about 32 KiB, a tail's candidates are keys, and the cursor is bounded (`lemma_cursor_bounded`). Nothing is written to
disk. The reader yields to the runtime after every chunk. A reader whose client takes nothing for
`STALLED` (100 ms) lets go of every run's loaded output (`Reader::give`) and reads it again from its place, so what a
stuck follower holds does not grow with the programs (`tests/logs_memory.rs`). A REST document is gathered as the
JSON it is sent as, its entries written once.

**Filters** run when a line closes, before it is queued (`Want::keep`, the one place a query is tested; `Src::matches` is the one filter of the forward read and the
tail's scan): `stream`, and
`query` (`beyond_logs_query`, `crates/logs-query/RULES.md`) on the line's exact bytes and its job, run, stream and time.
It filters lines only. `names` and `run` choose the jobs. `limit` ends the answer after that many lines.

**Search budget** (`src/jobs/logs/turn.rs`). An answer of a query reads for `SEARCH_BUDGET`, looked at after each 64 KiB
chunk; then its cursor frame says `more` (`answer_more`). It stops only once the cursor is past the one it was given
(`search_stops`): so reading on always ends, and the budget is soft where many overlapping runs must all be read before
the mark can move. A follow
says `more` and goes on. A tail out of time stops its backwards scan, answers from where every newer line was read, and
says `more` and `before` there; the page from it goes on, and stops only below where it began. **One at a time.** A search holds the one turn while it reads (FIFO), and lets go of it at the end of an answer, while
its client takes no batch for as long as the budget, and while a follow has nothing to read. An answer that is past its budget and cannot end yet (`search_stops`) lets those waiting read first and takes the turn again behind them. One that waits
`SEARCH_WAIT` gets an `error` frame with `code: search_busy` (REST `503`). `drive` ends the read when the caller
leaves, whether or not it had anything to write.

**Context** (`context: N`). Each run and stream holds its last N lines not given (`context_keeps`: at most 256 KiB,
`context_cut` when that shortens a window) and owes the N after a match (`context_step`; `lemma_context_exact`: exactly
the lines within N of a match, once each, from the start or resumed at any line). Held lines bound the merge like unread
ones. The cursor's offsets name the oldest held line, its flags the lines owed, so a resume reads them again. Context
does not cross a gap. A tail reads back N lines before its oldest match of each stream, and records the offsets below
which a line opens no window.

**The cursor** is URL-safe base64 of `{"v":4,"q":query,"k":[t, run, place, rank],"s":seen,"r":[since, until],"o":[...]}`:
the mark, the greatest stamp seen, the range as first resolved, and the runs that differ from the mark, each
`[entry, job, mark, scope]` with `entry` = `[born, run]` (nothing read) or `[born, run, stdout, stderr]` with each
stream's offset of the first line not yet given or held, then its flags (an offset inside a skipped fragment, the run's
end given, held lines cut, the context lines owed) and the two quiet offsets where a tail set them. `p` is a page's end,
on the rest of a page back that was cut short. A `before` is `{"v":4,"q","r","b":key,"o":[[born, stdout, stderr]]}`.
A run born after
`seen` is new; any other run not named was given everything at or before the mark. A cursor that is not this
encoding is `400`; one past a job's end `409`. A finished run part read, under `context` too, is named only while the
text stays under 2,048 characters; a run left out is read again from its start and goes through the context, which
drops what the mark says was given (`window_owes`).

**Its query.** `q` is `query_hash` of the filters (`scope` or `all_scopes`, `names` as a set, `run`, `stream`, `query`,
`context`; not `limit`, `tail` or `follow`): a cursor used with others is `400 cursor_query_mismatch`
(`Refused::CursorQuery`), for REST, the op and `Handle::logs`.

**Lost times (LG21).** A time-index write the disk refuses removes the `times` file, so a restarted execd knows that
job's times are not the ones given before (`Times::stopped`). Such a run is never left out of a cursor (`may_omit`) and
one a cursor does not name is read from the start of its ring (`by_mark`): entries may repeat once; none is skipped.

**Gaps.** `cursor_resume` said `Gap` (the ring evicted bytes the reader had not read): one `gap` per eviction, before the
next line, whose `bytes` is the distance from where the reader was to the first line it is given (the evicted bytes and
the fragment of the line cut at the ring's edge, which is dropped). The ring says whether a stream's evicted bytes ended
on a newline (`Ring::line_start`, kept per chunk and written beside the chunks as `ring/chunks.ends`): when they did, the
line at the base is served (`gap_cuts`, LG11). A gap is
entered with the line after it and sorts before that line, so other runs' older entries can fill an answer in between:
until the gap itself is given, the run's cursor stays where the loss began (`cursor_before_loss`, LG37) and the run is
never left out of it. Each gap is told once however a read is cut and resumed. A follow whose
discovery fails ends with an `{"error": ...}` frame.

**The mark** says that every entry at or before it was judged: given, or, in a search, rejected. It
passes a rejected line by the rule of a given one, only once every run in the merge is past it
(`judged_mark`, LG43), so a run not yet read, and a line still open, hold it. A run a cursor does not
name is read on from it: the read starts at the time index's place for the mark's time (`Src::seek`,
and with `context` `2n` lines before it, for what is held and owed there), and what the key says the
mark covers is judged again and holds nothing (`to_come`). Keys are the whole of time, run, offset and
kind, so lines of one time are neither lost nor repeated. A run whose time index was lost is never
left out: its offsets carry it on. Because the mark records how far a search has got through lines
that match nothing, resuming a run costs a lookup, not a reread, and no cursor state.

**Follow** waits on `Jobs::changed`, the signal the tail bumps after every write and every start (the wake-up `attach`
waits on): `mark_unchanged` before the round, `changed()` after it, so a write between them is not lost; it polls nothing.
A quiet follower sends the `{}` heartbeat.

**Scope (L4).** The request's `scope` (the spec's "an operation sees only its own scope" holds). The one exception is
`all_scopes: true`, which only `Options::log_grant` (an `Arc<dyn Fn(&HeaderMap) -> bool>`, beside `authorizer`, called once
per `logs` request with its headers) can allow: granted, every scope's named jobs are read and each frame carries its `scope`;
not granted (no hook, or the hook says no), `403`, never narrowed to the own scope. No other op consults it.

**In process.** `Handle::logs(LogsQuery) -> Result<mpsc::Receiver<Bytes>, LogsError>` is the same op without HTTP, for a host embedding
execd (Beyond's in-guest `sandbox-exec` reads a sandbox's logs this way and pushes them out itself; execd has no
logs-only access level and knows nothing of who reads). `jobs::logs::open` is the one parser of the query and `Reader` the one
reader: `serve` (the HTTP op) and `jobs::logs::read` (the library) both build a `Reader` there and drive it with the same `run`; they
differ only in the sink (the response body, or the receiver) and in the grant (the library's `scope: None` is every scope; the caller is
the host, so there is no `log_grant` to ask). Only the library's entries carry `mark`, the job's mark
(`Reader::marks`): an unnamed job is run 0 and its id can be started again, so the mark is what tells two apart. The receiver yields the op's NDJSON frames in batches, each ending with a cursor frame; a
refused query (`400` malformed `stream`/`where`/`cursor`, `409` cursor past a job's end) is a `LogsError { status, message }` before any
frame. Dropping the receiver ends a follow. `tests/logs_lib.rs`: a cursor resumes with no gap and no duplicate, a gap says its bytes, a
follow follows, a refused query is an error.

**Activity (L5).** Every request is counted from its arrival to the end of its response body by one guard (`http::InFlight`),
held in `http::Hold` that the response body owns. A `logs` request that follows gives it back (`Hold::release`) once it has
caught up and is only waiting: it is then in neither `Activity::in_flight` nor its connection's idle count, so it keeps
neither the server nor a sandbox awake and an idle timeout does not close its connection (hyper finishes a response in
flight). A query that does not follow, or a follower catching up, is a request like any other. The request holds only a
`Weak` to the guard, so a stream that outlives its body never keeps a request counted. Reading a sleeping sandbox wakes it
by arriving; execd does nothing for that.

| what fails                                                                             | what happens                                                                                                                                      |
| -------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| the client leaves                                                                      | the stream's send fails; the reader and its chunk buffers are dropped; nothing is held in the job (no `streams` count)                            |
| the job is removed under a query                                                       | its source is dropped; no entry, and it is not in the next cursor                                                                                 |
| the ring evicts what the reader had not read (a slow follower, a resume from far back) | one `gap` with the byte count, then the surviving suffix; the cursor never names an evicted byte                                                  |
| the time index has no entry for a line (no read was recorded)                          | the line takes the run's birth                                                                                                                    |
| a restart of execd with a time index the disk had refused to take                      | that job is read again from the start by a cursor that does not name it: entries may repeat, none is skipped                                      |
| a restart of execd                                                                     | marks and offsets persist (the ledger, the spool): a resume from a cursor before the crash gives no gap and no duplicate (`tests/job_logs_op.rs`) |
| a `where` value that is not a string, an unknown `stream`, a cursor that is not ours   | `400` before any byte                                                                                                                             |

The write path, full reads, follow and memory are measured by one script, each sample a fresh execd, binaries
alternating: `python3 -I benches/logs_perf.py --bin before=<execd> --bin after=<execd>` (`--section`, and `--limit` for
1 CPU and 512 MiB). Below, **before** is one punch a piece and **after** is the punches once a batch (release, one
8-CPU ext4 VM, short lines, n=30, MB/s as p50 / p95 of the samples):

| Jobs printing        | Before    | After     | p50           |
| -------------------- | --------- | --------- | ------------- |
| 1, 256 MiB           | 92 / 101  | 177 / 198 | 92% faster    |
| 8, 32 MiB each       | 197 / 226 | 180 / 207 | **9% slower** |
| 64, 12 MiB each      | 315 / 324 | 290 / 306 | **8% slower** |
| 1 on 1 CPU, 512 MiB  | 99 / 114  | 139 / 152 | 40% faster    |
| 8 on 1 CPU, 512 MiB  | 118 / 130 | 127 / 137 | 8% faster     |
| 64 on 1 CPU, 512 MiB | 126 / 133 | 130 / 137 | 3% faster     |

Many writers at once on idle CPUs got slower; CPU seconds per GB fell by 20 to 30% on 8 CPUs. (The 1 CPU rows were
taken before the running jobs' budget, P23.) `follow_ms`: a line reaches a reader in 0.55 ms p50, 0.72 ms p95 (2.0 and
3.9 ms with 50 readers). What bounds a full read is `rest/logs.rs` reading every frame of the op into a JSON value and
writing it again (about 20 MB/s of output).

| When                                   | What happens to what was not yet punched                                                                                                                                |
| -------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| execd dies between a write and a punch | The journal and the chunks hold the bytes; the next punch of the spool starts at 0, and recovery cuts the pack to the journal's end, then applies retention and punches |
| the disk is nearly full                | Under `RECLAIM_ROOM` free, or unknown, each piece is punched as it goes, as before                                                                                      |
| a program goes quiet after a burst     | The batch that read the last of it punches at its end: the spool keeps under 64 KiB a stream, the pack nothing evicted                                                  |
| a batch stops (job gone, read refused) | It punches what it owes on the way out. One that panics leaves it owed, and the retry's batch pays it; a removed job's files go whole                                   |
| the journal does not take a piece      | The spool is punched only up to the last piece it did take                                                                                                              |

Costs (`benches/logs_query.py`, and `tail_cost` in `src/jobs/logs/tests.rs`): the answer is built from chunks of the ring and
written in batches of 32 KiB through the stream's bounded channel, so a slow reader stalls the query, not the job.

By the job a person comes to do (watch, open, a crash, jump to a time, scroll back, hunt, context, charts, fields, an
agent's errors, the view left open): `benches/logs_jtbd.sh` builds the shipped musl binary and the TypeScript SDK, and
prints for seeded sandboxes the time each takes from the first request to the last byte, its requests, its CPU, what it
slows the customer's own work, and execd's Pss before, at its peak and a minute after. It needs `sandbox.logs()`
(`sdk/ts/sandbox`); h and i need a build with the fields and aggregations routes (`INSIGHT_BIN`).

**Shutdown.** Two signals stop execd, and they differ in what happens to jobs (service-init sends `SIGTERM` for a sandbox stop and
`SIGHUP` for a restart of execd, `workload_signal`). Both stop the accept loop and drop every open connection; the kernel then decides
each registered group (`job_kernel::shutdown_of(kind, recorded, stop)`, `recorded` is whether there is a ledger).

**A stop (`SIGTERM`, `SIGINT`) ends every group (S6)**, a job's included, with or without a ledger: jobs get `SIGTERM`, then `SIGKILL` after
a 300 ms grace (`JOB_STOP_GRACE`) and commands are killed. With a ledger each job's end (its code or signal) is recorded,
its output synced as at any end, and its row, its name's mark and its output files stay under the normal retention, so
`/v1/jobs` and `/v1/logs` answer them after the stop. Without a ledger nothing is kept.
`mut_term_keeps_jobs` (a stop that behaves as a restart) fails Verus and `tests/restart.rs::a_sigterm_to_execd_ends_every_job_even_with_a_ledger`.

The whole stop has one deadline, `STOP_DEADLINE` (3.5 s), under the 5 s a sandbox's supervisor gives before `SIGKILL`
(`jobs::record_stopped`). In order, cheapest first: the ends the supervisors see are appended to the ledger, which waits for
no `fsync` and is tried even when the deadline has passed; then the wait for each output's sync, then the ledger whole and
synced; last, the jobs' cgroups are removed (`jobs::release_stopped`, what is left is the next start's to sweep).

The deadline is the caller's: `Handle::shutdown(by)`. execd's binary passes now + `STOP_DEADLINE`; a host that does other
work between its own signal and this call passes what is left. Everything in the stop comes out of `by`, the grace of the
jobs' `SIGTERM` and the wait for spawns under way (`BIRTHS_GRACE`) included. A `by` that is near or past still ends every
group and returns within a few late steps (`STOP_LATE_WAIT`, 250 ms each); what was not saved is as after a crash
(`tests/shutdown_deadline.rs`).

Who syncs: an output only by its job's supervisor, as at any end (`jobs::settle`: the job's spool files, journal and ring
chunks, then its row as ended); the stop waits for those and syncs only the ledger. A supervisor that is late leaves a row
that does not say ended. Its output is what the spool and the pipes' keeper hold: the next execd reads it to the end and
syncs it, and bytes that nothing holds any more are served as a gap (`lost`), never silently missing. Cut off at any moment, the ledger is one the next
start reads: every row written after the kills is marked `halted`, and the next execd adopts none of them, on any boot, so it
signals no reused pid (`execd_jobs::alive_in_boot`). A job whose end is not in its row has
the status left in its spool, else the lost one (`-1`), and is never listed running: while the next execd still reads its
output its row says `exited` ("Its end is told with its final offset"). A row
whose output was not synced in time says so as at any end ("What a machine crash keeps"): the same boot keeps its status, another
boot says lost. A process that survived `SIGKILL` (stuck in the kernel) is not adopted either.

**A restart (`SIGHUP`)** decides as follows (`Handle::restart`); `SIGHUP` for the workload's own commands is unchanged (they start with `SIG_DFL`):

| group                        | signalled | record in the ledger                           |
| ---------------------------- | --------- | ---------------------------------------------- |
| a command (one-shot, stream) | yes (S5)  | none                                           |
| a job, with a ledger         | no (S3)   | kept (S4): the next execd adopts it (R2)       |
| a job, without a ledger      | yes (S3b) | none: nothing could ever find or stop it again |

Only an explicit `kill` or `wipe` signals a job that a restart can find. A held `start` nobody kept dies with its client's
connection (J6); a shutdown is not the client leaving, so that kill waits for the next execd, which ends it as any recovered
disconnect (R2 above). Who restarts execd and keeps its process group out of the supervisor's kill is the supervisor's
(`KillMode=process`, or its own).

Proven in Verus (`execd-jobs`, `output_sink`, `spool_root` and `shutdown_of`): each of these `mut_*` features each turn one clause red
(`mut_job_output_pipe`, `mut_command_output_spool`, `mut_ledger_spool_per_server`, `mut_unledgered_spool_stable`, `mut_shutdown_signals_jobs`, `mut_shutdown_orphans_unrecorded`,
`mut_shutdown_forgets_jobs`, `mut_shutdown_spares_commands`), and `tests/restart.rs` drives the binary through S1, S7 (`a_ledgers_spools_are_in_the_jobs_directory_and_survive_a_restart`, `a_forked_disks_stale_spools_are_removed_before_serving`), S3 (a `SIGHUP`), S4 and S6 (a `SIGTERM`).

**Measured** (`benches/jobs_first_byte.py`, n=40 per run, three runs each, release builds, this 2-CPU ext4/tmpfs host), before
the pipe and after the file:

|                                                                             | before (pipe, pump)      | after (file, `inotify`, tail)                                 |
| --------------------------------------------------------------------------- | ------------------------ | ------------------------------------------------------------- |
| a running job's write to its arrival at an attached client, p50 / p95       | 0.18-0.20 / 0.22 ms      | 0.21-0.22 / 0.31-0.33 ms                                      |
| first output frame of a held `start`, p50 / p95                             | 6.3-7.1 / 7.5-8.3 ms     | 5.8-6.0 / 6.9-7.2 ms (the same 6 ms of start work; unchanged) |
| a streamed command's first byte (not a job; unchanged path), p50 / p95      | 0.45-0.64 / 0.91-0.94 ms | 0.46-0.79 / 0.89-0.99 ms                                      |
| `true` while 16 jobs write 1 GiB flat out (`benches/jobs_io.py`), p50 / p99 | 1.0 / 94 ms              | 3.5 / 5.9 ms                                                  |
| `read` of 8 MiB from the oldest offset / `attach` from it, MB/s             | 167 / 1,100              | 166 / 1,080                                                   |

The hop through the file and the journal's append costs about 0.03 ms at the median (0.1 ms at p95) on the write-to-client path. Under 16 flat-out writers the median is higher
(a writer is no longer slowed by a full pipe, so the tails have more to read) and the tail is far lower: the pump held the
one thread for a pipe's worth of data per wake, and the tail reads 64 KiB per file per turn and yields.

```sh
cargo test -p beyond-execd --test restart
cargo test -p beyond-execd --features mut_job_output_pipe --test restart      # red
cargo test -p beyond-execd --features mut_ledger_spool_per_server --test restart # red
cargo test -p beyond-execd --features mut_shutdown_signals_jobs --test restart # red
mise run verify:kernels -- --features mut_shutdown_signals_jobs               # red
```

## Security

execd is remote code execution by design: whoever holds its bearer can run any command in the sandbox. Security here means
three things, in this order, and nothing else:

1. **No request without the bearer runs anything.**
2. **The bearer cannot leak**, including to the commands execd itself runs, because those may be prompt-injected or malicious
   repository code.
3. **One job scope can never see or affect another's jobs.**

Out of scope: denial of service (the bounds above are for memory, not for an adversary), except where a panic or a poisoned
lock would break 1 to 3 or the kill guarantees; the network (the bearer crosses it in the clear unless the listener is behind
TLS or a private network); and a holder of the bearer doing what the bearer allows.

### Controls

| control                | guarantees                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | does not guarantee                                                                                                                                                                                                                                                | tested by                                                                                                         |
| ---------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| The bearer check       | Every request but `GET`/`HEAD /livez` is refused (`401`, or `405` for a method that cannot exec) before its body is read, unless it carries exactly one `Authorization` header whose value is `Bearer`, one space, and the token (compared in constant time). The path does not matter: `//livez`, `/livez/`, `/%6civez` are paths like any other, and a `POST` to `/livez` is an exec request that needs the bearer. Two `Authorization` headers are refused in either order. The scheme is case-sensitive (`bearer <token>` is refused, as is `Bearer  <token>`). `Proxy-Authorization`, cookies, query strings and forwarding headers are never read. | HTTP/1.1 strips optional whitespace around a header value before execd sees it, so `Bearer <token>` followed by a space or tab on the wire is the same credential and runs; over HTTP/2 nothing is stripped and it is refused. There is no rate limit and no TLS. | `tests/auth_matrix.rs`: about 180 requests over HTTP/1.1 and h2c, each answered and each proven to run nothing    |
| Fail-closed start      | With no bearer, execd refuses to start (non-zero exit, a message) unless every address in `EXECD_LISTEN` is loopback, or `EXECD_INSECURE_NO_AUTH=1` is passed. An empty `EXECD_BEARER` is no bearer; a named bearer file that is empty or unreadable is an error. With `EXECD_INSECURE_NO_AUTH=1` or on loopback it starts and logs `NO BEARER CONFIGURED`. The library does the same: `serve` returns `PermissionDenied` for a non-loopback listener with no bearer unless `Options::insecure_no_auth` is set.                                                                                                                                          | Loopback is not private on a multi-tenant host: any local user can connect.                                                                                                                                                                                       | `tests/security.rs`; the loopback decision is a unit test in `src/main.rs`                                        |
| The token stays secret | The bearer is never an argument. Every `EXECD_*` variable is removed from every command's environment (one-shot, streaming, jobs). A bearer handed over in `EXECD_BEARER` is moved out of execd's own environment by re-executing it, and execd exits before it listens when that move fails (see below). No log line, `Debug` output or error carries the bearer, a notify token or a callback URL.                                                                                                                                                                                                                                                     | A process that runs as execd's uid can still read execd's memory and a bearer file execd owns. The observer an embedding host sets sees every request's headers, `Authorization` included; the host is trusted.                                                   | `tests/security.rs`, `tests/conformance.rs` (the whole verifier at `trace` level, then a search of its log)       |
| `EXECD_RUN_AS`         | Commands run as another uid, gid and groups, so they cannot read execd's memory, `/proc/<execd>/environ`, or a 0600 bearer file owned by execd's uid, and cannot signal or trace execd.                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | A setuid program the user can run (`sudo`, `su`) can still become root, and then reads everything. A process that leaves its process group (`setsid`) outlives a kill of the group, as it does without `EXECD_RUN_AS`.                                            | `tests/security.rs` (as root), `tests/conformance.rs` (the whole verifier under `EXECD_RUN_AS`)                   |
| Job scopes             | A job is addressed by the exact pair `(scope, id)`. Every operation filters by its own scope before it looks at an id, so another scope's id reads as `gone`/`404` and an answer, a listing or an error never names, orders or times anything of another scope. `kill` and `wipe` only signal groups of their own scope's jobs that have not ended.                                                                                                                                                                                                                                                                                                      | A scope is a name, not a secret: a client with the bearer can ask for any scope it can name. The agent sends a digest of tenant and session, which is the capability; there is no operation that lists scopes.                                                    | `tests/jobtable.rs`: random operations across scopes with colliding ids, a model, every invariant after each step |
| No panic, no poison    | Every lock is taken with `locked`, which recovers a poisoned mutex (the data under each is a map or a plain record), so one panicking handler cannot stop a kill, a list or the shutdown sweep. After the sweep the group set is closed: a group registered by a spawn that raced the shutdown is killed at once.                                                                                                                                                                                                                                                                                                                                        | A panic still ends that one request.                                                                                                                                                                                                                              | `tests/jobtable.rs` (the log never says `panicked`, every later request works), `tests/parsers.rs`, `fuzz/`       |

### The bearer and the environment

`/proc/<pid>/environ` shows the environment a process was **started** with; removing a variable from a running process does not
change it. So a bearer delivered in `EXECD_BEARER` would sit in execd's `environ` for any command that runs as execd's uid to
read, however carefully execd keeps it from the commands' own environment. execd therefore starts by writing the token to a
memfd and re-executing itself without the variable (`EXECD_BEARER_FD` names the descriptor, which the new image reads and closes
before it spawns anything). The new image's `environ` never held the token. A descriptor that is named and gives no token, and an `EXECD_*` variable that is not UTF-8, stop the start too: either would read as "no bearer". If the memfd cannot be created or the re-exec fails, execd exits before it listens, because serving would leave the token in `/proc/<pid>/environ`. Delivery by environment is still
the weaker choice: the launcher's own environment, `docker inspect`, a process supervisor's unit file and the first instants
before the re-execution all hold it. **Prefer `EXECD_BEARER_FILE`** (mode 0600; execd warns when others can read it), and **use
`EXECD_RUN_AS`** when the commands are not trusted: without it a command is the same uid as execd and can read the token from execd's
memory (`/proc/<execd>/mem` is refused only where the kernel's Yama `ptrace_scope` is 1 or more) and from a bearer file execd
owns.

### `EXECD_RUN_AS`

`EXECD_RUN_AS=<user|uid[:gid]>` (or `user:group`) makes every command run as that identity, with the user's groups from the group
database (`setgroups`, then `setresgid`, then `setresuid`, all three ids of each). execd keeps its own uid, which must be root or
hold `CAP_SETUID`, `CAP_SETGID` and `CAP_KILL` (it signals processes it does not own). It refuses to start unless it has proved
it can: a helper switches to the target and execd signals it, and the target must not be execd's uid. The workspace forbids
`unsafe`, which rules out `pre_exec`, and `std`'s supplementary-group setter is unstable, so the switch is made by `execd`
itself: a command is spawned as `/proc/self/exe --execd-run-as-helper run <uid> <gid> <groups> <cwd> <command> <args>...`, which
switches, proves the switch cannot be undone (`setresuid(0)` must fail), changes into the request's directory **as the target**
(so the target's permissions decide whether it may enter it) and `exec`s the command. The helper is the command's own process:
the pid, the process group and the pipes are the ones execd spawned, so every kill, timeout and disconnect path is unchanged. Any
failure in the switch exits 126 before the command is reached.

What the spec and the conformance verifier assume, and what holds:

- **uid.** Neither says anything about the command's uid; the verifier passes unchanged under `EXECD_RUN_AS`
  (`the_binary_passes_every_check_under_run_as`).
- **`HOME`.** `EXECD_HOME` if given, otherwise the user's own home from the passwd database (execd's would be root's).
- **`cwd` and `EXECD_ROOT`.** A command with no `cwd` runs in `EXECD_ROOT`, which must be writable by the target. execd says at startup
  when it is not (`EXECD_ROOT ... is not writable by uid ...`), and a command whose directory the target cannot enter exits 127 with
  `Permission denied`, as it would for any user.
- **Jobs.** The supervisor stays execd (root) and signals the user's groups; `kill`, `wipe`, a dropped hold and the shutdown
  sweep all work (`tests/security.rs` kills a user's job by `SIGTERM` to execd).
- **A missing program** is exit 127 with `execd: PROGRAM: command not found`, and one that cannot be run (`Permission denied`) is 126, as without `EXECD_RUN_AS`. A job whose program is missing is
  a started job that ends 127, not a `500` at `start`.
- **File routes.** `/v1/files...` operations run in the same helper's `fs` mode (`--execd-run-as-helper fs <uid> <gid> <groups>`),
  so a file is read, written, listed, searched and deleted with exactly the identity commands have (the root legs in
  `tests/rest_files.rs` prove it); one helper per operation, about 1 to 3 ms (see "Files" under "REST surface").
- **argv.** For the instant between the spawn and the `exec`, a command's `/proc/<pid>/cmdline` is the helper's: the uid, gid,
  groups, directory, command and arguments. The bearer is never among them.

### What is deliberately not done

- No rate limiting, lockout or TLS: put execd behind the network boundary that has them.
- Only `EXECD_*` is scrubbed from a command's environment; the rest is inherited, as a sandbox expects. A launcher that puts the
  bearer on a command line leaks it that way: `sudo` records the command it runs in `SUDO_COMMAND`, which every command below
  it inherits. Hand the token over in a file, or in the environment, never as an argument.
- No `no_new_privs`: it would break `sudo` in a sandbox image that wants it.
- A one-shot or a stream is killed by its cgroup, what left its group (`timeout`, `setsid`, a daemon) included. Where execd
  can make none (below), it is killed by its process group alone, and what left the group survives.
- Where execd cannot make a cgroup for a job (a read-only, missing or undelegated cgroupfs; Docker without a cgroup namespace;
  a kernel without `cgroup.kill`) the job is **unfenced** and is what a job always was: its process group plus every process
  that carries `EXECD_JOB_MARK=<token>` (its environment, read from `/proc/<pid>/environ`). A process that leaves the group
  _and_ clears its environment (`setsid env -i cmd`, `sudo`), or one of another uid when execd is not root, is not found by
  an unfenced job's `kill`, `wipe`, survivors or end. That is the limit, it is reported (`fenced: false` on `start` and
  `list`, and one log line at the first such start), and it is closed by the cgroup, not by a better scan: see "The job's
  cgroup" in the process model. The end of an unfenced job this server spawned is decided without the `/proc` read where the
  kernel's child list answers it (Process model, "The end of a job"): sound for everything that inherited the mark, blind to
  a mark that came from outside execd's tree. The state before that change is kept as the test-only mutant
  `mut_end_scan_always` (the scan alone), which is how the before column and the red runs are taken; it is not a shipped
  switch. `tests/job_escape.rs` pins it (unfenced).
- A capability held by execd as an _ambient_ capability would reach the commands (`EXECD_RUN_AS` from a non-root execd with ambient
  `CAP_SETUID`): run execd as root, or with those capabilities permitted and effective only.

### How it is tested

| test                                            | proves                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| ----------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `tests/security.rs`                             | the bearer is in none of a command's `env`, its parent's environ, or any readable `/proc/*/environ` (by environment, by file, for streams and jobs); fail-closed start in all its cases, including a bearer that cannot be moved out of the environment; `EXECD_RUN_AS` refusals; as root, a user who cannot read execd's memory, environ or a root-owned bearer file, gets the right uid, groups, `HOME` and directory, and is killed by the shutdown                                                                                                           |
| `tests/auth_matrix.rs`                          | path, method, `Authorization`, body-framing and smuggling cases over HTTP/1.1 and h2c, each refused and each proven to have run nothing by a command that would create a marker file; a control per family proves the vehicle runs                                                                                                                                                                                                                                                                                                                               |
| `tests/jobtable.rs`                             | the job table against a model, over random operations (`EXECD_JOBS_SEED`, `EXECD_JOBS_CASES`, `EXECD_JOBS_SECS`, `EXECD_JOBS_OPS`; a failure prints its seed and a shrunk list); at the end of every case, once every scope is wiped, execd is back at its starting state (see `tests/baseline.rs`)                                                                                                                                                                                                                                                              |
| `tests/job_escape.rs`                           | a job is its group and every process carrying its mark: a `timeout`/`setsid` child, a double-forked daemon, a grandchild that outlives its parent and a stray under `EXECD_RUN_AS` each keep the job open (and fail under `mut_end_group_only`, which reads a gone group as the end), the end is decided by the child list when nothing is left and by the scan when another job runs (`mut_end_scan_always` removes that), and a marked process that is no descendant of execd does not hold the job open (it does under `mut_end_scan_always`, the scan alone) |
| `tests/jobmark.rs`                              | the mark on the wire: `mark` on start, list and the held start's first frame, `attached{mark,from}`, an attach naming another incarnation refused (404) and its retry, a status-only attach, `remove`'s `running` and `mismatch` and its retry, the id rule                                                                                                                                                                                                                                                                                                      |
| `tests/jobproto.rs`                             | env (applied, hostile shapes refused with nothing run, `EXECD_*` unreachable, `HOME` wins, scope isolation, under `EXECD_RUN_AS` a preload runs only as the target uid), stderr/stdout told apart on one clock with frames and the 1024-range clip, positional stdin writes (retry, overlap, out-of-order over several connections, EOF, after end, 413, bounded waiters, a stalled write does not freeze `list`), the `signal` op (once, scope, ended job, allow-list)                                                                                          |
| `tests/signals.rs`                              | started with `HUP INT QUIT USR1 USR2 TERM ALRM` ignored (as `cmd &` or `nohup` leaves them), every command still dies of, and every job's `trap` still runs on, each of them                                                                                                                                                                                                                                                                                                                                                                                     |
| `tests/baseline.rs`                             | after a mixed workload (one-shot, streams finished and dropped, jobs past the 8 MiB spool, kills, removes, a wipe), `/proc` shows the starting open fds and threads, no zombie child, and an empty jobs directory                                                                                                                                                                                                                                                                                                                                                |
| `tests/parsers.rs`, `fuzz/` (`request`, `ring`) | no body panics the parsers, every refused body is a `4xx`, and the output ring agrees with a plain buffer for every offset and size                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `tests/conformance.rs`                          | the full verifier, also at `debug` level (then its log is searched for the bearer) and under `EXECD_RUN_AS`                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `tests/oneshot_headers.rs`                      | a one-shot answer to a command that outlives a heartbeat has its headers before the command ends and a body that is one JSON document with leading whitespace; a quick one is unchanged; an error before the start keeps its status; a client that leaves stops the command                                                                                                                                                                                                                                                                                      |
| `tests/output.rs`, `tests/timeout.rs`           | one-shot output is bytes (every byte value on both streams, the empty answer, the deadline note, stdin, the cap on decoded bytes) and `timeout_ms` kills the group and answers 124                                                                                                                                                                                                                                                                                                                                                                               |

Every test that starts the binary owns it from the moment it exists, and a detached watchdog shell kills execd and everything under it if the test process dies without running destructors (`tests/guard.rs` SIGKILLs a test mid-run, as user and as root, and looks for survivors). The tests that need root run execd through `sudo -n` (or as root) and fail, naming what they need, where a host gives them neither. The long
runs (ten minutes of job-table seeds, two of parser seeds, four of each fuzz target) are in `.github/workflows/deep.yml`.

## Process model

**Signal dispositions.** A launcher that starts execd with `cmd &` or `nohup` leaves `SIGINT`, `SIGQUIT` and `SIGHUP` as
`SIG_IGN`, and an ignored disposition survives `exec`: every command and job would inherit it, a shell could not
even `trap` it, and a customer's `Ctrl-C` to a job would do nothing (E2B starts sandbox-exec that way). A _handler_
is reset to the default by `exec`, so `serve` installs do-nothing handlers (tokio's signal driver, safe) for `HUP`, `INT`,
`QUIT`, `TERM`, `USR1`, `USR2` and `ALRM` before any spawn (`proc::release_signals`), and every command starts with
`SIG_DFL`. The cost: execd itself survives a stray `SIGHUP`/`SIGUSR1`/`SIGQUIT`; it still stops on `SIGTERM` and `SIGINT`,
and restarts on `SIGHUP`, where `main` waits for them (the do-nothing handler is for the commands' sake; `main` listens too). `tests/signals.rs` starts execd with all of them ignored and shows a one-shot dying of
each and a job's `trap` running on each.

- **Groups.** Every command and job is the leader of a new process group. Liveness is `kill(-pgid, 0)`; a kill is `killpg`. Both
  are syscalls (the `nix` crate; the workspace forbids `unsafe`). `kill(2)` counts zombies, and the spec says a zombie is not a
  live member. Where execd is the subreaper it reaps every child at once, so a zombie can outlast an instant only while its
  parent is alive; if that parent is in the group the group is alive, and the one case left is a zombie whose live parent is
  outside the group. So a group that `kill(-pgid, 0)` reports as present counts as alive when a `SIGCHLD`-driven wait asks, and
  the slow tick (5 s) reads `/proc` to find out whether any live member remains. That read is the bytes of `/proc/<pid>/stat`, split after the last `)`. The command name inside the parentheses is a raw `comm`, which may contain spaces, parentheses, and bytes that are not UTF-8; such a process still counts as a live member. Without the subreaper (an embedding host,
  whose orphans go to init) every check reads `/proc`. A group that is gone is never signalled again, because its number may be
  reused. No kernel feature is needed: the children files (`CONFIG_PROC_CHILDREN`) that an earlier version walked are absent
  from the Fargate and E2B kernels, and are not used.
- **The job's cgroup (the fence).** Each job is born into a cgroup of its own, `<base>/job-<owner>-<mark>`, where `<base>` is
  the cgroup named by `EXECD_CGROUP_PARENT` (`Options::cgroup_parent`), else execd's own (`/proc/self/cgroup`), and `<owner>` a hash of the state
  directory, so a restart finds its own and sweeps only its own. No controller is enabled on these children, so membership,
  `cgroup.kill` and `cgroup.events` (all core files) are all it takes, the no-internal-processes rule does not apply, and the
  memory limits of the cgroup above still cover every job. The child enters it before it execs: it writes `0` to the
  cgroup's `cgroup.procs` in a `pre_exec` closure (`crates/execd-cgroup`, the only `unsafe` in execd, because `std::process`
  has no `CLONE_INTO_CGROUP`; the descriptor is opened before the fork and the closure makes one `write`), so no process of
  the job exists outside it, and a failed write fails the start. A one-shot's child makes the same write as its first step,
  but is made as `posix_spawn` makes one (`execd_cgroup::spawn_joined`: the libc's `clone` with `CLONE_VM | CLONE_VFORK`,
  a guarded stack of its own, every signal blocked until the child has taken execd's handlers back to the default), so a
  command does not pay a `fork`. A terminal's keeper is born in it and its session inherits
  it. What every operation asks, and who answers it (`execd-jobs::fence`, Verus, F1 to F5; the shell here only reads and writes
  the files):

  | operation               | fenced (a cgroup was made)                                                                                                                                                                                                                                  | unfenced (none could be)                                |
  | ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------- |
  | `fenced` (F1)           | `true`, on `start`, `list` and the ledger                                                                                                                                                                                                                   | `false`; the reason is logged once                      |
  | members, survivors (F3) | `cgroup.procs`                                                                                                                                                                                                                                              | the group's members and every process carrying the mark |
  | signal (F2)             | the group, then each member outside it except a terminal's keeper (execd's own, riding the cgroup: a signal that killed it would end the job with the lost code and no signal); `SIGKILL` then `cgroup.kill`, which leaves the cgroup empty whatever forked | the group, then each marked process outside it          |
  | end (F4)                | the leader has exited and `cgroup.events` says `populated 0`; the kernel notifies the file (one `inotify` instance)                                                                                                                                         | the group is gone and nothing carries the mark          |
  | restart (F5)            | the ledger records the path; the new execd adopts the cgroup, and kills and removes one its ledger does not name                                                                                                                                            | the group and the mark, as ever                         |

  A job that ended removes its cgroup (`rmdir` once empty, `fence::release`), and a stop of execd (`SIGTERM`) removes every
  job's; a `SIGHUP` restart keeps them with the jobs. The end waits on `cgroup.events` through the server's one `inotify`
  instance (`tail::Hub`), with the 5 s tick as the backstop for a watch that cannot be made, so an idle fenced job costs no
  wake-ups and an end follows the last exit by the kernel's notification, not a scan. `fenced` reads the job's own record, so
  a job adopted after a restart whose cgroup is gone reports `false` from then on and falls back to the scan.
  **Removal never waits on the caller's thread** (`Fence::kill_and_remove`): one `rmdir` is tried at once, and a cgroup
  that is still busy (a dying member) is retried for about a second on a thread of its own. This matters because a
  one-shot's lease is dropped on the runtime's only thread. A give-up is logged with the job's mark, and the next
  start's orphan sweep finds the cgroup (with a ledger). A stop of execd waits for the removals in flight.
  **A spool that cannot be removed** is logged with its mark and stays under it, where the next start's sweep
  (`Spool::retain`) tries again (`tests/cleanup.rs`).
- **The named parent.** With `EXECD_CGROUP_PARENT` everything execd starts for a caller is born under that cgroup and none of
  it in execd's: a job, a one-shot and a stream in cgroups of their own inside it; a terminal's keeper in its job's cgroup
  (the job's kill must reach it and the session it starts, and it is the job's work); the run-as file helper, `tar`, `mkdir`
  and the archive apply's `sh`, and a job or command that could not be fenced, in the parent itself. A memory limit there
  then covers all of it and not execd. It is structural: `proc::spawn` and `proc::spawn_oneshot` are the only starts, each
  takes the `Join` that only `fence::Base` makes, and `tests/spawn_sites.rs` lists every spawn in the crates so a new one
  turns it red. execd checks at start that the directory is on `cgroup2`, that a cgroup can be made and removed under it,
  and that a process can move into it (a probe), and refuses to start otherwise; a child that cannot move in later fails
  its start. Do not enable domain controllers for the parent's children (`cgroup.subtree_control`): no process could join
  it. Recovery adopts and sweeps under the same base. Where execd's own `oom_score_adj` is below 0 (the deployment
  protects it from the OOM killer), every child's is put back to 0 before it execs. A child that joins a cgroup by
  `pre_exec` (a job, a helper) costs a `fork`; a one-shot and a stream do not. `tests/cgroup_parent.rs` drives each path
  (red under `mut_unfenced_left_outside` and `mut_oom_score_inherited`).

- **The end of a job.** (An unfenced job; a fenced job's end is its cgroup's, above.) A job ends when its group is gone _and_ no live process carries its mark (`proc::job_gone`, and
  `job_gone_owned` for a job this server spawned). The mark is read from `/proc/<pid>/environ`, one `openat` and one read per
  process on the box: measured at 679 file opens of a 13.0 ms cycle over 329 processes, 1 483 and 28.7 ms over 731, while
  `list` and `read` did not move (`benches/proc_scan.py`). So where execd is the subreaper it answers the common end from the
  kernel's own child list instead: every process of a job it spawned inherited the mark from that spawn and therefore descends
  from execd, a live process's ancestors are live, so the topmost is a live child of execd (or one died and the survivors were
  adopted by the subreaper, which is execd again) — and a `waitid(P_ALL, WEXITED|WNOHANG|WNOWAIT)` that answers `ECHILD`, no
  child at all, therefore says nothing of the job is running. `WNOWAIT` is `waitid`'s (a `waitpid` with it is `EINVAL`), and
  without it the check would collect a status the reaper must deliver. That path is 0 file opens and 0 allocations in `proc.rs`
  per cycle (`benches/proc_scan.py --assert-proc-opens 1 --assert-flat 1.3`). The scan is still the answer whenever the child list
  is not empty (another job, a terminal's keeper, anything execd adopted — which is exactly what a living stray is), for a job a
  restart adopted (not this process's descendant at all: `supervise_adopted`), and for everything that must _name_ processes
  (`kill`, `wipe`, `survivors`, `terminals`). The scan alone — what execd always did before this existed — is kept as the
  test-only mutant `mut_end_scan_always`, so the before state stays measurable without staying in the binary. The one difference it makes: a process that carries the mark without being a descendant of execd — a client can read
  a job's mark off the wire and put it on a process of its own — no longer holds that job open.
  `a_marked_process_that_is_no_descendant_does_not_hold_the_job_open` pins both halves of that, with the knob on and off.
  With a ledger a job is the keeper's child, not execd's, and execd's child list says nothing of it: the keeper, the
  subreaper of all it started, says in the message that ends the shell whether it had any other child; else the scan.
  The scan behind the fallback reuses one path buffer, one mark buffer and one read buffer (`proc::Scratch`) instead of a
  `format!` and an `fs::read` per process, so its allocations do not grow with the box either: the blocks valgrind attributes
  to `proc.rs` per cycle went from 5 755 at 333 processes and 13 437 at 733 to 307 and 309 — flat, and made of the thread and
  channel `off_runtime` starts per cycle, not of the scan.
- **Reaping.** execd reaps every child itself, like an init, and tokio's own child handling is never used (it would race).
  A command is spawned with std's `Command`, which never waits for a child, its pipes become async descriptors, and its exit
  status comes down a oneshot channel. The reaper task runs a pass at start and after every `SIGCHLD`: it calls `waitpid` until
  nothing is left, looks each pid up in the table of children execd spawned and hands the status to its waiter. Where execd is
  the subreaper (the binary) the pass is `waitpid(-1)`, so an adopted orphan is reaped the moment it exits and a pid not in the
  table is an orphan, reaped and forgotten; elsewhere (a host that embeds `execd::serve` and owns other children) the pass
  collects only the pids in the table, so it never takes another's exit status. A pass makes a few `waitpid` calls and reads
  nothing from `/proc`, whatever the host's process count and however many short processes a build starts. A spawn may not
  have entered its child in the table yet, so a pass collects a pid it does not know (`waitpid(-1)`) only while no spawn is
  under way (`BIRTHS` held exclusively); while one is, the pass collects the pids in the table and leaves the rest. The table is
  locked from the `waitpid` to the delivery, because a pid is reused as soon as it is collected. Where spawns have overlapped
  for 200 ms (`ORPHANS_WAIT`) the reaper asks for `BIRTHS`, which is fair, so new spawns wait for those under way; it gives up
  after another 200 ms, so a spawn stuck on a disk delays orphans and nothing else.
- **Spawns are off the serving thread.** A spawn takes as long as the child's `exec`, which reads the program from disk:
  measured on one busy CPU, tens of milliseconds, and as long as the disk on a stuck one. So `proc::spawn` and
  `proc::spawn_oneshot` run on threads of their own (`proc::on_spawner`), at most `SPAWNS_AT_ONCE` = 8; the rest wait their
  turn. A thread waits `SPAWNER_IDLE` = 100 ms for the next spawn and ends, so a run of spawns pays for one thread and an
  idle execd has none. A spawn's end wakes the reaper only when a pass left something for it (`OWED`). A job started without
  a state directory costs about 0.25 ms more CPU than a spawn on the runtime thread did: `std` forks there, copying page
  tables, and, as we guess, the pages the runtime writes meanwhile fault. What a spawn needs to outlive its caller goes with it: a one-shot's cgroup lease is given
  back only after the child is born, and a child whose caller is gone by then is killed (`proc::Born`). A shutdown ends the groups there are, then waits
  up to 1 s (`BIRTHS_GRACE`) for the spawns under way, whose children end as they enter the closed set. No child has a parent-death signal, which would be
  tied to the thread that made it.
- **Runtime.** One thread: a tokio `current_thread` runtime. execd moves bytes between sockets and pipes and waits on timers and
  child exits; the little CPU work it has (copying, base64) is about 1 GB/s on one core, more than a sandbox's commands write.
  `EXECD_WORKER_THREADS` sets it: unset or `1` is one thread, `0` one worker per CPU, `N` N workers. The reaper's `waitpid` passes
  run inline, since they take microseconds; a scan of `/proc` and a spawn go to threads of their own.
- **Shutdown.** `SIGTERM` or `SIGINT` (a stop) stops the accept loop, drops every open connection (which drops every in-flight
  handler, and with it the guard that kills that handler's group), ends every job (`SIGTERM`, then `SIGKILL` after 300 ms) and
  kills every command, ledger or not, and exits. `SIGHUP` (a restart) decides every group by `job_kernel::shutdown_of`: commands
  are killed; jobs are left running and kept in the ledger when there is one, killed when there is not (see "A job's output is a
  file; a shutdown leaves its groups"); and exits.
- **Embedding.** The library never sets a subreaper. `serve` starts its own reaper (it listens for `SIGCHLD`); a host that
  wants the PID 1 duties calls `become_subreaper` first, as the binary does.

## Bounds

Every buffer, map, file, task and connection execd holds, what bounds it, what frees it, and what happens under N concurrent
cold callers. No limit here is invented: each is the spec's, the agent's own, or a number read from the kernel.

| what                          | bound                                                                                                                                                                                                                                                                     | derivation                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | freed by                                                                          | N concurrent cold callers                                                                                                                                                                         |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Request body                  | 91,575,640 bytes (`MAX_REQUEST_BYTES`)                                                                                                                                                                                                                                    | The agent's largest request is a file's content as `stdin_base64`: the biggest file it writes is an edit's, `MAX_EDIT_BYTES` = 64 MiB, which is `ceil(64 MiB / 3) * 4` = 89,478,488 bytes of base64. Plus 2 MiB, Linux's default `ARG_MAX`, for the command and arguments the kernel itself refuses past.                                                                                                                                                                                                                                                                                                          | The handler returning                                                             | N times the cap, held only while parsed; the callers are the agent's own tool calls. Over the cap: `413`, read stops at the cap, and `Content-Length` over it is refused before any byte is read. |
| one-shot captured output      | 16 MiB (`MAX_RESPONSE_BYTES`) across stdout and stderr                                                                                                                                                                                                                    | The agent refuses a bigger answer (`DEFAULT_MAX_RESPONSE_BYTES`), and a JSON string is never shorter than the bytes it encodes, so nothing the agent would have accepted is lost. Past it, output is read and dropped so the command never blocks, and the answer is a `422` that says the command ran and its output was too large; a prefix is never answered as the result. Stdout and stderr take from that one counter by compare-and-exchange, so concurrent readers cannot both keep the same remainder.                                                                                                    | The answer being built                                                            | N times 16 MiB at the worst                                                                                                                                                                       |
| one-shot stdin                | the decoded request body                                                                                                                                                                                                                                                  | already counted in the request body                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | the handler returning                                                             | as above                                                                                                                                                                                          |
| streams buffers               | two 64 KiB read buffers, one frame in each of two depth-1 channels, hyper's write buffer (400 KiB, its default)                                                                                                                                                           | A frame carries at most 64 KiB (the spec). Depth 1 is the least that lets the next frame be built while the last is written; nothing observable depends on it.                                                                                                                                                                                                                                                                                                                                                                                                                                                     | the stream ending                                                                 | N streams hold N times a few hundred KiB. A stalled client holds the same, and stalls its command.                                                                                                |
| Settle on exit                | 100 ms quiet on the pipe (measured by the reader, not by whoever waits for it), or what the pipe held at the exit (`FIONREAD`, not its nominal `F_GETPIPE_SZ` size: a pipe can hold more) plus 64 KiB of late writes                                                      | The spec's grace is 100 ms (the client's). What a command wrote and had not had read is in its pipes when it exits, however much that is.                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | the readers finishing                                                             | one timer per exiting stream                                                                                                                                                                      |
| Leftover wait                 | until a `SIGCHLD`, with a 5 s fallback, while a shell has exited and its group lives                                                                                                                                                                                      | The reaper collects execd's children at once, so the last member of a group is nearly always collected and a waiter is woken for it; the slow tick (a heartbeat period) covers a zombie whose live parent is neither execd nor in the group, and only sets how late that is noticed. Without a subreaper (an embedding host) it polls every 50 ms.                                                                                                                                                                                                                                                                 | the group emptying, the deadline, or the client leaving                           | one `/proc` scan per 5 s tick per waiting stream, only while leftovers live                                                                                                                       |
| Heartbeat                     | every 5 s of silence, or the request's own `Keepalive-Ping-Interval` (1 to 240 s)                                                                                                                                                                                         | The spec.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | the stream ending                                                                 | one timer per stream                                                                                                                                                                              |
| Stream lifetime               | the command's `timeout_ms` (a job stream has none)                                                                                                                                                                                                                        | The spec: the endpoint enforces it and kills the group. A request without `timeout_ms`, or one too large to represent, waits 30 years, tokio's own "never".                                                                                                                                                                                                                                                                                                                                                                                                                                                        | the deadline, the client leaving, or the command ending                           | bounded by the clients                                                                                                                                                                            |
| Job output                    | the last 8 MiB per job (`JOB_OUTPUT_RETENTION`), in whole chunks of 64 KiB **on disk** (`EXECD_JOBS_DIR`), so between 8 MiB and 8 MiB plus one chunk, in one file at a 72 KiB stride a chunk (`ring/chunks`); in memory, one unfinished chunk and one byte per full chunk | The spec: the endpoint keeps at least the last 8 MiB.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | a chunk's eviction; the job's `remove`, `kill` with `remove`, or `wipe`; shutdown | 256 MiB over the running jobs ("Running jobs: one total")                                                                                                                                         |
| Job table                     | one entry per job started and not removed                                                                                                                                                                                                                                 | The agent keeps at most `MAX_YIELDED_JOBS` (4) + `MAX_INTENDED_JOBS` (8) running and `MAX_ENDED_JOBS` (8) ended per session and removes them with the session, so a session holds at most 20 entries. execd adds no second limit; an ended job whose client never removes it stays until execd exits.                                                                                                                                                                                                                                                                                                              | `remove`, `wipe`, `kill` with `remove`                                            | N sessions hold N times 20 entries, 160 MiB of files at the floor                                                                                                                                 |
| Job `read`                    | at most the output held                                                                                                                                                                                                                                                   | A read cannot ask for more than the ring has.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | the answer being sent                                                             | N answers of at most 8 MiB plus a chunk, base64 encoded                                                                                                                                           |
| Job tail                      | one task per job                                                                                                                                                                                                                                                          | It reads the job's two spool files into the ring and ends with the job: the group is empty and the files are read to their ends. Its spool holds the unread bytes plus under 64 KiB per stream.                                                                                                                                                                                                                                                                                                                                                                                                                    | as stated                                                                         | 2N tasks for N running jobs                                                                                                                                                                       |
| Job supervisor                | one task per job                                                                                                                                                                                                                                                          | Ends when the shell has exited, its group is empty and the end is recorded.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | the end                                                                           | N tasks for N running jobs                                                                                                                                                                        |
| Callback attempts             | one in flight per job, 30 s each, 12 per count                                                                                                                                                                                                                            | N16, N18: a count is over within 723 s however the receiver behaves.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | the verdict, the 12th failure, a new `keep`, or the job's removal                 | N attempts at once, one request each, none pooled                                                                                                                                                 |
| Callback client               | one `reqwest` client, built on the first attempt, with no idle connection kept                                                                                                                                                                                            | A deployment that never keeps a job with `notify` never builds it. A token never sits on a pooled socket.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | process exit                                                                      | built once                                                                                                                                                                                        |
| Process groups registered     | one pid per running command or job                                                                                                                                                                                                                                        | The OS bounds how many processes can run (`pids.max`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | the command or job ending                                                         | N entries of 4 bytes                                                                                                                                                                              |
| Children table                | one entry per child execd spawned and has not yet seen exit                                                                                                                                                                                                               | The OS bounds how many processes can run (`pids.max`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | the reaper collecting the child                                                   | N entries (a pid and a oneshot sender)                                                                                                                                                            |
| Connections                   | one task and one socket each, and the requests in flight capped by the next row                                                                                                                                                                                           | The soft `RLIMIT_NOFILE` is raised to the hard limit at start (logged; idempotent). When accept fails with `EMFILE`/`ENFILE` the loop releases a spare descriptor, answers up to 64 waiting connections `503` (`out of file descriptors`) and closes them, then pauses 100 ms; a connection with no complete request head for 60 s is closed (twice the agent's 30 s idle pool timeout); a peer that answers nothing for two heartbeat intervals is dropped (`http::peer_lost`).                                                                                                                                   | the client closing, the head timeout, a lost peer, or a shed                      | bounded by the clients and the descriptor limit                                                                                                                                                   |
| Requests in flight            | `stream_limit` of the soft `RLIMIT_NOFILE`, or `EXECD_MAX_STREAMS`                                                                                                                                                                                                        | An eighth of the limit (at least 64) stays for the listener, the inotify instance, the ledger, the spare and idle connections; the rest is shared at 4 descriptors a request (measured: 3 a stream or one-shot, 4 a job start; a job that has written a full chunk holds one more, its pack's, and a running job one more for its time index's, `times`; an ended job holds none), never below 1. One past it is answered `503` with `retry-after: 1` and holds nothing; `/livez` is not counted. Admission is one lock over the count and the retirement gate (`src/admit.rs`, `execd_jobs::retire`, loom models) | the request finishing, or its connection going                                    | refused, not queued: a client acts on a 503, an unanswered socket is the bug                                                                                                                      |
| HTTP/2 streams per connection | 200                                                                                                                                                                                                                                                                       | hyper's default; not set by execd                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | the stream ending                                                                 | as above                                                                                                                                                                                          |
| Logs                          | one line per request, written when it finishes                                                                                                                                                                                                                            | A stream logs once, when it ends.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | the log sink                                                                      | one short line each                                                                                                                                                                               |
| Observer                      | none unless the host sets one                                                                                                                                                                                                                                             | An unset observer costs one branch per event and builds none of its arguments.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | n/a                                                                               | n/a                                                                                                                                                                                               |

### What a stalled client costs

A client that opens a stream and stops reading holds the buffers above, plus its socket's send buffer, and no more memory: the
command blocks on a full pipe and writes nothing further. It also holds its connection and one place among the requests in
flight, so the host never reads execd as idle. `timeout_ms` kills the command, but the stream's last frame still waits to
be read; after an hour with nothing taken execd closes the connection, which ends all of it as any disconnect does. `tests/endpoint.rs` runs a command that
writes 256 MiB against a client that never reads and asserts it stalls and stays stalled.

### What answers gathered whole cost

A logs document and a range of a job's output (`GET /v1/logs`, `GET /v1/jobs/{id}/output`) are built whole before they are
sent, so they share one budget of 8 MiB (`rest/held.rs`). A request takes the most its answer can be before anything is
read, gives back the rest once the size is known, and holds that until the bytes have left execd. Two searches at most
hold room while they read, so a waiting search cannot keep reads that take no turn out. With no room within a search's
wait it is told `503 search_busy`, as a search is. A follower waiting for a line holds nothing. A client that takes
nothing for the body idle limit is cut off and its bytes come back; a slow one that reads is not.
`tests/answer_budget.rs`, red under `mut_answers_unbudgeted` and `mut_answers_never_cut`.

On one vCPU and 512 MiB, 64 tails of 563 KiB at once: peak RSS 41.7 MB without the budget and 13.0 MB with it, p50 770 ms
and 306 ms, none told busy; one caller 10 ms both ways.

An HTTP/2 stream cannot be closed by closing its connection, so it is handed copies of 64 KiB and giving it up lets
go of the answer (`mut_answers_shared_over_http2`). Not covered: what hyper still holds of such a stream (those
copies) stays until the connection ends, and what a connection has delivered is counted over all its streams, so one
other stream that moves keeps a stalled one waiting. The RPC `read` op takes no room.

### How it is tested against a plain process

`tests/differential.rs` generates seeded shell programs (arbitrary bytes on both streams, sizes from 0 to several MiB, stdin,
exit codes, self-kills, background children) and runs each directly with `std::process::Command` and through a real server over
one-shot and streaming. Stdout, stderr, exit code and signal must agree per stream; the spec's allowances (`128 + S`
for a signal in one-shot, a late background write possibly lost in one-shot) are encoded in the comparison. A failure prints its seed
(`EXECD_DIFF_SEED`, `EXECD_DIFF_CASES`) and a shrunk program.

### What the machine failing costs

`tests/faults.rs` runs the real binary and applies each fault to it: a full tmpfs under the jobs directory (mounted with
`sudo -n`; a test fails without it), `RLIMIT_NOFILE` and `RLIMIT_NPROC` lowered on the live process with `prlimit`.

- **Disk full.** A kept job keeps running. Output that cannot be written reads back as a gap (`offset` moves forward, never back,
  and the bytes at it are the bytes written), a refused chunk leaves no file behind, and other jobs, one-shot and streaming are unaffected.
  Output written after space returns is retained again.
- **No descriptors, no processes.** A command that cannot be spawned is an ordinary result on one-shot (`exit_code` 126 with the
  reason) and streaming (a `stderr` frame, then 126); a job that cannot start is `500` and leaves no job behind. `/livez` and the jobs
  already running are unaffected, and everything works again, with no descriptor leaked, once the limit clears. With no descriptor
  left to accept with, the accept loop frees its spare descriptor and answers each waiting connection `503` rather than leaving it in the kernel's queue with no answer (`a_connection_with_no_descriptor_left_is_refused_503_not_left_waiting`); the soft limit is raised to the hard limit at start (`the_soft_descriptor_limit_is_raised_to_the_hard_limit_at_start`). The `/proc` scans that run off the runtime
  (`proc::off_runtime`) fall back to running in place when no thread can be created, since `tokio::task::spawn_blocking` panics there.

### Descriptor exhaustion, the cap on requests in flight, and job output off the runtime

**The gate chain for a request**, in the order it meets each gate, what each enforced before this
change, and what it enforces now:

1. **Accept** (`src/http.rs:316` `accept_loop`). Before: connections were not capped, and an accept
   error logged and paused the loop 100 ms; at `EMFILE` the connections already in the kernel's queue
   got no answer at all. Now, on `EMFILE`/`ENFILE`, the loop takes a spare descriptor (opened from
   `/dev/null`, held before `serve` returns so the idle descriptor count is final by then:
   `tests/spare_fd.rs`), accepts up to `SHED_MAX` = 64 (`http.rs:306`) waiting connections, reads the
   request bytes that have arrived (waiting at most `SHED_WAIT` = 20 ms each), writes
   `503` `{"error":"out of file descriptors"}` with `retry-after: 1`, shuts the connection down, then
   reopens the spare and pauses 100 ms as before. What the client sees: a `503` with a reason, or, for
   an h2c client, a failed handshake. Worst case: a connection whose request arrives more than 20 ms
   after accept, or one beyond the 64th in a round, is closed without the body read; the next round,
   100 ms later, answers it (the kernel queue holds it). `EXECD_SHED_WHEN_OUT_OF_FDS=0` restores the
   old behaviour exactly, and `with_shedding_off_a_connection_past_the_descriptor_limit_waits_as_before`
   holds that (it goes red when the knob is ignored).
2. **Header read** (`http.rs:365` `HEAD_TIMEOUT` 60 s): unchanged; a connection with no complete head
   is closed.
3. **Request cap** (`http.rs:413`, `InFlight::enter_within` `http.rs:517`, the counter in
   `src/admit.rs`). Before: none. Now every request except the health paths and one a route hook
   claims takes a slot by one compare-and-swap; the request that finds the count at the limit is
   answered `503` `{"error":"too many requests in flight (limit N); retry shortly"}` with
   `retry-after: 1`, holds no descriptor and no slot, and is logged `request kind=overload`. `/livez`
   is never counted, so health answers at the limit. Sizing is `stream_limit` (`lib.rs:98`): from the
   soft `RLIMIT_NOFILE` after the raise, an eighth (at least 64) stays for the listener, the inotify
   instance, the ledger, the spare and idle connections, and the rest is divided by
   `FDS_PER_REQUEST` = 4 (measured: a stream or a one-shot 3, a job start 4), never below 1.
   `EXECD_MAX_STREAMS`: unset sizes it, `0` is no cap (what ran before; `max_streams_zero_is_no_cap`
   goes red when the `0` arm is removed), `N` is N. Worst case: at the limit a client is refused
   though descriptors remain, which is deliberate: a refusal is answerable in 1 s, an unanswered
   connection is not.
4. **Spawn** (unchanged): no descriptor for a command's pipes is `exit_code` 126 one-shot, `500` for a
   job start, never a hang (`tests/faults.rs`).

**The soft limit** is raised to the hard limit at start (`main.rs:86` `raise_open_file_limit`):
idempotent (nothing is set when the soft is already the hard, or unlimited), logged either way, never
fatal (a refusal logs and the cap is sized from what the process really has), and inherited by the
commands it starts. `EXECD_RAISE_NOFILE=0` leaves the inherited limit, as before.

**Atomicity.** The cap's admission is a compare-and-swap loop over the counter in `src/admit.rs`,
which is loom's atomic under `--cfg beyond_loom`: `mise run test:loom` explores every interleaving of
two and three racing callers and of a release racing an arrival, and the first four models go red
under a load-then-add version of `enter_within`.

**Job output is written off the runtime.** The reads, ring chunk writes, journal appends and hole
punching (`tail.rs` `Tail::drain_batch`, driven from `jobs.rs` `Tailing::flush`) run on a thread
(`proc::off_runtime`), in batches of up to `tail::ROUNDS` = 16 rounds per file, and each batch holds
one of the eight turns of `DISK_WRITERS` (`Ctx::disk_turn`) — the same turn the retention sweep's
ledger write and unlinks take (`jobs.rs` `sweep`), so there is one gate for all off-loop disk work
and the threads are bounded however many jobs write and sweeps run. Nothing is queued in memory: the
spool file is the queue, written by the output keeper, so a slow disk makes the tail fall behind and the
file grow, and never blocks another connection. A tail that finds no turn waits for one (logged at
debug).

One exception, decided by the kernel (`execd_jobs::tail::lane_take` and `lane_keep`, TR1 to TR3): a job with a
stream open, while fewer than `HOT_LANES` = 4 lanes are held server-wide and a writer turn is free, drains on a
**hot lane**: a thread of its own (`Tailing::hot`, `run_lane`) that holds one of the eight turns for as long as
the reader is attached and sleeps on a condition variable the hub signals when a file is written. A write
reaches the ring with no hop to a pool thread and no wait for a turn (the hop is the largest single wait of
a keystroke, below). Nothing runs on the runtime: a stuck write stalls that thread and nobody else, as on the
pool (`a_stuck_hot_lane_does_not_stall_an_unrelated_caller`). The lane ends, and returns its turn, when the last
reader leaves or the job ends; a job over the bound, or with no free turn, uses the pool as before
(`hot_lanes_are_bounded_and_end_with_their_last_reader`). Order, offsets, the journal's append before a punch,
and what a replay after a crash returns are the same on both paths: one drainer per job at a time, the same
cursors in the same order. A batch that read no full buffer has read both files to their ends and is idle
without a further round of empty reads.

The pool is a constant, not a knob. It bounds disk queue depth — how many writes are outstanding
against the disk at once — not CPU, because each writer is a blocking thread that spends its time in
`write`; eight is the depth the measurements above and every shipped default were taken at. There is
no "write on the runtime" mode to select: that was the bug this change fixes (a stuck write held the
runtime thread and every caller with it), and it lives on only as the test-only `mut_tail_write_inline`
mutation, under which `a_stuck_output_write_does_not_stall_an_unrelated_caller` goes red.

A job's **end** is recorded after its last flush (`supervise_after` → `flush`), so a disk that stops
answering defers that job's `ended` state, and its retention, until the disk answers again. It defers
no other job's end and never stalls the runtime; before this change the same wait ran on the runtime
and stalled every caller instead.

**The retention sweep takes the same turn.** Its decision is made in memory first (the output is
evicted and the spool taken), then `Ctx::disk_turn` before the closure that writes the ledger and
unlinks: with every turn held by a stuck batch, the decision shows at once (a read is a gap) and its
durable side waits, bounded by the disk answering. It is one pass at a time by construction (one
retention task, sequential sweeps), and the ledger-before-unlinks order is unchanged. The ordering
across a crash is `tests/retention.rs` `a_crash_after_the_ledger_write_leaves_no_spool_behind`
(`sweep_after_save=exit`); the turn is `a_retention_sweep_waits_for_a_disk_writer_turn`, red when
`disk_turn` is deleted.

**Ordering and durability** are the ones the ring and the journal already had: one tail task per job,
one batch at a time, the journal appended before the batch punches the spool's bytes, and nothing
else writes the ring. Ordering across batches is covered by
`output_past_one_batch_keeps_its_order_and_every_byte` (4.9 MB through a stuck disk, every byte once,
contiguous offsets), which goes red when a batch advances its offset short of what it read; durability
across a crash is `tests/restart.rs` (`a_client_resumes_at_its_offset_across_a_crash_with_no_gap`),
which goes red when the journal append is removed.

**Tests** (`tests/faults.rs` unless named):
`a_stuck_output_write_does_not_stall_an_unrelated_caller` (red under `mut_tail_write_inline`);
`writer_threads_are_bounded_to_eight_and_the_rest_wait` (red without the semaphore, and red if
`EXECD_DISK_WRITERS` is ever read again);
`output_past_one_batch_keeps_its_order_and_every_byte`;
`a_connection_with_no_descriptor_left_is_refused_503_not_left_waiting`;
`with_shedding_off_a_connection_past_the_descriptor_limit_waits_as_before`;
`a_request_past_the_cap_is_answered_503_with_a_reason_and_recovers`; `max_streams_zero_is_no_cap`;
`a_stingy_descriptor_limit_sizes_the_cap_and_every_stream_is_answered` (soft 64, hard 128, so the
raise and the sizing are seen on a limit this machine does not have);
`the_soft_descriptor_limit_is_raised_to_the_hard_limit_at_start`;
`with_raise_nofile_zero_the_soft_limit_is_left_as_inherited`; `stream_limit` (in `lib.rs`) and the
`admit` loom models. A stuck disk is a director holding
`tail.batch`, which also says how many batches are held and the most there ever were. No test sleeps to reach a
state.

## Deviations from the reference mock

The reference mock in `crates/test-support` (`exec_mock`) now runs this code for its conforming configuration. It was a test
double, and these are the places this crate differs from it on purpose:

- A real HTTP stack (hyper) replaces a hand-rolled request parser, so HTTP/1.1 keep-alive, chunked request bodies and HTTP/2
  work.
- Liveness and kills are syscalls; the mock spawned `kill`.
- Channels are bounded; the mock's were unbounded, so a slow client grew its memory without limit.
- A one-shot command is killed after it has answered, as the spec says it SHOULD be. The mock left it running.
- A command killed by a signal answers `exit_code` 128 + the signal in one-shot, as `shell_exit` does; the mock answered `-1`.
- one-shot output is capped at what the agent would accept (`EXECD_MAX_RESPONSE_BYTES`), and past the cap the answer is a `422` saying the command ran; the mock buffered all of it.
- Job output is a set of chunk files, not a `Vec` drained on every read of the pipe (see "Job output on disk").
- A job's table entry is the claim on its id, taken before the process is spawned, so two starts of one id cannot both run.
- The orphan reaper, the subreaper, the signal-driven shutdown and the request limit exist only here.

## Performance

execd against the endpoint it replaces, measured by `benches/exec_compare.rs` over HTTP on loopback. **A** is
`beyond-ai-demo exec-stub` built from `origin/main` at 0b1ac87b, before execd (the reference mock); **B** is `execd` from this
branch. Both are release builds started with the same flags on fresh root and home directories. The run is 5 rounds; in each,
A and B run the whole battery back to back, in alternating order (AB, BA, AB, ...), so drift in the load of this shared host
lands on both. Spreads below are the lowest and highest per-round median (latencies) or the lowest and highest round
(throughput, CPU). Date 2026-10-25, AMD Ryzen 7 255 (16 threads), Linux 6.12, a host running other work (load average 7 to 9).
Per-round summaries (n, p50, p90, p99, max, mean) are in `benches/results/2026-10-25-sandbox.json` and `benches/results/2026-10-25-host.json`; `EXEC_BENCH_RAW=1` keeps every sample, outside the repository.

To rerun: build the baseline from a checkout of the commit before execd (`cargo build --release -p beyond-demo`), then

```sh
EXEC_BENCH_A=/path/to/beyond-ai-demo mise run bench:execd:sandbox   # the numbers below, first table
EXEC_BENCH_A=/path/to/beyond-ai-demo mise run bench:execd           # on the host as it is, second table
```

`bench:execd:sandbox` runs the same harness in a fresh PID namespace, where `/proc` lists a few processes, as it does in the
sandbox execd is built for. The baseline answers every request with `Connection: close`, so it cannot hold a kept-alive
connection; its sequential round trips include a connect on each request, and the "new connection each" row gives execd the
same.

### The `list` and `read` answers, without a `Value` tree

Both ops used to build a `serde_json::Value` per row and per frame and then serialize the tree again. This is the count that
mattered: the runtime thread paid it per request, and `/livez` queued behind it.

Measured on this repository's release build of the binary (symbol-ful, `strip=false`, the same code as the shipped profile) on a
4-CPU box, a table seeded through the ledger so both builds answer the same rows, 200 `list`s and 100 `read`s per row
(`~/.capy/work/perf/answer_perf.py`, `allocs.sh`; DHAT counts are the difference between a run of 2 ops and one of 22, so they
are that op's own cost). Counts travel; the milliseconds are this box's, which is faster than the one CAPY-9's `/proc` numbers
came from.

| op                                                   | allocations    | bytes allocated     | `p50`          | `p95`          | `/livez` behind it (`p50` / `max`) |
| ---------------------------------------------------- | -------------- | ------------------- | -------------- | -------------- | ---------------------------------- |
| `list`, 1 024 ended entries (512 rows)               | 29 461 → 2 084 | 3 226 713 → 382 472 | 1.62 → 0.32 ms | 1.70 → 0.36 ms | 1.61 / 3.23 → 0.32 / 0.40 ms       |
| `list`, 4 096 ended entries (512 rows, `more` 3 584) | 29 461 → 2 083 | 3 226 711 → 382 440 | 1.82 → 0.53 ms | 1.84 → 0.56 ms | 1.84 / 2.29 → 0.55 / 0.62 ms       |
| `read`, 64 KiB window                                | 60 → 49        | 571 509 → 221 959   | 0.19 → 0.19 ms | 0.20 → 0.20 ms | —                                  |
| `list`, empty table (the whole request)              | 20 → 17        | 2 444 → 1 816       | —              | —              | —                                  |

Peak RSS after 200 `list`s of the 1 024-entry table: 10 352 → 7 200 KiB, the 3.1 MB difference being one
list's garbage that used to be materialized.

The wire did not move: the same table answers 163 733 B at 1 024 entries and 163 711 B at 4 096, from both builds, byte for
byte (`~/.capy/work/perf/diff_answers.py`: 34 answers per table — the list, `read` of one row of each shape at five windows, and
a `read` of a job that is not there — compared as bytes between the two binaries). The shapes a seeded table cannot carry (a
running row, a live terminal, the `ended` of a job the restart sees) are pinned in the crate instead, by
`jobs::answer_tests`'s fixture matrix and its eight mutants; a live table's answers are compared by
`~/.capy/work/perf/live_diff.py` (real 300 KB of output read back as base64 with its stderr ranges, `code`, `signal`, `pty`,
offsets and state — every field a `read` answer has), with only a `list` row's `mark`, `started` and `ended` masked, because
those three are a random draw and the wall clock.

What is left of the `list` count is not the answer: 2 050 of the 2 084 blocks are the table snapshot, two `String` clones per
cell (`Table::in_scope`, which also serves `kill` and `remove`, and is proven in Verus), so the answer itself costs the one
`Vec` its bytes are written into. `read`'s 221 959 B for a 64 KiB window is that window, the 87 896 B answer buffer it is
encoded into, and the ring's own chunk and bitmap reads — one copy of the payload, where there used to be three. Neither op
allocates per field or per row model; a `read` does not allocate per base64 chunk (it encodes through a 4 KiB stack buffer).

The trade to name: `read`'s latency is unchanged (0.19 ms both ways), so this is purely a CPU and garbage cost taken off the
runtime, and it shows where the runtime was actually busy — `list`'s 5× and the `/livez` stall behind it, which is what a
sandbox's probe and its next `attach` used to wait on.

### Job stdin, streams, signal and env (`benches/jobs_stdin.py`)

Loopback, keep-alive HTTP/1.1, release builds, n = 2000 per row, 3 rounds with the baseline (`f8dd7249`) and this tree alternating
per round (so drift lands on both); date 2026-11-17, load average 17 to 19 from other work on the host (runnable threads 1 to 3
at start and end), exclusive `homelab-live`, `instd-suite` and all `rust-build` slots held. Raw JSON: `benches/results/2026-11-17-jobs-stdin.json`.

| bar        | measure                                                                                                                                                          | result (p50 / p95, per-round medians)                                                                                                                                                                                       | verdict                                                                                                                                                                                                                                                                               |
| ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| B1         | `list` op, keep-alive                                                                                                                                            | new 0.047-0.049 / 0.064-0.080 ms; baseline 0.047-0.054 / 0.055-0.077                                                                                                                                                        | baseline                                                                                                                                                                                                                                                                              |
| P1         | `write` 1 KiB to a `cat >/dev/null` job                                                                                                                          | 0.052 / 0.069 ms against B1 0.050-0.072 / 0.056-0.095 (the same run's `list`): about 1.0-1.05 x                                                                                                                             | met (<= 1.15 x, <= 1.5 x)                                                                                                                                                                                                                                                             |
| P2         | `write` 1 KiB, until the bytes arrive on an open `attach`                                                                                                        | 0.065 / 0.084 ms = 1.3 x / 1.5 x B1                                                                                                                                                                                         | met (<= 2 x, <= 3 x): no polling tick                                                                                                                                                                                                                                                 |
| P3         | 1 GiB as 128 KiB writes, 8 in flight on ONE h2c connection (`benches/jobs_stdin_h2.rs`), `cat >/dev/null`; B3 = one 16 MiB one-shot stdin on the same connection | 684-734 MiB/s against B3 181-211 MiB/s: 3.2-3.8 x B3                                                                                                                                                                        | met (>= 0.7 x). A one-shot is bounded by one request's JSON + base64 + one spawn; writes pipeline, so the constraint of P3 is the same JSON + base64 per request, not the pipe, which stays 64 KiB. Load 14-15, 1 to 4 runnable threads                                               |
| P4         | threads and fds, 10,000 writes                                                                                                                                   | 1 thread, 17 fds before and after                                                                                                                                                                                           | met                                                                                                                                                                                                                                                                                   |
| P5 idle    | 100 idle jobs: what `stdin_open` adds per job                                                                                                                    | +0.6 KiB per job (38.8 against 38.2 KiB without `stdin_open`). The 4 KiB bar is the cost stdin adds, by ruling; a job's own 38 KiB (two pump buffers, a table entry; 46.5 KiB on the baseline) is not stdin's               | met                                                                                                                                                                                                                                                                                   |
| P5 stalled | a job that never reads, N queued 128 KiB writers, RSS growth after 3 s and 13 s                                                                                  | N = 0: 0 KiB; 1: 164; 4: 888; 8: 1568; 16: 2980 KiB = 186 KiB per writer = 1.45 x the payload, flat from 3 s to 13 s (the 4-copy build before: 516 KiB per writer = 4.1 x). 16 writers cost 2.9 MiB against the 8.0 MiB bar | met with room (36% of the bar). A queued write holds its decoded bytes and a small header: the body is read into one buffer sized by `Content-Length`, parsed, dropped, and a write's base64 text is decoded once in `jobs::serve` and removed from the request before anything waits |
| P6         | idle wakeups, 100 stdin-open jobs, 20 s                                                                                                                          | 0.0 switches/s (baseline 0.0)                                                                                                                                                                                               | met                                                                                                                                                                                                                                                                                   |
| P7         | one-shot `true`; job start + read + remove; one-shot `cat` with stdin                                                                                            | 0.94-0.99 / 1.14-1.19 ms vs 0.95-0.97 / 1.17-1.18; 9.3-10.5 ms vs 9.5-10.0; 1.10-1.13 vs 1.08-1.14 ms                                                                                                                       | within noise                                                                                                                                                                                                                                                                          |

### Sandbox-like host (few processes in `/proc`)

| metric                                              | N (each side) | A: reference mock         | B: execd                  |
| --------------------------------------------------- | ------------- | ------------------------- | ------------------------- |
| one-shot `true`, sequential p50 / p99 / max         | 2000          | 0.53 / 1.04 / 11.6 ms     | 0.55 / 1.05 / 1.2 ms      |
| one-shot `cat` of 4 KiB, sequential p50 / p99 / max | 2000          | 0.63 / 1.23 / 10.5 ms     | 0.64 / 1.19 / 1.7 ms      |
| one-shot `true`, new connection each p50 / p99      | 2000          | 0.57 / 1.07 ms            | 0.63 / 1.07 ms            |
| one-shot `true`, 16 concurrent p50 / p99 / max      | 3200          | 0.89 / 5.3 / 36 ms        | 2.8 / 53 / 128 ms         |
| one-shot `cat` of 4 KiB, 16 concurrent p50 / p99    | 3200          | 1.06 / 2.3 ms             | 2.7 / 56 ms               |
| time to first frame p50 / p99 / max                 | 200           | 2.25 / 2.94 / 13.5 ms     | 0.49 / 1.54 / 1.9 ms      |
| kill on disconnect, whole group gone p50 / p99      | 50            | 1.20 / 2.13 ms            | 1.12 / 2.16 ms            |
| stream `/dev/zero`, 1 GiB, decoded MB/s             | 5             | 954 (740 to 1088)         | 1396 (426 to 1409)        |
| stream random file, 1 GiB, decoded MB/s             | 5             | 958 (809 to 1026)         | 1396 (491 to 1461)        |
| server CPU per GB, zeros                            | 5             | 2.08 s (1.89 to 2.50)     | 1.29 s (1.29 to 1.77)     |
| server CPU per GB, random                           | 5             | 1.88 s (1.74 to 2.23)     | 1.14 s (1.09 to 1.66)     |
| RSS idle after start                                | 2             | 5.9 MiB                   | 5.9 MiB                   |
| RSS with 100 idle streams (`sleep 30`)              | 2             | 15.3 MiB                  | 11.9 MiB                  |
| peak RSS, 16 slow readers of 256 MiB streams        | 1             | 9838 MiB (VmHWM 9920 MiB) | 33.5 MiB (VmHWM 33.6 MiB) |

Read this table as follows.

- The sequential one-shot round trip is a tie: the median differs by 0.02 ms and the per-round medians overlap (A 0.44 to 0.75, B
  0.52 to 0.68). B's slowest request was 1.2 ms; A's was 11.6 ms.
- Streaming is faster and cheaper: B moves about 1.4 GB/s against about 1.0 GB/s and spends about 40% less server CPU per GB.
  The throughput minimums (426 and 491 MB/s) are single rounds that overlapped another session's load on the host; the other
  four rounds are 1246 to 1461 MB/s.
- A slow reader shows backpressure: 16 clients reading 256 MiB streams at about 1 MB/s each make A buffer them in memory (9.8
  GiB at the sample peak) and leave B flat at 33.5 MiB.
- Concurrent one-shot was **slower** in B when this table was measured: 2.8 ms against 0.9 ms at the median, and a p99 of 53 ms
  against 5 ms (one of B's five rounds was hit by other work on the host: its median was 22.7 ms, the other four 2.5 to 3.2
  ms). The cause was `proc::spawn` holding a global lock across the spawn, so concurrent commands spawned one at a time. It is
  fixed; see below.
- Kill on disconnect is a tie at about 1.1 ms (the harness polls every 0.5 ms on a 1 ms timer, so differences under 1 ms are
  not resolved). The spec allows 10 s.

### What a busy `/proc` cost, and the fix

The first measurement (above, and the "before" columns below) found execd's round trip growing with the number of processes on
the host. The orphan reaper scanned all of `/proc` on every `SIGCHLD`, holding the `OWNED` lock for the whole scan; the next
spawn and the exiting command's own `Proc` drop both take that lock, so the scan sat on the critical path of every request, at
about 10 us for each process visible. With the reaper's task disabled, a sequential `true` on this host fell from 24.2 ms to
0.45 ms, and `strace` showed the response landing right after the scan's `getdents64` and per-pid `stat` reads. The same scan
ran at 20 Hz for every stream whose command had left a process behind. The fix is in "Process model" (the reaper and the
liveness check read execd's own children; spawns hold a lock shared and the reaper holds it exclusively only around one
`waitpid`).

Before and after, same harness, 5 rounds with A and B interleaved. After: 2026-10-25, `benches/results/2026-10-25-*-reaper.json`.
Before: `benches/results/2026-10-25-{sandbox,host}.json`. Each cell is B's p50 / p99 in ms against the reference mock A in the
same run; N is per side.

| `true` sequential                   | N    | A, after    | B, before   | B, after    |
| ----------------------------------- | ---- | ----------- | ----------- | ----------- |
| 2 processes in `/proc`              | 1000 | 0.76 / 1.48 | 0.55 / 1.07 | 0.44 / 0.90 |
| plus 100 idle `sleep` processes     | 1000 | 0.45 / 1.08 | 1.67 / 4.1  | 0.43 / 0.88 |
| plus 1000 idle `sleep` processes    | 1000 | 0.43 / 0.98 | 10.2 / 29.5 | 0.41 / 0.88 |
| this host as it is (2471 processes) | 2000 | 0.54 / 1.00 | 25.5 / 53.3 | 0.45 / 1.10 |

| host as it is (2471 processes) | N    | A, after   | B, before   | B, after    |
| ------------------------------ | ---- | ---------- | ----------- | ----------- |
| `true`, 16 concurrent          | 3200 | 0.88 / 3.4 | 55.3 / 106  | 0.87 / 1.7  |
| `cat` of 4 KiB, 16 concurrent  | 3200 | 1.10 / 3.6 | 57.0 / 108  | 1.07 / 2.2  |
| time to first frame            | 200  | 1.89 / 2.9 | 25.7 / 53.1 | 0.43 / 0.88 |

| `true`, 16 concurrent, 2 processes in `/proc` | N    | A, after   | B, before | B, after   |
| --------------------------------------------- | ---- | ---------- | --------- | ---------- |
| p50 / p99                                     | 3200 | 0.93 / 7.6 | 2.8 / 53  | 0.95 / 2.2 |

Reading these: after the fix B is within the noise of A at every process count (the per-round medians overlap, or B is lower),
and the concurrency-16 gap is closed on a small `/proc` too, which confirms the cause was the lock held across the spawn (and
the scan under it), not anything in the request path. Streaming, RSS and kill-on-disconnect did not change (host run after the
fix: 1418 MB/s zeros and 1441 MB/s random against A's 1042 and 1074; 1.30 and 1.11 server CPU-s per GB against A's 2.09 and
1.79; peak RSS with 16 slow readers 34 MiB against A's 10.0 GiB).

A stream whose command exited leaving a process running (a kept dev server) is polled every 50 ms for the group to empty. The
server's CPU over 30 s with one such stream, on this host (2471 processes), N=1 per side:

| reference mock A | execd before | execd after |
| ---------------- | ------------ | ----------- |
| 1.25 s           | 15.86 s      | 0.25 s      |

Before, that was more than half a core spent for as long as the dev server lived. After, it is a tenth of a percent of a core
(the walk of execd's few descendants every 50 ms, 0.25 s in 30 s) and does not depend on the host's process count; it is not
zero, and the reference mock spends five times as much. That version walked the kernel's `children` files, which need `CONFIG_PROC_CHILDREN`; the Fargate (6.1.188) and E2B (6.1.158)
kernels do not have it, so there it fell back to reading `/proc` on every `SIGCHLD`. It is replaced; see "Reaping without
`/proc`".

### A terminal's keystroke echo

One key written into a terminal running `cat`, timed from the `write` request until the echo arrives on the
attached stream (loopback, one container pinned to four cores, `n = 200` per run, 20 warm-up rounds, builds
interleaved per iteration with a forwarding daemon that keeps no durable output). The key's path, p50 in
microseconds from the client's send, before the change: the request reaches `write_term` at 54; the keeper
has the frame at 72, wrote the master at 83, read the echo at 93, wrote it to the spool at 98; the hub
wakes the tail at 115; the batch starts on a writer thread at 158 (the hop: 38 us p50, 139 us p95 from the
permit to the first read); the frame is built at 173 and sent at 175; the client has it at 200. The
constraint is that hop, then the request itself. Three changes, each on that path and none of them a
decision the kernel does not make:

- a job with a reader attached drains on a hot lane (the kernel's `lane_take` and `lane_keep`, above), already
  awake and already holding its writer turn: the hop is gone;
- a batch that read no full buffer is idle without one more round of empty reads (that round was a second,
  empty hop to a writer thread for every echo);
- the keeper writes a key to the master as soon as the frame arrives instead of after one more `poll`, and
  answers once (it answered twice: before the write, and after it).

p50 / p95 in milliseconds, three runs (a loaded host: `ps -eLo stat | grep -c '^R'` 4 to 19 at the start of a
run, so only the order inside a run means anything):

| run | forwarding daemon | execd before  | execd after   |
| --- | ----------------- | ------------- | ------------- |
| 1   | 0.413 / 0.676     | 0.452 / 0.695 | 0.357 / 0.605 |
| 2   | 0.224 / 0.398     | 0.239 / 0.406 | 0.184 / 0.312 |
| 3   | 0.125 / 0.194     | 0.156 / 0.230 | 0.119 / 0.167 |

`true` (start to exit, p50 ms, after / before: 1.094 / 1.151, 1.015 / 1.057 when execd2 ran the new build
second and first, 0.626 / 0.674) and `echo hi`'s first byte (1.006 / 1.070, 0.564 / 0.602, 0.554 / 0.579): no
change beyond the harness's own position effect.

### What the fence costs and saves (`benches/fence_reads.py`, `benches/fence_latency.py`)

The fence replaces a `/proc` read per process with one read of `cgroup.events` wherever a job's end or members are asked.
Read syscalls execd makes per job cycle (start, end, remove; `syscr` of execd, n = 30 cycles, a release build of `main`
before and of this change after, 2026-11-28, same host):

| box             | before, idle | after, idle | before, one long-lived job | after, one long-lived job |
| --------------- | ------------ | ----------- | -------------------------- | ------------------------- |
| 622 processes   | 20           | 22          | 1 603                      | 22                        |
| 1 314 processes | 20           | 22          | 4 367                      | 22                        |

Idle, a cycle costs two reads more (`cgroup.events`, twice); busy, which is where the child list could not answer and the
scan ran, it no longer grows with the box (before: about 2.5 reads for every process visible, the number the "busy `/proc`"
section above removed from the common case and this removes from the rest).

Latency, p50 / p95 in ms, n = 30 per cell, `benches/fence_latency.py`, a start-to-end-to-remove cycle and a `kill` of a job
holding a shell and a `setsid` sleep (the `kill` includes the 20 ms poll that waits for the job to empty), then the time
from the answer to a `read` that says `ended`. **This host was loaded** (load average 18 to 22, 17 to 22 runnable threads,
well past the 4 a latency measurement asks for), and the same binary ranged from 3 to 15 ms p50 on the cycle between runs,
so these numbers show that nothing got slower by more than the noise, not what it costs:

| cell (box of 1 600 processes) | before p50 / p95           | after p50 / p95            |
| ----------------------------- | -------------------------- | -------------------------- |
| cycle                         | 3.1 / 3.3 to 9.8 / 16.4    | 4.4 / 4.9 to 11.4 / 20.8   |
| `kill`                        | 133 / 198 to 179 / 348     | 127 / 257 to 133 / 166     |
| end after `kill`              | 0.17 / 0.26 to 0.20 / 0.37 | 0.18 / 0.29 to 0.18 / 0.22 |

(Each cell is the range over the two interleaved runs.) The number that does not depend on the load is the read count above.

### Memory

execd runs in every sandbox, so its resident memory is a per-VM cost. Everything here is the shipped artifact: a static musl,
non-PIE (`-C relocation-model=static`), release build, for both the reference mock (A) and execd (B), measured by
`benches/memory.py` (smaps_rollup PSS in KiB, medians of 3 fresh servers, `PR_SET_THP_DISABLE` on the server, so the host's
THP=always does not enter) and `benches/exec_compare.rs`. Raw summaries: `benches/results/2026-10-25-memory.json`. The 16-thread
host differs from a VM; "2 CPUs" rows pin the server with `taskset -c 0,1`.

**Idle, and what each cut is worth** (PSS KiB; each row is one change from the row above unless it says otherwise):

| build                                              | idle PSS | threads | change                                 |
| -------------------------------------------------- | -------- | ------- | -------------------------------------- |
| Rust floor: `current_thread` + hyper, `ok` reply   | 972      | 1       | `examples/floor.rs`, built as execd is |
| C reference: busybox `httpd` (dynamic glibc, host) | 492      | 1       | RSS is 2144; shared libc counts part   |
| reference mock (A)                                 | 3548     | 17      |                                        |
| execd before this change (multi-thread)            | 3104     | 17      |                                        |
| (a) `current_thread`                               | 2844     | 1       | -260                                   |
| (b) lazy notify client                             | 2844     | 1       | 0: already lazy (`OnceCell`)           |
| (c) no log subscriber at all                       | 2352     | 1       | -492, an upper bound; not shipped      |
| (d) (c) and no clap                                | 2068     | 1       | -284 more; not shipped                 |
| (f) PGO, on top of (a)                             | 2544     | 1       | -300 (not combined with (c) and (d))   |
| (e) mimalloc, arena alloc disabled, on top of (a)  | 3252     | 1       | +408; default arena multi-thread: 4044 |

(a) ships. (b) was already true: the callback client is built on the first notify attempt, so nothing of reqwest, rustls or ring
runs at startup. (c) and (d) are bounds, measured by removing the code, not by a replacement: an `EnvFilter` pulls in a regex
engine, and clap's parser accounts for the 284 KiB of (d). Both are now replaced: `src/log.rs` is a one-knob logger and
`src/config.rs` reads environment variables, with no flags at all (see "Footprint of the replacements" below). (f) ships in the
distribution build: `release-execd.yml` and `Dockerfile.execd` follow `release-agent.yml`, and `.github/pgo-train-execd.py` trains it
(re-measured on the shipped musl binary, n=3: 2728 to 2544 KiB, -185). It belongs there, not in a cargo profile. On 2 CPUs the
multi-thread build idles at 2960 and `current_thread` at 2852 (-108), because tokio then starts 2 workers, not 16.

**Footprint of the replacements** (no clap, no tracing-subscriber, 16 KiB frames, the stale-directory scan off the serving path;
static musl release builds with `-C relocation-model=static` of origin/main and of this change, both pinned to 2 CPUs,
`benches/memory.py --n 5 --no-thp`, and `exec_compare` over 3 rounds with `EXEC_BENCH_CPUS=0,1`):

| (PSS KiB unless noted)                          | origin/main | this change |
| ----------------------------------------------- | ----------- | ----------- |
| idle                                            | 3048        | 2372 (-22%) |
| 100 idle streams (`sleep 30`)                   | 8616        | 7228        |
| per idle stream                                 | 55.7        | 48.6        |
| binary size, bytes                              | 6,199,600   | 5,005,840   |
| single-stream throughput, 2 CPUs, median MB/s   | 326 to 302  | 775 to 712  |
| single-stream throughput, 2 CPUs, slowest round | 292         | 311         |
| server CPU per GB streamed, median s            | 2.4 to 2.6  | 1.2 to 1.4  |

The throughput rows are noisy: this host is shared and the rounds spread by 2.5x on both sides, so read them as "not slower,
and well above the 100 MB/s floor in every round", not as a speed-up. The idle and per-stream rows repeat to within 1%.

**Marginal cost** (medians of 3, in the JSON):

| what                                            | reference (A) | execd, musl malloc       | execd, mimalloc (no arena) |
| ----------------------------------------------- | ------------- | ------------------------ | -------------------------- |
| one idle stream (`sleep 30`), PSS KiB, over 100 | 105.7         | 57.0                     | 37.4                       |
| one kept job that wrote 9 MiB, PSS KiB, over 20 | 8304          | 130 (was 9501 in memory) | 8535 (in memory)           |

A stream's 57 KiB is far below the nominal sizes in the Bounds table (a 400 KiB hyper write buffer, 64 KiB read buffers): an
idle command has written nothing, so those pages are not resident. I did not itemize the 57 KiB by buffer.

**Job output on disk.** A kept job's retained output was anonymous memory: 20 jobs that each wrote more than 8 MiB held about 190
MB (PSS) in execd, 9.3 MiB each, which cannot be reclaimed without swap. It is now chunk files, so the same 20 jobs hold 5.5 MB
(130 KiB each, n=3, `benches/results/2026-10-25-memory.json`), of which 2.8 MB is idle execd; the 160 MiB of output is 20 x 8 MiB of
files, page cache that the kernel can reclaim. A job that has written less than a chunk (64 KiB) touches no disk at all.

| 20 kept jobs, 9 MiB each        | execd PSS | anonymous | job output on disk |
| ------------------------------- | --------- | --------- | ------------------ |
| in memory (before)              | 192.1 MB  | 189.1 MB  | none               |
| files, jobs dir on ext4         | 5.5 MB    | 2.6 MB    | 160 MiB            |
| files, jobs dir on tmpfs (/tmp) | 5.6 MB    | 2.8 MB    | 160 MiB, as RAM    |

On tmpfs the files are RAM, as before, only outside execd's own accounting: execd says so at startup and suggests a disk-backed
`EXECD_JOBS_DIR`.

Reading and writing, one 64 MiB job (8 MiB retained), 2 CPUs, 3 runs:

|                                                                     | in memory (before) | files on ext4                   |
| ------------------------------------------------------------------- | ------------------ | ------------------------------- |
| `read` of 8 MiB from the oldest offset, MB/s (3 runs)               | 167, 181, 187      | 169, 187, 166                   |
| `attach` from the oldest offset, MB/s decoded, approximate (3 runs) | 830, 1301, 830     | 566, 548, 580                   |
| `true` p50 while 16 jobs write 1 GiB flat out                       | 7.5, 9.9, 27 ms    | 0.48, 0.48, 0.51 ms             |
| the same, p99                                                       | 119 to 126 ms      | 224 to 234 ms (125 ms on tmpfs) |
| `true`, idle server, p50                                            | 0.44 to 0.46 ms    | 0.46 to 0.47 ms                 |

`read` is bound by JSON and base64, not by where the bytes are. `attach` loses about a third of its peak, still far above any
command's output. The chunk writes run inline on the loop, not on the blocking pool: one chunk is a create and a 64 KiB write at
45 us p50 (p99 120 us, worst 0.3 ms) and an unlink at 16 us (worst 1.5 ms) on this ext4, about what encoding the same chunk for the
wire costs, and a blocking-pool thread would cost a stack and a hand-off per chunk. With 16 jobs writing flat out the loop stays
responsive (p50 0.5 ms, where the in-memory ring starved it at 7 to 27 ms, because the writers are slowed instead of the loop);
the p99 doubles to 230 ms, against 125 ms on tmpfs, which is the disk's tail latency on a saturated 2-CPU host and not a per-chunk
cost.

**Where the files are and who can read them.** `EXECD_JOBS_DIR` (default `$TMPDIR`, else `/tmp`) holds one
directory of execd's own, `execd-jobs-<uid>-<pid>-<random>`, mode 0700; under it one directory per job, named by a counter and
never by the client's id, and in it a file per chunk, mode 0600, created with `O_EXCL` and `O_NOFOLLOW` and read with
`O_NOFOLLOW`, so a command cannot plant a link that redirects a write or a read. Files go when their chunk is evicted, a job's
directory when the job is removed, and the whole directory at shutdown. A disk that refuses a chunk turns what was held and that
chunk into a gap, which is what a slow reader already reads. Without `EXECD_RUN_AS` a command runs as execd's uid and can read the
directory, as it can read execd's memory; with `EXECD_RUN_AS` the commands run as another uid and the 0700 directory is closed to
them. At startup the binary removes directories named like its own, owned by its uid, that are real directories (not links) and
name a pid that is no longer running, and nothing else; a killed execd leaves its directory (up to 160 MiB for 20 jobs) until the
next start.

**Burst** (16 slow readers of 256 MiB streams, 8 s, then dropped; 2 CPUs; n=2): the reference mock peaks at 4.4 GiB and settles
at 3.7 MiB. execd with musl malloc peaks at 20 MiB, and after the clients leave sits at 3.0 MiB (2.8 MiB before), unchanged 30 s
later: the memory returns. With mimalloc it peaks at 31 MiB and stays at 7.3 MiB (4.3 MiB of anonymous memory it does not give
back).

**Runtime and allocator, on throughput** (static musl, 3 rounds interleaved, a fast client, 1 GiB streams and 16 concurrent 256
MiB streams; decoded MB/s, medians; `true` at concurrency 16 is p50 ms):

| server                                | single stream | 16 streams, aggregate | server CPU-s/GB | `true` x16 p50 | first frame p50 |
| ------------------------------------- | ------------- | --------------------- | --------------- | -------------- | --------------- |
| multi-thread, unpinned (16 CPUs)      | 936           | 3237                  | 1.87            | 2.2 ms         | 0.51 ms         |
| `current_thread`, unpinned            | 732           | 657                   | 1.36            | 4.5 ms         | 0.51 ms         |
| multi-thread, 2 CPUs                  | 790           | 1047                  | 1.54            | 4.7 ms         | 0.50 ms         |
| `current_thread`, 2 CPUs              | 709           | 628                   | 1.37            | 4.7 ms         | 0.53 ms         |
| `current_thread`, musl malloc, 2 CPUs | 706           | 650                   | 1.36            | 4.8 ms         | 0.52 ms         |
| `current_thread`, mimalloc, 2 CPUs    | 1140          | 1084                  | 0.83            | 4.5 ms         | 0.42 ms         |

Verdict. `current_thread` saves 260 KiB at idle on this 16-thread host and 108 KiB on a 2-CPU VM (the 17 thread stacks are
mostly untouched, so the saving is small), costs 10 to 22% of single-stream rate (709 to 732 MB/s, far above what the commands of a sandbox write) and, on a many-CPU host, the 16-stream aggregate (657 against 3237 MB/s, still far
above a sandbox's output) and the concurrent-`true` latency (4.5 ms against 2.2 ms for 16 at once, spawn-bound on one thread).
On 2 CPUs the aggregate is 628 against 1047 and the latency is a tie. It uses less server CPU per GB in both. That is a small
memory win for a rate loss nothing in a sandbox reaches, so it ships as the default; `EXECD_WORKER_THREADS=0` restores a worker
per CPU. mimalloc is a large throughput win on one thread (+60%, -40% CPU per GB), because musl's malloc is the cost of the
64 KiB frame buffers, but it costs 408 KiB at idle and keeps 4 MiB after a burst, so it is not enabled; the `mimalloc` cargo
feature builds it. Reusing the frame buffer would take the allocator out of the stream path without either cost; that is a
change to the stream code and is not made here. With (c) and (d) done, nothing else in the process is as large.

**Wakeups** (context switches per second over a window, all threads, static musl build; `benches/wakeups.py`,
`benches/results/2026-10-25-wakeups.json`):

| state                                       | before (30 s) | after (60 s) |
| ------------------------------------------- | ------------- | ------------ |
| idle                                        | 2.2           | 0.0          |
| one open stream (`sleep 3600`)              | 2.5           | 0.6          |
| one stream whose shell left `sleep 3600` up | 36.3          | 0.6          |

Idle execd does not wake. The reaper slept one second between passes as a backstop, which was not needed: a `SIGCHLD` that
arrives while a pass runs is kept by tokio's signal stream and wakes the next wait. A stream's 0.6 is the spec's 5 s heartbeat.
A held leftover used to be polled at 20 Hz; it now sleeps until a `SIGCHLD` (the 0.6 is the heartbeat again) and looks every
5 s in case its last member's live parent is neither execd nor in the group. An embedding host without the subreaper still
polls every 50 ms, because its orphans go to init and nothing signals their exit.

### Startup and `EXECD_RUN_AS` cost

Two numbers a launcher and a prompt-injected-command defence each need. Static musl release build (`-C relocation-model=static`,
`musl-gcc`) of this change, on 2026-10-26 on an AMD Ryzen 7 255 (16 threads), Linux 6.12, a host running other work (load
average 55 to 62). The run is a one-off script, not in the repository.

**Startup to the first accepted connection** (spawn the binary, then connect in a loop until one succeeds; n=10 medians, repeated
5 times for `EXECD_BEARER_FILE` and 4 times for `EXECD_BEARER`, the range is of those medians):

| bearer                                   | median startup | range of medians |
| ---------------------------------------- | -------------- | ---------------- |
| `EXECD_BEARER_FILE`                      | 0.5 ms         | 0.45 to 0.83 ms  |
| `EXECD_BEARER` (execd re-execs to scrub) | 0.8 ms         | 0.66 to 0.83 ms  |

The environment form pays a second `exec` of the same binary, about 0.3 ms, to leave the token out of
`/proc/<pid>/environ`. Both are far below a sandbox's own boot, so use whichever the launcher can do; the file is the better one.

**`EXECD_RUN_AS` per command** (one-shot `true` over one kept-alive connection to each of two execd processes, as root through
`sudo -n`, one without `EXECD_RUN_AS` and one with it, n=2000 each, interleaved request by request; two runs):

| run | without run-as, median | with run-as, median | added by run-as |
| --- | ---------------------- | ------------------- | --------------- |
| 1   | 776 us                 | 1026 us             | 250 us          |
| 2   | 761 us                 | 1013 us             | 252 us          |

The 0.25 ms is the second `exec` (the helper that switches identity, then `exec`s the command), paid once per command and not
per byte. It does not touch an open stream or a job already running.

### Reaping without `/proc`

The children-file walk of the previous section does not exist on the production kernels (Fargate 6.1.188 and E2B 6.1.158 both
lack `CONFIG_PROC_CHILDREN`), so there execd read all of `/proc` after every `SIGCHLD`, and a build that leaves many
short-lived orphans made it do so thousands of times. The reaper now makes `waitpid` calls only (see "Process model",
"Reaping"). Measured with the children files forced absent, which is what those kernels are, against the same tree before this
change, on a host with about 2,500 processes (static musl, one thread):

| load                                                                                        | before               | after                |
| ------------------------------------------------------------------------------------------- | -------------------- | -------------------- |
| server CPU: a stream starts 5,000 orphans (`(/bin/true &)`), with a held leftover (n=3)     | 1.74 to 1.80 s       | 0.07 to 0.08 s       |
| server CPU per one-shot `true` on a kept-alive connection (n=2000, +0 and +2000 idle procs) | 720 to 755 us        | 135 to 140 us        |
| one-shot `true` p50 / p99, +0 idle processes                                                | 513-614 / 914-918 us | 555-584 / 881-889 us |
| one-shot `true` p50 / p99, +2000 idle processes                                             | 487-551 / 934 us     | 452-617 / 914-923 us |
| context switches per second: idle / one stream / a held leftover (30 s)                     | 0 / 0.4 / 0          | 0 / 0.6 / 0.7        |

Server CPU drops 22 times under the build-like load and 5 times per request; the round trips are the same, because the scan ran
on the blocking pool beside the request, not in front of it. The wakeups were already zero, because they are driven by the signal
and a 5 s tick, not by a scan. `benches/build_load.py` and `benches/per_request.py` rerun these.

## Embedding

The `execd` crate is the library the binary wraps, so another program can link it and serve the exec protocol itself. What the
binary does beyond `serve()` is process setup, and each piece is public:

| the binary does                                       | an embedder calls                                         | if it does not                                                      |
| ----------------------------------------------------- | --------------------------------------------------------- | ------------------------------------------------------------------- |
| `helper_main()` first thing, before parsing anything  | `execd::helper_main()`; required with `run_as`            | `run_as` commands cannot start (the re-exec has no switch helper)   |
| `log::set_level` from `EXECD_LOG`                     | `execd::log::set_level(Level)`                            | the library logs nothing                                            |
| `become_subreaper()`, a warning when it fails         | `execd::become_subreaper()`                               | orphans go to the host's init; a waiter polls its group every 50 ms |
| `remove_stale_jobs_dirs` on a thread, after listening | `execd::remove_stale_jobs_dirs(jobs_dir)`                 | job output directories of a crashed predecessor stay on disk        |
| moves `EXECD_BEARER` out of `/proc/<pid>/environ`     | nothing: the binary alone has a bearer in its environment | n/a                                                                 |
| `serve(listener, opts)`, `shutdown(by)` on a signal   | `execd::serve`, `Handle::shutdown`                        |                                                                     |

A host that calls none of the setup is still correct: it only loses what the right-hand column says. `EXECD_*` variables in the
host's environment are scrubbed from commands, but the rest of the host's environment is inherited, so keep secrets out of it.

```rust
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

fn main() -> ExitCode {
    // First, before anything else, if commands run as another user (`Options::run_as`): as the
    // switch helper this process becomes a command and never returns here.
    if let Some(code) = execd::helper_main() {
        return code;
    }
    // The library logs nothing until told a level.
    execd::log::set_level(execd::log::Level::Info);
    let key = std::env::var("EMBED_KEY").expect("EMBED_KEY");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let result: std::io::Result<()> = runtime.block_on(async move {
        // Orphans reparent to this process and are collected at once. Without it execd still
        // works, polling a command's group every 50 ms until it is empty.
        if let Err(e) = execd::become_subreaper() {
            execd::log_warn!("cannot become a subreaper: {e}");
        }
        let mut opts = execd::Options::new("/tmp");
        opts.authorizer = Some(Arc::new(move |headers: &execd::HeaderMap| {
            headers
                .get("x-host-key")
                .is_some_and(|v| v.as_bytes() == key.as_bytes())
        }));
        opts.idle_timeout = Some(Duration::from_secs(30));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
        let server = execd::serve(listener, opts)?;
        tokio::signal::ctrl_c().await?;
        server.shutdown(Instant::now() + execd::STOP_DEADLINE).await;
        Ok(())
    });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            execd::log_error!("embedded execd failed: {e}");
            ExitCode::FAILURE
        }
    }
}
```

(`examples/embed.rs` is this program; clippy builds it.)

**Authentication.** `Options::authorizer` is `Arc<dyn Fn(&HeaderMap) -> bool + Send + Sync>`. With it set, every request except
`/livez` and `/healthz` runs if and only if it returns `true`, and gets `401` (as for a bad bearer) otherwise. It is called once
per request, before the body is read, inline on the connection's task, so it must be quick. Setting it together with `bearer` makes
`serve()` return `InvalidInput`. It counts as authentication for the fail-closed rule, so a non-loopback listener needs no bearer
with it. The binary cannot supply a closure and is unchanged.

**Log grant.** `Options::log_grant` is `Arc<dyn Fn(&HeaderMap) -> bool + Send + Sync>`, beside `authorizer` and called the same way (once, inline, from the request's headers), only for a `logs` job op that sets `all_scopes`: `true` lets that request read every scope's named jobs, `false` is `403`. `None` (the default and the binary's only choice) grants nothing. It is the one exception to "an operation sees only its own scope"; the embedder decides who may use it (Beyond grants it to a sandbox token, whose holder is already root in the VM).

**Route hook.** `Options::route_hook` is `Arc<dyn Fn(HttpRequest) -> Route + Send + Sync>`, where `Route` is `Claimed(future of a
Response<RouteBody>)` or `Declined(HttpRequest)` (the request handed back untouched). It sees every request except `/livez` and `/healthz`
after the authorizer or bearer has accepted it, and before any of the body is read. A refused request gets `401` and the hook never sees
it (so with a hook set a refused non-`POST` is a `401` rather than the unchecked `405`; without one nothing changes). A declined request
goes on exactly as without a hook, the authorizer not run a second time. A claimed request is **not counted**: `service_fn` in
`http.rs` returns before `InFlight::enter`, so it adds to neither `Activity::in_flight` nor the connection's idle timer, and a stream
that handler holds open for hours keeps neither the server nor a sandbox awake. An embedder whose claimed work must keep the host up
says so itself. The future resolves to the response head, which is sent at once; the body then streams while the handler reads the
request body, so the exchange is full duplex over HTTP/2. The request body is not bounded by `max_request_bytes`; the handler bounds
its own. The hook is generic: execd knows nothing of what it serves. The exec protocol's "every `POST` is exec" holds for the
reference endpoint, which claims nothing; an embedder that claims a path owns it, and the agent never sends one.

**Idle connections.** `Options::idle_timeout` (`EXECD_IDLE_TIMEOUT_MS` for the binary; unset or 0 is off) closes a connection with
no request in flight for that long: HTTP/1.1 is closed, h2 gets a GOAWAY. A request is in flight from the moment hyper hands it to
execd until its response body is dropped, so a stream, a held job start or an `attach` counts for as long as it lasts, even while it
sends only heartbeats. The one exception is a `logs` follower that has caught up (L5, "The `logs` op"): it gives its count back. Each connection has one counter and, only when the timeout is set, one timer armed for the remaining idle
time; unset, no timer exists and the connection loop is exactly what it was (an idle execd holding one idle connection made 0 context switches in 20 s unset, and 0 with a 100 s timeout set). This is for a VM that sleeps when it has no network
traffic, behind a proxy that pools connections with TCP keepalives.

**Activity.** `Handle::activity()` answers what the server is doing now, and `Handle::activity_changed()` is a `watch::Receiver<u64>`
that moves whenever that may have changed (a request starts or ends, a job starts, is kept, ends or is removed):

- `in_flight`: requests from handler start to the end of their response body, and every job a request handed work to (a file
  write, delete, list or search, an archive upload's apply: `Ctx::hold`, RT5) until that job ends, whoever dropped the handler
  first. `/livez` and `/healthz` never count. The request's own count is the same guard the idle timeout counts with, summed
  over connections, so the two cannot disagree.
- `running_kept`: every job that was kept and has not ended, with its process group.
- `jobs_alive`: every job in the table that has not ended, in any scope, held or kept.
- `callbacks_owed`: the jobs whose notify notification is owed and not settled, as the `exec-notify` kernel defines it (`notify` set,
  `owed > settled`, not removed): an attempt in flight or a retry waiting on its backoff, from the moment a callback becomes owed
  until it is settled, abandoned at the attempt limit, or the job is removed. A host that pauses idle machines must stay awake
  while it is not zero, or a paused machine never sends the callback. Every kernel step bumps `activity_changed`.

A host that pauses an idle machine subscribes and re-reads:

```rust
let mut changed = server.activity_changed();
loop {
    changed.changed().await.ok();
    let a = server.activity();
    if a.in_flight == 0 && a.jobs_alive == 0 {
        // nothing is running: safe to let the machine sleep
    }
}
```

**Unknown job ops.** `Options::job_op_hook` is `Arc<dyn Fn(&str, &serde_json::Value) -> Option<(u16, serde_json::Value)>>`. It
receives the op name and the whole `job` object for an op execd does not implement, after authentication and parsing, never for a known
op, and its `Some((status, body))` is sent as a JSON response; `None` is the usual `400`. It is synchronous and runs on the server's
thread, so it must be quick.

### Retirement (`retire`, `commit`, `reopen`)

A host that deletes an idle server asks first, and the asking must not race an arrival. `retire` (a job op)
shuts intake and reads the other requests in flight in one step (`Intake::close`, the lock every admission
takes), then, with intake shut, the jobs that have not ended and the embedder's `Options::foreign_work`.
Idle answers `{"idle": true, "token": T, "lease_ms": L}` and keeps intake shut: every request but the
health paths and a route hook's claim is `503 the server is retiring`. Busy answers `{"idle": false,
"work": N}` and reopens. `commit` (with `T`) is `200` only while `T` still holds the gate inside its lease,
and then the gate never reopens: the host deletes the server. `reopen` (with `T`) opens the gate `T` holds
and nothing else. A lease that runs out (default 10 min, at most 1 h) reopens at the next arrival; it is timed on
`execd_jobs::retire::Clock` (RT6), which runs as fast as the faster of the monotonic and the wall clock, so a retire answered,
never committed, and followed by a sleep does not leave the woken server refusing requests; a reopen
by any path drops the token, so its commit is `409`. The decisions are `execd_jobs::retire`'s (RT1-RT5,
proven in Verus); `tests/inflight_model.rs` checks that the count is true: against each operation's real lifetime (handler,
job, effect), idle is never answered under an effect that has not landed; a restart starts a fresh open gate with a fresh first token.
