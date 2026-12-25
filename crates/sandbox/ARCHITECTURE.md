# beyond-sandbox architecture

A client for the exec protocol, in three layers that each stand alone. It was extracted from `crates/agent`, which now
depends on it; it depends on neither `beyond-agent` nor `beyond-agent-core`.

## Modules

| file                                      | what                                                                                                                         |
| ----------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `src/lib.rs`                              | the public names: `Exec`, `HttpExec`, `Files`, `Jobs`, `Sandbox`, `TokenSource`, `SandboxError`                              |
| `src/error.rs`                            | `SandboxError` / `ErrorKind`: FILES-OVER-EXEC §3 vocabulary, classify from `io` / `FsError` / `BulkError`                    |
| `src/exec.rs`                             | `CommandRunner` (`Exec`), `ExecResult`, `ExecOutput` (code and bytes), `Kill`/`LocalKill`/`kill_all`, bounded output capture |
| `src/exec_endpoint.rs`                    | the protocol spec (module doc), `HttpExecRunner`                                                                             |
| `src/exec_endpoint/conditional.rs`        | authenticated native file reads and conditional PUTs on the existing exec connection                                         |
| `src/exec_endpoint/stream.rs`             | stream frames and the frame reader                                                                                           |
| `src/exec_endpoint/jobs.rs`               | `SandboxJobs`, scopes (`JobScope::named` / `for_session`), ids                                                               |
| `src/exec_endpoint/jobs_native.rs`        | the endpoint's jobs: `NativeJobs`, `HttpJobs`                                                                                |
| `src/exec_endpoint/jobs_native/handle.rs` | the job handle: the shell that drives the client kernel (`step`) for `run_held` and `follow`                                 |
| `src/fs.rs`                               | `FsBackend`, its types, and the result policy every backend shares                                                           |
| `src/fs/shell.rs`                         | `ShellFs` (`Files`): file operations as commands, the one lazy environment probe, parsers, `__fuzz`                          |
| `src/bulk.rs`                             | `upload`/`download`/`extract`: tar over exec, the three scripts, the staged upload, `Sources`, `Transfer`, `BulkError`       |
| `src/bulk/extract.rs`                     | the policy layer over the `tar` crate for untrusted archives: never writes through a link, directory modes last              |
| `src/procgroup.rs`                        | process-group identity and kill guards for local children                                                                    |
| `src/sandbox.rs`                          | `Jobs` (`start`, `get`, `resume`, `remove_ended`), `Sandbox`, the `Command` / `StartJob` builders                            |
| `src/job.rs`                              | `Job`, the public handle: output, collect, wait, info, kill, signal, remove, stdin, cursor; `Chunk`, `Collected`             |
| `src/token.rs`                            | `TokenSource` and the one-renewal bearer                                                                                     |
| `src/tls.rs`                              | installs the `ring` rustls provider before a client is built                                                                 |
| `src/testing.rs`                          | a plain local runner for unit tests                                                                                          |

## Layers

```
Sandbox            layer 3   connect (probes), .exec() .files() .jobs() .raw() src/sandbox.rs
Files  Jobs        layer 2   built only on layer 1                              src/fs/shell.rs, src/exec_endpoint/jobs*.rs
Exec               layer 1   run, run_streaming(_tracked), run_attached,        src/exec.rs
                             run_with_stdin, sandbox_jobs, ready
  HttpExec   your own                                          src/exec_endpoint.rs
```

**Layer 1 is one trait.** `Exec` is `exec::CommandRunner`. `run`, `run_streaming`, `run_streaming_tracked` and
`run_attached` are required: every implementation streams and can be stopped. `run_with_stdin` answers `Unsupported`
unless overridden, `ready` is a no-op (lazy attach for an embedding program), and `sandbox_jobs` is `None` for a runner whose commands run on this host.
Calling a sink is a promise that every byte of both streams went through it.

**Layer 2 never reaches below the trait.** `ShellFs` (`Files`) builds every file operation from `Exec::run` and
`run_with_stdin`; `Jobs` is `Exec::sandbox_jobs()`: the target's own jobs (the HTTP client's), and `None` for a runner without any, where
`Sandbox::jobs()` answers `Unsupported`. Neither knows about HTTP. The proof is a test-written transport (`sh` through
`std::process::Command`) that runs the files, helpers and bulk scenarios with the same counts as the HTTP client
(`tests/sdk_conformance.rs`, profile `local-sh`).

**Layer 3 is a holder.** `Sandbox` owns an `Arc<dyn Exec>`, the `ShellFs` over it and the `Jobs`, and hands the
raw `Exec` back (`.raw()`), so nothing the helpers do is out of reach of a caller who needs something else.
`Sandbox::connect` probes capabilities once so a bad URL or token fails there; `Sandbox::over` /
`with_capabilities` skip that for tests and BYO transports.

## The HTTP client (`exec_endpoint.rs`)

`HttpExec` (`HttpExecRunner`) is a `reqwest::Client` and a URL: no session, no lifecycle. One request path,
`send_job`, carries every call, which is why auth lives in one place.

- **Nothing is negotiated or probed.** An endpoint speaks the whole protocol (one-shot with stdin, streaming, jobs,
  notify), so a request is just sent. A `400`/`422` is the endpoint declining one request, not a sign the sandbox was
  replaced.
- **Auth** is `bearer(TokenSource)`. The source (`token.rs`) is a fixed token, a closure, or a command. The first request
  asks it; on a `401` the client asks again once and repeats that request once, and a source that returns the token it
  was already using, or a fixed source, ends it there. Concurrent requests compare the token they failed with against
  the current one, so a renewal is shared, not repeated. Error text never contains a token (`Debug` is redacted).
  A command source's stdout must be UTF-8. A non-zero exit includes the command's stderr. The command is killed if it has not exited within 30 s, which is also
  the bound on how long that shared mint holds the bearer lock. A closure source is the caller's to bound.
- **Bounded.** A one-shot answer is read incrementally up to the base64 of `with_max_response_bytes` (16 MiB of decoded bytes by
  default) and an over-cap answer is an error; a stream frame is at most 64 KiB and a line at most 1 MiB; a silent stream is abandoned after 30 s
  (heartbeats are every 5 s).
- **Disconnect kills.** For a stream the connection is the command's lifetime: dropping the call, or the `Kill` a
  tracked run hands out, closes it, and the endpoint kills the process group.

## Files (`fs.rs`, `fs/shell.rs`)

`FsBackend` is the seam the agent's `read`/`write`/`edit`/`ls`/`grep`/`find` use; `ShellFs` is its implementation over
`Exec`. It looks at the target's tools once, in one `sh -c` the first operation that needs it sends (`Capabilities`: `rg`, GNU
or busybox `grep`, `find -printf`, read windows; a write never probes) and picks the best rung of the search ladder; the exact commands, parsing and error kinds are
`sdk/conformance/FILES-OVER-EXEC.md`, and `ShellFs` is its reference implementation. `stat` maps the script's exit 1 to absence; a timeout, a signal, or any
other status is an error, so a failed stat is not "the file is gone". The impl-independent tail every
backend shares (`clip`, `finalize`, `finalize_glob`) is in `fs.rs`, so a result's shape holds by construction. The
agent's `LocalFs` implements the same trait on the host's disk.

Parsers of command output are private; `fs::shell::__fuzz` is the `#[doc(hidden)]` seam for `fuzz/`.

## Bulk copy (`bulk.rs`, `bulk/`)

`bulk::upload(exec, sources, remote_dir)` and `bulk::download(exec, remote_path, local_dir)` move whole trees as a tar
stream built only on `Exec` (spec: `sdk/conformance/FILES-OVER-EXEC.md` 5.8). The archive is written and read by the `tar` crate (no system `tar` on the client machine); the sandbox needs `sh` and a GNU or busybox
`tar`.

- **Upload** is a producer on a blocking thread (a walk that appends headers and file bytes to a buffer) feeding a channel
  of capacity one, and the async side sending what arrives: a tree that fits `BULK_CHUNK_BYTES` (16 MiB) is one command with
  the archive on stdin; a larger one is appended to a stage file beside the destination (each append checks the stage's
  size first, so a repeated or lost chunk fails) and extracted once. Memory is about two chunks. A failure removes the stage
  (`rm -f`) and, for a destination this call created, the script removes the destination.
- **Download** streams through `run_attached` (stdout frames go down a bounded channel to a blocking thread that
  reads them with `tar::Archive` and feeds `extract::Extractor`, with stderr kept to 64 KiB). An unsafe
  member closes the stream. The extractor lstat-walks every parent, creates files `O_EXCL`, replaces (never follows) a link
  in the way, applies directory modes and mtimes last, and refuses names with `..`, absolute names, hard links to anything
  the archive did not write, and unsupported member types. A symbolic or hard link whose target is absolute or leads out
  of the folder is not made but listed in `Transfer::skipped_links` (first 1,000; `skipped_link_count` counts all). An mtime `SystemTime` cannot represent is an archive error.
  The download's stdout callback blocks on a bounded pipe to the extract thread; on a multi-thread runtime that wait
  uses `block_in_place` so other tasks keep running.
- **Errors** are `BulkError`: `InvalidRequest` (nothing sent), `Archive` (`protocol`: unsafe or malformed), `Command`
  (a failed script, classified from its stderr like the file helpers), `Io` (transport or local).
- **Tests**: `tests/bulk.rs` (wire shape, the staged path, the cleanup, over a transport written in the test),
  `bulk/extract.rs` unit tests, the `extract` fuzz target (`fuzz/fuzz_targets/extract.rs`: nothing lands beside the target or through a link), and `sdk/conformance/scenarios/bulk.json` through every driver.

## Jobs (`exec_endpoint/jobs.rs`, `jobs_native.rs`)

`SandboxJobs` is the operation set (run held, start kept, follow, read from an offset, keep, kill, list, remove, wipe).
`NativeJobs` speaks the operations to an endpoint, and `HttpJobs` is the one an `HttpExec` hands out. The endpoint owns
the processes, the output and the notify sender (`execd` is the reference); the client holds none of it.

`JobScope::named` takes an opaque `[0-9a-z-]{1,64}` scope string (what the TypeScript and Python clients take).
`JobScope::for_session` remains the Beyond agent helper that digests tenant + session. `Jobs::start` builds a kept
job from program/args with optional id/cwd/label/env/stdin/pty/key and returns a `Job` — the short path; `start_kept` still takes a full `JobSpec`.

**The `Job` handle (`job.rs`).** A value (scope, id, mark, position) with no connection. Its calls are the wire's ops plus the
stream: `output` and `wait` run the client kernel's handle through `SandboxJobs::follow_marked` (`wait` is a status-only attach, `remove`
turns on the kernel's remove-on-exit-read: the handle's own `Remove{mark}` after the end was taken, never another incarnation), `remove`
says what the wire left (`running`, `mismatch`) as `JobError::Running` / `JobError::Gone`, and a cursor is `job_client::encode` of
(scope, id, mark, position). The position is the kernel's: `JobEvent::At(offset)` precedes each `Output` with the offset the kernel counted, so
the handle sums nothing it does not have to. A handle decides nothing about reaching the job.

**The handle (`exec_endpoint/jobs_native/handle.rs`).** `run_held` and `follow` are one handle driven by the client
kernel (`job_client::step`, proven in Verus): the shell sends the request the kernel names, turns what comes back into a
kernel event (a status, a frame, a cut, a tick) and does the actions it returns. It keeps no reconnect counter, offset,
gap or status table of its own. A cut stream is reopened at the offset the consumer has reached, asking for the mark the
first frame named; a start is sent again with the same `idempotency_key`; a gap is told to the sink before the next
output; and the handle ends only on the job's end, a terminal answer (`JobGone`, a refused credential, ...) or the
caller dropping the future. A front that is down for any length of time is a `Reconnecting` log line, never an end. Only the backend's own exact answer that the sandbox is gone ends it (the kernel's `authority`, proven in Verus: E2B's `502` with `{"sandboxId", "message": "The sandbox was not found", "code": 502}` naming a sandbox in the endpoint's URL; Beyond's `401` with code `session_ended`); any other 502 is a busy front. The shell only parses the refusal's JSON into the fields `authority` takes. The end is a typed `JobError::SandboxGone` (or `SessionEnded`), a finer type of `NotFound`, which every SDK reports the same way (`SandboxGoneError`; the conformance `code` `sandbox_gone`). `crates/sandbox-conformance/tests/e2b_sandbox_gone.rs` deletes a real E2B VM mid-follow and shows it (opt-in, billed).
An endpoint that does not echo a mark (`started{mark}`, `attached{mark,from}`) is refused as `Unsupported` (the kernel's
`NotOffered`): there is no version check and no capabilities op. `JobError::classify` takes a start's and an attach's
statuses from the kernel's `classify`. `HttpExecRunner::with_time_divisor` is test-only: it runs the handle's clock and
sleeps faster so a test of a minutes-long outage takes a fraction of a second; the default is the wall clock.

`start_kept` (a start that is not held) runs the same handle over one request (`Handle::kept`): the answer is one JSON
record, read as the `started` frame, so the kernel takes the echo (the mark, the stdin and terminal that were asked for,
the key) or refuses it with `NotOffered` and a `Kill`. It sends once: an answer that never came is the caller's error (the
key makes calling again safe), not a cut to wait out. The handle ends at the accepted echo (`Driven::Started`) instead of
following the job.

**A held start (`StartJob::hold`).** `hold` is the wire's `hold: true`: the sandbox kills the job's group if the stream that started it closes
before `keep`. The handle makes no decision about it. `start_held` runs `run_held` (the same kernel handle as any held start) on a
task the handle owns (`Hold`); the first `started` event answers the start, and the task then keeps the stream open. Dropping the
`Hold` aborts the task and closes the stream, which is how a dropped handle (or `keep`, which releases it only after the sandbox has
recorded the keep) lets go; a stream that ends or breaks after the start is the sandbox's to decide, and the handle reports it on its
next call. `keep_notify` is the wire's `keep` with a `notify` (the sandbox checks its grammar; a refusal is `InvalidInput`, and the
token is never in a `Debug` or an error). The job's start and end times are the wire's `started` and `ended` in `JobInfo`. The final
frame of a stream carries the same `ended`: it reaches a sink as `JobEvent::Ended(secs)` just before the end is returned, and a
`Job` keeps it as `ended_at()` (and `Collected::ended_at`). An endpoint that sends none reads as `None`, never as this client's clock.

**A terminal (`PtyJob`).** A job started with `.pty(size)` is a `PtyJob`: a `Job` that derefs to its plain handle and is the only one with
`resize`. Its handle holds the terminal's latest size in a `TermSize` shared with every stream it follows. The kernel (`job_client::step`,
`ResizeOnOpen`, the row `Z`) decides where that size goes: `State::for_attach` is told the terminal and the size, every accepted
`attached` echo returns `Resize{cols, rows}` first (so before any output the stream carries), a resize while the stream reopens is held,
and the shell hands the handle's latest size to the kernel as `Event::Resize` at the end of each wait, before the tick. `PtyJob::resize` builds a
one-handle state and asks the kernel what to send, and sends it (the wire's `resize`, absolute, so a send twice changes nothing); the
shell sends nothing of its own. A handle from `get` or `resume` holds no size until it resizes, so it never sends an older size over
another viewer's.

**A stdin write (`write_stdin`)** is driven by the kernel's `job_client::write::wstep` (proven in Verus; see
`crates/job-client`). The shell sends the data from the position the kernel names, turns the answer into an event
(status, `Retry-After`, the `written` and `closed` of the body, the `error` text which the kernel reads) and does the
actions: a busy answer (429, 502 to 504), a cut and a short write are waited out and the same position sent again, and
what ends it is `Done`, or a typed `Fail` (`JobError::of_write`: `Gone`, `StdinClosed` never opened, closed or hung up,
`StdinGap`; a write over 128 KiB and a terminal's refusal of `eof` are `InvalidInput`). The client holds no status
table, no position arithmetic and no limit of its own. Dropping the future cancels the write.
A `Job` holds what it knows of its stdin (the position, and the fence its last take was given) under one lock, so its
writes go out one at a time. A write that fails or is dropped forgets the position; a write with none takes the stream
(`take`), after which nothing of an earlier write can land, and a writer it was taken from ends with
`JobError::StdinTaken`.

## Errors (`error.rs`)

Layer-1 and most helpers still return `std::io::Error`. `SandboxError` is the FILES-OVER-EXEC kind vocabulary
(`not_found`, `auth`, `protocol`, `not_offered`, …): convert with `From` / `SandboxError::classify`. Surfaces that
speak to a conformance driver (MCP) use this type so kinds stay one implementation.

## Process-group machinery (`procgroup.rs`)

The agent's host runner spawns a child as its own process-group leader and must kill the whole
group if the owning future is dropped. `GroupId` names a group in a way that survives pid recycling, `GroupKillGuard`
kills it on drop, and `spawn_tracked_cleanup` runs the blocking kill on its own thread that the exit path can wait for
(`wait_for_pending_group_kills`). The member sweep re-reads each pid's start time immediately before signalling it, and
skips a pid that is no longer that process. A pid can still be recycled in the instant after that read and before the kill. `Kill` is either a hook (a stream close, a sandbox job's kill) or a
`LocalKill`, which the embedding program implements for its own local jobs; `kill_all` spends one SIGTERM grace for any
number of them.

## Raw exec is bytes

`CommandRunner::run` returns an `ExecResult` whose `stdout` and `stderr` are `Vec<u8>`: exactly what the command wrote.
The one-shot answer carries them as standard base64, so there is no lossy path. Text is
`ExecResult::stdout_text`/`stderr_text` (UTF-8, invalid sequences replaced), which is what the helpers parse and the
agent's `bash` tool shows. `Sandbox::exec().run()` returns `ExecOutput`: the exit code (`128 + N` for a signal, when that sum fits an
`i32`; `-1` when it does not), `124` for a deadline, and the bytes. A stream `signal` whose `128 + S` does not fit is a
broken frame and never becomes an `ExecResult`. The response cap is on the decoded bytes of both streams together.

A job's `read` (`ReadChunk`) and `list` (`JobInfo`) carry `signal: Option<i32>` beside `status`: the signal that killed the shell,
whose code is then `128 + signal`; `None` for a shell that exited, even with 137. `JobStatus` stays the code, so followers that
want only the status are unchanged; the signal is read only where a state has a code (`exited`, `ended`). `run_held` and `follow`
return `JobEnd` (`Exit(code)` or `Signal(n)`, as a stream's final frame says it; `.code()` is the shell's status, `128 + n`).

## What is not here

The host command runner (`RealRunner`), `LocalFs`, the model-facing tools, the lazily attached `ExecCell`, the notify
callback receiver and the server-conformance verifier are agent policy and stay in `crates/agent`.

## Specification and tests

The normative protocol spec is the module doc of `src/exec_endpoint.rs` (the whole protocol); the vectors are in
`tests/fixtures/exec/`. Tests are small sibling files: `exec_stream_*` (frames, kill on disconnect), `exec_output` (raw exec is bytes: all 256 values on both streams, corrupt base64 is an error, the cap), `exec_notify_*`
(notify against the mock), `exec_jobs_vectors`, `token_refresh`, `sandbox_surface`, and `sdk_conformance` (the shared
matrix, with the reference driver in `tests/sdk_conformance/driver.rs`). Run them with `cargo nextest run -p beyond-sandbox`.
