# beyond-execd

**Connect to any sandbox that speaks the exec protocol.** This package does **not** create, pause, or
destroy VMs — lifecycle stays with the platform that gave you the URL (Beyond, E2B with
[`execd`](../../../crates/execd) installed, Docker, …). Here you run commands, read, write and search
files, and keep background jobs. No dependencies, sync and asyncio, fully typed. One platform wheel carries the
job client's kernel as a native library (see [A job survives a cut stream](#a-job-survives-a-cut-stream)).

```python
from beyond_execd import Sandbox

sb = Sandbox.connect("https://sandbox.example/exec", token="...")   # probes; bad URL/token fails here
sb.exec("git", ["status", "--porcelain"], cwd="/work").stdout_text  # argv, not a shell string
sb.files.write("/work/hello.py", "print('hi')\n")                   # atomic; str or bytes; keeps mode
sb.files.read_text("/work/hello.py")                                # UTF-8 view of read (lossy, like stdout_text)
sb.files.search("TODO", "/work", glob="*.py", before=1).hits        # rg, grep or busybox grep, whichever is there
with sb.stream("make", ["-j8"], cwd="/work") as frames:             # output as it happens; leaving kills it
    for frame in frames: print(frame)
dev = sb.jobs.start("npm", ["run", "dev"], cwd="/work")             # the sandbox keeps it, not this process
print(dev.cursor)                                                   # keep this; `sb.jobs.resume(cursor)` continues from it
```

```python
from beyond_execd import AsyncSandbox

sb = await AsyncSandbox.connect("https://sandbox.example/exec", token="...")
await sb.files.write("/work/a.txt", "x")
results = await asyncio.gather(sb.exec("uname"), sb.files.read_text("/work/a.txt"))
```

It speaks the exec protocol (one `POST` per command; streaming; sandbox-native jobs), as
served by [`execd`](../../../crates/execd) or any endpoint that implements it. Behaviour is specified
by [FILES-OVER-EXEC.md](../../conformance/FILES-OVER-EXEC.md) and proven by the shared conformance
matrix (`mise run test:clients`), which runs a driver for this package (`conformance/`, sync and async) against every
backend next to the Rust, MCP and TypeScript clients.

## Three layers, each usable alone

| layer       | what                                                                                               | import                                     |
| ----------- | -------------------------------------------------------------------------------------------------- | ------------------------------------------ |
| 1 Transport | raw exec: `run`, `stream`, and jobs                                                                | `HttpTransport`, `AsyncHttpTransport`      |
| 2 Helpers   | `Files` (stat, read, read_text, write, write_if_unchanged, delete, mkdir, list, search) and `Jobs` | `Files`, `Jobs`, `AsyncFiles`, `AsyncJobs` |
| 3 Surface   | `Sandbox` gathers them and always keeps raw exec in reach                                          | `Sandbox`, `AsyncSandbox`                  |

A helper is built on a transport's public `run` and nothing else, so everything in layer 2 works over
any transport. `sandbox.transport` is the transport; `sandbox.exec` and `sandbox.stream` are its calls.

Every failure is a `SandboxError` whose `kind` is the spec's error name (`not_found`, `is_directory`,
`permission_denied`, `conflict`, `auth`, `timeout`, `too_large`, `not_offered`, ...); each kind is
also a class (`NotFoundError`, `ConflictError`, `AuthError`, `NotOfferedError`, ...). A command that
exits non-zero is a result, not an error.

Every error also has a `code` (the sandbox's own, such as `name_taken` or `directory_not_empty`, else the
`kind`), a `hint` when there is something to say, and `retryable`: true only when the sandbox did nothing
(429, 503) or the connection was never made. `retry_after_s` is the `Retry-After` it sent.

## Time limits

A command has no time limit unless you set one (`timeout_ms`), in `exec`, `stream` and jobs alike. A command
that reaches its limit is a result (exit code 124), not an error; if no answer comes at all, the
`TimeoutError` names the limit. A dead connection is noticed without one. Each command a file helper runs has a
limit of its own, 120 s.

`files.delete(path, recursive=False)` removes a file, link or directory: a directory with entries needs
`recursive` (else `ConflictError`, code `directory_not_empty`), and a missing path is `NotFoundError`.

## Why argv, not a shell string

`exec("ls", ["-l", path])` takes the program and each argument separately. A path like `` `; rm -rf /` ``
is then one inert argument, never parsed by a shell. That matches the FILES-OVER-EXEC rule every helper
follows. Other sandbox SDKs often take one shell string — convenient until a model-supplied path is
interpolated. When you need a pipeline, run a **fixed** script and pass variables as `$1`, `$2`:

```python
sb.exec("sh", ["-c", 'find "$1" -name "$2"', "sh", dir, "*.py"])
```

## Connect probes

`Sandbox.connect(url, token=...)` builds the client and probes once (positional URL, keyword options —
idiomatic Python). A bad token raises `AuthError` there. `await AsyncSandbox.connect(...)` does the
same under asyncio. Construct `Sandbox(transport)` / `AsyncSandbox(transport)` when you already hold a
transport and do not want a probe (tests, BYO). The TypeScript client uses the same eager promise with
an options-object `await Sandbox.connect({ url, token })`.

## Jobs

A job is a command the sandbox keeps: it runs until it exits or is killed, whatever happens to your process or your
connection. `sb.jobs.start` returns a `Job`, a value (scope, id, mark, position) that holds no connection, so you can drop it
and rebuild it from `job.cursor`. `AsyncSandbox` returns an `AsyncJob`: the same names, `async for` and `await`.

```python
sb = Sandbox.connect(url, token)
job = sb.jobs.start("make", ["-j8"])
for chunk in job.output():
    sys.stdout.buffer.write(chunk.data)
end = job.wait(remove=True)          # end.exit_code, end.signal, end.status
```

`output()` follows the job to its end and keeps itself alive: a cut stream is reopened where it stopped, with the job's mark,
so each byte arrives once and a reopen can never read another job that reused the id. Leaving the loop (or cancelling the task)
detaches and never kills: the job belongs to the sandbox (`sb.stream` is the one that kills). A `Chunk` is
`(stream, data, offset, end, dropped)`: bytes (or `str` with `text=True`, one incremental decoder per stream; offsets stay byte
offsets), `dropped` is how many bytes were lost just before it (`gaps="error"` raises `OutputLostError` instead), and `stream` is
`"pty"` for a terminal.

| call                                                                                                                             | what it does                                                                                                                                                                      |
| -------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `sb.jobs.start(command, args, *, id, idempotency_key, cwd, env, label, name, retain_bytes, stdin, pty, hold, heartbeat_seconds)` | start; `pty=Pty(80, 24)` returns a `PtyJob`, the one handle with `resize(cols, rows)` (see Terminals); `hold=True` ties the job to this connection until `keep()` (see Held jobs) |
| `job.output(offset=, text=, gaps=)`                                                                                              | the output from `offset` (default: the handle's position, or `"seen"`)                                                                                                            |
| `job.collect(offset=, remove=)`                                                                                                  | `output()` to the end plus the end: a `Collected(end, output, stdout, stderr, dropped)`                                                                                           |
| `job.wait(timeout=, remove=)`                                                                                                    | the end, a `JobEnd`; memoized; never consumes output; a timeout raises `TimeoutError` (also the builtin) and never kills                                                          |
| `job.wait_for_output(str \| re.Pattern, timeout=)`                                                                               | return once the job has printed it (see Waiting for output); never kills                                                                                                          |
| `job.info()`                                                                                                                     | `JobInfo` (state, command, args, label, end, `started_at`, `ended_at`, offsets, kept, seen); `JobGoneError` once removed or reused                                                |
| `job.kill(grace_ms=, remove=)` / `job.send_signal("SIGINT")`                                                                     | TERM, grace, KILL over the group, and what survived / one signal, no grace                                                                                                        |
| `job.remove()`                                                                                                                   | this incarnation, ended only; `JobRunningError` for a running job                                                                                                                 |
| `job.stdin.write(data)` / `.close()` / `.position()` / `.write_at(at, data)`                                                     | positional stdin; a handle from `get` asks the sandbox where it is first                                                                                                          |
| `job.keep(num=, kind=, seen=, notify=)` / `job.mark_seen(offset)`                                                                | hand the job to the sandbox for good, and say where it reports its state changes / record what a person was shown                                                                 |
| `job.cursor` / `sb.jobs.resume(cursor)`                                                                                          | where this handle is, as a string to keep; resume exactly there after your own restart                                                                                            |
| `sb.jobs.get(id)`, `list()`, `remove_ended()`, `wipe(grace_ms=)`, `scope(name)`                                                  | the current incarnation of an id; the scope's jobs; `scope` is a view (`sb.jobs.scope("ci")`)                                                                                     |

#### Held jobs

A job is the sandbox's from the start. `hold=True` makes it yours until you say otherwise: the sandbox kills the job's group
if the connection that started it drops (the process ends, the network is cut) before `keep()`. That is the tool for a command
that must not outlive its caller. The handle keeps the connection open in the background (a daemon thread; a task under asyncio),
so `output()`, `wait()` and the cursor work as for any job. `keep()` hands the job over for good and releases the connection, and
takes the agent's fields: `num` (its number in a listing), `kind`, `seen` (what a person was shown) and `notify`, where the
sandbox reports the job's state changes.

```python
job = sb.jobs.start("sh", ["-c", "echo up; sleep 600"], hold=True)
# ... the job dies with this process, unless:
job.keep(num=3, kind="dev", notify=Notify("https://hooks.example.test/jobs", os.environ["HOOK_TOKEN"]))
info = job.info()                    # info.started_at; info.ended_at is None while it runs
```

`Notify(url, token)`: the sandbox checks it (`https`, or `http` to loopback only; no userinfo; a `token68` bearer of at most 512
bytes) and refuses the whole `keep` with an `InvalidRequestError` that names the rule and never the token (a `Notify`'s `repr`
hides it too). A later `keep()` without `notify` removes it. A callback is a hint: a receiver learns what happened the way a
reattach does, with `list`. Times come from the sandbox's records: `info()` has `started_at` and `ended_at`, and a `JobEnd` has the same
`ended_at`, read from the end's own frame (`None` from an endpoint that does not send one, never the client's clock).

### Waiting for output

```python
server = sb.jobs.start("npm", ["run", "start"])
server.wait_for_output(re.compile(r"listening on :\d+\n"), timeout=30)
```

It searches stdout and stderr, each by itself, from the oldest output still kept, so a line printed before the call counts,
and it leaves `output()`'s position alone. A string is found however the output is cut into chunks. A compiled pattern is
matched against output as it arrives, so `$` means the end of what has arrived, and a match longer than 16,384 characters
may be missed. Only that much is held, however much the job prints. If the job ends first it raises
`EndedBeforeOutputError` (`code` `ended_before_output`), with `end`, the end of the `output` and `dropped`: when `dropped`
is above 0 some output was never searched, so the text may have been printed.

### Terminals

A job started with `pty=Pty(cols, rows)` runs on a terminal and its handle is a `PtyJob` (`AsyncPtyJob` for asyncio). The terminal belongs
to the sandbox, so it outlives the viewer: a closed tab or a dropped connection leaves it running, and `resume(cursor)` brings the
viewer back to the same terminal at the same offset. A `PtyJob` keeps the latest size it was given and sends it again after every
reattach, before any output (the client kernel's `ResizeOnOpen`, `crates/job-client`), so a window that changed while the stream was
down is the size the program sees. `resize` is absolute: a retry changes nothing. A handle from `get` or `resume` sets no size until
it resizes, so it never sends an older one over another viewer's.

```python
# An interactive shell on a terminal.
term = sb.jobs.start("sh", [], pty=Pty(80, 24))
term.stdin.write("stty size\n")
# The viewer shows the screen until the program has answered.
shown = b""
for c in term.output():
    shown += c.data
    if b"24 80" in shown:
        break
# The viewer goes away (a closed tab, a dropped connection); the terminal runs on. It keeps its cursor.
cursor = term.cursor
# It comes back from the cursor, as the same terminal, and sizes it to its new window.
view = sb.jobs.resume(cursor)
view.resize(120, 40)
view.stdin.write("stty size; exit\n")
screen = b"".join(c.data for c in view.output()).decode()
# `shown` has "24 80" (the program before the viewer left), and `screen`, read on from the cursor, has "40 120".
```

A `JobEnd` is `JobExited(exit_code, status)`, `JobKilled(signal, status)` or `JobLost` (the sandbox no longer knows how it
ended), each with `ended_at` and `type`; narrow it with `isinstance`. `exit_code` is `None` unless the shell exited, and
`signal` is its Linux name (`"SIGKILL"`, not a host number) or `None`: the sandbox is Linux whatever your machine is. A non-zero exit is a result, never an error. `wait(remove=True)` deletes the job once its end
was handed to you, and only that incarnation; leave it off and the job and its end stay for every other reader until
`job.remove()`.

`job.cursor` (`j1.scope.id.mark.offset.check`) names one incarnation at one offset, so `sb.jobs.resume(cursor)` never re-reads
or skips a byte and never reads a later job that reused the id (`JobGoneError`); a cursor that was cut or changed is
`InvalidRequestError`.

A start carries an idempotency key, one per `start()` call unless you pass `idempotency_key`: a start whose answer was lost is
sent again and answers the same job, and the key of another command is `KeyConflictError`. Pass your own so a re-run of a whole
program returns its job.

Job failures are typed, each a subclass of the kind it was before (`except NotFoundError` keeps working): `JobGoneError` (a
`NotFoundError`), `JobExistsError` and `KeyConflictError` (`ConflictError`s), `JobRunningError` (a `ConflictError`), `DiskFullError`
(an `IoError`: 507), `OutputLostError` (kind `output_lost`), and for stdin `StdinClosedError` (`.reason` is `"never_opened"`,
`"closed"` or `"hung_up"`), and `StdinGapError`, and `SandboxGoneError` and `SessionEndedError` (`NotFoundError`s: the one answer that ends a handle for a sandbox it cannot reach, the backend's own word that the sandbox no longer exists or that the front's session has ended; a busy front, a refused connection or a 502 that is not that answer never ends a handle). A busy endpoint (429, 502 to 504), a cut and a short write are not errors: the client kernel (`write.rs`) waits and sends the same position again, from the first byte the endpoint does not hold, until the write lands. `TimeoutError` is a `SandboxError` and the
builtin `TimeoutError`, so `except TimeoutError` works whichever you mean.

Every wire op is one level down, under the wire's names, with nothing hidden: the `job_call` and `job_open` of
`sb.transport`.

## A job survives a cut stream

`job.output()`, `job.collect()`, `job.wait()` and `jobs.start` run the **job client kernel**
([`crates/job-client`](../../../crates/job-client), every decision proven in Verus), the same function the Rust
and TypeScript SDKs run. A cut or silent stream is reopened at the offset reached, with the job's mark, so each
byte arrives once and a reopen can never read another job that reused the id; a busy endpoint (`429`, `502`, `503`,
`504`, `Retry-After`) is waited out; a refusal that will not change (`404`, `409`, `507`, `401`, `403`, `500`, a bad
frame) is one typed error. When the endpoint stays unreachable the handle keeps trying and says so through
`on_reconnecting(Reconnecting(attempts, since_ms))`; it ends only when the job does, the endpoint refuses for
good, or you stop iterating, or your `timeout=` (seconds, on `wait`) passes:
the kernel's `Deadline`, which raises `TimeoutError`; it is checked between frames and waits, so a quiet stream notices it at its
next heartbeat. One start is the exception: a `start` whose first request cannot connect at all (refused, unreachable, the name
does not resolve) while nothing of it was ever answered ends with `ConnectError` (a `TransportError`): nothing was started and
nobody answered. Once any request of it was answered or lost, a failure to connect keeps trying like every other. An endpoint that does not name the job's mark is `NotOfferedError`, before any byte.

Python holds none of that. `_held.py` makes the request the kernel names, reads the answer, and does what the
kernel's actions say; `tests/test_no_decision.py` fails if it grows a status code, an offset sum, a retry counter
or a time constant. The kernel is a native library (`crates/job-client-ffi`, built as a `cdylib`) loaded with
`ctypes` (`_kernel.py`): there is no pure-Python copy of the decisions to fall back on.

**Wheels.** The package ships as one `py3-none-<platform>` wheel per platform (the library needs no CPython ABI):
linux x86_64 and aarch64 (manylinux and musllinux), macOS x86_64 and arm64, windows x86_64, built and
smoke-tested on each platform by `.github/workflows/sdk-python-wheels.yml`. There is no sdist: a platform
without a wheel does not install, rather than run decisions that are not the proven ones.

**From a checkout**, `mise run install:py` builds the library into `src/beyond_execd/_native/` (untracked) with the
compiler pinned in `crates/job-client-ffi/toolchain`. A library older than its sources fails
`tests/test_kernel.py`; rebuild with `mise run build:py-kernel`.

### Breaking

- `sb.jobs` is the handle surface. The calls that took `(scope, job, ...)` are gone: `jobs.start(scope, job, command, args)` is
  `jobs.start(command, args, id=...)` returning a `Job`; `follow` and `collect` are `job.output()` and `job.collect()`; `kill`,
  `remove`, `signal` (now `send_signal`), `write_stdin`, `resize`, `keep` and `seen` (now `mark_seen`) are methods of the `Job`;
  `start_held`, `read` and the many-ids forms are the wire's own ops, sent through `sb.transport.job_call` and `job_open`. The scope is
  `Sandbox.connect(url, scope=...)` or `sb.jobs.scope(name)` (default `"default"`).
- `JobInfo` is the handle surface's (`state`, `end`, `started_at`); the wire's shape is `JobInfoWire`. The stream's last event
  is `JobEndFrame`; `JobEnd` is how a job ended (`exit_code`, `signal` as a name, `status`, `ended_at`).
- `TimeoutError` is now also the builtin `TimeoutError`.
- `exec` and `stream` have no default time limit: a custom transport gets `timeout_ms=None` when the caller set none.
- Every start carries an idempotency key: yours (1 to 128 characters of `[0-9A-Za-z._:-]`), else one generated for the call.
- A start of an existing id is `JobExistsError`, a full disk `DiskFullError`, and a stdin write's 409 is `StdinClosedError` or `StdinGapError` (both `ConflictError`s); its 429 is waited out, not raised.
- A custom `job_call` is passed `heartbeat_seconds` only when set. `job_stream` is replaced by `job_open(job, silence_ms, *, command, args, cwd, env, heartbeat_seconds)`: one request, answered with its status (a `JobOpened`: `status`, `retry_after_s`, `detail`, `lines`, `close`), never retried and never an exception for a refusal. The kernel decides what the status means. `AsyncJobTransport.job_open` is the awaited twin (`AsyncJobOpened`).
- A job mark is 1 to 32 hex digits.
- The wheel is platform-specific and there is no sdist.

## Logs

`sb.logs()` is the output of the jobs of `sb.jobs`' scope as one list in time order: each entry is a `line`, `started`,
`exited` or `gap` (missing output, with its `bytes` when the sandbox knows them), told apart by `type`. A type a newer
sandbox adds is given as `unknown`, with its `kind` and `raw`; a line whose `context` was cut short says
`context_cut`. It takes `query`, `job` (one or several), `since`,
`until`, `tail`, `limit` (lines in all), `context`, `follow` and `all_scopes`. Without `follow` it reads to the end.
With it, a lost connection is reopened from the last cursor, so no line is lost or repeated; with `until`, the loop
ends once that time has passed; `close()`, `with`, or
dropping the loop's iterator closes it. `logs.cursor` covers what you were given: keep it and pass it back as `cursor`,
with the same filters. It moves once per batch, so stopping inside a batch gives that batch again. A refusal (`409`,
`cursor_query_mismatch`) is raised, never answered by starting over. A bad `query` raises
`InvalidQueryError`, whose `at` (when the sandbox is sure) is the index into your string where it goes wrong. A `tail`
is read whole before the first entry: past about 4 MiB it gives the newest lines, sets `truncated`, and `before` reads
the older ones. Searches run one at a time in a
sandbox: a busy one is waited for (`busy_timeout_ms`, default 30 s) and only then raised, as `SearchBusyError`.
`skipped_long_lines` counts the lines over 1 MiB a `query` left out. `AsyncSandbox.logs()` is the same, with
`async for`.

```python
# Watch for trouble, with crashes in place.
with sb.logs(query="level:>=warn", since="10m", follow=True) as logs:
    for e in logs:
        if e.type == "line":
            print(e.job, e.line)
        elif e.type == "exited":
            print(e.job, "stopped with", e.code)

# The newest 200 lines of two programs.
for e in sb.logs(job=["api", "worker"], tail=200):
    if e.type == "line":
        print(e.line)

# Read what is new since last time.
logs = sb.logs(cursor=load())
for e in logs:
    handle(e)
save(logs.cursor)
```

`name` on a job names it, so `logs()` can ask for it; a running job holds its name (a second is
`ConflictError`, code `name_taken`), and `info().run` counts the runs of it. `retain_bytes` is how much of the
job's output the sandbox keeps (at least 8 MiB).

`sb.log_fields(**filters)` says what fields those lines have, with their most common values, and
`sb.log_counts(start, end, calculations=, breakdowns=, granularity_seconds=, query=)` counts them over time.
When an answer says `more`, pass its `cursor` back.

```python
now = datetime.now(timezone.utc)
counts = sb.log_counts(now - timedelta(hours=1), now, calculations=[LogCalculation("count")], breakdowns=["level"])
```

Job names, `retain_bytes`, `log_fields` and `log_counts` need an `execd` that has them; one that ignores names is
`NotOfferedError` and the job is stopped, but one that ignores `retain_bytes` cannot be told apart.

## Authentication

`token` is a string, or a function that returns one. The function is called on first use and once
more if the endpoint answers `401`, after which that one request is sent again. That is the only
retry in the package; every other failure is reported as it happened.

```python
Sandbox.connect(url, token=lambda: fetch_short_lived_token())
await AsyncSandbox.connect(url, token=fetch_token_async)    # a coroutine function works too
```

## Bring your own transport

A transport is anything with `run` (and `stream`, `job_call`, `job_open` for the rest): an SSH
session, `docker exec`, a vendor SDK, a test double. `Files` needs only `run`. This one runs commands
locally:

```python
import subprocess
from beyond_execd import ExecResult, Files

class LocalTransport:
    def run(self, command, args=(), *, cwd=None, timeout_ms=None, stdin=None):
        p = subprocess.run([command, *args], cwd=cwd, input=stdin or b"", capture_output=True,
                           timeout=None if timeout_ms is None else timeout_ms / 1000)
        return ExecResult(p.returncode, p.stdout, p.stderr)

files = Files(LocalTransport())
files.write("/tmp/x", "hello")      # the same atomic write and search, with no HTTP at all
```

`HttpTransport` is the default implementation, not the definition. `Sandbox` and `Jobs` also need
`stream`, `job_call` and `job_open` (see `JobTransport`).

## Your own helper on raw exec

The file helpers have no private powers. Anything they do, you can do with `exec`:

```python
def changed_since(sb: Sandbox, root: str, marker: str) -> list[str]:
    r = sb.exec("find", [root, "-type", "f", "-newer", marker])
    return sorted(r.stdout_text.split())
```

Pass anything variable as its own argument. A pipeline is a fixed script run as
`sh -c SCRIPT sh ARG...` with the variable parts arriving as `$1`, `$2`; never build a command line
from a path.

## Copy whole trees

`upload` and `download` move a directory between this machine and the sandbox as a tar stream over
plain exec, so the sandbox needs only `sh` and a `tar` (GNU or busybox), and this machine none.
Modes, mtimes and symlinks survive; a link is copied as a link, never followed.

```python
sb.upload("./project", "/work/project")            # a directory's contents, or a list of paths
sb.download("/work/project", "./out")              # a directory's contents, or one file
```

- **One request** when the archive fits `chunk_bytes` (16 MiB); larger trees are staged in chunks
  and extracted by one last command. Memory held is about two chunks, however big the tree.
- **Downloads stream**: stdout frames are spooled to an unnamed temporary file as they arrive and read
  back with the standard library's `tarfile` (no dependency), so size is not capped by the one-shot
  response limit and memory stays flat.
- **The sandbox is not trusted.** A member with `..`, an absolute name, or a path below a symlink is
  refused (`protocol`, `unsafe archive member NAME: ...`); nothing is written through a link.
- **A link that leads out is skipped.** A symbolic or hard link whose target is absolute or leads out
  of the destination (a virtualenv's `.venv/bin/python -> /usr/bin/python3`) is not made. The download
  succeeds and reports it in `skipped_links` (path and target, the first 1,000; `skipped_link_count`
  counts all). `tarfile`'s `filter="data"` is not used: it fails the whole extraction on such a link,
  and it accepts a `..` through a folder that is not there yet.
- **Failures are reported**: a destination that is a file is `not_a_directory`, a read-only or full
  filesystem is `io` naming it, a directory this call created is removed on failure.

Both return a `Transfer(files, dirs, links, bytes, skipped_links, skipped_link_count)`; `AsyncSandbox` has the same two methods.

## Behaviour worth knowing

- `files.write` replaces a file atomically (temp beside the file, then `mv`), keeps its mode, writes
  through symlinks, and never leaves a temp behind; `data` is `str` (UTF-8) or `bytes` and travels as
  the command's stdin. `files.read_text` is `read` decoded the same way as `stdout_text`.
  `files.write_if_unchanged(path, data, expected_mtime)` raises `ConflictError` on a mismatch
  (`None` means the file must not exist); it is two round trips, a guard rather than a lock.
- `files.search` picks `rg`, GNU `grep` or busybox `grep`, reports the engine
  (`sandbox.capabilities().search_engine`), sorts by path components, counts only matches toward
  `limit`, and clips long lines around the match. Engines differ in regex dialect and in honouring
  `.gitignore`; the report says which one ran.
- **Raw exec is bytes.** `sandbox.exec()` returns `stdout` and `stderr` as `bytes` (`stdout_text` and
  `stderr_text` are the lossy views): the endpoint answers both as base64, so a `tar`, a `gzip` or a
  `cat` of a binary comes back intact. The file and job helpers decode that output as text in one
  place, `ExecResult.stdout_text` / `stderr_text`.
- The response of a one-shot call is read incrementally and capped at 16 MiB (of decoded output, stdout and
  stderr together); over the cap the call raises `TooLargeError` and says the command ran. Streams are never
  buffered whole.
- Closing a stream (`with`, `.close()`) kills the command. Jobs outlive the connection that started
  them: start with `jobs.start`, follow with `job.output()` or `job.collect()`, stop with `job.kill()`.
- One connection per request, no pooling and no proxy support: the standard library's `socket` and
  `ssl`, or `asyncio` streams, and nothing else. TLS verifies the certificate against the system
  roots (the default context is built once per transport); pass `ssl_context=` to change that.
- The environment (busybox or GNU `find`, `rg` or `grep`, `dd`/`base64` flags) is probed once per
  `Sandbox` in a single `sh -c` round trip: `connect` runs it up front; constructing from a transport
  probes on the first read, list or search. Writes need no probe. A probe that fails (unreachable,
  `401`) raises and is not remembered.

## How it is built

`_wire.py` and `_http.py` are the protocol and an HTTP/1.1 framing with no I/O; `transport.py` moves
bytes with `socket`, `atransport.py` with `asyncio` streams. The helpers (`_fs.py`, `_jobs.py`; the `Job` handle's value logic is `_job.py`) are
generators that _ask_ for commands and are driven by `transport.run` or `await transport.run`
(`_drive.py`), so each helper exists once, for sync and async. The job handle (`_held.py`) is the same kind of
generator: it asks for a request (`Open`), a line (`NextLine`) or a wait (`Sleep`), whichever the kernel
(`_kernel.py`, the native library) says next, and the two drivers do it. The shell scripts
in `_scripts.py` are generated from the reference (`scripts/gen_scripts.py`, checked by a test).

`_api.py` is every type and operation of execd's `openapi.json`, written by `../tools/wiregen` (`mise run gen:py`;
`check:py` fails when it is not current). It does no I/O: an operation is a function that returns the request to send
and how to read what comes back. What is sent is as closed as the spec; what is received accepts unknown members and
values. The one union no field tells apart, a line of a followed logs read, is read by `_api_readers.py`. The logs
routes use it; exec, jobs and files still speak the older protocol.

## Develop

```sh
mise run install:py    # .venv from uv.lock with the dev tools, and the native kernel
mise run check:py      # ruff format + lint, mypy --strict
mise run test:py       # pytest; loopback tests run a real execd
mise run test:py-broken-kernel  # the handle against a kernel with 429 changed to 428: red, as it must be
mise run test:clients  # the shared conformance matrix, every client
```

Python 3.11 or newer. MIT.
