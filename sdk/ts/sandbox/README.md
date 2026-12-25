# @beyond.dev/execd

**Connect to any sandbox that runs `execd`.** This package does **not** create, pause, or
destroy VMs: that stays with the platform that gave you the URL (Beyond, or any machine with
[`execd`](../../../crates/execd/README.md) installed). Here you run commands, stream them,
read and write files atomically, search, and keep background jobs. No runtime dependencies: `fetch`
and web streams, on Node 22+ and Bun.

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXEC_URL!,
  token: process.env.EXEC_TOKEN,
}); // one request: a bad URL or token fails here

const { exitCode, stdoutText } = await sb.exec("uname", ["-sr"]); // argv, not a shell string
await sb.files.write("/work/hello.txt", "hello\n"); // atomic, keeps the file's mode
console.log(await sb.files.readText("/work/hello.txt"));

const { matches } = await sb.files.search({
  pattern: "hel+o",
  path: "/work",
  before: 1,
  after: 1,
});
for await (const frame of sb.stream("sh", ["-c", "make"])) {
  if (frame.type === "stdout") process.stdout.write(frame.data); // break out and the sandbox kills the command
}
const dev = await sb.jobs.start("npm", ["run", "dev"]); // survives this process
```

**Proven, not claimed.** The package's tests run every call against a real `execd`, and it ships a conformance driver
(`dist/driver.mjs`) for the shared scenarios of [`sdk/conformance`](../../conformance/README.md). Files are execd's `/v1`
routes; only `mkdir` is a command. The types of every `/v1` request and answer are generated from execd's OpenAPI
document (`mise run generate:ts-types`).

## Three layers, each usable alone

```text
Sandbox    exec, stream, files, jobs, transport        one object over any transport
Files, Jobs                                            built on the Transport and nothing else
Transport  run, stream, jobs, files                    replace it with ssh, docker exec, a vendor SDK, a test double
```

1. **Transport** is the whole interface a sandbox needs:
   `run(command, args, { cwd, timeoutMs, stdin }) -> { exitCode, stdout, stderr }` with bytes in and out, `stream` (frames), and
   `jobs` (the wire's ops: start, open, list, read, keep, seen, kill, remove, wipe, writeStdin, resize, signal), and optionally
   `files` (the `/v1/files` routes). Without `files`, every file call but `mkdir` is `not_offered`.
   `HttpTransport({ url, token })` is the default: `token` is a string, or `() => Promise<string>` which is called again once on
   a `401`, retrying that request once (never a streamed write). That is the only retry the package makes. It never follows a
   redirect: that would replay the command, and your headers, at another address.
2. **`Files` and `Jobs`** take any `Transport`: `new Files(transport)`, `new Jobs(transport)`. They never touch anything
   but the transport, so a helper you write has the same powers.
3. **`Sandbox`** composes both and always exposes raw exec (`sb.exec`, `sb.stream`, `sb.transport`).

### Why argv, not a shell string

`exec("ls", ["-l", path])` takes the program and each argument separately. A path like `` `; rm -rf /` `` is then one
inert argument, never parsed by a shell. One string for a whole command is convenient until a
model-supplied path is interpolated. When you need a pipeline, run a **fixed** script and pass variables as `$1`, `$2`:

```ts
await sb.exec("sh", ["-c", "find \"$1\" -name \"$2\"", "sh", dir, "*.ts"]);
```

### Raw exec is bytes

`sb.exec()` returns `stdout` and `stderr` as `Uint8Array` (`stdoutText` and `stderrText` are the lossy UTF-8 views). On the wire
both are standard base64, so a `tar`, a `gzip` or a `cat` of a binary comes back intact. The file and job helpers decode output
as text in one place (`text()` in `src/bytes.ts`). A program the command leaves running is killed when the command ends;
`background` names each (`{ pid, argv0 }`). Run a server as a job instead.

### Files

Paths are absolute, or relative to execd's root. Each call is one request; a refusal is a typed error with
execd's `code`.

| call                                                        | notes                                                                                                                                                       |
| ----------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `stat(path, { etag })`                                      | `null` if absent; follows symlinks. The ETag only when asked: it is a hash of the whole file, so without it 1 GB costs what 4 KB does                       |
| `read(path, { offset, max })`, `readStream`                 | a missing file is `not_found`, never an empty file; a FIFO or device is refused                                                                             |
| `write(path, data, { ifUnchanged, createOnly })`            | atomic; makes parents; keeps owner and mode; writes through symlinks; answers the stat with its `etag`. A condition that fails is `PreconditionFailedError` |
| `delete(path, { recursive })`                               | the path itself, never a link's target; a non-empty directory needs `recursive` (`directory_not_empty`); a path ending in `.` or `..` is refused            |
| `mkdir(path)`                                               | `mkdir -p`, the one command: execd has no route for it                                                                                                      |
| `list(path, { glob, depth, limit, ignore })`                | everything in the folder, ignored files and `.git` too, unless `ignore: true`; `{ entries, truncated, truncatedBy, skippedUnreadable }`                     |
| `search({ pattern, path, literal, ignoreCase, glob, ... })` | execd's one engine; skips ignored files unless `ignore: false`; `{ matches, truncated, truncatedBy, skippedUnreadable }`                                    |

A read or list gives up after 120 s of silence; a write or upload after 600 s.

`write` takes a string, bytes or a `ReadableStream<Uint8Array>`. A stream is sent as it is read, never held whole, and
no length is needed. It can be sent once: the call takes it (it stays locked), closes it however the call ends and never
retries, not even on a `401`; a token function is asked before each such write. If the stream fails, its own error is
thrown and nothing is written. Any other error has `nothingWritten: true` when the body never left whole, or no
connection was made, so the file cannot have changed; `false` says nothing either way, and `code` does.

A stream goes in frames that say where it ends, since over HTTP/2 `fetch` can deliver a body that broke as a whole one.
An execd too old for that refuses it (`InvalidRequestError`); it is not sent another way.

```ts
await sb.files.write("/work/model.bin", (await fetch(url)).body!);
```

### Time limits

A command has no time limit unless you set one (`timeoutMs`), in `exec`, `stream` and jobs alike. A command that reaches
its limit is a result (exit code 124, and `timedOut: true` from an execd that says so), not an error; if no answer comes at all, the `TimeoutError` names the limit. A dead
connection is noticed without one.

A request that is never answered does end: with no `timeoutMs`, the endpoint has 60 s to begin its response (longer for a long `heartbeatSeconds` or a `stdin` over 1 MiB), and nothing limits how long it then runs. After that an `exec`, `stream` or log follow is `TimeoutError`, and a job's start or follow is sent again, a start with the same key (a held start that execd had already run comes back as that job, killed when the first connection closed, never a second run).

### Bulk copy

```ts
await sandbox.upload("./project", "/work/project"); // a directory's contents
await sandbox.upload(["./a.txt", "./data"], "/work/in"); // each by base name
await sandbox.download("/work/out", "./out"); // a directory, or one file
```

Trees move as one `tar` stream over `/v1/files/archive`: modes, mtimes and symlinks are kept and nothing is followed. The archive is written and read by this package, so the local machine needs no `tar`, and it is never held whole.

An upload overwrites what has the same name, keeps the rest, and is all or nothing: nothing changes until the whole tar has arrived and been checked. A file where a directory is, or the reverse, is `ArchiveConflictError`. If applying it fails part-way, `PartialUploadError` says what is in place (`applied`) and what is not (`notApplied`).

The sandbox is not trusted on download: a member with `..` or an absolute name, one below a symlink (made by the archive or already local), or a hard link to anything the archive did not write, is refused as `protocol` (`unsafe archive member ...`) and the stream is closed. On Windows so is a name that Windows reads as something else (`..\x`, `C:x`, `NUL`). A name that is not UTF-8 is written by its bytes (a system that refuses such a name says which one). A download that does not arrive whole throws, whether the connection was cut or the sandbox could not read a file; what was extracted before that stays in `localDir`.

A symbolic or hard link whose target is absolute or leads out of `localDir` (a virtualenv's `.venv/bin/python -> /usr/bin/python3`) is not made. The download goes on and succeeds, and says what it left out: `skippedLinks` (`{ path, target }`, the first 1,000) and `skippedLinkCount` (all of them). `links` does not count them, what already stands in such a link's place is left as it is, and a hard link to a skipped link is skipped too. A `..` counts as staying inside only when it leaves a folder that is already there as a folder, so a link that reaches out of one that arrives later in the archive is skipped as well.

### Jobs

A job is a command the sandbox keeps: it runs until it exits or is killed, whatever happens to your process or your
connection. `sb.jobs.start` returns a `Job`, a value (scope, id, mark, position) that holds no connection, so you can
drop it and rebuild it from `job.cursor`.

```ts
const sb = await Sandbox.connect({ url, token });
const job = await sb.jobs.start("make", ["-j8"]);
for await (const chunk of job.output()) process.stdout.write(chunk.data);
const { exitCode, signal } = await job.wait({ remove: true });
```

`output()` follows the job to its end and keeps itself alive: a cut stream is reopened where it stopped, with the job's
mark, so each byte arrives once and a reopen can never read another job that reused the id. Breaking out of the loop
detaches and never kills (a job belongs to the sandbox; `sb.stream` is the one that kills). A `Chunk` is
`{ stream, data, offset, end, dropped }`: bytes (or text with `encoding: "utf8"`, one streaming decoder per stream; offsets
stay byte offsets), `dropped` is how many bytes were lost just before it (`gaps: "error"` throws `OutputLostError`
instead), and `stream` is `"pty"` for a terminal. A character split by a `break` is not lost: the handle keeps its first
bytes for the next `output()`, and `job.cursor` stays before them.

Every call on a handle names its own job (the id and its `mark`). Once the id names another job, `kill`, `remove`,
`signal`, `resize`, `keep`, `markSeen`, `stdin` and `info` are `JobGoneError` and do nothing to it. This needs an `execd`
that takes a `mark` on `signal` and `stdin`; an older one refuses those calls.

`stdin.write` and `stdin.end` of one handle go out in the order you call them, one at a time, so you need not await each.
When one fails, the ones queued behind it fail with `ConflictError` and send nothing. Two handles of one job do not share
that order, and `writeAt` is at your own position.

A write waits as long as the job takes to read its input. A job that never reads keeps it waiting for as long as it
lives. To stop waiting, pass `signal` to `write`, `writeAt` or `end`:

```ts
await job.stdin.write(data, { signal: AbortSignal.timeout(10_000) });
```

The call ends at once with `StdinAbortedError` (a `TransportError`) and closes its connection. The job runs on.

- `written` counts the bytes of this call that the sandbox said it took.
- `exact: true` means nothing was sent: `written` is 0.
- `exact: false` means `written` is a lower bound. The sandbox may have taken more. `position()` asks it.

The next `write` on the handle takes the stream and goes on from where it then stands. The bytes the stopped call got
in stay in the stream, ahead of it; nothing of it can land afterwards. On a terminal the take waits until the program
has read what the terminal was already handed.

A handle from `get` or `resume`, or one whose last write failed, takes the stream the same way before it writes. When
another handle or process has taken it since, the call is `StdinTakenError` (a `ConflictError`): `written` is how many
bytes of the call landed for certain, and the next `write` takes the stream back. `position()` only reads. All of this
needs an `execd` with `take`; an older one is `NotOfferedError`, and nothing is sent.

| call                                                                                                                                   | what it does                                                                                                                                                                           |
| -------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `sb.jobs.start(command, args, { id, idempotencyKey, cwd, env, label, name, retainBytes, stdin, pty, hold, heartbeatSeconds, signal })` | start; `pty: { cols, rows }` returns a `PtyJob`, the one handle with `resize(cols, rows)` (see Terminals); `hold: true` ties the job to this connection until `keep()` (see Held jobs) |
| `job.output({ from, encoding, gaps, signal })`                                                                                         | the output from `from` (default: the handle's position, or `"seen"`)                                                                                                                   |
| `job.collect({ from, remove })`                                                                                                        | `output()` to the end plus the end: `{ end, output, stdout, stderr, dropped }`; at most `maxBytes` (16 MiB), else `OutputTooLargeError` with what was read                             |
| `job.wait({ timeoutMs, remove, signal })`                                                                                              | the end, a `JobEnd`; memoized; never consumes output; a timeout (`TimeoutError`) never kills                                                                                           |
| `job.waitForOutput(text \| RegExp, { timeoutMs, signal })`                                                                             | resolve once the job has printed it (see Waiting for output); never kills                                                                                                              |
| `job.info()`                                                                                                                           | `JobInfo` (state, command, args, label, end, `startedAt`, `endedAt`, offsets, kept, seen); `JobGoneError` once removed or reused                                                       |
| `job.kill({ graceMs, remove })` / `job.signal("SIGINT")`                                                                               | TERM, grace, KILL over the group, and what survived / one signal, no grace                                                                                                             |
| `job.remove()`                                                                                                                         | this incarnation, ended only; `JobRunningError` for a running job                                                                                                                      |
| `job.stdin.write(data)` / `.end()` / `.position()` / `.writeAt(at, data)`                                                              | positional stdin, at most 128 KiB a write; a handle from `get` takes the stream before it writes                                                                                       |
| `job.keep({ num, kind, seen, notify })` / `job.markSeen(offset)`                                                                       | hand the job to the sandbox for good, and say where it reports its state changes / record what a person was shown                                                                      |
| `job.cursor` / `sb.jobs.resume(cursor)`                                                                                                | where this handle is, as a string to keep; resume exactly there after your own restart                                                                                                 |
| `sb.jobs.get(id)`, `list()`, `removeEnded()`, `wipe({ graceMs })`, `scope(name)`                                                       | the current incarnation of an id; the scope's jobs; `scope` is a view (`sb.jobs.scope("ci")`)                                                                                          |

#### Held jobs

A job is the sandbox's from the start. `hold: true` makes it yours until you say otherwise: the sandbox kills the job's
group if the connection that started it drops (the process ends, the network is cut) before `keep()`. That is the tool for
a command that must not outlive its caller. The handle keeps the connection open in the background, so a script that never
keeps a held job does not exit before the job ends; `output()`, `wait()` and the cursor work as for any job. `keep()`
hands the job over for good and releases the connection, and takes the agent's fields: `num` (its number in a listing),
`kind`, `seen` (what a person was shown) and `notify`, where the sandbox reports the job's state changes.

```ts
const job = await sb.jobs.start("sh", ["-c", "echo up; sleep 600"], {
  hold: true,
});
// ... the job dies with this process, unless:
await job.keep({
  num: 3,
  kind: "dev",
  notify: {
    url: "https://hooks.example.test/jobs",
    token: process.env.HOOK_TOKEN!,
  },
});
const { startedAt, endedAt } = await job.info(); // endedAt: null while it runs
```

`notify` is `{ url, token }`: the sandbox checks it (`https`, or `http` to loopback only; no userinfo; a `token68` bearer
of at most 512 bytes) and refuses the whole `keep` with an `InvalidRequestError` that names the rule and never the token. A
later `keep()` without `notify` removes it. A callback is a hint: a receiver learns what happened the way a reattach does,
with `list`. The token is sent once and is held by no handle. Times come from the sandbox's records: `info()` has
`startedAt` and `endedAt`, and a `JobEnd` has the same `endedAt`, read from the end's own frame (`null` from an endpoint that does not send one, never the client's clock).

#### Waiting for output

```ts
const server = await sb.jobs.start("npm", ["run", "start"]);
await server.waitForOutput(/listening on :\d+\n/, { timeoutMs: 30_000 });
```

It searches stdout and stderr, each by itself, from the oldest output still kept, so a line printed before the call
counts, and it leaves `output()`'s position alone. A string is found however the output is cut into chunks. A `RegExp` is
matched against output as it arrives, so `$` means the end of what has arrived, and a match longer than 16,384 characters
(`REGEXP_WINDOW`) may be missed. Only that much is held, however much the job prints. If the job ends first it throws
`EndedBeforeOutputError` (`code` `ended_before_output`), with `end`, the end of the `output` and `dropped`: when `dropped`
is above 0 some output was never searched, so the text may have been printed.

#### Terminals

A job started with `pty: { cols, rows }` runs on a terminal and its handle is a `PtyJob`. The terminal belongs to the sandbox, so
it outlives the viewer: a closed tab or a dropped connection leaves it running, and `resume(cursor)` brings the viewer back to
the same terminal at the same offset. A `PtyJob` keeps the latest size it was given and sends it again after every
reattach, before any output (the client kernel's `ResizeOnOpen`, `crates/job-client`), so a window that changed while the
stream was down is the size the program sees. `resize` is absolute: a retry changes nothing. A handle from `get` or `resume`
sets no size until it resizes, so it never sends an older one over another viewer's.

```ts
// An interactive shell on a terminal.
const term = await sb.jobs.start("sh", [], { pty: { cols: 80, rows: 24 } });
await term.stdin.write("stty size\n");
// The viewer shows the screen until the program has answered.
let shown = "";
for await (const c of term.output({ encoding: "utf8" })) {
  shown += c.data;
  if (shown.includes("24 80")) break;
}
// The viewer goes away (a closed tab, a dropped connection); the terminal runs on. It keeps its cursor.
const cursor = term.cursor;
// It comes back from the cursor, as the same terminal, and sizes it to its new window.
const view = (await sb.jobs.resume(cursor)) as PtyJob;
await view.resize(120, 40);
await view.stdin.write("stty size; exit\n");
let screen = "";
for await (const c of view.output({ encoding: "utf8" })) screen += c.data;
// `shown` has "24 80" (the program before the viewer left), and `screen`, read on from the cursor, has "40 120".
```

A `JobEnd` is `{ type: "exited", exitCode, status }`, `{ type: "killed", signal, status }` or `{ type: "lost" }` (the
sandbox no longer knows how it ended), each with `endedAt`; check `type` and the compiler knows which fields are set.
`exitCode` is `null` unless the shell exited, and `signal` is its Linux name (`"SIGKILL"`) or `null`: the sandbox is Linux
whatever your machine is. A non-zero exit is a result, never an error. `wait({ remove: true })` deletes the job once its
end was handed to you, and only that incarnation; leave it off and the job and its end stay for every other reader until
`job.remove()`.

`job.cursor` (`j1.scope.id.mark.offset.check`) names one incarnation at one offset, so `sb.jobs.resume(cursor)` never
re-reads or skips a byte and never reads a later job that reused the id (`JobGoneError`); a cursor that was cut or changed is
`InvalidRequestError`. A bare offset cannot do that, which is why `output({ from })` only seeks inside a handle.

`list()` gives a job in a state this version does not know as `state: "unknown"` with the sandbox's word in `rawState`, and
a row it cannot read fails the call (`ProtocolError`) rather than being left out.

A start carries an idempotency key, one per `start()` call unless you pass `idempotencyKey`: a start whose answer was lost is
sent again and answers the same job, and the key of another command is `KeyConflictError`. Pass your own so a re-run of a whole
program returns its job.

An endpoint is out of reach: the handle keeps trying until the job ends, the endpoint refuses for good, or you stop
(`onReconnecting({ attempts, sinceMs })` says it is trying; it never gives up on its own, because the client kernel has no
exhaustion state: `resume(cursor)` is how a later process picks up). Every decision (the status table, the offset to reopen
at, the wait before each retry, the silence limit) is the job client kernel's (`crates/job-client`, proven in Verus), compiled
to WASM and inlined in the package (`src/kernel/wasm.ts`); `src/held.ts` only does the I/O the kernel names.
`crates/job-client-ffi/build.sh` rebuilds the WASM; CI fails when the committed bytes are not what the sources build to. An
endpoint that does not name the job's mark (it predates marks) is `NotOfferedError`: the handle fails closed.

Job failures are typed, each a subclass of the kind it was before (`catch (e) { if (e instanceof NotFoundError) ... }` keeps
working): `JobGoneError` (a `NotFoundError`), `JobExistsError` and `KeyConflictError` (`ConflictError`s: `start` of an id that
exists, or a key used for another command), `JobRunningError` (a `ConflictError`), `DiskFullError` (an `IoError`: 507),
`OutputLostError` (kind `output_lost`), `SandboxGoneError` and `SessionEndedError` (`NotFoundError`s: the one answer that ends a handle for a sandbox it cannot reach, the backend's own word that the sandbox no longer exists (for a transport given that sandbox's `sandboxId`) or that the front's session has ended; a busy front, a refused connection or a 502 that is not that answer never ends a handle), and for stdin `StdinClosedError` (`reason: "never_opened" | "closed" | "hung_up"`),
`StdinTakenError` and `StdinGapError`. A busy endpoint (429, 502 to 504), a cut and a short write are not errors: the client kernel (`write.rs`) waits and sends the same position again, from the first byte the endpoint does not hold, until the write lands.

Every wire op is one level down, under the wire's names, with nothing hidden: `sb.transport.jobs` (`open`, `list`, `read`,
`keep`, `seen`, `kill`, `remove`, `wipe`, `writeStdin`, `resize`, `signal`). It never reconnects and never retries, and its
`read` of a job that is not there answers
`state: "gone"`. The calls are execd's `/v1` routes; a many-ids call is one request per job, 16 at a time.
`writeStdin` takes a `signal` too; a transport of your own must honour it, or `stdin` calls cannot be stopped.

An execd from before `/v1` is refused (`not_offered`) wherever it would do something it was not asked: a job start, or a
command with `env`. The transport asks once (`GET /v1/jobs`).

### Logs

`sb.logs()` is the output of the jobs of `sb.jobs`' scope as one list in time order: each entry is a `line`, `started`,
`exited` or `gap` (missing output, with its `bytes` when the sandbox knows them), told apart by `type`. An entry of a type this version does not know, from a newer sandbox, is
`{ type: "unknown", kind, raw }`, given in its place. It takes `query`, `job` (one or several), `run`, `stream`, `since`,
`until`, `tail`, `limit` (lines in all), `context`, `follow` and `allScopes`. Without `follow` it reads to the end.
With it, a lost connection is reopened from the last cursor, so no line is lost or repeated; with `until`, the loop
ends once that time has passed; leave the loop, or abort
`signal`, to close it. `logs.cursor` covers what you were given: keep it and pass it back as `cursor`, with the same
filters. It moves once per batch, so stopping inside a batch gives that batch again. A refusal (`409`,
`cursor_query_mismatch`) is thrown, never answered by starting over.
A bad `query` throws `InvalidQueryError`, whose `at` (when the sandbox is sure) is the index into your string where it
goes wrong. A `tail` is read whole before the first entry: past about 4 MiB it gives the newest lines, sets
`logs.truncated`, and `logs.before` reads the older ones.
Searches run one at a time in a sandbox: a busy one is waited for (`busyTimeoutMs`, default 30 s) and only then thrown,
as `SearchBusyError`. `logs.skippedLongLines` counts the lines over 1 MiB a `query` left out.

```ts
// Watch for trouble, with crashes in place.
for await (
  const e of sb.logs({ query: "level:>=warn", since: "10m", follow: true })
) {
  if (e.type === "line") console.log(e.job, e.line);
  if (e.type === "exited") console.log(e.job, "stopped with", e.code);
}

// The newest 200 lines of two programs.
for await (const e of sb.logs({ job: ["api", "worker"], tail: 200 })) {
  if (e.type === "line") console.log(e.line);
}

// Read what is new since last time.
const logs = sb.logs({ cursor: await load() });
for await (const e of logs) await handle(e);
await save(logs.cursor);
```

`name` names a job, so `logs()` can ask for it; a running job holds its name (a second is `conflict`, code `name_taken`),
and `info.run` counts the runs of it. `retainBytes` is how much of the job's output the sandbox keeps (at least 8 MiB).

`sb.logFields(filters)` says what fields those lines have, with their most common values, and
`sb.logCounts({ start, end, calculations, breakdowns, granularitySeconds, query })` counts them over time. When an answer
says `more`, pass its `cursor` back.

```ts
const counts = await sb.logCounts({
  start: new Date(Date.now() - 3_600_000),
  end: new Date(),
  calculations: [{ op: "count" }],
  breakdowns: ["level"],
});
```

Job names, `retainBytes`, `logFields` and `logCounts` need an `execd` that has them; one without names refuses a start that
asks for one, but one that ignores `retainBytes` cannot be told apart.

### Errors

Every failure also has a `code` (the sandbox's own, such as `name_taken` or `directory_not_empty`, else the `kind`), a
`hint` when there is something to say, and `retryable`: true only when the sandbox did nothing (429, 503) or the
connection was never made. `retryAfterS` is the `Retry-After` it sent.

A connection that was never made is a `ConnectError` (a `TransportError`) with `nothingWritten: true`: nothing was
sent, so it is safe to send again. That covers a refused connection, a name that does not resolve, a connect timeout,
and a rejected certificate or TLS handshake. It is decided from the error's `code`, against a fixed list. A reset or a
cut connection is a plain `TransportError`: the outcome is unknown. So is anything the list does not know, such as
Bun's `EPROTO` for a failed handshake.

Every failure is a `SandboxError` with `kind` and `detail`, using the spec's vocabulary: `not_found`, `is_directory`,
`not_a_directory`, `permission_denied`, `io` (a command ran and failed), `invalid_query`, `conflict`, `too_large` (the answer
exceeded the 16 MiB response cap; the command ran), `auth`, `timeout`, `transport`, `protocol`, `endpoint`, `not_offered`,
`invalid_request`. Each kind has a subclass (`NotFoundError`, `IsDirectoryError`, `IoError`, `AuthError`, ...) and
`err.kind` for a switch; `errorFor(kind, detail)` builds the matching class when you only have the name.

### AbortSignal

`exec`, `stream`, and `transport.run` / `transport.stream` take an optional `signal`. Aborting it closes the request: for a
stream that kills the command, the same as stopping iteration. The failure is `transport` with detail mentioning abort.

### Breaking

- `sb.jobs` is the handle surface. The calls that took `(scope, id, ...)` are gone: `jobs.start(scope, id, {command, ...})` is
  `jobs.start(command, args, { id, ... })` returning a `Job`; `follow` and `collect` are `job.output()` and `job.collect()`;
  `kill`, `remove`, `signal`, `writeStdin`, `resize`, `keep` and `seen` are methods of the `Job`; `jobs.read` and the many-ids
  forms are `sb.transport.jobs.read(scope, id, offset, max)`, `kill(scope, ids, ...)`, and so on. The scope is
  `Sandbox.connect({ scope })` or `sb.jobs.scope(name)` (default `"default"`).
- `JobInfo` is the handle surface's (`state`, `end`, `startedAt`); the wire's shape is `JobInfoWire`, from `sb.transport.jobs.list`.
- `exec` and `stream` have no default time limit: a custom transport gets no `timeoutMs` when the caller set none.
- `JobOps.startHeld` and `JobOps.attach` are one op, `JobOps.open`: one request, answered with its status, never retried. A custom transport implements it; the client kernel decides what the status means.
- `Transport.jobs` (`JobOps`) has `keep`, `seen`, `resize`; `kill` takes `{ remove, graceMs }` and `wipe` takes `{ graceMs }`. A custom transport must implement them.
- A handle's `signal` and `stdin` send the job's `mark`, which needs an `execd` that takes it (no fallback).
- A transport no longer reads a sandbox id out of its URL: pass `sandboxId` for a gone sandbox to end a handle.
- Every start carries an idempotency key: yours (1 to 128 characters of `[0-9A-Za-z._:-]`), else one generated for the call.
- A start of an existing id is `JobExistsError`, a full disk `DiskFullError`, and a stdin write's 409 is `StdinClosedError` or `StdinGapError` (both `ConflictError`s); its 429 is waited out, not raised.

## Bring your own transport

`Transport` is the seam. A `Pick<Transport, "run" | "files">` is enough for `new Files(transport)`: without `files` only
`mkdir` works. Report transport failures as `SandboxError`s (`transport`, `timeout`, ...); a command that exits non-zero
is a result.

## Write your own helper

A helper is a function of a `Transport`. Pass variable parts as arguments, never inside a shell string: a path like
`` `; rm -rf /` `` is then one inert argument.

```ts
async function gitStatus(t: Transport, dir: string): Promise<string[]> {
  const r = await t.run("git", ["status", "--porcelain"], { cwd: dir });
  if (r.exitCode !== 0) throw new Error(new TextDecoder().decode(r.stderr));
  return new TextDecoder().decode(r.stdout).split("\n").filter(Boolean);
}
```

When you need a pipeline, send a fixed script and let the variable parts arrive as `$1`, `$2`:
`t.run("sh", ["-c", 'find "$1" -newer "$2" | sort', "sh", dir, marker])`.

## Notes

- Output is bytes end to end: base64 on the wire, `Uint8Array` in the client. To pass arbitrary bytes into a command use `stdin`.
- The conformance driver is `node dist/driver.mjs` (env `CONFORMANCE_URL`, `CONFORMANCE_BEARER`); see
  [DRIVER.md](../../conformance/DRIVER.md).

## Development

```sh
mise run install:ts && mise run build:ts && mise run check:ts && mise run test:ts
```

`test:ts` starts a loopback `execd` (`EXECD_BIN`, else `target/debug/execd`, built with `cargo build -p beyond-execd` if absent). The build runs under the host cargo lock (`$BEYOND_BUILD_LOCK`, default `~/.cache/beyond-locks/rust-build.lock`, via `flock -o`) when that directory exists and `flock` is on PATH.
