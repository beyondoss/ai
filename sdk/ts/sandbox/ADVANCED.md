# @beyond.dev/execd: advanced use

The basics are in the [README](README.md). Every block here runs on its own, with `EXECD_URL` and
`EXECD_TOKEN` set.

## Connecting

`token` is a string, or `() => Promise<string>`, called again once after a `401`; that request is
sent once more (never a streamed write). `headers` go with every request. `scope` (default
`"default"`) separates one caller's jobs and logs from another's; `sb.jobs.scope("ci")` is a view
of another. `sandboxId` names the sandbox for a front whose answer says it is gone, which then
raises `SandboxGoneError`. Redirects are refused.

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: async () => process.env.EXECD_TOKEN!,
  scope: "ci",
});
console.log((await sb.jobs.list()).length);
```

`exec`, `stream`, `transport.run` and `transport.stream` take a `signal`. Aborting it closes the
request: for a stream that kills the command.

## Your own transport

`Sandbox` sits on a `Transport`: `run`, `stream`, `jobs` and, optionally, `files`. `HttpTransport`
is the default. Replace it with anything that can run a command (ssh, `docker exec`, a test
double): `Sandbox.connect({ transport })`, or `new Files(transport)` and `new Jobs(transport)`.
Without `files`, every file call but `mkdir` is `not_offered`. Report transport failures as
`SandboxError`s; a command that exits non-zero is a result.

A helper is a function of a `Transport`. Pass variable parts as arguments, never inside a shell
string.

```ts
import { Sandbox, type Transport } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

async function newest(t: Transport, dir: string): Promise<string> {
  const r = await t.run("sh", ["-c", "ls -t \"$1\" | head -n 1", "sh", dir]);
  if (r.exitCode !== 0) throw new Error(new TextDecoder().decode(r.stderr));
  return new TextDecoder().decode(r.stdout).trim();
}

console.log(await newest(sb.transport, "/etc"));
```

`sb.transport.jobs` has every job operation under the wire's names (`open`, `list`, `read`,
`keep`, `seen`, `kill`, `remove`, `wipe`, `writeStdin`, `resize`, `signal`). It never reconnects and
never retries. A transport of your own must honour the `signal` of `writeStdin`.

## Files

Paths are absolute, or relative to execd's root.

| Call                                             | Notes                                                                                     |
| ------------------------------------------------ | ----------------------------------------------------------------------------------------- |
| `stat(path, { etag })`                           | `null` if absent; follows symlinks. The ETag hashes the whole file, so ask only to use it |
| `read(path, { offset, max })`, `readStream`      | A missing file is `NotFoundError`; a FIFO or device is refused                            |
| `write(path, data, { ifUnchanged, createOnly })` | Atomic; makes parents; keeps owner and mode; writes through symlinks                      |
| `delete(path, { recursive })`                    | The path itself, never a link's target                                                    |
| `mkdir(path)`                                    | `mkdir -p`                                                                                |
| `list(path, { glob, depth, limit, ignore })`     | Everything, ignored files too, unless `ignore: true`                                      |
| `search({ pattern, path, literal, glob, ... })`  | Skips ignored files unless `ignore: false`                                                |

A failed `ifUnchanged` or `createOnly` is `PreconditionFailedError`.

`write` also takes a `ReadableStream<Uint8Array>`. It is sent as it is read and needs no length.
It can be sent once: the call takes the stream, closes it however the call ends and never retries,
not even on a `401`. If the stream fails, its own error is thrown and nothing is written. An
`execd` too old to be told where a stream ends refuses it with `InvalidRequestError`.

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

const body = new Blob(["large\n"]).stream();
await sb.files.write("/tmp/demo/model.bin", body);
for await (const chunk of sb.files.readStream("/tmp/demo/model.bin")) {
  process.stdout.write(chunk);
}
```

## Bulk copy

`sb.upload("./project", "/work/project")` copies a folder's contents;
`sb.upload(["./a.txt", "./data"], "/work/in")` copies each under its own name. Trees move as one
`tar` stream, so your machine needs no `tar`, and nothing is held whole. Modes, mtimes and symlinks
are kept; nothing is followed.

An upload where a file would replace a directory, or the reverse, is `ArchiveConflictError`.
`PartialUploadError` has `applied` and `notApplied`.

A download does not trust the sandbox. A member with `..` or an absolute name, one below a symlink,
or a hard link to something the archive did not write is refused as `ProtocolError`; on Windows so
is a name Windows reads as something else. What was extracted before stays. A link that is absolute
or leads out of the local folder is skipped, and the result lists it: `skippedLinks` (the first
1,000) and `skippedLinkCount`.

## Jobs

A `Job` holds no connection: keep `job.cursor` and rebuild it with `sb.jobs.resume(cursor)`.

| Call                                                                   | What it does                                                              |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| `sb.jobs.start(command, args, options)`                                | Start. Options include `id`, `name`, `cwd`, `env`, `stdin`, `pty`, `hold` |
| `job.output({ from, encoding, gaps, signal })`                         | Output from `from` (the handle's position, or `"seen"`)                   |
| `job.collect({ from, remove })`                                        | Output to the end, plus the end; over `maxBytes` is `OutputTooLargeError` |
| `job.wait({ timeoutMs, remove, signal })`                              | The end. Reads no output, never kills                                     |
| `job.waitForOutput(textOrRegExp, { timeoutMs })`                       | Resolves once printed                                                     |
| `job.info()`                                                           | State, command, times, offsets                                            |
| `job.kill({ graceMs, remove })`, `job.signal("SIGINT")`                | TERM, grace, KILL over the group; or one signal                           |
| `job.remove()`                                                         | Delete an ended job; a running one is `JobRunningError`                   |
| `job.stdin.write(data)`, `.end()`, `.position()`, `.writeAt(at, data)` | Stdin, at most 128 KiB a write with `writeAt`                             |
| `job.keep({ num, kind, seen, notify })`, `job.markSeen(offset)`        | See held jobs; record what a person was shown                             |
| `sb.jobs.get(id)`, `list()`, `removeEnded()`, `wipe({ graceMs })`      | Other jobs of the scope                                                   |

A `JobEnd` is `{ type: "exited", exitCode }`, `{ type: "killed", signal }` or `{ type: "lost" }`
(the sandbox no longer knows), each with `endedAt` and, when the server says, `oomKilled`. `exitCode` is `null` unless the shell exited;
`signal` is a Linux name or `null`. In `list()`, a state this version does not know is
`"unknown"`, with the word in `rawState`.

Every call on a handle names its own run of the id. Once the id names another job, the call is
`JobGoneError` and does nothing to it. This needs an `execd` that takes a job's mark; an older one
refuses with `NotOfferedError`. While an endpoint is out of reach a handle keeps trying until the
job ends, the endpoint refuses for good or you stop; `onReconnecting({ attempts, sinceMs })` says
it is trying. A busy endpoint (429, 502 to 504) is waited out.

Job errors: `JobGoneError`, `JobExistsError`, `KeyConflictError`, `JobRunningError`,
`DiskFullError`, `OutputLostError` (with `gaps: "error"`), `SandboxGoneError`, `SessionEndedError`,
`StdinClosedError`, `StdinTakenError` and `StdinGapError`.

## Job ids and reruns

Every start carries an idempotency key. Pass your own `idempotencyKey`, with an `id`, and a rerun
of your whole program returns the same job. The same key for another command is `KeyConflictError`.

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

const options = { id: "nightly", idempotencyKey: "nightly-1" };
const first = await sb.jobs.start("sleep", ["1"], options);
const again = await sb.jobs.start("sleep", ["1"], options);
console.log(first.mark === again.mark);
```

## Waiting for output

`waitForOutput` searches stdout and stderr, each by itself, from the oldest output still kept, and
leaves `output()`'s position alone. A string is found however the output is cut. A `RegExp` is
matched against output as it arrives, so `$` is the end of what has arrived, and a match longer
than 16,384 characters (`REGEXP_WINDOW`) may be missed. If `EndedBeforeOutputError.dropped` is above
0, some output was never searched.

## Held jobs

With `hold: true` the sandbox kills the job when the connection that started it drops, until you
call `keep()`. A script that never keeps a held job does not exit before the job ends.

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

const job = await sb.jobs.start("sh", ["-c", "echo up; sleep 600"], {
  hold: true,
});
await job.keep({
  num: 3,
  kind: "dev",
  notify: { url: "https://hooks.example.test/jobs", token: "hook-token" },
});
const { startedAt, endedAt } = await job.info(); // endedAt: null while it runs
console.log(startedAt, endedAt);
await job.kill();
```

`notify` is where the sandbox reports the job's state changes: `https`, or `http` to loopback; no
userinfo; a bearer of at most 512 bytes. A later `keep()` without it removes it. A callback is a
hint: confirm with `list`.

## Terminals

`pty: { cols, rows }` runs the job on a terminal and returns a `PtyJob`, which can `resize`. The
terminal belongs to the sandbox, so it outlives a closed tab, and `resume(cursor)` returns to it at
the same offset. A handle sends its last size again after it reconnects.

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

const term = await sb.jobs.start("sh", [], { pty: { cols: 80, rows: 24 } });
await term.resize(120, 40);
await term.stdin.write("stty size; exit\n");
for await (const c of term.output({ encoding: "utf8" })) {
  process.stdout.write(c.data);
}
```

## Stopping a stdin write

`stdin.write` and `stdin.end` of one handle go out in call order. When one fails, those queued
behind it fail with `ConflictError` and send nothing. A write waits as long as the job takes to
read; to stop waiting, pass `signal`. The call ends with `StdinAbortedError`, and the job runs on:

- `written` counts the bytes of this call that the sandbox said it took.
- `exact: true` means nothing was sent.
- `exact: false` means `written` is a lower bound; `position()` asks the sandbox.

The next `write` takes the stream and goes on from where it then stands, after the bytes already
taken. Nothing of the stopped write can land later. On a terminal it first waits until the program
has read what the terminal was already handed. A write whose connection was cut is sent again from
the first byte the sandbox does not hold.

One handle writes at a time. A handle from `get` or `resume`, or one whose last write failed, takes
the stream before it writes. If another handle has taken it since, the call is `StdinTakenError`:
`written` is how many bytes of it landed for certain, and the next `write` takes the stream back.
`position()` only reads. An `execd` that cannot hand the stream over is `NotOfferedError`, and
nothing is sent.

## Search and count logs

`query` takes words, `"phrases"`, `/regex/`, `level:>=warn` on JSON lines, `OR` and `-word`.
`since` and `until` take `"10m"`, an RFC 3339 time or a `Date`.

An entry is a `line`, `started`, `exited`, `gap` (output was lost here) or `unknown` (from a newer
sandbox), told apart by `type`. Keep `logs.cursor` and pass it back as `cursor`, with the same
filters, to read only what is new. It moves once per batch. With `follow: true` a lost connection is
reopened and no line is lost or repeated; with `until`, the loop ends once that time passed. A
`tail` over about 4 MiB gives the newest lines, sets `truncated`, and `before` reads older ones.
Searches run one at a time in a sandbox; a call waits `busyTimeoutMs` (30 s) for its turn.

```ts
import { InvalidQueryError, Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

const script = `echo '{"level":"warn","ms":5}'; echo '{"level":"info","ms":7}'`;
await (await sb.jobs.start("sh", ["-c", script], { name: "api" })).wait();

const logs = sb.logs({ query: "level:>=warn", since: "1h" });
for await (const entry of logs) console.log(entry.type);
for await (
  const entry of sb.logs({
    query: "level:>=warn",
    cursor: logs.cursor!, // only what is new
  })
) console.log(entry.type);

const hour = { start: new Date(Date.now() - 3_600_000), end: new Date() };
const counts = await sb.logCounts({ ...hour, breakdowns: ["level"] });
for (const s of counts.series) console.log(s.group, s.total);

const slowest = await sb.logCounts({
  ...hour,
  calculations: [{ op: "max", field: "ms" }],
});
console.log(slowest.series[0]?.total);

for (const f of (await sb.logFields({ since: "1h" })).fields) {
  console.log(f.name, f.type, f.values.slice(0, 3));
}

try {
  for await (const entry of sb.logs({ query: "n:[1 5]" })) console.log(entry);
} catch (e) {
  if (!(e instanceof InvalidQueryError)) throw e;
  console.log("mistake at character", e.at);
}
```

`end` is exclusive. When an answer says `more`, pass its `cursor` back. A `name` is held by one
running job at a time. `retainBytes` sets how much of a job's output is kept (at least 8 MiB).
Job names, `retainBytes`, `logFields` and `logCounts` need an `execd` that has them.

## Changed from the calls before job handles

- `sb.jobs.start(command, args, { id })` returns a `Job`. `follow` and `collect` are
  `job.output()` and `job.collect()`; `kill`, `remove`, `signal`, stdin, `resize`, `keep` and `seen`
  are on the `Job`. The wire's forms are `sb.transport.jobs`.
- `JobInfo` is the handle's shape; the wire's is `JobInfoWire`.
- `exec` and `stream` have no default time limit.
- A custom transport implements `JobOps.open` (which replaced `startHeld` and `attach`), `keep`,
  `seen`, `resize`, and `kill`/`wipe` with `graceMs`.
- A transport no longer reads a sandbox id from its URL: pass `sandboxId`.
