# @beyond.dev/sandbox

**Connect to any sandbox that speaks the exec protocol.** This package does **not** create, pause, or
destroy VMs — lifecycle stays with the platform that gave you the URL (Beyond, E2B with
[`execd`](../../../crates/execd/README.md) installed, Docker, …). Here you run commands, stream them,
read and write files atomically, search, and keep background jobs. No runtime dependencies: `fetch`
and web streams, on Node 18+ and Bun.

```ts
import { Sandbox } from "@beyond.dev/sandbox";

const sb = await Sandbox.connect({
  url: process.env.EXEC_URL!,
  token: process.env.EXEC_TOKEN,
}); // probes once; a bad URL or token fails here

const { exitCode, stdoutText } = await sb.exec("uname", ["-sr"]); // argv, not a shell string
await sb.files.write("/work/hello.txt", "hello\n"); // atomic, keeps the file's mode
console.log(await sb.files.readText("/work/hello.txt"));

const { hits } = await sb.files.search({
  pattern: "hel+o",
  root: "/work",
  before: 1,
  after: 1,
});
for await (const frame of sb.stream("sh", ["-c", "make"])) {
  if (frame.type === "stdout") process.stdout.write(frame.data); // break out and the sandbox kills the command
}
await sb.jobs.start("my-session", "dev1", {
  command: "npm",
  args: ["run", "dev"],
}); // survives this process
```

**Proven, not claimed.** The package ships a conformance driver (`dist/driver.mjs`) that runs the shared scenarios of
[`sdk/conformance`](../../conformance/README.md) against a real `execd`, the same ones the Rust client runs. Every file helper
runs the byte-for-byte script of [FILES-OVER-EXEC.md](../../conformance/FILES-OVER-EXEC.md), so it works on busybox as on Debian.

## Three layers, each usable alone

```text
Sandbox    exec, stream, files, jobs, transport        one object over any transport
Files, Jobs                                            built on Transport.run and nothing else
Transport  run, stream, jobs                           raw exec; replace it with ssh, docker exec, a vendor SDK, a test double
```

1. **Transport** is the whole interface a sandbox needs:
   `run(command, args, { cwd, timeoutMs, stdin }) -> { exitCode, stdout, stderr }` with bytes in and out, `stream` (frames), and
   `jobs` (start, open, list, read, keep, seen, kill, remove, wipe, writeStdin, signal). One protocol, no versions: every endpoint is `execd`.
   `HttpTransport({ url, token })` is the default: `token` is a string, or `() => Promise<string>` which is called again once on
   a `401`, retrying that request once. That is the only retry the package makes.
2. **`Files` and `Jobs`** take any `Transport`: `new Files(transport)`. They never touch anything but the transport, so a helper
   you write has the same powers. `Files` looks at the sandbox once, in ONE `sh -c` round trip on the first operation that
   needs it (`read`, `list`, `search` — a write needs nothing and never probes): `rg` or GNU `grep` or busybox `grep`;
   `find -printf`; whether `dd`/`base64` can read windows. A listing without `-printf` takes two `find` passes. Writes
   always send their content on stdin. `Sandbox.connect` runs that probe up front so a bad URL or token fails there.
3. **`Sandbox`** composes both and always exposes raw exec (`sb.exec`, `sb.stream`, `sb.transport`) and
   `sb.capabilities()` (the same probe). `new Sandbox(transport)` skips the probe for tests and BYO transports.

### Why argv, not a shell string

`exec("ls", ["-l", path])` takes the program and each argument separately. A path like `` `; rm -rf /` `` is then one
inert argument, never parsed by a shell. That matches the FILES-OVER-EXEC rule every helper follows. Other sandbox SDKs
often take `commands.run("ls -l …")` as one string — convenient until a model-supplied path is interpolated. When you need
a pipeline, run a **fixed** script and pass variables as `$1`, `$2`:

```ts
await sb.exec("sh", ["-c", "find \"$1\" -name \"$2\"", "sh", dir, "*.ts"]);
// or Files.sh for the same argv shape:
import { sh } from "@beyond.dev/sandbox";
await transport.run("sh", sh("find \"$1\" -name \"$2\"", [dir, "*.ts"]));
```

### Raw exec is bytes

`sb.exec()` returns `stdout` and `stderr` as `Uint8Array` (`stdoutText` and `stderrText` are the lossy UTF-8 views). On the wire
both are standard base64, so a `tar`, a `gzip` or a `cat` of a binary comes back intact. The file and job helpers decode output
as text in one place (`text()` in `src/bytes.ts`).

### Files

| call                                                        | notes                                                                                                                                                      |
| ----------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `stat(path)`                                                | `null` if absent; follows symlinks; `mtime` in whole epoch seconds                                                                                         |
| `read(path, { offset, max })`                               | windows of 96 KiB; a missing file is `not_found`, never an empty file                                                                                      |
| `write(path, bytes \| string)`                              | temp file beside the target, `mv -f`; keeps mode; writes through symlinks; refuses a directory                                                             |
| `writeIfUnchanged(path, data, expectedMtime)`               | `null` means "must not exist"; `conflict` otherwise. Two round trips, not a lock                                                                           |
| `mkdir(path)`, `list(path, { includeHidden, limit })`       | `mkdir -p`; entries `{ name, kind, size }`                                                                                                                 |
| `search({ pattern, root, literal, ignoreCase, glob, ... })` | context, limits, long-line windows; `capabilities().searchEngine` says which engine ran, and the engines differ in regex dialect and `.gitignore` handling |

### Bulk copy

```ts
await sandbox.upload("./project", "/work/project"); // a directory's contents
await sandbox.upload(["./a.txt", "./data"], "/work/in"); // each by base name
await sandbox.download("/work/out", "./out"); // a directory, or one file
```

Trees move as a `tar` stream over raw exec: modes, mtimes and symlinks are kept, nothing is followed, and the sandbox needs only `sh` and a GNU or busybox `tar`. The archive is written and read by this package, so the local machine needs no `tar` and holds no more than about two 16 MiB chunks (`BULK_CHUNK_BYTES`) of it. An upload that fits one chunk is one command with the tar on stdin; a larger one goes to a stage file beside the destination in checked, offset-numbered appends and is extracted by a final command (a 50 MiB file takes five). A download streams the tar through the extractor and never buffers it whole.

The sandbox is not trusted on download: a member with `..` or an absolute name, one below a symlink (made by the archive or already local), or a hard link to anything the archive did not write, is refused as `protocol` (`unsafe archive member ...`) and the stream is closed. A destination that is a file is `not_a_directory`; a read-only or full filesystem is `io`. Whatever was extracted before a failure stays in `localDir` (a partial download is an error, never a result). On upload, a remote `DEST` this call created is removed on failure; a `DEST` that already existed keeps whatever `tar` had written. The shared matrix runs this against GNU and busybox `tar`, a read-only mount, a locked directory and a 1 MiB disk (FILES-OVER-EXEC.md section 5.8).

### Jobs

`jobs.start(scope, id, { command, args, cwd, label, env, stdinOpen })`, `list`, `read(scope, id, { offset, max })`, `follow`
(frames) / `collect` (follow to the end into one result), `kill(scope, ids, { remove, graceMs })`, `remove`,
`wipe(scope, { graceMs })`, `writeStdin(scope, id, at, data, eof)` (positional bytes into the job's stdin, which needs
`stdinOpen: true` at start), `signal(scope, ids, "SIGINT")` (one of `SIGHUP SIGINT SIGQUIT SIGUSR1 SIGUSR2 SIGTERM SIGKILL`,
sent at once with no grace; `kill` is the TERM, grace, KILL escalation). A job is owned by the sandbox: it keeps
running when you disconnect, and its last 8 MiB of output is readable from any offset. The sandbox keeps them; the client
validates and forwards. `scope` is 1 to 64 of `[0-9a-z-]`, an id 1 to 64 of `[0-9a-z_-]`.

The wire's other options are there under the wire's names: `startHeld` (`hold: true`: the job lives only as long as its
stream unless you `keep` it), `keep(scope, id, { num, kind, seen })`, `seen(scope, id, offset)`, `graceMs` (the SIGTERM grace
of `kill` and `wipe`, default 300 ms) and `heartbeatSeconds` (1 to 240, sent as the `Keepalive-Ping-Interval` header; the
client treats a stream as dead after two beats and ten seconds of silence, never under 30 s). `keep`'s `notify` is not
offered: it carries a bearer token, which this client does not hold.

A terminal is a job: `jobs.start(scope, id, { command, pty: { cols, rows } })` (1 to 1024 each) runs the command on a
pseudo-terminal, `jobs.resize(scope, id, cols, rows)` sets its size (absolute, so a retry changes nothing), and `list` and
`read` carry `pty: { cols, rows, open }` for terminal jobs only. A terminal's output is one stream (stdout), its stdin is
open, and `writeStdin` takes no `eof` (`InvalidRequestError`; write `0x04` for Ctrl-D). An endpoint that does not echo the
terminal is `NotOfferedError`, and the job it started is stopped. A resize of an ended terminal, one with no terminal or one
whose keeper is gone is `ConflictError`; a write to a hung-up terminal is `StdinClosedError` with `written`.

A held job (`startHeld`, `follow`, `collect`) reconnects itself. Every decision it makes (the status table, the offset it
reopens at, the wait before each retry, the silence limit, when it gives up) is made by the job client kernel
(`crates/job-client`, proven in Verus), compiled to WASM and inlined in the package (`src/kernel/wasm.ts`, about 14 KB
gzipped; no fetch, no file, no dependency). `src/held.ts` only does the I/O the kernel names. A cut stream is reopened at
the offset reached, asking for the mark the handle holds; a gap the server states is delivered as a `gap` frame; when the
kernel's budget is spent it says so through `onReconnecting({ attempts, sinceMs })` and keeps trying until the job ends, the endpoint refuses for good, or you stop iterating. An endpoint that does not
name the job's mark (it predates marks) is `NotOfferedError`: the handle fails closed rather than follow a job it cannot
identify. `crates/job-client-ffi/build.sh` rebuilds the WASM; CI fails when the committed bytes are not what the sources build to.

Job failures are typed, each a subclass of the kind it was before (so `catch (e) { if (e instanceof NotFoundError) ... }` keeps
working): `JobGoneError` (a `NotFoundError`: `attach` of a job that is not there, or a `read` whose job was removed), `JobExistsError` (a
`ConflictError`: `start` of an id that exists), `DiskFullError` (an `IoError`: `start` on a full disk, 507), and for `writeStdin`:
`StdinClosedError` (`reason: "never_opened" | "closed" | "hung_up"`; retrying cannot succeed) and `StdinGapError` (bytes before it never came).
A busy endpoint (429, 502 to 504), a cut and a short write are not errors: the client kernel waits and sends the same position again, from the first byte the endpoint does not hold, until the write lands. Calling `sb.transport.jobs.read` directly keeps the wire's
`state: "gone"` instead of throwing.

The TypeScript surface takes a `JobSpec` options object (idiomatic optional `cwd` / `label`). The Python client uses
positional `command, args` plus keyword-only options — same protocol, language-shaped call.

### Errors

Every failure is a `SandboxError` with `kind` and `detail`, using the spec's vocabulary: `not_found`, `is_directory`,
`not_a_directory`, `permission_denied`, `io` (a command ran and failed), `invalid_query`, `conflict`, `too_large` (the answer
exceeded the 16 MiB response cap; the command ran), `auth`, `timeout`, `transport`, `protocol`, `endpoint`, `not_offered`,
`invalid_request`. Each kind has a subclass (`NotFoundError`, `IsDirectoryError`, `IoError`, `AuthError`, ...) and
`err.kind` for a switch; `errorFor(kind, detail)` builds the matching class when you only have the name.

### AbortSignal

`exec`, `stream`, and `transport.run` / `transport.stream` take an optional `signal`. Aborting it closes the request: for a
stream that kills the command, the same as stopping iteration. The failure is `transport` with detail mentioning abort.

### Breaking

- `Jobs.attach` is gone: use `collect` (follow to the end, collected) or `follow` (frames).
- `JobOps.startHeld` and `JobOps.attach` are one op, `JobOps.open`: one request, answered with its status, never retried. A custom transport implements it; the client kernel decides what the status means. A held job's `shell_exit` frame is passed on as before; a `follow` that ends in an error frame is a `ProtocolError`/`EndpointError`, no longer a `TransportError`.
- `Jobs.read` of a removed or unknown job throws `JobGoneError` (a `NotFoundError`) instead of returning `state: "gone"`. `sb.transport.jobs.read` still returns the wire's `gone`.
- `Transport.jobs` (`JobOps`) gains `startHeld`, `keep` and `seen`; `kill` takes `{ remove, graceMs }` and `wipe` takes `{ graceMs }`. A custom transport must implement them.
- Every `jobs.start` and `jobs.startHeld` carries an idempotency key: `idempotencyKey` when you pass one (1 to 128 characters of `[0-9A-Za-z._:-]`), else one generated for the call. A start sent again with the same key and command answers the job the first send started and runs nothing, even across an execd restart; the key of another command is a `JobExistsError` (409). Pass your own so a re-run of a whole program returns its job.
- A start of an existing id is `JobExistsError`, a full disk `DiskFullError`, and a stdin write's 409 is `StdinClosedError` or `StdinGapError` (both still `ConflictError`s); its 429 is waited out, not raised.

## Bring your own transport

```ts
import { Files, type Transport } from "@beyond.dev/sandbox";

const overSsh: Pick<Transport, "run"> = {
  async run(command, args, { stdin, timeoutMs } = {}) {
    const { code, out, err } = await mySshClient.exec([command, ...args], {
      stdin,
      timeoutMs,
    });
    return { exitCode: code, stdout: out, stderr: err };
  },
};
const files = new Files(overSsh); // `Files` needs only `run`; `Sandbox` and `Jobs` also need `stream` and `jobs`
```

Report transport failures as `SandboxError`s (`transport`, `timeout`, ...); a command that exits non-zero is a result.
`__tests__/local-transport.test.ts` runs the whole of `Files` over a transport that spawns processes on the local
machine, with no HTTP.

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
- `Files.capabilities()` throws if the probe request fails at the transport level (unreachable, `auth`); nothing is cached from a
  probe that did not run.
- The conformance driver is `node dist/driver.mjs` (env `CONFORMANCE_URL`, `CONFORMANCE_BEARER`, `CONFORMANCE_CAPS`); see
  [DRIVER.md](../../conformance/DRIVER.md).

## Development

```sh
mise run install:ts && mise run build:ts && mise run check:ts && mise run test:ts
```

`test:ts` starts a loopback `execd` (`EXECD_BIN`, else `target/debug/execd`, built with `cargo build -p beyond-execd` if absent). The build runs under the host cargo lock (`$BEYOND_BUILD_LOCK`, default `~/.cache/beyond-locks/rust-build.lock`, via `flock -o`) when that directory exists and `flock` is on PATH.
`src/scripts.ts` is generated from the spec by `node scripts/gen-scripts.mjs`; a test fails when
it and `FILES-OVER-EXEC.md` disagree.
