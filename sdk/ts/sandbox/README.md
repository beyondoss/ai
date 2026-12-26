# @beyond.dev/execd

Run commands, move files and keep long-running jobs in a sandbox that runs
[`execd`](https://github.com/beyondoss/ai/tree/main/crates/execd), from TypeScript.

This package does not create or delete sandboxes. That is the
[Beyond SDK](https://github.com/beyondoss/sdk).

## Install

```sh
npm install @beyond.dev/execd
```

Node 22 or newer, or Bun. No dependencies.

## Quickstart

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

const result = await sb.exec("uname", ["-s"]);
process.stdout.write(`${result.exitCode} ${result.stdoutText}`);
```

```text
0 Linux
```

Save it as `main.mts` and run `node main.mts` (Node 22.18 or newer) or `bun main.mts`.

The URL is where the sandbox's `execd` answers and the token is its bearer token: whoever started
the sandbox has both. To try it against your own Linux machine, [build `execd`](#your-own-machine).

## Run a command

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

console.log((await sb.exec("ls", ["/"])).stdoutText);
console.log((await sb.exec("sh", ["-c", "ls /etc | wc -l"])).stdoutText);

const failed = await sb.exec("sh", ["-c", "echo broken >&2; exit 3"]);
if (failed.exitCode !== 0) console.log(failed.exitCode, failed.stderrText);
```

`exec` takes a program and its arguments: no shell reads them. For pipes, run `sh -c`. A non-zero
exit is a result, not an exception. Over 16 MiB of output is `TooLargeError`, after the command
ran.

## Stream a build

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

const script = "for i in 1 2 3; do echo step $i; sleep 0.1; done";
for await (const frame of sb.stream("sh", ["-c", script])) {
  if (frame.type === "stdout" || frame.type === "stderr") {
    process.stdout.write(frame.data);
  } else if (frame.type === "exit") {
    console.log("exited", frame.code);
  }
}
```

Leaving the loop kills the command, and so can a dropped connection. For a build that must survive
one, start it as a [job](#come-back-to-a-job).

## Start a dev server and know when it is up

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

const server = await sb.jobs.start("sh", [
  "-c",
  "sleep 0.2; echo listening; sleep 60",
]);
await server.waitForOutput("listening", { timeoutMs: 30_000 });
console.log("up");
await server.kill();
```

A job runs in the sandbox until it exits or you kill it. It goes on when your program ends. If it
exits before printing the text, you get `EndedBeforeOutputError` with the end of its output.

## Read, write and search files

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

await sb.files.mkdir("/tmp/demo");
await sb.files.write("/tmp/demo/notes.txt", "one\ntwo\n");
console.log(await sb.files.readText("/tmp/demo/notes.txt"));

for (const entry of (await sb.files.list("/tmp/demo")).entries) {
  console.log(entry.path);
}
const found = await sb.files.search({ pattern: "two", path: "/tmp/demo" });
for (const match of found.matches) {
  console.log(match.path, match.line, match.text);
}
```

`readText` gives text, `read` gives bytes. A write replaces the file in one step. `list` and
`search` say `truncated` when the answer was cut short, and `search` skips what `.gitignore` names.

## Copy folders up and down

```ts
import { Sandbox } from "@beyond.dev/execd";
import { mkdir, writeFile } from "node:fs/promises";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

await mkdir("project", { recursive: true });
await writeFile("project/hello.txt", "hi\n");

await sb.upload("project", "/tmp/demo/project");
console.log((await sb.download("/tmp/demo/project", "copy")).files);
```

An upload overwrites files of the same name and keeps the rest. Nothing changes until all of it
has arrived; if applying it then fails, `PartialUploadError` lists what is in place. A download
skips links that lead outside the local folder and lists them in `skippedLinks`.

## Talk to a program

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

const job = await sb.jobs.start("cat", [], { stdin: true });
await job.stdin.write("hello\n");
await job.stdin.end();
const { stdout } = await job.collect();
console.log(new TextDecoder().decode(stdout));
```

A write waits until the job takes it: pass `signal: AbortSignal.timeout(10_000)` for a job that may
not be reading. For a program that needs a terminal, see
[terminals](https://github.com/beyondoss/ai/blob/main/sdk/ts/sandbox/ADVANCED.md#terminals).

## Come back to a job

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

const job = await sb.jobs.start("sh", ["-c", "echo one; sleep 0.2; echo two"]);
const saved = job.cursor; // a string: store it anywhere

// Later, from another process:
const again = await sb.jobs.resume(saved);
for await (const chunk of again.output({ encoding: "utf8" })) {
  process.stdout.write(chunk.data);
}
console.log(await again.wait());
```

`output` reopens a cut connection where it stopped. The sandbox keeps the last 8 MiB of a job's
output, and `chunk.dropped` counts bytes lost before you read them. By default `execd` drops an
ended job's output after 15 minutes and forgets the job after 24 hours.

## Read the logs

```ts
import { Sandbox } from "@beyond.dev/execd";

const sb = await Sandbox.connect({
  url: process.env.EXECD_URL!,
  token: process.env.EXECD_TOKEN,
});

const job = await sb.jobs.start("sh", ["-c", "echo ready; echo oops >&2"], {
  name: "web",
});
await job.wait();

for await (const entry of sb.logs({ job: "web", tail: 20 })) {
  if (entry.type === "line") console.log(entry.stream, entry.line);
}
```

Logs are what the sandbox's jobs wrote, in time order. Add `follow: true` to stay on them. See
[search and counts](https://github.com/beyondoss/ai/blob/main/sdk/ts/sandbox/ADVANCED.md#search-and-count-logs).

## Errors

Every failure from the client or the sandbox is a `SandboxError`. It has a `code` to branch on, a
`hint` when there is something to do, and `retryable`, true when sending the same request again is
safe.

| Class                            | What happened                             | What to do                  |
| -------------------------------- | ----------------------------------------- | --------------------------- |
| `ConnectError`                   | No connection. Nothing ran.               | Check the URL, send again.  |
| `TransportError`, `TimeoutError` | It broke or went quiet. It may have run.  | Check before sending again. |
| `AuthError`                      | The token was refused.                    | Check the token.            |
| `NotFoundError`                  | No such path.                             |                             |
| `JobGoneError`                   | The job was removed or its id was reused. | Start it again.             |
| `NotOfferedError`                | The sandbox's `execd` is too old.         | Update `execd`.             |
| `SearchBusyError`                | Other log searches held the sandbox.      | Try again.                  |

A `TimeoutError` from `wait` or `waitForOutput` means your wait ran out; the job runs on.

## Time limits and dropped connections

There is no time limit on a command unless you set one.

- `exec(command, args, { timeoutMs })` kills the command in the sandbox; the result has
  `timedOut` and exit code 124.
- A result, a stream's last frame and a job's end have `oomKilled`: `true` = the kernel stopped a
  program in this command for memory; `false` = it did not; absent = this server can't tell.
- `job.wait({ timeoutMs })` stops waiting; the job runs on.
- A stream silent for 30 seconds is dead. A quiet command is not silent: `execd` sends a heartbeat.
- A request must be answered within 60 seconds (10 minutes for a large upload). A file read or
  list gives up after 2 minutes of silence, a write after 10.

When the connection drops:

| Call                              | What happens                                                  |
| --------------------------------- | ------------------------------------------------------------- |
| `exec`, `stream`                  | `TransportError`. The command may have run. It is not resent. |
| `jobs.start`                      | Resent with the same idempotency key, so it starts once.      |
| `output`, `wait`, followed `logs` | Reconnects and goes on from where it was.                     |
| `files.write`, `upload`           | `TransportError`. `nothingWritten` is true when it is sure.   |

## Your own machine

`execd` runs on Linux. Its newest release is older than this client, so build it from source, then
start it:

```sh
cargo install --locked --git https://github.com/beyondoss/ai beyond-execd
EXECD_BEARER=dev-token execd
```

```sh
export EXECD_URL=http://127.0.0.1:8080 EXECD_TOKEN=dev-token
```

That listens on loopback only. Before exposing it, read
[how to run `execd`](https://github.com/beyondoss/ai/blob/main/crates/execd/README.md#run-it).

## More

- Every option and error is in the types: your editor shows them on hover.
- [Advanced](https://github.com/beyondoss/ai/blob/main/sdk/ts/sandbox/ADVANCED.md): connecting, your own transport, log search,
  terminals, held jobs, streamed files.
- [How it is built](https://github.com/beyondoss/ai/blob/main/sdk/ts/sandbox/ARCHITECTURE.md).

MIT.
