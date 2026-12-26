# beyond-execd

Run commands, move files and keep long-running jobs in a sandbox that runs
[`execd`](https://github.com/beyondoss/ai/tree/main/crates/execd), from Python.

This package does not create or delete sandboxes. That is the
[Beyond SDK](https://github.com/beyondoss/sdk).

## Install

```sh
pip install "beyond-execd @ git+https://github.com/beyondoss/ai#subdirectory=sdk/python/execd"
```

Python 3.11 or newer. It is not on PyPI yet (version 0.0.0 there is empty), so this builds from
source and needs git, a C linker and [rustup](https://rustup.rs).

## Quickstart

```python
import os

from beyond_execd import Sandbox

with Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"]) as sb:
    result = sb.exec(["uname", "-s"])
    print(result.exit_code, result.stdout_text, end="")
```

```text
0 Linux
```

The URL is where the sandbox's `execd` answers and the token is its bearer token: whoever started
the sandbox has both. To try it against your own Linux machine, [build `execd`](#your-own-machine).

## Run a command

```python
import os

from beyond_execd import CommandFailedError, Sandbox

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

print(sb.exec(["ls", "/"]).stdout_text)
print(sb.shell("ls /etc | wc -l", check=True).stdout_text)

try:
    sb.shell("echo broken >&2; exit 3", check=True)
except CommandFailedError as e:
    print(e.result.exit_code, e.result.stderr_text)
```

`exec` takes a program and its arguments: no shell reads them. `shell` runs `sh -c`. A non-zero
exit is a result unless `check=True`. Over 16 MiB of output is `TooLargeError`, after the command
ran.

## Stream a build

```python
import os

from beyond_execd import Exit, Sandbox, Stderr, Stdout

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

with sb.stream(["sh", "-c", "for i in 1 2 3; do echo step $i; sleep 0.1; done"]) as frames:
    for frame in frames:
        if isinstance(frame, Stdout | Stderr):
            print(frame.data.decode(errors="replace"), end="")
        elif isinstance(frame, Exit):
            print("exited", frame.code)
```

Leaving the block kills the command, and so can a dropped connection. For a build that must
survive one, start it as a [job](#come-back-to-a-job).

## Start a dev server and know when it is up

```python
import os

from beyond_execd import Sandbox

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

server = sb.jobs.start(["sh", "-c", "sleep 0.2; echo listening; sleep 60"])
server.wait_for_output("listening", timeout=30)
print("up")
server.kill()
```

A job runs in the sandbox until it exits or you kill it. It goes on when your program ends. If it
exits before printing the text, you get `EndedBeforeOutputError` with the end of its output.

## Read, write and search files

```python
import os

from beyond_execd import Sandbox

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

sb.files.mkdir("/tmp/demo")
sb.files.write("/tmp/demo/notes.txt", "one\ntwo\n")
print(sb.files.read("/tmp/demo/notes.txt"))

for entry in sb.files.list("/tmp/demo").entries:
    print(entry.path)
for match in sb.files.search("two", path="/tmp/demo").matches:
    print(match.path, match.line, match.text)
```

`read` gives text, `read_bytes` gives bytes. A write replaces the file in one step. `list` and
`search` say `truncated` when the answer was cut short, and `search` skips what `.gitignore` names.

## Copy folders up and down

```python
import os
from pathlib import Path

from beyond_execd import Sandbox

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

Path("project").mkdir(exist_ok=True)
Path("project/hello.txt").write_text("hi\n")

sb.upload("project", to="/tmp/demo/project")
print(sb.download("/tmp/demo/project", to="copy").files)
```

An upload overwrites files of the same name and keeps the rest. Nothing changes until all of it
has arrived; if applying it then fails, `PartialUploadError` lists what is in place. A download
skips links that lead outside `to` and lists them in `skipped_links`.

## Talk to a program

```python
import os

from beyond_execd import Sandbox

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

job = sb.jobs.start(["cat"], stdin=True)
job.stdin.write(b"hello\n")
job.stdin.close()
print(job.collect(text=True).stdout)
```

A write waits until the job takes it: pass `timeout=` for a job that may not be reading. For a
program that needs a terminal, see
[terminals](https://github.com/beyondoss/ai/blob/main/sdk/python/execd/ADVANCED.md#terminals).

## Come back to a job

```python
import os

from beyond_execd import Sandbox

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

job = sb.jobs.start(["sh", "-c", "echo one; sleep 0.2; echo two"])
saved = job.cursor  # a string: store it anywhere

# Later, from another process:
again = sb.jobs.resume(saved)
for chunk in again.output(text=True):
    print(chunk.data, end="")
print(again.wait())
```

`output` reopens a cut connection where it stopped. The sandbox keeps the last 8 MiB of a job's
output, and `chunk.dropped` counts bytes lost before you read them. By default `execd` drops an
ended job's output after 15 minutes and forgets the job after 24 hours.

## Read the logs

```python
import os

from beyond_execd import LogLine, Sandbox

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

sb.jobs.start(["sh", "-c", "echo ready; echo oops >&2"], name="web").wait()

with sb.logs(job="web", tail=20) as log:
    for entry in log:
        if isinstance(entry, LogLine):
            print(entry.stream, entry.line)
```

Logs are what the sandbox's jobs wrote, in time order. Add `follow=True` to stay on them. See
[search and counts](https://github.com/beyondoss/ai/blob/main/sdk/python/execd/ADVANCED.md#search-and-count-logs).

## Async

`AsyncSandbox` has the same names: `async with AsyncSandbox.connect(url, token=token) as sb`, then
`await sb.exec([...])`, and `async for` over streams and logs.

## Errors

Every failure from the client or the sandbox is an `ExecdError`. It has a `code` to branch on, a
`hint` when there is something to do, and `retryable`, true when sending the same request again is
safe.

| Exception                               | What happened                             | What to do                  |
| --------------------------------------- | ----------------------------------------- | --------------------------- |
| `ConnectError`                          | No connection. Nothing ran.               | Check the URL, send again.  |
| `TransportError`, `RequestTimeoutError` | It broke or went quiet. It may have run.  | Check before sending again. |
| `AuthError`                             | The token was refused.                    | Check the token.            |
| `RemoteFileNotFoundError`               | No such path. Also `FileNotFoundError`.   |                             |
| `CommandFailedError`                    | `check=True` and the command failed.      | Read `e.result`.            |
| `WaitTimeoutError`                      | Your wait ran out. The job runs on.       | Wait again, or `kill`.      |
| `JobGoneError`                          | The job was removed or its id was reused. | Start it again.             |
| `NotOfferedError`                       | The sandbox's `execd` is too old.         | Update `execd`.             |
| `SearchBusyError`                       | Other log searches held the sandbox.      | Try again.                  |

## Time limits and dropped connections

Times are seconds or a `timedelta`. There is no time limit on a command unless you set one.

- `exec(..., timeout=60)` kills the command in the sandbox; the result has `timed_out`.
- A result, a stream's last frame and a job's end have `oom_killed`: `True` = the kernel stopped a
  program in this command for memory; `False` = it did not; `None` = this server can't tell.
- `wait(timeout=60)` stops waiting; the job runs on.
- A stream silent for 30 seconds is dead. A quiet command is not silent: `execd` sends a heartbeat.
- A request must be answered within 60 seconds (10 minutes for a large upload). A file read or
  list gives up after 2 minutes of silence, a write after 10.

When the connection drops:

| Call                              | What happens                                                  |
| --------------------------------- | ------------------------------------------------------------- |
| `exec`, `shell`, `stream`         | `TransportError`. The command may have run. It is not resent. |
| `jobs.start`                      | Resent with the same idempotency key, so it starts once.      |
| `output`, `wait`, followed `logs` | Reconnects and goes on from where it was.                     |
| `files.write`, `upload`           | `TransportError`. `nothing_written` is true when it is sure.  |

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

- Every argument, default and exception is in the docstrings: `help(Sandbox)`, `help(Job)`.
- [Advanced](https://github.com/beyondoss/ai/blob/main/sdk/python/execd/ADVANCED.md): connecting,
  log search, terminals, held jobs, guarded and streamed files.
- [How it is built](https://github.com/beyondoss/ai/blob/main/sdk/python/execd/ARCHITECTURE.md).

MIT.
