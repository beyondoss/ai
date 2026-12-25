# beyond-execd

Run commands in a sandbox from Python: commands, files, long-running jobs and their logs. The sandbox
runs `execd`, and you have its URL and token. This package does not create or delete sandboxes.

Python 3.11 or newer. Sync and async, fully typed.

## Install

```sh
pip install beyond-execd
```

It is not on PyPI yet. From a checkout of this repository, run `mise run install:py`.

## Ten jobs

Each example assumes `url` and `token`, the sandbox's exec URL and its bearer token.

### Run a command

```python
from beyond_execd import Sandbox

with Sandbox.connect(url, token=token) as sb:
    result = sb.exec(["uname", "-a"])
    print(result.exit_code, result.stdout_text)
```

The command is a list: a program and its arguments. No shell reads them, so a file name with spaces
or `;` in it is just a name. `connect` checks the URL and the token, so a wrong one fails there.

The examples below use `sb`, a connected sandbox.

### Use a shell, and fail loudly

```python
from beyond_execd import CommandFailedError

print(sb.shell("ls /etc | wc -l", check=True).stdout_text)

try:
    sb.shell("echo broken >&2; exit 3", check=True)
except CommandFailedError as e:
    print(e.result.exit_code, e.result.stderr_text)
```

A command that fails is a result. With `check=True` it is an exception.

### See output as it comes

```python
from beyond_execd import Exit, Stdout

with sb.stream(["sh", "-c", "for i in 1 2 3; do echo $i; sleep 0.1; done"]) as frames:
    for frame in frames:
        if isinstance(frame, Stdout):
            print(frame.data.decode(), end="")
        elif isinstance(frame, Exit):
            print("exited", frame.code)
```

Leaving the block kills the command.

### Read and write files

```python
sb.files.mkdir("/tmp/demo")
sb.files.write("/tmp/demo/hello.txt", "hello\n")
print(sb.files.read("/tmp/demo/hello.txt"))
print(sb.files.stat("/tmp/demo/hello.txt"))
```

`read` gives text and `read_bytes` gives bytes. A write replaces the file in one step.

### Find things in files

```python
sb.files.mkdir("/tmp/demo")
sb.files.write("/tmp/demo/notes.txt", "one\ntwo\n")

for entry in sb.files.list("/tmp/demo").entries:
    print(entry)
for match in sb.files.search("two", path="/tmp/demo").matches:
    print(match)
```

A list that was cut short says `truncated`.

### Copy folders up and down

```python
sb.upload("project", to="/tmp/demo/project")
copied = sb.download("/tmp/demo/project", to="copy")
print(copied.files)
```

### Start a server and wait until it is ready

```python
server = sb.jobs.start(["sh", "-c", "sleep 0.2; echo listening; sleep 60"])
server.wait_for_output("listening", timeout=30)
server.kill()
```

A job runs in the sandbox. It goes on when your program ends or the connection drops.

### Send input to a program

```python
job = sb.jobs.start(["cat"], stdin=True)
job.stdin.write(b"hello\n")
job.stdin.close()
print(job.collect(text=True).stdout)
```

### Come back to a job later

```python
job = sb.jobs.start(["sh", "-c", "echo one; sleep 0.2; echo two"])
saved = job.cursor  # a string: keep it anywhere

for chunk in sb.jobs.resume(saved).output(text=True):
    print(chunk.data, end="")
```

### Read, follow and count logs

Logs are what the sandbox's jobs wrote, as entries in time order. A job started with `name="web"` can
be asked for by that name.

```python
from datetime import timedelta

from beyond_execd import LogLine

with sb.logs(job="web", tail=20) as log:
    for entry in log:
        if isinstance(entry, LogLine):
            print(entry.t, entry.stream, entry.line)
    saved = log.cursor

with sb.logs(job="web", cursor=saved) as log:  # only what is new since
    for entry in log:
        print(entry.type)

with sb.logs(since=timedelta(minutes=5), follow=True, limit=2) as log:
    for entry in log:
        print(entry.type)
```

With `follow=True` the loop goes on as entries arrive. A lost connection is opened again where it
stopped, and each entry comes once. It ends at `limit`, at `until`, or when you leave.

`query` searches: words, `"phrases"`, `/regex/`, `level:>=warn` on JSON lines, `OR` and `-word`.
`since` and `until` take a `datetime` with a time zone or a `timedelta` ago. An entry is a `LogLine`,
`LogStarted`, `LogExited`, `LogGap` (output was lost here) or `LogUnknown` (from a newer sandbox).

```python
from datetime import timedelta

from beyond_execd import LogCalculation

counts = sb.count_logs(since=timedelta(hours=1), breakdowns=["level"])
for series in counts.series:
    print(series.group, sum(series.values))

slowest = sb.count_logs(since=timedelta(hours=1), calculations=[LogCalculation("max", "ms")])
print(slowest.series[0].total)

for field in sb.log_fields(since=timedelta(hours=1)).fields:
    print(field.name, field.type, field.values[:3])
```

When an answer says `more`, send the same call with its `cursor`.

## Errors

Every failure is an `ExecdError`. It has a `code` to branch on, a `hint` when there is something to
do, and `retryable` when sending the same request again is safe.

```python
from beyond_execd import ExecdError, InvalidQueryError

try:
    with sb.logs(query="n:[1 5]") as log:
        list(log)
except InvalidQueryError as e:
    print("mistake at character", e.at)
except ExecdError as e:
    print(e.code, e.hint, e.retryable)
```

| Exception                                    | Means                                                  |
| -------------------------------------------- | ------------------------------------------------------ |
| `ConnectError`                               | No connection was made. Nothing happened.              |
| `TransportError`, `RequestTimeoutError`      | The connection broke or went quiet. Outcome unknown.   |
| `AuthError`                                  | The token was refused.                                 |
| `RemoteFileNotFoundError`                    | Also a `FileNotFoundError`.                            |
| `CommandFailedError`                         | `check=True` and the command did not exit 0.           |
| `WaitTimeoutError`                           | The wait passed its limit. The job runs on.            |
| `SearchBusyError`                            | Other log searches held the sandbox too long.          |

Nothing that may have run is sent a second time without telling you.

## Time limits

Times are seconds as a `float`, or a `timedelta`. Leave a time or a size out (`None`) for its
default; `math.inf` is no limit.

- `exec(timeout=...)` kills the command in the sandbox. The result says `timed_out`.
- `wait(timeout=...)` stops waiting. It does not stop the job.
- A connection that says nothing for 30 seconds is treated as dead.
- An answer must begin within 60 seconds, or 10 minutes for a large upload.
- In `Sandbox` (not `AsyncSandbox`), these two limits on the start of an answer count the time since
  its last byte. A server that sends the start a little at a time can outlast `timeout`.
- A log search waits up to `busy_timeout` (30 seconds) for its turn.

## Async

`AsyncSandbox` has the same names. Add `await`, `async with` and `async for`.

```python
import asyncio

from beyond_execd import AsyncSandbox


async def main() -> None:
    async with AsyncSandbox.connect(url, token=token) as sandbox:
        first, second = await asyncio.gather(sandbox.exec(["date"]), sandbox.exec(["pwd"]))
        print(first.stdout_text, second.stdout_text)
        async with sandbox.logs(tail=5) as log:
            async for entry in log:
                print(entry.type)


asyncio.run(main())
```

A client works under any event loop, one after another or several at once. Cancelling a task closes
its connection.

## Connecting

`token` is a string, or a function that returns one; it is asked again after a `401`. `headers` go
with every request. `scope` (default `"default"`) separates one caller's jobs and logs from
another's. Proxy settings in the environment are used, but never for `localhost`, `127.0.0.0/8` or
`::1`. Redirects are refused.

How the package is built: [ARCHITECTURE.md](ARCHITECTURE.md). MIT.
