# beyond-execd: advanced use

The basics are in the [README](README.md). Every block here runs on its own, with `EXECD_URL` and
`EXECD_TOKEN` set.

## Connecting

`token` is a string, or a function that returns one; it is asked again after a `401`, and that
request is sent once more. `headers` go with every request. `scope` (default `"default"`)
separates one caller's jobs and logs from another's. `sandbox_id` names the sandbox for a front
whose answer says it is gone, which then raises `SandboxGoneError`. Proxy settings in the
environment are used, but never for `localhost`, `127.0.0.0/8` or `::1`. Redirects are refused.

```python
import os

from beyond_execd import Sandbox

with Sandbox.connect(
    os.environ["EXECD_URL"],
    token=lambda: os.environ["EXECD_TOKEN"],
    scope="ci",
) as sb:
    print(sb.jobs.list())
```

A client works under any event loop, one after another or several at once. Cancelling a task
closes its connection.

## Guarded and streamed files

`write(..., create_only=True)` writes only if nothing is there. `write(..., if_match=etag)` writes
only if the file is unchanged; `stat(path, etag=True)` gives the ETag. Either refusal is
`PreconditionFailedError`. `open` reads a large file in chunks.

```python
import os

from beyond_execd import Sandbox

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

sb.files.write("/tmp/demo-guard.txt", "v1\n")
before = sb.files.stat("/tmp/demo-guard.txt", etag=True)
assert before is not None
sb.files.write("/tmp/demo-guard.txt", "v2\n", if_match=before.etag)

with sb.files.open("/tmp/demo-guard.txt") as chunks:
    for chunk in chunks:
        print(chunk)
```

## Search and count logs

`query` takes words, `"phrases"`, `/regex/`, `level:>=warn` on JSON lines, `OR` and `-word`.
`since` and `until` take a `datetime` with a time zone, or a `timedelta` ago.

An entry is a `LogLine`, `LogStarted`, `LogExited`, `LogGap` (output was lost here) or
`LogUnknown` (from a newer sandbox). Keep `log.cursor` and pass it back as `cursor`, with the same
filters, to read only what is new. With `follow=True` a lost connection is opened again where it
stopped, and each entry comes once. Searches run one at a time in a sandbox; a call waits
`busy_timeout` (30 seconds) for its turn.

```python
import os
from datetime import timedelta

from beyond_execd import InvalidQueryError, LogCalculation, Sandbox

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

script = """echo '{"level":"warn","ms":5}'; echo '{"level":"info","ms":7}'"""
sb.jobs.start(["sh", "-c", script], name="api").wait()
hour = timedelta(hours=1)

with sb.logs(query="level:>=warn", since=hour) as log:
    for entry in log:
        print(entry.type)
    saved = log.cursor

with sb.logs(query="level:>=warn", cursor=saved) as log:  # only what is new
    print(list(log))

for series in sb.count_logs(since=hour, breakdowns=["level"]).series:
    print(series.group, sum(series.values))

slowest = sb.count_logs(since=hour, calculations=[LogCalculation("max", "ms")])
print(slowest.series[0].total)

for field in sb.log_fields(since=hour).fields:
    print(field.name, field.type, field.values[:3])

try:
    with sb.logs(query="n:[1 5]") as log:
        list(log)
except InvalidQueryError as e:
    print("mistake at character", e.at)
```

When an answer says `more`, send the same call with its `cursor`.

## Terminals

`pty=PtySize(cols, rows)` runs the job on a terminal and returns a `PtyJob`, which can `resize`.
The terminal belongs to the sandbox, so it outlives your connection, and `jobs.resume` returns to
it.

```python
import os

from beyond_execd import PtySize, Sandbox

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

term = sb.jobs.start(["sh"], pty=PtySize(80, 24))
term.resize(120, 40)
term.stdin.write("stty size; exit\n")
print(term.collect(text=True).output)
```

## Writing to a job's stdin

`write` waits as long as the job takes to read. With a `timeout`, `StdinTimeoutError.written` says how
many bytes of that write the job took. A write whose connection was cut is sent again from the first
byte the sandbox does not hold.

One handle writes at a time. A handle from `get` or `resume`, or one whose last write failed, takes
the stream before it writes: it goes on from where the stream then stands, and nothing of an earlier
write can land later. The handle it was taken from gets `StdinTakenError` on its next write, and the
write after that takes the stream back. `position()` only reads.

## Held jobs

A job outlives your program. With `hold=True` it does not: the sandbox kills it when the
connection that started it drops, until you call `keep()`. Leaving a `with` block over a held job
kills it.

```python
import os

from beyond_execd import Sandbox

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

with sb.jobs.start(["sh", "-c", "echo up; sleep 60"], hold=True) as job:
    job.wait_for_output("up", timeout=30)
    job.keep()  # from here on it survives
job.kill()
```

## Job ids and reruns

Every start carries an idempotency key. Pass your own `idempotency_key`, with an `id`, and a rerun
of your whole program returns the same job instead of starting a second.

```python
import os

from beyond_execd import Sandbox

sb = Sandbox.connect(os.environ["EXECD_URL"], token=os.environ["EXECD_TOKEN"])

first = sb.jobs.start(["sleep", "1"], id="nightly", idempotency_key="nightly-1")
again = sb.jobs.start(["sleep", "1"], id="nightly", idempotency_key="nightly-1")
print(first.mark == again.mark)
```
