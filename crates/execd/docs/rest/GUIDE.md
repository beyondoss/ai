# execd REST API: guide

One worked `curl` call per job. Every response below was captured from a release `execd` (0.1.21; the archive section from the merged branch at ac79ed1c) on 2026-12-18, except where a
section says otherwise. Job ids, marks, pids, timestamps and etags change on every run. Where a file answer shows a relative `path`, that is the
path the request sent: `path` echoes the request as written.

All examples assume:

```sh
export H=http://127.0.0.1:8080          # where execd listens
export T=...                            # the bearer token
c() { curl -si -H "Authorization: Bearer $T" "$@"; }
```

The contract is served by execd itself: `c $H/openapi.json` (OpenAPI 3.0.3). It lists every route, field and error code.
The design and its reasons are in [DESIGN.md](DESIGN.md).

## Ground rules

- Every route is under `/v1/` and needs `Authorization: Bearer <token>`. `GET /livez` and `GET /healthz` need none.
- Bodies are JSON. Bytes inside JSON (`stdout`, `stderr`, `stdin`, job `data`) are standard padded base64. A body that
  _is_ the bytes (file read and write, job stdin) is raw `application/octet-stream`.
- An unknown JSON field is `400 unknown_field`. A typo never changes behaviour.
- Every error has one shape: `{"error":{"code":"...","message":"..."}}`. Branch on `code`. Some add fields (`written`, `survivors`).
- `200` means the request worked, not that the command did. Read `exit_code`.
- Long answers stay alive with a heartbeat. Ask for a different beat with `Keepalive-Ping-Interval: <seconds>` (1 to 240, default 5).
- A job lives in a scope (`?scope=`, default `""`). Ids are unique per scope. Leave it off until you need two namespaces.
- Paths in file routes are absolute or relative to execd's root. They follow symlinks and run as the user commands run as
  (`EXECD_RUN_AS`).

A request with no token:

```sh
curl -si $H/v1/exec -d '{"command":"true"}'
```

```
HTTP/1.1 401 Unauthorized
content-type: application/json

{"error":{"code":"unauthorized","message":"unauthorized"}}
```

## Run a command

```sh
c -X POST $H/v1/exec -d '{"command":"sh","args":["-c","echo hi; echo oops >&2; exit 3"]}'
```

```
HTTP/1.1 200 OK
content-type: application/json

{"exit_code":3,"stderr":"b29wcwo=","stdout":"aGkK"}
```

`stdout` is `hi\n`, `stderr` is `oops\n`. Fields: `command` (required), `args`, `cwd`, `env`, `timeout_ms`, `stdin`.

Send stdin as base64:

```sh
c -X POST $H/v1/exec -d '{"command":"cat","stdin":"aGVsbG8K"}'
```

```
{"exit_code":0,"stderr":"","stdout":"aGVsbG8K"}
```

`timeout_ms` kills the process group. The exit code is 124, stderr says why, and `timed_out` is `true` (a program can
exit 124 by itself, so test that field, not the code):

```sh
c -X POST $H/v1/exec -d '{"command":"sleep","args":["5"],"timeout_ms":300}'
```

```
{"exit_code":124,"stderr":"Y29tbWFuZCBleGNlZWRlZCBpdHMgdGltZW91dA==","stdout":"","timed_out":true}
```

A one-shot command is one-shot. When it ends, everything it started and left running is killed, including what `setsid` moved out of its process group, and the answer lists each in `background` (the field is absent when nothing was left):

```sh
c -X POST $H/v1/exec -d '{"command":"sh","args":["-c","sleep 100 & echo launched"]}'
```

```
{"background":[{"argv0":"sleep","pid":4242}],"exit_code":0,"stderr":"","stdout":"bGF1bmNoZWQK"}
```

A streamed command (`stream: true`) is the same: a process still in its group keeps the stream open (`shell_exit`), and what left the group is killed when the command ends, times out or you hang up; the final frame lists it in `background`.

To run a server, use a job (`POST /v1/jobs`): it keeps running after the request, and its output is kept.

A command that cannot be found is exit code 127 with a message on stderr, still `200`. A typo in the request is not:

```sh
c -X POST $H/v1/exec -d '{"command":"true","timeout":5}'
```

```
HTTP/1.1 400 Bad Request

{"error":{"code":"unknown_field","message":"unknown field `timeout`"}}
```

Output is capped at 16 MiB (`EXECD_MAX_RESPONSE_BYTES`). Past it the answer is `422 output_too_large` and the output is
discarded. Pipe through `head` or use a job.

## Stream a command

Add `"stream":true`. The answer is NDJSON, one frame per line, as the command produces output. Closing the connection kills
the command's process group.

```sh
c -X POST $H/v1/exec -d '{"command":"sh","args":["-c","echo one; sleep 0.2; echo two"],"stream":true}'
```

```
HTTP/1.1 200 OK
content-type: application/x-ndjson

{"stdout":"b25lCg=="}
{"stdout":"dHdvCg=="}
{"exit_code":0}
```

`stdin` with `stream:true` is `400 invalid_request`. Use a job with `stdin_open` to feed a running command.

## Start a background job and follow its output

A job outlives your connection. You name it with `id`:

```sh
c -X POST $H/v1/jobs -d '{"id":"build","command":"sh","args":["-c","for i in 1 2 3; do echo line $i; sleep 0.3; done; exit 2"]}'
```

```
HTTP/1.1 201 Created

{"fenced":true,"mark":"b93d8ac45df1adb11","started":2594146}
```

A job keeps the last 8 MiB of its output; `"retain_bytes"` in the start asks for more. It is accepted when it fits beside
the other running jobs at that moment, else `409 retain_over_budget` says the most that would. It is not a reservation:
if many programs run later a job can keep less, and what is dropped shows as a `gap`.

`mark` names this run: reuse the id later and the mark changes. `started` here is the process group id.

Follow the output from the start. Frames are the same as a stream, with an `attached` frame first and the end last:

```sh
c "$H/v1/jobs/build/output?follow=true"
```

```
HTTP/1.1 200 OK
content-type: application/x-ndjson

{"attached":{"from":0,"mark":"b93d8ac45df1adb11"}}
{"stdout":"bGluZSAxCg=="}
{"stdout":"bGluZSAyCg=="}
{"stdout":"bGluZSAzCg=="}
{"ended":1797630995,"exit_code":2}
```

Hanging up a follow never kills the job. Add `offset=N` to resume where you left off, `mark=` to fail if the id was reused,
`output=false` to wait for the end without the bytes.

Come back later and ask for the job:

```sh
c $H/v1/jobs/build
```

```
{"args":["-c","for i in 1 2 3; do echo line $i; sleep 0.3; done; exit 2"],"code":2,"command":"sh","ended":1797630995,"fenced":true,"id":"build","kept":true,"kind":"background","label":"","mark":"b93d8ac45df1adb11","notify":null,"num":null,"outputEnd":21,"outputStart":0,"seen":0,"started":1797630994,"state":"ended"}
```

`state` is `running`, `exited` (the shell is gone, children are not) or `ended`. `code` is `null` while running.
`GET /v1/jobs` lists every job as `{"jobs":[...]}`.

Read a slice instead of following. `max` defaults to 128 KiB:

```sh
c "$H/v1/jobs/build/output?offset=5&max=10"
```

```
{"code":2,"data":"MQpsaW5lIDIKbA==","end":21,"offset":5,"state":"ended"}
```

`data` is base64 of the bytes from `offset`; `end` is the end of the job's output so far (here all 21 bytes), not of this window: after a read bounded by `max`, continue from `offset` + the length of `data`. A job that is not there is `404`:

```sh
c $H/v1/jobs/nope
```

```
HTTP/1.1 404 Not Found

{"error":{"code":"job_not_found","message":"no such job"}}
```

### Hold the start open

`"hold":true` answers the start and streams the job in one request. The first frame is the start answer:

```sh
c -X POST $H/v1/jobs -d '{"id":"held","command":"sh","args":["-c","echo a; sleep 0.3; echo b"],"hold":true}'
```

```
HTTP/1.1 201 Created
content-type: application/x-ndjson

{"fenced":true,"mark":"035b899d8e73ebac6","started":2602890}
{"stdout":"YQo="}
{"stdout":"Ygo="}
{"ended":1797631060,"exit_code":0}
```

## Retry a start safely

Send an `Idempotency-Key`. A retry with the same key, id and command returns the first answer and starts nothing:

```sh
c -X POST $H/v1/jobs -H 'Idempotency-Key: k1' -d '{"id":"build","command":"sh","args":["..."]}'   # first
c -X POST $H/v1/jobs -H 'Idempotency-Key: k1' -d '{"id":"build","command":"sh","args":["..."]}'   # lost the answer, retry
```

```
HTTP/1.1 201 Created

{"fenced":true,"key":"k1","mark":"b93d8ac45df1adb11","started":2594146}
```

Both answers are identical. The same key for a different command or id:

```
HTTP/1.1 409 Conflict

{"error":{"code":"key_conflict","message":"the key was used for a different command or id"}}
```

The same id with no key (or another key) while the job exists is `409 job_exists`.

## Feed stdin

Start the job with `"stdin_open":true`. The answer has `"stdin":true`:

```sh
c -X POST $H/v1/jobs -d '{"id":"cat1","command":"cat","stdin_open":true}'
```

```
{"fenced":true,"mark":"9b38127f13b2abcc2","started":2594892,"stdin":true}
```

Write raw bytes. `at` is the offset in the stdin stream, so a retried write is not applied twice:

```sh
c -X POST "$H/v1/jobs/cat1/stdin?at=0" --data-binary 'hello'
c -X POST "$H/v1/jobs/cat1/stdin?at=0" --data-binary 'hello'     # same answer, nothing written twice
```

```
{"written":5}
```

Close stdin with `eof=true`. The response says it closed:

```sh
c -X POST "$H/v1/jobs/cat1/stdin?at=5&eof=true" --data-binary ' world'
```

```
{"closed":true,"written":11}
```

`cat` echoes it back and ends:

```sh
c $H/v1/jobs/cat1/output
```

```
{"code":0,"data":"aGVsbG8gd29ybGQ=","end":11,"offset":0,"state":"ended"}
```

After eof, a write is rejected with the count so far:

```
HTTP/1.1 409 Conflict

{"error":{"code":"stdin_closed","message":"stdin is closed","written":11}}
```

An `at` past the bytes written so far waits up to 30 s for the earlier bytes (the default, the same as the RPC's; `timeout_ms=T` sets it to T milliseconds instead), then fails:

```
HTTP/1.1 409 Conflict

{"error":{"code":"gap","message":"the write starts past the bytes written so far, and the bytes before it did not arrive in time","written":5}}
```

One write is at most 128 KiB.

### Take a stream over

A client that lost track of its write (a cut connection, a timeout) cannot tell whether it is still on its way. Take
the stream: execd answers with a `fence` nobody else has and, once no earlier write can land, an exact `written`. Go on
from there, naming that `fence` on every write. A write without it is now `409 stale_writer`.

```sh
c -X POST "$H/v1/jobs/cat1/stdin?take=true"         # {"fence":1,"written":5}
c -X POST "$H/v1/jobs/cat1/stdin?at=5&fence=1" --data-binary ' world'
```

## Resize a terminal

Start with `pty`. The job then has a terminal, so output arrives as a terminal writes it (`\r\n`):

```sh
c -X POST $H/v1/jobs -d '{"id":"term","command":"sh","args":["-c","stty size; sleep 0.5; stty size; sleep 30"],"pty":{"cols":80,"rows":24}}'
```

```
{"fenced":true,"mark":"994e0ebf4a65041b3","pty":{"cols":80,"rows":24},"started":2599392,"stdin":true}
```

Resize with `PATCH`:

```sh
c -X PATCH $H/v1/jobs/term -d '{"pty":{"cols":120,"rows":40}}'
```

```
HTTP/1.1 200 OK

{"args":["-c","stty size; sleep 0.5; stty size; sleep 30"],"code":null,"command":"sh","ended":0,"fenced":true,"id":"term","kept":true,"kind":"background","label":"","mark":"994e0ebf4a65041b3","notify":null,"num":null,"outputEnd":7,"outputStart":0,"pty":{"cols":120,"open":true,"rows":40},"seen":0,"started":1797631031,"state":"running"}
```

The terminal reported both sizes. The data is `24 80\r\n40 120\r\n`:

```
{"code":null,"data":"MjQgODANCjQwIDEyMA0K","end":15,"offset":0,"pty":{"cols":120,"open":true,"rows":40},"state":"running"}
```

A job with no terminal answers `409 no_terminal`. An ended job answers `409 job_ended`.

## Get called back when a job ends

Set a callback with `PATCH`. The URL must be `https`, or `http` to loopback. The token is sent back to you as a bearer and is never
shown again:

```sh
c -X PATCH $H/v1/jobs/slow -d '{"notify":{"url":"http://127.0.0.1:18792/ended","token":"cb-secret-token"}}'
```

```
{"args":["-c","sleep 1; echo done"],"code":null,...,"notify":{"url":"http://127.0.0.1:18792/ended"},...,"state":"running"}
```

The receiver gets two POSTs: one at once (proof that the URL is reachable) and one when the job ends. Both look like this:

```
POST /ended
Authorization: Bearer <the token>
Content-Type: application/json

{"type":"job_ended","scope":"","id":"slow"}
```

Answer `2xx`. A failed callback is retried for about 12 minutes. `"notify":null` clears it. A refused value:

```sh
c -X PATCH $H/v1/jobs/slow -d '{"notify":{"url":"ftp://x","token":"t"}}'
```

```
HTTP/1.1 400 Bad Request

{"error":{"code":"invalid_notify","message":"refused notify: scheme"}}
```

Other `PATCH` members: `seen` (the offset you have read; leaves `notify` alone), `kind`, `num`, `pty` and `kept:true`
(hand a held job to execd; `kept:false` is `400 invalid_request`).

## Stop and remove

Send a signal (`SIGINT`, `SIGTERM`, `SIGHUP`, `SIGUSR1`, `SIGUSR2`, `SIGQUIT`, `SIGCONT`). `204` when delivered:

```sh
c -X POST $H/v1/jobs/s/signal -d '{"signal":"SIGINT"}'     # add "mark" to signal only that run
```

```
HTTP/1.1 204 No Content
```

An ended job is `409 job_ended`.

Stop a job and keep its output. It sends `SIGTERM`, then `SIGKILL` after `grace_ms` (default 300):

```sh
c -X POST $H/v1/jobs/srv/stop -d '{"grace_ms":300}'
c $H/v1/jobs/srv/output
```

```
{"survivors":[]}
{"code":143,"data":"","end":0,"offset":0,"signal":15,"state":"ended"}
```

`survivors` lists process ids that outlived the kill; a job is listed with no `pids` when execd could not look for them. A `stop`, `signal` or `PATCH` body may carry `"mark"`, and `stdin` and `DELETE` take `?mark=`: another run's mark is `409 mark_mismatch` and does nothing, checked against the job itself under its lock, so a reused id is never stopped, signalled, resized, written to or changed by a stale caller. Remove the job (stops it first if it runs):

```sh
c -X DELETE $H/v1/jobs/srv            # 204
c -X DELETE "$H/v1/jobs/srv?mark=old" # 409 if this is not the run you meant
```

```
{"error":{"code":"mark_mismatch","message":"the job is not the incarnation named by `mark`"}}
```

Remove every job in a scope. The `scope` parameter must be present, empty for the default scope:

```sh
c -X DELETE "$H/v1/jobs?scope="
```

```
{"survivors":[]}
```

```sh
c -X DELETE $H/v1/jobs
```

```
HTTP/1.1 400 Bad Request

{"error":{"code":"missing_scope","message":"name the scope to wipe: `?scope=`, empty for the default scope"}}
```

## Read a scope's logs

`GET /v1/logs` reads the output of the scope's jobs as one list of `entries` in time order. Resume with the answer's
`cursor`: every entry comes once, none twice, none skipped. With no parameters it is the newest 100 lines.

```sh
c "$H/v1/logs?scope=s&job=web&limit=100"
```

```
{"cursor":"eyJ2IjozLCJrIjpb...","entries":[
  {"type":"started","t":"2026-12-22T17:00:00.000000000Z","job":"web","run":1},
  {"type":"line","t":"2026-12-22T17:00:00.104000000Z","job":"web","run":1,"stream":"stdout","offset":0,"line":"listening"},
  {"type":"exited","t":"2026-12-22T17:00:02.311000000Z","job":"web","run":1,"code":1}],"more":false}
```

`type` is `line`, `started`, `exited` (with `code`, and `signal` when one killed it) or `gap` (with `bytes`, how much
was dropped before the next line; output the retention dropped has its exact size. Only a run deleted, or removed from
the job table, while you were partway through it is a `gap` with no `bytes`: how much it held is no longer known). A run that had finished and is removed before you reached it is not announced. A line's `offset` is that of its first byte; with `job`, `run` and `stream` it
identifies the line. A line over 64 KiB comes as parts, each with its own `offset`, all but the last with
`"partial":true`; a part ends between characters. With `all_scopes`, every entry has a `scope`. A job started without a `name` is listed under its id. A one-shot command's output is
not kept, so it is not here.

`job` (repeat it for several), `run`, `stream` (`stdout`, `stderr`, `both`) and `query` select. `limit` counts lines,
oldest first, 1000 by default with `cursor` or `since` and at most 10000; `more:true` means the answer stopped early, so read again from `cursor`. `follow_ms=N`
is the same read, and only when that has nothing waits up to N ms (at most 60000) for the next entry; with nothing it answers empty and the cursor you sent. A `cursor` belongs to its
query: send it with the same `scope` or `all_scopes`, `job`s (in any order), `run`, `stream`, `query` and `context` (`limit` and
`follow_ms` may differ). With other filters it is `400 cursor_query_mismatch`: start again without it. One that is not a
position of these jobs is `409 conflict` (or `400` if it is not one this route gave).

Entries are in time order, with one exception: a line that ends after later entries were already given (a prompt with no
newline, completed late) comes when it ends, with its own earlier `t`. One case repeats entries: if execd could not
write a job's times to disk (a full disk) and was then restarted, a cursor may give that job's output again. It never
skips it.

`tail=N` (1 to 10000) answers the newest N lines, the entries among them (up to now), and a cursor after them: the first
read of a log view. With fewer than N lines it is everything kept. Its entries take at most about 1 MiB as written; when that cuts
it short, `more` is true. It takes neither `cursor` nor `limit`.

```sh
c "$H/v1/logs?scope=s&job=web&tail=200"
```

### Scroll back

A read with no `cursor` says `before`. Give it back to get the page before it: `tail` lines (100 by default), with a
new `before`, until it is `null` and nothing older is kept. Every kept line comes once. Output dropped at the oldest end
is one `gap` in the last page. A line a program had not finished at your first answer comes from the cursor, not from a page. A page has a `null` `cursor`: to read on, use the `cursor` of your first answer. With `query`,
a page is the matches before that place; with `context`, each comes with all its lines, so two pages can share a
line (tell lines apart by `job`, `run`, `stream` and `offset`). A page too big for one answer says `more: true` and a `cursor` that gives the rest.

```sh
c "$H/v1/logs?scope=s&job=web&before=$BEFORE"
```

### A time range

`since` and `until` take how long ago (`30s`, `10m`, `2h`, `7d`) or an RFC 3339 time. `since` is included and `until`
is not, so two ranges that meet share no entry and miss none. `since` reads oldest first; add `tail` for the newest
inside the range. A relative time is fixed by the first request and carried by its `cursor` and `before`: you may send
`since` and `until` again with them, and the carried times win.

```sh
c "$H/v1/logs?scope=s&since=10m&until=5m"
```

### Follow

`follow=true` keeps the connection open and answers NDJSON: one entry a line, `{"cursor":".."}` after each batch, which
covers everything before it, and `{}` as the heartbeat (every `Keepalive-Ping-Interval` seconds). `{"error":".."}` ends
it. It starts from `cursor`, `since` or `tail`. With `until` it ends once that time has passed and everything before it
was given: the last frame is `{"cursor":"..","end":true}`. After a cut, connect again with the last
`cursor`, with or without the rest of the first request: the cursor wins over `since` and `tail`. A client that reads
slowly is waited for; lines the job dropped meanwhile come as a `gap`. A follower that has caught up does not keep the
sandbox awake.

```sh
c -N "$H/v1/logs?scope=s&follow=true&tail=20"
```

### Search

```sh
c -G "$H/v1/logs" -d scope=s --data-urlencode 'query=level:>=warn status:>=500 -path:/health' -d context=3
```

A word or `"phrase"` is found anywhere in the line, any case. `field:value` reads a JSON line's field (`level:error`,
`status:>=500`, `user.plan:pro`, `duration_ms:[500 TO *]`), `/regex/` matches as written, a space or `AND` is both,
`OR` either, `-x` not. The exact rules are `crates/logs-query/RULES.md`. A query that is not one, or is over 512 bytes, is `400 invalid_query` with what was
expected: `missing keyword TO at character 11`, the character (counted from 1) named where it is known. The error object
then also has `at`, the same place counted from 0 in Unicode characters of the query as sent; it is absent when the
place is not certain. A JSON line's entry also says its `level` and `message`.

`query` filters lines only: `started`, `exited` and `gap` are given for every run selected. A line over 64 KiB is
matched whole, and all its parts are given or none; its `level` is on every part and its `message` (up to 64 KiB) on
the first. While it is still being written a search gives none of it. A line over 1 MiB is not searched: a `query` leaves it out, and
the answer says how many it left out as `skipped_long_lines` (absent when none). Each is counted once: add up the answers
of one read, or the `cursor` frames of a follow. A read with no `query` gives the line in full.

Output that is still kept but cannot be read from disk is `500 internal_error` (on the stream, an `error` frame with
`code: read_failed`), never a `gap`: the same `cursor` reads it once the disk answers.

Searches run one at a time in a sandbox: another waits its turn, and one that waited too long is `503 search_busy`
(send it again). A search stops when its caller leaves.

A search reads for a limited time per answer. Out of time it answers `more: true` and a `cursor`, perhaps with no
entry: read again from it until `more` is false. All the answers together hold every entry of the full result, once. A tail out of time
answers the matches it found, `more: true` and `before`: give it back to search on from where it got to.

`context=N` (at most 50) adds the N lines before and after each match, of the same run and stream; windows merge and a
line comes once. Matching lines say `"match": true`. A line before a match can be older than entries already given, and
comes with its own `t`. `context_cut: true` on a match says the lines before it were over 256 KiB and fewer are given.
With `context`, `limit` counts every line and `tail` counts matches; a tail over 1 MiB answers `more: true`, and its
`cursor` gives the rest.

`all_scopes=true` (no `scope`) reads every scope's jobs, each entry carrying its `scope`. It is `403` unless the
embedder's `log_grant` allows this request.

## Chart a scope's logs

`POST /v1/logs/aggregations` counts lines, and calculates over a field, in time buckets. The request and answer are the
history API's, without `sandbox_id`: the address names the sandbox. `scope` and `all_scopes` go in the query string.

```sh
c "$H/v1/logs/aggregations?scope=s" -d '{
  "start": "2026-12-22T17:00:00Z", "end": "2026-12-22T17:02:00Z", "granularity": 60,
  "query": "job:web", "calculations": [{"op": "count"}], "breakdowns": ["level"]}'
```

```
{"period_start":"2026-12-22T17:00:00Z","period_end":"2026-12-22T17:02:00Z","granularity":60,
 "timestamps":["2026-12-22T17:00:00Z","2026-12-22T17:01:00Z"],
 "series":[{"calculation":{"op":"count"},"group":{"level":"error"},"values":[3,0],"total":3},
           {"calculation":{"op":"count"},"group":{"level":"info"},"values":[40,2],"total":42}],
 "reaches_from":null}
```

`op` is `count` (no `field`), or `count_distinct`, `sum`, `avg`, `max`, `min`, `p50`, `p75`, `p90`, `p95`, `p99` or
`p999` of a `field`; a `field` or breakdown name is at most 128 bytes; percentiles are within 1% of a value seen. A count equals the lines the same `query` returns, a part
of a line over 64 KiB counting as one. `reaches_from` is not null when older output was dropped: what is before it is
missing from the counts.

A count and a field list take a search's turn, and hold room among the answers being sent as a search does: with
none to be had in time they are `503 search_busy`.

A `query` leaves out a line over 1 MiB, as on `GET /v1/logs`, and the answer says how many in `skipped_long_lines`:
they are not counted. A `query` that is not one is `400 invalid_query`, with `at`.

An answer that ran out of time says `"more":true`, with `cursor` and `counted_until`, the time of the newest line it
counted. Send the same body with `cursor` for the rest and add the counts and sums. An average, a distinct count or a
percentile cannot be added: narrow the window or the query instead.

A line over 64 KiB is counted once, and only its `level` is read. A chart that groups by or calculates over anything
else of it says how many such lines there were in `unread_long_lines`.

At most 50 groups are kept (lines of further ones are counted in `capped.lines_dropped`). `capped.entries` is true
when distinct counts passed 100,000 values or percentiles their memory (a percentile series takes more of it the more
widely its values are spread, in each bucket and group): the numbers are then of what was counted. A group's value is
cut at 256 bytes (`capped.values`). `capped` is there only when a cap was reached.

### A long cursor: `POST`

A `cursor` (and a `before`) names every running program, so with more than a couple of hundred it no longer fits a
request head, and `GET` answers `431`. `POST /v1/logs` is the same read with the parameters in a JSON body: the same
names, numbers and booleans as such, `job` as a list, no query string. A cursor from either is read by the other.
`/v1/logs/fields` takes `POST` too.

```sh
c "$H/v1/logs" -H 'Content-Type: application/json' -d '{"scope":"s","job":["web"],"limit":100,"cursor":"eyJ2IjozLCJrIjpb..."}'
```

A body may be 1 MiB, the cursor of over 16,000 running programs; more is `413 too_large`. This `POST` changes nothing, so
it is safe to send again: a gateway in front of execd may answer `503` with `Retry-After` to a large one for a sleeping
sandbox.

## Discover fields

`GET /v1/logs/fields` lists the fields of the lines that are JSON objects. It takes `job`, `run`, `stream`, `scope`,
`all_scopes`, `since`, `until` and `query`.

```sh
c "$H/v1/logs/fields?scope=s&job=web"
```

```
{"fields":[{"name":"status","type":"number","count":42,"values":[{"value":"200","count":40},{"value":"500","count":2}],
            "capped":false}],
 "capped":false,"reaches_from":null}
```

The fields of a line over 64 KiB are not listed, since it is given in parts: the answer says how many such lines it
met in `unread_long_lines`. `type` is `string`, `number`, `boolean` or `mixed`; a field's `values` are its 10 commonest. At most 200 fields are
listed (`capped`), and 100 distinct values of at most 128 bytes counted for each (the field's `capped`). One that ran out
of time says `more`, `cursor` and `counted_until`, as above.

## Files

### Write a file

The body is the bytes. Parents are made. A new file is `201`, a replacement `200`. The write is atomic (a temporary file, then a rename):

```sh
c -X PUT "$H/v1/files?path=src/hello.txt" --data-binary $'hello\nworld\n'
```

```
HTTP/1.1 201 Created
etag: "b8f7fca62bff222b81939eb73fed6294"

{"etag":"\"b8f7fca62bff222b81939eb73fed6294\"","kind":"file","mode":"0664","mtime":"2026-12-18T21:57:47.137669257Z","path":"src/hello.txt","size":12,"writable":true}
```

An existing file keeps its owner, group, mode, extended attributes and ACL; `setuid` and `setgid` are cleared. If they
cannot be kept the write is `403` and the file is left as it was. The body is the file's stat. An upload that sends nothing
for 60 seconds is cut off with `408`.

### Write only if unchanged, or only if new

`If-Match` takes the etag you last read. If the file changed, nothing is written:

```sh
c -X PUT "$H/v1/files?path=src/hello.txt" -H 'If-Match: "b8f7fca62bff222b81939eb73fed6294"' --data-binary $'hello\nthere\n'
```

```
HTTP/1.1 200 OK
etag: "540b69e64ad6753f0a0b33eb7ab650ea"

{"etag":"\"540b69e64ad6753f0a0b33eb7ab650ea\"","kind":"file","mode":"0664","mtime":"2026-12-18T21:57:52.229994523Z","path":"src/hello.txt","size":12,"writable":true}
```

The same request again, with the now-stale etag:

```
HTTP/1.1 412 Precondition Failed

{"error":{"code":"precondition_failed","message":"If-Match or If-None-Match does not hold for the file"}}
```

`If-None-Match: *` creates only: it is `412` if the path exists. `If-Match` on a missing file is `412` too. Read the file again for the new etag and retry.

### Stream a file of unknown length

A body with a `Content-Length` is checked against it. Without one, add `framed=true` and send the file in frames, each a
`u32` big-endian length and that many bytes, then a zero length. Over HTTP/2 a body that broke can end as if it were whole
(Node sends `END_STREAM` before `RST_STREAM`), so only the closing frame says nothing is missing:

```sh
printf '\0\0\0\6hello\n\0\0\0\0' | c -X PUT "$H/v1/files?path=src/hello.txt&framed=true" -T -
```

A body that ends before the zero length, or goes on after it, writes nothing: `400 invalid_framing`. An execd that does not
know `framed` answers `400 invalid_request`.

### Read a file, or part of one

```sh
c "$H/v1/files?path=src/hello.txt"
```

```
HTTP/1.1 200 OK
content-type: application/octet-stream
accept-ranges: bytes
etag: "b8f7fca62bff222b81939eb73fed6294"
content-length: 12

hello
world
```

A range:

```sh
c "$H/v1/files?path=src/hello.txt" -H 'Range: bytes=0-4'
```

```
HTTP/1.1 206 Partial Content
content-range: bytes 0-4/12
content-length: 5

hello
```

A range past the end is `416` with `Content-Range: bytes */12` and `{"error":{"code":"range_not_satisfiable","message":"the file is 12 bytes"}}`.
A missing path is `404 not_found`. A directory is `400 is_directory`.

To resume a download, send `If-Range` with the etag of the part you have. The range comes back (`206`) only while the file is
still that one; otherwise the answer is the whole new file (`200`), so two versions are never joined:

```sh
c "$H/v1/files?path=src/hello.txt" -H 'Range: bytes=6-' -H 'If-Range: "b8f7fca62bff222b81939eb73fed6294"'
```

### Stat

```sh
c "$H/v1/files/stat?path=src/hello.txt"
```

```
{"etag":"\"b8f7fca62bff222b81939eb73fed6294\"","kind":"file","mode":"0664","mtime":"2026-12-18T21:57:47.137669257Z","path":"src/hello.txt","size":12,"writable":true}
```

`kind` is `file`, `directory` or `other`. A symlink adds `"symlink":"<target text>"`.

### Skip the etag

The etag is a hash of the whole file, so a read or a stat of a large file reads all of it first. `etag=false`, on either route, hashes
nothing and sends no etag:

```sh
c "$H/v1/files?path=big.bin&etag=false" -H 'Range: bytes=0-4095'
c "$H/v1/files/stat?path=big.bin&etag=false"
```

It cannot be combined with `If-Match`, `If-None-Match` or `If-Range` (`400 invalid_request`).

### List a directory or a tree

```sh
c "$H/v1/files/list?path=."
c "$H/v1/files/list?path=.&glob=*.rs"
```

```
{"entries":[{"kind":"file","path":".gitignore","size":6},{"kind":"directory","path":"src","size":4096}],"truncated":false}
{"entries":[{"kind":"file","path":"src/main.rs","size":37}],"truncated":false}
```

Without `glob`, one level. With `glob`, files only, at any depth (`depth=` limits it). `.gitignore` is honoured (`src/a.log` is
ignored above), `.git` is skipped, and entries are sorted. `ignore=false` lists ignored files and `.git` too. `limit` is 1 to 10000 (default 1000); `truncated` tells you when it cut.
`skipped_unreadable` is there when files or folders below `path` could not be read, so may be missing, and says how many.

### Search file contents

```sh
c "$H/v1/files/search?path=.&q=hello&before=0&after=1"
```

```
{"matches":[{"is_match":true,"line":1,"path":"src/hello.txt","text":"hello"},{"is_match":false,"line":2,"path":"src/hello.txt","text":"there"},{"is_match":true,"line":2,"path":"src/main.rs","text":"    println!(\"hello\");"},{"is_match":false,"line":3,"path":"src/main.rs","text":"}"}],"truncated":false}
```

`q` is a regex. Other parameters: `literal`, `ignore_case`, `glob` (`!x` excludes), `before`, `after`, `limit` (default 100),
`ignore` (`false` searches ignored files and `.git` too).
Lines are 1-based. A line over 500 characters is cut to 500 and ends `… [truncated]`; a match further along than that is
shown with the text around it: `… TEXT … [truncated; columns A-B of N]`. `skipped_unreadable` is there when files or folders
below `path` could not be read, and says how many. A bad regex:

```
HTTP/1.1 400 Bad Request

{"error":{"code":"invalid_query","message":"bad query: regex parse error:\n    (?:([)\n        ^\nerror: unclosed character class"}}
```

### Delete

```sh
c -X DELETE "$H/v1/files?path=src/a.log"      # 204
c -X DELETE "$H/v1/files?path=src"
```

```
HTTP/1.1 409 Conflict

{"error":{"code":"directory_not_empty","message":"the directory is not empty; pass recursive=true"}}
```

Add `recursive=true` to remove a tree. A symlink is removed, never its target.

### Download and upload a tree

Download a directory as a tar stream (`application/x-tar`, chunked, `cache-control: no-store`; entries are relative, modes and
mtimes kept). Upload merges a tar into the target, which is made if it is missing:

```sh
c "$H/v1/files/archive?path=src" -o src.tar
tar tvf src.tar
c -X PUT "$H/v1/files/archive?path=upload" -H 'Content-Type: application/x-tar' --data-binary @up.tar
```

```
HTTP/1.1 200 OK
content-type: application/x-tar
cache-control: no-store
transfer-encoding: chunked

drwxrwxr-x jared/jared       0 2026-12-18 14:39 ./
-rw-rw-r-- jared/jared      12 2026-12-18 14:39 ./hello.txt
drwxrwxr-x jared/jared       0 2026-12-18 14:39 ./sub/
-rw-rw-r-- jared/jared       2 2026-12-18 14:39 ./sub/a.txt

HTTP/1.1 204 No Content
```

An upload changes nothing until the whole tar has passed, its end-of-archive blocks included (every `tar` writes them). A tar that is cut short, unreadable or unsafe (a `..` or absolute name, a path through a symlink, a hard link, a
device) is `400 invalid_archive`, and a file over a directory (or the reverse) is `409 archive_conflict`. Both leave the target
untouched:

```sh
c -X PUT "$H/v1/files/archive?path=upload2" -H 'Content-Type: application/x-tar' --data-binary @bad.tar     # not a tar
c -X PUT "$H/v1/files/archive?path=upload3" -H 'Content-Type: application/x-tar' --data-binary @evil.tar    # holds ../escape.txt
c -X PUT "$H/v1/files/archive?path=src" -H 'Content-Type: application/x-tar' --data-binary @cf.tar         # hello.txt is a directory in the tar
```

```
HTTP/1.1 400 Bad Request
{"error":{"code":"invalid_archive","message":"invalid archive: it ends before its end-of-archive blocks"}}

HTTP/1.1 400 Bad Request
{"error":{"code":"invalid_archive","message":"invalid archive: a member name has a `..` component"}}

HTTP/1.1 409 Conflict
{"error":{"code":"archive_conflict","message":"the archive and the target disagree on whether /work/src/hello.txt is a directory"}}
```

If the apply itself fails part-way (a full disk, say), the answer carries `applied` and `not_applied`, the paths written and not;
the upload is over, so fix the cause and send it again.

## Errors

Every code, what it means, and what to do. The status is fixed per code.

| status | code                               | meaning                                                                                                                          | do                                                              |
| ------ | ---------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------- |
| 400    | `invalid_request`                  | malformed JSON, a wrong type, a bad number or header, `kept:false`, an out-of-range `limit`                                      | fix the request; the `message` names the member                 |
| 400    | `invalid_query`                    | a logs `query` that is not one, or is over 512 bytes; `at` says where when certain                                               | fix the query                                                   |
| 400    | `unknown_field`                    | a JSON member execd does not know                                                                                                | remove or correct it                                            |
| 400    | `invalid_job_id`                   | the `id` is not 1 to 64 characters of `[0-9a-z_-]`                                                                               | pick another id                                                 |
| 400    | `invalid_idempotency_key`          | the key is empty or over 128 bytes                                                                                               | send a shorter key                                              |
| 400    | `invalid_pty`                      | `cols` or `rows` outside 1 to 1024                                                                                               | send a size in range                                            |
| 400    | `invalid_notify`                   | the callback URL or token breaks a rule (the `message` names it)                                                                 | use `https` (or loopback `http`) and a token68 token            |
| 400    | `unsupported_signal`               | not one of the seven signal names                                                                                                | use a listed name                                               |
| 400    | `terminal_has_no_eof`              | `eof` on a job with a terminal                                                                                                   | send the end of file as a byte (`^D`)                           |
| 400    | `missing_scope`                    | `DELETE /v1/jobs` without `?scope=`                                                                                              | add `?scope=` (empty for the default scope)                     |
| 400    | `missing_path`                     | a file route without `path`                                                                                                      | add `?path=`                                                    |
| 400    | `is_directory` / `not_a_directory` | the path is the wrong kind                                                                                                       | use `/files/list` for a directory                               |
| 400    | `invalid_query`                    | a bad regex or glob                                                                                                              | fix the pattern                                                 |
| 400    | `invalid_archive`                  | the tar is unreadable or unsafe (`..`, absolute, through a symlink)                                                              | send a plain tar                                                |
| 400    | `invalid_framing`                  | a `framed=true` body that ends before its closing frame or goes on after it                                                      | send it again, whole                                            |
| 401    | `unauthorized`                     | missing or wrong bearer                                                                                                          | send the right token                                            |
| 403    | `permission_denied`                | the run-as user may not do this to the path, or a change's target is on a read-only file system (the `message` says so)          | pick another path or fix its mode                               |
| 404    | `not_found`                        | no such `/v1` route, or no such file                                                                                             | check the path                                                  |
| 404    | `job_not_found`                    | no such job (also a `mark` mismatch on read or follow)                                                                           | list the jobs; it may have been reaped                          |
| 405    | `method_not_allowed`               | the route does not take this method                                                                                              | read the `Allow` header                                         |
| 409    | `job_exists`                       | the id is taken                                                                                                                  | pick another id, or use an `Idempotency-Key` if this is a retry |
| 409    | `retain_over_budget`               | `retain_bytes` does not fit beside the running jobs (the `message` says the most that would)                                     | ask for that or less, or for nothing                            |
| 409    | `key_conflict`                     | the key was used for a different command or id                                                                                   | use a new key                                                   |
| 409    | `job_ended`                        | signal or resize on an ended job                                                                                                 | read its output instead                                         |
| 409    | `no_stdin`                         | the job was not started with `stdin_open`                                                                                        | start it with `stdin_open`                                      |
| 409    | `stdin_closed`                     | stdin was closed (carries `written`)                                                                                             | nothing more can be sent                                        |
| 409    | `stale_writer`                     | another writer took the stdin (carries `written`)                                                                                | stop, or take it back                                           |
| 409    | `gap`                              | `at` is past the bytes written (carries `written`)                                                                               | resend from `written`                                           |
| 409    | `no_terminal`                      | resize on a job with no terminal                                                                                                 | start it with `pty`                                             |
| 409    | `terminal_hung_up`                 | the terminal closed (carries `written`)                                                                                          | read the output; the job is ending                              |
| 409    | `mark_mismatch`                    | `mark` is not this run (`?mark=` on `DELETE` and `stdin`; `mark` in a `PATCH`, `stop` or `signal` body)                          | list the jobs; the id was reused                                |
| 409    | `survivors`                        | the kill left processes behind (carries `survivors`); the job is kept                                                            | stop them, or retry the delete                                  |
| 409    | `directory_not_empty`              | delete of a non-empty directory                                                                                                  | add `recursive=true`                                            |
| 503    | `terminal_stalled`                 | the terminal's keeper is not reading (a write or a resize)                                                                       | retry at the same `at`                                          |
| 409    | `archive_conflict`                 | the tar puts a file over a directory or the reverse                                                                              | fix the tar or the target                                       |
| 412    | `precondition_failed`              | `If-Match` or `If-None-Match` does not hold                                                                                      | read the file again, merge, retry                               |
| 413    | `too_large`                        | a JSON request body over the limit, or a stdin write over 128 KiB (file and archive writes have no limit: the disk is it, `507`) | send less                                                       |
| 416    | `range_not_satisfiable`            | the range starts past the end (`Content-Range: bytes */<size>`)                                                                  | ask within the size                                             |
| 422    | `output_too_large`                 | the command ran, but its output is over the 16 MiB cap                                                                           | narrow the output, or use a job                                 |
| 429    | `too_many_writes`                  | too many writes waiting on one job (`Retry-After: 1`)                                                                            | wait and retry                                                  |
| 500    | `spawn_failed`                     | the process could not start; no job is left                                                                                      | read the `message`                                              |
| 501    | `not_implemented`                  | a route in the contract this build does not serve yet                                                                            | upgrade execd                                                   |
| 503    | `overloaded`                       | too many requests or programs at once (`Retry-After`)                                                                            | retry after the wait                                            |
| 503    | `retiring`                         | this execd is shutting down (`Retry-After`)                                                                                      | retry; a successor takes requests                               |
| 503    | `no_terminal_free`                 | no terminal is free (`Retry-After`)                                                                                              | retry; a terminal frees when a job ends                         |
| 507    | `disk_full`                        | no room for the job's output, or for a file or archive write                                                                     | free disk space                                                 |

Codes not run for this guide (taken from `openapi.json`): everything in the table without an example above.
