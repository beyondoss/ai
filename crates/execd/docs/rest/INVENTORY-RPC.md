# execd RPC: user-facing capability inventory (parity checklist for the REST API)

Source: `/home/jared/ai/crates` at branch `execd-openapi`, HEAD 5945ede850a0, read-only.
Paths below are relative to `crates/`. `H` = `execd/src/http.rs`, `E` = `execd/src/exec.rs`, `J` = `execd/src/jobs.rs`,
`L` = `execd/src/lib.rs`, `F` = `execd/src/frame.rs`, `A` = `execd/src/answer.rs`, `N` = `execd/src/notify.rs`,
`K` = `execd-jobs/src/lib.rs` (the proven job kernel), `W` = `execd-wire/src/lib.rs`, `X` = `exec-notify/src/lib.rs`,
`SPEC` = `sandbox/src/exec_endpoint.rs` (normative doc).

Counts: **16 user-facing capabilities** = 2 exec modes (one-shot, stream) + **12 job ops** (start, attach, read, write,
signal, resize, keep, seen, kill, wipe, remove, list) + notify (a `keep` field plus the outbound callback) + health
(`/livez`, `/healthz`). Plus 3 internal job ops (retire, commit, reopen) and embedder-only extension points (section 4).

---

## 0. Wire basics that apply to every capability

- **One entry point.** Every request is `POST <any path>` with a JSON object body. The path is never inspected except
  `GET`/`HEAD` `/livez` and `/healthz` (H:484-487, H:632-636). Query string, `Content-Type` and `Accept` are ignored. A POST to `/livez`
  is an ordinary authenticated exec request (H:630-631).
- **Dispatch** (H:718-725): `job` is a JSON **object** -> `jobs::serve`; else `stream == true` (JSON boolean true only) ->
  stream exec; else one-shot exec.
- **Envelope** `Request` (H:138-160), shared by exec and job ops:

| field                            | type                  | default / constraint                                                                                                        | enforced                    |
| -------------------------------- | --------------------- | --------------------------------------------------------------------------------------------------------------------------- | --------------------------- |
| `command`                        | string                | **required for every request, job ops included** (missing -> `400 bad request: missing field \`command\``)                  | H:139, H:676-682            |
| `args`                           | string[]              | `[]`                                                                                                                        | H:141                       |
| `cwd`                            | string                | none -> `Options::root` (the process cwd for the binary); no path validation up front                                       | H:142, E:126-129            |
| `timeout_ms`                     | u64                   | none = no deadline. Used by one-shot, stream and **job `write`** only; ignored by every other job op, including `start`     | H:144, E:413, E:604, J:1176 |
| `stdin`                          | string, std base64    | one-shot only (H:145). Ignored by stream and by job `start` (use `write`)                                                   | E:350-359                   |
| `stream`                         | any JSON              | only literal `true` streams; any other value/type is one-shot                                                               | H:147-149, H:238-240        |
| `job`                            | any JSON              | object -> job op. `null` = absent. **A non-object non-null (string, number, array, bool) falls through to foreground exec** | H:149, H:718                |
| `env`                            | object<string,string> | parsed only when the request runs a command (no `job` object, or `op == "start"`); other ops ignore it, even if malformed   | H:152, H:698-706            |
| header `Keepalive-Ping-Interval` | integer seconds       | 1..=240 accepted, anything else (absent/0/negative/non-integer/>240) -> server default 5 s. No "off"                        | H:164-178, W:129-146        |

- **env rules** (H:181-227), each a `400 {"error":<rule>}` that never quotes a value: not an object -> `env must be an object of strings`;
  > 128 vars -> `env has more than 128 variables`; value not string -> `env values must be strings`; name must match
  > `[A-Za-z_][A-Za-z0-9_]*` -> `an env name must match [A-Za-z_][A-Za-z0-9_]*`; name >256 bytes -> `an env name is longer than 256 bytes`;
  > name starts `EXECD_` -> `env names starting EXECD_ are reserved`; value contains NUL -> `an env value must not contain NUL`; names+values
  > 32768 bytes -> `env is larger than 32768 bytes`. Request env wins over `HOME` (E:151-168). A terminal sets `TERM=xterm-256color` unless
  > the request sets `TERM` (J:1846-1848).
- **Error body shape everywhere:** `{"error":"<message>"}`, `Content-Type: application/json` (H:87-89, H:72-80). Exceptions that carry extra
  members are called out per row (write `409`s, commit `409`, start `409 key_conflict`).
- **Envelope-level errors** (before any op logic), in this order:
  1. connection / admission: `503 {"error":"too many requests in flight (limit N); retry shortly"}` + `retry-after: 1` when `max_in_flight` is
     full (H:438, H:543-553). **Happens before auth and before the body is read.** Out of descriptors: raw `503 {"error":"out of file descriptors"}` (H:308, H:336-363).
  2. method not POST (and not `GET|HEAD /livez|/healthz`): `405 {"error":"POST an exec request"}`, **unauthenticated, no `Allow` header** (H:637-639).
  3. auth failure: `401 {"error":"unauthorized"}` (H:640-643).
  4. declared `Content-Length` > `max_request_bytes`, or a streamed body that exceeds it: `413 {"error":"request too large"}` (H:645-653, H:666-672). Unreadable body: `400 request body not readable` (H:673).
  5. body not a JSON object matching `Request`: `400 {"error":"bad request: <serde message>"}` (H:676-682). The serde message may quote the offending
     value for a type error (e.g. `timeout_ms:"x"` -> `invalid type: string "x", expected u64 ...`).
  6. server retiring: `503 {"error":"the server is retiring"}` + `retry-after: 1` for everything except job ops `commit`/`reopen` (H:683-696).
  7. env rule violation (above) -> `400`.

---

## 1. Capability table

### C1. One-shot exec

- **Invoke:** `POST /` `{"command":"sh","args":["-c","echo hi"],"cwd":"/work","timeout_ms":120000,"stdin":"<b64>","env":{"A":"b"}}`; no `job`, `stream` absent/non-true.
- **Fields:** envelope table above. Honoured: `command`, `args`, `cwd`, `timeout_ms`, `stdin`, `env`, `Keepalive-Ping-Interval`. Ignored: `stream` (non-true), `job` (non-object).
- **Behaviour:** runs as leader of a new process group (E:360-377); stdin piped from decoded bytes then closed, or `/dev/null` when absent (E:361-365);
  `timeout_ms` kills the whole group at the deadline (E:413-425); the group is killed on every exit path, including client disconnect (E:375-377, E:219-244).
  stdout+stderr read into memory, cap `max_response_bytes` 16 MiB **across both pipes, on raw bytes** (L:139, E:384, E:258-291); bytes past the cap are drained and dropped.
- **Success:** `200 application/json` `{"exit_code":int,"stdout":"<std b64>","stderr":"<std b64>"}`; both strings always present, `""` for none (E:298-303, E:469).
  `exit_code` = shell code, or `128+S` if killed by signal S (E:246-248).
  - timeout: `200`, `exit_code:124`, stderr = captured stderr + (a `\n` if it lacked one) + `command exceeded its timeout` (E:293-296, E:451-459).
  - cannot spawn: still `200` (E:366-374, E:180-208): `exit_code:127` + stderr `execd: <command>: command not found\n` (program missing), or `127` + `execd: cwd <dir>: <No such file or directory|Not a directory>\n`
    (cwd unenterable, only when `cwd` is not a dir and errno is ENOENT/ENOTDIR), or `126` + `execd: <command>: <os error text>\n` (exists, cannot run; e.g. `Argument list too long`, `Permission denied`); `stdout` is `""`.
  - `wait` failure: `200`, `exit_code:127`, stderr = the io error text (E:464-467).
- **Errors:**
  - `400 {"error":"stdin is not base64"}` (E:354-357; strict `base64::STANDARD`, padding required).
  - `422 {"error":"the command ran, but its output exceeded the 16777216-byte response cap and was discarded; narrow the output (for example pipe it through \`head\`) instead of running it again unchanged"}`(E:434-449; number is the configured`max_response_bytes`).
  - plus section 0 errors (`400/401/405/413/503`).
- **Early-headers behaviour (important for REST parity):** if the command has not finished within **one beat** (5 s default, or the header's value), execd commits `200` +
  `Content-Type: application/json` + `Cache-Control: no-store` + `X-Accel-Buffering: no` and then writes one ASCII space `" "` per beat, then the answer
  as the single JSON document (E:314-344, H:117-134, W:234-247 `oneshot_mode`). After that point **no status can change**: a `422`-case arrives as its `{"error":...}` body under `200`;
  a `400 stdin` can never be committed (it returns before the first beat). A finished-within-beat command gets its real status. Client leaving mid-run ends the command (E:332, E:335-337).

### C2. Stream exec

- **Invoke:** same body plus `"stream": true`.
- **Fields:** as C1 except `stdin` is **ignored** (the child gets `/dev/null`, and a malformed `stdin` is never validated) (E:606).
- **Success:** `200 Content-Type: application/x-ndjson`, `Cache-Control: no-store`, `X-Accel-Buffering: no`, chunked/DATA frames, no `Content-Length` (H:93-113).
  Frames and rules: section 2. Connection = command lifetime; closing the connection SIGKILLs the process group (E:675-686, E:219-244).
- **Errors:** pre-stream failures are the section 0 statuses. After `200`, the only errors are frames. Spawn failure is _not_ an HTTP error: a `stderr` frame with the C1 text, then `{"exit_code":127|126}` (E:607-620).
- **Deadline:** `timeout_ms` -> group killed, final `{"timed_out":true}` (E:701-715). No deadline when absent.

### C3. Job `start` (`job.op = "start"`)

- **Invoke:** `{"command":..., "args":[..], "cwd":.., "env":{..}, "job":{"op":"start","scope":"S","id":"x","hold":false,"label":"..","stdin_open":false,"pty":{"cols":80,"rows":24},"idempotency_key":"k"}}` (+ `"stream":true` for a held start by convention).
- **`job` fields** (struct `JobReq`, J:943-986; unknown members ignored; wrong type for _any_ declared member of _any_ op -> `400 bad job`, J:1388-1391):

| field                                     | type          | default | constraint / semantics                                                                                                                             | enforced                              |
| ----------------------------------------- | ------------- | ------- | -------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------- |
| `scope`                                   | string        | `""`    | opaque; **no validation** (empty is a valid scope); every op sees only its scope                                                                   | J:951, K `Table::in_scope`            |
| `id`                                      | string        | `""`    | start: 1-64 bytes of `[0-9a-z_-]` else `400 {"error":"bad job id: 1 to 64 characters of [0-9a-z_-]"}`                                              | J:1953-1955, K:2113-2138              |
| `hold`                                    | bool          | false   | true: response is a job stream, job dies with connection unless `keep`t; false: kept from the start                                                | J:953, J:2254                         |
| `label`                                   | string        | `""`    | stored, echoed in `list`; not part of idempotency digest                                                                                           | J:954, J:2010, J:2297-2300            |
| `stdin_open`                              | bool          | false   | keep stdin open for `write`; default stdin = `/dev/null`. Ignored when `pty` set (terminal has its own stdin)                                      | J:971, J:2073-2077                    |
| `pty`                                     | `{cols,rows}` | none    | both integers 1..=1024 else `400 {"error":"pty: cols and rows are integers from 1 to 1024"}` (also for non-object, missing member, float, 0, 1025) | J:1796-1803, J:1956-1961, K:1965-1978 |
| `idempotency_key`                         | string        | none    | 1-128 bytes `[0-9A-Za-z._:-]` else `400 {"error":"bad idempotency key"}`                                                                           | J:1963-1970, K:262-290                |
| plus request-level `command,args,cwd,env` |               |         | the command that runs. `timeout_ms` and `stdin` ignored                                                                                            | J:2072                                |

- **Validation order:** id -> pty -> idempotency key -> table decision (J:1953-1998).
- **Idempotency** (`spec_digest`, J:2301-2332 / K:3093-3180): digest = SHA-256 over command, args, cwd, env (order-insensitive), `stdin_open`, `hold`. **`pty` and `label` are not in it.**
  Same key + same digest + same id and job still in the table -> replay (no spawn; same answer as the first start incl. `mark`, echoed `key`; a held replay streams from offset 0) (J:2339-2410).
  Same key, different digest or different id -> `409 {"error":"the key was used for a different command or id","code":"key_conflict"}` (J:1991-1997).
  Keyed jobs are never reaped by retention, only tombstoned (J:356-368). Claim is durable before spawn.
- **Success, `hold:false`:** `200 application/json` `{"started":<pgid int>,"mark":"<incarnation id>","fenced":<bool>[, "stdin":true][, "pty":{"cols","rows"}][, "key":"<idempotency_key>"]}` (J:2415-2434, J:2293).
  `stdin:true` when `stdin_open` or `pty`. `fenced` = job is in its own cgroup (spec table omits this member).
- **Success, `hold:true`:** `200 application/x-ndjson`, first frame is the same object (`started`,`mark`,...), then job-stream frames (section 2) (J:2254-2291). `stream:true` is **not consulted**: `hold:true` without `stream` still streams; `stream:true` with `hold:false` is plain JSON.
- **Errors:**
  - `400` bad id / pty / key (above); `409 {"error":"the job exists"}` id already in the scope's table (J:1988-1990); `409 key_conflict` (above).
  - `500 {"error":"the job did not start"}` on a replay whose original never got a group (J:2362-2363).
  - `507 {"error":"the sandbox's disk is full: no room to record the start"}` and `500 {"error":"cannot record the start"}` (keyed claim could not be persisted) (J:2058-2071);
    `507 ...no room for the job's output` / `500 cannot make the job's output spool` (J:2438-2447, J:2145-2150).
  - **spawn failure is `500`**, body `{"error":"execd: <command>: command not found"}` (or the 126/cwd text, trailing newline trimmed), unlike exec's `200`+127 (J:2163-2170). No job is left behind.
  - terminal: `503 {"error":"no pseudo-terminal is free"}` (also when the keeper dies with that status), `500 {"error":"cannot start the terminal"}` (J:1832-1844, J:1894-1919).
- Held start disconnect: if the connection closes before the final frame and no `keep` arrived, SIGKILL the group (every marked process for a terminal) (J:3359-3388; K `Ev::Disconnect`).

### C4. Job `attach` (`op = "attach"`)

- **Invoke:** `{"command":"true", "job":{"op":"attach","scope":S,"id":I,"offset":N,"mark":"M","output":true}}` (`"stream":true` conventional, not required).
- **Fields:** `id`; `offset` u64 default 0 (where output starts; **any value accepted**, even past `end`: then no output frames, the stream just waits for the end - K:2226-2239, K:2460-2487); `mark` optional incarnation (mismatch = 404); `output` bool default true (`false`: status-only, `from` = current output end, no output/gap frames, K:2226-2256). Honours `Keepalive-Ping-Interval`; `timeout_ms` ignored (no deadline) (J:3355, J:1458).
- **Success:** `200 application/x-ndjson`; first frame `{"attached":{"mark":"<mark>","from":<u64>}}` then job-stream frames (section 2) (J:1456, J:3400-3402).
- **Errors:** `404 {"error":"no such job"}` for unknown id, removed job, **or mark mismatch** (J:1405-1407, J:1422-1424, J:1436-1438).
- Closing an attach never kills (only held start kills) (J:3364). Open streams veto retention reaping of the job (J:1432, J:3292-3330).

### C5. Job `read`

- **Fields:** `id`, `offset` u64 default 0, `max` u64 default **0** (no server default and no server cap beyond what is retained; `max` absent returns zero bytes, status only; the 128 KiB `READ_MAX` is client side, `sandbox/src/exec_endpoint/jobs.rs:22`).
- **Success:** `200 application/json`, keys in this order (A:83-96, J:854-868): `{"code":<int|null>,"data":"<b64>","end":<u64>,"offset":<u64>[,"pty":{"cols","open","rows"}][,"signal":<int>],"state":"running|exited|ended","stderr_ranges":[[start,len],..]}`.
  `offset` = max(requested, oldest kept byte) (K `window`, execd-ring:57-75); `end` = next byte; `code` is `null` while `running`; `signal` only when a signal killed the shell; `stderr_ranges` absent when window has no stderr, absolute offsets, <=1024 ranges (window is cut before the range that would exceed; execd-ring:49).
  **Unknown / removed / reaped job: `200 {"data":"","end":0,"offset":0,"state":"gone"}`, not a 404** (A:101, J:1463-1465). Terminal jobs: no stderr_ranges (one stream).
  State `lost` (spec) is never emitted by execd (`Named` has only running/exited/ended, K:421-425); a recovered job whose group is gone ends with its saved code or `-1`.
- **Errors:** `400 bad job` (type errors); `500 the answer could not be written` (A:171-173, unreachable). No 404.

### C6. Job `write` (stdin)

- **Invoke:** `{"command":"true","timeout_ms":5000,"job":{"op":"write","scope":S,"id":I,"at":0,"data":"<b64>","eof":false}}`
- **Fields:** `id`; `at` u64 default 0 (stream position of `data[0]`); `data` string std base64 (absent = empty); `eof` bool default false; **`timeout_ms` is top-level** (bounds the wait; absent -> gap wait 30 s (J:1008), pipe wait unbounded).
  `data` is lifted out of the job object before deserialisation and only for `op=="write"` (J:1368-1386). Limits: base64 text > ceil(131072/3)*4 = 174764 chars -> `413 {"error":"write too large"}` (J:1376); decoded > 131072 bytes -> same `413` (J:1383, J:1004); non-string `data` or invalid base64 -> `400 {"error":"data is not base64"}` (J:1373-1381). These fire **before** job lookup.
- **Semantics (kernel `stdin_plan`, K:1845-1880):** positional/idempotent: bytes below `written` skipped; `at > written` waits for earlier bytes up to `timeout_ms` else 30 s then `409`; `eof` closes after data; one in-flight pipe writer at a time (FIFO).
- **Success:** `200 {"written":N}` (+ `"closed":true` once stdin closed, incl. repeat eof) (J:1168-1174, J:1235, J:1283). Short write when `timeout_ms` expires mid-pipe: `200` with `written` short of `at+len` (J:1270-1276). Terminal: `200 {"written":N}` after the keeper confirms (J:1316-1330).
- **Errors:** `404 no such job` (J:1140); `409 {"error":"the job has no stdin"}` (not started with `stdin_open`) (J:1161); `409 {"error":"gap","written":N}` (J:1195-1197); `409 {"error":"stdin is closed","written":N[,"closed":true]}` (J:1356-1360; after eof, job end, reader gone/EPIPE);
  terminal: `400 {"error":"a terminal has no end of input: write 0x04 (Ctrl-D)"}` for `eof:true` (J:1149-1152), `409 {"error":"the terminal hung up","written":N}` (J:1287-1292); `429 {"error":"too many writes waiting on this job"}` when 16 writes already wait (K:1753-1768, J:1163-1166).
- Disconnect cancels the write; bytes already in the pipe are counted in `written` (exact).

### C7. Job `signal`

- **Fields:** `ids` string[] (default `[]`), `signal` string, exactly one of `SIGHUP SIGINT SIGQUIT SIGUSR1 SIGUSR2 SIGTERM SIGKILL` (J:990-1001); missing/other -> `400 {"error":"unsupported signal"}` (J:1481-1483). (No SIGSTOP/SIGCONT/RT.)
- **Success:** `200 {"sent":[ids]}`: de-duplicated ids (request order) whose job exists in the scope and is running (kernel `Ev::Signal`); ended, removed, unknown ids silently absent; never signals an ended group (J:1484-1507). Signals the group and every marked process outside it (W3 `is_member`). No grace, no wait.
- **Errors:** `400 unsupported signal`; `400 bad job`. No 404.

### C8. Job `resize` (terminal)

- **Fields:** `id`, `cols`, `rows` (u64; both required; 1..=1024). Absolute, idempotent; a size asked during spawn is applied at spawn.
- **Success:** `200 {"cols":C,"rows":R}` (J:1743).
- **Errors:** `400 {"error":"pty: cols and rows are integers from 1 to 1024"}` (J:1715-1721, checked **before** job lookup); `404 no such job` (J:1722-1724); `409 {"error":"the job has no terminal"}` / `"the job has ended"` / `"the terminal hung up"` (J:1731-1741).

### C9. Job `keep`

- **Fields:** `id`; `num` u64? ; `kind` string? ; `seen` u64? (replaces the seen offset only when given); `notify` `{url,token}`? (section C14). All optional except `id`.
- **Success:** `200 {}` (J:1791). Hands the job to the endpoint: a closed held stream then kills nothing. Latest `keep` governs notify (with `notify` replaces, without removes) (J:1776-1782). Idempotent; works on ended jobs too.
- **Errors:** `400 {"error":"refused notify: <rule>"}` (nothing recorded) (J:1753-1757); `404 no such job` (J:1762-1764) (notify check runs **before** the lookup, so a bad notify on an unknown id is `400`).

### C10. Job `seen`

- **Fields:** `id`, `offset` u64 default 0 (how much output the model has been shown; stored verbatim, can decrease; shown as `seen` in `list`).
- **Success:** `200 {}`. **Errors:** `404 no such job` (J:1762-1764). `notify` is ignored here (J:1752-1760).

### C11. Job `kill`

- **Fields:** `ids` string[] default `[]`; `remove` bool default false; `grace_ms` u64 default 300 (J:1513).
- **Semantics:** for each named job still running: SIGTERM to its group + marked procs, wait <= `grace_ms` for empty, SIGKILL, wait <= 1 s more (J:872-908). Never signals ended jobs. With `remove`, then deletes every named job whose group is empty (ended ones included) (J:1538-1548).
- **Success:** `200 {"survivors":[{"id":"<id>","pids":[int,..]}]}`, empty array when everything died (J:1531-1550). Unknown ids silently ignored.
- **Errors:** `400 bad job`. No 404. The call blocks up to `grace_ms`+1 s with no heartbeat (plain JSON).

### C12. Job `wipe`

- Same implementation as `kill` (J:1511-1551) but targets **every job in the scope** (`ids` ignored) and **always removes** (`remove` field irrelevant). Fields: `scope`, `grace_ms` (default 300).
- **Success:** `200 {"survivors":[{"id","pids"}]}` (spec shows `{"pids"}` only; `id` is also present). **Errors:** `400 bad job`.

### C13. Job `remove`

- **Fields:** `ids` string[]; `marks` object<id,mark> (default `{}`): a job whose mark differs from the named one is left. (The singular `mark` field is for `attach` only.)
- **Success:** `200 {"running":[ids],"mismatch":[ids]}`: ended jobs are removed; a job whose group is not empty is left and listed in `running`; a mark mismatch is left and listed in `mismatch`; unknown ids are in neither (idempotent) (J:1552-1569, K:2178-2200).
- **Errors:** `400 bad job`.

### C14. Job `list`

- **Fields:** `scope` only.
- **Success:** `200 {"jobs":[row,..][,"more":N]}`; every non-ended job is listed; ended rows capped at the newest **512** (`LIST_ENDED_MAX`, J:547), `more` = ended rows left out, member absent when 0 (J:1570-1596, A:132-159). Row, key order (A:50-79):
  `{"args":[..],"code":<int|null>,"command":"..","ended":<epoch s, 0 until ended>,"fenced":bool,"id":"..","kept":bool,"kind":<str|null>,"label":"..","mark":"..","num":<u64|null>,"outputEnd":u64,"outputStart":u64[,"pty":{"cols","open","rows"}],"seen":u64[,"signal":int],"started":<epoch s>,"state":"running|exited|ended"}`.
  Rows are in table (insertion) order, not sorted. A tombstoned job (output dropped by retention) shows `outputStart == outputEnd`.
- **Errors:** `400 bad job`.

### C15. Notify (job-end callbacks)

Not a request; it is a field of `keep` plus an outbound HTTP POST the sandbox makes.

- **Request field:** `keep.job.notify = {"url":"https://...","token":"<token68>"}` (J:969, N:71-86, X:767-860). Rules (400 `refused notify: <rule>`): not object `notify type`; `url missing`/`url type`/`token missing`/`token type`;
  `url length` (>2048 B); `absolute` (control/space/non-ASCII bytes, no `scheme://`, bad scheme chars, bad host chars/port/IPv6); `fragment` (`#`); `userinfo` (`@` in authority); `host` (empty); `scheme` (only `https`, or `http` to `localhost`, `127.0.0.0/8`, `[::1]`);
  `token length` (empty or >512 B); `token68` (chars `A-Za-z0-9-._~+/`, then any trailing `=`). Unknown `notify` members ignored. `notify:null` = none.
- **Callback:** one `POST <url exactly>`, `Content-Type: application/json`, `Authorization: Bearer <token>`, body `{"type":"job_ended","scope":"<scope>","id":"<id>"}` (X:863-870, N:388-394); no redirects, TLS verified, HTTP/1 only, no pooled connection, 30 s per attempt (N:375-383, X:30).
- **When:** first attempt right after an accepted `keep` with notify (proof of reach, does not block `keep`), and at each state change while the latest keep carries notify: shell exit with group alive (`shell_exit` moment, J:2828) and job end observable (J:2868, also adopted jobs J:3274). One attempt in flight per job.
- **Retry table** (X:110-125): `2xx` done; `401,403,404,410` stop; `407,408,425,429,5xx`, connection error, TLS error, timeout -> retry; everything else stop. `Retry-After` ignored. <=12 attempts per count, wait after failed attempt n = d(n)*(1-u/2), d = 1,2,4,8,16,32,60,60,60,60,60 s, u uniform [0,1) (X:127-145, X:366-380, `RETRY_WINDOW_MS`=723 s).
- No user-visible state beyond the receiver: there is no "callback status" RPC. `callbacks_owed` is host-only (`Handle::activity`, L:479-483). Abandoned on re-keep, on removal. Token is never logged/echoed (N:34-41, N:397).

### C16. Health

- `GET` or `HEAD` `/livez` or `/healthz`: `200 application/json` `{"ok":true}`, **no auth**, not counted as in-flight, served even while retiring or overloaded, bypasses the route hook (H:483-487, H:632-636, H:427). All other methods on these paths fall through to the normal flow (POST = exec; others `405`).

---

## 2. Stream frames (NDJSON)

One JSON object per line terminated by `\n`; response headers `Content-Type: application/x-ndjson`, `Cache-Control: no-store`, `X-Accel-Buffering: no` (H:93-113). Output payloads are standard base64 with padding (F:19-27). Unknown frames must be tolerated (a frame with no known member is a heartbeat, SPEC).

| frame                                                                         | where                   | when                                                                                                                                                                                                                                  | final? |
| ----------------------------------------------------------------------------- | ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ |
| `{"stdout":"<b64>"}` / `{"stderr":"<b64>"}`                                   | exec stream, job stream | bytes read; never empty. Exec stream frames <= 16 KiB raw (`READ_BUF`, F:16, E:555-557); job frames <= 64 KiB (`FRAME_MAX`, F:8, J:3430). A job frame never spans stdout/stderr (J:3431-3441). Terminal jobs only ever emit `stdout`. | no     |
| `{}`                                                                          | all streams             | no frame written for one beat (default 5 s = `Options::heartbeat`, or the request's header value 1-240 s) (E:41-46, E:535-543, J:3486-3489, F:37)                                                                                     | no     |
| `{"shell_exit":N}`                                                            | exec stream, job stream | the shell exited but its process group still has a live member; after all output up to that point; at most once per stream; N = code or `128+S` (E:750-754, J:3452-3455); stream stays open until group empties                       | no     |
| `{"exit_code":N}`                                                             | exec stream             | command exited; N = raw code (`-1` if neither code nor signal) (E:587-593)                                                                                                                                                            | yes    |
| `{"signal":S}`                                                                | exec stream             | command killed by signal S (note: one-shot reports `exit_code 128+S` instead)                                                                                                                                                         | yes    |
| `{"timed_out":true}`                                                          | exec stream             | `timeout_ms` hit; group already killed (E:701-715)                                                                                                                                                                                    | yes    |
| `{"exit_code":N[,"ended":T]}` / `{"signal":S[,"ended":T]}`                    | job stream              | job ended; `ended` = epoch second, same as `list.ended`, present when >0 (J:3464-3475)                                                                                                                                                | yes    |
| `{"error":"the job is gone"}`                                                 | job stream              | the job was removed/reaped mid-stream (J:3477-3481)                                                                                                                                                                                   | yes    |
| `{"started":pgid,"mark":..,"fenced":..,["stdin":true],["pty":..],["key":..]}` | held `start` stream     | first frame (J:2254-2291)                                                                                                                                                                                                             | no     |
| `{"attached":{"mark":"..","from":N}}`                                         | `attach` stream         | first frame (J:1456)                                                                                                                                                                                                                  | no     |
| `{"gap":N}`                                                                   | job stream              | N bytes between the requested offset and the oldest retained byte are gone (or, if a chunk vanished mid-read, the rest up to `end`); then the stream continues at the new position (J:3425-3447; ring base moves)                     | no     |

**Ordering and termination.**

- Exec stream: output in read order across the two pipes (relative stdout/stderr order best effort); after the command's process exits, pipes are drained until closed, quiet for `PIPE_GRACE` 100 ms, or one pipe-capacity (+64 KiB late allowance) of extra bytes (E:50, E:71-114, E:568-585); then exactly one final frame (E:652-675). `shell_exit` precedes the final frame only if the group outlived the shell.
- Job stream: per `K follow` (K:2460-2487): `gap` if `sent < base`; data while `sent < end`; then `shell_exit` once (if the shell exited with live group, or the job ended after a live-group exit and it was not yet told); then final frame once the job is `Ended`; `Wait` otherwise. A status-only attach (`output:false`) never sends output or gap.
- Exactly one final frame, then the body ends. **Exceptions where a stream ends with no final frame:** client left (no one to read it); `proc.wait()` failing on an exec stream (E:738-741 maps to `Cut::Gone`, the group is killed and the body just ends); execd shutdown.
- Exec-stream deadline: `put` selects on the deadline timer first (E:513-516) so a blocked client cannot outlive `timeout_ms`; the final frame uses `put_final`, which ignores the deadline (E:525-531). Job streams have no deadline.
- **`Keepalive-Ping-Interval`:** read per request (H:697) and applies to one-shot early-headers/spaces, exec stream, held `start`, `attach`. It does not touch other job ops. Accepted values are integers 1..=240 (`i64` parse after trim; `+5`? rust i64 parse accepts a leading `+`); everything else silently falls back to 5 s, there is no error. TCP user timeout stays `2 x Options::heartbeat` regardless (H:386-391).
- Backpressure: bounded channels (depth 1) stall the pipe readers and thus the command when the client stops reading (E:546-562, H:93-96).

---

## 3. Cross-cutting

- **Auth.** `Options::bearer` exact `Authorization: Bearer <token>`: exactly one `Authorization` header, scheme case-sensitive `Bearer`, one space, token compared constant-time (H:288-303, H:271-279). Alternatively `Options::authorizer(&HeaderMap)->Access` (`Deny`, `Full`, `LogsOnly`: a `LogsOnly` request runs the `logs` op and gets `403 forbidden` for everything else) (embedder only; cannot be set together with `bearer`, `serve` returns `InvalidInput`, L:678-683). No bearer and no authorizer: all requests accepted, but `serve` **refuses a non-loopback listener** unless `insecure_no_auth` (L:688-700). Failure: `401 {"error":"unauthorized"}`. `/livez`,`/healthz` GET/HEAD are the only unauthenticated answers; `405` for non-POST is also given before auth (H:637 vs H:640). No `WWW-Authenticate`. Bearer never reaches commands: all `EXECD_*` env is scrubbed (L:701-704, E:148-150).
- **Size limits.** Request body: `MAX_REQUEST_BYTES = ceil(64 MiB/3)*4 + 2 MiB = 91,575,640` bytes (L:147); `413` by `Content-Length` precheck and by `Limited` for chunked (H:644-672). One-shot output 16,777,216 raw bytes across stdout+stderr (`EXECD_MAX_RESPONSE_BYTES`), else `422`. Job `write` 131,072 decoded bytes. Env: 128 vars, 32,768 bytes, name 256. Job id 64, idempotency key 128, notify url 2048 / token 512, pty 1..=1024, list ended rows 512, ranges 1024, concurrent waiting writes 16 per job, retained job output 8 MiB (`JOB_OUTPUT_RETENTION`), `read` has no server-side `max` cap. Retention defaults (not per-request): ended job output dropped after 15 min, entries reaped after 24 h, 4096 ended entries, 256 MiB ended bytes (L:90-106; `404`/`gone` afterwards).
- **Base64.** Std alphabet with padding (RFC 4648 section 4) for `stdin`, `data`, `stdout`, `stderr`, every output frame, `read.data`. Decode is `base64::engine::general_purpose::STANDARD` (strict: padding required, whitespace rejected). Output never converted lossily.
- **Timeouts.** header read 60 s then connection closed (H:375, H:451); optional connection idle timeout (`EXECD_IDLE_TIMEOUT_MS`, off) never cuts a request in flight (H:392, H:475-478); TCP user timeout = 2 x heartbeat (H:386-391); `timeout_ms` per exec/stream (kill) and per `write` (short write); write gap wait 30 s (J:1008); `kill` grace default 300 ms then 1 s (J:1513, J:904); retire lease default 10 min, max 1 h (J:1637-1638); terminal keeper must answer within 10 s (J:1876); notify attempt 30 s. Jobs have **no** deadline of their own (`timeout_ms` ignored on `start`).
- **Disconnect behaviour.** One-shot: group killed, even after answering (SHOULD) (E:375-377). Exec stream: group SIGKILLed at once (E:675-686). Held `start` with no `keep`: group (and marked procs) killed (J:3362-3388). `attach`: nothing killed. `write`: write cancelled. Other ops: nothing running to cancel except `kill`, which is not cancelled by the client leaving beyond dropping the future.
- **HTTP versions.** hyper `auto::Builder`: HTTP/1.1 and **prior-knowledge HTTP/2 (h2c)** on the same port, detected from the connection preface (H:446-452); no TLS, no `Upgrade: h2c`. h2 concurrent streams = hyper default 200. h1 write buffer 16 KiB (H:379). Streaming bodies are chunked (h1) / DATA frames (h2). Connection per socket is a task; no execd cap on connections (`max_in_flight` caps requests).
- **Admission.** `max_in_flight` (binary default sized from `RLIMIT_NOFILE`, `EXECD_MAX_STREAMS=0` none): over it -> `503`+`retry-after:1`, before auth (H:438, H:543-553). Retiring gate -> `503` (H:432-437, H:683-696).
- **Embedder route hook** (the way an embedder adds routes on the same listener): `Options::route_hook: Option<RouteHook>` where `RouteHook = Arc<dyn Fn(HttpRequest) -> Route + Send + Sync>`, `HttpRequest = hyper::Request<hyper::body::Incoming>`, `Route::{Claimed(RouteAnswer), Declined(HttpRequest)}`, `RouteAnswer = Pin<Box<dyn Future<Output = hyper::Response<RouteBody>> + Send>>`, `RouteBody = BoxBody<Bytes, io::Error>` (L:160-186, L:342). Optional `Options::route_hook_filter: Option<fn(&str)->bool>` selects paths by URI path (L:323-327, H:405-411). Semantics: skipped for `GET|HEAD /livez|/healthz` (H:406); the request is authenticated first (`401`, hook never sees it) (H:412-417); `Claimed` is **not counted** as in-flight, not subject to `max_request_bytes`, answer head sent when the future resolves, body streams, full duplex on h2 (H:419-421, L:334-341); `Declined` returns the untouched request to execd, authorizer not re-run (`checked=true`) (H:422-424, H:640). A claimed request bypasses the retirement gate. Hook is not reachable from the binary (`EXECD_*` has no hook); embedding examples: `execd/examples/embed.rs`, tests `execd/tests/route_hook.rs`.
  The REST API therefore must live either behind this hook (embedder) or be added to `http::route`; note `route` today treats every non-health path identically (H:637-641).
- **Other embedder extension:** `Options::job_op_hook: Option<Arc<dyn Fn(&str,&Value)->Option<(u16,Value)>>>`: answers a `job.op` execd does not implement; `None` -> `400 unknown job op "<op>"` (J:1619-1631, L:158, L:299).

---

## 4. Internal ops (not user-facing)

| op / surface                                                                                                                             | what                                                                                                                                                                                           | why not user-facing                                                                     | where                                                                         |
| ---------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| job `retire`                                                                                                                             | `{"job":{"op":"retire","lease_ms":N}}` -> `{"idle":true,"token":T,"lease_ms":L}` (intake shut under token) or `{"idle":false,"work":N}` (reopened); `500 cannot count foreign work: <e>`       | host-side "can I delete this sandbox" handshake; shuts intake (`503` for everyone else) | J:1597, J:1644-1680, `execd-jobs/src/retire.rs`, ARCHITECTURE.md:1682-1692    |
| job `commit`                                                                                                                             | `{"token":T}` -> `200 {"committed":true}` / `409 {"committed":false,"error":"the token no longer holds intake"}`; missing token `400 commit needs a token`                                     | host deletes the server afterwards                                                      | J:1598-1610                                                                   |
| job `reopen`                                                                                                                             | `{"token":T}` -> `200 {"reopened":bool}`; missing token `400 reopen needs a token`                                                                                                             | host undoes retire                                                                      | J:1611-1618                                                                   |
| (note)                                                                                                                                   | these three are served on the same RPC with the same bearer, so any bearer holder can shut intake (`retire` idle -> every later request `503`, until lease expiry). Served even while retiring | a REST API should keep them off the public surface or gate them                         | H:683-696                                                                     |
| `Options::foreign_work`, `Options::observer`, `Handle::activity`, `Handle::activity_changed`, `Handle::shutdown/restart`                 | host/embedder introspection and lifecycle                                                                                                                                                      | no request-level equivalent                                                             | L:303, L:429-439, L:469-486, L:613-671                                        |
| `SIGTERM`/`SIGINT` (stop, jobs end, ledger emptied), `SIGHUP` (restart; jobs survive with `EXECD_STATE_DIR`)                             | process lifecycle                                                                                                                                                                              | OS signals                                                                              | `execd/src/main.rs:305-323`, L:630-671                                        |
| runtime config `EXECD_*` (listen, root, home, bearer, run_as, retention, max_streams, ...)                                               | deployment                                                                                                                                                                                     | environment only; never per request                                                     | `execd/src/config.rs`, README Configuration                                   |
| retention sweeper, ledger/recovery of jobs after restart, cgroup fencing, keeper (pty holder) processes, `--execd-run-as-helper` re-exec | background / process internals                                                                                                                                                                 | no request path                                                                         | J:557-780, J:2895-3280, `execd/src/{ledger,fence,term,runas}.rs`, runas.rs:30 |
| `EXECD_TEST_FAULT` fault injection (`park`, `claim_save`, ...)                                                                           | tests only; compiled out of release builds                                                                                                                                                     | `cfg!(debug_assertions)`                                                                | `execd/src/fault.rs:1-40`                                                     |
| `GET /livez` also serves as the host liveness probe                                                                                      | counted under C16                                                                                                                                                                              | user-facing enough to keep for REST                                                     | H:483                                                                         |

---

## 5. Surprises (runtime vs documented contract)

1. **`job` non-object falls through to foreground exec.** `"job":"start"`, `5`, `[]`, `true` are not job ops: the request runs `command` as a one-shot (or stream) command, and `env` is parsed as for exec (H:149, H:232-236, H:718). Only `null` is "absent" by serde; the three are indistinguishable from "no job" for dispatch.
2. **`command` is mandatory even for pure job ops** (`list`, `read`, ...); the spec says it is `true`, execd just requires the key (H:139). Its value is only logged for non-start ops (J:1392).
3. **Unknown fields are ignored everywhere, wrong types are not.** `Request` and `JobReq` have no `deny_unknown_fields` (H:137, J:943-945), so typos (`"timeout"`, `"hold "`) silently change behaviour. A wrong type on _any_ declared `JobReq` member, relevant to the op or not, yields `400 bad job` (J:1388-1391); negative numbers and floats for `u64` fields likewise. A missing `op` is `""` -> `400 unknown job op ""`, and the **`job_op_hook` is consulted with `""`** (J:944, J:1619-1626).
4. **`stream` and `hold` are decoupled.** `hold:true` streams even without `"stream":true`, `"stream":true` with `hold:false` returns plain JSON, and `stream:true` on `attach` is not consulted either (J:2254, J:1446). The spec table says "with `"stream": true`".
5. **`stream` accepts only JSON `true`**; `"true"`, `1` silently one-shot (H:238-240).
6. **Exec stream ignores `stdin`** (and does not validate it); only one-shot honours it (E:606 vs E:350). `timeout_ms` is ignored by every job op except `write` (no job deadline).
7. **One-shot early headers.** A one-shot that runs past one beat answers `200` + leading spaces, so a status after that is not available: the `422` output-cap error arrives as `200 {"error":...}` with no `exit_code` (E:314-344, W:234-247). A REST layer must carry this or accept differing statuses. A `400 stdin` is always real since it returns instantly.
8. **One-shot exit encoding differs from stream:** one-shot `exit_code = 128+S` for a signalled command (E:246-248); stream sends `{"signal":S}` (E:587-593); a job's `list`/`read` carry both `code=128+S` and `signal:S`.
9. **Spawn failure shape differs by mode:** one-shot `200`+`exit_code 127/126` + stderr text (E:366-374); stream `stderr` frame + `exit_code` frame (E:607-620); **job start `500 {"error":"execd: ..."}`** with no job (J:2163-2170).
10. **Job `read` of a missing job is `200 state:"gone"`, not 404** (A:101, J:1464); `attach`, `write`, `resize`, `keep`, `seen` are `404 no such job`; `signal`, `kill`, `wipe`, `remove` never 404 (unknown ids silently skipped).
11. **`attach` mismatched `mark` is indistinguishable from a missing job** (`404 no such job`) (J:1436-1438). Spec says the same, but the removed/reaped case collapses into it too (J:1422).
12. **`attach` accepts `offset` > `end`** and echoes `from = offset`; no output is ever sent (the stream waits for the end then sends the final frame) (K:2226-2239, K:2460-2487).
13. **`read` `max` defaults to 0** (empty data, status only) and is not capped server-side; with `max` huge a read returns whatever 8 MiB is retained as base64 in one body (J:1470, execd-ring:57-75). `offset` in a `read` answer is the _clamped_ start, not the requested one.
14. **`state:"lost"` documented, never produced** (K:421-425); only `running`, `exited`, `ended` (+ `gone` on read of a missing job). A tombstoned/recovered job is `ended`. `kill`/`wipe` survivors rows include `id` for wipe too (SPEC shows `{"pids"}` only, J:1535).
15. **Undocumented members:** `list` rows carry `fenced`; start answers carry `fenced`; both frames/rows are fine to ignore (A:57-58, J:2423).
16. **Idempotency digest omits `pty` and `label`** (J:2297-2330): a replay with a different pty size returns the original terminal silently. `scope` is not in the digest but is part of the key lookup.
17. **`kill` + `remove` removes ended and group-empty jobs; `wipe` ignores `ids` and `remove`** (J:1515, J:1538).
18. **`env` is validated only for `start` and exec**; a malformed `env` on `read`/`list`/... is ignored with `200` (H:698, H:232-236). `EXECD_` prefix is checked case-sensitively (`execd_x` allowed).
19. **Auth ordering oddities:** `405` for non-POST is returned before auth (unauthenticated users learn the method rule); the overload `503` and the retiring `503` precede auth and body parse (H:438, H:637-640, H:683). With a route hook + filter, selected paths of _any_ method get `401` before `405` (H:412-417, L:331-332).
20. **Admission counts unauthenticated requests** against `max_in_flight` (the guard is taken before `route`'s auth check) (H:430-441, H:640): unauthenticated floods can cause `503` for legitimate callers.
21. **Any path is an exec endpoint.** `POST /anything/at/all` runs; `//livez` and `/livez/` are not health (H:632). A REST API sharing the listener needs the route hook or a routing change, otherwise new paths would be treated as exec POSTs (H:637-726).
22. **`write` with no `timeout_ms` blocks unbounded on a job that does not read** (only job end/removal/disconnect releases it), and no heartbeat or early header protects it from a 295 s gateway cut (J:1176-1178, J:1249-1254). Same for `kill` with big `grace_ms`.
23. **Early `400`/`413` in `write` before lookup:** `data` size/base64 errors surface even for a nonexistent job (J:1368-1386 precede J:1140).
24. **`resize` validates `cols`/`rows` before job lookup** (`400` precedes `404`) and `keep` validates `notify` before lookup (J:1715-1724, J:1752-1764).
25. **Heartbeat header parsing:** value is trimmed and parsed as `i64` (`+5` parses on Rust; `5.0`, `5s`, empty -> default). Accepting/ignoring is silent, never a `400` (H:172-175).
26. **Exec stream with an un-waitable child** ends the body with **no final frame** (`Cut::Gone`) and kills the group (E:738-741), contrary to "exactly one final frame".
27. **`Content-Length` that does not parse** is treated as undeclared (limit still enforced by the reader) (H:645-649).
28. **Job output frames are up to 64 KiB, exec-stream frames up to 16 KiB** (F:8, F:16, J:3430, E:556); both within the spec's 64 KiB ceiling.
29. **Request/response log lines record only the command basename** (H:244-267); never relevant to parity but explains why `command` is logged for job ops.
