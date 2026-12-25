# @beyond.dev/execd: how it is built

For maintainers. Users read [README.md](README.md) and [ADVANCED.md](ADVANCED.md).

## Layers

```text
Sandbox    exec, stream, files, jobs, logs, transport   one object over any transport
Files, Jobs                                             built on the Transport and nothing else
Transport  run, stream, jobs, files                     HttpTransport by default
```

`Files` and `Jobs` never touch anything but the transport, so a caller's helper has the same powers.
`HttpTransport` makes one retry: a request refused with `401`, after asking the token function
again. It never follows a redirect, which would replay the command and the caller's headers
elsewhere.

## Decisions

- **Argv, not a shell string.** `exec("ls", ["-l", path])` passes each argument as it is, so a path
  such as `` `; rm -rf /` `` is one inert argument. One string is convenient until a model-supplied
  path is interpolated.
- **Exec is bytes.** `stdout` and `stderr` are standard base64 on the wire and `Uint8Array` here.
  The file and job helpers decode in one place (`src/bytes.ts`).
- **Files are execd's `/v1` routes.** Only `mkdir` is a command: execd has no route for it.
- **A streamed write is framed** so that it says where it ends: over HTTP/2 `fetch` can deliver a
  body that broke as a whole one.
- **An `execd` from before `/v1` is refused** (`not_offered`) wherever it would do something it was
  not asked: a job start, or a command with `env`. The transport asks once (`GET /v1/jobs`).
- **A request never answered ends.** With no `timeoutMs` the endpoint has 60 s to begin its
  response. A job's start is then sent again with the same key.

## Job client kernel

Every decision about a job's stream (the status table, the offset to reopen at, the wait before a
retry, the silence limit) is the job client kernel's (`crates/job-client`, proven in Verus),
compiled to WASM and inlined in `src/kernel/wasm.ts`. `src/held.ts` does only the I/O the kernel
names. `crates/job-client-ffi/build.sh` rebuilds the WASM; CI fails when the committed bytes are not
what the sources build to.

## Checks

The types of every `/v1` request and answer are generated from execd's OpenAPI document
(`mise run generate:ts-types`). The tests run against a real `execd`; `__tests__/readme.test.ts`
type-checks and runs every block of the README and ADVANCED.md. `dist/driver.mjs` drives the shared
scenarios of [`sdk/conformance`](../../conformance/README.md) (`CONFORMANCE_URL`,
`CONFORMANCE_BEARER`; see [DRIVER.md](../../conformance/DRIVER.md)).

## Develop

```sh
mise run install:ts && mise run build:ts && mise run check:ts && mise run test:ts
```

`test:ts` starts a loopback `execd` (`EXECD_BIN`, else `target/debug/execd`, built with
`cargo build -p beyond-execd` if absent). The build takes the host cargo lock
(`$BEYOND_BUILD_LOCK`, default `~/.cache/beyond-locks/rust-build.lock`, via `flock -o`) when that
directory exists and `flock` is on `PATH`.
