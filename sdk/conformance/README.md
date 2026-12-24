# Sandbox client conformance

One specification, one set of scenarios, and a reference check, for the family of
clients that drive a sandbox over the exec protocol: the Rust crate
`beyond-sandbox`, the MCP server `sandbox-mcp`, `@beyond.dev/execd` (TypeScript)
and `beyond-sandbox` (Python). They must behave identically.

| file                                     | what it is                                                                                                                                                           |
| ---------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [FILES-OVER-EXEC.md](FILES-OVER-EXEC.md) | the normative spec of the three layers and of every helper (stat, read, write, search, jobs)                                                                         |
| [DRIVER.md](DRIVER.md)                   | the driver protocol, the error vocabulary, and the scenario format                                                                                                   |
| [scenarios/](scenarios)                  | the shared scenario files: `exec`, `exec-bytes`, `stream`, `jobs`, `job-handle`, `files`, `errors`, `helpers`, `bulk`, `environments`, `relay`, `differential-found` |
| [drivers.toml](drivers.toml)             | the registry of drivers that `mise run test:clients` runs                                                                                                            |

## How the suite composes

```text
clients (drivers)  x  backends (exec endpoints)  x  scenarios
```

A harness starts a driver for each client, points it at each backend with
environment variables, and replays every scenario step as a JSON line. Each
check is `pass`, `fail`, `skip` (planned, or the backend lacks something the
scenario `requires`), `unsupported` (the driver lacks the op) or `known defect`.
Skipped and unsupported checks are printed and never counted as passes.
A scenario that needs a `requires.features` name (`frames`, `unbounded_stream`, `exit_signal`) is unsupported for a driver whose `hello` lacks it; jobs report a signal death as `signal` beside `code` 128 + S (`jobs.signal.*`).

`relay` runs two clients on one sandbox, every ordered pair of drivers (DRIVER.md, Relay):
one writes, starts or changes something and the other must see it exactly.

`differential-found` holds what randomized differential testing found (`mise run test:differential`): Hegel
generates operation sequences, each is run through every driver on its own fresh root and the answers are compared
with each other and, on the local backends, with the filesystem itself. Each divergence it finds is shrunk and added
here as a scenario, `xfail` for the clients that fail it.

The three layers are tested separately: `exec`, `exec-bytes`, `stream` and `jobs` are the
transport, `files` the helpers, `helpers` is code a user wrote on the raw exec
calls alone, which every client must be able to run. `bulk` is the tar helpers (`upload`, `download`) and the
hostile-archive cases of the local extractor (`extract`); `sdk/conformance/tools/gen_bulk.py` generates it.

## The reference check

`cargo nextest run -p beyond-sandbox -E 'binary(sdk_conformance)'`
replays every scenario through the agent's own `ShellFs` and `HttpExecRunner`
against a loopback `execd`, in several backend profiles (plain, bearer, forced `grep` and
busybox-grep rungs, and a transport that is only `sh`). It proves the scenarios say what the
implementation the spec was read from does today. Known defects of that
implementation are marked `xfail` and listed in FILES-OVER-EXEC.md; they must
fail there and pass everywhere else.

## The matrix

`mise run test:clients` builds every driver in [drivers.toml](drivers.toml) and runs it against every backend with
`sandbox-matrix` ([crates/sandbox-conformance](../../crates/sandbox-conformance/ARCHITECTURE.md)): `local` (execd on loopback,
with the forced `grep` and busybox rungs), `alpine` (real busybox), `debian-runas` (`EXECD_RUN_AS`), `readonly`
and `tinydisk`. The container backends need docker. It prints a table
(pass / fail / known defect / unsupported / skipped per `driver__backend`) and writes `target/sandbox-matrix/report.json`;
a `fail`, including an `xfail` that passes, exits non-zero. `BACKENDS="local alpine" mise run test:clients` picks backends;
extra arguments reach `sandbox-matrix` (`--filter 'files.*'`, `--verbose` to list every skip with its reason).

`E2B_API_KEY=... mise run test:clients:e2b` runs every driver, and every relay pair, against a real E2B VM running the released
`execd` (installed by `install-execd.sh`), over the internet. It is opt-in and billed (one VM, about $0.10/hour, deleted at the end
and by a 25 minute auto-kill); it is not part of `test:clients` or of PR CI.

`BEYOND_EXEC_URL=... BEYOND_EXEC_TOKEN_CMD=... mise run test:clients:beyond` runs the same against an existing Beyond sandbox, through
the Beyond edge: `BEYOND_EXEC_URL` is the `exec_url` of `POST /sandboxes/{id}/exec-token`, `BEYOND_EXEC_TOKEN_CMD` a shell command
that prints a fresh `bagt_v1` token (the harness runs it once per start; the TS and Python clients also take a token function
and call it again on a 401). `BEYOND_EXEC_WORK` is a directory the sandbox user may write (default `/home/user/work`), and
`EXECD_BIN` is a local `execd` that `extract` serves archives with. It is opt-in, owns no sandbox (it creates and deletes
nothing), and is not part of `test:clients` or of PR CI.

CI runs the matrix on a PR that touches `sdk/`, `crates/sandbox*`, `crates/execd` or the agent's exec endpoint and file helpers.

## Adding a client

Write a driver: a process that reads the requests of [DRIVER.md](DRIVER.md) on
stdin and answers on stdout, built on your client's public exec call and helpers
only. Answer `unsupported` for ops you do not have yet. Register it with one
entry in [drivers.toml](drivers.toml) (`name`, an optional `build`, and the `run`
command), and run `mise run test:clients`; fix what fails, and do not edit a
scenario to make a client pass: a scenario is wrong only if the reference check
says so.

The TypeScript client's file calls differ from the shared contract on purpose (its `write` makes parents, for one).
Its driver alone bridges that, in `sdk/ts/sandbox/src/driver-files.ts`, which lists each difference.

## Adding a backend

A backend is a URL (and a bearer, if it has one) of an exec endpoint, and a
directory in the sandbox the harness may use. Start `execd` anywhere (see
`crates/execd/README.md`) or point at any endpoint that speaks the protocol. Scenarios that
need a capability the backend lacks are skipped, visibly. To add one to the
matrix, add a name to `backends::start` in `crates/sandbox-conformance` that
returns the URL, the bearer and the directory, and a guard that stops it; a live
backend takes its URL and bearer from the environment.

## Not covered

A client-side request deadline (`timeout`) needs an endpoint that never answers
and a 30 second grace; no scenario waits for it.
