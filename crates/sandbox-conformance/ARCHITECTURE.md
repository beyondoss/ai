# beyond-sandbox-conformance

The proof for the sandbox clients: every client's driver, run against every backend, over the shared scenarios in
`sdk/conformance/scenarios`. `publish = false`; nothing ships from here.

```text
drivers (processes)  x  backends (exec endpoints)  x  scenarios (JSON)  ->  one cell per driver__backend
```

One evaluator serves two callers. The library (`sandbox_conformance`) replays scenarios through a `Link`, anything that answers
one request with one response. The `sandbox-matrix` binary reaches a driver over its stdin and stdout; the agent's reference
test (`crates/agent/tests/sdk_conformance.rs`) reaches the in-process reference driver. There is no second copy of the matchers,
`requires`, `poll`, `$repeat`, derived views or strict `xfail`.

## Modules

| file                                                    | what it is                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `lib.rs`; `bin/sandbox-matrix.rs`                       | The library root; the CLI (`--driver NAME=CMD`, `--registry`, `--backend`, `--filter`, `--report`, `--verbose`). Exit 1 on any `fail`, 2 on a usage error.                                                                                                                                                                                                                                                                                                                                                      |
| `eval.rs`                                               | Pure functions of the scenario language: `${var}` substitution, `$repeat`, `_utf8` / `_len` / `_sha256` views, matchers.                                                                                                                                                                                                                                                                                                                                                                                        |
| `run.rs`                                                | `Backend` (a connected driver plus what its probes found), `run_scenario`, the five outcomes, `Tally`. No I/O of its own beyond `Link` / `Connector`.                                                                                                                                                                                                                                                                                                                                                           |
| `relay.rs`                                              | Relay scenarios (steps with `via`): which driver a step goes to, and one run of every relay scenario for a pair A, B on the same sandbox.                                                                                                                                                                                                                                                                                                                                                                       |
| `link.rs`                                               | `ProcessLink`: `sh -c "exec CMD"` with the `CONFORMANCE_*` environment, one request in flight, a named call timeout, stderr kept for the death note.                                                                                                                                                                                                                                                                                                                                                            |
| `backends.rs`                                           | Starts a backend and returns a `Started` (URL, bearer, work directory, extra variables, a guard that stops it).                                                                                                                                                                                                                                                                                                                                                                                                 |
| `edge.rs`                                               | The proxy a scenario's `connect.edge` puts in front of a backend: short-lived bearers, a slow first byte, error statuses, dropped, cut or malformed answers, an error fault that clears itself after `for_ms`, and the counters an `edge` step reads (DRIVER.md, Edge). Bounded: 64 KiB head, 64 MiB body, stops with its scenario.                                                                                                                                                                             |
| `reaper.rs`                                             | Every child is its own process group, killed on drop; a registry file plus one watchdog kill the groups and remove the containers when the harness dies by SIGKILL.                                                                                                                                                                                                                                                                                                                                             |
| `beyond.rs`                                             | The opt-in `beyond` backend: an existing Beyond sandbox behind the Beyond edge; `BEYOND_EXEC_URL` plus a token command whose stdout is the `bagt_v1` bearer. Owns nothing, so nothing to delete.                                                                                                                                                                                                                                                                                                                |
| `e2b.rs`                                                | The opt-in `e2b` backend: one E2B VM with a hard create-time timeout, execd from the GitHub release (sha256-checked), deleted on drop and by the watchdog.                                                                                                                                                                                                                                                                                                                                                      |
| `restsuite.rs`; `bin/rest-e2b.rs`; `bin/rest-report.rs` | Not a conformance backend: runs execd's own `cargo test` suites inside E2B VMs from a pre-built template (`template`, `run`, `kill`). Reuses `e2b.rs`'s client (`create_vm`, `Vm::run_for`, `Vm::upload`, the reaper registry); one VM per suite, at most 4 at once, 25 minutes each, listed after the run to verify none is left. See `crates/execd/e2b/README.md`. `bin/rest-report.rs` turns a Fargate run's libtest logs (`crates/execd/fargate/run.sh`) into the same report.                              |
| `matrix.rs`                                             | The plan: one unit per backend and driver, each on its own sandbox (the driver's cell, then every relay pair it leads), units in parallel. A sandbox that does not start, or a driver that does not answer, fails every cell and pair it was part of. `e2b` and `beyond` are one sandbox and one unit; the registry. A driver's `build` runs under the host build lock (`$BEYOND_BUILD_LOCK`, default `~/.cache/beyond-locks/rust-build.lock`) via `flock -o` when its directory exists and `flock` is on PATH. |
| `report.rs`                                             | The table and the JSON cell.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `src/trees.rs`                                          | The local trees of the bulk-copy ops: build one from a request, list one, and the sentinel layout that fails an op whose extraction escaped its directory. Shared by the Rust and MCP drivers.                                                                                                                                                                                                                                                                                                                  |
| `bin/sandbox-driver-rust.rs`                            | The Rust client's driver. Includes `crates/sandbox/tests/sdk_conformance/driver.rs` by path.                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `bin/sandbox-driver-broken.rs`                          | Wraps a driver and corrupts one op's answer. `tests/selftest.rs` proves the harness fails exactly the checks that use that op.                                                                                                                                                                                                                                                                                                                                                                                  |

## Differential testing

`tests/differential.rs` (`mise run test:differential`) is the randomized counterpart of the shared scenarios. Hegel
generates a sequence of operations (`write`, guarded `write_if_unchanged`, `read`, `stat`, `list`, `search`, `mkdir`, raw
`exec` and `exec_stream`, and changes made behind the client's back through `exec`: write, mkdir, symlink, chmod, remove)
over a small tree, using the name, content and query generators of the `ShellFs` property test. Every sequence runs in
lockstep through every driver in `drivers.toml`, each in its own fresh root on one backend, and each answer is checked
two ways:

1. against the other drivers', byte for byte after the normalisations listed in `tests/differential/norm.rs` (request ids, error
   `detail`, the root path, mtimes, directory sizes, listing order, the text of a search `note`), each of which the spec lets differ. One rule depends on the driver: the MCP driver runs `exec` through `sh -c`, so when its `exec` answer is exit 126 or 127 the step compares every driver's stderr by the reason it names (`not found` or `Permission denied`: `sh: 1: exec: x: not found` against `execd: x: command not found`); the statuses agree and stay strict, with `stdout` and every other op still byte for byte (an MCP `exec_stream` is a job, so its not-started answer, exit 126 or 127 or a refused start, compares every driver's `exec_stream` by that class alone);
2. on the local backends, against the filesystem: `std::fs` snapshots and the brute-force search of the property test
   (`oracle.rs`, which includes `truth.rs` and `search_truth.rs` from `crates/agent/tests/shellfs_props_env`). Writes must change only
   their target, failed operations nothing, reads must equal the file's bytes, listings the directory's entries.

An op is compared across the drivers whose `hello` lists it. A driver without it (the MCP driver has no `write_if_unchanged`; the TypeScript driver no `search`, see `driver-files.ts`) is not asked, is never a divergence, and does not make the others skip the op. When the others applied a `write_if_unchanged`, the driver without it is brought level with a plain `write` of the same bytes, so its tree stays the same.

A sequence ends with a read-back of every path it named, so the final tree is compared too. On the container backends there
is no host filesystem to read, so only (1) applies. Hegel shrinks a difference to a minimal sequence and the test prints it,
and writes it to `target/differential/<backend>.json`, as a scenario file.

A defect the run finds is tolerated by id so one cannot hide the rest (an entry in `known.rs` or `oracle.rs`, a
scenario in `differential-found.json` or `files.json` with an `xfail` for the drivers that fail it); the fix deletes
the entry and the mark. None is open.

| variable                                                                                             | what                                                                                            |
| ---------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| `DIFFERENTIAL_CASES`, `DIFFERENTIAL_SEED`, `DIFFERENTIAL_STEPS`                                      | cases per backend, Hegel's seed, operations per sequence                                        |
| `DIFFERENTIAL_BACKENDS`, `DIFFERENTIAL_DRIVERS`                                                      | comma-separated names to run                                                                    |
| `DIFFERENTIAL_SHRINK=0`, `DIFFERENTIAL_NO_KNOWN=1`, `DIFFERENTIAL_BUILD=1`, `DIFFERENTIAL_VERBOSE=1` | no shrinking; report the tolerated defects too; build the registry; print each tolerated defect |

CI runs fixed seeds and case counts. Not covered: jobs (their timing is not deterministic across drivers) and the fault, read-only
and tiny-disk backends.

## Process accounting

Every process the harness starts (drivers, a local `execd`) is its own process-group leader and held by a `reaper::Leader`:
dropping it kills the group. Leaders and containers are also written to a registry file watched by one watchdog process
that, once the harness is gone (SIGKILL included), kills the registered groups and removes the registered containers. The
differential test aborts after `DIFFERENTIAL_DEADLINE_SECS` (1800), counted from its own start, and leaves the same cleanup to
the watchdog. Killing the test binary mid-run with SIGKILL left no `execd`, driver or container behind (29 processes and 2
containers before, none after).

## Outcomes

A check is `pass`, `fail`, `known defect` (an `xfail` for this driver, which failed as marked), `unsupported` (the driver's
`hello` lacks an op the check uses: a missing op in `setup`, or in a step that `save`s a value, makes the whole
scenario unsupported; otherwise only the steps that use it; or a scenario whose `requires.features` the driver's `hello.features` lacks, whole, with the driver's `hello.missing` reason) or `skipped` (planned, or `requires` unmet). Only `pass` is a pass. An `xfail` that
passes is a `fail`, so a mark cannot outlive the defect. The `xfail` driver name is the `driver` the driver's `hello` reports.
A driver that cannot be started, or answers nothing to `hello`, fails its cell with one `driver/hello` check.

## Backends

A backend is a URL plus how to start and stop it. `Started` holds the guard; dropping it stops the backend.

| name                               | what                                                                                      |
| ---------------------------------- | ----------------------------------------------------------------------------------------- |
| `local` (group)                    | the `execd` binary on loopback, temp root: plain, with a bearer, and the forced profiles  |
| `local-grep`, `local-busybox-grep` | `CONFORMANCE_CAPS` forces the POSIX grep rung, the busybox rung                           |
| `alpine`                           | static `execd` in Alpine: real busybox tools                                              |
| `debian-runas`                     | static `execd` in Debian with `EXECD_RUN_AS=sandbox`                                      |
| `readonly`                         | Debian, run-as: `${RO}` a read-only mount, `${LOCKED}` a directory the user may not write |
| `tinydisk`                         | Debian, run-as: `${TINY}` a 1 MiB tmpfs that fills                                        |
| `e2b` (opt-in)                     | the released `execd` in a real E2B microVM, over E2B's port forwarding and TLS            |
| `beyond` (opt-in)                  | Beyond's `sandbox-exec` in a real sandbox, through the Beyond edge with a `bagt_v1` token |

The container backends mount a static (musl) `execd` read-only into the image, so no image is built; the only network use is
pulling `alpine:3.20` and `debian:12-slim`. Each container is named after the process and removed on drop. Readiness is
execd's own `listening` line in `docker logs`, never a port probe (docker-proxy accepts before execd listens).

`e2b` (`e2b.rs`) is never in a group or a glob: `--backend e2b` by exact name, and only with `E2B_API_KEY` set (`expand` refuses
otherwise). It creates one VM with a hard auto-kill (`LIFETIME_SECS`, 25 minutes, set at create time and set again from now before every cell and relay pair through the sandbox timeout endpoint), so a full run is one invocation however long it takes; each cell is bounded by `CELL_SECS` and fails with a `backend/lease` message if it outlives its lease, never on a dead VM. It installs `execd` with the
release's own `install-execd.sh` (`E2B_EXECD_VERSION`, default `v0.1.16`; the script checks the tarball's sha256, and the
installed binary's is printed; `E2B_EXECD_BIN=/path/to/execd`, a static build, is uploaded through envd's files endpoint instead, to prove unreleased endpoint code), runs it as root with `EXECD_RUN_AS=user`, `EXECD_STATE_DIR` (a tmpfs jobs ledger) and a random bearer, writes `execd-restart` (a root-only script behind the `EXECD_RESTART` variable: it SIGHUPs execd and starts the next one on the same ledger), and waits for the public URL
`https://8081-<id>.e2b.app/exec` to answer 401. A `restart_execd` or `crash_execd` host step waits for the same answer at the public URL before it returns (90 s), and fails with execd's logs and the VM's listening sockets if it never comes: a client waits out a `502` for as long as it lasts, so an execd the front does not see again must end the step, never reach a client. The VM is created and driven with `curl`, the key handed over as a config on stdin so
it is never in a process listing. The guard deletes the VM on drop; its id is also on the reaper registry (`e <id>`), so the
watchdog deletes it through the API if the harness is killed. `mise run test:clients:e2b` runs it; the differential test runs
against it only with `DIFFERENTIAL_BACKENDS=e2b`. execd is launched as Beyond deploys it: `EXECD_STATE_DIR=/run/execd-state` (tmpfs, the ledger) and `EXECD_JOBS_DIR=/var/tmp` (disk), defined as `${SPOOL_STATE}` and `${SPOOL_JOBS}` for the `spool` suite.

`beyond` (`beyond.rs`) is likewise only ever named: `--backend beyond`, and only with `BEYOND_EXEC_URL` and `BEYOND_EXEC_TOKEN_CMD` set
(`expand` refuses otherwise). The harness does not create the sandbox: the operator makes one (`POST /sandboxes`, then
`POST /sandboxes/{id}/exec-token`) and hands over the `exec_url` and a command that mints tokens. Because the sandbox outlives a run,
every scenario wipes its job scope and the `-other` and `-third` scopes it derives, and its root directory, both before it starts and
after it ends. `mise run test:clients:beyond` runs it. Against current Beyond main, the full matrix passes for all five drivers and
every relay pair. The edge streams request bodies; it buffers and caps them only for namespaces with a middleware, and its WAF
inspects only a 16 KiB prefix (beyondoss/beyond#563, #564).

A local backend's execd is a process the harness owns, so it offers the `host` steps (DRIVER.md, Host steps): `restart_execd`
(SIGHUP, execd's restart; then start another on the same port, root, job and state directories) and `kill_keepers` (SIGKILL the terminal keepers
whose spool is under the backend's own job directory, `EXECD_JOBS_DIR`; each local backend now has its own job and state, `EXECD_STATE_DIR`, directories). A
backend that cannot do an action a scenario `requires.host`s reports that scenario unsupported. The container backends and `beyond` offer none: nothing supervises the endpoint's process there. `e2b` offers the three on its shared VM, which signals execd as root and starts a new one.

`e2b` can also start a sandbox of its own for one scenario (`connect.sandbox: "own"`, `Started::own`): a throwaway VM with a fresh driver connected to it, which the scenario may delete with `delete_sandbox` (the backend's own delete) to see how a handle ends when its sandbox is gone (`jobs.sandbox-gone-ends-the-handle`). The shared VM is every driver's, so a scenario never deletes it; the own VM is deleted when the scenario ends, whatever its outcome (its guard, and the reaper).

A backend's extra directories are variables (`${RO}`, `${LOCKED}`, `${TINY}`) that a scenario names in `requires.vars`; the
`environments` suite is skipped, visibly, everywhere else.

## Bounds

| what                                | bound                                             | freed by                                |
| ----------------------------------- | ------------------------------------------------- | --------------------------------------- |
| one driver request                  | `CALL_TIMEOUT` (300 s), then the driver is killed | the call returning, or the driver dying |
| a dead driver's stderr in a failure | the last 2000 bytes                               | the failure line                        |
| sandboxes running at once           | `--parallel` (16)                                 | the unit's task ending                  |
| a started endpoint's time to listen | `READY_WITHIN` (60 s)                             | readiness                               |

## Adding a live backend

A live backend (a VM, a vendor sandbox; `e2b.rs` is the example) is a function returning `Started` from a URL and a bearer in the environment, with a
work directory the sandbox user may write; the guard is whatever stops it. Register its name in `backends::start`.
