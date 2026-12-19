# execd's tests inside E2B

execd ships on AWS Fargate and E2B, whose kernels (6.1.188, 6.1.158) lack things the dev host has (no `children` files;
see ARCHITECTURE.md). `mise run test:rest:e2b` runs execd's own test binaries inside real E2B VMs: a provider proof
and a build/test runner with no cold start. Opt-in and billed; `E2B_API_KEY` is read from `.env` into that command only
(never printed, never in the template or a VM).

```sh
mise run test:rest:e2b-template                 # once per pinned commit (about 5 min at 2 vCPU)
mise run test:rest:e2b                          # rest_exec rest_common endpoint shutdown_count
SUITES='rest_files rest_jobs_io' E2B_HOST_LOG=host.log mise run test:rest:e2b -- --skip slow
target/debug/rest-e2b kill                      # delete any VM this tool left
```

## What it is

- **Template** `execd-rest-c<N>` (N vCPUs, 2 GiB each, at most 8 GiB: the team's limit). Built by `rest-e2b template` through
  E2B's template API (`/v3/templates`, then `/v2/templates/{id}/builds/{id}` with steps; the steps are in
  `crates/sandbox-conformance/src/restsuite.rs::build_template`, the one source: there is no Dockerfile to drift from them).
  `rust:<crates/job-client-ffi/toolchain>-bookworm`, plus `sudo`, `rg`, `procps`, `iproute2`; the tree at the pinned commit in
  `/work/ai` (`/work/pin`); `/work/env.sh`; then `cargo test -p beyond-execd --no-run` once, so the dependencies and every test
  binary are in `/work/target`. The VM's user is `user`, with passwordless `sudo`, so the root legs run (`sudo -n`).
- **A run** (`rest-e2b run`): one VM per `--suite`, at most 4 at once (`--parallel`), each created with a 25 minute lifetime
  (the cap is 30). The worktree is synced as what differs from the pin (`git diff <pin>` plus untracked files, one tar,
  extracted with fresh mtimes so cargo rebuilds exactly that), then `cargo test -p beyond-execd --test <suite> -- --show-output`
  runs in the warm target dir. Output streams back (compile lines hidden unless `--verbose`).
- **Report**: `target/rest-e2b/<suite>.json` and `report.md`: timings, then every test as `ok`, `FAILED`, `ignored` or
  `skipped` (it passed by printing `SKIPPED:`; the line is the why), with the why of a failure, and the host's result beside
  it when `--host-log` (a `cargo test ... --show-output` log from another host) is given. A test red on E2B and green on the
  host is marked `FINDING`. Exit 1 on any failure or infrastructure error.
- **Teardown**: each VM is deleted when its suite ends, on error, on SIGINT and SIGTERM, and by the reaper's watchdog on
  SIGKILL (`reaper.rs`). After the run the API's list of running sandboxes is read and the run fails if any carries its run
  id. A run first deletes VMs left by runs whose process is gone (never a live sibling's). Verified 2026-12-18: normal end,
  SIGINT, SIGTERM, SIGKILL and an infrastructure error each left 0 VMs.

## Sizing (2026-12-18, rest_exec, a one-file change in `crates/execd/src/lib.rs`)

| vCPU | template build | VM start | sync  | incremental build | tests |
| ---- | -------------- | -------- | ----- | ----------------- | ----- |
| 2    | 274 s          | 1.0 s    | 0.4 s | 34 s              | 9.0 s |
| 4    | 193 s          | 1.1 s    | 0.4 s | 36 s              | 8.6 s |
| 8    | 195 s          | 0.9 s    | 0.5 s | 45 s              | 9.2 s |

The incremental build does not scale with vCPUs: it is one `rustc` and one link, and in a fresh VM the first touch of
the snapshot's disk dominates (a second no-op build in the same VM takes 0.3 s; the first took 19 s after a comment-only
change). So 2 vCPUs give the same wall time at half the price: the default. The template build is the only step that
gains from more.

Memory is the exception: `job_model` (the Stateright model of the jobs kernel) outgrows the c2 template's 4 GiB since
the stop-owed bit (S1) doubled its states, and the VM kills it (SIGKILL). The report shows that as a FAILED row, never a
pass. Run it on the pooled AWS builder (16 GiB; it passes there).

## Against the pooled AWS builder (the same four suites, 2026-12-18)

|                              | E2B (4 VMs in parallel, 2 vCPU each)                             | pooled AWS builder (c8i.2xlarge, warm, suites in series)      |
| ---------------------------- | ---------------------------------------------------------------- | ------------------------------------------------------------- |
| nothing changed              | 35 s wall (VM 1.4 s, sync 0.9 s, build 12 s, longest suite 19 s) | 73 s wall (lease and sync 11 s, build 5 s, tests about 29 s)  |
| one-file change, `rest_exec` | 30 to 46 s                                                       | 35 s (build 1 s)                                              |
| cold template or builder     | 293 s template build (once per pin)                              | first run of a worktree: a throwaway builder, 62 s test build |

The pool wins a one-file edit (its disk is warm); E2B wins parallel runs (a VM per suite, 1.4 s to start) and is the only
place the tests meet E2B's kernel. Results agree: `rest_common` has the same four red tests on both (`openapi_json_lists_every_route_in_the_design`,
`errors_from_every_area_have_the_one_shape`, `every_v1_route_without_or_with_a_wrong_bearer_is_401_and_has_no_effect`,
`the_same_rest_call_answers_alike_over_http1_and_h2c`: REST routes not implemented yet); `rest_exec` (21), `endpoint` (16)
and `shutdown_count` (1) are green on both. No test is green on the host and red on E2B.
