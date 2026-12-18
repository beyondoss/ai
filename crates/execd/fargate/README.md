# execd's tests inside AWS Fargate

execd ships on AWS Fargate (kernel 6.1.19x, no `children` files, no CAP_SYS_ADMIN for root). `mise run test:rest:fargate`
runs execd's own test binaries inside real Fargate tasks: the twin of `mise run test:rest:e2b` (`../e2b/README.md`), and
the only place the tests meet Fargate's kernel and capability set. Opt-in and billed (about 6 tasks of 2 vCPU for two
minutes on Spot: cents). AWS credentials stay on this host.

```sh
mise run test:rest:fargate                              # rest_exec rest_jobs_lifecycle rest_jobs_io rest_common endpoint conformance
SUITES='rest_files' mise run test:rest:fargate -- --skip slow
crates/execd/fargate/run.sh kill all                    # remove whatever a SIGKILLed run left (idempotent)
```

## What it does (`run.sh`)

1. Builds the test binaries static (`x86_64-unknown-linux-musl`, `musl-gcc`) and execd beside them. Every test has execd's
   path compiled in (`CARGO_BIN_EXE_execd`), so the image holds execd at the same path. `BUILD_WRAP=<cmd>` prefixes the cargo calls.
2. Makes a throwaway stack in us-west-2, every piece named `beyond-execd-rest-<id>` and tagged `beyond-execd-rest=<id>`:
   a VPC with one public subnet and a security group with no ingress, an ECS cluster, a one-day log group, an ECR repository,
   and an execution role (`AmazonECSTaskExecutionRolePolicy`: pull the image, write logs). **No task role, no credential in
   the image, the task definition or the logs.** The ECR login token goes from the CLI to docker's stdin.
3. Builds `debian:bookworm-slim` + `sudo procps iproute2 ripgrep` + the binaries, user `user` with passwordless sudo (the E2B
   template's shape, so root legs run through `sudo -n` as everywhere else), pushes it, runs **one Fargate Spot task per
   suite** (`FARGATE_CAPACITY=FARGATE` for on-demand). Spot capacity refused is a visible failure, never a silent fallback.
4. `suite.sh` (the entrypoint) prints a banner (kernel, user, whether `sudo -n` gives root, root's capabilities, whether root
   can make a cgroup, whether `unshare` works), then `<suite> --show-output`. The wait ends when every task is STOPPED
   (30 minute cap; each task cuts itself at 25).
5. Reads each task's log back from CloudWatch to `target/rest-fargate/<suite>.log`, runs this host's copy of the **same
   binaries** into `host.log`, and `rest-report` writes `<suite>.json` and `report.md` (every test `ok`/`FAILED`/`skipped`
   with the why, and the host's result beside it; a test red on Fargate and green on the host is a `FINDING`).
   Exit 1 on a FINDING, an infrastructure error (no exit marker in a log) or a refused task.

## Teardown

`trap` on EXIT, SIGINT and SIGTERM stops the tasks and deletes the cluster, log group, repository, role, task definitions,
and the VPC with its subnet, route table, internet gateway and security group (retrying while a stopped task's network
interface goes away), then **verifies each is gone** and fails the run (exit 3, and the id to pass to `kill`) if not.
`run.sh kill all` finds every run's leftovers by name prefix and tag. Verified 2026-12-18: normal end, SIGTERM during the
tasks, and a refused task (bad capacity provider) each left nothing; `kill all` after each found nothing. SIGKILL cannot be
trapped: run `kill all`. A task cannot outlive its own 25 minute `timeout`.

## Root on Fargate

Root is available (`sudo -n` gives uid 0) but with Fargate's default capability set: **no CAP_SYS_ADMIN**, so `unshare
--pid --mount-proc` (and anything that needs a mount or PID namespace) fails with EPERM. The root legs that run execd under
an `unshare` wrapper, and the tests that mount a tmpfs, therefore fail there. No test skips; each fails with a message naming what it
needs. The list below is by design, one test per line (`target/rest-fargate/report.md` shows them red). `/sys/fs/cgroup` is a
tmpfs-backed view the banner probes (`root can mkdir under it`).

Fails on Fargate by design: needs CAP_SYS_ADMIN (`unshare -m` / `mount`):

- `rest_jobs_lifecycle::stop_reports_the_survivors_it_could_not_kill`
- `rest_jobs_lifecycle::delete_honours_grace_ms_and_a_job_that_will_not_die_is_409_survivors_and_stays`
- `rest_jobs_lifecycle::wipe_reports_survivors_and_keeps_the_job_that_will_not_die`
- `job_fence::on_a_read_only_cgroupfs_a_job_is_unfenced_and_keeps_the_group_and_mark_rule`
- `job_escape::a_job_is_not_ended_while_its_double_forked_daemon_runs_unfenced`
- `job_escape::a_job_is_not_ended_while_a_grandchild_outlives_its_parent_unfenced`
- `job_escape::a_quiet_end_is_decided_by_the_child_list_and_a_busy_one_by_the_scan`
- `job_escape::a_marked_process_that_is_no_descendant_does_not_hold_the_job_open`
- `faults::a_full_jobs_disk_costs_the_output_and_nothing_else`
