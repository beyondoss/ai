# beyond-execd-sim-run

The director of execd's simulator ([design](../execd/docs/SIMULATION.md)): the one part that touches
the world. It runs a plan of [`beyond-execd-sim`](../execd-sim) against a real execd, writes the
history, and judges it.

```sh
cargo build -p beyond-execd -p beyond-execd-sim-run
sudo target/debug/execd-sim sweep            # as root, so that jobs are fenced by cgroups
sudo target/debug/execd-sim run --seed 1 --count 1000
target/debug/execd-sim replay sim-failures/<name>/plan.json --times 20
```

`reach` says which operation reaches which point; `sweep [--shard i/n]` runs every operation x point x
fault; `run` takes random seeds; `hunt` is the sweep and then seeds until something breaks (the bug
catalogue); `replay`, `judge` and `shrink` work from a written failure. Exit 1: a promise broke. 3:
something was not run or not judged. 4: the director failed.

| Module     | Holds                                                                |
| ---------- | -------------------------------------------------------------------- |
| `director` | One loop that runs a plan: order is caused, never waited for         |
| `serve`    | The points socket, the commands' records, the callbacks              |
| `machine`  | A run's disk, cgroup and witnesses; power loss                       |
| `target`   | How execd is started                                                 |
| `wire`     | One operation as one request, and the answer as the history has it   |
| `http`     | A client that can leave, stall or read slowly                        |
| `job`      | The command a plan runs, which records what it writes before it does |
| `campaign` | Many plans at once: reach, sweep, seeds, hunt, replay                |
| `main`     | The commands                                                         |

`--files`, on `sweep`, `run` and `hunt`, keeps to file operations. The file bugs of the catalogue
that are cargo features of execd, each found by `hunt --files`:

| Feature                      | Bug                                                   | Judged by |
| ---------------------------- | ----------------------------------------------------- | --------- |
| `mut_upload_failed_kept`     | A failed archive apply is run again at the next start | P6        |
| `mut_lock_key_textual`       | Two spellings of one file have two locks              | P5        |
| `mut_upload_crash_forgotten` | A restart does not finish an interrupted apply        | P5        |

## What it cannot do

- **Step the clock.** One process's wall clock cannot be moved without the machine's, so `StepClock` is
  reported as not applied.
- **Fail a point twice.** A fault hits the first arrival at its point, so a bug that needs a later or a
  lasting failure is not found.
- **Say which request is at every point.** execd says a job's mark, a path or a scope, and many points
  say only `execd`. Where more than one request could be there, the history's `Point` has no id and the
  run's notes count the fault as inexact.
- **Run clean.** Runs against execd as it is break promises, most of them after a restart. `hunt` therefore
  replays each finding against an execd without the bug under test.
