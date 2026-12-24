# Simulating execd

Status: points, the pure half (`crates/execd-sim`) and the director (`crates/execd-sim-run`, for jobs, output and files) are built. This is the reference for how execd is tested against orderings and failures nobody
wrote a test for: what each layer owns, how they fit, and what keeps them honest as execd changes.

## The problem

execd's decisions are pure kernels, proven in Verus. Every serious bug found in December 2026 was in the code around
them: a start dropped between two awaits, a lock held across a disk write, an error answered as success, a recovery
that trusted stale state. The models did not see them, because they assumed that code finishes what it starts.

`tests/jobtable.rs` already drives the real binary with seeded random operations, and missed all of them:

| Why it missed them                                                                       | What this design does                                                                  |
| ---------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| One operation at a time, always waiting for the answer                                   | Several clients, operations overlapping                                                |
| No disconnect inside a request, no disk fault, no restart                                | Failures are steps of the plan, placed at exact moments                                |
| Its oracle knows one right state, so it cannot follow an operation whose answer was lost | The oracle allows every outcome an unanswered operation may have had, and nothing else |
| Nobody measured whether it can find a bug                                                | Known bugs are put back, and it must find them                                         |

## Principles

1. **One rulebook.** What execd promises is written once. Models and simulation judge the same promises by the same names.
2. **Plan, history and oracle are data and pure functions.** Only one part touches the operating system.
3. **Order is caused, never hoped for.** No step waits for a duration; it waits for something to have happened.
4. **Judge by independent witnesses.** The oracle never asks execd whether execd was right.
5. **A clean run proves nothing until the tool has shown it finds bugs.**
6. **Real Linux.** No fake kernel. Several of the bugs _were_ Linux: a reopened stderr truncating its file, a recursive
   delete exhausting a stack, `open` on a FIFO. A fake would contain only what we already knew.

## The layers

```
                   Rulebook (promises P1..Pn, one table)
                    /              |                 \
1. Proof         2. Models      3. Simulation      4. Real guest
Verus, no bound  Stateright     real execd, real   the same plans against
one decision     every order    Linux, seeded      sandbox-exec in a sandbox
                 of a small     plans and faults
                 protocol
```

| Layer        | Answers                                                                          | Cannot see                           |
| ------------ | -------------------------------------------------------------------------------- | ------------------------------------ |
| 1 Proof      | Is this decision right for every input?                                          | Whether anyone carries it out        |
| 2 Models     | Is this protocol right in every order, crashes and failures included?            | What the model leaves out; Linux     |
| 3 Simulation | Does the real program keep its promises when things go wrong together?           | Orders it did not try                |
| 4 Real guest | Does it still, inside a Beyond sandbox: its init, cgroups, memory limits, sleep? | Little new logic; slow, so few plans |

Each layer covers the one before it: a model assumes its kernel, the simulation tests what the models assume.

### What goes where

- A choice made from state: a kernel, proven.
- An order of steps that must survive a crash, a failure or another actor: extract the steps into a kernel, and model it.
- **Locks, threads and I/O: do not model.** There is no decision to share, so the model would be a copy of the code, and
  a copy goes stale without failing. Make the bad state unrepresentable in types, and let the simulation test it.

## The rulebook

One table, `docs/PROMISES.md`. A row has: the promise, what it assumes about the world, who enforces that, how it is
judged, and which models and oracle rules check it. A promise nothing checks is listed as such. The first set:

|     | Promise                                                                                                                                                                                         | Kind       |
| --- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| P1  | A job that runs is supervised: it ends in the table once its processes have                                                                                                                     | after calm |
| P2  | An accepted stop kills, or names the survivors                                                                                                                                                  | after calm |
| P3  | Every output byte served is the byte the job wrote at that offset; anything missing is a declared gap                                                                                           | always     |
| P4  | A keyed start runs at most once, across retries and restarts                                                                                                                                    | always     |
| P5  | A file read returns the latest completed write, or one that overlapped it, by whatever spelling; an older value never returns                                                                   | always     |
| P6  | An operation answered with an error says what it changed, and changes nothing later                                                                                                             | always     |
| P7  | The server answers `/livez` within a bound, whatever one job, client or disk does; with no fault it answers no request with a 5xx, and after calm it takes every request as a fresh server does | always     |
| P8  | Nothing leaks: processes, cgroups, descriptors, threads, files, in-flight counts                                                                                                                | after calm |
| P9  | One scope never sees or touches another's                                                                                                                                                       | always     |
| P10 | A loss is reported to a caller, not only to a log                                                                                                                                               | always     |
| P11 | A success did what was asked, all of it, and nothing else                                                                                                                                       | always     |
| P12 | Among requests that conflict, a later one never holds back an earlier one                                                                                                                       | always     |

**Always** is judged on the whole run. **After calm** is judged once faults have stopped and a stated time has passed. It
is the models' fairness assumption, made concrete: liveness is only promised when the world lets go.

## Models to add

Small, one question each. `KEYED` alone is 6.7 million states, and one attempted split of it was 16 million, past what CI allows.

Built: `tests/persist_model.rs` (what a save, a sync and a restart keep of a job, through failed writes and syncs and
deaths of execd and of the machine; `execd_jobs::persist`), and the upload model in `tests/file_commit_model.rs` (upload,
apply, failure, crash, power loss, recovery and a later write; `file_kernel`).

| Model                         | Question                                                                                          | Needs first              |
| ----------------------------- | ------------------------------------------------------------------------------------------------- | ------------------------ |
| `job_model` `CRASHES`         | execd dies while an owned operation is still finishing; two stops of one job at once (P1, P2, P4) | Nothing                  |
| `file_commit_model`, extended | First come, first served among conflicting paths; a waiter that leaves (P5, P7)                   | In `fix/execd-files`     |
| `keeper_model`, extended      | Two pipes, the job's end against its last byte, the keeper's death (P3)                           | In `fix/execd-job-pipes` |

Not modelled, by the rule above: the output lock and the disk permits.

## The simulation

```
seed ──> Generator ──> Plan ──> Director ──> execd (real, debug build)
                        │          │  ▲          │
                        │          │  └─ points ─┘   "I am here" / "go, wait, fail, die"
                        │          ├──> clients, disk, signals
                        │          └──> witnesses: jobs' own records, /proc, cgroups, disk
                        ▼          ▼
                     Shrinker    History ──> Oracle ──> verdict, by promise
                        ▲                                  │
                        └──────────── failing ─────────────┘
```

| Part          | Pure?                                  | Owns                                                                                              |
| ------------- | -------------------------------------- | ------------------------------------------------------------------------------------------------- |
| **Plan**      | data                                   | A partial order of steps: client operations, faults, crashes, and what each waits for             |
| **Generator** | yes                                    | The sweep, then seed to plan, weighted to what has been tried least                               |
| **Director**  | no                                     | The only part that touches the world. Runs a plan, holds and releases points, writes the history  |
| **History**   | data                                   | One append-only sequence: sent, answered, client left, point reached, fault applied, witness seen |
| **Oracle**    | yes                                    | History to verdict, one function per promise                                                      |
| **Shrinker**  | yes, over a "does it still fail?" call | A failing plan to a small one                                                                     |

Because the plan and the history are data, a failure is a file. It can be replayed, judged again by a better oracle
without rerunning, attached to an issue, and kept as a regression.

### Points: how order is caused

A **point** is a named place in execd where the director may act. `src/fault/table.rs` lists every one, with the
words it obeys. There is one mechanism:

```rust
fault::point(At::EndRelease, Who::Mark(&mark)).await;                       // between two steps
fault::write_all(At::JournalAppend, who, &buf, |b| file.write_all(b))?;     // around an effect
```

A point reports that it was reached and by whom, over the director's Unix socket (`EXECD_POINTS`), then waits for one
word: go, fail with this error, write only this much, or die here. Not answering is a hold, and a director that goes
away releases what it held. A point in a task that waits (`Async` in the table) is one a request can be dropped at;
the others hold their thread, as the code between them does. So a plan can say:

> when client A's start reaches `start.before_spawn`, drop client A; when its journal append is reached, hold it; start
> client B's `list`; B must be answered while the append is held.

- **Effects are covered by construction.** Every write, sync, rename, unlink and spawn goes through `fault::io` or a
  wrapper that does. A structure test fails on a direct call. This also gives execd one place where I/O errors are handled.
- **Steps between effects are named by hand,** where an operation can be interrupted between a decision and carrying it out.
- **The shipped binary has none of it.** Points exist only with `debug_assertions`, as today. So a share of plans runs
  against the release build with outside faults only (disconnects, signals, a full disk, slow readers): the stack overflow
  on a deep delete depends on the build.
- A step whose point is never reached is recorded as unreached and the plan goes on. It is not a failure; it is coverage lost.

The tests' director is `tests/support/points.rs`.

### How much it covers

|                                                 | How                                                                                                  | Complete?                                                                                                                                            |
| ----------------------------------------------- | ---------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| **One thing goes wrong**                        | The sweep's first tier: every operation, every point it reaches, every fault there, and from outside | Yes; a point no plan reaches fails the build, as does a run whose kill, restart or other outside fault never came; a combination not run is reported |
| **A disk fault, then execd goes**               | The sweep's second tier: each disk fault again, then a kill and restart, and again a power loss      | Yes, the same way                                                                                                                                    |
| **Two things go wrong, or two operations meet** | Pairs, the least tried first; a run reports what share has been run                                  | No, measured                                                                                                                                         |
| **Three, and longer histories**                 | Random plans                                                                                         | No                                                                                                                                                   |
| **Every order of a small protocol**             | The models, not the simulation                                                                       | Yes, within the model's bounds                                                                                                                       |

The first tier is complete over operation x point x fault at that point, and operation x fault from outside (the client
leaves or reads slowly, execd is killed, restarted or paused, the power is lost, the clock steps). The second is complete
over operation x point x disk fault (fail, full, partial) x what follows once the call is over (kill and restart, or
power loss and restart). The point table does not say what execd claims is durable, so every disk fault has the power
loss. A command the call started is ended first, so it has written all it will.

The sweep is finite because points are: tens of points, a handful of faults each, about thirty operations, and most operations
reach few points. The first run records which operation reaches which point, and the sweep is generated from that, so a
new point or operation extends it by itself. Of the 29 catalogue bugs a promise covers, a sweep plan has what it takes for
16 (13 in the first tier, 3 in the second); one needs two writes at once and 12 a value, a setup or a job script the sweep
does not choose. So the sweep is run first, and it is not enough.

Complete means complete over what is named: every point, not every instant. A bug between two points, with no point there,
is outside it. The replay rate and the catalogue are how that is noticed.

### How deterministic it is

|                                                                          | Repeats from the seed |
| ------------------------------------------------------------------------ | --------------------- |
| The plan, the faults, the bytes, the order in which points are released  | Always                |
| Everything between two points: thread scheduling, page cache, the kernel | Not controlled        |

So replay is measured, not claimed. A failing plan is run 20 times and its **replay rate** kept beside it. A low rate says
exactly what to fix: some order that matters has no point in it. Add one there, and the tool gets more deterministic where bugs are.

### What can go wrong in a plan

| Actor   | Faults                                                                                                                       |
| ------- | ---------------------------------------------------------------------------------------------------------------------------- |
| Client  | leaves at a point; reads slowly or never; stalls its body; retries after a lost answer                                       |
| Disk    | an effect stalls, fails, is full, or lands partly                                                                            |
| execd   | killed at a point; restarted for a restore; stopped and continued (a sleeping VM); wall clock stepped                        |
| Machine | power lost: the disk holds only what was synced (`sync.shadow`, built for `ledger_durability.rs`)                            |
| Job     | rewrites its own stdout and stderr; ignores `SIGTERM`; double-forks; writes faster than it is read; ends while execd is down |

**A power cut** (`Fault::PowerCut`) keeps what was synced and, by its seed, any part of the rest of execd's own
files: a name made since its directory's last sync lost or kept, a removed one back, a file cut short, empty or as last
synced, and a log's segment with a page of zeros. One rule of ext4 `data=ordered` is kept: in a file with no checksum, a
size is never on disk ahead of the appended data, so no page of zeros appears there. With `short`, only the named files
lose appends and everything else reached the disk. A power loss (`Fault::PowerLoss`) keeps only what was synced; the
generated plans use it, not the cut.

**Open against today's output store.** A seeded cut without `short` makes execd serve one offset as two different
bytes after the restart (P3): nothing of a running job's output is synced, and `out`, `err`, the journal and the
ring lose appends each on its own. So the plan is not in the corpus:
[`torn-offsets-served-twice.json`](../../execd-sim-run/broken/torn-offsets-served-twice.json). The one log
(one file a job, a checksum a record) has to pass it, and then it moves to the corpus and generated plans use the
cut:

```sh
sudo target/debug/execd-sim replay crates/execd-sim-run/broken/torn-offsets-served-twice.json --times 20
```

A plan has at most three faults. Bugs so far needed one or two, and a small failure can be understood.

### The oracle

**An unanswered operation may have happened or not.** The oracle keeps both as possible until something it can see decides,
and fails only when no possibility explains the history. This is what `jobtable.rs` could not express.

**Witnesses do not go through execd.** Each simulated job writes numbered, labelled lines and records elsewhere what it wrote,
so P3 compares two independent accounts. Every file write carries a unique value, so P5 is a register check per path:
an old value coming back is visible at once. Leaks are read from `/proc`, the cgroup tree and the disk against the state
before the run (`support/baseline.rs`).

**The oracle is tested without execd:** handwritten histories, good and bad, for every promise, and good histories corrupted
at random that it must reject. An oracle that accepts everything looks exactly like a correct execd.

### A run

setup → **storm** (the plan, faults on) → **calm** (faults released, clients gone) → **settle** (a stated bound) → judge

### Embedding

The simulation is a crate, `beyond-execd-sim`. How execd is started is a parameter, so the same plans and oracle run
against the plain binary, against Beyond's `sandbox-exec`, which embeds execd, and inside a real guest (layer 4).

## What keeps it useful

A test tool decays silently: it stays green because it stopped looking. Each defence below fails loudly.

1. **The bug catalogue.** Every real execd bug is kept as a mutation that puts it back, starting with the ones reproduced
   this month. The simulation must find each one from random plans, with no hint, inside a fixed budget. A bug it cannot
   find is a gap in the tool, listed with a reason or fixed. A bug found any other way, by a user, a review or a model, is
   added, and the tool is extended until it finds it. The catalogue only grows. That is what makes this an asset.
2. **Coverage by point.** The sweep reports which points were reached, with which faults and which other operations under way.
   A point never reached fails the build, so new code cannot arrive unexercised.
3. **The corpus.** Every failing plan is committed, shrunk, and runs on every pull request.
4. **Numbers that show decay:** the plans needed to find each catalogue bug, the replay rate, and plans per minute, kept over time.
5. **Every failure is a bug** in execd, the oracle or the director. None is retried away.
6. **Models are checked against runs.** A model says which orders are possible. Histories from the simulation are replayed
   through the model's transitions, and a real order the model calls impossible is a wrong model. `job_model` had exactly
   that defect: it could not express a spawned job without a supervisor. `job_model` first; the rest only if it pays.

| When                                            | What                                                                                                                                                                                                                                                                                                              |
| ----------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Merge queue, a change to execd or the simulator | The committed plans, the sweep, fixed seeds, then new seeds for the time left; under 20 minutes. The committed plans and the sweep block; a bound on time (P7, a stop's) never does, as a loaded runner breaks it. Fixed and new seeds report only, with their plans kept, until they have been clean for a while |
| Before a release                                | The bug catalogue, by command (`execd-sim hunt`), and layer 4                                                                                                                                                                                                                                                     |

## Build order

Each stage is useful alone, and the next starts only when the last meets its condition.

|   | Stage                                                                       | Done when                                                                                           |
| - | --------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| 1 | Rulebook; `upload_model`, `persist_model`, `CRASHES`                        | Each model is red with its bug put back                                                             |
| 2 | Points as one mechanism; existing hooks moved to it                         | Every existing fault test passes on it, the old hooks are gone, and the release binary is unchanged |
| 3 | Plan, history, oracle                                                       | The oracle rejects every bad history. No execd involved yet                                         |
| 4 | Director, sweep, generator, shrinker; jobs and output (P1 to P4, P7 to P12) | The sweep is complete, and it finds the catalogue's job bugs unaided                                |
| 5 | Files and uploads (P5, P6)                                                  | It finds the catalogue's file bugs unaided; `jobtable.rs` is deleted, its checks all covered here   |
| 6 | Merge-queue job, corpus, coverage gate, Beyond's `sandbox-exec`             | It has run clean for the release's stated number of plans                                           |

**Stop rule.** If stage 4 cannot find most of the catalogue's job bugs, the approach is wrong for execd. Say so and
rethink it, rather than building stages 5 and 6 on it.

## Risks

- **Points change timing,** so they can hide a race as well as expose one. Plans without held points, and the release-build share, cover that.
- **Flaky failures waste people.** The replay rate decides: a plan that fails once in 20 is kept and reported, but does not block a merge.
- **The oracle grows as complex as execd.** Promises are judged separately, by small functions. One that needs execd's internals is a wrong promise.
- **Moving every effect behind one wrapper touches much of the crate.** It goes in after the current fixes, as its own change with no behaviour in it.

## Not in scope

A simulated kernel, performance, attacks by a hostile sandbox user (`security.rs`, fuzzing), and anything beyond one sandbox:
instd, the orchestrator and the API have their own models.
