# beyond-execd-sim

The pure half of execd's simulator ([design](../execd/docs/SIMULATION.md)): no I/O, no async, no
clock, nothing of execd's internals. A director (not built) runs a plan against execd and writes a
history; the oracle judges it.

| Module     | Holds                                                                                                                                                        |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `plan`     | A partial order of steps: client operations, faults at a point or from outside, job scripts, setup; `check` refuses a plan that waits for what cannot happen |
| `ops`      | The operations, and execd's `operationId`s and job ops mapped to them or excluded                                                                            |
| `sweep`    | One plan per operation x point x fault and per operation x outside fault; then each disk fault before a restart and a power loss                             |
| `generate` | A seed and what has been tried, to a plan; its own random source                                                                                             |
| `files`    | The same, of file operations only: a few paths that share parents, spelled through a link and `..`                                                           |
| `shrink`   | A failing plan and a "does it still fail?" call, to a small plan                                                                                             |
| `coverage` | Which pairs (two faults, or a fault and an overlapping operation) have run; merges across runs                                                               |
| `history`  | One append-only sequence: sent, answered, client left, point reached, fault applied, witness seen                                                            |
| `oracle`   | History to verdict, one function or more per promise of [`PROMISES.md`](../execd/docs/PROMISES.md)                                                           |
| `register` | The search behind P5 and P6: is there one order of a file's writes that explains every read?                                                                 |

Plans and histories are JSON with a `version`; another version is refused.

## A verdict

Four lists, and it passed only if all are empty: `violations` (a promise broken, with the events that
show it), `too_ambiguous` (the search passed its bound of 200,000 states or 128 operations on one
path), `not_judged` (the history lacks what would decide an after-calm promise or P7, or the director itself held a
thread that serves requests, so P7 was not timed meanwhile) and `malformed`
(events execd cannot produce: the director's fault).

## What a director owes the oracle

- A **run** is a label unique to one command, written by the command; a retry of a start reuses it.
- `Ok`, `Started` and `Stopped` say the run named was acted on. A request that matched nothing is an
  `Error` that changed nothing.
- A job records a line before it writes it, records `Exited` when it finishes by itself, and records
  the stop's signal when it gets it.
- After `Settled`: each run's processes, a `List` per scope, a probe and the leftovers.
- Where a sent path names another file (a link, `..`), a `Resolved` sight of it, from the disk.
- A file's `Meta` before and after a write of it, and what a job read from its input (`Received`).
- A `File` sight of what a plain read gives, for a file nothing in the plan writes (`/proc`).
- The points `path.queued` and `path.granted` of every change to a file, and `ledger.synced`.
- Whether the ledger is on a disk (`ledger_durable`).
- A path that P5 judges is written only through execd, or by a `Write` the history holds.
- The point `upload.journaled` of an upload: with no answer, it is then owed once the run has settled.

## What a director owes a plan

- A history's operation id is the plan's step id.
- A step starts when everything it waits for has happened. A wait for a point (`Reached`) is also
  over once its call is over. A wait for a fault to be applied (`Struck`) is not: with nothing heard
  meanwhile it is given up, and the fault with it.
- An `Inject` and a `Job` hold from before their call is sent, wherever they are written. Faults are
  released at calm.
- A job runs until a `Finish`, a stop or calm. One writing past its share into a disk that stays
  broken ends only after calm, so its plan has no `Finish` for it. `Finish` is over once the command has exited, and does
  nothing for one that never ran. A job that gets an `Input` or a `CloseInput` has its input open.
- `KillExecd`, `PowerLoss` and a `Die` leave execd down until a `RestartExecd`.
- The retire lease it asks for is shorter than a `PauseExecd` and than the settle bound.
- A `Commit` or `Reopen` carries the token of the last retire answered.
- An `Input` answered with a short count is an `Error`. An `Attach` or streamed command whose client
  leaves is answered with what it got (`done: false`, `code: None`) before the client is said to go.
- `Paths` are whole and as the history's writes spell them; only those files are judged.

## Tests

`tests/promises.rs` (a good and a bad history per promise), `tests/catalogue.rs` (the bug catalogue:
every audited bug, rejected by the promise named or why none covers it, and whether the sweep or only
a generated plan can expose it), `tests/generated.rs` (random correct histories accepted, each
corrupted in one place rejected), `tests/ops.rs` (the operations are execd's), `tests/sweep.rs`,
`tests/generator.rs` and `tests/shrink.rs`.
