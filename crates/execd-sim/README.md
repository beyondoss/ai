# beyond-execd-sim

The pure half of execd's simulator ([design](../execd/docs/SIMULATION.md)): no I/O, no async, nothing
of execd's internals. A director (not built) runs a plan against execd and writes a history; the
oracle judges it.

| Module     | Holds                                                                                                |
| ---------- | ---------------------------------------------------------------------------------------------------- |
| `plan`     | A partial order of steps: client operations, one fault at one point of one operation, outside faults |
| `history`  | One append-only sequence: sent, answered, client left, point reached, fault applied, witness seen    |
| `oracle`   | History to verdict, one function per promise of [`PROMISES.md`](../execd/docs/PROMISES.md)           |
| `register` | The search behind P5 and P6: is there one order of a file's writes that explains every read?         |

Both files are JSON with a `version`; another version is refused.

## What `Op` does not have yet

A sweep must cover every operation of execd's. `Op` has start, stop, remove, keep, list, a job's input and
output, and a file's write, delete, upload and read. It has none of: the one-shot and streamed commands,
attach, stdin's end of file, signal, stat, directory list, search, logs, archive read, retire.

## A verdict

Four lists, and it passed only if all are empty: `violations` (a promise broken, with the events that
show it), `too_ambiguous` (the search passed its bound of 200,000 states or 128 operations on one
path), `not_judged` (the history lacks what would decide an after-calm promise or P7) and `malformed`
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

## Tests

`tests/promises.rs` (a good and a bad history per promise), `tests/catalogue.rs` (the bug catalogue:
every audited bug, rejected by the promise named, or why none covers it), `tests/generated.rs` (random
correct histories accepted, each corrupted in one place rejected).
