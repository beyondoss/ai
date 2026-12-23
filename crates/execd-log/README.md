# beyond-execd-log

The decisions of execd's one log: what its writer (the output keeper) drops, and what its reader (execd) takes from
segments another process appends to and deletes. execd's `src/log` calls it; no product code calls that yet. `mise run verify:kernels` proves it
(`src/lib.rs` has the table, L1 to L8 and L11, and what the shell owes); `tests/model.rs` is the Stateright model, with its
bounds and what it leaves out in its header.

**Assumed, once:** a checksum over segment number, text offset and content that holds means that content was written
there (`honest`).

Mutations, each red in the proof, in `tests/log.rs` and in the model: `mut_retire_under_floor`, `mut_takes_unchecked`,
`mut_failed_is_nothing`, `mut_gap_silent`.
`mut_roll_ignores_age` is red in the proof and in `tests/log.rs` only: the model has no times.
