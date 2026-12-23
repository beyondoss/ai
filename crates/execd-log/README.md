# beyond-execd-log

The decisions of execd's one log: what its writer (the output keeper) drops, and what its reader (execd) takes from a
log another process is writing over. No product code calls it yet. `mise run verify:kernels` proves it
(`src/lib.rs` has the table, L1 to L6).

**Assumed, once:** a checksum over block number, text offset and content that holds means that content was written
there (`honest`). **Not in the kernel:** that the reader looks at a block's header before the records of the block
before it; a model owes it.

Mutations, each red in the proof and in `tests/log.rs`: `mut_retire_under_floor`, `mut_takes_unchecked`,
`mut_failed_is_nothing`, `mut_gap_silent`.
