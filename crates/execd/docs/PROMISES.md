# What execd promises

The rulebook of [SIMULATION.md](SIMULATION.md): models and simulation judge these promises by these
names. **Always** is judged on a whole run. **After calm** is judged once faults have stopped and a
stated time has passed.

Each promise lists what it assumes about the world, who in the code enforces that assumption, and
what would show it false today: a test, a model property or a proof. **Nothing** means nothing.
Unqualified files are under `crates/execd/`. "Oracle" is the function in
`crates/execd-sim/src/oracle.rs` that judges a simulated history. No director writes histories yet, so
today the oracle judges only handwritten and generated ones.

|     | Promise                                                                                                                                                                                                             | Kind       | Oracle                                                                         |
| --- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- | ------------------------------------------------------------------------------ |
| P1  | A job that runs is supervised: it is listed running while it has processes, and ended once it has none                                                                                                              | after calm | `p1_supervised`                                                                |
| P2  | An accepted stop kills, or names the survivors                                                                                                                                                                      | after calm | `p2_stop_kills`                                                                |
| P3  | Every output byte served is the byte the job wrote at that offset; anything missing is a declared gap                                                                                                               | always     | `p3_output`, `p3_exec`, `p3_logs`                                              |
| P4  | A keyed start runs at most once, across retries and restarts, until a removal frees its key                                                                                                                         | always     | `p4_runs_once`                                                                 |
| P5  | A file read returns the latest completed write, or one that overlapped it, by whatever spelling; an older value never returns                                                                                       | always     | `p5_p6_files`                                                                  |
| P6  | An operation answered with an error says what it changed and will change, and changes nothing else, later                                                                                                           | always     | `p5_p6_files`, `p6_refused_start`                                              |
| P7  | execd answers `/livez`, and whatever waits on nothing another holds, within a bound, and does not die; with no fault it answers no request with a 5xx, and after calm it takes every request as a fresh server does | always     | `p7_answers`                                                                   |
| P8  | Nothing execd contains leaks: processes, cgroups, descriptors, threads, files, in-flight counts                                                                                                                     | after calm | `p8_leaks`                                                                     |
| P9  | One scope never sees or touches another's jobs, unless the embedder grants it                                                                                                                                       | always     | `p9_scopes`                                                                    |
| P10 | A lost job, status or callback is reported to a caller, not only to a log                                                                                                                                           | always     | `p10_loss`                                                                     |
| P11 | A success did what was asked, all of it, and nothing else                                                                                                                                                           | always     | `p11_reads`, `p11_writes`, `p11_input`, `p11_signals`, `p11_retire`, `p3_exec` |
| P12 | Among requests that conflict, a later one never holds back an earlier one                                                                                                                                           | always     | `p12_order`                                                                    |
| P23 | The output kept, running jobs and ended together, is bounded by one number plus a fixed cost per running job                                                                                                        | always     | **nothing**                                                                    |

## A power loss

What was answered may be gone afterwards, where execd does not say it is durable. Never a value nothing wrote,
nor a torn one.

| Kept                                                                                                                                | Not kept                                                             |
| ----------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------- |
| with the ledger on a disk: a keyed start's claim; other table changes once a sync pass begun after them has ended (`ledger.synced`) | with the ledger in memory (`/run`): the whole table                  |
| an ended job's output and status, once its row is saved as ended                                                                    | a running job's output past what the kernel wrote back               |
|                                                                                                                                     | a file write, delete or upload: none is synced (`src/rest/fsops.rs`) |

`tests/ledger_durability.rs` rebuilds the disk from what was synced and is what would show the first column false.

## P1: a job that runs is supervised

"Accepted" means execd has begun it, whether or not the client stayed for the answer.

| Assumes                                                                                            | Enforced by                                                                                                                   | Shown false by                                                                                                                                                                                                                                                                                            |
| -------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A start that spawned reaches its supervisor, client or no                                          | `jobs::owned` and `committed` (`src/jobs.rs`)                                                                                 | `job_model` O1 (`mut_op_in_handler`); `tests/faults.rs` `a_start_whose_client_leaves_after_the_spawn_is_still_supervised`                                                                                                                                                                                 |
| After a restart every live group is watched again                                                  | `execd_jobs::recover` (Verus, R2), `supervise_adopted`                                                                        | `job_model` `CRASHES` P1; `tests/restart.rs` `a_killed_execds_jobs_are_in_the_next_ones_table_with_their_status`                                                                                                                                                                                          |
| A spawn cut off before its save leaves nothing running                                             | keyed, and unkeyed with no cgroup: `recover`'s `KillMarked` (K11, F6); unkeyed fenced: the cgroup sweep, `orphan_action` (F5) | `job_model` `CRASHES` P1 (`mut_fence_orphan_survives`), `an_unfenced_unkeyed_start_cut_off_is_killed_at_the_restart`; `tests/startkey.rs` `an_unfenced_unkeyed_start_cut_off_after_the_spawn_is_killed_at_the_restart`; `tests/job_fence.rs` `a_restart_adopts_the_job_cgroup_and_kills_one_nobody_names` |
| **The intent row is written** (no cgroup, no key; a failed ledger write does not refuse the start) | **nothing**: a disk that refuses the row leaves the start as if it had none                                                   | **nothing**                                                                                                                                                                                                                                                                                               |
| A job's end is noticed once its group empties                                                      | the supervisor; `proc::job_gone` or the cgroup's `populated`                                                                  | `tests/job_escape.rs`, `tests/job_fence.rs`; `job_model` takes noticing as fair                                                                                                                                                                                                                           |

## P2: an accepted stop kills, or names the survivors

Accepted: answered, or the job got the stop's signal. A stop execd died before either owes nothing.

A stop's signals do not wait on the disk: while a disk write or read is held, they reach the job within
P7's bound.

| Assumes                                                                                                                          | Enforced by                                                        | Shown false by                                                                                                                                                  |
| -------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SIGKILL` follows `SIGTERM`, client or no                                                                                        | `jobs::owned`                                                      | `job_model` O2; `tests/faults.rs` `a_kill_whose_client_leaves_during_the_grace_still_kills`, `a_rest_delete_whose_client_leaves_during_the_grace_still_deletes` |
| A stop before the spawn is not lost                                                                                              | `step`'s `stop_owed` (Verus), `await_owed`                         | `job_model` S1 (`mut_stop_owed_dropped`)                                                                                                                        |
| Every process of the job is found                                                                                                | `cgroup.kill`; unfenced, the group and the job's mark              | `tests/job_escape.rs`, `tests/job_fence.rs`; unfenced, a process that leaves the group and clears its environment: **nothing**                                  |
| A restart carries an accepted stop out, unless the disk did not take its row within 250 ms (`STOP_SAVE_WAIT`) before the signals | the row saved before the signal; `step`'s `Ev::Resume` (Verus, S2) | `job_model` `CRASHES` O2 (`mut_stop_forgotten_on_restart`); `tests/restart.rs` `a_stop_cut_off_by_a_restart_is_carried_out`                                     |
| A stop reaches the processes whatever the disk does                                                                              | the save is bounded (`jobs::save_stop`)                            | `tests/faults.rs` `a_stop_reaches_its_job_while_the_ledger_write_hangs`, `..._while_every_disk_turn_is_held` (`mut_stop_waits_for_ledger`)                      |
| Survivors are named                                                                                                              | `stop_jobs`, `proc::job_members`                                   | `tests/rest_jobs_lifecycle.rs` `stop_reports_the_survivors_it_could_not_kill`                                                                                   |

## P3: served bytes are the job's bytes

About a job's output. A gap is an answer that starts past the offset asked.

A log line's `t` is when execd **read** the line's first byte, not when the program wrote it: output that waited (execd
down or behind) is stamped when it was read, and a line may share the time of a read less than a millisecond before it.
It can be up to a **second** early only while the job's time index holds 65,536 entries or more, that is, while the
output it keeps was read in that many separate milliseconds; eviction brings the precision back (`index_push`).

| Assumes                                             | Enforced by                                                                                                                                                                       | Shown false by                                                                                                                                                                                                                                 |
| --------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Offsets and eviction are right                      | `execd_ring` (Verus, R1 to R6)                                                                                                                                                    | Verus; the differential test in `src/ring.rs`                                                                                                                                                                                                  |
| **A job only appends to its output**                | **nothing**: it can reopen `/dev/stderr` and truncate                                                                                                                             | **nothing**                                                                                                                                                                                                                                    |
| Every byte written reaches the ring                 | the tail (`src/tail.rs`)                                                                                                                                                          | `tests/faults.rs` `output_past_one_batch_keeps_its_order_and_every_byte`, `tests/pipe_backlog.rs`                                                                                                                                              |
| A read error is not the end of the output           | **nothing**: it counts as end of file                                                                                                                                             | **nothing**                                                                                                                                                                                                                                    |
| An end is told only with its final offset           | `withhold_end`, `Ev::Drained` (Verus, D1 to D3)                                                                                                                                   | `tests/restart.rs` `an_end_found_by_a_restart_is_told_only_with_all_its_output`; `job_model` J4 (`mut_end_told_before_output`); `tests/job_pipes.rs` `an_end_found_with_a_lost_keeper_is_told_only_with_the_loss` (`mut_end_told_before_loss`) |
| A restart keeps offsets                             | `execd_jobs::resume`, `replay_skip`, `chunks_kept` (Verus, X1 to X3, X5)                                                                                                          | `tests/restart.rs` `a_client_resumes_at_its_offset_across_a_crash_with_no_gap`, `a_crash_between_a_chunk_and_its_journal_record_loses_nothing`                                                                                                 |
| A cold restart moves no offset back                 | `execd_jobs::cold_base` (Verus, X4)                                                                                                                                               | `tests/restart.rs` `a_missing_journal_is_one_gap_and_no_offset_goes_back`                                                                                                                                                                      |
| A failed journal append does not corrupt the replay | the journal is rewritten whole before anything is appended (`src/tail.rs`); **nothing** if execd dies first: stdout and stderr already served may come back interleaved otherwise | `tests/restart.rs` `a_failed_journal_append_then_good_ones_and_a_crash_recover_the_exact_bytes`, `output_the_journal_could_not_take_is_still_there_after_a_crash`                                                                              |
| An ended job's output is on disk before its row     | `jobs::settle`, `persist::says_ended` (Verus, PS6)                                                                                                                                | `tests/ledger_durability.rs` `an_ended_row_is_never_durable_before_its_output`, `an_output_whose_sync_failed_is_said_lost_after_a_power_loss`; `tests/persist_model.rs`                                                                        |
| A log reader is told the size of what it lost       | the entry keeps its offsets when the retention drops its output; a run whose entry is removed while a cursor names it is a `gap` with no `bytes` (`vanished_owes`, LG26)          | `src/jobs/logs.rs` `p3_dropped_output_keeps_its_size_and_a_removed_run_has_none`; a finished run a cursor leaves out and that is removed before the reader got to it is not announced: **nothing**                                             |
| A terminal's keeper loses nothing                   | `keeper::step` (Verus)                                                                                                                                                            | `tests/keeper_model.rs`, `tests/pty.rs`                                                                                                                                                                                                        |

## P4: a keyed start runs once

| Assumes                                    | Enforced by                                                      | Shown false by                                                                                                           |
| ------------------------------------------ | ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| A retry is not failed by another's leaving | `replay_poll` (Verus, K17)                                       | `tests/startkey.rs` `a_retry_of_a_start_whose_client_left_before_the_spawn_starts_the_job`                               |
| A key in use replays its job               | `start_decision` under the table's lock (Verus)                  | `job_model` K1 to K4; `tests/startkey.rs`; `tests/rest_jobs_lifecycle.rs` `concurrent_starts_with_one_key_spawn_once`    |
| The claim is on disk before the spawn      | `launch` (Verus, K10), `Ledger::claim`                           | `job_model` K10; `tests/startkey.rs` `a_claim_that_cannot_be_saved_refuses_the_start_and_its_retry_runs`                 |
| A claim cut off is never spawned again     | `recover` (Verus, K9)                                            | `job_model` `CRASHES` K1; `tests/startkey.rs` `a_keyed_start_claimed_and_never_saved_is_lost_and_its_retry_never_spawns` |
| A keyed job is never reaped                | the retention's veto (`src/jobs.rs`)                             | `tests/retention.rs` `a_keyed_job_replays_after_every_deadline`                                                          |
| **The ledger survives the restart**        | the embedder's choice of `EXECD_STATE_DIR`; without one, nothing | `tests/ledger_durability.rs` `a_power_loss_keeps_the_jobs_and_an_ended_jobs_output` (a ledger on a disk)                 |

## P5: an older value never returns

About writes made through execd. A writer outside it, a job included, is not one: a conditional
write can overwrite its change (`tests/file_commit_model.rs`, K4e, documented).

| Assumes                                                              | Enforced by                                               | Shown false by                                                                                               |
| -------------------------------------------------------------------- | --------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| One conditional write wins                                           | the path lock and `file_kernel::decide`                   | `tests/file_commit_model.rs`; `tests/rest_files_races.rs` `same_if_match_has_one_winner`                     |
| A write is all or nothing                                            | a temporary and a rename (`src/rest/fsops.rs`)            | `tests/rest_files_races.rs` `unconditional_write_racing_if_match_never_tears`                                |
| A write inside a live upload waits for it                            | `src/rest/pathlock.rs`                                    | `tests/rest_files_races.rs` `a_write_inside_a_live_upload_waits_for_its_commit`; `file_commit_model` (lock)  |
| Two spellings of one file take one lock                              | `src/rest/pathlock.rs`; **nothing** for `..` after a link | **nothing**                                                                                                  |
| A restart or a power loss never applies an upload over a later write | `file_kernel::{archive_replays, archive_over}`            | `tests/file_commit_model.rs` (the upload model); interleavings of the writes themselves: the path lock model |

## P6: an error says what changed

An error that names no path claims it changed none and will change none.

| Assumes                                                                    | Enforced by                                                                              | Shown false by                                                                                                                                                                                                                                              |
| -------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A refused or dropped upload changes nothing                                | staging, then apply (`src/rest/archive.rs`)                                              | `tests/rest_files_races.rs` `corrupt_tar_is_400_invalid_archive_and_leaves_nothing`, `dropped_upload_leaves_existing_target_unchanged`                                                                                                                      |
| A partial apply says so                                                    | `apply_failed`: `applied` and `not_applied`, read from the disk                          | `tests/rest_disk_full.rs` `put_archive_that_runs_out_while_applying_says_it_is_partial_and_is_over`                                                                                                                                                         |
| An upload that is over is never run again, after a restart or a power loss | `journal::finish`, `file_kernel::{archive_replays, archive_over, archive_syncs_removal}` | `tests/file_commit_model.rs` `an_upload_that_is_over_is_never_run_again`; `tests/rest_files_races.rs` `a_failed_apply_is_reported_and_never_replayed`; `tests/ledger_durability.rs` `a_power_loss_does_not_bring_back_the_record_of_an_upload_that_is_over` |
| A start answered with an error never runs                                  | `ClaimGuard`, the error paths of `start_job`                                             | `tests/faults.rs`, `tests/rest_jobs_lifecycle.rs` `a_start_that_cannot_spawn_is_500_spawn_failed_and_leaves_no_job`                                                                                                                                         |

## P7: execd answers

Widened from `/livez` alone: an execd that answers its probe while every file operation waits is not
answering. A request that waits on what another job or client holds (a path lock) is not covered.

While a disk write or read is held, `/livez`, a list and a signal to a job take effect within the bound,
as a stop's signals do (P2): none of them waits on the disk.

| Assumes                                                                                 | Enforced by                                                                 | Shown false by                                                                                                                                                                                                    |
| --------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| No disk write blocks the runtime                                                        | writes on their own threads                                                 | `tests/faults.rs` `a_stuck_output_write_does_not_stall_an_unrelated_caller`                                                                                                                                       |
| No disk I/O under a lock the runtime takes                                              | a job's output has its own lock, apart from its cell (`src/jobs/output.rs`) | `tests/faults.rs` `a_stuck_journal_write_does_not_stall_list_or_another_jobs_read`, `a_stuck_chunk_write_does_not_stall_list_or_another_jobs_read`, `a_stuck_chunk_read_does_not_stall_list_or_another_jobs_read` |
| No request's computation is unbounded                                                   | the upload check is linear (`tarcheck`); `rmtree` for a recursive delete    | `tests/rest_files_races.rs` `a_name_of_half_a_million_components_is_refused_without_stopping_the_server`                                                                                                          |
| Slow clients do not use up the blocking pool                                            | **nothing**                                                                 | **nothing**                                                                                                                                                                                                       |
| Descriptors running out is answered                                                     | the accept loop's shedding                                                  | `tests/faults.rs` `a_connection_with_no_descriptor_left_is_refused_503_not_left_waiting`                                                                                                                          |
| **A thread can be made** (else scans run on the runtime, and the bound is not promised) | `proc::off_runtime`                                                         | **nothing**                                                                                                                                                                                                       |
| A lock or lease does not outlive a sleep                                                | **nothing**: a retire lease can                                             | **nothing**                                                                                                                                                                                                       |
| A long file name is not an internal error                                               | the stage's name does not hold the target's                                 | `tests/rest_files_races.rs` `an_upload_to_the_longest_name_works`                                                                                                                                                 |
| Something restarts an execd that stops                                                  | what runs execd, outside this repository                                    | **nothing** here                                                                                                                                                                                                  |

## P8: nothing leaks

Not leaks: what execd documents it cannot contain, a streamed command's or an unfenced job's process
that leaves its group.

| Assumes                                                     | Enforced by                                   | Shown false by                                                                                          |
| ----------------------------------------------------------- | --------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| A mixed workload returns to its start                       | each owner's release                          | `tests/baseline.rs` `execd_returns_to_its_starting_state_after_a_mixed_workload`; `tests/reaper.rs`     |
| In-flight counts return to zero                             | `execd_jobs::retire` (Verus), `src/admit.rs`  | `tests/inflight_model.rs`; `tests/rest_inflight_job.rs`                                                 |
| A cgroup probe that cannot be removed goes at a later start | `fence::sweep_probes`                         | `tests/job_fence.rs` (`mut_probe_left_behind`)                                                          |
| A spool that cannot be removed is seen                      | a log line and the next start's sweep         | `tests/cleanup.rs` `a_spool_that_cannot_be_removed_is_logged_with_its_mark_and_swept_at_the_next_start` |
| Work stops when its client leaves                           | per operation; **nothing** for list and stat  | **nothing** for them                                                                                    |
| No thread blocks for good                                   | **nothing** (a FIFO opened by search or list) | **nothing**                                                                                             |

## P9: scopes

Jobs only: files are one filesystem. The embedder's grant is the one way to read another scope's logs.

| Assumes                                   | Enforced by                                 | Shown false by                                                                                                                                                                       |
| ----------------------------------------- | ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Every lookup is within the caller's scope | `Table::{get, in_scope}`, `visible` (Verus) | `job_model` J2 (`mut_scope_ignored`); `tests/jobtable.rs`; `tests/logs_scope.rs` `without_a_grant_a_request_sees_only_its_own_scope`, `rest_reads_another_scope_only_with_the_grant` |
| The caller's scope is its own             | the embedder's authorizer                   | `tests/auth_matrix.rs` (that it runs first, not what it grants)                                                                                                                      |

## P10: a loss is said

A status of `-1` says it was lost. A job ended and neither kept nor keyed is reaped by the retention:
that is expiry, not loss.

| Assumes                                              | Enforced by                                                                    | Shown false by                                                                                                                                                                       |
| ---------------------------------------------------- | ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| A job's status survives a restart of execd           | the output keeper is its parent; `adopted_status` (Verus, R6)                  | `tests/restart.rs` `a_job_that_lived_through_a_restart_ends_with_its_own_status`                                                                                                     |
| What a stop ended is read after it, or said lost     | `jobs::record_stopped`, `alive_in_boot` and `shutdown_of` (Verus, S6)          | `tests/restart.rs` `a_stops_jobs_and_their_output_are_read_after_it`, `a_stopped_job_is_not_running_while_its_output_is_read`, `a_stop_on_a_slow_disk_ends_in_time_and_loses_no_job` |
| A lost status is `-1`, never another                 | `recover` (Verus, R1 to R3)                                                    | `tests/restart.rs` `a_job_whose_keeper_ended_ends_with_the_lost_status`                                                                                                              |
| A saved change reaches the disk once it takes writes | `persist::{write_way, load_repair, sync_verdict, retries}` (Verus, PS1 to PS5) | `tests/persist_model.rs` (a failed write or sync, a death of execd or of the machine)                                                                                                |
| Dropped output answers as a gap                      | the ring's offsets, the tombstone                                              | `tests/retention.rs` `a_tombstone_keeps_the_status_and_answers_a_gap_across_a_restart`                                                                                               |
| An accepted start's row is saved                     | **nothing**: a failed save is logged, and the start answers 200                | `tests/cleanup.rs` `a_ledger_write_that_failed_is_made_again_without_another_change` (the retry only)                                                                                |
| A change the ledger did not take is said             | `"saved": false` in a `keep`'s or `PATCH`'s answer                             | `tests/faults.rs` `a_keep_the_ledger_did_not_take_says_it_is_not_saved` (`mut_keep_hides_unsaved`)                                                                                   |
| A callback survives a restart                        | **nothing**: the target is not saved (documented in `ARCHITECTURE.md`)         | **nothing**                                                                                                                                                                          |

## P11: a success did what was asked

| Assumes                                        | Enforced by                                                                 | Shown false by                                                                                                                                         |
| ---------------------------------------------- | --------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| A read gives all a plain read gives            | `src/rest/fsops.rs`; **nothing** where the metadata's length is 0 (`/proc`) | **nothing**                                                                                                                                            |
| A write keeps owner, mode and kind, or refuses | the mode is copied; **nothing** for owner or kind                           | `tests/rest_files.rs` `put_keeps_an_existing_files_mode` (the mode)                                                                                    |
| A job's input arrives as sent, nothing added   | `stdin_plan` (Verus) for a pipe; one writer per terminal (`term::Link`)     | `tests/pty.rs` `input_lands_once_in_order_and_eof_is_refused`; `tests/rest_jobs_io.rs` `a_terminal_write_whose_client_leaves_never_corrupts_the_input` |

## P12: a later request never holds back an earlier one

| Assumes                                | Enforced by                                                    | Shown false by                                                                                                               |
| -------------------------------------- | -------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| A waiter is served before later askers | `file_kernel::LockTable::ask`, asked by `src/rest/pathlock.rs` | `tests/file_commit_model.rs` (`mut_lock_overtakes`); `src/rest/pathlock.rs` `a_waiter_that_leaves_lets_the_one_behind_it_go` |

## P23: kept output is bounded

The output kept on disk, running jobs and ended together, is at most 576 MiB, plus 384 KiB for each running job, plus
what the jobs have written and execd has not read yet (the arithmetic:
[ARCHITECTURE.md](../ARCHITECTURE.md#running-jobs-one-total)).

**Not bounded:** output a job has written and execd has not yet read (97 MB on disk at the peak with 32 writers of 8 MiB).

| Assumes                                             | Enforced by                                                           | Shown false by                                                                 |
| --------------------------------------------------- | --------------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| What running jobs keep is within their total        | `running::water_level` (Verus)                                        | `execd-jobs` `running` tests (`mut_running_share_over`)                        |
| A claim is taken only where it fits                 | `running::claim` (Verus)                                              | `execd-jobs` `running` tests (`mut_running_claim_ignores_others`)              |
| Every job lets go when the level falls, idle or not | `jobs::shrink`, the ring's next push                                  | `tests/running_budget.rs` `a_running_job_shrinks_to_its_share_and_grows_again` |
| The disk holds no more than the sum says            | the above, and the tail punching what it has read                     | `tests/running_budget.rs` `many_fast_writers_keep_the_total_on_disk`           |
| Ended jobs are within their budget                  | `jobs::sweep`, which skips a job a stream, callback or sync holds     | `tests/retention.rs` (the byte budget); **nothing** for a held job             |
| The tail keeps up with the writers                  | **nothing**: a job's pipes drain to its spool however far behind that | **nothing**                                                                    |
