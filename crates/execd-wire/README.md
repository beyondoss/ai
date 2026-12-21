# beyond-execd-wire

execd's wire timing, kill-scope and access decisions as pure functions, written inside `verus!` so the function
execd runs is the one [Verus](https://github.com/verus-lang/verus) checks (`mise run verify:kernels`).
execd re-exports it as `execd::wire_kernel`; `exec.rs` and `proc.rs` call it and keep only the I/O.

| Property                                                                                                                                                                                                  | Where                                                                                               |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| W1 a stream is never silent past one beat, and a silence of any length (335 s included) has a heartbeat in every beat-long window; the 5 s beat is below the gateway's 295 s                              | `quiet_wait`, `lemma_never_silent_past_a_beat`, `lemma_silence_is_carried`, `lemma_beat_below_idle` |
| W1b a request's beat is the client's `Keepalive-Ping-Interval` when it is 1 to 240 s, else the default (never off); 240 s is below the gateway's 295 s, the edge's 300 s and the load balancer's 350 s    | `beat_ms`, `lemma_interval_is_in_range_or_default`, `lemma_interval_below_idle`                     |
| W2 a one-shot still running at the first beat is committed (`200` headers); one that has ended answers as ever                                                                                            | `oneshot_mode`, `lemma_committed_is_200`                                                            |
| W3 every process of a job, in its group or marked and gone (`setsid`, a double fork), hears the job's signal                                                                                              | `is_member`, `group_reaches`, `lemma_every_member_is_signalled`                                     |
| W4 a `LogsOnly` access level runs the RPC's `logs` op and nothing else (no exec, job op, file, archive, route-hook path), `Deny` runs nothing, `Full` everything; a `LogsOnly` request for logs is served | `permits`, `lemma_logs_only_runs_only_logs`, `lemma_logs_only_logs_is_admitted`                     |

## Mutations

Each removes one guard; the proof (`mise run verify:kernels -- --features <mut>`) and the test go red.

| Mutation                                 | Test that goes red                                                                                                                                                          |
| ---------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mut_beat_late`                          | `a_stream_is_never_silent_past_a_beat`, `a_335_second_silence_has_no_gap_past_a_beat` (this crate)                                                                          |
| `mut_beat_never`                         | the same two, and `embed::a_five_second_stream_with_heartbeats_is_not_cut_over_http1` (`beyond-execd`)                                                                      |
| `mut_interval_unbounded`                 | `a_clients_interval_is_taken_from_one_to_240_seconds_and_nothing_else`, `the_longest_interval_is_under_every_idle_limit` (this crate)                                       |
| `mut_interval_off`                       | `a_clients_interval_is_taken_from_one_to_240_seconds_and_nothing_else` (this crate); `interval::an_interval_that_is_not_one_to_240_seconds_is_the_default` (`beyond-execd`) |
| `mut_oneshot_never_commits`              | `a_one_shot_still_running_at_the_first_beat_is_committed` (this crate); `oneshot_headers::a_long_command_gets_its_headers_before_it_ends` (`beyond-execd`)                  |
| `mut_stray_not_signalled`                | `a_marked_process_outside_the_group_is_signalled` (this crate); `job_escape::a_wipe_kills_what_timeout_and_setsid_took_out_of_the_group` (`beyond-execd`)                   |
| `mut_access_deny_admits`                 | `access_levels_admit_exactly_what_they_name` (this crate)                                                                                                                   |
| `mut_access_logs_only_runs_exec`         | `access_levels_admit_exactly_what_they_name` (this crate); `logs_only::a_logs_only_token_runs_nothing_but_logs` (`beyond-execd`)                                            |
| `mut_access_logs_only_reads_files`       | `access_levels_admit_exactly_what_they_name` (this crate); `logs_only::a_logs_only_token_runs_nothing_but_logs` (`beyond-execd`)                                            |
| `mut_access_logs_only_rest_logs_refused` | `access_levels_admit_exactly_what_they_name`, `a_logs_only_token_reading_logs_is_served` (this crate); `logs_only::a_logs_only_token_reads_logs_over_rest` (`beyond-execd`) |
