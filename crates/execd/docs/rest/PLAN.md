# execd REST API: implementation plan

Bar: the e2e suite on `rest-tests/suite` (188 tests, every tracker row and K1-K5) goes green, every existing execd test
stays green, the RPC path doesn't slow down (A/B), and each new decision ships with its kernel, proof or model, and a mutant.

## Order

```
I0 foundation ──┬── E  exec routes
                ├── J  job routes ──── (switches to K1-K3 events when K lands)
                ├── K  kernels K1-K3 (execd-jobs, Verus + Stateright)
                ├── F  file routes + K4 (run-as, lock + commit kernel)
                ├── A  archive + K5 (staging, journal, roll-forward)
                └── O  OpenAPI generation (after E, J, F, A shapes settle)
then: negative controls (mutate each lane, suite must go red) → provider legs → perf A/B → docs
```

Each lane owns disjoint files, so lanes run in parallel after I0.

| Lane | Owns                                                                                                                                                                                                                                           | Green when                                                                                                                    |
| ---- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| I0   | `src/rest/mod.rs` (router, error type, strict decode, query parsing), the `/v1` + `GET /openapi.json` hook in `src/http.rs`                                                                                                                    | `rest_common` rows 28, 29, 32 (except contract); every existing test; RPC A/B within budget                                   |
| E    | `src/rest/exec.rs`                                                                                                                                                                                                                             | `rest_exec`, `rest_common` rows 30, 31                                                                                        |
| J    | `src/rest/jobs.rs`                                                                                                                                                                                                                             | `rest_jobs_lifecycle`, `rest_jobs_io`                                                                                         |
| K    | `crates/execd-jobs` kernel events for K1-K3, their Verus proofs, mutants, Stateright models; the call sites in `src/jobs.rs`                                                                                                                   | proofs verify; mutants red; models pass; J's K-tagged tests green                                                             |
| F    | `src/rest/files.rs`, file kernel for K4                                                                                                                                                                                                        | `rest_files` (except archive), K4 tests                                                                                       |
| A    | `src/rest/archive.rs`, journal + recovery, `archive_apply` fault point in `src/fault.rs`, plus `fault::park("archive_before_commit")` so W1's test proves a same-path PUT arrived and waited (today it can only show the PUT had not answered) | archive tests, K5 tests incl. crash roll-forward; tighten `a_write_inside_a_live_upload_waits_for_its_commit` to use the park |
| O    | `src/rest/openapi.rs` (+ the generator behind a feature)                                                                                                                                                                                       | row 26; document validates; lists every route; no schema library in the default runtime graph                                 |

## The document matches the answers

`openapi.json` is checked in, so its schemas can drift from what the handlers send. The e2e helper (`tests/support/rest.rs`)
validates every REST response the suite receives (status, headers named in the document, JSON body) against the document's
response schema for that operation, and fails the test on a mismatch. Mutation: change one field in a handler's answer and in
the document separately; each turns the suite red.

## Provider legs

execd's README claims conformance "live on AWS Fargate and E2B", whose kernels (6.1.188, 6.1.158) lack things this host
has (no `children` files; ARCHITECTURE.md). The REST suite must hold there too, not only on the dev host: build the REST
test binaries and execd static (musl), run them inside a real E2B VM (`E2B_API_KEY` from `.env`; the
`test:clients:e2b` task shows how a VM is made and a static execd uploaded; opt-in, billed about $0.10/hour, one VM,
25-minute lifetime) and on Fargate, and report per-test results. A test that can't run there says why (e.g. no root),
never silently skips.

Builds and test runs go to the pooled AWS builders (`~/.cache/tmp/model-run-aws.sh`), not E2B: a pooled builder keeps
a warm target per worktree, and an E2B VM starts cold every time.

## Rules every lane follows

- REST handlers translate HTTP ↔ existing internal calls. No decision is restated in a handler: if REST needs a new decision, it goes in a kernel (DESIGN.md "New decisions").
- The RPC stays byte-for-byte: the RPC conformance test (`tests/conformance.rs`) and `tests/differential.rs` stay green.
- Performance: measure before and after with `benches/exec_compare.rs` (`EXEC_BENCH_A` = the base binary, `EXEC_BENCH_B` = the candidate, `EXEC_BENCH_A_PLAIN=1`). Budgets: p50 +5%, p95/p99 +10%, throughput −5%, RSS max(2 MiB, 10%).
- ARCHITECTURE.md and README.md updated in the same change as the behaviour.
