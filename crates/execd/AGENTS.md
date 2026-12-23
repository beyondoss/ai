# Working on execd

Read `ARCHITECTURE.md` before you change anything, and `docs/PROMISES.md` for what must never break.

## Tests

**Write integration tests.** Start the real `execd`, talk to it the way a client does, and check what the client sees. They live in `tests/`.

- A new behavior gets an integration test. A bug gets one that fails without the fix.
- Don't write a unit test for something an integration test can reach. Don't test private helpers, getters, serialization of our own structs, or that a mock was called.
- If a refactor that changes no behavior breaks a test, the test was wrong. Delete it.
- Before you add a test, look for the one that already covers it, and extend that.

A test inside `src/` needs a reason an integration test can't give: a race or a crash that can only be forced from inside, or a rule checked over many generated inputs. Say the reason in one line above it.

Decisions that must hold for every input live in the kernels (`crates/execd-jobs`), proven with Verus. Each has a `mut_*` feature that breaks it, and a test must fail when it is on.

Faults (a full disk, a crash halfway) belong in the simulator, `crates/execd-sim`, not in hand-written mocks.

## Code

- Use a maintained library before writing our own parser, format or algorithm.
- One file, one job. If two people can't work in a file at once, split it.
- Every effect on the machine goes through `src/fault.rs`, so the simulator can break it.
- Nothing is lost silently. Dropped output is announced, and an answer cut short says so.
- If a design was approved, build that. If it can't be built, stop and say so first.
