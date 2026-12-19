## Documentation

**Keep docs in sync**: When changing code that affects documented behavior (data flows, state machines, APIs, config), update the ARCHITECTURE.md in the same commit. Stale docs are worse than no docs.

## Local Development

We use mise for running development tasks.

Search tasks:

```sh
mise tasks | grep "search"
```

**Before every push: `mise run check:fast`.** It is the cheap part of CI's `fmt` and `clippy` (dprint, `cargo fmt`, module tables, clippy `-D warnings` on the crates you changed against origin/main, `ports_lint`): about 10 seconds warm for one crate, so a formatting nit or lint fails here and not 20 minutes into a CI run. A docs-only change stops after the formatters, and CI skips its Rust jobs for it (`.github/scripts/docs-only.py`: a markdown file counts as code when anything reads it, e.g. `include_str!`, a test, or `verify/`, `sdk/`, `deploy/`).

## System Design

**IMPORTANT**: We seek the minimum effective abstraction. Elegant simplicity. Composable parts that "just work".

**Performance is a feature, not an optimization pass.**

- Do less work. The fastest code is code that doesn't run.
- Minimize allocations. Reuse where it matters.
- Parallelize only when the work itself is the bottleneck—not as a first instinct.
- Measure before you optimize, but design with performance in mind from the start.

## Operations & State

All operations that modify state—infrastructure (GlideFS, VXLAN, iptables, TAP devices) and application—**must be idempotent and atomic**.

**Idempotent**: Running an operation multiple times produces the same result as running it once.

- Check before create; don't error if it exists
- Check before destroy; don't error if it's gone
- Safe to retry after network failures or crashes

**Atomic (or safe)**: An operation either fully succeeds, fully fails, or leaves the system in a valid intermediate state that subsequent retries can recover from.

- Multi-step operations should use transactions or compensating actions
- If you can't make it atomic, make the intermediate states safe to observe

These properties are critical for crash recovery, distributed coordination, and reasoning about system behavior.

## Performance Improvement

Apply the **Theory of Constraints**: a system's throughput is limited by its single tightest bottleneck. Optimizing anything else is waste.

1. **Identify** the constraint. Profile. Trace. Measure. Don't guess — find the one thing that actually bounds throughput or latency right now.
2. **Exploit** the constraint. Squeeze maximum performance from the bottleneck with minimal change — better batching, fewer allocations, smarter scheduling. No redesigns yet.
3. **Subordinate** everything else. Non-bottleneck components should serve the constraint, not outrun it. Over-optimizing a fast path that feeds into a slow one is wasted effort.
4. **Elevate** the constraint. If exploiting isn't enough, invest in removing it — redesign, parallelize, change the algorithm, add capacity.
5. **Repeat.** The bottleneck has shifted. Go back to step 1.

The corollary: if you can't name the current constraint, you aren't ready to optimize.
