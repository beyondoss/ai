# beyond-job-client-ffi

The job client's kernel (`crates/job-client`) behind a C ABI, for the SDKs that cannot link Rust: one WASM module for
TypeScript (`sdk/ts/sandbox/src/kernel/wasm.ts`, inlined as base64) and one native library for Python's `ctypes`
(`sdk/python/sandbox/src/beyond_sandbox/_kernel.py`; the shell is `_held.py`).

It holds **no logic**. Each export decodes its bytes, makes one call into the proven function, and encodes the answer.
`tests/no_decision.rs` fails if a source here grows a branch, a loop, a comparison, arithmetic, a three-digit number or a
constant of the kernel, if an export is anything but one `io(.., codec::<fn>)` call, or if the crate reaches into the kernel
by any path but its proven functions and its types. It is outside the Verus run (`.github/scripts/verify-kernels.sh`).

## ABI (version 9)

All exports take `(in_ptr, in_len, out_ptr, out_cap)` and return the answer's length, or a negative code: `-1` bad input
(cut short, unknown tag, not a mark), `-2` the output buffer is too small, `-3` the cursor's fields are not a cursor. A
native caller passes its own buffers (`ctypes.create_string_buffer`); a WASM host writes into memory from `jc_alloc(n)` /
`jc_free(p, n)`. Nothing is kept between calls: the state is a value the caller holds and passes back. All integers are
little endian; a mark is 33 bytes (its length, then 32); a state is 96 opaque bytes that only the kernel makes.

| Export                | Input                                                                                                                              | Answer                                                                                   |
| --------------------- | ---------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `jc_abi_version`      | none (returns `u32`)                                                                                                               | the layout version of this table                                                         |
| `jc_state_for_start`  | `key u64, mode u8, remove_on_exit u8, beat_s u32, stdin_open, pty_open, key_sent, kept, cols u16, rows u16`                        | a state                                                                                  |
| `jc_state_for_attach` | `mark, offset u64, mode, remove_on_exit, beat_s, term u8, cols u16, rows u16`                                                      | a state                                                                                  |
| `jc_state_for_cursor` | `mode, remove_on_exit, beat_s u32, term u8, cols u16, rows u16, cursor bytes`                                                      | a state                                                                                  |
| `jc_step`             | `state, event, now_ms u64, draw u32`                                                                                               | `state, n u8, action * n`                                                                |
| `jc_write_state`      | `at opt, len u64, take u8, fence opt` (`opt`: a flag byte, then the `u64` when it is 1; no `at`: the take says where)              | a stdin write's state (40 bytes)                                                         |
| `jc_write_step`       | `wstate, now_ms u64, draw u32, wevent`                                                                                             | `wstate, n u8, waction * n`                                                              |
| `jc_classify`         | `op u8 (start, attach, remove, other), status u16`                                                                                 | `0` go on, `1` retry, `2 fault` stop                                                     |
| `jc_authority`        | `status u16, code_flag u8 (+ code u64 when 1), message, code_text, sandbox_id, ours` (each of the four a `u16` length, then bytes) | `u8`: `0` not the backend's own word, `1` the sandbox is gone, `2` the session has ended |
| `jc_silence_ms`       | `beat_s u32`                                                                                                                       | `u64` ms                                                                                 |
| `jc_cursor_of`        | `state, scope_len u8, scope, id`                                                                                                   | the cursor string                                                                        |
| `jc_decode_cursor`    | the cursor string                                                                                                                  | `[len u8, bytes]` for scope, id, mark, then offset u64; `BAD_CURSOR` for anything else   |

A write's event is tagged `Go` 0, `Answered` 1 (`status u16, retry_after_s u32, authority u8, closed u8, written opt, fence opt, the refusal's error text to the end`), `Broke` 2, `Tick` 3, `Close` 4; its actions `Send` 0 (`at u64, fence` as nine bytes), `Sleep` 1, `Done` 2, `Fail` 3 (`fault u8, status u16, held` as nine bytes), `Take` 4. Events, frames and actions are tagged in the order `job_client::step` declares them (but for the event `Unreached`, 9, the event `Resize{cols u16, rows u16}`, 10, the action `Resize{cols u16, rows u16}`, 15, and the others listed in `codec.rs`); `src/codec.rs` is the layout.

## Build

`build.sh` builds `wasm32-unknown-unknown` (release, the compiler pinned in `toolchain`, `opt-level = s`, LTO, `panic = abort`, paths remapped) and writes
`sdk/ts/sandbox/src/kernel/wasm.ts` and `kernel.src.sha256` (the hash of this crate's and the kernel's sources). The
TypeScript test `kernel.test.ts` fails when a source changed and `build.sh` did not run; CI runs `build.sh --check`, which
rebuilds and fails when the committed bytes differ. `build-native.sh` builds the same crate as a native `cdylib` for Python's `ctypes`
(`sdk/python/sandbox/src/beyond_sandbox/_native/`, untracked, with the same source hash beside it; `mise run build:py-kernel`).
A wheel build (`sdk/python/sandbox/hatch_build.py`, run by cibuildwheel in `.github/workflows/sdk-python-wheels.yml`) runs the
same script for each platform: linux x86_64 and aarch64 (manylinux and musllinux), macOS x86_64 and arm64, windows x86_64.
`source-hash.sh` is the one definition of the hash; `kernel.test.ts` and `tests/test_kernel.py` recompute it.

The module is about 35 KB (14 KB gzipped), has no imports, and loads (decode, compile, instantiate) in under 1 ms on Node 24.
