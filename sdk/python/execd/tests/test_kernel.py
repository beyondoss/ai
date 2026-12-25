"""The native kernel from Python: the library is the one the sources build, and its ABI works through ctypes."""

from __future__ import annotations

import ctypes
import hashlib
import resource
import struct
from pathlib import Path

import pytest

from beyond_execd import _kernel as K
from beyond_execd.errors import ProtocolError

REPO = Path(__file__).resolve().parents[4]
CRATES = REPO / "crates"


def sources_hash() -> str:
    """``crates/job-client-ffi/source-hash.sh`` in Python: this crate and the kernel, by content."""
    names = ["job-client-ffi/toolchain", "job-client-ffi/Cargo.toml", "job-client/Cargo.toml"]
    for crate in ("job-client-ffi", "job-client"):  # each crate's sources in byte order
        names += sorted(
            f"{crate}/src/{p.name}" for p in (CRATES / crate / "src").iterdir() if p.suffix == ".rs"
        )
    h = hashlib.sha256()
    for n in names:
        h.update((CRATES / n).read_bytes())
    return h.hexdigest()


def test_the_library_is_built_from_the_sources_beside_it() -> None:
    """A source changed and ``mise run build:py-kernel`` did not run: the library is not what is proven."""
    assert (CRATES / "job-client").is_dir(), "a checkout of the repository"
    pin = K.library_path().parent / "kernel.src.sha256"
    assert pin.is_file(), f"{pin} is missing: build the kernel with `mise run build:py-kernel`"
    assert pin.read_text().strip() == sources_hash()


def test_the_typescript_module_and_this_library_are_built_from_the_same_sources() -> None:
    ts = REPO / "sdk/ts/sandbox/src/kernel/kernel.src.sha256"
    assert ts.read_text().strip() == sources_hash()


def test_the_abi_is_the_one_this_codec_speaks() -> None:
    K.load()  # refuses another ABI
    assert ctypes.CDLL(str(K.library_path())).jc_abi_version() == K.ABI_VERSION


def test_it_classifies_one_table_for_every_status() -> None:
    k = K.load()
    assert k.classify("attach", 200) == K.Class("ok")
    assert k.classify("attach", 429) == K.Class("retry")
    assert k.classify("attach", 404) == K.Class("terminal", "job_gone")
    assert k.classify("start", 409) == K.Class("terminal", "job_exists")
    assert k.classify("start", 507) == K.Class("terminal", "disk_full")
    assert k.classify("attach", 401) == K.Class("terminal", "auth")
    assert k.classify("remove", 404) == K.Class("ok")


def test_the_silence_limit_follows_the_heartbeat() -> None:
    k = K.load()
    assert [k.silence_ms(b) for b in (0, 1, 10, 11, 60, 240)] == [
        30_000, 30_000, 30_000, 32_000, 130_000, 490_000,
    ]  # fmt: skip


def test_a_state_resumed_from_a_cursor_reopens_at_its_offset_and_mark() -> None:
    k = K.load()
    s = k.state_for_attach("00ff1a", 4096, K.Policy())
    cursor = k.cursor_of(s, "sess-1", "a1b2c3")
    assert cursor.startswith("j1.sess-1.a1b2c3.00ff1a.0000000000001000.")
    _, actions = k.step(k.state_for_cursor(cursor, K.Policy()), K.Event.GO, 0, 0)
    assert actions == [K.OpenAttach(4096, "00ff1a", 30_000)]
    with pytest.raises(ProtocolError):
        k.state_for_cursor(cursor[:-1], K.Policy())
    with pytest.raises(ProtocolError):
        k.state_for_attach("not hex", 0, K.Policy())


def test_an_input_longer_than_the_buffer_is_refused_and_the_library_is_unharmed() -> None:
    k = K.load()
    for n in (1024 - 5, 1024 - 4, 5000, 70_000):
        with pytest.raises(ProtocolError):
            k.state_for_cursor("j1." + "a" * n, K.Policy())
    s = k.state_for_attach("00ff1a", 7, K.Policy())
    assert k.step(s, K.Event.GO, 0, 0)[1] == [K.OpenAttach(7, "00ff1a", 30_000)]


def test_a_mark_longer_than_32_is_refused_by_the_codec() -> None:
    with pytest.raises(ProtocolError):
        K.Frame.started("a" * 33, stdin=False)


def test_every_action_the_kernel_makes_decodes() -> None:
    """Drive a start through its life and look at every action tag the kernel can say."""
    k = K.load()
    s = k.state_for_start(7, K.Policy(stdin_open=True))
    seen: set[type] = set()
    now = 1_000
    for ev in (
        K.Event.GO,
        K.Event.answered(200, 0),
        K.Event.frame(K.Frame.started("00ff1a", stdin=True)),
        K.Event.frame(K.Frame.output(3)),
        K.Event.frame(K.Frame.gap(2)),
        K.Event.frame(K.Frame.shell_exit(1)),
        K.Event.BROKE,
        K.Event.TICK,
        K.Event.answered(503, 1),
        K.Event.TICK,
        K.Event.answered(200, 0),
        K.Event.frame(K.Frame.attached("00ff1a", 3)),
        K.Event.frame(K.Frame.exit(0, 0)),
        K.Event.EXIT_TAKEN,
    ):
        s, acts = k.step(s, ev, now, 0)
        seen |= {type(a) for a in acts}
        now += 100_000  # past every backoff
    assert {
        K.Start,
        K.OpenAttach,
        K.Started,
        K.Deliver,
        K.ShellExit,
        K.Sleep,
        K.DeliverExit,
    } <= seen
    assert K.Finish in seen


def test_nothing_leaks_across_20000_calls() -> None:
    k = K.load()
    s = k.state_for_attach("00ff1a", 0, K.Policy())
    ev = K.Event.frame(K.Frame.HEARTBEAT)
    for i in range(1000):  # warm the allocator
        k.step(s, ev, i, i)
    before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    for i in range(20_000):
        k.step(s, ev, i, i)
        k.classify("attach", 429)
    after = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    assert after - before < 4096, f"maxrss grew {after - before} KiB over 40 000 calls"


def test_a_step_costs_microseconds_not_milliseconds() -> None:
    import time

    k = K.load()
    s = k.state_for_attach("00ff1a", 0, K.Policy())
    ev = K.Event.frame(K.Frame.output(1000))
    t0 = time.perf_counter()
    for i in range(5000):
        k.step(s, ev, i, i)
    per_step_us = (time.perf_counter() - t0) / 5000 * 1e6
    assert per_step_us < 200, f"{per_step_us:.1f} us per step"


def test_the_frame_encodings_are_the_codec_layout() -> None:
    assert K.Frame.output(5) == b"\2" + struct.pack("<Q", 5)
    assert K.Frame.exit(-1, 9) == b"\5" + struct.pack("<ii", -1, 9)
    assert K.Frame.started("ab", stdin=True) == b"\1\2ab" + b"\0" * 30 + b"\1\0\0"
    assert (
        K.Frame.started("ab", stdin=False, pty=False, key=True)
        == b"\1\2ab" + b"\0" * 30 + b"\0\0\1"
    )
    assert K.Frame.started("ab", stdin=False, pty=True) == b"\1\2ab" + b"\0" * 30 + b"\0\1\0"


def test_the_kernel_reads_a_cursor_and_refuses_a_malformed_one() -> None:
    k = K.load()
    cursor = k.cursor_of(k.state_for_attach("00ff1a", 4096, K.Policy()), "sc", "id1")
    assert k.decode_cursor(cursor) == ("sc", "id1", "00ff1a", 4096)
    for bad in (cursor[:-1], cursor + "0", "", "j1.x", cursor.replace("id1", "id2")):
        with pytest.raises(ProtocolError):
            k.decode_cursor(bad)


# ---- the terminal's size (ResizeOnOpen) -----------------------------------------------------------

_M = "00ff1a"


def _opened(term: bool, cols: int = 0, rows: int = 0) -> tuple[K.Kernel, bytes]:
    k = K.load()
    state, _ = k.step(
        k.state_for_attach(_M, 0, K.Policy(term=term, cols=cols, rows=rows)), K.Event.GO, 0, 0
    )
    state, _ = k.step(state, K.Event.answered(200, 0), 0, 0)
    return k, state


_ATTACHED = K.Event.frame(K.Frame.attached(_M, 0))


def test_a_reattach_sends_the_held_size_first_before_the_consumer_is_told_of_the_attach() -> None:
    k, state = _opened(True, 80, 24)
    _, actions = k.step(state, _ATTACHED, 0, 0)
    assert actions == [K.Resize(80, 24), K.Attached(_M, 0)]


def test_a_size_set_while_the_stream_is_down_is_held_and_sent_at_the_reattach_the_last_wins() -> (
    None
):
    k, state = _opened(True, 80, 24)
    state, _ = k.step(state, K.Event.BROKE, 0, 0)
    for cols, rows in ((100, 30), (120, 40)):
        state, actions = k.step(state, K.Event.resize(cols, rows), 0, 0)
        assert actions == []
    state, actions = k.step(state, K.Event.TICK, 1_000_000, 0)
    assert [type(a).__name__ for a in actions] == ["OpenAttach"]
    state, _ = k.step(state, K.Event.answered(200, 0), 0, 0)
    _, actions = k.step(state, _ATTACHED, 0, 0)
    assert actions[0] == K.Resize(120, 40)


def test_a_size_set_while_the_stream_is_up_is_sent_at_once() -> None:
    k, state = _opened(True, 80, 24)
    state, _ = k.step(state, _ATTACHED, 0, 0)
    _, actions = k.step(state, K.Event.resize(100, 30), 0, 0)
    assert actions == [K.Resize(100, 30)]


def test_a_plain_job_sends_no_size_and_a_size_outside_the_bounds_changes_nothing() -> None:
    k, state = _opened(False)
    state, actions = k.step(state, _ATTACHED, 0, 0)
    assert actions == [K.Attached(_M, 0)]
    _, actions = k.step(state, K.Event.resize(100, 30), 0, 0)
    assert actions == []
    k, state = _opened(True, 80, 24)
    state, _ = k.step(state, _ATTACHED, 0, 0)
    for cols, rows in ((0, 30), (80, 1025)):
        state, actions = k.step(state, K.Event.resize(cols, rows), 0, 0)
        assert actions == []
