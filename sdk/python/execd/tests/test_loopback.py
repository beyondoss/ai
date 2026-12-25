"""The package against a real loopback execd: exec, stream, files and jobs, sync and async.

Needs the endpoint binary (``cargo build -p beyond-execd``, or ``EXECD_BIN``); skipped without it.
The shared conformance matrix is the full proof; this is what the package proves by itself.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest

from beyond_execd._errors_old import JobGoneError
from beyond_execd._jobcalls import AsyncJobCalls, JobCalls
from beyond_execd._models_old import Exit, JobAttached, JobRemoved, Signal, Stderr, Stdout
from beyond_execd.sandbox import AsyncSandbox, Sandbox


def test_connect_probes(execd_url: str) -> None:
    sb = Sandbox.connect(execd_url)
    assert sb.capabilities().read_window
    assert sb.capabilities() is sb.capabilities()  # cached


def test_exec_and_stream(execd_url: str) -> None:
    sb = Sandbox.connect(execd_url)
    r = sb.exec("sh", ["-c", "echo out; echo err >&2; exit 7"])
    assert (r.exit_code, r.stdout, r.stderr) == (7, b"out\n", b"err\n")
    raw = sb.exec("cat", stdin=b"\x00\xff bytes")  # bytes, exactly: invalid UTF-8 and NUL survive
    assert raw.stdout == b"\x00\xff bytes"

    t0 = time.monotonic()
    seen: list[tuple[float, object]] = []
    with sb.stream("sh", ["-c", "echo a; sleep 0.4; echo b >&2"]) as frames:
        for f in frames:
            seen.append((time.monotonic() - t0, f))
    assert [f for _, f in seen] == [Stdout(b"a\n"), Stderr(b"b\n"), Exit(0)]
    assert seen[1][0] - seen[0][0] > 0.2, "the first frame arrived before the command finished"


def test_stream_close_kills_the_command(execd_url: str, tmp_path: Path) -> None:
    sb = Sandbox.connect(execd_url)
    marker = tmp_path / "ticks"
    with sb.stream("sh", ["-c", f"while :; do echo x >> {marker}; sleep 0.05; done"]) as _frames:
        deadline = time.monotonic() + 5
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert marker.exists()
    time.sleep(1.0)  # the endpoint kills the group when the connection closes
    size = marker.stat().st_size
    time.sleep(0.5)
    assert marker.stat().st_size == size, "the command kept running after the stream was closed"


def test_a_signal_is_a_final_frame(execd_url: str) -> None:
    frames = list(Sandbox.connect(execd_url).stream("sh", ["-c", "kill -9 $$"]))
    assert frames[-1] == Signal(9)


def test_files(execd_url: str, tmp_path: Path) -> None:
    sb = Sandbox.connect(execd_url)
    assert sb.capabilities().read_window
    p = str(tmp_path / "f.txt")
    sb.files.write(p, bytes(range(256)))
    assert sb.files.read(p) == bytes(range(256))
    assert [e.name for e in sb.files.list(str(tmp_path))] == ["f.txt"]


def test_jobs(execd_url: str) -> None:
    sb = Sandbox.connect(execd_url)
    calls = JobCalls(sb.transport)
    scope = f"pytest{time.monotonic_ns()}"
    try:
        calls.start(scope, "a1", "sh", ["-c", "echo one; sleep 0.2; echo two; exit 5"], label="x")
        a = calls.collect(scope, "a1")
        assert (a.exit_code, a.output) == (5, b"one\ntwo\n")
        [j] = calls.list(scope)
        assert (j.id, j.state, j.code, j.label) == ("a1", "ended", 5, "x")
        calls.start(scope, "a2", "sleep", ["30"])
        assert calls.kill(scope, ["a2"]) == []
        r = calls.read(scope, "a2")
        assert (r.state, r.code, r.signal) == ("ended", 143, 15)
        # A signal and an exit of 128 + S are told apart, in read and in list.
        calls.start(scope, "a3", "sh", ["-c", "kill -9 $$"])
        calls.start(scope, "a4", "sh", ["-c", "exit 137"])
        a3, a4 = calls.collect(scope, "a3"), calls.collect(scope, "a4")
        assert (a3.exit_code, a3.signal) == (137, 9)
        assert (a4.exit_code, a4.signal) == (137, None)
        by_id = {j.id: j for j in calls.list(scope)}
        assert (by_id["a3"].code, by_id["a3"].signal) == (137, 9)
        assert (by_id["a4"].code, by_id["a4"].signal) == (137, None)
        assert calls.read(scope, "a3").signal == 9
        assert calls.read(scope, "a4").signal is None
    finally:
        calls.wipe(scope)
    assert calls.list(scope) == []


def test_job_marks(execd_url: str) -> None:
    sb = Sandbox.connect(execd_url)
    calls = JobCalls(sb.transport)
    scope = f"pytest{time.monotonic_ns()}"
    try:
        first = calls.start(scope, "m-1_a", "sh", ["-c", "printf hello"])
        a = calls.collect(scope, "m-1_a", 3, mark=first.mark)
        assert (a.attached, a.output) == (JobAttached(first.mark, 3), b"lo")
        [j] = calls.list(scope)
        assert (j.mark, j.command, j.args, j.output_end) == (
            first.mark,
            "sh",
            ("-c", "printf hello"),
            5,
        )
        assert calls.remove(scope, ["m-1_a"], marks={"m-1_a": first.mark}) == JobRemoved((), ())
        second = calls.start(scope, "m-1_a", "sleep", ["30"])
        assert second.mark != first.mark
        with pytest.raises(JobGoneError):
            calls.collect(scope, "m-1_a", mark=first.mark)
        got = calls.remove(scope, ["m-1_a"], marks={"m-1_a": first.mark})
        assert got == JobRemoved((), ("m-1_a",))
        assert calls.remove(scope, ["m-1_a"]).running == ("m-1_a",)
        quiet = calls.start(scope, "q1", "sh", ["-c", "printf hi; sleep 0.3; printf later"])
        s = calls.collect(scope, "q1", mark=quiet.mark, output=False)
        assert (s.output, s.attached is not None and s.attached.from_offset >= 0) == (b"", True)
    finally:
        calls.wipe(scope)


def test_async_sandbox(execd_url: str, tmp_path: Path) -> None:
    async def main() -> None:
        async with await AsyncSandbox.connect(execd_url) as sb:
            calls = AsyncJobCalls(sb.transport)
            assert (await sb.exec("echo", ["hi"])).stdout == b"hi\n"
            frames = [f async for f in await sb.stream("sh", ["-c", "echo a; echo b >&2"])]
            assert {Stdout(b"a\n"), Stderr(b"b\n"), Exit(0)} == set(frames)
            p = str(tmp_path / "x")
            await sb.files.write(p, b"async")
            assert await sb.files.read(p) == b"async"
            scope = f"pyasync{time.monotonic_ns()}"
            await calls.start(scope, "b1", "sh", ["-c", "echo hey; exit 1"])
            a = await calls.collect(scope, "b1")
            assert (a.exit_code, a.output) == (1, b"hey\n")
            await calls.wipe(scope)

    asyncio.run(main())
