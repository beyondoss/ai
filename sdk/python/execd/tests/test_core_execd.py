"""The core against a real execd, sync and async."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest

from beyond_execd import (
    AsyncSandbox,
    CommandFailedError,
    Exit,
    Frame,
    InvalidRequestError,
    Killed,
    Sandbox,
    ShellExit,
    Stderr,
    Stdout,
    TimedOut,
    TooLargeError,
)

BYTES = bytes(range(256))
ECHO = ["sh", "-c", 'cat; echo err >&2; printf %s "$A"; exit 3']


def test_exec(execd_url: str) -> None:
    with Sandbox.connect(execd_url) as sb:
        r = sb.exec(ECHO, stdin=BYTES, env={"A": "é"})
        assert (r.exit_code, r.stdout, r.stderr) == (3, BYTES + "é".encode(), b"err\n")
        assert not r.ok and not r.timed_out and r.argv == tuple(ECHO)
        with pytest.raises(CommandFailedError) as e:
            r.check()
        assert e.value.result is r
        assert sb.shell("pwd | cat", cwd="/", check=True).stdout_text == "/\n"
        big = b"x" * (3 * 1024 * 1024)
        assert sb.exec(["cat"], stdin=big).stdout == big
        late = sb.exec(["sleep", "5"], timeout=0.3)
        assert late.timed_out and late.exit_code == 124
        with pytest.raises(TooLargeError):
            sb.exec(["head", "-c", "17000000", "/dev/zero"])
        with pytest.raises(InvalidRequestError):
            sb.exec(["x"], env={"1": "x"})


def test_exec_async(execd_url: str) -> None:
    async def run() -> None:
        async with AsyncSandbox.connect(execd_url) as sb:
            r = await sb.exec(ECHO, stdin=BYTES, env={"A": "é"})
            assert (r.exit_code, r.stdout, r.stderr) == (3, BYTES + "é".encode(), b"err\n")
            assert (await sb.shell("pwd", cwd="/", check=True)).stdout_text == "/\n"
            late = await sb.exec(["sleep", "5"], timeout=0.3)
            assert late.timed_out
            with pytest.raises(CommandFailedError):
                await sb.exec(["false"], check=True)
            many = await asyncio.gather(*(sb.exec(["echo", str(i)]) for i in range(32)))
            assert [r.stdout for r in many] == [f"{i}\n".encode() for i in range(32)]

    asyncio.run(run())


def _joined(frames: list[Frame]) -> tuple[bytes, bytes, list[Frame]]:
    out = b"".join(f.data for f in frames if isinstance(f, Stdout))
    err = b"".join(f.data for f in frames if isinstance(f, Stderr))
    return out, err, [f for f in frames if not isinstance(f, (Stdout, Stderr, ShellExit))]


SPEAK = ["sh", "-c", "head -c 300000 /dev/zero; echo e >&2; exit 2"]


def test_stream(execd_url: str) -> None:
    with Sandbox.connect(execd_url) as sb:
        with sb.stream(SPEAK) as frames:
            assert _joined(list(frames)) == (bytes(300000), b"e\n", [Exit(2)])
        with sb.stream(["sh", "-c", "kill -9 $$"]) as frames:
            assert list(frames)[-1] == Killed(9)
        with sb.stream(["sleep", "5"], timeout=0.3) as frames:
            assert list(frames)[-1] == TimedOut()
        with sb.stream(["sh", "-c", 'printf %s "$A"'], env={"A": "1"}) as frames:
            assert _joined(list(frames))[0] == b"1"


def test_stream_async(execd_url: str) -> None:
    async def run() -> None:
        async with AsyncSandbox.connect(execd_url) as sb, sb.stream(SPEAK) as frames:
            assert _joined([f async for f in frames]) == (bytes(300000), b"e\n", [Exit(2)])

    asyncio.run(run())


def _marker(tmp_path: Path, name: str) -> tuple[list[str], Path]:
    path = tmp_path / name
    return ["sh", "-c", f"echo go; sleep 1; touch {path}; sleep 30"], path


def test_leaving_a_stream_kills_the_command(execd_url: str, tmp_path: Path) -> None:
    argv, sync_path = _marker(tmp_path, "sync")
    aargv, async_path = _marker(tmp_path, "async")
    with Sandbox.connect(execd_url) as sb, sb.stream(argv) as frames:
        next(iter(frames))

    async def run() -> None:
        async with AsyncSandbox.connect(execd_url) as sb, sb.stream(aargv) as frames:
            async for _ in frames:
                break

    asyncio.run(run())
    time.sleep(2)
    assert not sync_path.exists() and not async_path.exists()
