"""The Job handle against a loopback execd: the README's happy path, and every public call."""

from __future__ import annotations

import asyncio
import time

import pytest

from beyond_execd._errors_old import (
    InvalidRequestError,
    JobGoneError,
    JobRunningError,
    KeyConflictError,
    OutputLostError,
    StdinClosedError,
)
from beyond_execd._errors_old import TimeoutError as SandboxTimeout
from beyond_execd._models_old import Pty
from beyond_execd.jobs import AsyncPtyJob, PtyJob
from beyond_execd.sandbox import AsyncSandbox, Sandbox


def scoped(url: str) -> Sandbox:
    return Sandbox.connect(url, scope=f"py-job-{time.monotonic_ns()}")


def test_the_happy_path(execd_url: str) -> None:
    sb = scoped(execd_url)
    # The README's example, line for line.
    job = sb.jobs.start("sh", ["-c", "echo one; echo two >&2; exit 3"])
    text = b""
    for chunk in job.output():
        assert isinstance(chunk.data, bytes)
        text += chunk.data
    end = job.wait(remove=True)
    assert sorted(text.split()) == [b"one", b"two"]
    assert (end.exit_code, end.signal, end.status) == (3, None, 3)
    assert sb.jobs.list() == []


def test_chunks_carry_offsets_and_the_cursor_resumes(execd_url: str) -> None:
    sb = scoped(execd_url)
    job = sb.jobs.start("sh", ["-c", "printf aaaa; sleep 0.3; printf bbbb; sleep 0.3; printf cc"])
    first = b""
    for c in job.output():
        assert (c.offset, c.end, c.stream) == (len(first), len(first) + len(c.data), "stdout")
        first += c.data  # type: ignore[operator]
        break  # detach: the job runs on
    cursor = job.cursor
    assert cursor.startswith("j1.")
    again = sb.jobs.resume(cursor)
    assert again.mark == job.mark
    rest = b"".join(c.data for c in again.output())  # type: ignore[misc]
    assert first + rest == b"aaaabbbbcc"
    assert again.wait().exit_code == 0
    with pytest.raises(InvalidRequestError):
        sb.jobs.resume(cursor[:-1])


def test_text_mode_decodes_per_stream_and_keeps_byte_offsets(execd_url: str) -> None:
    sb = scoped(execd_url)
    job = sb.jobs.start("printf", ["h\\303\\251llo"])
    chunks = list(job.output(text=True))
    assert "".join(c.data for c in chunks) == "héllo"  # type: ignore[misc]
    assert chunks[-1].end == 6


def test_wait_is_memoized_never_kills_and_names_the_signal(execd_url: str) -> None:
    sb = scoped(execd_url)
    job = sb.jobs.start("sh", ["-c", "sleep 30"])
    with pytest.raises(SandboxTimeout) as e:
        job.wait(timeout=0.3)
    assert isinstance(e.value, TimeoutError)  # also the builtin
    assert job.info().state == "running"
    assert job.send_signal("SIGKILL") is True
    end = job.wait()
    assert (end.exit_code, end.signal, end.status) == (None, "SIGKILL", 137)
    assert job.wait() is end


def test_kill_takes_the_group_and_remove_refuses_running_and_reused(execd_url: str) -> None:
    sb = scoped(execd_url)
    job = sb.jobs.start("sh", ["-c", "sleep 60 & sleep 60"], id="sleeper")
    with pytest.raises(JobRunningError):
        job.remove()
    assert job.kill() == []
    job.wait()
    job.remove()
    job.remove()  # an id with no job: nothing to do
    sb.jobs.start("true", id="sleeper").wait()
    with pytest.raises(JobGoneError):
        job.info()
    with pytest.raises(JobGoneError):
        job.remove()
    with pytest.raises(JobGoneError):
        sb.jobs.resume(job.cursor)


def test_collect_returns_both_streams_and_remove_deletes(execd_url: str) -> None:
    sb = scoped(execd_url)
    c = sb.jobs.start("sh", ["-c", "echo out; echo err >&2"]).collect(remove=True)
    assert (c.stdout, c.stderr, c.end.exit_code) == (b"out\n", b"err\n", 0)
    assert sb.jobs.list() == []


def test_get_removeended_and_wipe(execd_url: str) -> None:
    sb = scoped(execd_url)
    a = sb.jobs.start("true", id="a")
    a.wait()
    assert sb.jobs.get("a").mark == a.mark
    with pytest.raises(JobGoneError):
        sb.jobs.get("nope")
    sb.jobs.start("sleep", ["30"], id="r")
    assert sb.jobs.remove_ended() == ["a"]
    assert [j.id for j in sb.jobs.list()] == ["r"]
    assert sb.jobs.wipe() == []
    assert sb.jobs.list() == []


def test_the_same_key_returns_the_same_job(execd_url: str) -> None:
    sb = scoped(execd_url)
    a = sb.jobs.start("sh", ["-c", "echo x"], id="k", idempotency_key="same-key")
    b = sb.jobs.start("sh", ["-c", "echo x"], id="k", idempotency_key="same-key")
    assert a.mark == b.mark
    with pytest.raises(KeyConflictError):
        sb.jobs.start("sh", ["-c", "echo y"], id="k", idempotency_key="same-key")


def test_stdin_appends_at_the_position(execd_url: str) -> None:
    sb = scoped(execd_url)
    job = sb.jobs.start("cat", id="cat", stdin=True)
    job.stdin.write("hello ")
    other = sb.jobs.get("cat")
    assert other.stdin.position() == 6
    other.stdin.write("world")
    other.stdin.close()
    assert job.collect().output == b"hello world"
    with pytest.raises(StdinClosedError):
        other.stdin.write("more")


def test_keep_and_mark_seen_and_output_from_seen(execd_url: str) -> None:
    sb = scoped(execd_url)
    job = sb.jobs.start("sh", ["-c", "printf abcdef"])
    job.wait()
    job.keep(num=7, kind="bash")
    job.mark_seen(3)
    info = job.info()
    assert (info.kept, info.num, info.kind, info.seen) == (True, 7, "bash", 3)
    assert b"".join(c.data for c in job.output(offset="seen")) == b"def"  # type: ignore[misc]


def test_a_terminal_job_has_one_stream_and_resizes(execd_url: str) -> None:
    sb = scoped(execd_url)
    job = sb.jobs.start("sh", ["-c", "echo hi; sleep 1"], pty=Pty(80, 24))
    assert isinstance(job, PtyJob)
    job.resize(100, 30)
    assert b"hi" in job.collect().output
    again = sb.jobs.get(job.id)
    assert isinstance(again, PtyJob)
    assert {c.stream for c in again.output()} == {"pty"}


def test_the_end_says_when_the_job_ended_the_same_time_info_reports(execd_url: str) -> None:
    sb = scoped(execd_url)
    job = sb.jobs.start("sh", ["-c", "exit 0"])
    end = job.wait()
    assert end.ended_at is not None and end.ended_at.timestamp() > 1_000_000_000
    info = job.info()
    assert info.ended_at == end.ended_at
    assert info.end is not None and info.end.ended_at == end.ended_at


def test_the_readmes_xterm_style_viewer(execd_url: str) -> None:
    sb = scoped(execd_url)
    # An interactive shell on a terminal.
    term = sb.jobs.start("sh", [], pty=Pty(80, 24))
    assert isinstance(term, PtyJob)
    term.stdin.write("stty size\n")
    # The viewer shows the screen until the program has answered.
    shown = b""
    for c in term.output():
        assert isinstance(c.data, bytes)
        shown += c.data
        if b"24 80" in shown:
            break
    # The viewer goes away (a closed tab, a dropped connection); the terminal runs on. It keeps its cursor.
    cursor = term.cursor
    # It comes back from the cursor, as the same terminal, and sizes it to its new window.
    view = sb.jobs.resume(cursor)
    assert isinstance(view, PtyJob)
    view.resize(120, 40)
    view.stdin.write("stty size; exit\n")
    screen = b"".join(c.data for c in view.output()).decode()  # type: ignore[misc]
    # What the program saw: 80 columns before the viewer left, 120 once it was back.
    assert b"24 80" in shown
    assert "40 120" in screen
    assert view.wait(remove=True).exit_code == 0


def test_the_readmes_xterm_style_viewer_async(execd_url: str) -> None:
    async def main() -> None:
        sb = await AsyncSandbox.connect(execd_url, scope=f"py-aterm-{time.monotonic_ns()}")
        term = await sb.jobs.start("sh", [], pty=Pty(80, 24))
        assert isinstance(term, AsyncPtyJob)
        await term.stdin.write("stty size\n")
        shown = b""
        async for c in term.output():
            assert isinstance(c.data, bytes)
            shown += c.data
            if b"24 80" in shown:
                break
        view = await sb.jobs.resume(term.cursor)
        assert isinstance(view, AsyncPtyJob)
        await view.resize(120, 40)
        await view.stdin.write("stty size; exit\n")
        screen = b"".join([c.data async for c in view.output()]).decode()  # type: ignore[misc]
        assert b"24 80" in shown
        assert "40 120" in screen
        assert (await view.wait(remove=True)).exit_code == 0
        await sb.aclose()

    asyncio.run(main())


def test_gaps_error_is_a_typed_error() -> None:
    e = OutputLostError("x", bytes=1, offset=2)
    assert (e.kind, e.bytes, e.offset) == ("output_lost", 1, 2)


def test_async_handle(execd_url: str) -> None:
    async def main() -> None:
        sb = await AsyncSandbox.connect(execd_url, scope=f"py-ajob-{time.monotonic_ns()}")
        job = await sb.jobs.start("sh", ["-c", "printf aaaa; sleep 0.3; printf bb; exit 4"])
        first = b""
        async for c in job.output():
            first += c.data  # type: ignore[operator]
            break
        again = await sb.jobs.resume(job.cursor)
        rest = b"".join([c.data async for c in again.output()])  # type: ignore[misc]
        assert first + rest == b"aaaabb"
        end = await again.wait()
        assert (end.exit_code, end.signal) == (4, None)
        with pytest.raises(SandboxTimeout):
            slow = await sb.jobs.start("sleep", ["30"])
            await slow.wait(timeout=0.3)
        assert (await slow.info()).state == "running"
        assert await slow.send_signal("SIGKILL") is True
        assert (await slow.wait()).signal == "SIGKILL"
        got = await job.collect(offset=0, remove=True)
        assert (got.output, got.end.exit_code) == (b"aaaabb", 4)
        pty = await sb.jobs.start("sh", ["-c", "echo hi; sleep 1"], pty=Pty(80, 24))
        assert isinstance(pty, AsyncPtyJob)
        await pty.resize(90, 30)
        await pty.kill()
        await sb.jobs.wipe()
        assert await sb.jobs.list() == []
        await sb.aclose()

    asyncio.run(main())
