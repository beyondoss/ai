"""``job.wait_for_output`` against a loopback execd, sync and async, and the ``JobEnd`` union."""

from __future__ import annotations

import asyncio
import re
import time

import pytest

from beyond_execd._errors_old import EndedBeforeOutputError, InvalidRequestError
from beyond_execd._errors_old import TimeoutError as SandboxTimeout
from beyond_execd._job import end_of, info_of
from beyond_execd._match import REGEXP_WINDOW, Matcher
from beyond_execd._models_old import JobEndFrame, JobExited, JobInfoWire, JobKilled, JobLost, Pty
from beyond_execd.sandbox import AsyncSandbox, Sandbox


def scoped(url: str) -> Sandbox:
    return Sandbox.connect(url, scope=f"py-wait-{time.monotonic_ns()}")


def sh(url: str, script: str):  # type: ignore[no-untyped-def]
    return scoped(url).jobs.start("sh", ["-c", script])


def test_a_line_printed_before_the_call_counts_and_the_job_runs_on(execd_url: str) -> None:
    job = sh(execd_url, "echo listening; sleep 30")
    time.sleep(0.3)
    job.wait_for_output("listening", timeout=5)
    job.wait_for_output(re.compile(r"list\w+"), timeout=5)
    assert job.info().state == "running"
    job.kill()


def test_split_chunks_split_characters_and_stderr(execd_url: str) -> None:
    job = sh(
        execd_url,
        "printf rea; sleep 0.3; printf 'dy caf\\303'; sleep 0.3; printf '\\251\\n'; "
        "printf ste >&2; sleep 0.3; printf 'rr\\n' >&2",
    )
    job.wait_for_output("ready café", timeout=5)
    job.wait_for_output("sterr", timeout=5)
    assert job.position == 0


def test_a_terminal(execd_url: str) -> None:
    term = scoped(execd_url).jobs.start("sh", ["-c", "echo on-a-terminal"], pty=Pty(80, 24))
    term.wait_for_output("on-a-terminal", timeout=5)


def test_a_job_that_ends_first_says_how(execd_url: str) -> None:
    job = sh(execd_url, "echo booting; echo 'no port' >&2; exit 7")
    with pytest.raises(EndedBeforeOutputError) as e:
        job.wait_for_output("listening")
    assert e.value.code == "ended_before_output"
    assert isinstance(e.value.end, JobExited) and e.value.end.exit_code == 7
    assert "no port" in e.value.output
    assert e.value.dropped == 0
    assert "without printing" in str(e.value)


def test_dropped_output_is_never_called_not_printed(execd_url: str) -> None:
    job = sh(execd_url, "echo needle; head -c 20000000 /dev/zero | tr '\\0' x; echo")
    job.wait()
    with pytest.raises(EndedBeforeOutputError) as e:
        job.wait_for_output("needle")
    assert e.value.dropped > 0
    assert "may have been printed" in str(e.value)
    assert "without printing" not in str(e.value)
    assert len(e.value.output) <= 4096


def test_anchors_and_a_long_output(execd_url: str) -> None:
    job = sh(execd_url, "head -c 5000000 /dev/zero | tr '\\0' x; echo; echo ready in 42 ms")
    job.wait_for_output(re.compile(r"^ready in \d+ ms$", re.M), timeout=20)
    job = sh(execd_url, "head -c 100000 /dev/zero | tr '\\0' x; sleep 0.3; printf ready")
    for flags in (0, re.M):
        with pytest.raises(EndedBeforeOutputError):
            job.wait_for_output(re.compile("^ready", flags))


def test_timeout_and_refused_patterns(execd_url: str) -> None:
    job = sh(execd_url, "sleep 30")
    with pytest.raises(SandboxTimeout):
        job.wait_for_output("x", timeout=0.3)
    assert job.info().state == "running"
    for bad in ("", re.compile(b"x")):
        with pytest.raises(InvalidRequestError):
            job.wait_for_output(bad)
    job.kill()


def test_async(execd_url: str) -> None:
    async def main() -> None:
        sb = await AsyncSandbox.connect(execd_url, scope=f"py-await-{time.monotonic_ns()}")
        job = await sb.jobs.start("sh", ["-c", "printf rea; sleep 0.3; echo dy; sleep 30"])
        await job.wait_for_output("ready", timeout=5)
        with pytest.raises(SandboxTimeout):
            await job.wait_for_output("never", timeout=0.3)
        assert (await job.info()).state == "running"
        await job.kill()
        with pytest.raises(EndedBeforeOutputError) as e:
            await job.wait_for_output("never")
        assert isinstance(e.value.end, JobKilled)
        await sb.aclose()

    asyncio.run(main())


def test_the_end_narrows(execd_url: str) -> None:
    exited = sh(execd_url, "exit 3").wait()
    assert isinstance(exited, JobExited)
    assert (exited.type, exited.exit_code, exited.signal, exited.status) == ("exited", 3, None, 3)
    killed = sh(execd_url, "kill -KILL $$").wait()
    assert isinstance(killed, JobKilled)
    assert (killed.type, killed.exit_code, killed.signal, killed.status) == (
        "killed",
        None,
        "SIGKILL",
        137,
    )


@pytest.mark.parametrize(("state", "code"), [("ended", -1), ("lost", None)])
def test_a_job_the_sandbox_lost_is_lost(state: str, code: int | None) -> None:
    w = JobInfoWire(
        id="j",
        mark="00ff",
        command="sh",
        args=(),
        output_start=0,
        output_end=0,
        state=state,
        code=code,
        kept=True,
        num=None,
        kind=None,
        seen=0,
        started=1700000000,
        ended=1700000001,
        label="",
    )
    assert isinstance(info_of(w).end, JobLost)
    end = end_of(JobEndFrame(-1, None, 1700000001))
    assert isinstance(end, JobLost) and (end.exit_code, end.signal, end.status) == (
        None,
        None,
        None,
    )


@pytest.mark.parametrize("pattern", ["needle", re.compile("nee+dle")])
def test_what_is_held_is_bounded(pattern: str | re.Pattern[str]) -> None:
    m = Matcher(pattern)
    for _ in range(10_000):
        assert not m.push("x" * 1000)
    assert m.held <= (len(pattern) if isinstance(pattern, str) else REGEXP_WINDOW + 1)
