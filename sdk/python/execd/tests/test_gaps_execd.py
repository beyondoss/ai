"""No time limit unless the caller sets one, the parts of execd's API beyond exec (file delete, job names, output
limit, log fields and counts), and what an error says."""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import json
import os
import socket
import threading
import time
from collections.abc import Iterator

import pytest

from beyond_execd import _wire
from beyond_execd._errors_old import (
    ConflictError,
    ConnectError,
    JobExistsError,
    JobGoneError,
    NotFoundError,
    SandboxError,
    TransportError,
)
from beyond_execd._models_old import LogCalculation
from beyond_execd.sandbox import AsyncSandbox, Sandbox
from beyond_execd.transport import HttpTransport


@contextlib.contextmanager
def server(answer: bytes | None, hold_s: float = 0) -> Iterator[tuple[str, list[bytes]]]:
    """One connection at a time: reads the request, sends ``answer`` raw, holds the socket ``hold_s``."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    seen: list[bytes] = []
    stop = threading.Event()

    def serve() -> None:
        while not stop.is_set():
            try:
                conn, _ = listener.accept()
            except OSError:
                return
            with conn:
                data = b""
                while b"\r\n\r\n" not in data:
                    data += conn.recv(65536)
                head, _, body = data.partition(b"\r\n\r\n")
                length = int(head.lower().split(b"content-length: ")[1].split(b"\r\n")[0])
                while len(body) < length:
                    body += conn.recv(65536)
                seen.append(body)
                if answer is not None:
                    conn.sendall(answer)
                stop.wait(hold_s)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{listener.getsockname()[1]}/", seen
    finally:
        stop.set()
        listener.shutdown(socket.SHUT_RDWR)
        listener.close()
        thread.join(5)


HEAD = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n"
DONE = HEAD + b'{"exit_code":0,"stdout":"","stderr":""}'


def test_sends_no_limit_unless_the_caller_sets_one() -> None:
    with server(DONE) as (url, seen):
        t = HttpTransport(url)
        t.run("true")
        t.run("true", timeout_ms=5000)
    assert [json.loads(b).get("timeout_ms") for b in seen] == [None, 5000]


def test_names_the_callers_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_wire, "GRACE_S", 0.2)
    with server(None, hold_s=5) as (url, _), pytest.raises(TimeoutError) as e:
        HttpTransport(url).run("true", timeout_ms=7)
    assert "timeout_ms 7 ms" in str(e.value)


def test_a_beating_answer_that_goes_silent_is_a_dead_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_wire, "SILENCE_S", 0.3)
    with server(HEAD + b" ", hold_s=5) as (url, _):
        began = time.monotonic()
        with pytest.raises(TransportError):
            HttpTransport(url).run("true")
    assert time.monotonic() - began < 3


def failure(f: object, *args: object, **kwargs: object) -> SandboxError:
    with pytest.raises(SandboxError) as e:
        f(*args, **kwargs)  # type: ignore[operator]
    return e.value


def connect(url: str, name: str) -> Sandbox:
    return Sandbox.connect(url, scope=f"gaps-py-{os.getpid()}-{name}")


def test_deletes_files_and_directories(execd_url: str, tmp_path: object) -> None:
    sb = connect(execd_url, "del")
    d = f"{tmp_path}/d"
    sb.files.mkdir(f"{d}/a")
    sb.files.write(f"{d}/a/f", b"x")
    e = failure(sb.files.delete, d)
    assert isinstance(e, ConflictError)
    assert e.code == "directory_not_empty"
    sb.files.delete(f"{d}/a/f")
    sb.files.delete(d, recursive=True)
    assert sb.files.stat(d) is None
    assert isinstance(failure(sb.files.delete, d), NotFoundError)


def test_names_a_job_bounds_its_output_and_counts_its_lines(execd_url: str) -> None:
    sb = connect(execd_url, "name")
    start = dt.datetime.now(dt.UTC) - dt.timedelta(minutes=1)
    script = """echo '{"level":"error","ms":5}'; echo '{"level":"info","ms":7}'"""
    job = sb.jobs.start("sh", ["-c", script], name="web", retain_bytes=16 * 1024 * 1024)
    job.wait()
    info = job.info()
    assert (info.name, info.run) == ("web", 1)
    assert "level" in [f.name for f in sb.log_fields(job="web").fields]
    end = dt.datetime.now(dt.UTC) + dt.timedelta(minutes=1)
    counts = sb.log_counts(start, end, calculations=[LogCalculation("count")])
    assert counts.series[0].total == 2


def test_async_has_the_same(execd_url: str, tmp_path: object) -> None:
    async def main() -> None:
        sb = await AsyncSandbox.connect(execd_url, scope=f"gaps-py-{os.getpid()}-async")
        job = await sb.jobs.start("sh", ["-c", "echo hi"], name="aio")
        await job.wait()
        assert (await job.info()).name == "aio"
        assert (await sb.log_fields()).more is False
        now = dt.datetime.now(dt.UTC)
        counts = await sb.log_counts(now - dt.timedelta(minutes=2), now + dt.timedelta(minutes=1))
        assert counts.granularity_seconds >= 60
        await sb.files.write(f"{tmp_path}/f", b"x")
        await sb.files.delete(f"{tmp_path}/f")
        assert await sb.files.stat(f"{tmp_path}/f") is None

    asyncio.run(main())


def test_errors_say_code_hint_and_whether_to_retry(execd_url: str) -> None:
    sb = connect(execd_url, "errors")
    first = sb.jobs.start("sleep", ["30"], name="held")
    taken = failure(sb.jobs.start, "true", name="held")
    assert isinstance(taken, ConflictError)
    assert (taken.code, taken.retryable) == ("name_taken", False)
    assert "name" in (taken.hint or "")
    exists = failure(sb.jobs.start, "true", id=first.id)
    assert isinstance(exists, JobExistsError)
    assert exists.code == "job_exists"
    assert failure(sb.jobs.start, "true", retain_bytes=5).code == "invalid_retain_bytes"
    gone = failure(sb.jobs.get, "nope")
    assert isinstance(gone, JobGoneError)
    assert gone.code == "not_found"
    first.kill()


def test_a_refused_connection_is_safe_to_retry() -> None:
    e = failure(HttpTransport("http://127.0.0.1:1/").run, "true")
    assert isinstance(e, ConnectError)
    assert e.retryable
    assert e.hint
