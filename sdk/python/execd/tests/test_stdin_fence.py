"""The fault the stdin fence closes: a write held on its way arrives after the client went on. A
proxy in front of a real execd holds it, and lets it go just before the next write with bytes, so it
lands first if it can."""

from __future__ import annotations

import asyncio
import http.client
import threading
from collections.abc import Callable
from urllib.parse import urlsplit

import pytest
from fake import Conn, Fake, Seen, fake

from beyond_execd import (
    AsyncJob,
    AsyncSandbox,
    PtySize,
    Sandbox,
    StdinTakenError,
    StdinTimeoutError,
)


class Holding:
    """Passes requests on to execd. Once ``arm`` is set it holds one write with bytes."""

    def __init__(self, url: str) -> None:
        self.host = urlsplit(url).netloc
        self.arm = False
        self.arrived = threading.Event()
        self.held: Seen | None = None
        self.late: int | None = None
        self.gone = threading.Event()

    def _forward(self, seen: Seen) -> tuple[int, bytes]:
        to = http.client.HTTPConnection(self.host, timeout=20)
        try:
            kept = {
                k: v for k, v in seen.headers.items() if k in ("content-type", "idempotency-key")
            }
            to.request(seen.method, seen.target, seen.body, kept)
            got = to.getresponse()
            return got.status, got.read()
        finally:
            to.close()

    def __call__(self, conn: Conn, seen: Seen) -> bool:
        if "/stdin" in seen.target and seen.body:
            if self.arm:
                self.arm, self.held = False, seen
                self.arrived.set()
                self.gone.wait(20)
                conn.answer(self.answer, self.late or 502)
                return False
            if self.held is not None:
                late, self.held = self.held, None
                self.late, self.answer = self._forward(late)
                self.gone.set()
        status, body = self._forward(seen)
        conn.answer(body, status)
        return True

    answer = b""


def four(url: str, *, pty: bool) -> str:
    """A job that prints the first four bytes of its input, on a pipe or a terminal."""
    with Sandbox.connect(url) as sb:
        if not pty:
            return sb.jobs.start(["head", "-c", "4"], stdin=True).id
        script = "stty raw -echo; echo ready; head -c 4"
        job = sb.jobs.start(["sh", "-c", script], pty=PtySize(80, 24))
        job.wait_for_output("ready", timeout=10)
        return job.id


def printed(url: str, job: str) -> str:
    with Sandbox.connect(url) as sb:
        return sb.jobs.get(job).collect(text=True).output.replace("ready\n", "")


Case = Callable[[str, Fake, Holding, bool], None]


def timed_out(url: str, server: Fake, proxy: Holding, pty: bool) -> None:
    job = four(url, pty=pty)
    with Sandbox.connect(server.url) as sb:
        stdin = sb.jobs.get(job).stdin
        proxy.arm = True
        with pytest.raises(StdinTimeoutError) as e:
            stdin.write("old;", timeout=0.5)
        assert e.value.written == 0
        stdin.write("new;")
    assert printed(url, job) == "new;"


def cancelled(url: str, server: Fake, proxy: Holding, pty: bool) -> None:
    job = four(url, pty=pty)

    async def run() -> None:
        async with AsyncSandbox.connect(server.url) as sb:
            handle: AsyncJob = await sb.jobs.get(job)
            assert handle.stdin is not None
            proxy.arm = True
            old = asyncio.create_task(handle.stdin.write("old;"))
            await asyncio.to_thread(proxy.arrived.wait, 10)
            old.cancel()
            with pytest.raises(asyncio.CancelledError):
                await old
            await handle.stdin.write("new;")

    asyncio.run(run())
    assert printed(url, job) == "new;"


def taken_over(url: str, server: Fake, proxy: Holding, pty: bool) -> None:
    job = four(url, pty=pty)
    failed: list[BaseException] = []

    with Sandbox.connect(server.url) as sb:
        first, second = sb.jobs.get(job), sb.jobs.get(job)

        def old() -> None:
            try:
                first.stdin.write("old;")
            except StdinTakenError as e:
                failed.append(e)

        proxy.arm = True
        writer = threading.Thread(target=old)
        writer.start()
        assert proxy.arrived.wait(10)
        second.stdin.write("new;")
        writer.join(20)
    assert printed(url, job) == "new;"
    (error,) = failed
    assert isinstance(error, StdinTakenError)
    assert error.written == 0


@pytest.mark.parametrize("pty", [False, True], ids=["a pipe", "a terminal"])
@pytest.mark.parametrize("case", [timed_out, cancelled, taken_over])
def test_a_write_held_on_its_way_never_lands_late(execd_url: str, case: Case, pty: bool) -> None:
    proxy = Holding(execd_url)
    with fake(proxy) as server:
        case(execd_url, server, proxy, pty)
    assert proxy.late == 409


def test_a_new_jobs_handle_sends_one_request_a_write_and_takes_nothing(execd_url: str) -> None:
    with fake(Holding(execd_url)) as server, Sandbox.connect(server.url) as sb:
        job = sb.jobs.start(["cat"], stdin=True)
        for _ in range(20):
            job.stdin.write("x")
        sent = [s.target for s in server.requests if "/stdin" in s.target]
        assert len(sent) == 20
        assert not [t for t in sent if "take=" in t or "fence=" in t]
        job.kill()
