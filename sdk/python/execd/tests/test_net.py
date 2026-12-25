"""What the client owes around ``httpx2``: hostile answers, time limits, forks, event loops,
proxies, secrets in ``repr`` and leftovers at exit. Sync and async."""

from __future__ import annotations

import asyncio
import contextlib
import os
import subprocess
import sys
import textwrap
import threading
import time
from collections.abc import Callable
from pathlib import Path

import pytest
from fake import Conn, Handler, Seen, error_body, fake, ok_exec

from beyond_execd import (
    AsyncSandbox,
    ExecdError,
    InvalidRequestError,
    ProtocolError,
    RequestTimeoutError,
    Sandbox,
    StdinTimeoutError,
    Stdout,
    TooLargeError,
    TransportError,
    _api,
)
from beyond_execd._async import exec as async_exec
from beyond_execd._async.front import AsyncDirect
from beyond_execd._async.job import AsyncJob
from beyond_execd._async.transport import AsyncTransport
from beyond_execd._endpoint import Endpoint
from beyond_execd._sync import exec as sync_exec
from beyond_execd._sync.front import Direct
from beyond_execd._sync.job import Job
from beyond_execd._sync.transport import Transport

#: Deeper than any JSON reader goes.
DEEP = b"[" * 100_000 + b"]" * 100_000
LATE = 1 << 60


def answers(body: bytes, status: int = 200, headers: tuple[str, ...] = ()) -> Handler:
    def handler(conn: Conn, seen: Seen) -> bool:
        conn.answer(body, status, headers)
        return True

    return handler


def lines(*sent: bytes) -> Handler:
    def handler(conn: Conn, seen: Seen) -> bool:
        conn.stream()
        for line in sent:
            conn.chunk(line + b"\n")
        conn.end()
        return True

    return handler


def both(handler: Handler, sync: Callable[[Sandbox], object], kind: type[BaseException]) -> None:
    with fake(handler) as server, Sandbox(Transport(Direct(server.url))) as sb, pytest.raises(kind):
        sync(sb)


def waits(handler: Handler, kind: type[BaseException]) -> None:
    with fake(handler) as server:
        transport = Transport(Direct(server.url))
        with Sandbox(transport), pytest.raises(kind):
            Job(transport, "default", "j", mark="ab12").wait(timeout=5)
    both_async(handler, "wait", kind)


def both_async(handler: Handler, call: str, kind: type[BaseException]) -> None:
    async def run(url: str) -> None:
        transport = AsyncTransport(AsyncDirect(url))
        async with AsyncSandbox(transport) as sb:
            if call == "exec":
                await sb.exec(["x"])
            elif call == "stream":
                async with sb.stream(["x"]) as frames:
                    async for _ in frames:
                        pass
            elif call == "info":
                await (await sb.jobs.get("j")).info()
            else:
                await AsyncJob(transport, "default", "j", mark="ab12").wait(timeout=5)

    with fake(handler) as server, pytest.raises(kind):
        asyncio.run(run(server.url))


# ---- 1: Retry-After ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("said", "taken"),
    [("7", 7.0), ("\u00b2", None), ("9" * 400, 86400.0), ("9" * 5000, 86400.0), ("1.5", None)],
    ids=["seconds", "superscript", "past a float", "past int", "a fraction"],
)
def test_retry_after_is_ascii_digits_capped_at_a_day(said: str, taken: float | None) -> None:
    handler = answers(error_body("overloaded"), 429, (f"Retry-After: {said}",))
    with fake(handler) as server, Sandbox(Transport(Direct(server.url))) as sb:
        with pytest.raises(ExecdError) as e:
            sb.exec(["x"])
        assert e.value.retry_after == taken


# ---- 2: hostile bodies ---------------------------------------------------------------------------


@pytest.mark.parametrize("body", [b"<html>", b"", b"null", b"{}"])
def test_only_a_204_says_that_a_change_with_no_answer_was_made(body: bytes) -> None:
    both(answers(body), lambda sb: sb.files.delete("/f"), ProtocolError)
    both(answers(body), lambda sb: sb.jobs.get("j").send_signal("SIGHUP"), ProtocolError)

    async def run(url: str) -> None:
        async with AsyncSandbox(AsyncTransport(AsyncDirect(url))) as sb:
            await sb.files.delete("/f")

    with fake(answers(body)) as server, pytest.raises(ProtocolError):
        asyncio.run(run(server.url))


def test_an_answer_past_its_limit_is_refused_and_not_held() -> None:
    def declares(mib: int, *, cut: bool = False) -> Handler:
        def handler(conn: Conn, seen: Seen) -> bool:
            conn.send(b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n{" % (mib << 20))
            if not cut:
                conn.wait_closed(30)
            return False

        return handler

    def refused(mib: int, call: Callable[[Sandbox], object]) -> None:
        with fake(declares(mib)) as server, Sandbox(Transport(Direct(server.url))) as sb:
            with pytest.raises(TooLargeError):
                call(sb)
            assert server.conns[0].closed.wait(5)

    refused(17, lambda sb: sb.jobs.list())
    refused(65, lambda sb: sb.files.list("/d"))
    refused(65, lambda sb: sb.files.search("x", path="/d"))
    # A long listing is a real one: cut short, and not refused for its size.
    both(declares(63, cut=True), lambda sb: sb.files.list("/d"), TransportError)


def test_a_deeply_nested_refusal_of_a_job_is_still_the_refusal() -> None:
    handler = answers(b'{"error":{"code":"nope"},"message":' + DEEP + b"}", 404)
    waits(handler, ExecdError)


def _row(**over: object) -> bytes:
    row = {
        "id": '"j"',
        "state": '"exited"',
        "mark": '"ab12"',
        "command": '"x"',
        "args": "[]",
        "label": '""',
        "started": "1",
        "ended": "2",
        "code": "0",
        "fenced": "false",
        "kept": "false",
        "kind": "null",
        "num": "null",
        "notify": "null",
        "seen": "0",
        "outputStart": "0",
        "outputEnd": "0",
    } | {name: str(value) for name, value in over.items()}
    return ("{" + ",".join(f'"{k}":{v}' for k, v in row.items()) + "}").encode(
        "utf-8", "surrogateescape"
    )


@pytest.mark.parametrize("member", ["started", "ended"])
def test_a_time_past_datetime_is_a_protocol_error(member: str) -> None:
    handler = answers(_row(**{member: LATE}))
    both(handler, lambda sb: sb.jobs.get("j").info(), ProtocolError)
    both_async(handler, "info", ProtocolError)


def test_a_jobs_end_past_datetime_is_a_protocol_error() -> None:
    handler = lines(b'{"attached":{"mark":"ab12","from":0}}', b'{"exit_code":0,"ended":%d}' % LATE)
    waits(handler, ProtocolError)


# ---- 3: a deadline covers what comes before the request ------------------------------------------


def _slow_token() -> str:
    time.sleep(1.5)
    return "tok"


def test_a_start_counts_the_token_function_and_then_sends_nothing() -> None:
    with fake(ok_exec) as server:
        with (
            Sandbox(Transport(Direct(server.url, token=_slow_token))) as sb,
            pytest.raises(RequestTimeoutError),
        ):
            sb.jobs.start(["x"], timeout=0.3)
        assert server.requests == []


def test_an_async_start_cuts_the_token_function() -> None:
    async def run(url: str) -> float:
        async with AsyncSandbox(AsyncTransport(AsyncDirect(url, token=_slow_token))) as sb:
            began = time.monotonic()
            with pytest.raises(RequestTimeoutError):
                await sb.jobs.start(["x"], timeout=0.3)
            return time.monotonic() - began

    with fake(ok_exec) as server:
        assert asyncio.run(run(server.url)) < 1.0
        assert server.requests == []


def test_an_exec_counts_the_token_function(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sync_exec, "_GRACE", 0.0)
    monkeypatch.setattr(async_exec, "_GRACE", 0.0)

    async def run(url: str) -> None:
        async with AsyncSandbox(AsyncTransport(AsyncDirect(url, token=_slow_token))) as sb:
            await sb.exec(["x"], timeout=0.3)

    with fake(ok_exec) as server:
        with (
            Sandbox(Transport(Direct(server.url, token=_slow_token))) as sb,
            pytest.raises(RequestTimeoutError),
        ):
            sb.exec(["x"], timeout=0.3)
        with pytest.raises(RequestTimeoutError):
            asyncio.run(run(server.url))
        assert server.requests == []


def _mute(conn: Conn, seen: Seen) -> bool:
    conn.wait_closed(30)
    return False


def test_a_start_and_a_write_do_not_wait_past_their_time_for_the_proof() -> None:
    """The one request that proves ``/v1`` is never answered."""

    async def run(url: str) -> None:
        transport = AsyncTransport(AsyncDirect(url))
        async with AsyncSandbox(transport) as sb:
            with pytest.raises(RequestTimeoutError):
                await sb.jobs.start(["x"], timeout=0.5)
            job = AsyncJob(transport, "default", "j", mark="ab12", fresh_stdin=True)
            with pytest.raises(StdinTimeoutError) as e:
                await job.stdin.write(b"abc", timeout=0.5)
            assert e.value.written == 0

    with fake(_mute) as server:
        began = time.monotonic()
        transport = Transport(Direct(server.url))
        with Sandbox(transport) as sb:
            with pytest.raises(RequestTimeoutError):
                sb.jobs.start(["x"], timeout=0.5)
            job = Job(transport, "default", "j", mark="ab12", fresh_stdin=True)
            with pytest.raises(StdinTimeoutError) as e:
                job.stdin.write(b"abc", timeout=0.5)
            assert e.value.written == 0
        asyncio.run(run(server.url))
        assert time.monotonic() - began < 4


# ---- 5: a fork -----------------------------------------------------------------------------------


def in_a_child(work: Callable[[], object]) -> None:
    pid = os.fork()
    if pid == 0:
        try:
            work()
            os._exit(0)
        except BaseException as e:
            print(repr(e), file=sys.stderr, flush=True)
            os._exit(1)
    assert os.waitpid(pid, 0)[1] == 0


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_a_forked_child_finds_stdin_free() -> None:
    asked = threading.Event()

    def writes(conn: Conn, seen: Seen) -> bool:
        if seen.method == "GET":
            conn.answer(b'{"jobs":[]}')
        elif not asked.is_set():
            asked.set()
            conn.wait_closed(30)
            return False
        else:
            conn.answer(b'{"written":1,"closed":false,"fence":1}')
        return True

    with fake(writes) as server, contextlib.closing(Transport(Direct(server.url))) as transport:
        job = Job(transport, "default", "j", mark="ab12", fresh_stdin=True)

        def held() -> None:
            with pytest.raises(ExecdError):
                job.stdin.write(b"a", timeout=3)

        writer = threading.Thread(target=held)
        writer.start()
        assert asked.wait(5)
        in_a_child(lambda: job.stdin.write_at(0, b"x", timeout=1))
        writer.join()


def _waits(conn: Conn, seen: Seen) -> bool:
    conn.stream()
    conn.chunk(b'{"stdout":"eA=="}\n')
    conn.wait_closed(30)
    return False


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_a_child_reading_the_parents_stream_is_not_told_it_ended() -> None:
    with fake(_waits) as server, contextlib.closing(Transport(Direct(server.url))) as transport:
        op = _api.exec_(_api.ExecRequest(command="x", stream=True))
        with transport.stream(op) as stream:
            assert stream.next_frame() is not None

            def read() -> None:
                with pytest.raises(TransportError, match="parent"):
                    stream.read()

            in_a_child(read)


# ---- 6: event loops ------------------------------------------------------------------------------


def test_the_async_client_works_under_a_second_loop_and_in_two_at_once() -> None:
    both_in = threading.Barrier(2, timeout=10)

    async def once(sb: AsyncSandbox, meet: bool) -> bytes:
        first = (await sb.exec(["x"])).stdout
        if meet:
            both_in.wait()
        return first + (await sb.exec(["x"])).stdout

    with fake(ok_exec) as server:
        sb = AsyncSandbox(AsyncTransport(AsyncDirect(server.url)))
        assert asyncio.run(once(sb, False)) == b"hihi"
        assert asyncio.run(once(sb, False)) == b"hihi"
        got: list[bytes] = []
        threads = [
            threading.Thread(target=lambda: got.append(asyncio.run(once(sb, True))))
            for _ in range(2)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(20)
        assert got == [b"hihi", b"hihi"]


# ---- 7: repr -------------------------------------------------------------------------------------


def test_no_generated_request_shows_a_secret() -> None:
    secret = "SECRETSECRET"
    notify = _api.JobPatchNotify(url=f"https://h/?k={secret}", token=secret)
    shown = [
        notify,
        _api.JobPatch(notify=notify, mark="ab12"),
        _api.ExecRequest(command="x", env={"A": secret}, stdin=secret),
        _api.JobStartRequest(id="j", command="x", env={"A": secret}),
    ]
    for request in shown:
        assert secret not in repr(request)
    assert "command='x'" in repr(shown[2])
    assert "env=None" in repr(_api.ExecRequest(command="x"))


# ---- 8: a cancelled read of a stream -------------------------------------------------------------


def test_a_cancelled_read_of_a_stream_is_not_taken_for_its_end() -> None:
    async def run(url: str) -> None:
        async with AsyncSandbox(AsyncTransport(AsyncDirect(url))) as sb, sb.stream(["x"]) as frames:
            assert await anext(frames) == Stdout(b"x")
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(anext(frames), 0.2)
            with pytest.raises(InvalidRequestError):
                async for _ in frames:
                    pass

    with fake(_waits) as server:
        asyncio.run(run(server.url))


# ---- 9: loopback ---------------------------------------------------------------------------------


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost"])
def test_loopback_never_goes_through_the_environments_proxy(
    host: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def run(url: str) -> None:
        async with AsyncSandbox(AsyncTransport(AsyncDirect(url, token="tok"))) as sb:
            await sb.exec(["x"])

    with fake(ok_exec) as proxy, fake(ok_exec) as server:
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
            monkeypatch.delenv(name, raising=False)
            monkeypatch.delenv(name.lower(), raising=False)
        monkeypatch.setenv("HTTP_PROXY", proxy.url)
        monkeypatch.setenv("ALL_PROXY", proxy.url)
        url = f"http://{host}:{server.port}/"
        with Sandbox(Transport(Direct(url, token="tok"))) as sb:
            sb.exec(["x"])
        asyncio.run(run(url))
        assert proxy.requests == []
        assert len(server.requests) == 2


@pytest.mark.parametrize(
    ("url", "pattern"),
    [
        ("http://127.9.8.7:1/", "all://127.9.8.7"),
        ("http://[::1]:1/", "all://[::1]"),
        ("http://LocalHost/", "all://localhost"),
        ("http://128.0.0.1/", None),
        ("http://localhost.example/", None),
    ],
)
def test_what_is_loopback(url: str, pattern: str | None) -> None:
    assert Endpoint(url).loopback == pattern


# ---- 10: nothing is left at exit -----------------------------------------------------------------

LEFTOVERS = """
import asyncio, gc, sys
from beyond_execd import AsyncSandbox, Sandbox
from beyond_execd._async.front import AsyncDirect
from beyond_execd._sync.front import Direct
from beyond_execd._async.transport import AsyncTransport
from beyond_execd._sync.transport import Transport

url = sys.argv[1]
never_closed = Sandbox(Transport(Direct(url)))
never_closed.exec(["x"])
dropped = Sandbox(Transport(Direct(url)))
dropped.exec(["x"])
del dropped
gc.collect()

async def use(sb):
    await sb.exec(["x"])

kept = AsyncSandbox(AsyncTransport(AsyncDirect(url)))
asyncio.run(use(kept))
asyncio.run(use(kept))

async def drop():
    await use(AsyncSandbox(AsyncTransport(AsyncDirect(url))))
    gc.collect()
    await asyncio.sleep(0.05)

asyncio.run(drop())
gc.collect()
print("done")
"""


def test_nothing_warns_at_exit() -> None:
    with fake(ok_exec) as server:
        ran = subprocess.run(
            [
                sys.executable,
                "-X",
                "dev",
                "-W",
                "error",
                "-c",
                textwrap.dedent(LEFTOVERS),
                server.url,
            ],
            capture_output=True,
            text=True,
            timeout=60,
            env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")},
        )
    assert (ran.returncode, ran.stdout) == (0, "done\n"), ran.stderr
    # Dev mode also reports a slow step of the loop, which a busy machine has.
    assert "Warning" not in ran.stderr and "Exception ignored" not in ran.stderr, ran.stderr
