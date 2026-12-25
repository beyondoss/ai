"""One test for each fault the network layer and what reads its answers must not have."""

from __future__ import annotations

import asyncio
import signal
import socket
import threading
import time
import traceback
from collections.abc import Generator

import pytest
from fake import Conn, Seen, fake, ok_exec
from test_core import client, in_a_child, interrupted_after, silent_stream

from beyond_execd import (
    ExecdError,
    InvalidRequestError,
    ProtocolError,
    RequestTimeoutError,
    Sandbox,
    Stdout,
    TransportError,
    _api,
)
from beyond_execd._async import exec as async_exec
from beyond_execd._async.sandbox import AsyncSandbox
from beyond_execd._async.transport import AsyncTransport
from beyond_execd._sync.job import PipedJob
from beyond_execd._sync.transport import Refusal, Transport

TOKEN = "tok-SECRETSECRET"
#: Big enough that a socket nobody reads cannot take it.
STDIN = b"\x00SECRETSECRET" * 600_000


def refused_with(header: str) -> Refusal:
    def busy(conn: Conn, seen: Seen) -> bool:
        # latin-1, so that "\xb2" arrives as one byte: `Conn.answer` would send UTF-8.
        conn.send(
            f"HTTP/1.1 503 x\r\nContent-Length: 0\r\nRetry-After: {header}\r\n\r\n".encode(
                "latin-1"
            )
        )
        return True

    with fake(busy) as server:
        got = Transport(server.url).try_open(_api.list_jobs())
    assert isinstance(got, Refusal)
    return got


@pytest.mark.parametrize(
    ("header", "wait"),
    [
        ("7", 7.0),
        ("007", 7.0),
        ("\xb2", None),
        ("9" * 400, 86400.0),
        ("4294967296", 86400.0),
        ("Fri, 31 Dec 1999 23:59:59 GMT", None),
        ("1.5", None),
    ],
)
def test_retry_after_is_ascii_seconds_up_to_a_day(header: str, wait: float | None) -> None:
    assert refused_with(header).retry_after == wait


#: In a field nobody reads: skipping it is what recurses.
DEEP = b'"z":' + b"[" * 100_000 + b"]" * 100_000


@pytest.mark.parametrize("status", [200, 500], ids=["answer", "refusal"])
def test_an_answer_nested_too_deep_is_an_error_of_ours(status: int) -> None:
    def deep(conn: Conn, seen: Seen) -> bool:
        said = b'"jobs":[]' if status == 200 else b'"error":{"code":"x"}'
        conn.answer(b"{" + said + b"," + DEEP + b"}", status)
        return True

    with fake(deep) as server, pytest.raises(ExecdError):
        Transport(server.url).send(_api.list_jobs())


def test_a_frame_nested_too_deep_is_a_protocol_error() -> None:
    def deep(conn: Conn, seen: Seen) -> bool:
        conn.stream()
        conn.chunk(b"{" + DEEP + b"}\n")
        conn.end()
        return True

    with (
        fake(deep) as server,
        client(server.url) as sb,
        pytest.raises(ProtocolError),
        sb.stream(["x"]) as frames,
    ):
        list(frames)


@pytest.mark.parametrize("field", ["started", "ended"])
def test_a_jobs_time_that_no_datetime_holds_is_a_protocol_error(field: str) -> None:
    row = (
        b'{"id":"j","label":"","state":"running","mark":"ab","command":"x","args":[],"code":null,'
        b'"started":1,"ended":0,"fenced":false,"kept":false,"kind":null,"num":null,'
        b'"outputStart":0,"outputEnd":0,"seen":0,"notify":null}'
    )
    assert _api.get_job("j").answer(row)
    bad = row.replace(
        f'"{field}":{1 if field == "started" else 0}'.encode(), f'"{field}":{10**17}'.encode()
    )
    assert bad != row

    def answers(conn: Conn, seen: Seen) -> bool:
        conn.answer(bad)
        return True

    with fake(answers) as server:
        job = PipedJob(Transport(server.url), "default", "j", mark="ab")
        with pytest.raises(ProtocolError):
            job.info()


def test_a_request_holding_a_secret_does_not_show_it() -> None:
    shown = repr(
        [
            _api.JobPatchNotify(url="http://h/?k=SECRETSECRET", token="SECRETSECRET"),
            _api.ExecRequest(command="x", env={"A": "SECRETSECRET"}, stdin="SECRETSECRET"),
            _api.JobStartRequest(id="j", command="x", env={"A": "SECRETSECRET"}),
        ]
    )
    assert "SECRETSECRET" not in shown and "command='x'" in shown


def test_a_cancelled_read_of_a_stream_is_not_its_end() -> None:
    async def run(url: str) -> None:
        sb = AsyncSandbox(AsyncTransport(url))
        async with sb.stream(["x"]) as frames:
            await anext(frames)
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.3):
                    await anext(frames)
            with pytest.raises(InvalidRequestError):
                await anext(frames)

    with fake(silent_stream) as server:
        asyncio.run(run(server.url))


# ---- connections -------------------------------------------------------------------------------


def test_the_async_client_works_in_two_loops_at_once_and_in_one_after() -> None:
    with fake(ok_exec) as server:
        sb = AsyncSandbox(AsyncTransport(server.url))
        wrong: list[BaseException] = []

        async def many() -> None:
            for _ in range(50):
                await asyncio.gather(sb.exec(["x"]), sb.exec(["x"]))

        def run() -> None:
            try:
                asyncio.run(many())
            except BaseException as e:
                wrong.append(e)

        threads = [threading.Thread(target=run) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        assert asyncio.run(sb.exec(["x"])).ok
        assert not wrong and len(server.requests) == 201
        # Kept connections were used again, across loops too.
        assert len(server.conns) <= 4


def test_closing_the_client_ends_what_is_being_read() -> None:
    with fake(silent_stream) as server, client(server.url) as sb, sb.stream(["x"]) as frames:
        assert next(frames) == Stdout(b"x")
        threading.Timer(0.3, sb.close).start()
        began = time.monotonic()
        with pytest.raises(TransportError):
            next(frames)
        assert time.monotonic() - began < 3
        assert server.conns[0].closed.wait(2)


def drips(conn: Conn, seen: Seen) -> bool:
    """A head that never ends and never goes silent."""
    conn.send(b"HTTP/1.1 200 OK\r\n")
    for _ in range(200):
        conn.send(b"X: 1\r\n")
        if conn.wait_closed(0.05):
            break
    return False


def test_a_deadline_ends_a_head_that_drips() -> None:
    with fake(drips) as server:
        began = time.monotonic()
        with pytest.raises(RequestTimeoutError):
            Transport(server.url).try_open(_api.list_jobs(), deadline=began + 0.5)
        assert time.monotonic() - began < 3


def test_a_deadline_ends_a_proxys_dripping_tunnel(monkeypatch: pytest.MonkeyPatch) -> None:
    with fake(drips) as proxy:
        monkeypatch.setenv("HTTPS_PROXY", proxy.url)
        monkeypatch.delenv("https_proxy", raising=False)
        monkeypatch.delenv("NO_PROXY", raising=False)
        monkeypatch.delenv("no_proxy", raising=False)
        began = time.monotonic()
        with pytest.raises(RequestTimeoutError):
            Transport("https://sandbox.invalid/").try_open(_api.list_jobs(), deadline=began + 0.5)
        assert time.monotonic() - began < 3


def test_a_deadline_ends_an_async_token_function(monkeypatch: pytest.MonkeyPatch) -> None:
    async def slow() -> str:
        await asyncio.sleep(10)
        return "t"

    async def run() -> None:
        sb = AsyncSandbox(AsyncTransport("http://127.0.0.1:1/", token=slow))
        await sb.exec(["x"], env={"A": "b"}, timeout=0.2)

    # The limit of an ``exec`` is the command's and the grace after it.
    monkeypatch.setattr(async_exec, "_GRACE", 0.1)
    began = time.monotonic()
    with pytest.raises(RequestTimeoutError):
        asyncio.run(run())
    assert time.monotonic() - began < 3


def test_an_interrupt_leaves_no_token_in_a_frame() -> None:
    def never(conn: Conn, seen: Seen) -> bool:
        conn.wait_closed(30)
        return False

    with fake(never) as server:
        transport = Transport(server.url, token=TOKEN, headers={"x-key": TOKEN})
        seen = ""
        try:
            signal.signal(signal.SIGALRM, signal.default_int_handler)
            signal.setitimer(signal.ITIMER_REAL, 0.3)
            transport.try_open(_api.list_jobs())
        except KeyboardInterrupt as e:
            captured = traceback.TracebackException.from_exception(e, capture_locals=True)
            seen = "".join(captured.format())
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
        assert "try_open" in seen and "SECRETSECRET" not in seen.replace("TOKEN =", "")


@pytest.fixture
def deaf() -> Generator[str]:
    """A listener that accepts and reads nothing, so that a large write stays in progress."""
    listener = socket.create_server(("127.0.0.1", 0))
    yield f"http://127.0.0.1:{listener.getsockname()[1]}/"
    listener.close()


def test_an_interrupt_during_a_send_leaves_no_secret_in_a_frame(deaf: str) -> None:
    sb = Sandbox(Transport(deaf, token=TOKEN))
    seen = ""
    with interrupted_after(0.5):
        try:
            sb.exec(["x"], stdin=STDIN)
        except BaseException as e:
            seen = "".join(
                traceback.TracebackException.from_exception(e, capture_locals=True).format()
            )
            raise
    assert "connection.py" in seen
    for secret in ("SECRETSECRET", "AFNFQ1JFVFNFQ1JFV"):
        assert secret not in seen


# ---- the stdin lock ----------------------------------------------------------------------------


def stdin_server(conn: Conn, seen: Seen) -> bool:
    if seen.method == "GET":
        conn.answer(b'{"jobs":[]}')
        return True
    if b"slow" in seen.body:
        conn.wait_closed(30)
        return False
    conn.answer(b'{"written":%d,"closed":false}' % len(seen.body))
    return True


def test_an_interrupted_write_does_not_hold_the_lock(monkeypatch: pytest.MonkeyPatch) -> None:
    """The interrupt lands between the lock being taken and the first line that would free it."""
    from beyond_execd._compat import for_sync

    real = for_sync.acquire

    def taken_then_interrupted(lock: threading.RLock, deadline: float | None) -> bool:
        real(lock, deadline)
        raise KeyboardInterrupt

    with fake(stdin_server) as server:
        job = PipedJob(Transport(server.url), "default", "j", mark="ab", fresh_stdin=True)
        monkeypatch.setattr(for_sync, "acquire", taken_then_interrupted)
        with pytest.raises(KeyboardInterrupt):
            job.stdin.write(b"a")
        monkeypatch.setattr(for_sync, "acquire", real)
        done = threading.Event()

        def other() -> None:
            job.stdin.write_at(0, b"b", timeout=2)
            done.set()

        threading.Thread(target=other, daemon=True).start()
        assert done.wait(5)


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_a_forked_child_finds_the_stdin_lock_free() -> None:
    with fake(stdin_server) as server:
        job = PipedJob(Transport(server.url), "default", "j", mark="ab", fresh_stdin=True)

        def slow() -> None:
            with pytest.raises(ExecdError):
                job.stdin.write_at(0, b"slow", timeout=2)

        writer = threading.Thread(target=slow)
        writer.start()
        time.sleep(0.3)
        in_a_child(lambda: job.stdin.write_at(0, b"ok", timeout=1))
        writer.join(10)
