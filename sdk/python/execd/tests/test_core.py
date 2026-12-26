"""The core against scripted endpoints: what the client does when the other side misbehaves, and what
must never leave it. Sync and async."""

from __future__ import annotations

import asyncio
import base64
import builtins
import contextlib
import gc
import json
import logging
import os
import pickle
import re
import signal
import socket
import sys
import threading
import time
import traceback
from collections.abc import AsyncIterator, Callable, Generator, Iterator
from pathlib import Path
from types import FrameType

import pytest
from fake import Conn, Seen, error_body, fake, ok_exec

import beyond_execd
from beyond_execd import (
    AsyncSandbox,
    AuthError,
    ConnectError,
    EndpointError,
    ExecdError,
    InvalidRequestError,
    JobGoneError,
    RequestTimeoutError,
    Sandbox,
    Stdout,
    TooLargeError,
    TransportError,
    _api,
    errors,
)
from beyond_execd._async import exec as async_exec
from beyond_execd._async import transport as async_transport
from beyond_execd._async.front import AsyncDirect
from beyond_execd._compat import for_sync
from beyond_execd._sync import exec as sync_exec
from beyond_execd._sync import transport as sync_transport
from beyond_execd._sync.front import Direct

SPEC = Path(__file__).resolve().parents[4] / "crates" / "execd" / "src" / "rest" / "openapi.json"


def client(url: str, **kw: str) -> Sandbox:
    """Without ``connect``'s first request."""
    return Sandbox(sync_transport.Transport(Direct(url, token=kw.get("token"))))


def aclient(url: str, **kw: str) -> AsyncSandbox:
    return AsyncSandbox(async_transport.AsyncTransport(AsyncDirect(url, token=kw.get("token"))))


def frame(text: bytes) -> bytes:
    return b'{"stdout":"%s"}\n' % base64.b64encode(text)


def endless(conn: Conn, seen: Seen) -> bool:
    """A stream with much waiting, which then neither ends nor says more."""
    conn.stream()
    for _ in range(200):
        conn.chunk(frame(b"x" * 1000))
    conn.wait_closed(30)
    return False


def silent_stream(conn: Conn, seen: Seen) -> bool:
    conn.stream()
    conn.chunk(frame(b"x"))
    conn.wait_closed(30)
    return False


def beating_stream(conn: Conn, seen: Seen) -> bool:
    conn.stream()
    for _ in range(100):
        conn.chunk(b"{}\n")
        if conn.wait_closed(0.1):
            break
    return False


def never(conn: Conn, seen: Seen) -> bool:
    conn.wait_closed(30)
    return False


# ---- 1: leaving a stream early -----------------------------------------------------------------


def test_leaving_a_stream_early_returns_at_once_and_closes_it() -> None:
    with fake(endless) as server, client(server.url) as sb:
        began = time.monotonic()
        with sb.stream(["yes"]) as frames:
            for _ in frames:
                break
        assert time.monotonic() - began < 3
        assert server.conns[0].closed.wait(2)


def test_leaving_an_async_stream_early_returns_at_once_and_closes_it() -> None:
    async def run(url: str) -> float:
        async with aclient(url) as sb:
            began = time.monotonic()
            async with sb.stream(["yes"]) as frames:
                async for _ in frames:
                    break
            return time.monotonic() - began

    with fake(endless) as server:
        assert asyncio.run(run(server.url)) < 3
        assert server.conns[0].closed.wait(2)


# ---- 2: interrupts and cancellation ------------------------------------------------------------


class Interrupt(BaseException):
    """What Ctrl-C raises, without the test runner taking it for its own."""


@contextlib.contextmanager
def interrupted_after(seconds: float) -> Generator[None]:
    def raise_(signum: int, at: FrameType | None) -> None:
        raise Interrupt

    before = signal.signal(signal.SIGALRM, raise_)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        with pytest.raises(Interrupt):
            yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, before)


@pytest.mark.parametrize("handler", [never, silent_stream], ids=["no head", "mid stream"])
def test_an_interrupt_closes_the_connection(handler: Callable[[Conn, Seen], bool]) -> None:
    with fake(handler) as server, client(server.url) as sb:
        held: list[object] = []
        with interrupted_after(0.5), sb.stream(["sleep", "9"]) as frames:
            held.append(frames)
            for _ in frames:
                pass
        assert server.conns[0].closed.wait(2)


def test_an_interrupt_between_two_reads_closes_a_stream_still_referenced() -> None:
    with fake(silent_stream) as server, client(server.url) as sb:
        held: list[object] = []
        with interrupted_after(0.5), sb.stream(["sleep", "9"]) as frames:
            held.append(frames)
            for _ in frames:
                time.sleep(5)
        assert server.conns[0].closed.wait(2)


def test_an_interrupt_closes_a_one_shot() -> None:
    with fake(never) as server, client(server.url) as sb:
        with interrupted_after(0.5):
            sb.exec(["sleep", "9"])
        assert server.conns[0].closed.wait(2)


@pytest.mark.parametrize("handler", [never, silent_stream], ids=["no head", "mid stream"])
def test_cancel_closes_the_connection(handler: Callable[[Conn, Seen], bool]) -> None:
    async def run(url: str, seen: Callable[[], bool]) -> bool:
        async with aclient(url) as sb:

            async def use() -> None:
                async with sb.stream(["sleep", "9"]) as frames:
                    async for _ in frames:
                        await asyncio.sleep(9)

            task = asyncio.create_task(use())
            await asyncio.sleep(0.5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            return await asyncio.to_thread(seen)

    with fake(handler) as server:
        assert asyncio.run(run(server.url, lambda: server.conns[0].closed.wait(2)))


def test_cancel_during_connect_leaves_nothing_open() -> None:
    async def run(url: str, seen: Callable[[], bool]) -> bool:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.5):
                await AsyncSandbox.connect(url)
        return await asyncio.to_thread(seen)

    with fake(never) as server:
        assert asyncio.run(run(server.url, lambda: server.conns[0].closed.wait(2)))


def test_an_interrupt_during_connect_leaves_nothing_open() -> None:
    with fake(never) as server:
        with interrupted_after(0.5):
            Sandbox.connect(server.url)
        assert server.conns[0].closed.wait(2)


def test_leaving_the_block_closes_a_stream_still_referenced() -> None:
    """The block closes it, not the collector: the reference is held over the exit."""
    with fake(silent_stream) as server:
        transport = sync_transport.Transport(Direct(server.url))
        op = _api.exec_(_api.ExecRequest(command="x"))
        with transport.stream(op) as held:
            held.next_line()
        assert server.conns[0].closed.wait(2)
        with interrupted_after(0.5), transport.stream(op) as again:
            again.next_line()
            time.sleep(5)
        assert server.conns[1].closed.wait(2)


def test_leaving_the_block_closes_an_async_stream_still_referenced() -> None:
    async def run(url: str, seen: Callable[[], bool]) -> bool:
        transport = async_transport.AsyncTransport(AsyncDirect(url))
        try:
            async with transport.stream(_api.exec_(_api.ExecRequest(command="x"))) as held:
                await held.next_line()
            return await asyncio.to_thread(seen)
        finally:
            await transport.aclose()

    with fake(silent_stream) as server:
        assert asyncio.run(run(server.url, lambda: server.conns[0].closed.wait(2)))


@contextlib.contextmanager
def interrupted_in_the_library(lock: str) -> Generator[None]:
    """``Ctrl-C`` where it does the most harm: the next time the HTTP library takes a lock of this
    kind, after the take and before the block that would release it."""

    def profile(at: FrameType, event: str, arg: object) -> None:
        code = at.f_code
        if (
            event == "return"
            and code.co_name == "__enter__"
            and code.co_filename.endswith("_synchronization.py")
            and type(at.f_locals["self"]).__name__ == lock
        ):
            raise Interrupt

    sys.setprofile(profile)
    try:
        yield
    finally:
        sys.setprofile(None)


@contextlib.contextmanager
def bounded(seconds: float) -> Generator[None]:
    """A block that would hang fails instead."""

    def hung(signum: int, at: FrameType | None) -> None:
        pytest.fail(f"still blocked after {seconds} s")

    before = signal.signal(signal.SIGALRM, hung)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, before)


# A connection's lock is handed out again to the same thread; the pool's can be taken again by the
# thread that holds it, so it is another thread that would hang on it.
@pytest.mark.parametrize("lock", ["Lock", "ThreadLock"], ids=["a connection's", "the pool's"])
def test_an_interrupt_that_leaves_a_lock_taken_blocks_no_later_call(lock: str) -> None:
    with fake(ok_exec) as server:
        sb = client(server.url)
        sb.exec(["a"])
        interrupted = False
        try:
            with interrupted_in_the_library(lock):
                sb.exec(["b"])
        except Interrupt:
            interrupted = True
        assert interrupted
        elsewhere = threading.Thread(target=lambda: sb.exec(["c"]), daemon=True)
        elsewhere.start()
        elsewhere.join(5)
        assert not elsewhere.is_alive()
        with bounded(5):
            sb.exec(["d"])
            sb.close()
        # The dropped client's connection is not kept for ever.
        gc.collect()
        assert server.conns[0].closed.wait(5)


def test_an_interrupt_the_cleanup_turned_into_an_error_is_still_one() -> None:
    lease = for_sync.Lease(object(), None)
    with pytest.raises(Interrupt), lease.call():
        try:
            raise Interrupt
        except Interrupt:
            raise RuntimeError("from the cleanup") from None
    assert lease.interrupted()


def test_an_error_while_the_caller_handles_an_interrupt_stays_an_error() -> None:
    lease = for_sync.Lease(object(), None)
    try:
        raise Interrupt
    except Interrupt:
        with pytest.raises(RuntimeError), lease.call():
            raise RuntimeError("ordinary") from None
    assert not lease.interrupted()


# ---- 5: an answer that never begins ------------------------------------------------------------


def test_an_answer_that_never_begins_has_a_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sync_transport, "HEAD_LIMIT", 0.5)
    monkeypatch.setattr(sync_transport, "SILENCE", 0.5)
    with fake(never) as server:
        transport = sync_transport.Transport(Direct(server.url))
        began = time.monotonic()
        with pytest.raises(RequestTimeoutError):
            transport.try_open(_api.list_jobs(), silence=0.5)
        assert time.monotonic() - began < 3


def test_an_async_answer_that_never_begins_has_a_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(async_transport, "HEAD_LIMIT", 0.5)

    async def run(url: str) -> None:
        transport = async_transport.AsyncTransport(AsyncDirect(url))
        try:
            await transport.try_open(_api.list_jobs(), silence=0.5)
        finally:
            await transport.aclose()

    with fake(never) as server:
        began = time.monotonic()
        with pytest.raises(RequestTimeoutError):
            asyncio.run(run(server.url))
        assert time.monotonic() - began < 3


def test_a_deadline_ends_the_wait_for_an_answer() -> None:
    with fake(never) as server:
        transport = sync_transport.Transport(Direct(server.url))
        began = time.monotonic()
        with pytest.raises(RequestTimeoutError):
            transport.try_open(_api.list_jobs(), deadline=began + 0.5)
        assert time.monotonic() - began < 3


# ---- silence and deadlines on a body -----------------------------------------------------------


@pytest.mark.parametrize("handler", [silent_stream, beating_stream], ids=["silent", "beating"])
def test_a_deadline_ends_a_sync_read(handler: Callable[[Conn, Seen], bool]) -> None:
    with fake(handler) as server:
        transport = sync_transport.Transport(Direct(server.url))
        began = time.monotonic()
        with (
            pytest.raises(RequestTimeoutError),
            transport.stream(_api.exec_(_api.ExecRequest(command="x")), deadline=began + 0.7) as s,
        ):
            while s.next_line() is not None:
                pass
        assert 0.6 < time.monotonic() - began < 3
        assert server.conns[0].closed.wait(2)


@pytest.mark.parametrize("handler", [silent_stream, beating_stream], ids=["silent", "beating"])
def test_a_deadline_ends_an_async_read(handler: Callable[[Conn, Seen], bool]) -> None:
    async def run(url: str) -> None:
        transport = async_transport.AsyncTransport(AsyncDirect(url))
        op = _api.exec_(_api.ExecRequest(command="x"))
        try:
            async with transport.stream(op, deadline=time.monotonic() + 0.7) as s:
                while await s.next_line() is not None:
                    pass
        finally:
            await transport.aclose()

    with fake(handler) as server:
        began = time.monotonic()
        with pytest.raises(RequestTimeoutError):
            asyncio.run(run(server.url))
        assert 0.6 < time.monotonic() - began < 3


def test_a_deadline_that_is_not_reached_leaves_the_connection_for_the_next_call() -> None:
    with fake(ok_exec) as server, client(server.url) as sb:
        sb.exec(["a"], timeout=0.1)
        time.sleep(0.2)
        sb.exec(["b"])
        assert [r.conn for r in server.requests] == [1, 1]


@pytest.mark.parametrize("proxied", [False, True], ids=["direct", "through a proxy"])
def test_the_silence_limit_is_the_bodys(proxied: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    with fake(silent_stream) as server:
        url = server.url
        if proxied:
            _proxy_env(monkeypatch, server.url)
            url = "http://sandbox.invalid/"
        transport = sync_transport.Transport(Direct(url))
        began = time.monotonic()
        op = _api.exec_(_api.ExecRequest(command="x"))
        with (
            pytest.raises(TransportError, match="nothing arrived"),
            transport.stream(op, silence=0.5) as s,
        ):
            while s.next_line() is not None:
                pass
        assert time.monotonic() - began < 3


def test_the_async_silence_limit_is_the_bodys() -> None:
    async def run(url: str) -> None:
        transport = async_transport.AsyncTransport(AsyncDirect(url))
        try:
            async with transport.stream(
                _api.exec_(_api.ExecRequest(command="x")), silence=0.5
            ) as s:
                while await s.next_line() is not None:
                    pass
        finally:
            await transport.aclose()

    with fake(silent_stream) as server:
        began = time.monotonic()
        with pytest.raises(TransportError, match="nothing arrived"):
            asyncio.run(run(server.url))
        assert time.monotonic() - began < 3


# ---- 6: nothing is sent twice ------------------------------------------------------------------


def dies_after_the_first(conn: Conn, seen: Seen) -> bool:
    """Answers one request, then reads the next on the same connection and drops it."""
    if seen.body and b'"second"' in seen.body:
        return False
    return ok_exec(conn, seen)


def test_a_request_that_could_have_run_is_not_sent_again() -> None:
    with fake(dies_after_the_first) as server, client(server.url) as sb:
        sb.exec(["first"])
        with pytest.raises(TransportError):
            sb.exec(["second"])
        assert [r.conn for r in server.requests] == [1, 1]


def test_an_async_request_that_could_have_run_is_not_sent_again() -> None:
    async def run(url: str) -> None:
        async with aclient(url) as sb:
            await sb.exec(["first"])
            await sb.exec(["second"])

    with fake(dies_after_the_first) as server:
        with pytest.raises(TransportError):
            asyncio.run(run(server.url))
        assert len(server.requests) == 2


def wants_the_second_token(conn: Conn, seen: Seen) -> bool:
    if seen.headers.get("authorization") != "Bearer t2":
        conn.answer(error_body("unauthorized"), 401)
        return True
    return ok_exec(conn, seen)


def test_a_401_asks_for_a_new_token_once() -> None:
    tokens = iter(["t1", "t2", "t3"])
    with fake(wants_the_second_token) as server:
        sb = Sandbox(sync_transport.Transport(Direct(server.url, token=lambda: next(tokens))))
        assert sb.exec(["x"]).stdout == b"hi"
        assert len(server.requests) == 2
        sb.exec(["y"])
        assert len(server.requests) == 3


def test_an_async_401_asks_for_a_new_token_once() -> None:
    tokens = iter(["t0", "t1", "t3"])

    async def token() -> str:
        return next(tokens)

    async def run(url: str) -> None:
        async with AsyncSandbox(
            async_transport.AsyncTransport(AsyncDirect(url, token=token))
        ) as sb:
            await sb.exec(["x"])

    with fake(wants_the_second_token) as server:
        with pytest.raises(AuthError):
            asyncio.run(run(server.url))
        assert len(server.requests) == 2


def test_a_streamed_body_is_not_sent_again_on_401() -> None:
    tokens = iter(["t1", "t2"])
    with fake(wants_the_second_token) as server:
        transport = sync_transport.Transport(Direct(server.url, token=lambda: next(tokens)))
        with pytest.raises(AuthError):
            transport.upload(_api.write_file(path="/a"), iter([b"data"]))
        assert len(server.requests) == 1


# ---- the transport's other calls ---------------------------------------------------------------

STAT = b'{"path":"/a","kind":"file","size":4,"mtime":"2026-01-01T00:00:00Z","mode":"0644","writable":true}'


def takes(conn: Conn, seen: Seen) -> bool:
    conn.answer(STAT)
    return True


def test_a_streamed_body_arrives_and_its_answer_is_decoded() -> None:
    with fake(takes) as server:
        transport = sync_transport.Transport(Direct(server.url))
        stat = transport.upload(_api.write_file(path="/a"), iter([b"da", b"ta"]))
        assert (stat.size, server.requests[0].body) == (4, b"data")
        assert server.requests[0].headers["content-type"] == "application/octet-stream"


def test_the_sources_own_error_passes_through() -> None:
    mine = PermissionError("local")

    def body() -> Iterator[bytes]:
        yield b"a"
        raise mine

    async def abody() -> AsyncIterator[bytes]:
        yield b"a"
        raise mine

    async def run(url: str) -> None:
        transport = async_transport.AsyncTransport(AsyncDirect(url))
        try:
            await transport.upload(_api.write_file(path="/a"), abody())
        finally:
            await transport.aclose()

    with fake(takes) as server:
        with pytest.raises(PermissionError) as sync_error:
            sync_transport.Transport(Direct(server.url)).upload(_api.write_file(path="/a"), body())
        assert sync_error.value is mine
        with pytest.raises(PermissionError) as async_error:
            asyncio.run(run(server.url))
        assert async_error.value is mine


def test_a_cut_upload_says_whether_the_body_left_whole() -> None:
    def drops(conn: Conn, seen: Seen) -> bool:
        return False

    with fake(drops) as server:
        transport = sync_transport.Transport(Direct(server.url))
        with pytest.raises(TransportError) as whole:
            transport.upload(_api.write_file(path="/a"), iter([b"data"]))
        assert not whole.value.nothing_written
    closed = sync_transport.Transport(Direct("http://127.0.0.1:1/"))
    with pytest.raises(ConnectError) as none:
        closed.upload(_api.write_file(path="/a"), iter([b"data"]))
    assert none.value.nothing_written and none.value.retryable


def test_a_refusal_is_a_value_for_try_open() -> None:
    def busy(conn: Conn, seen: Seen) -> bool:
        conn.answer(error_body("overloaded"), 503, ("Retry-After: 7",))
        return True

    with fake(busy) as server:
        got = sync_transport.Transport(Direct(server.url)).try_open(_api.list_jobs())
        assert isinstance(got, sync_transport.Refusal)
        assert (got.status, got.code, got.retry_after) == (503, "overloaded", 7.0)
        assert got.error.retryable


# ---- redirects, proxies, caps ------------------------------------------------------------------


def test_a_redirect_is_refused_and_not_followed() -> None:
    with fake(ok_exec) as other:

        def away(conn: Conn, seen: Seen) -> bool:
            conn.answer(b"", 307, (f"Location: {other.url}v1/exec",))
            return True

        with fake(away) as server, client(server.url) as sb:
            with pytest.raises(EndpointError) as e:
                sb.exec(["x"])
            assert e.value.status == 307
        assert other.requests == []


def test_an_async_redirect_is_refused() -> None:
    async def run(url: str) -> None:
        async with aclient(url) as sb:
            await sb.exec(["x"])

    with fake(ok_exec) as other:

        def away(conn: Conn, seen: Seen) -> bool:
            conn.answer(b"", 302, (f"Location: {other.url}",))
            return True

        with fake(away) as server, pytest.raises(EndpointError):
            asyncio.run(run(server.url))
        assert other.requests == []


def _proxy_env(monkeypatch: pytest.MonkeyPatch, url: str) -> None:
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)
    monkeypatch.setenv("HTTP_PROXY", url)


def test_the_environments_proxy_is_used(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> bytes:
        async with aclient("http://sandbox.invalid/") as sb:
            return (await sb.exec(["x"])).stdout

    with fake(ok_exec) as proxy:
        _proxy_env(monkeypatch, proxy.url)
        with client("http://sandbox.invalid/") as sb:
            assert sb.exec(["x"]).stdout == b"hi"
        assert asyncio.run(run()) == b"hi"
        assert [r.target for r in proxy.requests] == ["http://sandbox.invalid/v1/exec"] * 2


def huge(conn: Conn, seen: Seen) -> bool:
    conn.answer(b'{"exit_code":0,"stdout":"' + b"AAAA" * 1000 + b'","stderr":""}')
    return True


@pytest.mark.parametrize("name", ["_MAX_BODY", "MAX_OUTPUT"])
def test_an_answer_over_the_cap_is_refused(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sync_exec, name, 100)
    monkeypatch.setattr(async_exec, name, 100)

    async def run(url: str) -> None:
        async with aclient(url) as sb:
            await sb.exec(["x"])

    with fake(huge) as server, client(server.url) as sb:
        with pytest.raises(TooLargeError):
            sb.exec(["x"])
        with pytest.raises(TooLargeError):
            asyncio.run(run(server.url))


def test_a_commands_keepalive_spaces_are_not_counted(monkeypatch: pytest.MonkeyPatch) -> None:
    def beats(conn: Conn, seen: Seen) -> bool:
        conn.stream()
        conn.chunk(b" " * 500)
        conn.chunk(b'{"exit_code":0,"stdout":"","stderr":""}')
        conn.end()
        return True

    monkeypatch.setattr(sync_exec, "_MAX_BODY", 100)
    with fake(beats) as server, client(server.url) as sb:
        assert sb.exec(["x"]).ok


def test_the_older_protocols_over_cap_answer_is_too_large() -> None:
    def over(conn: Conn, seen: Seen) -> bool:
        conn.answer(b'{"error":"the output exceeded the response cap"}', 422)
        return True

    with (
        fake(over) as server,
        client(server.url) as sb,
        pytest.raises(TooLargeError),
        sb.stream(["x"]),
    ):
        pass


def test_a_refusal_sent_as_the_body_of_a_200_is_its_error() -> None:
    def late(conn: Conn, seen: Seen) -> bool:
        conn.answer(b"   " + error_body("output_too_large"))
        return True

    with fake(late) as server, client(server.url) as sb, pytest.raises(TooLargeError):
        sb.exec(["x"])


# ---- 9: a forked child -------------------------------------------------------------------------


def in_a_child(work: Callable[[], object]) -> None:
    pid = os.fork()
    if pid == 0:
        try:
            work()
            os._exit(0)
        except BaseException:
            traceback.print_exc()
            os._exit(1)
    assert os.waitpid(pid, 0)[1] == 0


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_a_forked_child_has_connections_of_its_own() -> None:
    with fake(ok_exec) as server, client(server.url) as sb:
        sb.exec(["parent"])
        in_a_child(lambda: sb.exec(["child"]))
        sb.exec(["parent again"])
        assert [r.conn for r in server.requests] == [1, 2, 1]


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_a_forked_child_has_async_connections_of_its_own() -> None:
    with fake(ok_exec) as server:
        loop = asyncio.new_event_loop()
        sb = aclient(server.url)
        try:
            loop.run_until_complete(sb.exec(["parent"]))
            in_a_child(lambda: asyncio.run(sb.exec(["child"])))
            loop.run_until_complete(sb.exec(["parent again"]))
        finally:
            loop.run_until_complete(sb.aclose())
            loop.close()
        assert [r.conn for r in server.requests] == [1, 2, 1]


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_a_child_does_not_keep_the_parents_stream_open() -> None:
    """A held job dies with the connection that started it: a child must not be holding it too."""
    with fake(silent_stream) as server, client(server.url) as sb:
        with sb.stream(["x"]) as frames:
            assert next(iter(frames)) == Stdout(b"x")
            child = os.fork()
            if child == 0:
                time.sleep(20)
                os._exit(0)
        try:
            assert server.conns[0].closed.wait(3)
        finally:
            os.kill(child, signal.SIGKILL)
            os.waitpid(child, 0)


# ---- 10: nothing secret gets out ---------------------------------------------------------------

TOKEN = "tok-SECRETSECRET"
QUERY = "qry-SECRETSECRET"
ENV = "env-SECRETSECRET"


def shown(error: BaseException) -> str:
    """The error as a crash reporter shows it: with the locals of every frame that is not the test's."""
    parts = [str(error), repr(error)]
    seen: BaseException | None = error
    while seen is not None:
        parts.append("".join(traceback.format_exception_only(seen)))
        for at, _ in traceback.walk_tb(seen.__traceback__):
            if at.f_code.co_filename != __file__ and "fake.py" not in at.f_code.co_filename:
                parts.extend(f"{k}={v!r}" for k, v in at.f_locals.items())
        seen = seen.__cause__ or (None if seen.__suppress_context__ else seen.__context__)
    return "\n".join(parts)


def refuses(status: int) -> Callable[[Conn, Seen], bool]:
    def handler(conn: Conn, seen: Seen) -> bool:
        if seen.method == "GET":
            conn.answer(b'{"jobs":[]}')
        elif status:
            conn.answer(error_body("internal_error"), status)
        else:
            conn.send(b"nonsense\r\n\r\n")
        return bool(status)

    return handler


@pytest.mark.parametrize("status", [401, 500, 0], ids=["401", "500", "not http"])
def test_no_error_shows_a_secret(status: int, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)

    async def run(url: str) -> None:
        async with AsyncSandbox.connect(url, token=TOKEN, headers={"x-key": TOKEN}) as sb:
            await sb.exec(["x"], env={"A": ENV}, stdin=ENV)

    with fake(refuses(status)) as server:
        url = f"{server.url}?k={QUERY}"
        said: list[str] = []
        with (
            pytest.raises(ExecdError) as sync_error,
            Sandbox.connect(url, token=TOKEN, headers={"x-key": TOKEN}) as sb,
        ):
            said.append(repr(sb))
            sb.exec(["x"], env={"A": ENV}, stdin=ENV)
        with pytest.raises(ExecdError) as async_error:
            asyncio.run(run(url))
        assert QUERY in server.requests[0].target
        for text in (shown(sync_error.value), shown(async_error.value), *said, caplog.text):
            assert "SECRETSECRET" not in text


def test_no_refused_setting_shows_a_secret(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    attempts: list[Callable[[], object]] = [
        lambda: Sandbox.connect(f"http://user:{TOKEN}@127.0.0.1:1/?k={QUERY}"),
        lambda: Sandbox.connect(f"ftp://h/?k={QUERY}", token=TOKEN),
        lambda: Sandbox.connect(f"http://127.0.0.1:1/?k={QUERY}", token=TOKEN + "\n"),
        lambda: Sandbox.connect("http://127.0.0.1:1/", headers={"x": TOKEN + "é"}),
        lambda: Sandbox.connect(f"http://127.0.0.1:1/?k={QUERY}", token=TOKEN),
        lambda: client("http://127.0.0.1:1/", token=TOKEN).exec(["x"], env={"A": ENV}),
    ]
    for attempt in attempts:
        with pytest.raises(ExecdError) as e:
            attempt()
        # The test's own lambda holds nothing: the values are the module's constants.
        assert "SECRETSECRET" not in shown(e.value)
    assert "SECRETSECRET" not in caplog.text


def test_a_token_functions_bad_token_is_not_shown() -> None:
    sb = Sandbox(
        sync_transport.Transport(Direct("http://127.0.0.1:1/", token=lambda: TOKEN + "\n"))
    )
    with pytest.raises(AuthError) as e:
        sb.exec(["x"])
    assert "SECRETSECRET" not in shown(e.value)


def test_the_operation_of_a_command_does_not_show_its_environment() -> None:
    op = _api.exec_(_api.ExecRequest(command="x", env={"A": ENV}))
    assert "SECRETSECRET" not in repr(op)


# ---- refused before anything is sent -----------------------------------------------------------


def as_given(value: str) -> list[str]:
    """A str where the types say a list, as an untyped caller passes it: ``loads`` is untyped."""
    given: list[str] = pickle.loads(pickle.dumps(value))
    return given


def test_a_str_as_the_command_is_refused_before_anything_is_sent() -> None:
    async def run(url: str) -> None:
        async with aclient(url) as sb:
            with pytest.raises(InvalidRequestError, match="shell"):
                await sb.exec(as_given("ls -la"))
            with pytest.raises(InvalidRequestError, match="shell"):
                sb.stream(as_given("ls"))

    with fake(ok_exec) as server, client(server.url) as sb:
        with pytest.raises(InvalidRequestError, match="shell"):
            sb.exec(as_given("ls -la"))
        with pytest.raises(InvalidRequestError, match="shell"):
            sb.stream(as_given("ls"))
        asyncio.run(run(server.url))
        assert server.requests == []


@pytest.mark.parametrize("timeout", [float("nan"), -1.0])
def test_a_time_that_is_not_one_is_refused(timeout: float) -> None:
    with fake(ok_exec) as server, client(server.url) as sb:
        with pytest.raises(InvalidRequestError):
            sb.exec(["x"], timeout=timeout)
        assert server.requests == []


def test_no_time_limit_is_none_or_infinity() -> None:
    with fake(ok_exec) as server, client(server.url) as sb:
        sb.exec(["x"], timeout=float("inf"))
        sb.exec(["x"], timeout=1.5)
        assert [json.loads(r.body).get("timeout_ms") for r in server.requests] == [None, 1500]


# ---- out of memory -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("member", "said"),
    [(b',"oom_killed":true', True), (b',"oom_killed":false', False), (b"", None)],
)
def test_oom_killed_is_what_the_sandbox_said_and_never_read_from_137(
    member: bytes, said: bool | None
) -> None:
    def handle(conn: Conn, seen: Seen) -> bool:
        if json.loads(seen.body).get("stream"):
            conn.stream()
            conn.chunk(b'{"exit_code":137%s}\n' % member)
            conn.end()
        else:
            conn.answer(b'{"exit_code":137,"stdout":"","stderr":""%s}' % member)
        return True

    with fake(handle) as server:
        sb = client(server.url)
        assert sb.exec(["x"]).oom_killed is said
        with sb.stream(["x"]) as frames:
            (last,) = list(frames)
    assert last == beyond_execd.Exit(137, oom_killed=said)


# ---- errors ------------------------------------------------------------------------------------


def test_every_code_of_the_spec_has_a_class() -> None:
    listed = re.findall(r"Error codes: ((?:`[a-z_]+`(?:, )?)+)", SPEC.read_text())
    codes = {code for group in listed for code in re.findall(r"[a-z_]+", group)}
    assert len(codes) > 40
    assert codes - set(errors.CODES) == set()


def test_an_error_shows_the_controls_a_terminal_would_obey() -> None:
    body = json.dumps({"error": {"code": "a\x1bb", "message": "c\x1b[2J\x9b\r\td\ne"}}).encode()
    error = errors.refusal(500, body, what="x")
    assert error.message == "x returned 500: c\\x1b[2J\\x9b\\x0d\td\ne"
    assert error.api_code == "a\x1bb"
    result = beyond_execd.ExecResult(
        argv=("x",), exit_code=1, timed_out=False, stdout=b"", stderr=b"\x1b]0;t\x07"
    )
    for e in (error, beyond_execd.CommandFailedError(result)):
        assert not set("".join(traceback.format_exception(e))) & set("\x1b\x9b\x07\r")


def test_every_error_pickles() -> None:
    for code in errors.CODES:
        error = errors.refusal(409, error_body(code, written=3), what="x")
        again = pickle.loads(pickle.dumps(error))
        assert isinstance(again, ExecdError)
        assert (type(again), again.code, str(again), again.__dict__) == (
            type(error),
            code,
            str(error),
            error.__dict__,
        )
    assert isinstance(errors.refusal(404, error_body("not_found"), what="x"), FileNotFoundError)
    assert isinstance(errors.refusal(404, error_body("job_not_found"), what="x"), JobGoneError)


def test_no_public_name_hides_a_builtin() -> None:
    assert not set(beyond_execd.__all__) & set(dir(builtins))


def test_nothing_listens() -> None:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = int(s.getsockname()[1])
    with pytest.raises(ConnectError):
        Sandbox.connect(f"http://127.0.0.1:{port}/")


@pytest.mark.parametrize("segment", ["", ".", ".."])
def test_an_id_that_would_name_another_operation_is_refused(segment: str) -> None:
    with pytest.raises(InvalidRequestError):
        _api.get_job(segment)
