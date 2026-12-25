"""What the async client asks of asyncio. ``for_sync`` is its blocking twin, with the same names.

Deadlines are ``time.monotonic()`` seconds. A passed deadline is the builtin ``TimeoutError``.
"""

from __future__ import annotations

import asyncio
import inspect
import socket
import time
from collections.abc import Awaitable, Callable, Coroutine, Generator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import ClassVar, Generic, Protocol, TypeAlias, TypeVar, TypeVarTuple

__all__ = [
    "AbstractAsyncContextManager",
    "Background",
    "Connecting",
    "HeldLock",
    "Lock",
    "Socket",
    "TokenFn",
    "acquire",
    "background",
    "before",
    "connecting",
    "contextmanager",
    "fetch_token",
    "forked",
    "release",
    "run_in_thread",
    "sleep",
]

R = TypeVar("R")
Ts = TypeVarTuple("Ts")

#: A function that gives a bearer token. The async client also takes one that is awaited.
TokenFn: TypeAlias = Callable[[], str] | Callable[[], Awaitable[str]]

#: What ``Lock.current`` gives.
HeldLock: TypeAlias = asyncio.Lock


class Lock:
    """One holder at a time, taken with ``acquire``. A forked child starts with it free."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._born = _forks

    def current(self) -> asyncio.Lock:
        if self._born != _forks:
            self._lock, self._born = asyncio.Lock(), _forks
        return self._lock


_forks = 0


def forked() -> None:
    """In a forked child."""
    global _forks
    _forks += 1


#: A generator as a context manager.
contextmanager = asynccontextmanager


async def sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


async def run_in_thread(fn: Callable[[*Ts], R], *args: *Ts) -> R:
    """``fn(*args)`` off the event loop: file work and the encoding of large values."""
    return await asyncio.to_thread(fn, *args)


async def fetch_token(source: TokenFn) -> object:
    """What ``source`` gives. It is called off the loop, so a blocking one holds nothing up."""
    given = await asyncio.to_thread(source)
    return await given if inspect.isawaitable(given) else given


async def before(deadline: float | None, waited: Awaitable[R]) -> R:
    """``waited``, ended at ``deadline``."""
    if deadline is None:
        return await waited
    async with asyncio.timeout(deadline - time.monotonic()):
        return await waited


async def acquire(lock: asyncio.Lock, deadline: float | None) -> bool:
    """Take ``lock`` by ``deadline``; ``False`` if it was not free in time. ``release`` it in a
    ``finally`` around this call, with what this gave."""
    try:
        await before(deadline, lock.acquire())
    except TimeoutError:
        return False
    return True


def release(lock: asyncio.Lock, taken: bool) -> None:
    if taken:
        lock.release()


#: The first read's size, and the size after one that filled it.
_SMALL, _BIG = 64 * 1024, 256 * 1024
#: Reads that found data waiting, after which the loop is given a turn.
_EAGER = 16


class Socket:
    """A TCP connection, read and written until ``by`` (``time.monotonic()``). Past it: the
    builtin ``TimeoutError``."""

    __slots__ = ("_eager", "_size", "raw")

    def __init__(self, raw: socket.socket) -> None:
        self.raw = raw
        self._size = _SMALL
        self._eager = 0

    @staticmethod
    async def open(host: str, port: int, by: float) -> Socket:
        running = asyncio.get_running_loop()
        async with asyncio.timeout(by - time.monotonic()):
            try:
                # An address needs no resolver, so no thread.
                found = socket.getaddrinfo(
                    host, port, type=socket.SOCK_STREAM, flags=socket.AI_NUMERICHOST
                )
            except socket.gaierror:
                found = await running.getaddrinfo(host, port, type=socket.SOCK_STREAM)
            failed: OSError = OSError(f"{host} has no address")
            for family, kind, proto, _, address in found:
                raw = socket.socket(family, kind, proto)
                try:
                    raw.setblocking(False)
                    await running.sock_connect(raw, address)
                except OSError as e:
                    raw.close()
                    failed = e
                    continue
                except BaseException:
                    raw.close()
                    raise
                return Socket(raw)
            raise failed

    async def recv(self, by: float) -> bytes:
        """What has arrived, ``b""`` at the end."""
        try:
            data = self.raw.recv(self._size)
        except BlockingIOError:
            self._eager = 0
            async with asyncio.timeout(by - time.monotonic()):
                data = await asyncio.get_running_loop().sock_recv(self.raw, self._size)
        else:
            # A peer that never pauses must not hold the loop.
            self._eager += 1
            if self._eager >= _EAGER:
                self._eager = 0
                await asyncio.sleep(0)
        self._size = _BIG if len(data) >= _SMALL else _SMALL
        return data

    async def send(self, data: bytes | memoryview, by: float) -> None:
        try:
            try:
                sent = self.raw.send(data)
            except BlockingIOError:
                sent = 0
            if sent < len(data):
                async with asyncio.timeout(by - time.monotonic()):
                    await asyncio.get_running_loop().sock_sendall(self.raw, memoryview(data)[sent:])
        finally:
            data = b""


class Background:
    """A coroutine running beside the caller, until it ends or is stopped."""

    #: The loop holds its tasks weakly.
    _running: ClassVar[set[asyncio.Task[None]]] = set()

    def __init__(self, run: Callable[[], Coroutine[object, object, None]]) -> None:
        self._task = asyncio.create_task(run())
        self._running.add(self._task)
        self._task.add_done_callback(self._running.discard)

    def done(self) -> bool:
        return self._task.done()

    def stop(self) -> None:
        self._task.cancel()


def background(run: Callable[[], Coroutine[object, object, None]]) -> Background:
    return Background(run)


class _Closes(Protocol):
    async def aclose(self) -> None: ...


C = TypeVar("C", bound=_Closes)


class Connecting(Generic[C]):
    """A connection being made: ``await`` it, or ``async with`` it to close it on the way out."""

    def __init__(self, opening: Coroutine[object, object, C]) -> None:
        self._opening = opening
        self._opened: C | None = None

    def __await__(self) -> Generator[object, None, C]:
        return self._opening.__await__()

    async def __aenter__(self) -> C:
        self._opened = await self._opening
        return self._opened

    async def __aexit__(self, *_: object) -> None:
        if self._opened is not None:
            await self._opened.aclose()


def connecting(opening: Coroutine[object, object, C]) -> Connecting[C]:
    return Connecting(opening)
