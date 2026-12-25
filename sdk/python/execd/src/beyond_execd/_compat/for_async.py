"""What the async client asks of asyncio. ``for_sync`` is its blocking twin, with the same names.

Deadlines are ``time.monotonic()`` seconds. A passed deadline is the builtin ``TimeoutError``.
"""

from __future__ import annotations

import asyncio
import inspect
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Generator
from contextlib import (
    AbstractAsyncContextManager,
    AbstractContextManager,
    asynccontextmanager,
    nullcontext,
)
from typing import ClassVar, Generic, Protocol, TypeAlias, TypeVar, TypeVarTuple

__all__ = [
    "AbstractAsyncContextManager",
    "Background",
    "Clients",
    "Connecting",
    "Lease",
    "Lock",
    "Reader",
    "TokenFn",
    "acquire",
    "background",
    "before",
    "connecting",
    "contextmanager",
    "fetch_token",
    "run_in_thread",
    "sleep",
]

R = TypeVar("R")
C = TypeVar("C")
D = TypeVar("D", bound="_Closes")
Ts = TypeVarTuple("Ts")

#: A function that gives a bearer token. The async client also takes one that is awaited.
TokenFn: TypeAlias = Callable[[], str] | Callable[[], Awaitable[str]]

#: One holder at a time: ``async with lock:``.
Lock = asyncio.Lock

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
    """Take ``lock`` by ``deadline``; ``False`` if it was not free in time. The caller releases it."""
    try:
        await before(deadline, lock.acquire())
    except TimeoutError:
        return False
    return True


_UNMARKED = nullcontext()


class Lease(Generic[C]):
    """One client of the library. (The blocking one marks its calls, against ``Ctrl-C``; a
    cancelled task leaves the library in order.)"""

    def __init__(self, client: C) -> None:
        self.client = client

    def call(self) -> AbstractContextManager[None]:
        return _UNMARKED


class Clients(Generic[C]):
    """One client, made on first use."""

    def __init__(self, make: Callable[[], C]) -> None:
        self._make = make
        self._held: Lease[C] | None = None

    def lease(self) -> Lease[C]:
        if self._held is None:
            self._held = Lease(self._make())
        return self._held

    def take(self) -> list[C]:
        """The clients to close. No client is held after."""
        held, self._held = self._held, None
        return [] if held is None else [held.client]

    def forget(self) -> None:
        """In a forked child: the parent's client is not this process's."""
        self._held = None


class Reader:
    """The chunks of one response body, read until ``deadline``."""

    def __init__(
        self,
        chunks: AsyncIterator[bytes],
        sock: object,
        deadline: float | None,
        lease: Lease[C],
    ) -> None:
        self._chunks = chunks
        self._deadline = deadline

    async def next(self) -> bytes | None:
        """The next chunk, or ``None`` at the end."""
        if self._deadline is None:
            return await anext(self._chunks, None)
        async with asyncio.timeout(self._deadline - time.monotonic()):
            return await anext(self._chunks, None)

    def close(self) -> None:
        """No more reads: the connection may be given to another request."""

    def unsafe(self) -> bool:
        return False

    def sever(self) -> None:
        """Never called: ``unsafe`` is false."""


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


class Connecting(Generic[D]):
    """A connection being made: ``await`` it, or ``async with`` it to close it on the way out."""

    def __init__(self, opening: Coroutine[object, object, D]) -> None:
        self._opening = opening
        self._opened: D | None = None

    def __await__(self) -> Generator[object, None, D]:
        return self._opening.__await__()

    async def __aenter__(self) -> D:
        self._opened = await self._opening
        return self._opened

    async def __aexit__(self, *_: object) -> None:
        if self._opened is not None:
            await self._opened.aclose()


def connecting(opening: Coroutine[object, object, D]) -> Connecting[D]:
    return Connecting(opening)
