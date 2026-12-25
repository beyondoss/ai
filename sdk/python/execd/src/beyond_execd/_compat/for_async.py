"""What the async client asks of asyncio. ``for_sync`` is its blocking twin, with the same names.

Deadlines are ``time.monotonic()`` seconds. A passed deadline is the builtin ``TimeoutError``.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import os
import sys
import time
import weakref
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Generator,
)
from contextlib import (
    AbstractAsyncContextManager,
    AbstractContextManager,
    asynccontextmanager,
    nullcontext,
)
from dataclasses import dataclass
from typing import ClassVar, Generic, Protocol, TypeAlias, TypeVar, TypeVarTuple

from .._weakly import Weakly

__all__ = [
    "AbstractAsyncContextManager",
    "AsyncConnecting",
    "AsyncTokenFn",
    "Background",
    "Clients",
    "Lease",
    "Lock",
    "Reader",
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
Ts = TypeVarTuple("Ts")


class _Closes(Protocol):
    async def aclose(self) -> None: ...


D = TypeVar("D", bound=_Closes)

AsyncTokenFn: TypeAlias = Callable[[], str] | Callable[[], Awaitable[str]]
"""A function that gives a bearer token. It may be ``async``."""


#: A generator as a context manager.
contextmanager = asynccontextmanager


async def sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


async def run_in_thread(fn: Callable[[*Ts], R], *args: *Ts) -> R:
    """``fn(*args)`` off the event loop: file work and the encoding of large values."""
    return await asyncio.to_thread(fn, *args)


async def fetch_token(source: AsyncTokenFn) -> object:
    """What ``source`` gives. It is called off the loop, so a blocking one holds nothing up."""
    given = await asyncio.to_thread(source)
    return await given if inspect.isawaitable(given) else given


async def before(deadline: float | None, waited: Awaitable[R]) -> R:
    """``waited``, ended at ``deadline``."""
    if deadline is None:
        return await waited
    async with asyncio.timeout(deadline - time.monotonic()):
        return await waited


class Lock:
    """One holder at a time. A forked child finds it free: its holder is not there."""

    __slots__ = ("__weakref__", "_lock")

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        _locks.add(self)

    async def acquire(self, deadline: float | None) -> bool:
        """Take it by ``deadline``; ``False`` if it was not free in time."""
        try:
            await before(deadline, self._lock.acquire())
        except TimeoutError:
            return False
        return True

    def release(self) -> None:
        self._lock.release()

    def forked(self) -> None:
        self._lock = asyncio.Lock()


_locks: Weakly[Lock] = Weakly()


def _after_fork() -> None:
    for lock in _locks.alive():
        lock.forked()


if sys.platform != "win32":
    os.register_at_fork(after_in_child=_after_fork)


_UNMARKED = nullcontext()


class Lease(Generic[C]):
    """One client of the library.

    (The blocking one marks its calls, against ``Ctrl-C``; a cancelled task leaves the library in
    order.)
    """

    def __init__(self, client: C) -> None:
        self.client = client

    def call(self) -> AbstractContextManager[None]:
        return _UNMARKED


@dataclass(frozen=True, slots=True)
class _Held(Generic[C]):
    lease: Lease[C]
    #: Suspended until the loop shuts down; see ``_until_shutdown``.
    hook: AsyncGenerator[None]


async def _until_shutdown(
    held: dict[asyncio.AbstractEventLoop, _Held[D]], loop: asyncio.AbstractEventLoop
) -> AsyncGenerator[None]:
    """Close this loop's client when ``shutdown_asyncgens()`` closes this generator.

    ``asyncio.run`` calls it: the one way to hear, while the loop still runs, that it is ending.
    """
    try:
        yield
    finally:
        mine = held.pop(loop, None)
        if mine is not None:
            await mine.lease.client.aclose()


#: The loop holds its tasks weakly.
_closing: set[asyncio.Task[None]] = set()
#: A parent's clients, never finalised in a child: that could speak on the parent's sockets.
_kept: list[object] = []


async def _close(client: _Closes, hook: AsyncGenerator[None]) -> None:
    await client.aclose()
    await hook.aclose()


def _close_on(loop: asyncio.AbstractEventLoop, held: _Held[D]) -> None:
    task = loop.create_task(_close(held.lease.client, held.hook))
    _closing.add(task)
    task.add_done_callback(_closing.discard)


def _close_elsewhere(held: dict[asyncio.AbstractEventLoop, _Held[D]]) -> None:
    """Ask each loop to close its own client.

    A loop that is closed can close nothing: its client is dropped.
    """
    while held:
        loop, mine = held.popitem()
        if not loop.is_closed():
            # It may close between the two lines.
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(_close_on, loop, mine)


class Clients(Generic[D]):
    """A client for each event loop, made on first use.

    A connection belongs to the loop that made it. ``asyncio.run`` closes its loop's client as it
    ends.
    """

    def __init__(self, make: Callable[[], D]) -> None:
        self._make = make
        #: Threads with a loop each share this; every change to it is one dict operation.
        self._held: dict[asyncio.AbstractEventLoop, _Held[D]] = {}
        # A client never closed: each loop that still runs closes its own.
        weakref.finalize(self, _close_elsewhere, self._held).atexit = False

    def lease(self) -> Lease[D]:
        loop = asyncio.get_running_loop()
        held = self._held.get(loop)
        if held is None:
            for other in list(self._held):
                if other.is_closed():
                    self._held.pop(other, None)
            hook = _until_shutdown(self._held, loop)
            # Its first step tells the loop of it, and reaches the ``yield`` without waiting.
            with contextlib.suppress(StopIteration):
                hook.__anext__().send(None)
            held = self._held[loop] = _Held(Lease(self._make()), hook)
        return held.lease

    async def close(self) -> None:
        """Close this loop's client, and ask the other loops to close theirs."""
        mine = self._held.pop(asyncio.get_running_loop(), None)
        _close_elsewhere(self._held)
        if mine is not None:
            await _close(mine.lease.client, mine.hook)

    def forget(self) -> None:
        """In a forked child: the parent's clients are not this process's."""
        _kept.extend(self._held.values())
        self._held.clear()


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

    def forked(self) -> None:
        """In a forked child: nothing here to renew."""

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


class AsyncConnecting(Generic[D]):
    """A connection being made: ``await`` it, or ``async with`` it to close it on the way out."""

    def __init__(self, opening: Coroutine[object, object, D]) -> None:
        """Wrap a connection being made. ``connect`` does.

        Args:
            opening: What makes it.
        """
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


def connecting(opening: Coroutine[object, object, D]) -> AsyncConnecting[D]:
    return AsyncConnecting(opening)
