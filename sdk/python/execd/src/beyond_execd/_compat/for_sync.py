"""What the blocking client asks of threads. ``for_async`` is its asyncio twin, with the same names.

Deadlines are ``time.monotonic()`` seconds. A passed deadline is the builtin ``TimeoutError``.
"""

from __future__ import annotations

import _thread
import contextlib
import os
import socket
import sys
import threading
import time
import weakref
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from types import TracebackType
from typing import Annotated, Generic, Protocol, TypeAlias, TypeVar, TypeVarTuple

from .._weakly import Weakly

__all__ = [
    "AbstractContextManager",
    "Background",
    "Clients",
    "Connecting",
    "Lease",
    "Lock",
    "Reader",
    "TokenFn",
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


class _Shuts(Protocol):
    def close(self) -> None: ...


S = TypeVar("S", bound=_Shuts)
#: A parent's clients, never finalised in a child: that could speak on the parent's sockets.
_kept: list[object] = []

#: A function that gives a bearer token.
TokenFn: TypeAlias = Callable[[], str]


#: What ``connect`` returns: the connected object itself. (The async one has a ``Connecting``.)
Connecting: TypeAlias = Annotated[C, "connected"]


def sleep(seconds: float) -> None:
    time.sleep(seconds)


def run_in_thread(fn: Callable[[*Ts], R], *args: *Ts) -> R:
    """``fn(*args)``: blocking code has no loop to keep free."""
    return fn(*args)


def fetch_token(source: TokenFn) -> object:
    return source()


def before(deadline: float | None, waited: R) -> R:
    """``waited``, which has already happened: the socket's own limit ended at the deadline."""
    return waited


class Lock:
    """One holder at a time. A forked child finds it free: its holder is not there."""

    __slots__ = ("__weakref__", "_lock")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        _locks.add(self)

    def acquire(self, deadline: float | None) -> bool:
        """Take it by ``deadline``; ``False`` if it was not free in time."""
        if deadline is None:
            return self._lock.acquire()
        return self._lock.acquire(timeout=max(0.0, deadline - time.monotonic()))

    def release(self) -> None:
        self._lock.release()

    def forked(self) -> None:
        self._lock = threading.Lock()


_locks: Weakly[Lock] = Weakly()


def _after_fork() -> None:
    for lock in _locks.alive():
        lock.forked()


if sys.platform != "win32":
    os.register_at_fork(after_in_child=_after_fork)


def connecting(opened: C) -> C:
    return opened


class _Call:
    """One entry into the library, marked until it ends cleanly. ``Ctrl-C`` can land between a
    lock of the library being taken and the block that releases it, so a mark that stays says that
    its client may hold a lock for good. An ``Exception`` is a clean end."""

    __slots__ = ("_handled", "_marks")

    def __init__(self, marks: dict[_Call, int]) -> None:
        self._marks = marks
        self._handled: BaseException | None = None

    def __enter__(self) -> None:
        self._handled = sys.exception()
        self._marks[self] = threading.get_ident()

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if error is not None:
            if not isinstance(error, Exception):
                return
            # An interrupt that the library's cleanup turned into an error of its own is still one.
            cause = error.__context__
            while cause is not None and cause is not self._handled:
                if not isinstance(cause, Exception):
                    raise cause
                cause = cause.__context__
        self._marks.pop(self, None)


class Lease(Generic[C]):
    """One client of the library and the calls now inside it."""

    def __init__(self, client: C, owner: int | None) -> None:
        self.client = client
        #: Never used for a new call again, and never closed through the library.
        self.retired = False
        self._owner = owner
        self._marks: dict[_Call, int] = {}

    def call(self) -> _Call:
        """``with lease.call():`` around every entry into the library."""
        return _Call(self._marks)

    def marked(self) -> bool:
        return bool(self._marks)

    def interrupted(self) -> bool:
        """A call of this thread did not end cleanly (or this one is inside another)."""
        return threading.get_ident() in list(self._marks.values())

    def unsafe(self) -> bool:
        """Whether closing through the library could block for good."""
        if self.retired:
            return True
        # The main thread's locks may be held by a call that was interrupted.
        return self._owner not in (None, threading.get_ident()) and self.marked()


def _close_all(held: dict[bool, Lease[S]]) -> None:
    """Close the clients that are safe to close, and hold none."""
    while held:
        _, lease = held.popitem()
        if lease.marked():
            lease.retired = True
        else:
            lease.client.close()


class Clients(Generic[S]):
    """``KeyboardInterrupt`` lands only in the main thread, so the main thread has a client of its
    own, and all other threads share one. Each is made on first use. One that a call was
    interrupted in is dropped for a new one."""

    def __init__(self, make: Callable[[], S]) -> None:
        self._make = make
        self._held: dict[bool, Lease[S]] = {}
        # A client never closed: its sockets are, when it is collected or the process ends.
        weakref.finalize(self, _close_all, self._held)

    def lease(self) -> Lease[S]:
        """The client for a call that is about to start."""
        main = threading.main_thread().ident
        mine = threading.get_ident() == main
        lease = self._held.get(mine)
        if lease is not None and lease.interrupted():
            lease.retired = True
            self._held.pop(mine, None)
            lease = None
        if lease is None:
            # ``setdefault``: of two threads that make one at once, both get the same.
            lease = self._held.setdefault(mine, Lease(self._make(), main if mine else None))
        return lease

    def close(self) -> None:
        _close_all(self._held)

    def forget(self) -> None:
        """In a forked child: the parent's clients are not this process's."""
        for lease in self._held.values():
            lease.retired = True
            _kept.append(lease)
        self._held.clear()


class Reader:
    """The chunks of one response body, read until ``deadline``.

    A socket's read limit is fixed for a whole body, so a deadline is kept by a thread that shuts
    the socket down: the read in progress returns at once. The thread waits on a plain lock:
    ``threading.Timer`` has locks in Python, which an interrupt can leave taken.
    """

    def __init__(
        self,
        chunks: Iterator[bytes],
        sock: object,
        deadline: float | None,
        lease: Lease[C],
    ) -> None:
        self._chunks = chunks
        self._sock = sock
        self._call = lease.call
        self._unsafe_lease = lease.unsafe
        self._lock = threading.Lock()
        self._over = False
        self._expired = False
        #: A read did not end cleanly.
        self._torn = False
        self._done: threading.Lock | None = None
        if deadline is not None:
            done = threading.Lock()
            done.acquire()
            self._done = done
            _thread.start_new_thread(self._wait, (done, max(0.0, deadline - time.monotonic())))

    def _wait(self, done: threading.Lock, limit: float) -> None:
        if not done.acquire(timeout=limit):
            self._cut()

    def _cut(self) -> None:
        with self._lock:
            if self._over:
                return
            self._expired = True
            if isinstance(self._sock, socket.socket):
                # It may already be closed by the other side.
                with contextlib.suppress(OSError):
                    self._sock.shutdown(socket.SHUT_RDWR)

    def next(self) -> bytes | None:
        """The next chunk, or ``None`` at the end."""
        self._torn = True
        try:
            with self._call():
                chunk = next(self._chunks, None)
        except Exception as e:
            self._torn = False
            if self._expired:
                raise TimeoutError from e
            raise
        self._torn = False
        # A shut socket reads as an end: it is not the body's.
        if self._expired:
            raise TimeoutError
        return chunk

    def forked(self) -> None:
        """In a forked child: the deadline's thread is not here, and may have held the lock."""
        self._lock = threading.Lock()

    def close(self) -> None:
        """No more reads: the connection may be given to another request, so the deadline must not
        touch it."""
        with self._lock:
            self._over = True
        if self._done is not None and self._done.locked():
            self._done.release()

    def unsafe(self) -> bool:
        """Whether the response must be let go of without the library."""
        return self._torn or self._unsafe_lease()

    def sever(self) -> None:
        """Close the connection without the library, which could block on a lock left taken."""
        if isinstance(self._sock, socket.socket):
            with contextlib.suppress(OSError):
                self._sock.shutdown(socket.SHUT_RDWR)
            self._sock.close()


class Background:
    """A function running on a daemon thread beside the caller."""

    def __init__(self, run: Callable[[], None]) -> None:
        self._thread = threading.Thread(target=run, daemon=True)
        self._thread.start()

    def done(self) -> bool:
        return not self._thread.is_alive()

    def stop(self) -> None:
        """A thread cannot be stopped from outside: close what it reads, and it ends."""


def background(run: Callable[[], None]) -> Background:
    return Background(run)
