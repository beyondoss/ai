"""What the blocking client asks of threads. ``for_async`` is its asyncio twin, with the same names.

Deadlines are ``time.monotonic()`` seconds. A passed deadline is the builtin ``TimeoutError``.
"""

from __future__ import annotations

import contextlib
import socket
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from typing import Annotated, TypeAlias, TypeVar, TypeVarTuple

__all__ = [
    "AbstractContextManager",
    "Background",
    "Connecting",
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
Ts = TypeVarTuple("Ts")

#: A function that gives a bearer token.
TokenFn: TypeAlias = Callable[[], str]

#: One holder at a time: ``with lock:``.
Lock = threading.Lock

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


def acquire(lock: threading.Lock, deadline: float | None) -> bool:
    """Take ``lock`` by ``deadline``; ``False`` if it was not free in time. The caller releases it."""
    if deadline is None:
        return lock.acquire()
    return lock.acquire(timeout=max(0.0, deadline - time.monotonic()))


def connecting(opened: C) -> C:
    return opened


class Reader:
    """The chunks of one response body, read until ``deadline``.

    A socket's read limit is fixed for a whole body, so a deadline is kept by a timer that shuts the
    socket down: the read in progress returns at once.
    """

    def __init__(self, chunks: Iterator[bytes], sock: object, deadline: float | None) -> None:
        self._chunks = chunks
        self._sock = sock
        self._lock = threading.Lock()
        self._over = False
        self._expired = False
        self._timer: threading.Timer | None = None
        if deadline is not None:
            self._timer = threading.Timer(max(0.0, deadline - time.monotonic()), self._cut)
            self._timer.daemon = True
            self._timer.start()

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
        try:
            chunk = next(self._chunks, None)
        except Exception as e:
            if self._expired:
                raise TimeoutError from e
            raise
        # A shut socket reads as an end: it is not the body's.
        if self._expired:
            raise TimeoutError
        return chunk

    def close(self) -> None:
        """No more reads: the connection may be given to another request, so the timer must not touch it."""
        with self._lock:
            self._over = True
        if self._timer is not None:
            self._timer.cancel()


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
