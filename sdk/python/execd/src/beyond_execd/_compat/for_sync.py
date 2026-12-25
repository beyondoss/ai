"""What the blocking client asks of threads. ``for_async`` is its asyncio twin, with the same names.

Deadlines are ``time.monotonic()`` seconds. A passed deadline is the builtin ``TimeoutError``.
"""

from __future__ import annotations

import socket
import threading
import time
from collections.abc import Callable
from contextlib import AbstractContextManager, contextmanager
from typing import Annotated, TypeAlias, TypeVar, TypeVarTuple

__all__ = [
    "AbstractContextManager",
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
C = TypeVar("C")
Ts = TypeVarTuple("Ts")

#: A function that gives a bearer token.
TokenFn: TypeAlias = Callable[[], str]

#: What ``Lock.current`` gives.
HeldLock: TypeAlias = threading.RLock


class Lock:
    """One holder at a time, taken with ``acquire``. A forked child starts with it free."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._born = _forks

    def current(self) -> threading.RLock:
        if self._born != _forks:
            self._lock, self._born = threading.RLock(), _forks
        return self._lock


_forks = 0


def forked() -> None:
    """In a forked child."""
    global _forks
    _forks += 1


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


def acquire(lock: threading.RLock, deadline: float | None) -> bool:
    """Take ``lock`` by ``deadline``; ``False`` if it was not free in time. ``release`` it in a
    ``finally`` around this call, with what this gave."""
    if deadline is None:
        return lock.acquire()
    return lock.acquire(timeout=max(0.0, deadline - time.monotonic()))


def release(lock: threading.RLock, taken: bool) -> None:
    """``lock`` knows its owner, so an interrupt that lost ``taken`` cannot leave it held."""
    try:
        lock.release()
    except RuntimeError:
        if taken:
            raise


def connecting(opened: C) -> C:
    return opened


#: The first read's size, and the size after one that filled it.
_SMALL, _BIG = 64 * 1024, 256 * 1024


def _left(by: float) -> float:
    left = by - time.monotonic()
    if left <= 0:
        raise TimeoutError
    return left


class Socket:
    """A TCP connection, read and written until ``by`` (``time.monotonic()``). Past it: the
    builtin ``TimeoutError``."""

    __slots__ = ("_size", "raw")

    def __init__(self, raw: socket.socket) -> None:
        self.raw = raw
        self._size = _SMALL

    @staticmethod
    def open(host: str, port: int, by: float) -> Socket:
        failed: OSError = OSError(f"{host} has no address")
        for family, kind, proto, _, address in socket.getaddrinfo(
            host, port, type=socket.SOCK_STREAM
        ):
            raw = socket.socket(family, kind, proto)
            try:
                raw.settimeout(_left(by))
                raw.connect(address)
            except OSError as e:
                raw.close()
                failed = e
                continue
            except BaseException:
                raw.close()
                raise
            return Socket(raw)
        raise failed

    def recv(self, by: float) -> bytes:
        """What has arrived, ``b""`` at the end."""
        self.raw.settimeout(_left(by))
        data = self.raw.recv(self._size)
        self._size = _BIG if len(data) >= _SMALL else _SMALL
        return data

    def send(self, data: bytes | memoryview, by: float) -> None:
        try:
            self.raw.settimeout(_left(by))
            self.raw.sendall(data)
        finally:
            data = b""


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
