"""What files and copies ask of blocking code. ``transfer_for_async`` is its asyncio twin."""

from __future__ import annotations

from collections.abc import Callable, Generator, Iterable
from typing import Protocol, TypeAlias, TypeVar, TypeVarTuple, runtime_checkable

__all__ = ["Readable", "Stream", "WriteData", "blocks", "is_stream", "off_loop"]

R = TypeVar("R")
Ts = TypeVarTuple("Ts")

#: The bytes read from a file at a time.
_READ = 256 * 1024


@runtime_checkable
class Readable(Protocol):
    """A binary file."""

    def read(self, size: int, /) -> bytes: ...


#: A body that is sent as it is read.
Stream: TypeAlias = Readable | Iterable[bytes]
WriteData: TypeAlias = str | bytes | bytearray | memoryview | Stream
"""What ``files.write`` takes."""


def is_stream(value: object) -> bool:
    """Whether ``value`` can be read as a streamed body."""
    return isinstance(value, (Readable, Iterable))


def off_loop(fn: Callable[[*Ts], R], *args: *Ts) -> R:
    """``fn(*args)``: blocking code has no loop to keep free."""
    return fn(*args)


def blocks(data: Stream) -> Generator[object]:
    """What ``data`` gives, piece by piece. The file or iterable is the caller's to close."""
    if isinstance(data, Readable):
        while block := data.read(_READ):
            yield block
    else:
        yield from data
