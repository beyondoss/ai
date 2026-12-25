"""What files and copies ask of asyncio. ``transfer_for_sync`` is its blocking twin."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterable, Callable, Iterable
from typing import Protocol, TypeAlias, TypeVar, TypeVarTuple, runtime_checkable

__all__ = ["AsyncWriteData", "Readable", "Stream", "blocks", "is_stream", "off_loop"]

R = TypeVar("R")
Ts = TypeVarTuple("Ts")

#: The bytes read from a file at a time.
_READ = 256 * 1024


@runtime_checkable
class Readable(Protocol):
    """A binary file."""

    def read(self, size: int, /) -> bytes: ...


#: A body that is sent as it is read.
Stream: TypeAlias = Readable | Iterable[bytes] | AsyncIterable[bytes]
AsyncWriteData: TypeAlias = str | bytes | bytearray | memoryview | Stream
"""What ``files.write`` takes."""


def is_stream(value: object) -> bool:
    """Whether ``value`` can be read as a streamed body."""
    return isinstance(value, (Readable, Iterable, AsyncIterable))


async def off_loop(fn: Callable[[*Ts], R], *args: *Ts) -> R:
    """``fn(*args)`` in a thread.

    A cancellation waits for ``fn`` to end before it is raised, so that nothing still uses a file
    the caller is about to close.

    Returns:
        What ``fn`` returns.
    """
    running = asyncio.ensure_future(asyncio.to_thread(fn, *args))
    try:
        return await asyncio.shield(running)
    except asyncio.CancelledError:
        while not running.done():
            try:
                await asyncio.wait([running])
            except asyncio.CancelledError:
                continue
        if not running.cancelled():
            running.exception()
        raise


async def blocks(data: Stream) -> AsyncGenerator[object]:
    """What ``data`` gives, piece by piece.

    A file or iterable is read in a thread; it is the caller's to close.

    Yields:
        Each piece, as ``data`` gave it.
    """
    if isinstance(data, AsyncIterable):
        async for block in data:
            yield block
    elif isinstance(data, Readable):
        while block := await off_loop(data.read, _READ):
            yield block
    else:
        pieces = iter(data)
        while (piece := await off_loop(next, pieces, None)) is not None:
            yield piece
