"""What ``upload`` and ``download`` of a sandbox do: whole trees as a tar over ``/v1/files/archive``."""

from __future__ import annotations

import os
from collections.abc import AsyncGenerator, Generator, Sequence
from typing import Final

from .. import _api
from .._args import text
from .._compat import transfer_for_async as transfer
from .._local import Download, LocalPath, Upload
from ..errors import InvalidTypeError
from ..models import Transfer
from .transport import AsyncTransport

#: How long a copy's stream may say nothing.
_SILENCE: Final = 120.0
#: A download is extracted this much at a time: fewer trips to the thread than one per read.
_BATCH: Final = 256 * 1024


async def _body(first: bytes | None, rest: Generator[bytes]) -> AsyncGenerator[bytes]:
    while first is not None:
        yield first
        first = await transfer.off_loop(next, rest, None)


def _is_paths(value: object) -> bool:
    return isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray))


def _local(value: object, name: str) -> None:
    if not isinstance(value, (str, os.PathLike)):
        raise InvalidTypeError(f"{name} is a path: a str, or a PathLike")


async def upload(
    transport: AsyncTransport, sources: LocalPath | Sequence[LocalPath], to: str
) -> Transfer:
    """What ``upload`` of a sandbox does."""
    if isinstance(sources, (str, os.PathLike)):
        pass
    elif _is_paths(sources):
        for source in sources:
            _local(source, "every source")
    else:
        raise InvalidTypeError("sources is a directory, or a list of paths")
    archive = Upload(sources)
    chunks = archive.chunks()
    try:
        # Before the request: a source that is not there sends nothing.
        first = await transfer.off_loop(next, chunks, None)
        body = _body(first, chunks)
        try:
            await transport.upload(_api.write_archive(path=text(to, "to")), body, silence=_SILENCE)
        finally:
            await body.aclose()
    finally:
        chunks.close()
    return archive.transfer()


async def download(transport: AsyncTransport, path: str, to: LocalPath) -> Transfer:
    """What ``download`` of a sandbox does."""
    _local(to, "to")
    stream = await transport.open_stream(
        _api.read_archive(path=text(path, "path")), silence=_SILENCE
    )
    try:
        download = await transfer.off_loop(Download, to)
        try:
            held: list[bytes] = []
            size = 0
            while (chunk := await stream.read()) is not None:
                held.append(chunk)
                size += len(chunk)
                if size >= _BATCH:
                    await transfer.off_loop(download.feed, b"".join(held))
                    held.clear()
                    size = 0
            if held:
                await transfer.off_loop(download.feed, b"".join(held))
            return await transfer.off_loop(download.finish)
        finally:
            download.close()
    finally:
        await stream.aclose()
