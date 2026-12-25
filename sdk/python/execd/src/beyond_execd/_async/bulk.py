"""``upload`` and ``download``: whole trees as a tar over ``/v1/files/archive``."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Generator, Sequence
from typing import Final

from .. import _api
from .._compat import transfer_for_async as transfer
from .._local import Download, LocalPath, Upload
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


class AsyncTransferMethods:
    """``upload`` and ``download`` of a sandbox."""

    _transport: AsyncTransport

    async def upload(self, sources: LocalPath | Sequence[LocalPath], remote_dir: str) -> Transfer:
        """Copy into the sandbox directory ``remote_dir`` (created if missing): a local
        directory's contents, or each path of a list under its own name. What has the same name is
        replaced and the rest is kept: all of it, or nothing. A file where a directory is, or the
        reverse, is ``ArchiveConflictError``.

        The tree is read as it is sent. A local file's ``OSError`` is raised as it is, and nothing
        is written."""
        archive = Upload(sources)
        chunks = archive.chunks()
        try:
            # Before the request: a source that is not there sends nothing.
            first = await transfer.off_loop(next, chunks, None)
            body = _body(first, chunks)
            try:
                await self._transport.upload(
                    _api.write_archive(path=remote_dir), body, silence=_SILENCE
                )
            finally:
                await body.aclose()
        finally:
            chunks.close()
        return archive.transfer()

    async def download(self, remote_path: str, local_dir: LocalPath) -> Transfer:
        """Copy ``remote_path`` (a directory's contents, or one file) into ``local_dir``, created if
        missing. The sandbox is not trusted: nothing is written through a link or outside
        ``local_dir``, and links that lead out are skipped and listed.

        It is extracted as it arrives. An archive that is damaged or does not arrive whole raises;
        what was extracted before that stays."""
        stream = await self._transport.open_stream(
            _api.read_archive(path=remote_path), silence=_SILENCE
        )
        try:
            download = await transfer.off_loop(Download, local_dir)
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
