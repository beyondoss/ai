"""``sb.files``: the sandbox's files. Every call is a ``/v1/files`` route but ``mkdir``, which execd
has no route for and is a command."""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator
from dataclasses import replace
from datetime import datetime
from typing import Final, Literal, Never

import msgspec

from .. import _api
from .._compat import for_async as compat
from .._compat import transfer_for_async as transfer
from ..errors import (
    DiskFullError,
    ExecdError,
    InvalidRequestError,
    PermissionDeniedError,
    ProtocolError,
    RemoteFileNotFoundError,
    RemoteIOError,
    RemoteIsADirectoryError,
    RemoteNotADirectoryError,
    RequestTimeoutError,
    TooLargeError,
)
from ..models import DirEntry, FileStat, Listing, SearchMatch, SearchResult
from .reading import AsyncReading
from .transport import LARGE, AsyncStream, AsyncTransport

#: The most ``read`` and ``read_bytes`` hold, unless the caller says otherwise.
MAX_READ: Final = 64 * 1024 * 1024
#: How long a file call's answer may say nothing: a large file is hashed before it is answered.
_SILENCE: Final = 120.0
#: The most one frame of a framed body holds: its length is a ``u32``.
_FRAME_MAX: Final = 0xFFFF_FFFF
_MKDIR_TIMEOUT: Final = 120.0
#: A path that names more than it looks: only slashes, or ending in ``.`` or ``..``.
_NOT_AN_ENTRY: Final = re.compile(r"^/+\Z|(^|/)\.\.?/*\Z")


def _count(name: str, value: int | None) -> None:
    if value is not None and value < 0:
        raise InvalidRequestError(f"{name} must be zero or more")


def _not_found(error: RemoteNotADirectoryError) -> RemoteFileNotFoundError:
    """A path below a file names nothing."""
    return RemoteFileNotFoundError(
        error.message,
        code="not_found",
        status=error.status,
        nothing_written=error.nothing_written,
    )


def _stat(answer: _api.Stat) -> FileStat:
    try:
        mtime = datetime.fromisoformat(answer.mtime)
        mode = int(answer.mode, 8)
    except (ValueError, OverflowError) as e:
        raise ProtocolError(f"a stat with a bad time or mode: {e}") from e
    return FileStat(
        path=answer.path,
        kind=answer.kind,
        size=answer.size,
        mtime=mtime,
        mode=mode,
        writable=answer.writable,
        symlink=answer.symlink,
        etag=answer.etag,
    )


def _framed_piece(block: object) -> bytes:
    if isinstance(block, memoryview):
        return block.tobytes()
    if isinstance(block, (bytes, bytearray)):
        return bytes(block)
    raise InvalidRequestError("a streamed write takes bytes: open the file in binary mode")


async def _framed(data: transfer.Stream) -> AsyncGenerator[bytes]:
    """``data`` as frames of a ``u32`` length and that many bytes, a zero length last, which is
    sent only when the source ends."""
    blocks = transfer.blocks(data)
    try:
        async for block in blocks:
            piece = _framed_piece(block)
            # An empty frame would read as the end.
            for at in range(0, len(piece), _FRAME_MAX):
                part = piece[at : at + _FRAME_MAX]
                yield len(part).to_bytes(4, "big")
                yield part
        yield bytes(4)
    finally:
        await blocks.aclose()


async def _open_read(
    transport: AsyncTransport, path: str, offset: int, length: int | None
) -> AsyncStream[Never] | None:
    """The answer of a read, or ``None`` for a window past the end."""
    _count("offset", offset)
    _count("length", length)
    ranged = offset > 0 or length is not None
    asked: str | None = None
    if ranged:
        # No bytes still asks for one, so that a path that cannot be read says so.
        last = "" if length is None else str(offset + max(length, 1) - 1)
        asked = f"bytes={offset}-{last}"
    op = _api.read_file(path=path, etag=False, range_=asked)
    stream = await transport.try_open(op, silence=_SILENCE)
    if not isinstance(stream, AsyncStream):
        if stream.status == 416:
            return None
        if isinstance(stream.error, RemoteNotADirectoryError):
            raise _not_found(stream.error)
        raise stream.error
    if ranged and stream.status != 206:
        await stream.aclose()
        raise ProtocolError(f"{transport.label} answered a range with {stream.status}")
    return stream


async def _chunks(stream: AsyncStream[Never] | None, length: int | None) -> AsyncGenerator[bytes]:
    if stream is None or length == 0:
        return
    while (chunk := await stream.read()) is not None:
        yield chunk


@compat.contextmanager
async def _opened(
    transport: AsyncTransport, path: str, offset: int, length: int | None
) -> AsyncGenerator[AsyncReading[bytes]]:
    stream = await _open_read(transport, path, offset, length)
    try:
        chunks = AsyncReading(_chunks(stream, length))
        try:
            yield chunks
        finally:
            await chunks.aclose()
    finally:
        if stream is not None:
            await stream.aclose()


def _command_failed(prefix: str, stderr: bytes) -> ExecdError:
    """``mkdir``'s failure. A command has no error code: its own words are all there is."""
    lines = stderr.decode("utf-8", "replace").strip().splitlines()
    said = lines[-1] if lines else "command failed"
    low = said.lower()
    kinds: tuple[tuple[str, type[ExecdError]], ...] = (
        ("no such file or directory", RemoteFileNotFoundError),
        ("is a directory", RemoteIsADirectoryError),
        ("not a directory", RemoteNotADirectoryError),
        ("permission denied", PermissionDeniedError),
        ("no space left", DiskFullError),
    )
    kind = next((cls for words, cls in kinds if words in low), RemoteIOError)
    return kind(f"{prefix}: {said}")


class AsyncFiles:
    """The sandbox's files. A path is absolute, or relative to execd's root."""

    def __init__(self, transport: AsyncTransport) -> None:
        self._transport = transport

    async def stat(self, path: str, *, etag: bool = False) -> FileStat | None:
        """What is at ``path``, or ``None`` when nothing is (a missing parent, a broken link, a path
        below a file). ``etag`` hashes the whole file, for ``write(if_match=)``."""
        op = _api.stat_file(path=path, etag=None if etag else False)
        try:
            answer = await self._transport.send(op, silence=_SILENCE)
        except (RemoteFileNotFoundError, RemoteNotADirectoryError):
            return None
        return _stat(answer)

    async def read(self, path: str, *, max_bytes: int = MAX_READ) -> str:
        """The whole file as UTF-8 text, with U+FFFD for what is not and no byte-order mark."""
        data = await self.read_bytes(path, max_bytes=max_bytes)
        if len(data) > LARGE:
            return await transfer.off_loop(data.decode, "utf-8-sig", "replace")
        return data.decode("utf-8-sig", "replace")

    async def read_bytes(
        self, path: str, *, offset: int = 0, length: int | None = None, max_bytes: int = MAX_READ
    ) -> bytes:
        """The file's bytes: all of them, or at most ``length`` from ``offset``. One request, so
        one version of the file. A symlink is followed; a directory, FIFO or device is refused.

        More than ``max_bytes`` is ``TooLargeError``: use ``open`` for a large file."""
        parts: list[bytes] = []
        size = 0
        async with self.open(path, offset=offset, length=length) as chunks:
            async for chunk in chunks:
                size += len(chunk)
                if size > max_bytes:
                    raise TooLargeError(f"{path} is over {max_bytes} bytes: read it with open()")
                parts.append(chunk)
        if size > LARGE:
            return await transfer.off_loop(b"".join, parts)
        return b"".join(parts)

    def open(
        self, path: str, *, offset: int = 0, length: int | None = None
    ) -> compat.AbstractAsyncContextManager[AsyncReading[bytes]]:
        """``read_bytes`` in chunks as they arrive: nothing holds the file. A file that is cut
        short on the way is a ``TransportError``."""
        return _opened(self._transport, path, offset, length)

    async def write(
        self,
        path: str,
        data: transfer.Source,
        *,
        if_match: str | None = None,
        create_only: bool = False,
    ) -> FileStat:
        """Replace the file's content, atomically, making missing parent directories. It keeps the
        file's owner and mode, and writes through symlinks. The answer is the new ``stat``, with
        its ``etag``.

        ``data`` is text (sent as UTF-8), bytes, a binary file, or an iterable of bytes. The last
        two are sent as they are read, never held whole, and never sent again; if reading them
        fails, that error is raised and the old file is kept. A write that is broken off waits for
        the read of the source it is in.

        ``if_match``: write only if the file's ETag is still this one. ``create_only``: write only
        if nothing is there. Otherwise ``PreconditionFailedError``, and nothing is written."""
        if if_match is not None and create_only:
            raise InvalidRequestError("give if_match or create_only, not both")
        only: Literal["*"] | None = "*" if create_only else None
        body: bytes | None = None
        source: transfer.Stream | None = None
        if isinstance(data, str):
            try:
                body = data.encode()
            except UnicodeEncodeError:
                raise InvalidRequestError("the text has a character UTF-8 cannot carry") from None
        elif isinstance(data, memoryview):
            body = data.tobytes()
        elif isinstance(data, (bytes, bytearray)):
            body = bytes(data)
        else:
            source = data
        try:
            if source is None:
                op = _api.write_file(path=path, if_match=if_match, if_none_match=only)
                answer = await self._transport.send(replace(op, body=body), silence=_SILENCE)
            else:
                op = _api.write_file(path=path, framed=True, if_match=if_match, if_none_match=only)
                frames = _framed(source)
                try:
                    answer = await self._transport.upload(op, frames, silence=_SILENCE)
                finally:
                    await frames.aclose()
        except RemoteNotADirectoryError as e:
            raise _not_found(e) from e
        return _stat(answer)

    async def list(
        self,
        path: str,
        *,
        glob: str | None = None,
        depth: int | None = None,
        limit: int | None = None,
        ignore: bool = False,
    ) -> Listing:
        """The entries of a directory, hidden ones included. ``depth`` is 1 unless a ``glob`` is
        given; ``limit`` is 1000 unless given, at most 10000. ``ignore`` leaves out what
        ``.gitignore`` names, and ``.git``. Listing a file is ``RemoteNotADirectoryError``.

        Look at ``truncated`` and ``skipped_unreadable``: the list may not be all there is."""
        _count("depth", depth)
        _count("limit", limit)
        op = _api.list_files(
            path=path, glob=glob, depth=depth, limit=limit, ignore=None if ignore else False
        )
        answer = await self._transport.send(op, silence=_SILENCE)
        return Listing(
            entries=tuple(
                DirEntry(path=e.path, kind=e.kind, size=e.size, symlink=e.symlink)
                for e in answer.entries
            ),
            truncated=answer.truncated,
            truncated_by=answer.truncated_by,
            skipped_unreadable=answer.skipped_unreadable or 0,
        )

    async def search(
        self,
        pattern: str,
        *,
        path: str,
        literal: bool = False,
        ignore_case: bool = False,
        glob: str | None = None,
        before: int | None = None,
        after: int | None = None,
        limit: int | None = None,
        ignore: bool = True,
    ) -> SearchResult:
        """Search file contents under ``path`` for a regular expression (Rust's syntax), or plain
        text with ``literal``. Binary files are skipped, and so are ignored files and ``.git``
        unless ``ignore`` is false. ``limit`` counts matching lines, 100 unless given. A bad
        pattern or glob is ``InvalidQueryError``."""
        _count("before", before)
        _count("after", after)
        _count("limit", limit)
        op = _api.search_files(
            path=path,
            q=pattern,
            literal=True if literal else None,
            ignore_case=True if ignore_case else None,
            glob=glob,
            before=before,
            after=after,
            limit=limit,
            ignore=None if ignore else False,
        )
        answer = await self._transport.send(op, silence=_SILENCE)
        return SearchResult(
            matches=tuple(
                SearchMatch(path=m.path, line=m.line, text=m.text, is_match=m.is_match)
                for m in answer.matches
            ),
            truncated=answer.truncated,
            truncated_by=answer.truncated_by,
            skipped_unreadable=answer.skipped_unreadable or 0,
        )

    async def delete(self, path: str, *, recursive: bool = False) -> None:
        """Delete a file, symlink or directory: the path itself goes, never a link's target. A
        directory that is not empty needs ``recursive``. A missing path is an error. A path that is
        only slashes, or ends in ``.`` or ``..``, is refused."""
        if not path or _NOT_AN_ENTRY.search(path):
            raise InvalidRequestError(f"path must name an entry, not {path!r}")
        op = _api.delete_file(path=path, recursive=True if recursive else None)
        await self._transport.send(op, silence=_SILENCE)

    async def mkdir(self, path: str) -> None:
        """``mkdir -p``: making what is there is fine."""
        try:
            op = _api.exec_(
                _api.ExecRequest(
                    command="mkdir",
                    args=["-p", "--", path],
                    timeout_ms=int(_MKDIR_TIMEOUT * 1000),
                )
            )
        except (UnicodeError, msgspec.MsgspecError):
            raise InvalidRequestError("the path is not UTF-8") from None
        answer = await self._transport.send(op, silence=_MKDIR_TIMEOUT)
        if answer.timed_out:
            raise RequestTimeoutError(f"create {path}: mkdir ran past its time limit")
        if answer.exit_code != 0:
            raise _command_failed(f"create {path}", answer.stderr)
