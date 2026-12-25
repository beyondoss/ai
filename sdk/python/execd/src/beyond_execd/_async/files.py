"""``sb.files``: the sandbox's files.

Every call is a ``/v1/files`` route but ``mkdir``, which execd has no route for and is a command.
"""

from __future__ import annotations

import math
import re
from calendar import timegm
from collections.abc import AsyncGenerator
from dataclasses import replace
from datetime import datetime
from typing import Final, Literal, Never

import msgspec

from .. import _api
from .._args import count, limit, text
from .._args import limit as size_of
from .._compat import for_async as compat
from .._compat import transfer_for_async as transfer
from .._words import ENTRY_KINDS, TRUNCATIONS, TruncatedBy, known
from ..errors import (
    DiskFullError,
    ExecdError,
    InvalidRequestError,
    InvalidTypeError,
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
#: The most a listing or a search may be: 10000 entries fit.
_MAX_ENTRIES: Final = 64 * 1024 * 1024
#: How long a file call's answer may say nothing: a large file is hashed before it is answered.
_SILENCE: Final = 120.0
#: The most one frame of a framed body holds: its length is a ``u32``.
_FRAME_MAX: Final = 0xFFFF_FFFF
_MKDIR_TIMEOUT: Final = 120.0
#: A path that names more than it looks: only slashes, or ending in ``.`` or ``..``.
_NOT_AN_ENTRY: Final = re.compile(r"^/+\Z|(^|/)\.\.?/*\Z")


_FRACTION: Final = re.compile(r"\.([0-9]+)")
#: The depth that asks for all of it.
_ALL_DEPTHS: Final = 2**31 - 1


def _optional(value: int | None, name: str) -> int | None:
    return None if value is None else count(value, name)


def _cut(word: str | None) -> TruncatedBy | None:
    return None if word is None else known(word, TRUNCATIONS) or "unknown"


def _not_found(error: RemoteNotADirectoryError) -> RemoteFileNotFoundError:
    """A path below a file names nothing."""
    return RemoteFileNotFoundError(
        error.message,
        code="not_found",
        status=error.status,
        nothing_written=error.nothing_written,
    )


def _nanoseconds(time: datetime, sent: str) -> int:
    """``time`` in nanoseconds since 1970, with the digits of ``sent`` that ``datetime`` drops."""
    fraction = _FRACTION.search(sent)
    digits = fraction[1][:9].ljust(9, "0") if fraction else "0"
    return timegm(time.utctimetuple()) * 1_000_000_000 + int(digits)


def _stat(answer: _api.Stat) -> FileStat:
    try:
        mtime = datetime.fromisoformat(answer.mtime)
        mtime_ns = _nanoseconds(mtime, answer.mtime)
        mode = int(answer.mode, 8)
    except (ValueError, OverflowError) as e:
        raise ProtocolError(f"a stat with a bad time or mode: {e}") from e
    return FileStat(
        path=answer.path,
        kind=known(answer.kind, ENTRY_KINDS) or "unknown",
        api_kind=answer.kind,
        size=answer.size,
        mtime=mtime,
        mtime_ns=mtime_ns,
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
    raise InvalidTypeError("a streamed write takes bytes: open the file in binary mode")


async def _framed(data: transfer.Stream) -> AsyncGenerator[bytes]:
    """``data`` as frames of a ``u32`` length and that many bytes.

    A zero length comes last, which is sent only when the source ends.

    Yields:
        Each frame, header and bytes.
    """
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
    transport: AsyncTransport, path: str, offset: int, length: float | None
) -> AsyncStream[Never] | None:
    """The answer of a read, or ``None`` for a window past the end."""
    text(path, "path")
    count(offset, "offset")
    size = limit(length, "length")
    length = None if size is None or size == math.inf else int(size)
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


async def _chunks(stream: AsyncStream[Never] | None, length: float | None) -> AsyncGenerator[bytes]:
    if stream is None or length == 0:
        return
    while (chunk := await stream.read()) is not None:
        yield chunk


@compat.contextmanager
async def _opened(
    transport: AsyncTransport, path: str, offset: int, length: float | None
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
    """The sandbox's files, as ``sandbox.files``.

    A path is absolute, or relative to execd's root.
    """

    def __init__(self, transport: AsyncTransport) -> None:
        """Make the files of a sandbox. Use ``sb.files``.

        Args:
            transport: The connection it sends on.
        """
        self._transport = transport

    async def stat(self, path: str, *, etag: bool = False) -> FileStat | None:
        """Say what is at a path.

        Args:
            path: The path.
            etag: Hash the whole file, for ``write(if_match=)``. Left out, no ``etag``.

        Returns:
            What is there, or ``None`` when nothing is: a missing parent, a broken link, a path
            below a file.
        """
        op = _api.stat_file(path=text(path, "path"), etag=None if etag else False)
        try:
            answer = await self._transport.send(op, silence=_SILENCE)
        except (RemoteFileNotFoundError, RemoteNotADirectoryError):
            return None
        return _stat(answer)

    async def read(self, path: str, *, max_bytes: float | None = None) -> str:
        """Read the whole file as UTF-8 text, with U+FFFD for what is not and no byte-order mark.

        Example:
            ```python
            config = await sandbox.files.read("/etc/hosts")
            ```

        Args:
            path: The file.
            max_bytes: The most to hold. Left out, 64 MiB; ``math.inf``: no limit.

        Returns:
            The text.

        Raises:
            RemoteFileNotFoundError: Nothing is at ``path``.
            TooLargeError: The file is over ``max_bytes``: use ``open``.
        """
        data = await self.read_bytes(path, max_bytes=max_bytes)
        if len(data) > LARGE:
            return await transfer.off_loop(data.decode, "utf-8-sig", "replace")
        return data.decode("utf-8-sig", "replace")

    async def read_bytes(
        self,
        path: str,
        *,
        offset: int = 0,
        length: float | None = None,
        max_bytes: float | None = None,
    ) -> bytes:
        """Read the file's bytes, in one request and so of one version of it.

        A symlink is followed; a directory, FIFO or device is refused.

        Args:
            path: The file.
            offset: Where to start. Left out, the start.
            length: The most bytes from ``offset``. Left out, or ``math.inf``: to the end.
            max_bytes: The most to hold. Left out, 64 MiB; ``math.inf``: no limit.

        Returns:
            The bytes; empty for an ``offset`` past the end.

        Raises:
            RemoteFileNotFoundError: Nothing is at ``path``.
            TooLargeError: Over ``max_bytes``: use ``open``.
        """
        most = limit(max_bytes, "max_bytes")
        most = MAX_READ if most is None else most
        parts: list[bytes] = []
        size = 0
        async with self.open(path, offset=offset, length=length) as chunks:
            async for chunk in chunks:
                size += len(chunk)
                if size > most:
                    raise TooLargeError(f"{path} is over {most} bytes: read it with open()")
                parts.append(chunk)
        if size > LARGE:
            return await transfer.off_loop(b"".join, parts)
        return b"".join(parts)

    def open(
        self, path: str, *, offset: int = 0, length: float | None = None
    ) -> compat.AbstractAsyncContextManager[AsyncReading[bytes]]:
        """Read a file in chunks as they arrive: nothing holds the whole of it.

        Example:
            ```python
            async with sandbox.files.open("/var/log/big") as chunks:
                async for chunk in chunks:
                    out.write(chunk)
            ```

        Args:
            path: The file.
            offset: Where to start. Left out, the start.
            length: The most bytes from ``offset``. Left out, or ``math.inf``: to the end.

        Returns:
            A context manager giving the chunks.

        Raises:
            RemoteFileNotFoundError: Nothing is at ``path``.
            TransportError: The file was cut short on the way.
        """
        return _opened(self._transport, path, offset, length)

    async def write(
        self,
        path: str,
        data: transfer.AsyncWriteData,
        *,
        if_match: str | None = None,
        create_only: bool = False,
    ) -> FileStat:
        """Replace a file's content, atomically, making missing parent directories.

        It keeps the file's owner and mode, and writes through symlinks. ``path`` and ``data`` are
        in the order every write call has.

        Example:
            ```python
            await sandbox.files.write("/work/notes.txt", "hello")
            with open("model.bin", "rb") as source:
                await sandbox.files.write("/work/model.bin", source)
            ```

        Args:
            path: The file.
            data: Text (sent as UTF-8), bytes, a binary file, or an iterable of bytes. The last two
                are sent as they are read, never held whole and never sent again. A write that is
                broken off waits for the read of the source it is in.
            if_match: Write only if the file's ETag is still this one. Left out, whatever is there.
            create_only: Write only if nothing is there. Left out, replace what is.

        Returns:
            The new ``stat``, with its ``etag``.

        Raises:
            PreconditionFailedError: ``if_match`` or ``create_only`` did not hold: nothing was
                written.
            OSError: ``data`` could not be read: the old file is kept.
            TransportError: The connection broke; ``nothing_written`` says whether it can have
                been applied.
        """
        text(path, "path")
        if if_match is not None:
            text(if_match, "if_match")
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
        elif transfer.is_stream(data):
            source = data
        else:
            raise InvalidTypeError("data is text, bytes, a binary file, or an iterable of bytes")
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
        depth: float | None = None,
        limit: int | None = None,
        ignore: bool = False,
    ) -> Listing:
        """List a directory, hidden entries included.

        The list may not be all there is: see ``truncated`` and ``skipped_unreadable``.

        Args:
            path: The directory.
            glob: Keep what matches. Left out, everything.
            depth: How deep to go; ``math.inf`` for all of it. Left out, 1, or all with a ``glob``.
            limit: The most entries, at most 10000. Left out, 1000.
            ignore: Leave out what ``.gitignore`` names, and ``.git``. Left out, they are listed.

        Returns:
            The entries.

        Raises:
            RemoteFileNotFoundError: Nothing is at ``path``.
            RemoteNotADirectoryError: ``path`` is a file.
        """
        deep = size_of(depth, "depth")
        op = _api.list_files(
            path=text(path, "path"),
            glob=None if glob is None else text(glob, "glob"),
            depth=None if deep is None else int(min(deep, _ALL_DEPTHS)),
            limit=_optional(limit, "limit"),
            ignore=None if ignore else False,
        )
        answer = await self._transport.send(op, silence=_SILENCE, cap=_MAX_ENTRIES)
        return Listing(
            entries=tuple(
                DirEntry(
                    path=e.path,
                    kind=known(e.kind, ENTRY_KINDS) or "unknown",
                    api_kind=e.kind,
                    size=e.size,
                    symlink=e.symlink,
                )
                for e in answer.entries
            ),
            truncated=answer.truncated,
            truncated_by=_cut(answer.truncated_by),
            api_truncated_by=answer.truncated_by,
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
        """Search the contents of files. Binary files are skipped.

        Example:
            ```python
            found = await sandbox.files.search("TODO", path="/work", glob="*.py")
            for match in found.matches:
                print(match.path, match.line, match.text)
            ```

        Args:
            pattern: A regular expression, in Rust's syntax.
            path: The file or directory to search.
            literal: ``pattern`` is plain text. Left out, a regular expression.
            ignore_case: Match either case. Left out, case counts.
            glob: Search the files that match. Left out, all of them.
            before: Lines of context before each match. Left out, none.
            after: Lines of context after each match. Left out, none.
            limit: The most matching lines, at most 10000. Left out, 100.
            ignore: Skip ignored files and ``.git``. Left out, they are skipped.

        Returns:
            The matches.

        Raises:
            InvalidQueryError: The pattern or glob is refused.
            RemoteFileNotFoundError: Nothing is at ``path``.
        """
        op = _api.search_files(
            path=text(path, "path"),
            q=text(pattern, "pattern"),
            literal=True if literal else None,
            ignore_case=True if ignore_case else None,
            glob=None if glob is None else text(glob, "glob"),
            before=_optional(before, "before"),
            after=_optional(after, "after"),
            limit=_optional(limit, "limit"),
            ignore=None if ignore else False,
        )
        answer = await self._transport.send(op, silence=_SILENCE, cap=_MAX_ENTRIES)
        return SearchResult(
            matches=tuple(
                SearchMatch(path=m.path, line=m.line, text=m.text, is_match=m.is_match)
                for m in answer.matches
            ),
            truncated=answer.truncated,
            truncated_by=_cut(answer.truncated_by),
            api_truncated_by=answer.truncated_by,
            skipped_unreadable=answer.skipped_unreadable or 0,
        )

    async def delete(self, path: str, *, recursive: bool = False) -> None:
        """Delete a file, symlink or directory: the path itself goes, never a link's target.

        A path that is only slashes, or ends in ``.`` or ``..``, is refused.

        Args:
            path: What to delete.
            recursive: Delete a directory with what is in it. Left out, only an empty one.

        Raises:
            RemoteFileNotFoundError: Nothing is at ``path``.
            ConflictError: The directory is not empty.
        """
        text(path, "path")
        if not path or _NOT_AN_ENTRY.search(path):
            raise InvalidRequestError(f"path must name an entry, not {path!r}")
        op = _api.delete_file(path=path, recursive=True if recursive else None)
        await self._transport.send(op, silence=_SILENCE)

    async def mkdir(self, path: str) -> None:
        """Make a directory and its parents, as ``mkdir -p``: making what is there is fine.

        Args:
            path: The directory.

        Raises:
            RemoteNotADirectoryError: A file is in the way.
            PermissionDeniedError: It may not be made.
        """
        try:
            op = _api.exec_(
                _api.ExecRequest(
                    command="mkdir",
                    args=["-p", "--", text(path, "path")],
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
