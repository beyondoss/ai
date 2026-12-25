"""The tar subset of FILES-OVER-EXEC.md 5.8.

Headers for an upload, and a strict reader that is pushed a download as it arrives. Pure: no I/O.

The standard library's ``tarfile`` writes and decodes each header (``TarInfo``), but it does not
read the archive: it pulls from a file, and it takes a damaged header for the end of the archive.
Here a damaged or cut archive is an error, never a shorter success.
"""

from __future__ import annotations

import tarfile
from dataclasses import dataclass, replace
from typing import Final, Protocol

from .errors import ProtocolError

BLOCK: Final = 512
#: The end of an archive: two blocks of zeros.
END: Final = bytes(2 * BLOCK)
#: The most a long name, long link or pax member may be.
_META_MAX: Final = 1 << 20
_ENCODING: Final = "utf-8"
_ERRORS: Final = "surrogateescape"
_ZERO: Final = bytes(BLOCK)

FILE: Final = tarfile.REGTYPE
DIRECTORY: Final = tarfile.DIRTYPE
SYMLINK: Final = tarfile.SYMTYPE
HARD_LINK: Final = tarfile.LNKTYPE


@dataclass(frozen=True, slots=True)
class Member:
    """One member. Names are bytes, as the archive has them."""

    name: bytes
    kind: bytes
    mode: int = 0
    size: int = 0
    mtime: int = 0
    link: bytes = b""


class Sink(Protocol):
    def begin(self, member: Member) -> None: ...
    def data(self, chunk: memoryview) -> None: ...
    def end(self) -> None: ...


def pad(size: int) -> bytes:
    """The zeros that round ``size`` up to a block."""
    return bytes(-size % BLOCK)


def header(member: Member) -> bytes:
    """The header of a member, after its ``L``/``K`` members when a name is long.

    ``name`` is relative, with no trailing slash.

    Returns:
        The blocks to write before its data.
    """
    info = tarfile.TarInfo(member.name.decode(_ENCODING, _ERRORS))
    info.type = member.kind
    info.mode = member.mode & 0o777
    info.size = member.size if member.kind == FILE else 0
    info.mtime = member.mtime
    info.linkname = member.link.decode(_ENCODING, _ERRORS)
    return info.tobuf(tarfile.GNU_FORMAT, _ENCODING, _ERRORS)


def _damaged(why: str) -> ProtocolError:
    return ProtocolError(f"damaged tar archive: {why}")


@dataclass(slots=True)
class _Overrides:
    """What long-name and pax members say of a later member."""

    name: bytes | None = None
    link: bytes | None = None
    size: int | None = None


def _pax(text: bytes, into: _Overrides) -> None:
    r"""``LEN KEY=VALUE\\n`` records."""
    at = 0
    while at < len(text):
        space = text.find(b" ", at)
        digits = text[at:space] if space > at else b""
        length = int(digits) if digits.isdigit() else 0
        if length <= space - at + 1 or at + length > len(text):
            raise _damaged("bad pax record")
        key, equals, value = text[space + 1 : at + length].removesuffix(b"\n").partition(b"=")
        if equals:
            if key == b"path":
                into.name = value
            elif key == b"linkpath":
                into.link = value
            elif key == b"size":
                if not value.isdigit():
                    raise _damaged("bad pax size")
                into.size = int(value)
        at += length


class Reader:
    """An archive, fed in pieces of any size. ``finish`` says whether it was whole."""

    def __init__(self, sink: Sink) -> None:
        self._sink = sink
        self._header = bytearray()
        #: Content of the current member still to come, and its padding.
        self._left = 0
        self._pad = 0
        #: The text of a long-name or pax member being read, and its type.
        self._meta: bytearray | None = None
        self._meta_kind = b""
        self._open = False
        self._zeros = 0
        #: ``g`` records hold for every later member, the others for the next.
        self._global = _Overrides()
        self._next = _Overrides()

    def feed(self, data: bytes) -> None:
        view = memoryview(data)
        at = 0
        while at < len(view):
            if self._left:
                take = view[at : at + self._left]
                at += len(take)
                self._left -= len(take)
                if self._meta is not None:
                    self._meta += take
                else:
                    self._sink.data(take)
                if not self._left:
                    self._close()
            elif self._pad:
                skipped = min(self._pad, len(view) - at)
                at += skipped
                self._pad -= skipped
            elif self._zeros >= 2:
                # Only the zeros that fill the last record may follow the end.
                if any(view[at:]):
                    raise _damaged("data after its end")
                return
            else:
                take = view[at : at + BLOCK - len(self._header)]
                at += len(take)
                self._header += take
                if len(self._header) == BLOCK:
                    block = bytes(self._header)
                    self._header.clear()
                    self._block(block)

    def finish(self) -> None:
        if self._zeros < 2:
            raise _damaged("it ended before its end-of-archive blocks")

    def _close(self) -> None:
        if self._meta is None:
            if self._open:
                self._open = False
                self._sink.end()
            return
        text, self._meta = bytes(self._meta), None
        if self._meta_kind == tarfile.GNUTYPE_LONGNAME:
            self._next.name = text.partition(b"\0")[0]
        elif self._meta_kind == tarfile.GNUTYPE_LONGLINK:
            self._next.link = text.partition(b"\0")[0]
        else:
            _pax(text, self._global if self._meta_kind == tarfile.XGLTYPE else self._next)

    def _block(self, block: bytes) -> None:
        if block == _ZERO:
            self._zeros += 1
            return
        if self._zeros:
            raise _damaged("a zero block before a header")
        try:
            info = tarfile.TarInfo.frombuf(block, _ENCODING, _ERRORS)
        except tarfile.HeaderError as e:
            raise _damaged(f"bad header: {e}") from None
        # The raw type: `frombuf` calls an old-style file with a trailing slash a directory.
        kind = block[156:157]
        if kind in (b"\0", tarfile.CONTTYPE):
            kind = FILE
        if info.size < 0:
            raise _damaged("a negative size")
        if kind in (
            tarfile.GNUTYPE_LONGNAME,
            tarfile.GNUTYPE_LONGLINK,
            tarfile.XHDTYPE,
            tarfile.XGLTYPE,
        ):
            if info.size > _META_MAX:
                raise _damaged(f"a {info.size}-byte extension member")
            self._meta, self._meta_kind = bytearray(), kind
            self._left, self._pad = info.size, len(pad(info.size))
            if not info.size:
                self._close()
            return
        # `prefix` is a POSIX field: a GNU header keeps other things there.
        name = block[:100].partition(b"\0")[0]
        if block[257:263] == b"ustar\0" and (prefix := block[345:500].partition(b"\0")[0]):
            name = prefix + b"/" + name
        member = Member(
            name,
            kind,
            info.mode,
            info.size,
            max(int(info.mtime), 0),
            block[157:257].partition(b"\0")[0],
        )
        for said in (self._global, self._next):
            if said.name is not None:
                member = replace(member, name=said.name)
            if said.link is not None:
                member = replace(member, link=said.link)
            if said.size is not None:
                member = replace(member, size=said.size)
        self._next = _Overrides()
        # Only a file has content: a link or a directory with a size has none.
        content = member.size if kind == FILE else 0
        self._left, self._pad = content, len(pad(content))
        self._open = True
        self._sink.begin(member)
        if not content:
            self._close()
