"""The local side of a copy: a tree read into an archive, and one extracted.

Each as it is sent or arrives. Blocking: the async client runs it in a thread.

The archive of a download is not trusted: nothing is written through a link, or outside the
directory the caller chose.
"""

from __future__ import annotations

import contextlib
import errno
import os
import re
import stat
import sys
from collections.abc import Generator, Sequence
from typing import Final

from . import _tar
from .errors import InvalidRequestError, ProtocolError, RemoteIOError
from .models import SkippedLink, Transfer

LocalPath = str | os.PathLike[str]
"""A path on this machine."""

_BLOCK: Final = 256 * 1024
#: The skipped links a download lists, and the ones it remembers so that a hard link to one is
#: skipped too.
_SKIPPED_LISTED: Final = 1000
_SKIPPED_REMEMBERED: Final = 10_000
#: The bytes of a skipped link's path or target that are kept: Linux makes nothing longer.
_PATH_MAX: Final = 4096
_WINDOWS: Final = os.name == "nt"
#: What Windows takes for something other than a file of that name: ``\\`` is a separator, ``:`` a
#: drive or a stream, a trailing dot or space is dropped, and a device's name is the device.
_NOT_WINDOWS_NAME: Final = re.compile(
    rb'[\x00-\x1f<>:"|?*\\]|[. ]\Z|\A(con|prn|aux|nul|conin\$|conout\$|(com|lpt)[0-9])[ ]*(\.|\Z)',
    re.IGNORECASE,
)


# ---- upload ------------------------------------------------------------------------------------


class Upload:
    """The archive of ``sources``: a directory (its contents) or paths (each under its name)."""

    def __init__(self, sources: LocalPath | Sequence[LocalPath]) -> None:
        self._sources = sources
        self._files = self._dirs = self._links = self._bytes = 0

    def transfer(self) -> Transfer:
        return Transfer(files=self._files, dirs=self._dirs, links=self._links, bytes=self._bytes)

    def chunks(self) -> Generator[bytes]:
        """The archive, read as it is asked for: no more than a chunk or two is held."""
        held = bytearray()
        for piece in self._pieces():
            held += piece
            if len(held) >= _BLOCK:
                yield bytes(held)
                held.clear()
        if held:
            yield bytes(held)

    def _pieces(self) -> Generator[bytes]:
        sources = self._sources
        if isinstance(sources, (str, os.PathLike)):
            root = os.fsencode(sources)
            # `listdir` refuses what is not a directory.
            for name in sorted(os.listdir(root)):
                yield from self._add(name, os.path.join(root, name))
        else:
            named: list[tuple[bytes, bytes]] = []
            for source in sources:
                path = os.fsencode(source)
                base = os.path.basename(path.rstrip(b"/"))
                if base in (b"", b".", b".."):
                    raise InvalidRequestError(f"{os.fsdecode(path)!r} has no base name")
                named.append((base, path))
            for base, path in named:
                yield from self._add(base, path)
        yield _tar.END

    def _add(self, name: bytes, path: bytes) -> Generator[bytes]:
        found = os.lstat(path)
        shown = os.fsdecode(path)
        try:
            name.decode("utf-8")
        except UnicodeDecodeError:
            raise InvalidRequestError(f"{shown!r}: the name is not UTF-8") from None
        mode = stat.S_IMODE(found.st_mode) & 0o777
        mtime = max(found.st_mtime_ns // 1_000_000_000, 0)
        if stat.S_ISDIR(found.st_mode):
            yield _tar.header(_tar.Member(name, _tar.DIRECTORY, mode, 0, mtime))
            self._dirs += 1
            for child in sorted(os.listdir(path)):
                yield from self._add(name + b"/" + child, os.path.join(path, child))
        elif stat.S_ISLNK(found.st_mode):
            target = os.readlink(path)
            yield _tar.header(_tar.Member(name, _tar.SYMLINK, 0o777, 0, mtime, target))
            self._links += 1
        elif stat.S_ISREG(found.st_mode):
            size = found.st_size
            yield _tar.header(_tar.Member(name, _tar.FILE, mode, size, mtime))
            with open(path, "rb") as file:
                left = size
                while left:
                    data = file.read(min(left, _BLOCK))
                    if not data:
                        raise OSError(f"{shown}: changed while it was archived")
                    left -= len(data)
                    self._bytes += len(data)
                    yield data
            yield _tar.pad(size)
            self._files += 1
        else:
            what = (
                "a FIFO"
                if stat.S_ISFIFO(found.st_mode)
                else "a socket"
                if stat.S_ISSOCK(found.st_mode)
                else "a device"
            )
            raise InvalidRequestError(f"{shown}: {what} cannot be uploaded")


# ---- download ----------------------------------------------------------------------------------


def _quoted(name: bytes) -> str:
    return repr(name)[2:-1]


def _unsafe(name: bytes, why: str) -> ProtocolError:
    return ProtocolError(f"unsafe archive member {_quoted(name)}: {why}")


def _split(path: bytes) -> list[bytes]:
    return [c for c in path.split(b"/") if c not in (b"", b".")]


def _nameable(parts: list[bytes]) -> bool:
    """Whether each part names what it says on this system."""
    return not _WINDOWS or not any(_NOT_WINDOWS_NAME.search(p) for p in parts if p != b"..")


def _components(name: bytes, member: bytes, what: str = "") -> list[bytes]:
    """A name or link target as its components below the root."""
    if b"\0" in name:
        raise _unsafe(member, f"{what}it has a NUL")
    if name.startswith(b"/"):
        raise _unsafe(member, f"{what}it is absolute")
    parts = _split(name)
    if b".." in parts:
        raise _unsafe(member, f'{what}it has a ".." component')
    if not _nameable(parts):
        raise _unsafe(member, f"{what}Windows has no such name")
    return parts


def _in_the_way(path: bytes) -> IsADirectoryError:
    return IsADirectoryError(errno.EISDIR, "Is a directory", os.fsdecode(path))


class Download:
    """Extracts the archive it is fed under ``root``, which it creates.

    ``close`` it in every case; ``finish`` when the archive is over.
    """

    def __init__(self, root: LocalPath) -> None:
        os.makedirs(root, exist_ok=True)
        self._root = os.fsencode(root)
        self._reader = _tar.Reader(self)
        self._fd: int | None = None
        self._path = b""
        self._mode = self._mtime = 0
        #: (depth, path, mode, mtime) of directories, to finish at the end.
        self._directories: list[tuple[int, bytes, int, int]] = []
        self._written: set[bytes] = set()
        self._skipped: set[bytes] = set()
        self._skipped_links: list[SkippedLink] = []
        self._skipped_count = 0
        self._files = self._dirs = self._links = self._bytes = 0

    def feed(self, data: bytes) -> None:
        self._reader.feed(data)

    def finish(self) -> Transfer:
        """Check the archive was whole, then give the directories their modes and times."""
        self._reader.finish()
        for _, path, mode, mtime in sorted(self._directories, key=lambda d: -d[0]):
            os.chmod(path, mode & 0o777)
            os.utime(path, (mtime, mtime))
        return Transfer(
            files=self._files,
            dirs=self._dirs,
            links=self._links,
            bytes=self._bytes,
            skipped_links=tuple(self._skipped_links),
            skipped_link_count=self._skipped_count,
        )

    def close(self) -> None:
        """Let go of a file left open by a failure."""
        if self._fd is not None:
            fd, self._fd = self._fd, None
            with contextlib.suppress(OSError):
                os.close(fd)

    # ---- what stands on the disk ----------------------------------------------------------------

    def _parents(self, name: bytes, parts: list[bytes]) -> bytes:
        """Make every directory above the last part a real directory; the member's path."""
        path = self._root
        for part in parts[:-1]:
            path = os.path.join(path, part)
            try:
                found = os.lstat(path)
            except FileNotFoundError:
                os.mkdir(path, 0o755)
                os.chmod(path, 0o755)
                continue
            if not stat.S_ISDIR(found.st_mode):
                raise _unsafe(name, "a parent is not a directory (a link or a file)")
        return os.path.join(path, parts[-1])

    @staticmethod
    def _clear(path: bytes) -> bool:
        """Whether a real directory is there. Anything else in the way is removed."""
        try:
            found = os.lstat(path)
        except FileNotFoundError:
            return False
        if stat.S_ISDIR(found.st_mode):
            return True
        os.unlink(path)
        return False

    def _leads_out(self, target: bytes, at: list[bytes]) -> bool:
        """Whether a link leads out of the root, read from where it stands (``at``).

        A ``..`` is followed only out of a directory that is there as itself: such a directory is
        never replaced, while any other name may be, or become, a link whose own target is what
        ``..`` would then leave. Every link written passes this, so going through one stays inside.

        Returns:
            ``True`` when it does.
        """
        if target.startswith(b"/"):
            return True
        parts = _split(target)
        if not _nameable(parts):
            return True
        here = list(at)
        for part in parts:
            if part != b"..":
                here.append(part)
                continue
            if not here:
                return True
            try:
                found = os.lstat(os.path.join(self._root, *here))
            except OSError:
                return True
            if not stat.S_ISDIR(found.st_mode):
                return True
            here.pop()
        return False

    def _skip(self, parts: list[bytes], target: bytes) -> None:
        """Report a link that is not made. What stands where it would have been is left."""
        path = b"/".join(parts)
        if len(self._skipped) < _SKIPPED_REMEMBERED:
            self._skipped.add(path)
        if len(self._skipped_links) < _SKIPPED_LISTED:
            self._skipped_links.append(
                SkippedLink(
                    path=os.fsdecode(path[:_PATH_MAX]), target=os.fsdecode(target[:_PATH_MAX])
                )
            )
        self._skipped_count += 1

    # ---- the sink of the reader -----------------------------------------------------------------

    def begin(self, member: _tar.Member) -> None:
        name, kind = member.name, member.kind
        parts = _components(name, name)
        if not parts:
            # The root sets nothing on the directory the caller chose.
            if kind == _tar.DIRECTORY:
                return
            raise _unsafe(name, "it names the root")
        key = b"/".join(parts)
        if kind == _tar.DIRECTORY:
            path = self._parents(name, parts)
            if not self._clear(path):
                os.mkdir(path, 0o700)
            self._directories.append((len(parts), path, member.mode, member.mtime))
            self._dirs += 1
        elif kind == _tar.FILE:
            path = self._parents(name, parts)
            if self._clear(path):
                raise _in_the_way(path)
            # O_EXCL never follows a link at the final component.
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
            if sys.platform == "win32":
                flags |= os.O_BINARY
            else:
                flags |= os.O_NOFOLLOW
            self._fd = os.open(path, flags, 0o600)
            self._path, self._mode, self._mtime = path, member.mode, member.mtime
            self._written.add(key)
            self._files += 1
        elif kind == _tar.SYMLINK:
            path = self._parents(name, parts)
            if self._leads_out(member.link, parts[:-1]):
                self._skip(parts, member.link)
                return
            if self._clear(path):
                raise _in_the_way(path)
            os.symlink(member.link, path)
            self._links += 1
        elif kind == _tar.HARD_LINK:
            self._hard_link(name, parts, member.link)
        else:
            raise RemoteIOError(
                f"{_quoted(name)}: unsupported member type {kind.decode('latin-1')!r}"
            )

    def _hard_link(self, name: bytes, parts: list[bytes], link: bytes) -> None:
        # A hard link names its target from the root.
        out = self._leads_out(link, [])
        target: list[bytes] = []
        if not out:
            target = _components(link, name, "its link target is unsafe: ")
            key = b"/".join(target)
            if key not in self._written:
                # A link to a skipped link has nothing to name. Once too many were skipped to
                # remember them all, neither does any link to what was not written.
                out = key in self._skipped or len(self._skipped) == _SKIPPED_REMEMBERED
                if not out:
                    raise _unsafe(name, "a hard link must name a file this archive already wrote")
        path = self._parents(name, parts)
        if out:
            self._skip(parts, link)
            return
        if self._clear(path):
            raise _in_the_way(path)
        source = os.path.join(self._root, *target)
        try:
            regular = stat.S_ISREG(os.lstat(source).st_mode)
        except OSError:
            regular = False
        if not regular:
            raise _unsafe(name, "its link target is not a file")
        os.link(source, path)
        self._written.add(b"/".join(parts))
        self._links += 1

    def data(self, chunk: memoryview) -> None:
        if self._fd is None:
            return
        self._bytes += len(chunk)
        while chunk:
            chunk = chunk[os.write(self._fd, chunk) :]

    def end(self) -> None:
        if self._fd is None:
            return
        fd, self._fd = self._fd, None
        times = (self._mtime, self._mtime)
        try:
            if sys.platform != "win32":
                os.fchmod(fd, self._mode & 0o777)
                os.utime(fd, times)
        finally:
            os.close(fd)
        if sys.platform == "win32":
            os.chmod(self._path, self._mode & 0o777)
            os.utime(self._path, times)


def extract(archive: bytes, local_dir: LocalPath) -> Transfer:
    """Extract an archive already in memory: the local half of a download."""
    download = Download(local_dir)
    try:
        download.feed(archive)
        return download.finish()
    finally:
        download.close()
