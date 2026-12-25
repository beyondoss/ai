"""The layer-2 file ops.

The driver contract (DRIVER.md, FILES-OVER-EXEC 5) is the one every client shares; ``sb.files`` talks
to execd's ``/v1`` routes and differs from it on purpose. Only this adapter bridges the two, as
TypeScript's ``driver-files.ts`` does, and every difference it hides is listed here:

1. ``write`` makes missing parents; the contract refuses a missing one.
2. ``stat`` and ``read`` say ``permission_denied`` for a path that cannot be looked up; the contract
   says it is not there.
3. ``read`` refuses a device; the contract reads it (``/dev/null`` is empty).
4. ``list`` of a file is ``not_a_directory`` and of a broken link ``not_found``; the contract lists
   nothing.
5. ``list`` gives a link its target's size; the contract gives the link's own.
6. ``list`` has one way of listing; where ``find`` has no ``-printf`` (probed, or ``find_printf:
   false`` forced), the contract's is coarser: no sizes, a link is a ``file``, broken links listed.
7. ``write_if_unchanged`` guards by mtime; ``files.write`` guards by ETag.
8. ``write`` refuses a device as ``invalid_request``; the contract fails to make its temp beside it,
   which is ``permission_denied``.
9. A ``list`` cut by its limit keeps the first names in byte order; the contract keeps whichever the
   directory gives first.
10. A chain of links too long to follow is ``invalid_request`` to ``write``; the contract says ``io``.
11. ``upload`` and ``download`` take a path relative to execd's root; the contract refuses one.
12. ``upload`` onto a file is ``archive_conflict``; the contract says ``not_a_directory``.
13. ``download`` of a tree holding an unreadable file ends as a damaged archive (``protocol``); the
    contract says ``permission_denied``.
14. ``search`` is not offered, so its cells are not in the matrix: ``files.search`` is execd's one
    engine, and the contract's cells need the sandbox's own (grep dialects, ignore rules).
15. ``write`` or ``upload`` to a read-only file system is ``permission_denied``; the contract says
    ``io``.
"""

from __future__ import annotations

import math
import os
from collections.abc import Callable, Coroutine
from typing import Protocol, TypeVar

import msgspec

from beyond_execd import (
    AsyncSandbox,
    ConflictError,
    ExecResult,
    FileStat,
    InvalidRequestError,
    Listing,
    PermissionDeniedError,
    RemoteFileNotFoundError,
    RemoteIOError,
    RemoteNotADirectoryError,
    Sandbox,
    Transfer,
)

from . import requests as R
from .answers import Answer
from .client import AsyncClient, Plan, SyncClient

T = TypeVar("T")


class Api(Protocol):
    """The calls the adapter makes. Each bridge is written once, against this."""

    async def run(self, argv: list[str]) -> ExecResult: ...
    async def stat(self, path: str) -> FileStat | None: ...
    async def read(self, path: str, offset: int, length: int | None) -> bytes: ...
    async def write(self, path: str, data: bytes) -> None: ...
    async def listing(self, path: str) -> Listing: ...
    async def mkdir(self, path: str) -> None: ...
    async def upload(self, sources: str | list[str], path: str) -> Transfer: ...
    async def download(self, path: str, local: str) -> Transfer: ...


class _Sync:
    """The blocking client behind ``Api``: its coroutines never suspend."""

    def __init__(self, sb: Sandbox) -> None:
        self.sb = sb

    async def run(self, argv: list[str]) -> ExecResult:
        return self.sb.exec(argv, timeout=10)

    async def stat(self, path: str) -> FileStat | None:
        return self.sb.files.stat(path)

    async def read(self, path: str, offset: int, length: int | None) -> bytes:
        return self.sb.files.read_bytes(path, offset=offset, length=length)

    async def write(self, path: str, data: bytes) -> None:
        self.sb.files.write(path, data)

    async def listing(self, path: str) -> Listing:
        return self.sb.files.list(path, limit=10_000)

    async def mkdir(self, path: str) -> None:
        self.sb.files.mkdir(path)

    async def upload(self, sources: str | list[str], path: str) -> Transfer:
        return self.sb.upload(sources, to=path)

    async def download(self, path: str, local: str) -> Transfer:
        return self.sb.download(path, to=local)


class _Async:
    def __init__(self, sb: AsyncSandbox) -> None:
        self.sb = sb

    async def run(self, argv: list[str]) -> ExecResult:
        return await self.sb.exec(argv, timeout=10)

    async def stat(self, path: str) -> FileStat | None:
        return await self.sb.files.stat(path)

    async def read(self, path: str, offset: int, length: int | None) -> bytes:
        return await self.sb.files.read_bytes(path, offset=offset, length=length)

    async def write(self, path: str, data: bytes) -> None:
        await self.sb.files.write(path, data)

    async def listing(self, path: str) -> Listing:
        return await self.sb.files.list(path, limit=10_000)

    async def mkdir(self, path: str) -> None:
        await self.sb.files.mkdir(path)

    async def upload(self, sources: str | list[str], path: str) -> Transfer:
        return await self.sb.upload(sources, to=path)

    async def download(self, path: str, local: str) -> Transfer:
        return await self.sb.download(path, to=local)


def _now(running: Coroutine[object, object, T]) -> T:
    """A coroutine that never suspends, run to its end."""
    try:
        running.send(None)
    except StopIteration as done:
        value: T = done.value
        return value
    raise RuntimeError("the blocking client suspended")


def both(call: Callable[[Api], Coroutine[object, object, Answer]]) -> Plan:
    def run(c: SyncClient) -> Answer:
        return _now(call(_Sync(c.sb)))

    async def arun(c: AsyncClient) -> Answer:
        return await call(_Async(c.sb))

    return Plan(run, arun)


# ---- the sandbox's environment -----------------------------------------------------------------

_PROBE = "\n".join(
    [
        "rg --version >/dev/null 2>&1 && echo rg",
        "grep -rnZ -e __cap_probe__ -- /dev/null >/dev/null 2>&1; [ $? -le 1 ] && echo grep_null",
        '[ "$(find /dev/null -maxdepth 0 -printf %y 2>/dev/null)" = c ] && echo find_printf',
        '[ "$(printf abc | dd iflag=skip_bytes,count_bytes skip=1 count=1 status=none 2>/dev/null | base64 -w0 2>/dev/null)" = Yg== ] && echo read_window',
        "true",
    ]
)


class _Caps(msgspec.Struct):
    """What ``CONFORMANCE_CAPS`` forces, so one sandbox can walk every rung."""

    find_printf: bool | None = None
    search_engine: str | None = None


def _forced() -> _Caps:
    raw = os.environ.get("CONFORMANCE_CAPS", "").strip()
    return msgspec.json.decode(raw, type=_Caps) if raw else _Caps()


async def _probe(api: Api) -> Answer:
    r = await api.run(["sh", "-c", _PROBE])
    if not r.ok:
        raise RemoteIOError("environment probe failed")
    found = set(r.stdout_text.split("\n"))
    forced = _forced()
    engine = "rg" if "rg" in found else "grep" if "grep_null" in found else "busybox-grep"
    return {
        "search_engine": forced.search_engine or engine,
        "find_printf": "find_printf" in found if forced.find_printf is None else forced.find_printf,
        "read_window": "read_window" in found,
    }


#: One driver process talks to one sandbox.
_find_printf: list[bool] = []


async def _has_find_printf(api: Api) -> bool:
    forced = _forced().find_printf
    if forced is not None:
        return forced
    if not _find_printf:
        _find_printf.append((await _probe(api))["find_printf"] is True)
    return _find_printf[0]


def capabilities(_: bytes) -> Plan:
    return both(_probe)


# ---- files -------------------------------------------------------------------------------------


async def _lookup(api: Api, path: str) -> FileStat | None:
    """Difference 2: what cannot be looked up is not there. A loop of links is a broken link."""
    try:
        return await api.stat(path)
    except PermissionDeniedError:
        return None
    except InvalidRequestError as e:
        if "symbolic links" in e.message:
            return None
        raise


def _seconds(st: FileStat) -> float:
    """The number every driver gives for a time: its digits read as one."""
    return float(f"{st.mtime_ns // 1_000_000_000}.{st.mtime_ns % 1_000_000_000:09d}")


def stat(line: bytes) -> Plan:
    r = R.decode(line, R.Path)

    async def call(api: Api) -> Answer:
        st = await _lookup(api, r.path)
        if st is None:
            return {"exists": False}
        return {
            "exists": True,
            "kind": "dir" if st.kind == "directory" else st.kind,
            "size": st.size,
            "mtime": _seconds(st),
            "writable": st.writable,
        }

    return both(call)


def read(line: bytes) -> Plan:
    r = R.decode(line, R.ReadFile)

    async def call(api: Api) -> Answer:
        try:
            return {"data_b64": await api.read(r.path, r.offset or 0, r.max)}
        except PermissionDeniedError as e:
            if await _lookup(api, r.path) is None:
                raise RemoteFileNotFoundError(e.message) from e
            raise
        except InvalidRequestError:
            st = await _lookup(api, r.path)
            if st is not None and st.kind == "other":
                return {"data_b64": b""}
            raise

    return both(call)


#: Follows the links of ``$1`` as a write does, then says whether the directory it lands in is there.
_PARENT = "\n".join(
    [
        "t=$1; n=0",
        'while [ -L "$t" ] && [ $n -lt 40 ]; do',
        '  l=$(readlink "$t") || exit 1',
        '  case $l in /*) t=$l ;; *) t=${t%/*}/$l ;; esac',
        "  n=$((n + 1))",
        "done",
        '[ -L "$t" ] && exit 3',
        "d=${t%/*}",
        '[ -e "${d:-/}" ] && exit 0',
        'case $(LC_ALL=C ls -d "$d" 2>&1) in *"No such file or directory"*) exit 4 ;; esac',
    ]
)  # fmt: skip


def _read_only(e: PermissionDeniedError) -> bool:
    return "read-only file system" in e.message


async def _write(api: Api, path: str, data: bytes) -> None:
    """Differences 1, 8, 10 and 15."""
    code = (await api.run(["sh", "-c", _PARENT, "sh", path])).exit_code
    if code == 3:
        raise RemoteIOError(f"write {path}: too many levels of symbolic links")
    if code == 4:
        parent = path[: path.rfind("/")] or "/"
        raise RemoteFileNotFoundError(
            f"write {path}: parent directory {parent} does not exist: "
            "No such file or directory (os error 2)"
        )
    try:
        await api.write(path, data)
    except PermissionDeniedError as e:
        if _read_only(e):
            raise RemoteIOError(e.message) from e
        raise
    except InvalidRequestError as e:
        if "not a regular" in e.message:
            raise PermissionDeniedError(e.message) from e
        if "symbolic links" in e.message:
            raise RemoteIOError(e.message) from e
        raise


def write(line: bytes) -> Plan:
    r = R.decode(line, R.WriteFile)

    async def call(api: Api) -> Answer:
        await _write(api, r.path, r.data_b64)
        return {}

    return both(call)


def write_if_unchanged(line: bytes) -> Plan:
    """Difference 7."""
    r = R.decode(line, R.WriteIfUnchanged)

    async def call(api: Api) -> Answer:
        expected = r.expected_mtime
        if expected is not None and not math.isfinite(expected):
            raise InvalidRequestError("`expected_mtime` must be a non-negative number or null")
        st = await _lookup(api, r.path)
        if (None if st is None else _seconds(st)) != expected:
            raise ConflictError("the file changed since it was read")
        await _write(api, r.path, r.data_b64)
        return {}

    return both(call)


def mkdir(line: bytes) -> Plan:
    r = R.decode(line, R.Path)

    async def call(api: Api) -> Answer:
        await api.mkdir(r.path)
        return {}

    return both(call)


class _Entry(msgspec.Struct):
    name: str
    kind: str
    size: int


_BROKEN = 'find -H "$1" -mindepth 1 -maxdepth 1 -type l ! -exec test -e {} \\; -print0'
_NAMES = 'find -H "$1" -mindepth 1 -maxdepth 1 -print0'


def _base_names(printed: str) -> list[str]:
    return [p.rpartition("/")[2] for p in printed.split("\0") if p]


async def _entries(api: Api, path: str, *, find_printf: bool) -> list[_Entry]:
    try:
        listed = (await api.listing(path)).entries
    except RemoteNotADirectoryError:
        if await _lookup(api, path) is not None:  # difference 4
            return []
        raise
    except RemoteFileNotFoundError:
        if (await api.run(["sh", "-c", '[ -L "$1" ]', "sh", path])).ok:
            return []
        raise
    if find_printf:
        return [
            _Entry(
                e.path,
                "dir" if e.kind == "directory" else e.kind,
                e.size if e.symlink is None else len(e.symlink.encode()),  # difference 5
            )
            for e in listed
        ]
    entries = [  # difference 6
        _Entry(e.path, "dir" if e.kind == "directory" and e.symlink is None else "file", 0)
        for e in listed
    ]
    broken = await api.run(["sh", "-c", _BROKEN, "sh", path])
    entries += [_Entry(name, "file", 0) for name in _base_names(broken.stdout_text)]
    return entries


def list_(line: bytes) -> Plan:
    r = R.decode(line, R.ListDir)
    limit = 10_000 if r.limit is None else r.limit

    async def call(api: Api) -> Answer:
        entries = await _entries(api, r.path, find_printf=await _has_find_printf(api))
        kept = [e for e in entries if r.include_hidden or not e.name.startswith(".")]
        if len(kept) > limit:  # difference 9
            printed = (await api.run(["sh", "-c", _NAMES, "sh", r.path])).stdout_text
            order = {name: i for i, name in enumerate(_base_names(printed))}
            kept = sorted(kept, key=lambda e: order.get(e.name, 0))[:limit]
        return {"entries": [{"name": e.name, "kind": e.kind, "size": e.size} for e in kept]}

    return both(call)
