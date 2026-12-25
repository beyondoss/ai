"""``upload``, ``download`` and ``extract``. The differences bridged are listed in ``file_ops``."""

from __future__ import annotations

import contextlib
import os
import shutil
import tempfile
from collections.abc import Generator

from beyond_execd import (
    ArchiveConflictError,
    ExecdError,
    InvalidRequestError,
    PermissionDeniedError,
    ProtocolError,
    RemoteIOError,
    RemoteNotADirectoryError,
    Transfer,
)
from beyond_execd._local import extract as extract_local

from . import requests as R
from .answers import Answer
from .client import Plan
from .file_ops import Api, both
from .trees import Scratch, lossy, materialize, os_error


def _transfer(t: Transfer, entries: list[Answer] | None) -> Answer:
    out: Answer = {"files": t.files, "dirs": t.dirs, "links": t.links, "bytes": t.bytes}
    out["skipped_links"] = [
        {"path": lossy(s.path), "target": lossy(s.target)} for s in t.skipped_links
    ]
    out["skipped_link_count"] = t.skipped_link_count
    if entries is not None:
        out["entries"] = entries
    return out


@contextlib.contextmanager
def _sources(r: R.Upload) -> Generator[str | list[str], None, None]:
    """The tree to upload, built locally: its root, or the members ``sources`` names."""
    tmp = tempfile.mkdtemp(prefix="bulk-up-")
    try:
        src = os.path.join(tmp, "src")
        os.mkdir(src)
        try:
            materialize(src, r.entries, tmp)
        except OSError as e:
            raise os_error(e) from None
        yield src if r.sources is None else [os.path.join(src, n) for n in r.sources]
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def _absolute(path: str) -> None:
    """Difference 11."""
    if not path.startswith("/"):
        raise InvalidRequestError(f"`path` must be absolute, not {path}")


def upload(line: bytes) -> Plan:
    r = R.decode(line, R.Upload)

    async def call(api: Api) -> Answer:
        with _sources(r) as sources:
            _absolute(r.path)
            try:
                return _transfer(await api.upload(sources, r.path), None)
            except PermissionDeniedError as e:
                if "read-only file system" in e.message:  # difference 15
                    raise RemoteIOError(e.message) from e
                raise
            except ArchiveConflictError as e:
                st = await api.stat(r.path)
                if st is not None and st.kind == "file":  # difference 12
                    raise RemoteNotADirectoryError(e.message) from e
                raise

    return both(call)


class _Downloaded:
    """A download's scratch directory and how it ended. The scratch is checked even when the client
    refused, so a write that escaped is never hidden by the error."""

    def __init__(self, scratch: Scratch) -> None:
        self.scratch = scratch

    def answer(self, ended: Transfer | Exception) -> Answer:
        self.scratch.check()
        # An `ExecdError` may be an `OSError` too: only a local one is translated.
        if isinstance(ended, OSError) and not isinstance(ended, ExecdError):
            raise os_error(ended)
        if isinstance(ended, Exception):
            raise ended
        return _transfer(ended, self.scratch.describe())


@contextlib.contextmanager
def _scratch(prefill: list[R.TreeEntry] | None) -> Generator[_Downloaded, None, None]:
    scratch = Scratch(prefill or [])
    try:
        yield _Downloaded(scratch)
    finally:
        scratch.close()


#: Fails when a file under ``$1`` cannot be read.
_UNREADABLE = """find "$1" -type f -exec sh -c 'for f; do [ -r "$f" ] || exit 9; done' sh {} +"""


def download(line: bytes) -> Plan:
    r = R.decode(line, R.Download)

    async def call(api: Api) -> Answer:
        with _scratch(r.prefill) as d:
            try:
                _absolute(r.path)
                try:
                    done = await api.download(r.path, d.scratch.local)
                except ProtocolError as e:
                    if not (await api.run(["sh", "-c", _UNREADABLE, "sh", r.path])).ok:
                        raise PermissionDeniedError(e.message) from e  # difference 13
                    raise
            except (ExecdError, OSError) as e:
                return d.answer(e)
            return d.answer(done)

    return both(call)


def extract(line: bytes) -> Plan:
    r = R.decode(line, R.Extract)

    async def call(_: Api) -> Answer:
        with _scratch(r.prefill) as d:
            try:
                done = extract_local(r.tar_b64, d.scratch.local)
            except (ExecdError, OSError) as e:
                return d.answer(e)
            return d.answer(done)

    return both(call)
