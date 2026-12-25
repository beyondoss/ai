"""``upload``, ``download`` and ``extract``."""

from __future__ import annotations

import contextlib
import os
import shutil
import tempfile
from collections.abc import Generator

from beyond_execd import _bulk
from beyond_execd._errors_old import SandboxError
from beyond_execd._models_old import Transfer

from . import requests as R
from .answers import Answer
from .client import AsyncClient, Plan, SyncClient
from .trees import Scratch, materialize, os_error


def _transfer(t: Transfer, entries: list[Answer] | None) -> Answer:
    out: Answer = {"files": t.files, "dirs": t.dirs, "links": t.links, "bytes": t.bytes}
    out["skipped_links"] = [{"path": s.path, "target": s.target} for s in t.skipped_links]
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


def upload(line: bytes) -> Plan:
    r = R.decode(line, R.Upload)

    def sync(c: SyncClient) -> Answer:
        with _sources(r) as sources:
            return _transfer(c.sb.upload(sources, r.path, chunk_bytes=r.chunk_bytes), None)

    async def asynchronous(c: AsyncClient) -> Answer:
        with _sources(r) as sources:
            return _transfer(await c.sb.upload(sources, r.path, chunk_bytes=r.chunk_bytes), None)

    return Plan(sync, asynchronous)


class _Downloaded:
    """A download's scratch directory and how it ended. The scratch is checked even when the client
    refused, so a write that escaped is never hidden by the error."""

    def __init__(self, scratch: Scratch) -> None:
        self.scratch = scratch
        self.transfer: Transfer | None = None

    def answer(self, error: SandboxError | None) -> Answer:
        self.scratch.check()
        if error is not None:
            raise error
        assert self.transfer is not None
        return _transfer(self.transfer, self.scratch.describe())


@contextlib.contextmanager
def _scratch(prefill: list[R.TreeEntry] | None) -> Generator[_Downloaded, None, None]:
    scratch = Scratch(prefill or [])
    try:
        yield _Downloaded(scratch)
    finally:
        scratch.close()


def download(line: bytes) -> Plan:
    r = R.decode(line, R.Download)

    def sync(c: SyncClient) -> Answer:
        with _scratch(r.prefill) as d:
            try:
                d.transfer = c.sb.download(r.path, d.scratch.local)
            except SandboxError as e:
                return d.answer(e)
            return d.answer(None)

    async def asynchronous(c: AsyncClient) -> Answer:
        with _scratch(r.prefill) as d:
            try:
                d.transfer = await c.sb.download(r.path, d.scratch.local)
            except SandboxError as e:
                return d.answer(e)
            return d.answer(None)

    return Plan(sync, asynchronous)


def extract(line: bytes) -> Plan:
    r = R.decode(line, R.Extract)

    def sync(_: SyncClient | AsyncClient) -> Answer:
        with _scratch(r.prefill) as d:
            try:
                d.transfer = _bulk.extract(r.tar_b64, d.scratch.local)
            except SandboxError as e:
                return d.answer(e)
            return d.answer(None)

    async def asynchronous(c: AsyncClient) -> Answer:
        return sync(c)

    return Plan(sync, asynchronous)
