"""``sb.files``, against a real execd and, for what it cannot be made to do, a scripted one. Sync
and async."""

from __future__ import annotations

import asyncio
import io
import os
import re
import threading
import time
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import pytest
from fake import Conn, Seen, error_body, fake

from beyond_execd import (
    AsyncSandbox,
    InvalidRequestError,
    PermissionDeniedError,
    PreconditionFailedError,
    RemoteFileNotFoundError,
    RemoteIsADirectoryError,
    RemoteNotADirectoryError,
    Sandbox,
    TooLargeError,
    TransportError,
)
from beyond_execd._async import transport as async_transport
from beyond_execd._async.front import AsyncDirect
from beyond_execd._sync import transport as sync_transport
from beyond_execd._sync.front import Direct

#: Starts with the spaces a long command's keep-alive is made of: a file's own must be kept.
DATA = b" \n\t " + bytes(range(256)) * 2000


def client(url: str) -> Sandbox:
    return Sandbox(sync_transport.Transport(Direct(url)))


def aclient(url: str) -> AsyncSandbox:
    return AsyncSandbox(async_transport.AsyncTransport(AsyncDirect(url)))


def test_read_and_write(execd_url: str, tmp_path: Path) -> None:
    path = str(tmp_path / "made" / "deep" / "f")
    with Sandbox.connect(execd_url) as sb:
        written = sb.files.write(path, DATA)
        assert (written.size, written.kind) == (len(DATA), "file") and written.etag
        assert written.mtime.tzinfo is not None
        assert written.mtime_ns == os.stat(path).st_mtime_ns
        assert sb.files.read_bytes(path) == DATA
        assert sb.files.read_bytes(path, offset=4, length=256) == bytes(range(256))
        assert sb.files.read_bytes(path, offset=len(DATA)) == b""
        assert sb.files.read_bytes(path, offset=len(DATA) + 9, length=1) == b""
        assert sb.files.read_bytes(path, offset=2, length=0) == b""
        with sb.files.open(path) as chunks:
            assert b"".join(chunks) == DATA
        with pytest.raises(TooLargeError):
            sb.files.read_bytes(path, max_bytes=100)
        assert sb.files.write(path, "﻿é\n").size == 6
        assert sb.files.read(path) == "é\n"
        local = tmp_path / "local"
        local.write_bytes(DATA)
        with local.open("rb") as file:
            sb.files.write(path, file)
        assert sb.files.read_bytes(path) == DATA
        sb.files.write(path, iter([b"a", b"", b"bc"]))
        assert sb.files.read_bytes(path) == b"abc"
        sb.files.write(path, b"")
        assert sb.files.read_bytes(path) == b""


def test_read_and_write_async(execd_url: str, tmp_path: Path) -> None:
    path = str(tmp_path / "f")

    async def pieces() -> AsyncIterator[bytes]:
        for i in range(0, len(DATA), 1000):
            yield DATA[i : i + 1000]

    async def run() -> None:
        async with AsyncSandbox.connect(execd_url) as sb:
            await sb.files.write(path, pieces())
            assert await sb.files.read_bytes(path) == DATA
            await sb.files.write(path, io.BytesIO(DATA[::-1]))
            async with sb.files.open(path, offset=1) as chunks:
                assert b"".join([c async for c in chunks]) == DATA[::-1][1:]
            await sb.files.write(path, [b"x", b"y"])
            assert await sb.files.read(path) == "xy"

    asyncio.run(run())


def test_conditions(execd_url: str, tmp_path: Path) -> None:
    path = str(tmp_path / "f")
    with Sandbox.connect(execd_url) as sb:
        first = sb.files.write(path, "one", create_only=True)
        with pytest.raises(PreconditionFailedError):
            sb.files.write(path, "two", create_only=True)
        found = sb.files.stat(path, etag=True)
        assert found is not None and found.etag == first.etag
        sb.files.write(path, "two", if_match=first.etag)
        for late in ("three", iter([b"three"])):
            with pytest.raises(PreconditionFailedError):
                sb.files.write(path, late, if_match=first.etag)
        assert sb.files.read(path) == "two"
        with pytest.raises(InvalidRequestError):
            sb.files.write(path, "x", if_match="e", create_only=True)


class BrokeError(Exception):
    pass


def test_a_source_that_fails_keeps_the_old_file(execd_url: str, tmp_path: Path) -> None:
    path = tmp_path / "f"
    path.write_bytes(b"old")

    def pieces() -> Iterator[bytes]:
        yield b"new" * 100_000
        raise BrokeError

    with Sandbox.connect(execd_url) as sb:
        with pytest.raises(BrokeError):
            sb.files.write(str(path), pieces())
        # execd drops what it staged once it sees the request cut, which may be after this.
        end = time.monotonic() + 10
        while len(os.listdir(tmp_path)) > 1 and time.monotonic() < end:
            time.sleep(0.01)
        assert os.listdir(tmp_path) == ["f"]
        assert sb.files.read(str(path)) == "old"


def test_a_cancelled_write_keeps_the_old_file(execd_url: str, tmp_path: Path) -> None:
    path = tmp_path / "f"
    path.write_bytes(b"old")

    async def stalls() -> AsyncIterator[bytes]:
        yield b"new" * 100_000
        await asyncio.sleep(30)

    async def run() -> None:
        async with AsyncSandbox.connect(execd_url) as sb:
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.5):
                    await sb.files.write(str(path), stalls())
            await sb.files.write(str(path), "after", create_only=False)

    asyncio.run(run())
    assert path.read_bytes() == b"after" and os.listdir(tmp_path) == ["f"]


def test_stat_list_and_delete(execd_url: str, tmp_path: Path) -> None:
    root = tmp_path / "r"
    root.mkdir()
    for name in ("a", "b", ".h"):
        (root / name).write_bytes(b"12345")
    (root / "d").mkdir()
    (root / "d" / "inner").write_bytes(b"x")
    (root / "l").symlink_to("a")
    with Sandbox.connect(execd_url) as sb:
        found = sb.files.stat(str(root / "l"))
        assert found is not None
        assert (found.kind, found.size, found.symlink, found.etag) == ("file", 5, "a", None)
        for absent in (str(root / "nope"), str(root / "a" / "x"), ""):
            assert sb.files.stat(absent) is None
        listed = sb.files.list(str(root))
        assert [e.path for e in listed.entries] == [".h", "a", "b", "d", "l"]
        assert (listed.truncated, listed.truncated_by, listed.skipped_unreadable) == (
            False,
            None,
            0,
        )
        cut = sb.files.list(str(root), limit=2)
        assert (len(cut.entries), cut.truncated, cut.truncated_by) == (2, True, "limit")
        assert "d/inner" in [e.path for e in sb.files.list(str(root), depth=2).entries]
        assert [e.path for e in sb.files.list(str(root), glob="inner").entries] == ["d/inner"]
        with pytest.raises(RemoteNotADirectoryError):
            sb.files.list(str(root / "a"))
        for missing in (str(root / "nope"), str(root / "a" / "x")):
            with pytest.raises(RemoteFileNotFoundError):
                sb.files.read(missing)
        with pytest.raises(RemoteIsADirectoryError):
            sb.files.read(str(root))
        sb.files.delete(str(root / "l"))
        assert (root / "a").exists()
        with pytest.raises(RemoteFileNotFoundError):
            sb.files.delete(str(root / "l"))
        sb.files.delete(str(root / "d"), recursive=True)
        assert not (root / "d").exists()


def test_search_and_mkdir(execd_url: str, tmp_path: Path) -> None:
    (tmp_path / "a.py").write_text("one\nTODO two\nthree\n")
    with Sandbox.connect(execd_url) as sb:
        got = sb.files.search("todo", path=str(tmp_path), ignore_case=True, before=1)
        assert [(m.path, m.line, m.is_match) for m in got.matches] == [
            ("a.py", 1, False),
            ("a.py", 2, True),
        ]
        assert not got.truncated
        for _ in range(2):
            sb.files.mkdir(str(tmp_path / "m" / "n"))
        assert (tmp_path / "m" / "n").is_dir()
        with pytest.raises(RemoteNotADirectoryError):
            sb.files.mkdir(str(tmp_path / "a.py" / "x"))


def test_a_path_that_cannot_be_looked_up_is_not_absent(execd_url: str, tmp_path: Path) -> None:
    assert os.getuid() != 0, "needs a user that permissions stop"
    locked = tmp_path / "locked"
    locked.mkdir()
    (locked / "f").write_bytes(b"x")
    locked.chmod(0)
    try:
        with Sandbox.connect(execd_url) as sb:
            with pytest.raises(PermissionDeniedError):
                sb.files.stat(str(locked / "f"))
            listed = sb.files.list(str(tmp_path), depth=3)
            assert listed.skipped_unreadable == 1
    finally:
        locked.chmod(0o755)


def test_a_missing_file_is_named(execd_url: str, tmp_path: Path) -> None:
    path = str(tmp_path / "no\x1bsuch")
    with Sandbox.connect(execd_url) as sb:
        for call in (sb.files.read, sb.files.delete, sb.files.list):
            with pytest.raises(RemoteFileNotFoundError, match=re.escape(repr(path))):
                call(path)


@pytest.mark.parametrize("path", ["", "/", "//", ".", "..", "a/.", "a/..", "a/../"])
def test_delete_refuses_more_than_an_entry(path: str) -> None:
    def never(conn: Conn, seen: Seen) -> bool:
        conn.answer(b"", 204)
        return True

    with fake(never) as server:
        with client(server.url) as sb, pytest.raises(InvalidRequestError):
            sb.files.delete(path, recursive=True)
        assert not server.requests


def test_a_read_is_one_request_and_a_window_past_the_end_is_empty() -> None:
    def answer(conn: Conn, seen: Seen) -> bool:
        if "range" in seen.headers:
            conn.answer(error_body("range_not_satisfiable"), 416)
        else:
            conn.answer(DATA)
        return True

    with fake(answer) as server, client(server.url) as sb:
        assert sb.files.read_bytes("/f") == DATA
        assert len(server.requests) == 1
        assert sb.files.read_bytes("/f", offset=5) == b""


def test_a_cut_read_is_an_error() -> None:
    def cut(conn: Conn, seen: Seen) -> bool:
        conn.send(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort")
        return False

    with fake(cut) as server, client(server.url) as sb, pytest.raises(TransportError):
        sb.files.read_bytes("/f")


def endless(conn: Conn, seen: Seen) -> bool:
    conn.send(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
    while True:
        conn.chunk(b"x" * 65536)


def test_leaving_a_read_early_returns_at_once() -> None:
    with fake(endless) as server, client(server.url) as sb:
        done = threading.Event()

        def use() -> None:
            with sb.files.open("/f") as chunks:
                for _ in chunks:
                    break
            done.set()

        threading.Thread(target=use, daemon=True).start()
        assert done.wait(5) and server.conns[0].closed.wait(5)


def test_a_cancelled_read_closes_the_connection() -> None:
    def silent(conn: Conn, seen: Seen) -> bool:
        conn.send(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nx")
        return conn.wait_closed() and False

    async def run(url: str) -> None:
        async with aclient(url) as sb:
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.5):
                    await sb.files.read_bytes("/f")

    with fake(silent) as server:
        asyncio.run(run(server.url))
        assert server.conns[0].closed.wait(5)
