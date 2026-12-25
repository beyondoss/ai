"""``upload`` and ``download``: the archive reader and the extractor on their own, then whole
copies against a real execd."""

from __future__ import annotations

import asyncio
import io
import os
import stat
import tarfile
import threading
import time
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from beyond_execd._sync.front import Direct
from fake import Conn, Seen, fake

from beyond_execd import (
    ArchiveConflictError,
    AsyncSandbox,
    InvalidRequestError,
    ProtocolError,
    RemoteFileNotFoundError,
    RemoteIOError,
    Sandbox,
    Transfer,
    _tar,
)
from beyond_execd._local import Download, extract
from beyond_execd._sync import transport as sync_transport


def archive(members: list[tuple[str, bytes, bytes, str]]) -> bytes:
    out = b""
    for name, kind, data, link in members:
        member = _tar.Member(name.encode(), kind, 0o644, len(data), 1500000000, link.encode())
        out += _tar.header(member) + data + _tar.pad(len(data))
    return out + _tar.END


def file(name: str, data: bytes = b"x") -> tuple[str, bytes, bytes, str]:
    return (name, _tar.FILE, data, "")


THREE = archive([file("a", b"1" * 700), file("b"), file("c")])


def test_a_damaged_header_is_not_a_shorter_archive(tmp_path: Path) -> None:
    second = 512 + 1024
    damaged = THREE[:second] + bytes([THREE[second] ^ 1]) + THREE[second + 1 :]
    with pytest.raises(ProtocolError, match="damaged"):
        extract(damaged, tmp_path / "a")
    zeroed = THREE[:second] + bytes(512) + THREE[second + 512 :]
    with pytest.raises(ProtocolError, match="damaged"):
        extract(zeroed, tmp_path / "b")
    with pytest.raises(ProtocolError, match="damaged"):
        extract(THREE + b"more", tmp_path / "c")


def test_a_cut_archive_is_an_error_wherever_it_is_cut(tmp_path: Path) -> None:
    for i, cut in enumerate([*range(0, len(THREE), 512), 100, 513, len(THREE) - 1]):
        with pytest.raises(ProtocolError, match="damaged"):
            extract(THREE[:cut], tmp_path / str(i))


def test_it_is_read_in_any_pieces(tmp_path: Path) -> None:
    long = "d" * 150 + "/" + "n" * 120
    whole = archive([file(long, b"long" * 300), ("l", _tar.SYMLINK, b"", "t" * 130)])
    for piece in (1, 7, 511, 513, len(whole)):
        download = Download(tmp_path / str(piece))
        for i in range(0, len(whole), piece):
            download.feed(whole[i : i + piece])
        assert download.finish().files == 1
        assert (tmp_path / str(piece) / long).read_bytes() == b"long" * 300
        assert os.readlink(tmp_path / str(piece) / "l") == "t" * 130


def test_names_are_bytes(tmp_path: Path) -> None:
    name = os.fsdecode(b"caf\xe9")
    member = _tar.Member(b"caf\xe9", _tar.FILE, 0o600, 1, 0)
    extract(_tar.header(member) + b"x" + _tar.pad(1) + _tar.END, tmp_path)
    assert os.listdir(tmp_path) == [name]
    assert stat.S_IMODE((tmp_path / name).stat().st_mode) == 0o600


@pytest.mark.parametrize("form", [tarfile.GNU_FORMAT, tarfile.PAX_FORMAT, tarfile.USTAR_FORMAT])
def test_other_writers_are_read(tmp_path: Path, form: int) -> None:
    name = "p" * 90 + "/" + "q" * 60 + "/é.txt"
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w", format=form) as out:
        info = tarfile.TarInfo(name)
        info.size, info.mtime = 4, 1500000000
        out.addfile(info, io.BytesIO(b"deep"))
    extract(raw.getvalue(), tmp_path)
    assert (tmp_path / name).read_bytes() == b"deep"


@pytest.mark.parametrize(
    "members,why",
    [
        ([file("../escape")], r"\.\."),
        ([file("a/b/../../../escape")], r"\.\."),
        ([file("/tmp/abs")], "absolute"),
        ([("up", _tar.SYMLINK, b"", "."), file("up/escape")], "not a directory"),
        ([("h", _tar.HARD_LINK, b"", "never")], "already wrote"),
        (
            [file("a"), ("s", _tar.SYMLINK, b"", "a"), ("h", _tar.HARD_LINK, b"", "s")],
            "already wrote",
        ),
    ],
)
def test_a_hostile_member_is_refused(
    tmp_path: Path, members: list[tuple[str, bytes, bytes, str]], why: str
) -> None:
    with pytest.raises(ProtocolError, match=f"unsafe archive member.*{why}"):
        extract(archive(members), tmp_path / "local")
    assert os.listdir(tmp_path) == ["local"]


@pytest.mark.parametrize(
    "name", ["..\\up", "C:evil", "a/C:\\evil", "f:stream", "a./b", ".. /b", "b ", "NUL", "com1.txt"]
)
def test_a_name_windows_reads_otherwise_is_refused_there(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    monkeypatch.setattr("beyond_execd._local._WINDOWS", True)
    with pytest.raises(ProtocolError, match="Windows"):
        extract(archive([file(name)]), tmp_path)
    assert os.listdir(tmp_path) == []
    link = extract(archive([("l", _tar.SYMLINK, b"", name)]), tmp_path)
    assert (link.links, link.skipped_link_count) == (0, 1)
    plain = extract(archive([file("console/.env"), file("com10")]), tmp_path)
    assert plain.files == 2


def test_nothing_is_written_through_a_link_already_there(tmp_path: Path) -> None:
    local, outside = tmp_path / "local", tmp_path / "outside"
    local.mkdir()
    outside.mkdir()
    (local / "link").symlink_to(outside)
    with pytest.raises(ProtocolError, match="not a directory"):
        extract(archive([file("link/f")]), local)
    (local / "l2").symlink_to(outside / "target")
    extract(archive([file("l2", b"now a file")]), local)
    assert (local / "l2").read_bytes() == b"now a file" and not os.listdir(outside)


@pytest.mark.parametrize(
    "links,skipped",
    [
        ([("l", _tar.SYMLINK, "/usr/bin/python3")], ["l"]),
        ([("d/l", _tar.SYMLINK, "../../x")], ["d/l"]),
        ([("a", _tar.SYMLINK, "."), ("b", _tar.SYMLINK, "a/..")], ["b"]),
        ([("b", _tar.SYMLINK, "later/..")], ["b"]),
        ([("s", _tar.SYMLINK, "/etc"), ("h", _tar.HARD_LINK, "s")], ["s", "h"]),
    ],
)
def test_a_link_that_leads_out_is_skipped_and_listed(
    tmp_path: Path, links: list[tuple[str, bytes, str]], skipped: list[str]
) -> None:
    got = extract(archive([(n, k, b"", to) for n, k, to in links]), tmp_path / "local")
    assert [s.path for s in got.skipped_links] == skipped
    assert got.skipped_link_count == len(skipped)
    assert not any(os.path.lexists(tmp_path / "local" / n) for n in skipped)


def test_what_cannot_be_made(tmp_path: Path) -> None:
    with pytest.raises(RemoteIOError, match="unsupported member type"):
        extract(archive([("dev", tarfile.CHRTYPE, b"", "")]), tmp_path)
    (tmp_path / "d").mkdir()
    with pytest.raises(IsADirectoryError) as e:
        extract(archive([file("d")]), tmp_path)
    assert not isinstance(e.value, RemoteIOError)


def test_a_download_that_is_damaged_raises(tmp_path: Path) -> None:
    def short(conn: Conn, seen: Seen) -> bool:
        conn.answer(THREE[:2048], headers=("Content-Type: application/x-tar",))
        return True

    with (
        fake(short) as server,
        Sandbox(sync_transport.Transport(Direct(server.url))) as sb,
        pytest.raises(ProtocolError, match="damaged"),
    ):
        sb.download("/x", to=tmp_path / "out")


# ---- against a real execd ----------------------------------------------------------------------


def tree(root: Path) -> dict[str, tuple[object, ...]]:
    out: dict[str, tuple[object, ...]] = {}
    for found, dirs, files in os.walk(root):
        for name in dirs + files:
            path = Path(found) / name
            st = path.lstat()
            key = str(path.relative_to(root))
            if stat.S_ISLNK(st.st_mode):
                out[key] = ("link", os.readlink(path))
            elif stat.S_ISDIR(st.st_mode):
                out[key] = ("dir", stat.S_IMODE(st.st_mode))
            else:
                out[key] = ("file", stat.S_IMODE(st.st_mode), path.read_bytes(), int(st.st_mtime))
    return out


def make_tree(root: Path) -> None:
    (root / "empty dir").mkdir(parents=True)
    (root / "a b.txt").write_bytes(b"spaces")
    (root / "new\nline").write_bytes(b"newline")
    (root / "-rf").write_bytes(b"dash")
    (root / ("n" * 200)).write_bytes(b"long")
    (root / "run.sh").write_bytes(b"#!/bin/sh\n")
    (root / "run.sh").chmod(0o755)
    (root / "link").symlink_to("run.sh")
    (root / "far").symlink_to("t" * 130)
    (root / "big.bin").write_bytes(os.urandom(3_000_000))
    (root / "sub").mkdir()
    (root / "sub" / "s").write_bytes(b"s")
    (root / "sub" / "s").chmod(0o600)


def test_a_tree_round_trips(execd_url: str, tmp_path: Path) -> None:
    src, remote, back = tmp_path / "src", tmp_path / "remote", tmp_path / "back"
    make_tree(src)
    with Sandbox.connect(execd_url) as sb:
        up = sb.upload(src, to=str(remote))
        down = sb.download(str(remote), to=back)
        assert up == down and (up.files, up.dirs, up.links) == (7, 2, 2)
        assert tree(src) == tree(remote) == tree(back)
        sb.upload([src / "a b.txt", str(src / "sub") + "/"], to=str(tmp_path / "picked"))
        assert sorted(tree(tmp_path / "picked")) == ["a b.txt", "sub", "sub/s"]
        one = sb.download(str(remote / "-rf"), to=tmp_path / "one")
        assert one.files == 1 and (tmp_path / "one" / "-rf").read_bytes() == b"dash"


def test_a_tree_round_trips_async(execd_url: str, tmp_path: Path) -> None:
    src, remote, back = tmp_path / "src", tmp_path / "remote", tmp_path / "back"
    make_tree(src)

    async def run() -> tuple[Transfer, Transfer]:
        async with AsyncSandbox.connect(execd_url) as sb:
            return await sb.upload(src, to=str(remote)), await sb.download(str(remote), to=back)

    up, down = asyncio.run(run())
    assert up == down and tree(src) == tree(back)


def test_what_a_copy_refuses(execd_url: str, tmp_path: Path) -> None:
    src = tmp_path / "src"
    src.mkdir()
    (src / "x").write_bytes(b"x")
    (tmp_path / "f").write_bytes(b"file")
    (tmp_path / "taken" / "x").mkdir(parents=True)
    with Sandbox.connect(execd_url) as sb:
        with pytest.raises(ArchiveConflictError):
            sb.upload(src, to=str(tmp_path / "taken"))
        # A local failure is Python's own, and nothing is written.
        with pytest.raises(FileNotFoundError) as e:
            sb.upload(tmp_path / "missing", to=str(tmp_path / "d"))
        assert not isinstance(e.value, RemoteFileNotFoundError)
        with pytest.raises(NotADirectoryError):
            sb.upload(tmp_path / "f", to=str(tmp_path / "d"))
        os.mkfifo(src / "zz-pipe")
        with pytest.raises(InvalidRequestError, match="pipe"):
            sb.upload(src, to=str(tmp_path / "d"))
        with pytest.raises(RemoteFileNotFoundError):
            sb.download(str(tmp_path / "nope"), to=tmp_path / "back")
        assert not (tmp_path / "back").exists() and not (tmp_path / "d").exists()


def test_a_file_that_fails_mid_way_leaves_nothing(execd_url: str, tmp_path: Path) -> None:
    src = tmp_path / "src"
    src.mkdir()
    (src / "a").write_bytes(b"a" * 2_000_000)
    os.mkfifo(src / "b-pipe")
    with Sandbox.connect(execd_url) as sb:
        with pytest.raises(InvalidRequestError, match="pipe"):
            sb.upload(src, to=str(tmp_path / "d"))
        sb.upload([src / "a"], to=str(tmp_path / "e"))
    assert not (tmp_path / "d").exists()


# ---- the event loop ----------------------------------------------------------------------------


async def longest_gap(work: Callable[[], Awaitable[object]]) -> float:
    """The longest the loop was held while ``work`` ran."""
    longest = 0.0
    over = False

    async def tick() -> None:
        nonlocal longest
        last = time.perf_counter()
        while not over:
            await asyncio.sleep(0.001)
            now = time.perf_counter()
            longest, last = max(longest, now - last), now

    ticker = asyncio.create_task(tick())
    await asyncio.sleep(0.01)
    await work()
    over = True
    await ticker
    return longest


def test_a_copy_of_many_files_does_not_hold_the_loop(execd_url: str, tmp_path: Path) -> None:
    src = tmp_path / "src"
    for i in range(10_000):
        folder = src / f"d{i % 100}"
        if i < 100:
            folder.mkdir(parents=True)
        (folder / f"f{i}").write_bytes(b"q" * 1000)

    def spin() -> None:
        end = time.perf_counter() + 1.0
        while time.perf_counter() < end:
            sum(range(1000))

    async def busy() -> None:
        """What this machine does to the loop when a thread only keeps the interpreter busy."""
        thread = threading.Thread(target=spin)
        thread.start()
        await asyncio.to_thread(thread.join)

    async def run() -> None:
        async with AsyncSandbox.connect(execd_url) as sb:
            baseline = await longest_gap(busy)
            up = await longest_gap(lambda: sb.upload(src, to=str(tmp_path / "remote")))
            down = await longest_gap(
                lambda: sb.download(str(tmp_path / "remote"), to=tmp_path / "back")
            )
        allowed = max(0.020, 3 * baseline)
        print(f"gaps ms: baseline {baseline * 1e3:.1f} up {up * 1e3:.1f} down {down * 1e3:.1f}")
        assert up < allowed and down < allowed, (baseline, up, down)

    asyncio.run(run())
