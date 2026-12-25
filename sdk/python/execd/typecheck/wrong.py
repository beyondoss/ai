"""Programs that must not type-check. A line marked ``# wrong`` has to be an error for pyright and for
mypy, and every other line has to be clean: ``run.py`` checks both. Nothing here is ever run."""

import io
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

from beyond_execd import (
    AsyncSandbox,
    Exit,
    Frame,
    LogCalculation,
    LogLine,
    PermissionDeniedError,
    Sandbox,
    Stdout,
)

URL = "http://sandbox.invalid/"


def right(sb: Sandbox) -> None:
    with Sandbox.connect(URL, token="t") as connected:
        connected.exec(["ls"])
    Sandbox.connect(URL, token=lambda: "t").close()
    result = sb.exec(("ls", "-la"), cwd="/", env={"A": "b"}, stdin=b"x", timeout=1.5, check=True)
    result.check().stdout.decode()
    sb.shell("ls | wc -l", timeout=None)
    with sb.stream(["ls"]) as frames:
        for frame in frames:
            _say(frame)
    try:
        sb.exec(["ls"])
    except PermissionDeniedError as e:
        e.code.upper()


async def right_async(sb: AsyncSandbox) -> None:
    async with AsyncSandbox.connect(URL, token="t") as connected:
        await connected.exec(["ls"])
    opened = await AsyncSandbox.connect(URL)
    await opened.aclose()
    (await sb.exec(["ls"])).check()
    await sb.shell("ls")
    async with sb.stream(["ls"]) as frames:
        async for frame in frames:
            _say(frame)


def _say(frame: Frame) -> None:
    if isinstance(frame, Stdout):
        frame.data.decode()
    elif isinstance(frame, Exit):
        frame.code.bit_length()


def a_command_is_a_list(sb: Sandbox) -> None:
    sb.exec("ls -la")  # wrong
    sb.exec("ls", "-la")  # wrong
    sb.stream("ls")  # wrong
    sb.shell(["ls"])  # wrong
    sb.exec(["ls", 1])  # wrong


def options_are_named(sb: Sandbox) -> None:
    sb.exec(["ls"], "/tmp")  # wrong
    Sandbox.connect(URL, "token")  # wrong
    sb.exec(["ls"], timeout_ms=5)  # wrong
    sb.exec(["ls"], environment={})  # wrong
    sb.stream(["ls"], stdin=b"")  # wrong
    sb.exec(["ls"], env={"A": 1})  # wrong
    sb.exec(["ls"], timeout="5")  # wrong


async def nothing_of_the_sync_client_is_awaited(sb: Sandbox) -> None:
    await sb.exec(["ls"])  # wrong
    await Sandbox.connect(URL)  # wrong


async def every_await_is_written(sb: AsyncSandbox) -> None:
    sb.exec(["ls"]).check()  # wrong
    sb.exec(["ls"]).exit_code.bit_length()  # wrong
    AsyncSandbox.connect(URL).exec(["ls"])  # wrong
    with sb.stream(["ls"]):  # wrong
        pass
    with AsyncSandbox.connect(URL):  # wrong
        pass


def right_files(sb: Sandbox) -> None:
    sb.files.read("a").upper()
    sb.files.read_bytes("a", offset=1, length=2).decode()
    with sb.files.open("a") as chunks:
        for chunk in chunks:
            chunk.decode()
    etag = sb.files.write("a", "text").etag
    sb.files.write("a", b"bytes", if_match=etag)
    sb.files.write("a", io.BytesIO(), create_only=True)
    with open("a", "rb") as f:
        sb.files.write("a", f)
    sb.files.write("a", [b"one", b"two"])
    found = sb.files.stat("a")
    if found is not None:
        found.mtime.year.bit_length()
    sb.files.list("a", depth=2).entries[0].path.upper()
    sb.files.search("a", "x").matches[0].line.bit_length()
    sb.files.delete("a", recursive=True)
    sb.upload("dir", "/w").files.bit_length()
    sb.upload([Path("a"), Path("b")], "/w")
    len(sb.download("/w", Path("out")).skipped_links)


async def right_files_async(sb: AsyncSandbox) -> None:
    async def pieces() -> AsyncIterator[bytes]:
        yield b"x"

    await sb.files.write("a", pieces())
    async with sb.files.open("a") as chunks:
        async for chunk in chunks:
            chunk.decode()
    (await sb.upload("dir", "/w")).bytes.bit_length()
    (await sb.files.read("a")).upper()


def files_are_typed(sb: Sandbox) -> None:
    sb.files.write("a", 1)  # wrong
    sb.files.write("a", ["text"])  # wrong
    sb.files.write("a", io.StringIO())  # wrong
    _ = sb.files.stat("a").size  # wrong
    sb.files.read_bytes("a", 1)  # wrong
    sb.files.list("a").sort()  # wrong
    sb.files.read("a").decode()  # wrong
    sb.files.open("a").read()  # wrong
    sb.upload(b"dir", "/w")  # wrong
    sb.download("/w")  # wrong


async def files_are_awaited(sb: AsyncSandbox) -> None:
    sb.files.read("a").upper()  # wrong
    _ = sb.upload("a", "/w").files  # wrong
    with sb.files.open("a"):  # wrong
        pass


async def the_sync_client_takes_no_async_source(sb: Sandbox) -> None:
    async def pieces() -> AsyncIterator[bytes]:
        yield b"x"

    sb.files.write("a", pieces())  # wrong


def right_logs(sb: Sandbox) -> None:
    with sb.logs(since=timedelta(hours=1), job=["a", "b"], stream="stderr", follow=True) as log:
        for entry in log:
            if isinstance(entry, LogLine):
                entry.line.upper()
            elif entry.type == "exited":
                entry.code.bit_length()
        print(log.cursor, log.before, log.truncated, log.skipped_long_lines)
        log.cursor = "c"  # wrong
    sb.log_fields(since=datetime.now(UTC)).fields[0].name.upper()
    sb.count_logs(since=timedelta(days=1), calculations=[LogCalculation("max", "ms")])


async def right_logs_async(sb: AsyncSandbox) -> None:
    async with sb.logs(tail=5) as log:
        async for entry in log:
            entry.type.upper()
    bool((await sb.log_fields()).capped)
    bool((await sb.count_logs(since=timedelta(days=1))).more)


def logs_are_typed(sb: Sandbox) -> None:
    sb.logs("error")  # wrong
    sb.logs(since="10m")  # wrong
    sb.logs(stream="out")  # wrong
    sb.logs(tail="5")  # wrong
    sb.logs(order="desc")  # wrong
    sb.count_logs()  # wrong
    LogCalculation("median")  # wrong
    for entry in sb.logs():
        entry.line.upper()  # wrong


async def logs_are_awaited(sb: AsyncSandbox) -> None:
    print(sb.log_fields().fields)  # wrong
    for _ in sb.logs():  # wrong
        pass
    with sb.logs():  # wrong
        pass
