"""``sandbox.logs()`` against a real execd, sync and async: what the fake server of ``test_logs.py`` can only claim.

Needs the endpoint binary (``cargo build -p beyond-execd``, or ``EXECD_BIN``); skipped without it.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import os
import socket
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Iterator
from urllib.parse import urlsplit

import pytest

from beyond_execd._errors_old import InvalidQueryError
from beyond_execd._models_old import LogEntry, LogExited, LogGap, LogLine
from beyond_execd.sandbox import AsyncSandbox, Sandbox

_scopes = itertools.count()


def scope() -> str:
    """A scope of its own: its jobs, and so its logs."""
    return f"logs-py-{os.getpid()}-{next(_scopes)}"


def rows(count: int, width: int, hit: int = 0) -> str:
    """Lines ``row 000000 ...``, each about ``width`` bytes; every ``hit``th (from ``hit // 2``) says ``HIT``."""
    return (
        f'awk \'BEGIN{{for(i=0;i<{count};i++) printf "row %06d %s %0{width}d\\n", i, '
        f'({hit} && i%{hit or 1}==int({hit}/2)) ? "HIT" : "x", 0}}\''
    )


def run(sb: Sandbox, script: str) -> None:
    sb.jobs.start("sh", ["-c", script]).wait()


def numbers(entries: list[LogEntry]) -> list[int]:
    return [int(e.line.split(" ")[1]) for e in entries if isinstance(e, LogLine)]


class Relay:
    """execd behind a TCP relay that drops each of the first ``cuts`` reads of the logs after ``size`` bytes."""

    def __init__(self, url: str, cuts: int, size: int) -> None:
        to = urlsplit(url)
        assert to.hostname is not None and to.port is not None
        self.to = (to.hostname, to.port)
        self.cuts, self.size, self.cut = cuts, size, 0
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self.listener.getsockname()[1]}/"
        self.open: list[socket.socket] = []
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                down, _ = self.listener.accept()
            except OSError:
                return
            up = socket.create_connection(self.to)
            self.open += [down, up]
            left: list[int | None] = [None]
            threading.Thread(target=self._pipe, args=(down, up, left, True), daemon=True).start()
            threading.Thread(target=self._pipe, args=(up, down, left, False), daemon=True).start()

    def _pipe(
        self, src: socket.socket, dst: socket.socket, left: list[int | None], asking: bool
    ) -> None:
        try:
            while chunk := src.recv(65536):
                if asking and b"POST /v1/logs" in chunk and self.cut < self.cuts:
                    self.cut += 1
                    left[0] = self.size
                if not asking and (room := left[0]) is not None:
                    if len(chunk) >= room:
                        dst.sendall(chunk[:room])
                        break
                    left[0] = room - len(chunk)
                dst.sendall(chunk)
        except OSError:
            pass
        for s in (src, dst):
            with contextlib.suppress(OSError):
                s.shutdown(socket.SHUT_RDWR)

    def close(self) -> None:
        self.listener.close()
        for s in self.open:
            s.close()


@pytest.fixture
def relay(execd_url: str) -> Iterator[Relay]:
    r = Relay(execd_url, cuts=5, size=3_000)
    yield r
    r.close()


def test_a_follow_over_cut_connections_gives_every_line_once(relay: Relay) -> None:
    sb = Sandbox.connect(relay.url, scope=scope())
    sb.jobs.start("sh", ["-c", rows(3_000, 100)])
    got: list[LogEntry] = []
    with sb.logs(follow=True, since="1h") as logs:
        for e in logs:
            got.append(e)
            if isinstance(e, LogExited):
                break
    assert relay.cut == 5
    assert numbers(got) == list(range(3_000))


@pytest.mark.parametrize("limit", [4, 10])
def test_a_follow_stopped_at_its_limit_goes_on_from_cursor_with_nothing_twice(
    execd_url: str, limit: int
) -> None:
    sb = Sandbox.connect(execd_url, scope=scope())
    run(sb, rows(10, 40))
    first = sb.logs(follow=True, since="1h", limit=limit)
    head = list(first)
    assert numbers(head) == list(range(limit))
    everything = head + list(sb.logs(cursor=first.cursor))
    assert numbers(everything) == list(range(10))
    assert sorted(type(e).__name__ for e in everything if not isinstance(e, LogLine)) == [
        "LogExited",
        "LogStarted",
    ]


def test_more_matches_than_one_answer_come_once_each_oldest_first_or_as_a_tail(
    execd_url: str,
) -> None:
    sb = Sandbox.connect(execd_url, scope=scope())
    run(sb, rows(6_000, 400, 1))
    for options in ({"since": "1h"}, {"tail": 6_000}):
        logs = sb.logs(query="HIT", **options)
        assert numbers(list(logs)) == list(range(6_000))
        assert not logs.truncated


def test_context_over_more_than_one_answer_gives_each_line_once(execd_url: str) -> None:
    sb = Sandbox.connect(execd_url, scope=scope())
    run(sb, rows(6_000, 400, 100))
    got = list(sb.logs(query="HIT", context=50))
    assert numbers(got) == list(range(6_000))
    assert numbers([e for e in got if isinstance(e, LogLine) and e.match]) == list(
        range(50, 6_000, 100)
    )


def test_scrolls_back_with_before_to_the_first_line(execd_url: str) -> None:
    sb = Sandbox.connect(execd_url, scope=scope())
    run(sb, rows(5_000, 300))
    logs = sb.logs(tail=700)
    got = numbers(list(logs))
    while logs.before is not None:
        logs = sb.logs(before=logs.before, tail=700)
        got = numbers(list(logs)) + got
    assert got == list(range(5_000))


def test_a_bad_query_says_where_counted_as_python_counts(execd_url: str) -> None:
    sb = Sandbox.connect(execd_url, scope=scope())
    query = "café 😀 n:[1 5]"
    with pytest.raises(InvalidQueryError) as e:
        list(sb.logs(query=query))
    assert e.value.at is not None and query[e.value.at :] == "5]"


def _fell_behind(got: list[LogEntry]) -> None:
    assert any(isinstance(e, LogGap) and (e.bytes or 0) > 0 for e in got)
    seen = numbers(got)
    assert seen[-1] == 199_999 and len(seen) < 200_000
    # After the first line (printed twice by the script), strictly forward.
    assert all(a < b for a, b in itertools.pairwise(seen[1:]))


BEHIND = f'echo "row 000000 first"; sleep 1; {rows(200_000, 200)}'


def test_a_follower_that_falls_behind_is_told_of_the_gap(execd_url: str) -> None:
    sb = Sandbox.connect(execd_url, scope=scope())
    job = sb.jobs.start("sh", ["-c", BEHIND])
    got: list[LogEntry] = []
    with sb.logs(follow=True) as logs:
        for e in logs:
            if not got:
                job.wait()  # stall until far more than execd keeps has been written
            got.append(e)
            if isinstance(e, LogExited):
                break
    _fell_behind(got)


def test_async_follows_over_cuts_reads_a_long_tail_and_falls_behind(
    execd_url: str, relay: Relay
) -> None:
    async def read(
        sb: AsyncSandbox, until_exit: bool, stall: Any = None, **options: Any
    ) -> list[LogEntry]:
        got: list[LogEntry] = []
        async with sb.logs(**options) as logs:
            async for e in logs:
                if stall is not None and not got:
                    await stall
                got.append(e)
                if until_exit and isinstance(e, LogExited):
                    break
        return got

    async def main() -> None:
        sb = await AsyncSandbox.connect(relay.url, scope=scope())
        await sb.jobs.start("sh", ["-c", rows(3_000, 100)])
        assert numbers(await read(sb, True, follow=True, since="1h")) == list(range(3_000))
        assert relay.cut == 5

        sb = await AsyncSandbox.connect(execd_url, scope=scope())
        job = await sb.jobs.start("sh", ["-c", rows(6_000, 400, 100)])
        await job.wait()
        assert numbers(await read(sb, False, tail=6_000)) == list(range(6_000))
        assert numbers(await read(sb, False, query="HIT", context=50)) == list(range(6_000))

        sb = await AsyncSandbox.connect(execd_url, scope=scope())
        job = await sb.jobs.start("sh", ["-c", BEHIND])
        _fell_behind(await read(sb, True, stall=job.wait(), follow=True))

    asyncio.run(main())


# Full logs: three programs, each near all execd keeps of one. A search of them takes many turns, so with eight at
# once most are told ``search_busy``.
FULL = rows(35_000, 200, 1_000)
EVERY_HIT = sorted(3 * list(range(500, 35_000, 1_000)))


def test_eight_searches_at_once_over_full_logs_all_end_with_the_full_result(execd_url: str) -> None:
    sb = Sandbox.connect(execd_url, scope=scope())
    for job in [sb.jobs.start("sh", ["-c", FULL]) for _ in range(3)]:
        job.wait()

    def search(i: int) -> list[int]:
        logs = sb.logs(query="HIT", tail=1_000) if i % 2 else sb.logs(query="HIT", since="1h")
        return sorted(numbers(list(logs)))

    with ThreadPoolExecutor(8) as pool:
        assert list(pool.map(search, range(8))) == [EVERY_HIT] * 8


def test_eight_async_searches_at_once_over_full_logs(execd_url: str) -> None:
    async def main() -> None:
        sb = await AsyncSandbox.connect(execd_url, scope=scope())
        for job in [await sb.jobs.start("sh", ["-c", FULL]) for _ in range(3)]:
            await job.wait()

        async def search(i: int) -> list[int]:
            logs = sb.logs(query="HIT", tail=1_000) if i % 2 else sb.logs(query="HIT", since="1h")
            return sorted(numbers([e async for e in logs]))

        assert await asyncio.gather(*(search(i) for i in range(8))) == [EVERY_HIT] * 8

    asyncio.run(main())
