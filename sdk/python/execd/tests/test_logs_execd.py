"""``sandbox.logs()`` against a real execd, sync and async: what the fake server of ``test_logs.py`` can only claim.

Jobs are started with the generated operations, so these tests stand on the logs alone.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import os
import socket
import threading
import time
from collections.abc import Awaitable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from urllib.parse import urlsplit

import pytest

from beyond_execd import (
    AsyncLogStream,
    AsyncSandbox,
    InvalidQueryError,
    InvalidRequestError,
    LogCalculation,
    LogEntry,
    LogExited,
    LogGap,
    LogLine,
    Sandbox,
    _api,
)
from beyond_execd._sync.front import Direct
from beyond_execd._sync.transport import Transport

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


_jobs = itertools.count()


class Jobs:
    """The jobs of one scope, by the generated operations."""

    def __init__(self, url: str, scope: str) -> None:
        self.transport = Transport(Direct(url))
        self.scope = scope

    def start(self, script: str) -> str:
        id_ = f"j{next(_jobs)}"
        body = _api.JobStartRequest(id=id_, command="sh", args=["-c", script])
        self.transport.send(_api.start_job(body, scope=self.scope))
        return id_

    def wait(self, id_: str) -> None:
        while self.transport.send(_api.get_job(id_, scope=self.scope)).state == "running":
            time.sleep(0.05)

    def run(self, script: str) -> str:
        id_ = self.start(script)
        self.wait(id_)
        return id_


def sandbox(url: str) -> tuple[Sandbox, Jobs]:
    name = scope()
    return Sandbox.connect(url, scope=name), Jobs(url, name)


async def sandbox_async(url: str) -> tuple[AsyncSandbox, Jobs]:
    name = scope()
    return await AsyncSandbox.connect(url, scope=name), Jobs(url, name)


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
    sb, jobs = sandbox(relay.url)
    jobs.start(rows(3_000, 100))
    got: list[LogEntry] = []
    with sb.logs(follow=True, since=timedelta(hours=1)) as logs:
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
    sb, jobs = sandbox(execd_url)
    jobs.run(rows(10, 40))
    first = sb.logs(follow=True, since=timedelta(hours=1), limit=limit)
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
    sb, jobs = sandbox(execd_url)
    jobs.run(rows(6_000, 400, 1))
    for logs in (
        sb.logs(query="HIT", since=timedelta(hours=1)),
        sb.logs(query="HIT", tail=6_000),
    ):
        assert numbers(list(logs)) == list(range(6_000))
        assert not logs.truncated


def test_context_over_more_than_one_answer_gives_each_line_once(execd_url: str) -> None:
    sb, jobs = sandbox(execd_url)
    jobs.run(rows(6_000, 400, 100))
    got = list(sb.logs(query="HIT", context=50))
    assert numbers(got) == list(range(6_000))
    assert numbers([e for e in got if isinstance(e, LogLine) and e.match]) == list(
        range(50, 6_000, 100)
    )


def test_scrolls_back_with_before_to_the_first_line(execd_url: str) -> None:
    sb, jobs = sandbox(execd_url)
    jobs.run(rows(5_000, 300))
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
    sb, jobs = sandbox(execd_url)
    job = jobs.start(BEHIND)
    got: list[LogEntry] = []
    with sb.logs(follow=True) as logs:
        for e in logs:
            if not got:
                jobs.wait(job)  # stall until far more than execd keeps has been written
            got.append(e)
            if isinstance(e, LogExited):
                break
    _fell_behind(got)


def test_async_follows_over_cuts_reads_a_long_tail_and_falls_behind(
    execd_url: str, relay: Relay
) -> None:
    async def read(
        log: AsyncLogStream, until_exit: bool, stall: Awaitable[None] | None = None
    ) -> list[LogEntry]:
        got: list[LogEntry] = []
        async with log as entries:
            async for e in entries:
                if stall is not None and not got:
                    await stall
                got.append(e)
                if until_exit and isinstance(e, LogExited):
                    break
        return got

    async def main() -> None:
        sb, jobs = await sandbox_async(relay.url)
        jobs.start(rows(3_000, 100))
        assert numbers(await read(sb.logs(follow=True, since=timedelta(hours=1)), True)) == list(
            range(3_000)
        )
        assert relay.cut == 5

        sb, jobs = await sandbox_async(execd_url)
        jobs.run(rows(6_000, 400, 100))
        assert numbers(await read(sb.logs(tail=6_000), False)) == list(range(6_000))
        assert numbers(await read(sb.logs(query="HIT", context=50), False)) == list(range(6_000))

        sb, jobs = await sandbox_async(execd_url)
        job = jobs.start(BEHIND)
        stall = asyncio.to_thread(jobs.wait, job)
        _fell_behind(await read(sb.logs(follow=True), True, stall))

    asyncio.run(main())


# Full logs: three programs, each near all execd keeps of one. A search of them takes many turns, so with eight at
# once most are told ``search_busy``.
FULL = rows(35_000, 200, 1_000)
EVERY_HIT = sorted(3 * list(range(500, 35_000, 1_000)))


def test_eight_searches_at_once_over_full_logs_all_end_with_the_full_result(execd_url: str) -> None:
    sb, jobs = sandbox(execd_url)
    for job in [jobs.start(FULL) for _ in range(3)]:
        jobs.wait(job)

    def search(i: int) -> list[int]:
        logs = (
            sb.logs(query="HIT", tail=1_000)
            if i % 2
            else sb.logs(query="HIT", since=timedelta(hours=1))
        )
        return sorted(numbers(list(logs)))

    with ThreadPoolExecutor(8) as pool:
        assert list(pool.map(search, range(8))) == [EVERY_HIT] * 8


def test_eight_async_searches_at_once_over_full_logs(execd_url: str) -> None:
    async def main() -> None:
        sb, jobs = await sandbox_async(execd_url)
        for job in [jobs.start(FULL) for _ in range(3)]:
            jobs.wait(job)

        async def search(i: int) -> list[int]:
            logs = (
                sb.logs(query="HIT", tail=1_000)
                if i % 2
                else sb.logs(query="HIT", since=timedelta(hours=1))
            )
            return sorted(numbers([e async for e in logs]))

        assert await asyncio.gather(*(search(i) for i in range(8))) == [EVERY_HIT] * 8

    asyncio.run(main())


def test_fields_and_counts_of_real_lines(execd_url: str) -> None:
    sb, jobs = sandbox(execd_url)
    jobs.run("""echo '{"level":"warn","ms":5}'; echo '{"level":"info","ms":7}'""")
    fields = {f.name: f for f in sb.log_fields(since=timedelta(hours=1)).fields}
    assert (fields["ms"].type, fields["ms"].count) == ("number", 2)
    counts = sb.count_logs(
        since=timedelta(hours=1),
        calculations=[LogCalculation("count"), LogCalculation("max", "ms")],
        query="level:warn",
    )
    assert [(s.op, sum(s.values)) for s in counts.series] == [("count", 1.0), ("max", 5.0)]
    assert counts.period_start < counts.timestamps[-1] <= counts.period_end


def test_reads_pages_and_goes_on_from_a_cursor(execd_url: str) -> None:
    sb, jobs = sandbox(execd_url)
    job = jobs.run("echo one; echo two; exit 3")
    first = sb.logs(tail=10_000)
    got = list(first)
    assert [e.line if isinstance(e, LogLine) else e.type for e in got] == [
        "started",
        "one",
        "two",
        "exited",
    ]
    assert isinstance(got[3], LogExited) and (got[3].code, got[3].job) == (3, job)

    # Past a page of the server's own size: every line comes, once.
    jobs.run("seq 1 2500")
    after = sb.logs(cursor=first.cursor)
    assert [e.line for e in after if isinstance(e, LogLine)] == [str(i) for i in range(1, 2501)]
    assert list(sb.logs(cursor=after.cursor)) == []
    assert sum(isinstance(e, LogLine) for e in sb.logs(limit=7)) == 7
    with pytest.raises(InvalidRequestError, match="cursor_query_mismatch"):
        list(sb.logs(cursor=first.cursor, job="other"))
