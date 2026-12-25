"""``sandbox.logs()``: against a server that speaks the wire of ``POST /v1/logs`` (pages, ``follow`` frames, cuts),
and, without ``follow``, against a real loopback execd."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import socket
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import msgspec
import pytest
from fake import Conn as FakeConn
from fake import Fake, Seen

from beyond_execd import (
    AsyncSandbox,
    ConflictError,
    EndpointError,
    InvalidRequestError,
    LogCalculation,
    LogEntry,
    LogExited,
    LogGap,
    LogLine,
    LogStarted,
    NotOfferedError,
    ProtocolError,
    Reconnecting,
    Sandbox,
    SearchBusyError,
    TransportError,
    _api,
)
from beyond_execd._async.front import AsyncDirect
from beyond_execd._async.transport import AsyncTransport
from beyond_execd._sync.front import Direct
from beyond_execd._sync.transport import Transport

T = "2026-12-22T17:00:00.000000000Z"


def line(n: int) -> dict[str, object]:
    base = {"type": "line", "t": T, "job": "web", "run": 1, "stream": "stdout"}
    return {**base, "offset": n, "line": f"n{n}"}


@dataclass
class Conn:
    """What one request does: by default it answers, and a ``follow`` sends all it has then stays open."""

    #: Drop the connection after this many bytes of a follow's body.
    cut: int | None = None
    #: End a follow's body cleanly instead of staying open.
    end: bool = False
    status: int | None = None
    error: object = None
    #: Beside the error, or a refusal's code.
    code: str | None = None
    #: ``skipped_long_lines`` on the answer.
    skipped: int = 0
    #: The range is over: the last cursor frame says so, and the body ends.
    over: bool = False


def cursor_of(at: int, query: str) -> str:
    """A cursor is how many entries were given, and of which query."""
    return f"c.{at}.{query}"


def frames(entries: list[dict[str, object]], at: int, query: str, batch: int = 3) -> str:
    body = "{}\n"
    while at < len(entries):
        to = min(at + batch, len(entries))
        body += "".join(json.dumps(e) + "\n" for e in entries[at:to])
        at = to
        body += json.dumps({"cursor": cursor_of(at, query)}) + "\n"
    return body


class Server:
    def __init__(self, entries: list[dict[str, object]], script: list[Conn]) -> None:
        self.entries, self.script = entries, script
        self.seen: list[dict[str, list[str]]] = []
        self.closed = threading.Event()
        self.stopping = threading.Event()
        server = self

        class H(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                server.get(self)

            def log_request(self, code: int | str = "-", size: int | str = "-") -> None:
                pass

        class Httpd(ThreadingHTTPServer):
            daemon_threads = True

            def handle_error(self, request: object, client_address: object) -> None:
                pass

        self.httpd = Httpd(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}/exec"
        threading.Thread(target=self.httpd.serve_forever, args=(0.01,), daemon=True).start()

    def close(self) -> None:
        self.stopping.set()
        self.httpd.shutdown()
        self.httpd.server_close()

    def get(self, h: BaseHTTPRequestHandler) -> None:
        url = urlsplit(h.path)
        sent = msgspec.json.decode(
            h.rfile.read(int(h.headers["content-length"])),
            type=dict[str, str | bool | int | list[str]],
        )
        # The body's members, as a query string would hold them.
        q = {
            k: v if isinstance(v, list) else [json.dumps(v) if isinstance(v, int) else v]
            for k, v in sent.items()
        }
        self.seen.append(q)
        conn = self.script.pop(0) if self.script else Conn()

        def one(name: str) -> str | None:
            return q[name][0] if name in q else None

        def send(status: int, media: str, body: str) -> None:
            h.send_response(status)
            h.send_header("content-type", media)
            h.end_headers()
            h.wfile.write(body.encode())

        def fail(status: int, code: str) -> None:
            error = {"error": {"code": code, "message": f"no: {code}"}}
            send(status, "application/json", json.dumps(error))

        if url.path != "/v1/logs":
            fail(404, "not_found")
            return
        if conn.status is not None:
            fail(conn.status, conn.code or ("conflict" if conn.status == 409 else "busy"))
            return
        query = f"{one('query') or ''}.{'+'.join(q.get('job', []))}"
        at = 0
        if (cursor := one("cursor")) is not None:
            _, n, rest = cursor.split(".", 2)
            if rest != query:
                fail(400, "cursor_query_mismatch")
                return
            at = int(n)
        tail, before, size = one("tail"), one("before"), len(self.entries)
        if one("follow") == "true":
            if tail is not None:
                at = max(0, size - int(tail))
            body = frames(self.entries[: at + int(one("limit") or size)], at, query)
            if conn.skipped:
                body += (
                    json.dumps(
                        {"cursor": cursor_of(size, query), "skipped_long_lines": conn.skipped}
                    )
                    + "\n"
                )
            if conn.over:
                body += json.dumps({"cursor": cursor_of(size, query), "end": True}) + "\n"
            if conn.error is not None:
                body += json.dumps({"error": conn.error, "code": conn.code}) + "\n"
            if conn.cut is not None:
                send(200, "application/x-ndjson", body[: conn.cut])
                return
            try:
                send(200, "application/x-ndjson", body)
                h.wfile.flush()
            except OSError:  # the client left while it was being sent to
                self.closed.set()
                return
            if not (conn.end or conn.over) and conn.error is None:
                self.hold(h.connection)
            return
        # One JSON answer. A page is at most 3 entries, whatever `limit` allows.
        # With none of these the server reads the newest 100.
        placed = any(one(k) is not None for k in ("cursor", "since", "limit"))
        if tail is not None or before is not None or not placed:
            to = size if before is None else int(before)
            want = int(tail or 100)
            start = max(0, to - min(want, 3))
            more = to - start < want and start > 0
        else:
            start = at
            to = min(size, at + min(3, int(one("limit") or 3)))
            more = to < size
        page = {
            "entries": self.entries[start:to],
            # A page back has none: what comes next is the first answer's cursor.
            "cursor": cursor_of(to, query) if before is None else None,
            "before": str(start) if start > 0 else None,
            "more": more,
            "skipped_long_lines": conn.skipped,
        }
        send(200, "application/json", json.dumps(page))

    def hold(self, sock: socket.socket) -> None:
        """Stay open until the client leaves."""
        sock.settimeout(0.02)
        while not self.stopping.is_set():
            try:
                if not sock.recv(1):
                    break
            except TimeoutError:
                continue
            except OSError:
                break
        self.closed.set()


Serve = Callable[..., tuple[Sandbox, Server]]


@pytest.fixture
def serve() -> Iterator[Serve]:
    made: list[Server] = []
    opened: list[Sandbox] = []

    def make(n: int | list[dict[str, object]], *script: Conn) -> tuple[Sandbox, Server]:
        entries = [line(i) for i in range(n)] if isinstance(n, int) else n
        s = Server(entries, list(script))
        made.append(s)
        sb = Sandbox(Transport(Direct(s.url)))
        # Threads call this at once: the last one opened may be another's.
        opened.append(sb)
        return sb, s

    yield make
    for sb in opened:
        sb.close()
    for s in made:
        s.close()


def offsets(entries: list[LogEntry]) -> list[int]:
    return [e.offset for e in entries if isinstance(e, LogLine)]


def take(logs: Iterator[LogEntry], n: int) -> list[LogEntry]:
    got: list[LogEntry] = []
    for e in logs:
        got.append(e)
        if len(got) == n:
            break
    return got


def test_limit_is_the_most_lines_in_all_and_the_cursor_goes_on(serve: Serve) -> None:
    sb, s = serve(8)
    first = sb.logs(limit=5)
    assert offsets(list(first)) == list(range(5))
    assert [q["limit"] for q in s.seen] == [["5"], ["2"]]
    assert offsets(list(sb.logs(cursor=first.cursor))) == [5, 6, 7]


def test_all_scopes_takes_no_scope_and_a_datetime_needs_a_zone(serve: Serve) -> None:
    sb, s = serve(0)
    list(sb.logs(all_scopes=True, job="web", since=datetime(2026, 12, 22, tzinfo=UTC)))
    assert s.seen[0]["all_scopes"] == ["true"] and "scope" not in s.seen[0]
    assert s.seen[0]["since"] == ["2026-12-22T00:00:00+00:00"]
    with pytest.raises(InvalidRequestError):
        list(sb.logs(since=datetime(2026, 12, 22, tzinfo=UTC).replace(tzinfo=None)))


def test_refusals_are_raised(serve: Serve) -> None:
    sb, s = serve(4)
    with pytest.raises(InvalidRequestError, match="cursor_query_mismatch"):
        list(sb.logs(query="a", cursor="c.1.b."))
    assert len(s.seen) == 1
    sb, _ = serve(0, Conn(status=404))
    with pytest.raises(NotOfferedError):
        list(sb.logs())


def test_a_cut_at_any_byte_loses_and_repeats_nothing(serve: Serve) -> None:
    entries = [line(i) for i in range(7)]
    whole = len(frames(entries, 0, "x."))

    def run(cut: int) -> None:
        sb, server = serve(entries, Conn(cut=cut), Conn(cut=1))
        with sb, sb.logs(follow=True, query="x") as logs:
            assert offsets(take(logs, 7)) == list(range(7)), f"cut at byte {cut}"
        server.close()  # one listening socket per byte would pass the usual limit of 1024 files

    with ThreadPoolExecutor(64) as pool:
        list(pool.map(run, range(1, whole)))


def test_a_cut_between_a_line_and_its_cursor_frame(serve: Serve) -> None:
    entries = [line(i) for i in range(6)]
    first = frames(entries[:3], 0, "x.") + json.dumps(entries[3]) + "\n"
    sb, s = serve(entries, Conn(cut=len(first)))
    with sb.logs(follow=True, query="x", tail=100) as logs:
        assert offsets(take(logs, 6)) == list(range(6))
        assert logs.cursor == "c.6.x."
    # The reconnect is from the cursor, without the `tail` that began the read.
    assert (s.seen[1]["cursor"], s.seen[1]["follow"]) == (["c.3.x."], ["true"])
    assert "tail" not in s.seen[1]


def test_an_end_and_a_busy_answer_are_waited_out(serve: Serve) -> None:
    sb, s = serve(3, Conn(end=True), Conn(status=503))
    said: list[int] = []

    def heard(r: Reconnecting) -> None:
        said.append(r.attempts)
        if len(said) == 1:
            s.entries.append(line(3))

    with sb.logs(follow=True, on_reconnecting=heard) as logs:
        assert offsets(take(logs, 4)) == [0, 1, 2, 3]
    assert said == [1, 2]


def test_left_inside_a_batch_the_cursor_repeats_it_and_never_skips(serve: Serve) -> None:
    sb, _ = serve(9)
    with sb.logs(follow=True) as logs:
        take(logs, 5)
        assert logs.cursor == "c.3.."
    with sb.logs(follow=True, cursor="c.3..") as again:
        assert offsets(take(again, 6)) == list(range(3, 9))
        assert again.cursor == "c.9.."


def test_close_closes_the_connection(serve: Serve) -> None:
    sb, s = serve(3)
    with sb.logs(follow=True) as logs:
        take(logs, 1)
    assert s.closed.wait(5)


def test_dropping_the_loop_closes_the_connection(serve: Serve) -> None:
    sb, s = serve(3)
    for _ in sb.logs(follow=True):
        break
    assert s.closed.wait(5)


def test_limit_ends_a_follow(serve: Serve) -> None:
    sb, _ = serve(9)
    assert offsets(list(sb.logs(follow=True, limit=4))) == list(range(4))


@pytest.mark.parametrize(("code", "kind"), [(None, ConflictError), ("read_failed", EndpointError)])
def test_an_error_frame_is_raised(serve: Serve, code: str | None, kind: type[Exception]) -> None:
    sb, s = serve(2, Conn(error="why", code=code))
    with pytest.raises(kind):
        list(sb.logs(follow=True))
    assert len(s.seen) == 1


def test_a_search_that_lost_its_turn_is_read_again(serve: Serve) -> None:
    sb, s = serve(4, Conn(error="busy", code="search_busy"), Conn(over=True))
    assert offsets(list(sb.logs(follow=True))) == list(range(4))
    assert len(s.seen) == 2


def test_a_busy_search_is_waited_for_then_raised_as_its_own_error(serve: Serve) -> None:
    busy = Conn(status=503, code="search_busy")
    sb, s = serve(2, busy)
    assert offsets(list(sb.logs())) == list(range(2)) and len(s.seen) == 2
    for follow in (False, True):
        sb, s = serve(2, busy)
        with pytest.raises(SearchBusyError):
            list(sb.logs(follow=follow, busy_timeout=0.5))
        assert len(s.seen) == 1


def test_counts_the_lines_a_search_left_out_for_their_size(serve: Serve) -> None:
    sb, _ = serve(2, Conn(skipped=3), Conn(skipped=2, over=True))
    paged = sb.logs()
    list(paged)
    assert paged.skipped_long_lines == 3
    followed = sb.logs(follow=True)
    list(followed)
    assert followed.skipped_long_lines == 2


def test_a_server_that_only_sends_a_heartbeat_is_called_less_and_less_often(serve: Serve) -> None:
    _sb, s = serve(0, *[Conn(end=True) for _ in range(50)])

    async def run() -> None:
        async def read() -> None:
            async for _ in AsyncSandbox(AsyncTransport(AsyncDirect(s.url))).logs(follow=True):
                pass

        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(read(), 1.5)

    asyncio.run(run())
    # 100, 200, 400, 800 ms, each at least half: not one every 100 ms.
    assert len(s.seen) <= 7


def test_a_409_on_a_reconnect_is_raised(serve: Serve) -> None:
    sb, s = serve(3, Conn(end=True), Conn(status=409))
    got: list[LogEntry] = []
    with pytest.raises(ConflictError):
        for e in sb.logs(follow=True):
            got.append(e)
    assert len(got) == 3 and len(s.seen) == 2


def test_never_reached_fails_at_once() -> None:
    with pytest.raises(TransportError):
        list(Sandbox(Transport(Direct("http://127.0.0.1:1/exec"))).logs(follow=True))


def test_a_follow_ends_when_the_sandbox_says_the_range_is_over(serve: Serve) -> None:
    sb, s = serve(5, Conn(over=True))
    logs = sb.logs(follow=True, query="x", until=timedelta(minutes=1))
    assert offsets(list(logs)) == list(range(5))
    assert (len(s.seen), s.seen[0]["until"], logs.cursor) == (1, ["60s"], "c.5.x.")


def test_a_cut_just_before_the_end_frame_resumes_then_ends(serve: Serve) -> None:
    entries = [line(i) for i in range(3)]
    sent = frames(entries, 0, "x.")
    # The reconnect has nothing left in the range: only the end frame.
    sb, s = serve(entries, Conn(over=True, cut=len(sent)), Conn(over=True))
    assert offsets(list(sb.logs(follow=True, query="x", until=timedelta(minutes=1)))) == [0, 1, 2]
    assert [q.get("cursor") for q in s.seen] == [None, ["c.3.x."]]
    assert s.seen[1]["until"] == ["60s"]


def test_a_gap_may_not_know_its_size(serve: Serve) -> None:
    gap = {"type": "gap", "t": T, "job": "web", "run": 1}
    sb, _ = serve([gap, line(0)])
    got = list(sb.logs())
    assert isinstance(got[0], LogGap) and got[0].bytes is None


@pytest.mark.parametrize("follow", [False, True])
def test_an_entry_of_an_unknown_type_is_given_and_the_read_goes_on(
    serve: Serve, follow: bool
) -> None:
    newer = {"type": "paused", "t": T, "job": "web", "run": 1, "why": "idle"}
    sb, _ = serve([line(0), newer, line(1)], Conn(over=True))
    got = list(sb.logs(follow=follow))
    assert [e.type for e in got] == ["line", "unknown", "line"]
    assert got[1].type == "unknown"
    assert got[1].api_type == "paused" and got[1].raw == newer


@pytest.mark.parametrize("follow", [False, True])
@pytest.mark.parametrize(
    "bad",
    [{"line": None}, {"run": "1"}, {"offset": True}, {"level": 3}, {"stream": 5}, {"type": 7}],
    ids=lambda bad: next(iter(bad)),
)
def test_a_value_of_the_wrong_type_is_a_protocol_error(
    serve: Serve, follow: bool, bad: dict[str, object]
) -> None:
    sb, _ = serve([{**line(0), **bad}], Conn(over=True))
    with pytest.raises(ProtocolError):
        list(sb.logs(follow=follow))


def test_a_context_line_says_when_context_was_cut(serve: Serve) -> None:
    sb, _ = serve([{**line(0), "context_cut": True}, line(1)])
    got = [e for e in sb.logs(context=1) if isinstance(e, LogLine)]
    assert [e.context_cut for e in got] == [True, False]


def test_an_entry_has_its_time_as_a_datetime(serve: Serve) -> None:
    sb, _ = serve(1)
    [entry] = list(sb.logs())
    assert isinstance(entry, LogLine) and entry.t == datetime(2026, 12, 22, 17, tzinfo=UTC)


def test_times_are_sent_with_a_zone_or_as_how_long_ago(serve: Serve) -> None:
    sb, s = serve(0)
    zone = timezone(timedelta(hours=5, minutes=53, seconds=28))
    list(sb.logs(since=timedelta(minutes=10), until=datetime(2026, 12, 22, 5, 53, 28, tzinfo=zone)))
    assert (s.seen[0]["since"], s.seen[0]["until"]) == (["600s"], ["2026-12-22T00:00:00+00:00"])
    with pytest.raises(InvalidRequestError):
        sb.logs(since=timedelta(seconds=-1))


def test_a_count_of_nothing_is_refused_before_anything_is_sent(serve: Serve) -> None:
    sb, s = serve(1)
    with pytest.raises(InvalidRequestError):
        sb.logs(tail=0)
    with pytest.raises(InvalidRequestError):
        sb.logs(limit=0)
    with pytest.raises(InvalidRequestError):
        sb.logs(job=[])
    assert not s.seen


def test_leaving_a_full_follow_returns_at_once(serve: Serve) -> None:
    sb, s = serve(20_000)
    with sb.logs(follow=True) as logs:
        take(logs, 1)
        left = time.monotonic()
    assert time.monotonic() - left < 1 and s.closed.wait(5)


def test_leaving_a_full_async_follow_returns_at_once(serve: Serve) -> None:
    _, s = serve(20_000)

    async def run() -> None:
        async with AsyncSandbox(AsyncTransport(AsyncDirect(s.url))) as sb, asyncio.timeout(10):
            async with sb.logs(follow=True) as logs:
                async for _ in logs:
                    break
                left = time.monotonic()
            assert time.monotonic() - left < 1
            assert await asyncio.to_thread(s.closed.wait, 5)

    asyncio.run(run())


def test_async_reads_pages_follows_through_a_cut_and_closes(serve: Serve) -> None:
    _, s = serve(8, Conn(), Conn(), Conn(), Conn(cut=200))

    async def run() -> None:
        async with AsyncSandbox(AsyncTransport(AsyncDirect(s.url))) as sb:
            paged = sb.logs()
            assert offsets([e async for e in paged]) == list(range(8))
            assert paged.cursor == "c.8.."
            got: list[LogEntry] = []
            async with sb.logs(follow=True) as logs:
                async for e in logs:
                    got.append(e)
                    if len(got) == 8:
                        break
                assert logs.cursor == "c.8.."
            assert offsets(got) == list(range(8))
            assert await asyncio.to_thread(s.closed.wait, 5)

            # Cancelling the reader closes a follow that has nothing to say.
            s.closed.clear()

            async def read() -> None:
                async with sb.logs(follow=True) as logs:
                    async for _ in logs:
                        pass

            task = asyncio.ensure_future(read())
            await asyncio.sleep(0.3)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            assert await asyncio.to_thread(s.closed.wait, 5)

    asyncio.run(run())


def test_a_cancelled_read_is_not_taken_for_the_end(serve: Serve) -> None:
    _, s = serve(3)

    async def run() -> None:
        async with (
            AsyncSandbox(AsyncTransport(AsyncDirect(s.url))) as sb,
            sb.logs(follow=True) as logs,
        ):
            assert offsets([await anext(logs) for _ in range(3)]) == [0, 1, 2]
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(anext(logs), 0.2)
            for _ in range(2):
                with pytest.raises(InvalidRequestError, match="interrupted"):
                    await anext(logs)
            assert logs.cursor == "c.3.."

    asyncio.run(run())


# ---- counts and fields --------------------------------------------------------------------------


def answering(body: dict[str, object], status: int = 200) -> Fake:
    def handle(conn: FakeConn, seen: Seen) -> bool:
        conn.answer(json.dumps(body).encode(), status)
        return True

    return Fake(handle)


FIELDS: dict[str, object] = {
    "fields": [
        {
            "name": "status",
            "type": "number",
            "count": 3,
            "values": [{"value": "200", "count": 3}],
            "capped": False,
        }
    ],
    "capped": False,
    "reaches_from": T,
}

COUNTS: dict[str, object] = {
    "period_start": "2026-12-22T17:00:00Z",
    "period_end": "2026-12-22T18:00:00Z",
    "granularity": 60,
    "timestamps": ["2026-12-22T17:00:00Z"],
    "series": [
        {"calculation": {"op": "p99", "field": "ms"}, "group": {"level": "warn"}, "values": [2.5]}
    ],
    "reaches_from": None,
}


def test_fields_and_counts_are_frozen_values_with_datetimes() -> None:
    server = answering(FIELDS)
    with Sandbox(Transport(Direct(server.url)), scope="a") as sb:
        fields = sb.log_fields(job="web", since=timedelta(seconds=90))
    assert fields.reaches_from == datetime(2026, 12, 22, 17, tzinfo=UTC)
    assert (fields.fields[0].name, fields.fields[0].values[0].count) == ("status", 3)
    assert json.loads(server.requests[0].body) == {"scope": "a", "job": ["web"], "since": "90s"}
    frozen = "capped"
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(fields, frozen, True)
    server.close()

    server = answering(COUNTS)
    with Sandbox(Transport(Direct(server.url)), scope="a") as sb:
        counts = sb.count_logs(
            since=datetime(2026, 12, 22, 17, tzinfo=UTC),
            until=datetime(2026, 12, 22, 18, tzinfo=UTC),
            granularity=timedelta(minutes=1),
            calculations=[LogCalculation("p99", "ms")],
            breakdowns=["level"],
        )
    assert counts.timestamps == (datetime(2026, 12, 22, 17, tzinfo=UTC),)
    assert counts.granularity == timedelta(minutes=1)
    assert (counts.series[0].op, counts.series[0].values, counts.capped) == ("p99", (2.5,), None)
    sent = json.loads(server.requests[0].body)
    assert sent["start"] == "2026-12-22T17:00:00+00:00" and sent["granularity"] == 60
    assert server.requests[0].target.endswith("/v1/logs/aggregations?scope=a")
    server.close()


def test_an_empty_list_of_calculations_or_breakdowns_is_refused_before_anything_is_sent() -> None:
    server = answering({}, 500)
    with Sandbox(Transport(Direct(server.url))) as sb:
        with pytest.raises(InvalidRequestError, match="calculations"):
            sb.count_logs(since=timedelta(hours=1), calculations=[])
        with pytest.raises(InvalidRequestError, match="breakdowns"):
            sb.count_logs(since=timedelta(hours=1), breakdowns=[])
    assert not server.requests
    server.close()


def test_a_busy_count_is_waited_out_then_raised() -> None:
    server = answering({"error": {"code": "search_busy", "message": "busy"}}, 503)
    with Sandbox(Transport(Direct(server.url))) as sb, pytest.raises(SearchBusyError):
        sb.log_fields(busy_timeout=0.1)
    server.close()


def test_a_sandbox_without_the_routes_is_not_offered() -> None:
    server = answering({"error": {"code": "not_found", "message": "no"}}, 404)
    with Sandbox(Transport(Direct(server.url))) as sb, pytest.raises(NotOfferedError):
        sb.count_logs(since=timedelta(hours=1))
    server.close()


@pytest.mark.parametrize(
    ("public", "wire"),
    [
        (LogLine, _api.LogLine),
        (LogStarted, _api.LogStarted),
        (LogExited, _api.LogExited),
        (LogGap, _api.LogGap),
    ],
)
def test_an_entry_has_every_member_the_spec_names(public: type, wire: type) -> None:
    """A member added to openapi.json fails here until the public value has it."""
    assert {f.name for f in dataclasses.fields(public)} - {"type", "api_stream"} == {
        f.name for f in msgspec.structs.fields(wire)
    }


@pytest.mark.parametrize("follow", [False, True])
def test_a_new_stream_word_is_unknown_and_kept(serve: Serve, follow: bool) -> None:
    sb, _ = serve([{**line(0), "stream": "stdlog"}], Conn(over=True))
    (got,) = list(sb.logs(follow=follow))
    assert isinstance(got, LogLine)
    assert (got.stream, got.api_stream) == ("unknown", "stdlog")
