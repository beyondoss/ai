"""What a job handle does across a cut, a busy answer, a refusal and a silent front, and what is
refused before anything is sent. The decisions are the kernel's; these observe them from outside,
against a scripted endpoint."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections.abc import Callable

import pytest
from fake import Conn, Fake, Seen, error_body, fake
from test_jobs_surface import (
    ATTACHED,
    EXIT,
    MARK,
    Route,
    aclient,
    client,
    jobs_endpoint,
    line,
    out,
    path,
    query,
    row,
    started,
    stream_of,
    writes,
)

from beyond_execd import (
    AuthError,
    DiskFullError,
    EndpointError,
    InvalidRequestError,
    JobExistsError,
    JobExited,
    JobGoneError,
    JobLost,
    KeyConflictError,
    NotOfferedError,
    PtyJob,
    PtySize,
    Reconnecting,
    Sandbox,
    SandboxGoneError,
    SessionEndedError,
    StdinClosedError,
    StdinGapError,
    WaitTimeoutError,
)
from beyond_execd._compat import for_sync
from beyond_execd._sync.front import Direct
from beyond_execd._sync.transport import Transport


class Cut:
    """A job whose output is ``data``. Each attach is answered from the offset it asks for: the
    first ``len(cuts)`` send that many bytes and drop the connection; ``refusals`` go before any."""

    def __init__(
        self,
        data: bytes,
        cuts: tuple[int, ...] = (),
        refusals: tuple[tuple[int, bytes, tuple[str, ...]], ...] = (),
        later_mark: str = MARK,
        lost: int = 0,
    ) -> None:
        self.data = data
        self.cuts = list(cuts)
        self.refusals = list(refusals)
        self.later_mark = later_mark
        self.lost = lost
        self.attaches: list[Seen] = []

    def __call__(self, conn: Conn, seen: Seen) -> bool:
        self.attaches.append(seen)
        if self.refusals:
            status, body, headers = self.refusals.pop(0)
            conn.answer(body, status, headers)
            return True
        at = int(query(seen).get("offset", "0"))
        first = len(self.attaches) == 1
        mark = MARK if first else self.later_mark
        conn.stream()
        conn.chunk(line(attached={"mark": mark, "from": at}))
        if at < self.lost:
            conn.chunk(line(gap=self.lost - at))
            at = self.lost
        if self.cuts:
            piece = self.data[at : at + self.cuts.pop(0)]
            if piece:
                conn.chunk(out(piece))
            return False
        conn.chunk(out(self.data[at:]) + EXIT)
        conn.end()
        return True


def offsets(script: Cut) -> list[int]:
    return [int(query(s).get("offset", "0")) for s in script.attaches]


def read_all(url: str) -> bytes:
    return b"".join(c.data for c in client(url).jobs.get("j").output())


# ---- a followed job survives cuts ----------------------------------------------------------------


def test_a_cut_stream_is_reattached_at_the_offset_reached_with_the_mark() -> None:
    script = Cut(b"0123456789", cuts=(3, 4))
    with fake(jobs_endpoint(script)) as server:
        assert read_all(server.url) == b"0123456789"
    assert offsets(script) == [0, 3, 7]
    assert [query(s).get("mark") for s in script.attaches] == [MARK] * 3


def test_an_async_cut_stream_is_reattached() -> None:
    script = Cut(b"0123456789", cuts=(3,))

    async def main(url: str) -> bytes:
        async with aclient(url) as sb:
            job = await sb.jobs.get("j")
            return b"".join([c.data async for c in job.output()])

    with fake(jobs_endpoint(script)) as server:
        assert asyncio.run(main(server.url)) == b"0123456789"
    assert offsets(script) == [0, 3]


def test_bytes_lost_before_a_reattach_are_counted_once() -> None:
    script = Cut(b"0123456789", cuts=(0,), lost=5)
    with fake(jobs_endpoint(script)) as server:
        chunks = list(client(server.url).jobs.get("j").output())
    assert b"".join(c.data for c in chunks) == b"56789"
    assert sum(c.dropped for c in chunks) == 5


def test_a_busy_answer_is_waited_out_and_tried_again() -> None:
    script = Cut(b"abc", refusals=((429, error_body("too_many"), ("Retry-After: 0",)),))
    with fake(jobs_endpoint(script)) as server:
        assert read_all(server.url) == b"abc"
    assert len(script.attaches) == 2


def test_a_reattach_answered_by_another_incarnation_gives_none_of_its_bytes() -> None:
    script = Cut(b"0123456789", cuts=(2,), later_mark="ff")
    got = bytearray()
    with fake(jobs_endpoint(script)) as server, pytest.raises(JobGoneError):
        for chunk in client(server.url).jobs.get("j").output():
            got += chunk.data
    assert bytes(got) == b"01"


def test_it_says_it_is_reconnecting_and_finishes_when_the_endpoint_returns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The kernel's waits and its clock, without the waiting.
    clock = [time.time()]

    def sleep(seconds: float) -> None:
        clock[0] += seconds

    monkeypatch.setattr(for_sync, "sleep", sleep)
    monkeypatch.setattr("beyond_execd._kernel.now_ms", lambda: round(clock[0] * 1000))
    busy = (503, error_body("unavailable"), ())
    script = Cut(b"0123456789", cuts=(4,))
    seen: list[Reconnecting] = []

    def refusing(conn: Conn, got: Seen) -> bool:
        if len(script.attaches) == 1 and len(script.refusals) == 0 and not seen:
            script.refusals.extend([busy] * 20)
        return script(conn, got)

    with fake(jobs_endpoint(refusing)) as server:
        job = client(server.url).jobs.get("j")
        said = b"".join(c.data for c in job.output(on_reconnecting=seen.append))
    assert said == b"0123456789"
    assert seen and [s.attempts for s in seen] == list(range(seen[0].attempts, 22))


# ---- a refusal is one typed error ----------------------------------------------------------------


@pytest.mark.parametrize(
    "status,code,kind",
    [
        (404, "job_not_found", JobGoneError),
        (401, "unauthorized", AuthError),
        (403, "forbidden", AuthError),
        (400, "invalid_request", InvalidRequestError),
        (500, "internal", EndpointError),
    ],
)
def test_a_refused_attach_is_typed(status: int, code: str, kind: type[Exception]) -> None:
    script = Cut(b"x", refusals=((status, error_body(code), ()),))
    with fake(jobs_endpoint(script)) as server, pytest.raises(kind):
        read_all(server.url)
    assert len(script.attaches) == 1


@pytest.mark.parametrize(
    "status,code,kind",
    [
        (409, "job_exists", JobExistsError),
        (409, "key_conflict", KeyConflictError),
        (507, "disk_full", DiskFullError),
    ],
)
def test_a_refused_start_is_typed(status: int, code: str, kind: type[Exception]) -> None:
    def refuse(conn: Conn, seen: Seen) -> bool:
        conn.answer(error_body(code), status)
        return True

    with fake(jobs_endpoint(refuse)) as server, pytest.raises(kind):
        client(server.url).jobs.start(["true"], id="j")


def deletes(server: Fake) -> list[Seen]:
    return [s for s in server.requests if s.method == "DELETE"]


@pytest.mark.parametrize("asked_terminal", [False, True])
def test_a_start_whose_answer_lacks_what_was_asked_is_not_offered_and_the_job_stopped(
    asked_terminal: bool,
) -> None:
    """An endpoint that echoes no key, or ran a terminal job without a terminal."""

    def route(conn: Conn, seen: Seen) -> bool:
        if seen.method == "DELETE":
            conn.answer(b"", 204)
        elif asked_terminal:
            conn.answer(started(key=seen.headers.get("idempotency-key"), stdin=True))
        else:
            conn.answer(started())
        return True

    with fake(jobs_endpoint(route)) as server:
        size = PtySize(80, 24) if asked_terminal else None
        with pytest.raises(NotOfferedError):
            client(server.url).jobs.start(["sh"], id="j", pty=size)
        assert [path(s) for s in deletes(server)] == ["/v1/jobs/j"]


def test_each_start_carries_a_fresh_key_and_the_terminal_it_asked_for() -> None:
    def route(conn: Conn, seen: Seen) -> bool:
        pty: object = json.loads(seen.body).get("pty")
        conn.answer(started(key=seen.headers["idempotency-key"], pty=pty, stdin=True))
        return True

    with fake(jobs_endpoint(route)) as server:
        jobs = client(server.url).jobs
        jobs.start(["sh"], id="a", pty=PtySize(80, 24))
        jobs.start(["true"], id="b", stdin=True)
    first, second = [s for s in server.requests if s.method == "POST"]
    assert first.headers["idempotency-key"] != second.headers["idempotency-key"]
    assert b'"pty":{"cols":80,"rows":24}' in first.body and b'"pty"' not in second.body


def test_what_cannot_be_right_is_refused_before_anything_is_sent() -> None:
    with fake(jobs_endpoint(Cut(b"x"))) as server:
        jobs = client(server.url).jobs
        job = jobs.get("j")
        sent = len(server.requests)
        calls: list[Callable[[], object]] = [
            lambda: jobs.start(["true"], id="Bad/.."),
            lambda: jobs.start(["true"], idempotency_key="a b"),
            lambda: jobs.start(["true"], name="UP"),
            lambda: jobs.start(["true"], retain_bytes=0),
            lambda: jobs.start(["sh"], pty=PtySize(0, 24)),
            lambda: jobs.start(["sh"], pty=PtySize(80, 1025)),
            lambda: jobs.get("../x"),
            lambda: jobs.resume("j1.not-a-cursor"),
            lambda: job.wait(heartbeat=241),
            lambda: job.wait(heartbeat=1.5),
            lambda: job.output(offset=-1),
            lambda: job.stdin.write_at(-1, b"x"),
        ]
        for call in calls:
            with pytest.raises(InvalidRequestError):
                call()
        assert len(server.requests) == sent


def test_the_heartbeat_a_call_chooses_is_sent() -> None:
    script = Cut(b"abc")
    with fake(jobs_endpoint(script)) as server:
        list(client(server.url).jobs.get("j").output(heartbeat=60))
    assert script.attaches[0].headers["keepalive-ping-interval"] == "60"


def test_a_wait_whose_every_attach_is_cut_ends_at_its_time_limit() -> None:
    def dropped(conn: Conn, seen: Seen) -> bool:
        return False

    with fake(jobs_endpoint(dropped)) as server:
        job = client(server.url).jobs.get("j")
        began = time.monotonic()
        with pytest.raises(WaitTimeoutError):
            job.wait(timeout=0.6)
        assert len(server.requests) > 2
    assert 0.5 < time.monotonic() - began < 5


# ---- the front's word that the sandbox or the session is gone ------------------------------------

GONE: dict[str, object] = {"sandboxId": "box1", "message": "The sandbox was not found", "code": 502}


def front(status: int, said: dict[str, object]) -> Route:
    def route(conn: Conn, seen: Seen) -> bool:
        conn.answer(json.dumps(said).encode(), status)
        return True

    return jobs_endpoint(route)


def test_the_fronts_answer_for_a_deleted_sandbox_ends_the_handle() -> None:
    with fake(front(502, GONE)) as server:
        sb = Sandbox(Transport(Direct(server.url), sandbox_id="box1"))
        with pytest.raises(SandboxGoneError):
            sb.jobs.get("j").wait(timeout=20)


def test_a_session_that_has_ended_ends_the_handle() -> None:
    said: dict[str, object] = {"code": "session_ended", "message": "session ended"}
    with fake(front(401, said)) as server, pytest.raises(SessionEndedError):
        client(server.url).jobs.get("j").wait(timeout=20)


@pytest.mark.parametrize("said", [{"error": "bad gateway"}, {**GONE, "sandboxId": "other"}])
def test_a_busy_front_or_another_sandboxs_answer_keeps_the_handle_waiting(
    said: dict[str, object],
) -> None:
    with fake(front(502, said)) as server:
        sb = Sandbox(Transport(Direct(server.url), sandbox_id="box1"))
        with pytest.raises(WaitTimeoutError):
            sb.jobs.get("j").wait(timeout=1.2)


# ---- stdin ---------------------------------------------------------------------------------------


def test_a_busy_or_short_write_is_sent_again_from_the_position_the_job_has() -> None:
    answers = [(429, error_body("too_many")), (200, b'{"written":7}'), (200, b'{"written":9}')]

    def route(conn: Conn, seen: Seen) -> bool:
        if query(seen).get("take") == "true":
            conn.answer(b'{"written":5,"fence":1}')
            return True
        status, body = answers.pop(0)
        conn.answer(body, status)
        return True

    with fake(jobs_endpoint(route)) as server:
        got = client(server.url).jobs.get("j").stdin.write_at(5, b"abcd", eof=True)
        taken, *rest = writes(server)
        sent = [(query(s)["at"], query(s)["fence"], s.body) for s in rest]
    assert got.written == 9
    assert (query(taken).get("take"), taken.body) == ("true", b"")
    assert sent == [("5", "1", b"abcd"), ("5", "1", b"abcd"), ("7", "1", b"cd")]


@pytest.mark.parametrize(
    "status,code,kind,written",
    [
        (409, "no_stdin", StdinClosedError, None),
        (409, "stdin_closed", StdinClosedError, 7),
        (409, "terminal_hung_up", StdinClosedError, 7),
        (409, "gap", StdinGapError, 7),
        (404, "job_not_found", JobGoneError, None),
        (413, "too_large", InvalidRequestError, None),
    ],
)
def test_a_refused_write_says_which_and_how_much_the_job_took(
    status: int, code: str, kind: type[Exception], written: int | None
) -> None:
    def route(conn: Conn, seen: Seen) -> bool:
        body = error_body(code) if written is None else error_body(code, written=written)
        conn.answer(body, status)
        return True

    with fake(jobs_endpoint(route)) as server:
        job = client(server.url).jobs.get("j")
        with pytest.raises(kind) as e:
            job.stdin.write_at(0, b"x")
    if written is not None:
        assert isinstance(e.value, (StdinClosedError, StdinGapError))
        assert e.value.written == written


# ---- a terminal ----------------------------------------------------------------------------------


def terminal(script: Cut) -> tuple[Route, list[Seen]]:
    """``jobs_endpoint``, whose job ``j`` is a terminal; and the sizes it was sent."""
    sizes: list[Seen] = []
    pty = {"cols": 80, "rows": 24, "open": True}

    def route(conn: Conn, seen: Seen) -> bool:
        if seen.method == "PATCH":
            sizes.append(seen)
            conn.answer(json.dumps(row(pty=pty)).encode())
        elif path(seen) == "/v1/jobs/j":
            conn.answer(json.dumps(row(pty=pty)).encode())
        else:
            return jobs_endpoint(script)(conn, seen)
        return True

    return route, sizes


def size_of(seen: Seen) -> object:
    body: dict[str, object] = json.loads(seen.body)
    return body["pty"]


def test_a_size_set_on_a_handle_is_sent_again_at_a_reattach() -> None:
    script = Cut(b"0123456789", cuts=(3,))
    route, sizes = terminal(script)
    with fake(route) as server:
        job = client(server.url).jobs.get("j")
        assert isinstance(job, PtyJob)
        for bad in ((0, 24), (80, 1025)):
            with pytest.raises(InvalidRequestError):
                job.resize(*bad)
        chunks = job.output()
        said = next(chunks).data
        job.resize(120, 40)
        said += b"".join(c.data for c in chunks)
    assert said == b"0123456789"
    assert [size_of(s) for s in sizes] == [{"cols": 120, "rows": 40}] * 2


def test_a_handle_that_set_no_size_sends_none() -> None:
    script = Cut(b"abcdef", cuts=(2,))
    route, sizes = terminal(script)
    with fake(route) as server:
        assert read_all(server.url) == b"abcdef"
    assert len(script.attaches) == 2 and sizes == []


# ---- what was lost -------------------------------------------------------------------------------


def test_a_job_the_sandbox_lost_has_that_end() -> None:
    def handle(conn: Conn, seen: Seen) -> bool:
        conn.answer(json.dumps({"jobs": [row(state="lost", code=None)]}).encode())
        return True

    with fake(handle) as server:
        (info,) = client(server.url).jobs.list()
    assert info.state == "lost" and isinstance(info.end, JobLost)


@pytest.mark.parametrize("said", [True, False, None])
def test_an_ended_rows_oom_killed_is_on_its_end(said: bool | None) -> None:
    def handle(conn: Conn, seen: Seen) -> bool:
        ended = row(state="ended", code=137)
        if said is not None:
            ended["oom_killed"] = said
        conn.answer(json.dumps({"jobs": [ended]}).encode())
        return True

    with fake(handle) as server:
        (info,) = client(server.url).jobs.list()
    assert isinstance(info.end, JobExited) and info.end.oom_killed is said


def test_a_pattern_of_bytes_is_refused_and_dropped_output_is_said() -> None:
    from beyond_execd import EndedBeforeOutputError

    with fake(stream_of(ATTACHED, line(gap=5), out(b"tail\n"), EXIT)) as server:
        job = client(server.url).jobs.get("j")
        with pytest.raises(EndedBeforeOutputError) as e:
            job.wait_for_output("never")
    assert e.value.dropped == 5


def test_a_held_start_that_is_refused_leaves_no_thread_behind() -> None:
    def refuse(conn: Conn, seen: Seen) -> bool:
        conn.answer(error_body("job_exists"), 409)
        return True

    with fake(jobs_endpoint(refuse)) as server:
        before = threading.active_count()
        with pytest.raises(JobExistsError):
            client(server.url).jobs.start(["true"], id="j", hold=True)
        # The fake's own thread for the connection is all that may be left.
        assert threading.active_count() <= before + 1
