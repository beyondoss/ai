"""``sb.jobs`` and a job handle, sync and async: against a scripted endpoint for what a real execd
cannot be made to do, and against a real execd for the rest."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import re
import threading
import time
from collections.abc import Callable
from urllib.parse import parse_qs, urlsplit

import pytest
from fake import Conn, Fake, Seen, error_body, fake

from beyond_execd import (
    AsyncSandbox,
    ConflictError,
    ConnectError,
    EndedBeforeOutputError,
    InvalidRequestError,
    JobExited,
    JobFailedError,
    JobGoneError,
    JobKilled,
    JobRunningError,
    KeyConflictError,
    NotOfferedError,
    OutputLostError,
    OutputTooLargeError,
    PtySize,
    RequestTimeoutError,
    Sandbox,
    StdinTakenError,
    StdinTimeoutError,
    WaitTimeoutError,
)
from beyond_execd._async.front import AsyncDirect
from beyond_execd._async.transport import AsyncTransport
from beyond_execd._sync.front import Direct
from beyond_execd._sync.transport import Transport

MARK = "00000000000000aa"


def client(url: str) -> Sandbox:
    """Without ``connect``'s first request."""
    return Sandbox(Transport(Direct(url)))


def aclient(url: str) -> AsyncSandbox:
    return AsyncSandbox(AsyncTransport(AsyncDirect(url)))


def row(**over: object) -> dict[str, object]:
    base: dict[str, object] = {
        "id": "j", "command": "sh", "args": [], "label": "", "mark": MARK, "state": "ended",
        "code": 0, "started": 1700000000, "ended": 1700000001, "fenced": True, "kept": True,
        "kind": None, "num": None, "outputStart": 0, "outputEnd": 0, "seen": 0, "notify": None,
    }  # fmt: skip
    return {**base, **over}


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def line(**frame: object) -> bytes:
    return json.dumps(frame).encode() + b"\n"


ATTACHED = line(attached={"mark": MARK, "from": 0})
EXIT = line(exit_code=0, ended=1700000001)


def out(data: bytes) -> bytes:
    return line(stdout=b64(data))


def path(seen: Seen) -> str:
    return urlsplit(seen.target).path


def query(seen: Seen) -> dict[str, str]:
    return {k: v[0] for k, v in parse_qs(urlsplit(seen.target).query).items()}


Route = Callable[[Conn, Seen], bool]


def jobs_endpoint(route: Route) -> Route:
    """``route``, after answering the proving request and ``get``."""

    def handle(conn: Conn, seen: Seen) -> bool:
        if seen.method == "GET" and path(seen) == "/v1/jobs":
            conn.answer(b'{"jobs":[]}')
            return True
        if seen.method == "GET" and path(seen) == "/v1/jobs/j":
            conn.answer(json.dumps(row()).encode())
            return True
        return route(conn, seen)

    return handle


def stream_of(*chunks: bytes) -> Route:
    def route(conn: Conn, seen: Seen) -> bool:
        conn.stream()
        for chunk in chunks:
            conn.chunk(chunk)
        conn.end()
        return True

    return jobs_endpoint(route)


def silent(conn: Conn, seen: Seen) -> bool:
    """A stream that attaches and then says nothing."""
    conn.stream()
    conn.chunk(ATTACHED)
    conn.wait_closed(30)
    return False


def never_answers(conn: Conn, seen: Seen) -> bool:
    conn.wait_closed(30)
    return False


def writes(server: Fake) -> list[Seen]:
    return [s for s in server.requests if path(s).endswith("/stdin")]


# ---- marks ---------------------------------------------------------------------------------------


def test_every_call_of_a_handle_carries_its_mark() -> None:
    def route(conn: Conn, seen: Seen) -> bool:
        if seen.method == "POST" and path(seen).endswith("/stop"):
            conn.answer(b'{"survivors":[]}')
        elif seen.method == "PATCH":
            conn.answer(json.dumps(row()).encode())
        elif path(seen).endswith("/stdin"):
            conn.answer(b'{"written":1,"fence":1}')
        else:
            conn.answer(b"", 204)
        return True

    with fake(jobs_endpoint(route)) as server:
        job = client(server.url).jobs.get("j")
        job.kill()
        job.send_signal("SIGINT")
        job.keep()
        job.mark_seen(1)
        job.stdin.write_at(0, b"x")
        job.remove()
    changed = [s for s in server.requests if s.method != "GET"]
    assert len(changed) == 7  # the write takes the stream first
    for s in changed:
        said = query(s).get("mark") or json.loads(s.body or b"{}").get("mark")
        assert said == MARK, f"{s.method} {s.target} carries no mark"


def test_a_reused_id_is_gone_and_is_not_touched() -> None:
    def route(conn: Conn, seen: Seen) -> bool:
        conn.answer(error_body("mark_mismatch"), 409)
        return True

    with fake(jobs_endpoint(route)) as server:
        job = client(server.url).jobs.get("j")
        for act in (job.kill, lambda: job.send_signal("SIGINT"), lambda: job.mark_seen(1)):
            with pytest.raises(JobGoneError):
                act()


def test_remove_ended_passes_each_listed_mark() -> None:
    rows = [row(id="a", mark="0a"), row(id="b", mark="0b"), row(id="c", state="running")]

    def handle(conn: Conn, seen: Seen) -> bool:
        if seen.method == "GET":
            conn.answer(json.dumps({"jobs": rows}).encode())
        elif query(seen).get("mark") == "0b":
            conn.answer(error_body("mark_mismatch"), 409)
        else:
            conn.answer(b"", 204)
        return True

    with fake(handle) as server:
        assert client(server.url).jobs.remove_ended() == ("a",)
    assert [query(s).get("mark") for s in server.requests if s.method == "DELETE"] == ["0a", "0b"]


# ---- rows ----------------------------------------------------------------------------------------


def test_an_unknown_state_is_given_with_the_sandboxs_word() -> None:
    def handle(conn: Conn, seen: Seen) -> bool:
        conn.answer(json.dumps({"jobs": [row(state="hibernating", code=None)]}).encode())
        return True

    with fake(handle) as server:
        (info,) = client(server.url).jobs.list()
    assert (info.state, info.api_state, info.end) == ("unknown", "hibernating", None)


# ---- leaving a stream ----------------------------------------------------------------------------


def test_leaving_output_early_closes_the_connection_at_once() -> None:
    def route(conn: Conn, seen: Seen) -> bool:
        conn.stream()
        conn.chunk(ATTACHED)
        for _ in range(200):
            conn.chunk(out(b"x" * 1000))
        conn.wait_closed(30)
        return False

    with fake(jobs_endpoint(route)) as server:
        job = client(server.url).jobs.get("j")
        began = time.monotonic()
        chunks = job.output()
        for _ in chunks:
            break
        chunks.close()
        assert time.monotonic() - began < 2
        assert server.conns[-1].closed.wait(2)


def test_a_cancelled_read_of_the_output_is_not_taken_for_its_end() -> None:
    def route(conn: Conn, seen: Seen) -> bool:
        conn.stream()
        conn.chunk(ATTACHED)
        conn.chunk(out(b"one"))
        conn.wait_closed(30)
        return False

    async def main(server: Fake) -> None:
        async with aclient(server.url) as sb:
            job = await sb.jobs.get("j")
            chunks = job.output()
            assert (await anext(chunks)).data == b"one"
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(anext(chunks), 0.2)
            with pytest.raises(InvalidRequestError, match="interrupted"):
                await anext(chunks)
            assert job.position == 3

    with fake(jobs_endpoint(route)) as server:
        asyncio.run(main(server))


def test_a_cancelled_wait_closes_the_connection() -> None:
    async def main(server: Fake) -> None:
        sb = aclient(server.url)
        job = await sb.jobs.get("j")
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.5):
                await job.wait()
        assert await asyncio.to_thread(server.conns[-1].closed.wait, 2)
        await sb.aclose()

    with fake(jobs_endpoint(silent)) as server:
        asyncio.run(main(server))


# ---- time limits ---------------------------------------------------------------------------------


@pytest.mark.parametrize("handler", [silent, never_answers])
def test_a_wait_keeps_its_time_limit_when_nothing_is_said(handler: Route) -> None:
    with fake(jobs_endpoint(handler)) as server:
        job = client(server.url).jobs.get("j")
        for wait in (lambda: job.wait(timeout=0.5), lambda: job.wait_for_output("x", timeout=0.5)):
            began = time.monotonic()
            with pytest.raises(WaitTimeoutError):
                wait()
            assert time.monotonic() - began < 2


def test_a_start_that_is_never_answered_ends_and_names_the_job() -> None:
    with fake(jobs_endpoint(never_answers)) as server:
        began = time.monotonic()
        with pytest.raises(RequestTimeoutError) as e:
            client(server.url).jobs.start(["true"], id="j", timeout=0.5)
        assert time.monotonic() - began < 3
    assert any("job 'j' may have started" in n for n in e.value.__notes__)


def test_a_start_nothing_listens_for_is_a_connect_error() -> None:
    with pytest.raises(ConnectError):
        client("http://127.0.0.1:1/").jobs.start(["true"], timeout=1)


@pytest.mark.parametrize("bad", [float("nan"), -1.0])
def test_a_time_limit_that_is_no_duration_is_refused(bad: float) -> None:
    job_calls: list[Callable[[], object]] = []
    with fake(jobs_endpoint(silent)) as server:
        job = client(server.url).jobs.get("j")
        job_calls += [lambda: job.wait(timeout=bad), lambda: job.stdin.write(b"x", timeout=bad)]
        for call in job_calls:
            with pytest.raises(InvalidRequestError):
                call()


# ---- collect -------------------------------------------------------------------------------------


def test_collect_has_a_cap_and_the_error_carries_what_was_read() -> None:
    with fake(stream_of(ATTACHED, out(b"12345"), out(b"6789"), EXIT)) as server:
        job = client(server.url).jobs.get("j")
        with pytest.raises(OutputTooLargeError) as e:
            job.collect(max_bytes=6, remove=True)
        assert e.value.output == b"12345"
        assert not [s for s in server.requests if s.method == "DELETE"]


def test_collect_removes_only_after_every_byte_was_taken() -> None:
    def route(conn: Conn, seen: Seen) -> bool:
        if seen.method == "DELETE":
            conn.answer(b"", 204)
            return True
        conn.stream()
        conn.chunk(ATTACHED + out(b"all of it") + EXIT)
        conn.end()
        return True

    with fake(jobs_endpoint(route)) as server:
        got = client(server.url).jobs.get("j").collect(text=True, remove=True)
    assert got.output == "all of it"
    assert [query(s).get("mark") for s in server.requests if s.method == "DELETE"] == [MARK]


# ---- text ----------------------------------------------------------------------------------------


def test_a_character_cut_by_a_break_is_not_corrupted() -> None:
    whole = "é!".encode()

    def route(conn: Conn, seen: Seen) -> bool:
        at = int(query(seen).get("offset", "0"))
        conn.stream()
        conn.chunk(line(attached={"mark": MARK, "from": at}))
        for i in range(at, len(whole)):
            conn.chunk(out(whole[i : i + 1]))
        conn.chunk(EXIT)
        conn.end()
        return True

    with fake(jobs_endpoint(route)) as server:
        sb = client(server.url)
        job = sb.jobs.get("j")
        first = job.output(text=True)
        head = next(first)
        first.close()
        assert head.data == ""
        # A fresh handle from the cursor starts before the bytes the first one still held.
        again = "".join(c.data for c in sb.jobs.resume(job.cursor).output(text=True))
        same = "".join(c.data for c in job.output(text=True))
    assert again == "é!"
    assert same == "é!"


def test_a_leading_bom_is_dropped_and_a_gap_resets_the_decoder() -> None:
    frames = (ATTACHED, out(b"\xef\xbb\xbfa\xc3"), line(gap=5), out(b"\xa9b"), EXIT)
    with fake(stream_of(*frames)) as server:
        job = client(server.url).jobs.get("j")
        chunks = list(job.output(text=True))
    said = "".join(c.data for c in chunks)
    assert said.startswith("a") and "é" not in said and said.endswith("b")
    assert sum(c.dropped for c in chunks) == 5
    with fake(stream_of(*frames)) as server, pytest.raises(OutputLostError):
        list(client(server.url).jobs.get("j").output(gaps="error"))


# ---- wait_for_output -----------------------------------------------------------------------------


def test_a_string_is_found_across_frames_and_the_position_stays() -> None:
    with fake(stream_of(ATTACHED, out(b"rea"), out(b"dy 42\n"), EXIT)) as server:
        job = client(server.url).jobs.get("j")
        assert job.wait_for_output("ready") == "ready"
        assert job.wait_for_output(re.compile(r"dy (\d+)"))[1] == "42"
        assert job.position == 0
        with pytest.raises(EndedBeforeOutputError) as e:
            job.wait_for_output("never")
    assert "ready 42" in e.value.output
    with pytest.raises(InvalidRequestError):
        job.wait_for_output("")


# ---- stdin ---------------------------------------------------------------------------------------


class Stdin:
    """An endpoint's stdin: positional, and slow or deaf when told."""

    def __init__(self, delay: float = 0.0, take: int | None = None) -> None:
        self.data = bytearray()
        self.delay = delay
        self.take = take
        self.fence: int | None = None

    def __call__(self, conn: Conn, seen: Seen) -> bool:
        time.sleep(self.delay)
        asked = query(seen)
        if asked.get("take") == "true":
            self.fence = (self.fence or 0) + 1
            taken = {"written": len(self.data), "fence": self.fence}
            conn.answer(json.dumps(taken).encode())
            return True
        if asked.get("fence") != (None if self.fence is None else str(self.fence)):
            conn.answer(error_body("stale_writer", written=len(self.data)), 409)
            return True
        at = int(asked["at"])
        fresh = seen.body[max(0, len(self.data) - at) :] if at <= len(self.data) else b""
        if self.take is not None:
            fresh = fresh[: max(0, self.take - len(self.data))]
        self.data += fresh
        conn.answer(json.dumps({"written": len(self.data)}).encode())
        return True


def test_concurrent_writes_go_one_at_a_time_in_order() -> None:
    stdin = Stdin(delay=0.05)

    async def main(url: str) -> None:
        sb = aclient(url)
        job = await sb.jobs.get("j")
        await asyncio.gather(job.stdin.write("first;"), job.stdin.write("second-longer;"))
        await sb.aclose()

    with fake(jobs_endpoint(stdin)) as server:
        asyncio.run(main(server.url))
    assert bytes(stdin.data) == b"first;second-longer;"


def test_writes_queued_behind_a_failed_one_send_nothing() -> None:
    def route(conn: Conn, seen: Seen) -> bool:
        time.sleep(0.2)
        conn.answer(error_body("stdin_closed"), 409)
        return True

    async def main(url: str) -> list[BaseException | None]:
        sb = aclient(url)
        job = await sb.jobs.get("j")
        got = await asyncio.gather(
            job.stdin.write("a"), job.stdin.write("b"), return_exceptions=True
        )
        await sb.aclose()
        return list(got)

    with fake(jobs_endpoint(route)) as server:
        first, second = asyncio.run(main(server.url))
    assert first is not None and second is not None
    assert isinstance(second, ConflictError) and "follow a hole" in str(second)


def test_a_write_past_its_time_limit_says_how_much_the_job_took() -> None:
    stdin = Stdin(take=3)
    with fake(jobs_endpoint(stdin)) as server:
        job = client(server.url).jobs.get("j")
        with pytest.raises(StdinTimeoutError) as e:
            job.stdin.write(b"abcdefgh", timeout=0.5)
        assert e.value.written == 3
        assert job.stdin.position() == 3


def test_a_handle_that_does_not_know_the_position_takes_the_stream_once() -> None:
    stdin = Stdin()
    stdin.data += b"theirs;"
    with fake(jobs_endpoint(stdin)) as server:
        sb = client(server.url)
        job, other = sb.jobs.get("j"), sb.jobs.get("j")
        assert job.stdin.position() == 7
        job.stdin.write(b"a")
        job.stdin.write(b"b")
        assert [query(s).get("take") for s in writes(server)] == [None, "true", None, None]
        other.stdin.write(b"c")
        with pytest.raises(StdinTakenError) as e:
            job.stdin.write(b"lost")
        assert (e.value.written, e.value.position) == (0, 10)
        assert job.stdin.position() == 10
        job.stdin.write(b"d")
    assert bytes(stdin.data) == b"theirs;abcd"


def test_an_execd_that_cannot_give_the_stream_is_told_apart() -> None:
    def old(conn: Conn, seen: Seen) -> bool:
        conn.answer(error_body("unknown_field"), 400)
        return True

    with fake(jobs_endpoint(old)) as server, pytest.raises(NotOfferedError):
        client(server.url).jobs.get("j").stdin.write(b"a")
    assert [s.body for s in writes(server)] == [b""]


def test_a_cancelled_write_is_followed_by_one_that_takes_the_stream() -> None:
    stdin = Stdin()
    release = threading.Event()

    def route(conn: Conn, seen: Seen) -> bool:
        if seen.body == b"abc":
            stdin.data += b"ab"
            release.wait(10)
            return False
        return stdin(conn, seen)

    async def main(url: str) -> None:
        sb = aclient(url)
        job = await sb.jobs.get("j")
        assert await job.stdin.position() == 0
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.5):
                await job.stdin.write(b"abc")
        release.set()
        await job.stdin.write(b"cd")
        await sb.aclose()

    with fake(jobs_endpoint(route)) as server:
        asyncio.run(main(server.url))
    assert bytes(stdin.data) == b"abcd"


# ---- start ---------------------------------------------------------------------------------------


def started(**over: object) -> bytes:
    return json.dumps({"started": 42, "mark": MARK, "fenced": True, **over}).encode()


def test_a_replayed_start_with_another_name_kills_nothing() -> None:
    def route(conn: Conn, seen: Seen) -> bool:
        conn.answer(started(key=seen.headers.get("idempotency-key"), name="old", run=1))
        return True

    with fake(jobs_endpoint(route)) as server, pytest.raises(KeyConflictError):
        client(server.url).jobs.start(["true"], id="j", name="web", idempotency_key="k")
    assert not [s for s in server.requests if s.method == "DELETE"]


def test_a_command_that_is_not_utf8_is_refused_without_its_env_in_the_traceback() -> None:
    with pytest.raises(InvalidRequestError) as e:
        client("http://127.0.0.1:1/").jobs.start(["x"], env={"K": "\ud800secret"})
    assert "secret" not in str(e.value) and e.value.__cause__ is None


# ---- a real execd --------------------------------------------------------------------------------


def real(url: str) -> Sandbox:
    return Sandbox.connect(url, scope=f"py-jobs-{time.monotonic_ns()}")


def test_start_output_wait_and_remove(execd_url: str) -> None:
    jobs = real(execd_url).jobs
    job = jobs.start(["sh", "-c", "echo out; echo err >&2"])
    got = job.collect(text=True)
    assert (got.stdout, got.stderr, got.end) == ("out\n", "err\n", job.wait())
    assert [c.stream for c in jobs.get(job.id).output()]
    with pytest.raises(JobFailedError):
        jobs.start(["false"]).wait(check=True)
    assert set(jobs.remove_ended()) >= {job.id}
    with pytest.raises(JobGoneError):
        jobs.get(job.id)


def test_stdin_kill_and_a_reused_id(execd_url: str) -> None:
    jobs = real(execd_url).jobs
    job = jobs.start(["cat"], id="c", stdin=True)
    job.stdin.write("one ")
    job.stdin.write("two")
    assert job.wait_for_output("one two", timeout=10) == "one two"
    with pytest.raises(JobRunningError):
        job.remove()
    job.stdin.close()
    assert job.wait(timeout=10) == JobExited(0, job.info().ended_at)
    job.remove()
    again = jobs.start(["sleep", "30"], id="c")
    with pytest.raises(JobGoneError):
        job.kill()
    assert again.info().state == "running"
    assert again.kill() == ()
    assert isinstance(again.wait(timeout=10), JobKilled)


def test_a_terminal_job(execd_url: str) -> None:
    term = real(execd_url).jobs.start(["sh"], pty=PtySize(80, 24))
    with pytest.raises(InvalidRequestError) as no_end:
        term.stdin.close()
    assert no_end.value.api_code == "terminal_has_no_eof"
    term.resize(100, 30)
    term.stdin.write("stty size; exit\n")
    assert term.wait_for_output("30 100", timeout=10)
    assert {c.stream for c in term.output()} == {"pty"}


def test_a_held_job_dies_with_its_handle_unless_kept(execd_url: str) -> None:
    jobs = real(execd_url).jobs
    with jobs.start(["sleep", "30"], id="held", hold=True):
        assert jobs.get("held").info().state == "running"
    assert jobs.get("held").wait(timeout=10) != JobExited(0)
    with jobs.start(["sleep", "30"], id="kept", hold=True) as kept:
        kept.keep(num=7)
    time.sleep(1)
    info = jobs.get("kept").info()
    assert (info.state, info.num) == ("running", 7)
    jobs.wipe()


def test_a_forked_childs_exit_does_not_kill_a_held_job(execd_url: str) -> None:
    jobs = real(execd_url).jobs
    with jobs.start(["sleep", "30"], id="f", hold=True) as job:
        child = os.fork()
        if child == 0:
            job.__exit__(None, None, None)
            os._exit(0)
        os.waitpid(child, 0)
        time.sleep(1)
        assert jobs.get("f").info().state == "running"
    jobs.wipe()


def test_async_against_execd(execd_url: str) -> None:
    async def main() -> None:
        sb = await AsyncSandbox.connect(execd_url, scope=f"py-ajobs-{time.monotonic_ns()}")
        async with await sb.jobs.start(["sh", "-c", "echo up; sleep 30"], hold=True) as job:
            assert await job.wait_for_output("up", timeout=10) == "up"
            with pytest.raises(WaitTimeoutError):
                await job.wait(timeout=0.3)
        assert isinstance(await (await sb.jobs.get(job.id)).wait(timeout=10), JobKilled)
        await sb.jobs.wipe()
        await sb.aclose()

    asyncio.run(main())
