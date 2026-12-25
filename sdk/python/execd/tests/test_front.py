"""What stands in front of a sandbox: asked for every attempt, told of refusals, and its own errors
pass. Sync and async."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass, field

import pytest
from fake import Conn, Handler, Seen, error_body, fake, ok_exec

from beyond_execd import (
    Address,
    AsyncSandbox,
    Attempt,
    ConflictError,
    EndpointError,
    ExecdError,
    InvalidRequestError,
    Outgoing,
    Refused,
    RequestTimeoutError,
    Sandbox,
    TransportError,
)
from beyond_execd._async.job import AsyncJob
from beyond_execd._async.transport import AsyncTransport
from beyond_execd._sync.job import Job
from beyond_execd._sync.transport import Transport

SECRET = "SECRETSECRET"


class MovedError(Exception):
    """The front's own."""


@dataclass
class Script:
    """A front for both clients: ``addresses`` in turn, the last one for good."""

    addresses: list[Address]
    again: Callable[[Refused], bool] = lambda _: True
    fails_at: int = 0
    asked: list[Outgoing] = field(default_factory=list[Outgoing])
    told: list[tuple[Outgoing, Refused, Address]] = field(
        default_factory=list[tuple[Outgoing, Refused, Address]]
    )

    def address(self, request: Outgoing, deadline: float | None) -> Address:
        del deadline
        self.asked.append(request)
        if len(self.asked) == self.fails_at:
            raise MovedError
        return self.addresses[min(len(self.asked), len(self.addresses)) - 1]

    def answered(
        self, request: Outgoing, refused: Refused, address: Address, deadline: float | None
    ) -> bool:
        del deadline
        self.told.append((request, refused, address))
        return self.again(refused)


@dataclass
class AsyncScript:
    script: Script
    slow: float = 0.0

    async def address(self, request: Outgoing, deadline: float | None) -> Address:
        await asyncio.sleep(self.slow)
        return self.script.address(request, deadline)

    async def answered(
        self, request: Outgoing, refused: Refused, address: Address, deadline: float | None
    ) -> bool:
        return self.script.answered(request, refused, address, deadline)


def key(value: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {value}", "Beyond-Traffic-Access-Token": SECRET}


def refuses_once(status: int, code: str) -> Handler:
    left = [1]

    def handler(conn: Conn, seen: Seen) -> bool:
        if left:
            left.pop()
            conn.answer(error_body(code), status, ("Retry-After: 3",))
            return True
        return ok_exec(conn, seen)

    return handler


def test_making_one_sends_nothing_and_a_command_sends_only_itself() -> None:
    with fake(ok_exec) as server:
        script = Script([Address(server.url, key("a"))])
        with Sandbox.behind(script) as sb:
            assert server.requests == []
            assert sb.exec(["x"]).stdout_text == "hi"
        (seen,) = server.requests
        assert seen.headers["authorization"] == "Bearer a"
        assert seen.headers["beyond-traffic-access-token"] == SECRET


@pytest.mark.parametrize(
    ("status", "code"),
    [(401, "unauthorized"), (403, "forbidden"), (409, "conflict"), (503, "unavailable")],
)
def test_a_refusal_is_sent_again_to_a_new_address(status: int, code: str) -> None:
    async def run(script: Script) -> None:
        async with AsyncSandbox.behind(AsyncScript(script)) as sb:
            assert (await sb.exec(["x"])).stdout_text == "hi"

    def blocking(script: Script) -> None:
        with Sandbox.behind(script) as sb:
            assert sb.exec(["x"]).stdout_text == "hi"

    def looped(script: Script) -> None:
        asyncio.run(run(script))

    for call in (blocking, looped):
        with fake(refuses_once(status, code)) as first, fake(ok_exec) as second:
            script = Script([Address(first.url, key("a")), Address(second.url, key("b"))])
            call(script)
            assert [s.headers["authorization"] for s in first.requests] == ["Bearer a"]
            assert [s.headers["authorization"] for s in second.requests] == ["Bearer b"]
        ((request, refused, address),) = script.told
        assert refused == Refused(status, code, 3.0, 1)
        assert address is script.addresses[0]
        assert script.asked == [request, request]


def test_a_refusal_that_is_the_clients_is_raised() -> None:
    with fake(refuses_once(409, "conflict")) as server:
        script = Script([Address(server.url)], again=lambda _: False)
        with Sandbox.behind(script) as sb, pytest.raises(ConflictError):
            sb.exec(["x"])
        assert len(server.requests) == 1


def page(conn: Conn, seen: Seen) -> bool:
    """What answers at the address of a sandbox that was deleted."""
    conn.answer(b"<!DOCTYPE html><title>Not found</title>", 404, ("Content-Type: text/html",))
    return True


def ended_then_page(conn: Conn, seen: Seen) -> bool:
    """A job that ends, whose sandbox is deleted before the job is removed."""
    if seen.method == "DELETE":
        return page(conn, seen)
    conn.stream()
    conn.chunk(b'{"attached":{"mark":"ab12","from":0}}\n{"exit_code":0,"ended":1700000001}\n')
    conn.end()
    return True


CALLS: dict[str, tuple[Handler, Callable[[Sandbox, Job], object]]] = {
    "exec": (page, lambda sb, _: sb.exec(["x"])),
    "read": (page, lambda sb, _: sb.files.read_bytes("/f")),
    "logs": (page, lambda sb, _: list(sb.logs())),
    "start": (page, lambda sb, _: sb.jobs.start(["x"])),
    "output": (page, lambda _, job: list(job.output())),
    "wait": (page, lambda _, job: job.wait()),
    "wait and remove": (ended_then_page, lambda _, job: job.wait(remove=True)),
    "stdin": (page, lambda _, job: job.stdin.write(b"x")),
    "kill": (page, lambda _, job: job.kill()),
    "remove": (page, lambda _, job: job.remove()),
}


@pytest.mark.parametrize("name", CALLS)
def test_a_404_that_is_not_the_sandboxs_is_the_fronts_to_explain(name: str) -> None:
    handler, call = CALLS[name]
    with fake(handler) as server:
        script = Script([Address(server.url)], again=lambda _: False)
        transport = Transport(script)
        with Sandbox(transport) as sb, pytest.raises(EndpointError) as e:
            call(sb, Job(transport, "default", "j", mark="ab12"))
    assert (e.value.status, e.value.code) == (404, "endpoint")
    # Neither the page nor a word of a file or a job.
    assert "<" not in str(e.value)
    assert e.value.hint is None
    assert [refused for _, refused, _ in script.told] == [Refused(404, "endpoint", None, 1)]


def test_a_follow_goes_on_at_the_address_after_a_404_that_is_not_the_sandboxs() -> None:
    async def run(script: Script) -> None:
        transport = AsyncTransport(AsyncScript(script))
        async with AsyncSandbox(transport):
            await AsyncJob(transport, "default", "j", mark="ab12").wait()

    with fake(page) as gone, fake(ended_then_page) as moved:
        script = Script([Address(gone.url), Address(moved.url)])
        asyncio.run(run(script))
        assert (len(gone.requests), len(moved.requests)) == (1, 1)


@pytest.mark.parametrize("code", ["not_found", "job_not_found", "one_we_do_not_know"])
def test_the_sandboxs_own_404_is_never_told(code: str) -> None:
    with fake(refuses_once(404, code)) as server:
        script = Script([Address(server.url)])
        with Sandbox.behind(script) as sb, pytest.raises(ExecdError) as e:
            sb.exec(["x"])
        assert (e.value.api_code, len(server.requests), script.told) == (code, 1, [])


def test_a_start_shows_its_key_and_an_upload_that_it_goes_once() -> None:
    def busy(conn: Conn, seen: Seen) -> bool:
        conn.answer(error_body("unavailable"), 503)
        return True

    with fake(busy) as server:
        script = Script([Address(server.url)], again=lambda _: False)
        with Sandbox.behind(script) as sb:
            with pytest.raises(ExecdError):
                sb.jobs.start(["x"], idempotency_key="mine", timeout=0.5)
            assert {r.idempotency_key for r in script.asked} == {"mine"}
            assert not any(r.once for r in script.asked)
            script.told.clear()
            with pytest.raises(ExecdError):
                sb.files.write("/x", iter([b"a"]))
            assert script.asked[-1].once
            assert script.told == []


def cut_job(conn: Conn, seen: Seen) -> bool:
    """A followed job whose stream is dropped as soon as it is attached."""
    conn.stream()
    conn.chunk(b'{"attached":{"mark":"ab12","from":0}}\n')
    return False


def test_the_fronts_error_ends_a_follow_as_it_is() -> None:
    async def run(script: Script) -> None:
        transport = AsyncTransport(AsyncScript(script))
        async with AsyncSandbox(transport):
            async for _ in AsyncJob(transport, "default", "j", mark="ab12").output():
                pass

    def blocking(script: Script) -> None:
        transport = Transport(script)
        with Sandbox(transport):
            for _ in Job(transport, "default", "j", mark="ab12").output():
                pass

    def looped(script: Script) -> None:
        asyncio.run(run(script))

    for call in (blocking, looped):
        with fake(cut_job) as server:
            script = Script([Address(server.url)], fails_at=3)
            with pytest.raises(MovedError):
                call(script)
            assert len(script.asked) == 3


def test_a_slow_front_is_cut_at_the_deadline() -> None:
    async def run(url: str) -> float:
        front = AsyncScript(Script([Address(url)]), slow=5)
        async with AsyncSandbox.behind(front) as sb:
            began = time.monotonic()
            with pytest.raises(RequestTimeoutError):
                await sb.jobs.start(["x"], timeout=0.3)
            return time.monotonic() - began

    with fake(ok_exec) as server:
        assert asyncio.run(run(server.url)) < 2
        assert server.requests == []


def test_every_attempt_is_told_and_so_is_its_status() -> None:
    @dataclass
    class Heard:
        sent: list[Attempt] = field(default_factory=list[Attempt])
        got: list[tuple[Attempt, int]] = field(default_factory=list[tuple[Attempt, int]])

        def request(self, attempt: Attempt) -> None:
            self.sent.append(attempt)

        def response(self, attempt: Attempt, status: int) -> None:
            self.got.append((attempt, status))

    async def run(url: str, heard: Heard) -> None:
        front = AsyncScript(Script([Address(url)]))
        async with AsyncSandbox.behind(
            front, on_request=heard.request, on_response=heard.response
        ) as sb:
            await sb.exec(["x"])

    def blocking(url: str, heard: Heard) -> None:
        with Sandbox.behind(
            Script([Address(url)]), on_request=heard.request, on_response=heard.response
        ) as sb:
            sb.exec(["x"])

    def looped(url: str, heard: Heard) -> None:
        asyncio.run(run(url, heard))

    for call in (blocking, looped):
        with fake(refuses_once(503, "unavailable")) as server:
            heard = Heard()
            call(server.url, heard)
        told = [(a.method, a.path, a.number) for a in heard.sent]
        assert told == [("POST", "/v1/exec", 1), ("POST", "/v1/exec", 2)]
        # The same objects, so that answers that cross can be told apart.
        assert [a for a, _ in heard.got] == heard.sent
        assert [status for _, status in heard.got] == [503, 200]


def test_a_request_with_no_answer_is_told_alone() -> None:
    def cuts(conn: Conn, seen: Seen) -> bool:
        return False

    sent: list[Attempt] = []
    got: list[int] = []
    with (
        fake(cuts) as server,
        Sandbox.behind(
            Script([Address(server.url)]),
            on_request=sent.append,
            on_response=lambda _, status: got.append(status),
        ) as sb,
        pytest.raises(TransportError),
    ):
        sb.exec(["x"])
    assert (len(sent), got) == (1, [])


def test_what_a_callback_raises_ends_the_call_and_lets_the_answer_go() -> None:
    def fails(attempt: Attempt, status: int) -> None:
        raise MovedError

    def handler(conn: Conn, seen: Seen) -> bool:
        conn.stream()
        conn.wait_closed(30)
        return False

    with (
        fake(handler) as server,
        Sandbox.behind(Script([Address(server.url)]), on_response=fails) as sb,
    ):
        with pytest.raises(MovedError):
            sb.exec(["x"])
        # Before the client itself closes, which would let everything go.
        assert server.conns[0].closed.wait(5)


def test_an_address_shows_no_secret() -> None:
    address = Address("https://h/exec/", key("a"))
    assert repr(address) == "Address('https://h/exec/')"
    for url, headers in [
        (f"https://h/?k={SECRET}", {}),
        ("http://127.0.0.9/", {}),
        ("https://h/", {"x": SECRET + "\n"}),
    ]:
        with pytest.raises(InvalidRequestError) as e:
            Address(url, headers)
        assert SECRET not in repr(e.value) + str(e.value)
