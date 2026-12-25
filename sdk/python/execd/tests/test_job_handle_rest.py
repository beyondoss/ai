"""The rest of the public Job handle: ``hold``, ``keep(notify=...)``, when a job started and ended, and the backend's
own word that the sandbox is gone. Against a loopback execd, and a scripted endpoint for the refusals."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import socket
import threading
import time
from collections.abc import Callable, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from beyond_execd import _kernel as K
from beyond_execd import _wire
from beyond_execd._errors_old import (
    InvalidRequestError,
    JobGoneError,
    SandboxGoneError,
    SessionEndedError,
)
from beyond_execd._errors_old import TimeoutError as SandboxTimeout
from beyond_execd._models_old import Notify
from beyond_execd.jobs import Jobs
from beyond_execd.sandbox import AsyncSandbox, Sandbox
from beyond_execd.transport import HttpTransport


def scoped(url: str) -> Sandbox:
    return Sandbox.connect(url, scope=f"py-rest-{time.monotonic_ns()}")


def until(f: Callable[[], Any], seconds: float = 15.0) -> Any:
    """Poll ``f`` until it returns something other than None: wait for the thing, never race it."""
    stop = time.monotonic() + seconds
    while True:
        v = f()
        if v is not None:
            return v
        assert time.monotonic() < stop, "timed out waiting"
        time.sleep(0.05)


class Relay:
    """A TCP relay in front of the endpoint whose connections a test can cut: the holder's connection dropping."""

    def __init__(self, url: str) -> None:
        host, _, rest = url.removeprefix("http://").partition(":")
        port, _, path = rest.partition("/")
        self._to = (host, int(port))
        self._live: set[socket.socket] = set()
        self._lock = threading.Lock()
        self._srv = socket.socket()
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen()
        self.url = f"http://127.0.0.1:{self._srv.getsockname()[1]}/{path}"
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                c, _ = self._srv.accept()
                up = socket.create_connection(self._to)
            except OSError:
                return
            with self._lock:
                self._live |= {c, up}
            for a, b in ((c, up), (up, c)):
                threading.Thread(target=self._pipe, args=(a, b), daemon=True).start()

    def _pipe(self, a: socket.socket, b: socket.socket) -> None:
        try:
            while data := a.recv(65536):
                b.sendall(data)
        except OSError:
            pass
        finally:
            for s in (a, b):
                with contextlib.suppress(OSError):
                    s.close()

    def cut(self) -> None:
        with self._lock:
            live, self._live = self._live, set()
        for s in live:
            with contextlib.suppress(OSError):
                s.shutdown(socket.SHUT_RDWR)
            s.close()

    def close(self) -> None:
        self.cut()
        self._srv.close()


@pytest.fixture
def relay(execd_url: str) -> Iterator[Relay]:
    r = Relay(execd_url)
    yield r
    r.close()


def test_a_held_job_dies_with_its_connection_until_keep(execd_url: str, relay: Relay) -> None:
    direct = scoped(execd_url)
    via = Sandbox.connect(relay.url, scope=direct.jobs.name)

    # Not kept: the cut kills the group.
    lost = via.jobs.start("sh", ["-c", "echo up; sleep 60"], id="lost", hold=True)
    assert lost.info().state == "running"
    relay.cut()
    end = until(lambda: direct.jobs.get("lost").info().end)
    assert end.signal is not None

    # Kept: the cut kills nothing, and keep releases the held connection.
    kept = via.jobs.start("sh", ["-c", "echo up; sleep 60"], id="kept", hold=True)
    kept.keep(num=3, kind="dev")
    info = kept.info()
    assert (info.kept, info.num, info.kind, info.state) == (True, 3, "dev", "running")
    relay.cut()
    time.sleep(1.5)  # the cut is processed in well under this; the job must still be there
    again = direct.jobs.get("kept")
    assert again.info().state == "running"
    again.kill()


def test_a_held_job_is_an_ordinary_handle_while_held(execd_url: str) -> None:
    sb = scoped(execd_url)
    job = sb.jobs.start("sh", ["-c", "echo held; exit 4"], hold=True)
    assert b"".join(c.data for c in job.output()) == b"held\n"  # type: ignore[misc]
    assert job.wait().exit_code == 4
    job.keep()  # after the end: still fine


def test_a_start_that_fails_with_hold_leaves_nothing_held(execd_url: str) -> None:
    sb = scoped(execd_url)
    sb.jobs.start("true", id="twice")
    with pytest.raises(Exception) as e:
        sb.jobs.start("true", id="twice", hold=True)
    assert getattr(e.value, "kind", "") == "conflict"


def test_keep_with_a_notify_records_it_and_a_refused_one_never_says_the_token(
    execd_url: str,
) -> None:
    sb = scoped(execd_url)
    job = sb.jobs.start("sh", ["-c", "sleep 30"])
    token = "s3cr3t-token-value"
    with pytest.raises(InvalidRequestError) as e:
        job.keep(num=1, notify=Notify("ftp://example.test/x", token))
    assert token not in str(e.value)
    assert token not in repr(Notify("http://127.0.0.1:9/x", token))
    assert job.info().num is None  # the refused keep recorded nothing
    # Reachable or not, a well-formed notify is recorded: the callback is a hint, and the keep stands.
    job.keep(num=1, kind="dev", notify=Notify("http://127.0.0.1:9/hook", token))
    assert job.info().num == 1
    job.keep(num=1, kind="dev")  # the latest keep governs: this one removes the notify
    job.kill()


def test_the_readmes_held_job_example(execd_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    sb = scoped(execd_url)
    monkeypatch.setenv("HOOK_TOKEN", "hook-token-value")
    # The README's example, line for line.
    job = sb.jobs.start("sh", ["-c", "echo up; sleep 600"], hold=True)
    job.keep(
        num=3,
        kind="dev",
        notify=Notify("https://hooks.example.test/jobs", os.environ["HOOK_TOKEN"]),
    )
    info = job.info()
    assert info.ended_at is None and info.started_at.timestamp() > 1_000_000_000
    job.kill()


def test_info_carries_when_the_job_started_and_ended(execd_url: str) -> None:
    sb = scoped(execd_url)
    before = time.time()
    job = sb.jobs.start("sh", ["-c", "sleep 30"])
    running = job.info()
    assert running.ended_at is None
    assert abs(running.started_at.timestamp() - before) < 5
    job.kill()
    job.wait()
    ended = until(lambda: i if (i := job.info()).ended_at is not None else None)
    assert ended.ended_at is not None and ended.ended_at >= ended.started_at


def test_async_hold_and_keep(execd_url: str, relay: Relay) -> None:
    async def run() -> None:
        direct = await AsyncSandbox.connect(execd_url, scope=f"py-arest-{time.monotonic_ns()}")
        via = await AsyncSandbox.connect(relay.url, scope=direct.jobs.name)
        lost = await via.jobs.start("sh", ["-c", "echo up; sleep 60"], id="lost", hold=True)
        assert lost.id == "lost"
        relay.cut()
        for _ in range(300):
            end = (await (await direct.jobs.get("lost")).info()).end
            if end is not None:
                break
            await asyncio.sleep(0.05)
        assert end is not None and end.signal is not None

        kept = await via.jobs.start("sh", ["-c", "echo up; sleep 60"], id="kept", hold=True)
        await kept.keep(num=2, kind="dev", notify=Notify("http://127.0.0.1:9/hook", "tok"))
        relay.cut()
        await asyncio.sleep(1.5)
        again = await direct.jobs.get("kept")
        assert (await again.info()).state == "running"
        await again.kill()

    asyncio.run(run())


# ---- the backend's own word that the sandbox is gone ----------------------------------------------------------


class _Scripted(BaseHTTPRequestHandler):
    answer: tuple[int, dict[str, Any]] = (502, {})

    def log_message(self, *_: Any) -> None:  # silence
        pass

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
        job = body.get("job", {})
        if job.get("op") == "list":
            out = {
                "jobs": [
                    {
                        "id": "j1", "mark": "00ff", "command": "x", "args": [], "outputStart": 0,
                        "outputEnd": 0, "state": "running", "code": None, "kept": True, "num": None,
                        "kind": None, "seen": 0, "started": 1, "ended": 0, "label": "",
                    }
                ]
            }  # fmt: skip
            status = 200
        else:
            status, out = self.answer
        raw = json.dumps(out).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


@contextlib.contextmanager
def endpoint(status: int, said: dict[str, Any]) -> Iterator[Jobs]:
    handler = type("H", (_Scripted,), {"answer": (status, said)})
    srv = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        yield Jobs(HttpTransport(f"http://127.0.0.1:{srv.server_address[1]}/exec"), "s")
    finally:
        srv.shutdown()
        srv.server_close()


@pytest.fixture
def named_like_e2b(monkeypatch: pytest.MonkeyPatch) -> None:
    """The scripted endpoint is on loopback: say it is the sandbox ``gonebox1``, as an E2B URL's host would."""
    monkeypatch.setattr(_wire, "e2b_sandbox_id", lambda url: "gonebox1")


GONE = {"sandboxId": "gonebox1", "message": "The sandbox was not found", "code": 502}


def test_e2bs_answer_for_a_deleted_sandbox_ends_the_handle(named_like_e2b: None) -> None:
    with endpoint(502, GONE) as jobs:
        job = jobs.get("j1")
        # A bounded wait, so that a kernel that did not end the handle fails here rather than waiting for ever.
        with pytest.raises(SandboxGoneError):
            job.wait(timeout=20)


def test_a_session_that_has_ended_ends_the_handle() -> None:
    ended = {"code": "session_ended", "message": "session ended"}
    with endpoint(401, ended) as jobs, pytest.raises(SessionEndedError):
        jobs.get("j1").wait(timeout=20)


@pytest.mark.parametrize(
    "said",
    [
        {"error": "bad gateway"},
        {**GONE, "sandboxId": "someoneelse"},
    ],
)
def test_a_busy_front_or_another_sandboxs_answer_keeps_the_handle_waiting(
    named_like_e2b: None, said: dict[str, Any]
) -> None:
    with endpoint(502, said) as jobs, pytest.raises(SandboxTimeout):
        jobs.get("j1").wait(timeout=1.2)


def test_a_job_that_is_not_there_is_job_gone_never_sandbox_gone() -> None:
    with endpoint(404, {"error": "no such job"}) as jobs, pytest.raises(JobGoneError):
        jobs.get("j1").wait()


def test_the_shell_only_parses() -> None:
    k = K.load()
    url = "https://8081-abc.e2b.app/exec"

    def said(status: int, body: str, u: str = url) -> str:
        return _wire.refusal_of(status, body.encode(), u).authority(k)

    ok = '{"sandboxId":"abc","message":"The sandbox was not found","code":502}'
    assert said(502, ok) == "sandbox_gone"
    assert said(502, "not json") == "none"
    assert said(502, ok.replace("502}", '"502"}')) == "none"  # a field of another type is not there
    assert said(401, '{"code":"session_ended"}') == "session_ended"
    assert said(401, '{"code":"nope"}') == "none"
    assert said(502, ok, "http://127.0.0.1:1/exec") == "none"  # an endpoint that names no sandbox
