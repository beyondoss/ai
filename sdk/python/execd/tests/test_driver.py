"""The conformance driver's envelope, without an endpoint: hello, unknown ops, bad requests."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import msgspec
import pytest

from conformance.driver import Driver

ROOT = Path(__file__).resolve().parents[1]
PATH = os.pathsep.join([str(ROOT / "src"), str(ROOT)])


class Reply(msgspec.Struct):
    """One answer line. ``ok`` is read by the test that knows its shape."""

    id: int | str | None
    ok: msgspec.Raw = msgspec.Raw(b"{}")
    error: dict[str, str | int] = {}

    def read(self) -> dict[str, object]:
        return msgspec.json.decode(self.ok, type=dict[str, object])


def answer(line: bytes | str) -> Reply:
    return msgspec.json.decode(line, type=Reply)


def ask(d: Driver, **req: object) -> Reply:
    return answer(d.handle(json.dumps(req)))


class Hello(msgspec.Struct):
    driver: str
    protocol: int
    ops: list[str]
    features: list[str]


class Listed(msgspec.Struct):
    mark: str
    command: str
    args: list[str]
    output_start: int
    output_end: int


class Jobs(msgspec.Struct):
    jobs: list[Listed]


@pytest.fixture
def d(monkeypatch: pytest.MonkeyPatch) -> Driver:
    monkeypatch.setenv("CONFORMANCE_URL", "http://127.0.0.1:1/")  # nothing listens: never reached
    return Driver(use_async=False)


def test_hello_does_not_reach_the_endpoint(d: Driver) -> None:
    out = ask(d, id=1, op="hello")
    hello = msgspec.json.decode(out.ok, type=Hello)
    assert out.id == 1 and hello.driver == "python" and hello.protocol == 1
    assert "exec" in hello.ops and "upload" in hello.ops


def test_an_unknown_op_is_unsupported_never_a_silent_pass(d: Driver) -> None:
    for op in ("upload_tar", "remove", "search", "frobnicate", ""):
        assert ask(d, id="x", op=op).error["kind"] == "unsupported", op


@pytest.mark.parametrize(
    "req",
    [
        {"op": "stat"},
        {"op": "stat", "path": 3},
        {"op": "read", "path": "/x", "offset": -1},
        {"op": "read", "path": "/x", "max": 1.5},
        {"op": "read", "path": "/x", "max": True},
        {"op": "write", "path": "/x"},
        {"op": "write", "path": "/x", "data_b64": "!!!"},
        {"op": "write_if_unchanged", "path": "/x", "data_b64": ""},
        {"op": "write_if_unchanged", "path": "/x", "data_b64": "", "expected_mtime": "1"},
        {"op": "exec", "command": "true", "args": "x"},
        {"op": "exec", "command": "true", "args": [1]},
        {"op": "list", "path": "/x", "include_hidden": "yes"},
        {"op": "job_start", "scope": "s", "job": "UPPER", "command": "true"},
        {"op": "job_start", "scope": "s", "job": "../x", "command": "true"},
        {"op": "job_read", "scope": "s", "job": ""},
        {"op": "job_kill", "scope": "s", "jobs": ["Bad"]},
        {"op": "job_remove", "scope": "s", "jobs": ["Bad"]},
    ],
)
def test_a_bad_request_is_invalid_request_and_sends_nothing(
    d: Driver, req: dict[str, object]
) -> None:
    # the endpoint is unreachable, so anything sent would be a `transport` error instead
    assert ask(d, id=0, **req).error["kind"] == "invalid_request"


def test_a_line_that_is_not_json_is_answered(d: Driver) -> None:
    assert answer(d.handle("not json")).error["kind"] == "invalid_request"


def test_unreachable_is_a_transport_error(d: Driver) -> None:
    assert ask(d, id=0, op="exec", command="true").error["kind"] == "transport"
    assert ask(d, id=0, op="capabilities").error["kind"] == "transport"


def run_driver(*args: str, stdin: str) -> list[Reply]:
    p = subprocess.run(
        [sys.executable, "-m", "conformance", *args], input=stdin, capture_output=True,
        text=True, timeout=60, env={"PYTHONPATH": PATH, "CONFORMANCE_URL": "http://127.0.0.1:1/"},
    )  # fmt: skip
    assert p.returncode == 0, p.stderr
    return [answer(line) for line in p.stdout.splitlines()]


@pytest.mark.parametrize(("flag", "name"), [("--sync", "python"), ("--async", "python-async")])
def test_the_process_speaks_json_lines_and_exits_when_stdin_closes(flag: str, name: str) -> None:
    out = run_driver(flag, stdin='{"id":1,"op":"hello"}\n\n{"id":2,"op":"nope"}\n')
    assert [o.id for o in out] == [1, 2]
    assert msgspec.json.decode(out[0].ok, type=Hello).driver == name
    assert out[1].error["kind"] == "unsupported"


@pytest.mark.parametrize("use_async", [False, True])
def test_the_driver_speaks_the_job_mark(
    execd_url: str, monkeypatch: pytest.MonkeyPatch, use_async: bool
) -> None:
    """DRIVER.md ``job_marks``: mark on start and list, ``attached`` on attach, ``running`` and
    ``mismatch`` on remove, the feature in ``hello``."""
    monkeypatch.setenv("CONFORMANCE_URL", execd_url)
    drv = Driver(use_async=use_async)
    # One loop for every request, as the driver process has: a client is for one event loop.
    runner = asyncio.Runner()

    def reply(**req: object) -> Reply:
        if use_async:
            return answer(runner.run(drv.ahandle(json.dumps(req))))
        return answer(drv.handle(json.dumps(req)))

    def call(**req: object) -> dict[str, object]:
        return reply(**req).read()

    hello = msgspec.json.decode(reply(id=0, op="hello").ok, type=Hello)
    assert "job_marks" in hello.features
    scope = "drvmark" + ("a" if use_async else "s")
    try:
        s = call(id=1, op="job_start", scope=scope, job="d-1", command="sh",
                 args=["-c", "printf hello"])  # fmt: skip
        mark, pgid = s["mark"], s["pgid"]
        assert isinstance(pgid, int) and pgid > 0 and mark
        att = call(id=2, op="job_attach", scope=scope, job="d-1", offset=3, mark=mark)
        assert att["attached"] == {"mark": mark, "from": 3}
        quiet = call(id=3, op="job_attach", scope=scope, job="d-1", output=False)
        assert quiet["output_b64"] == ""
        assert quiet["attached"] == {"mark": mark, "from": 5}
        gone = reply(id=4, op="job_attach", scope=scope, job="d-1", mark="00")
        assert gone.error["kind"] == "not_found"
        listed = msgspec.json.decode(reply(id=5, op="job_list", scope=scope).ok, type=Jobs)
        [j] = listed.jobs
        assert (j.mark, j.command, j.args, j.output_start, j.output_end) == (
            mark, "sh", ["-c", "printf hello"], 0, 5,
        )  # fmt: skip
        r = call(id=6, op="job_remove", scope=scope, jobs=["d-1", "nojob"], marks={"d-1": "00"})
        assert r == {"running": [], "mismatch": ["d-1"]}
        r = call(id=7, op="job_remove", scope=scope, jobs=["d-1"], marks={"d-1": mark})
        assert r == {"running": [], "mismatch": []}
    finally:
        reply(id=9, op="job_wipe", scope=scope)
        runner.close()
