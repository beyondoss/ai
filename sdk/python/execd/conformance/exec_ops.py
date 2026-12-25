"""``exec`` and ``exec_stream``."""

from __future__ import annotations

from beyond_execd import ExecResult, Exit, Frame, Killed, Stderr, Stdout, TimedOut

from . import requests as R
from .answers import Answer
from .client import AsyncClient, Plan, SyncClient, plan


def exec_(line: bytes) -> Plan:
    r = R.decode(line, R.Exec)
    argv, env = [r.command, *(r.args or [])], r.env or None
    timeout = None if r.timeout_ms is None else r.timeout_ms / 1000
    return plan(
        lambda c: c.new.exec(argv, cwd=r.cwd, timeout=timeout, stdin=r.stdin_b64, env=env),
        lambda c: c.new.exec(argv, cwd=r.cwd, timeout=timeout, stdin=r.stdin_b64, env=env),
        _result,
    )


def _result(r: ExecResult) -> Answer:
    return {"exit_code": r.exit_code, "stdout_b64": r.stdout, "stderr_b64": r.stderr}


class _Collected:
    def __init__(self) -> None:
        self.out = bytearray()
        self.err = bytearray()
        self.final: Answer = {}

    def take(self, frame: Frame) -> None:
        if isinstance(frame, Stdout):
            self.out += frame.data
        elif isinstance(frame, Stderr):
            self.err += frame.data
        elif isinstance(frame, Exit):
            self.final["exit_code"] = frame.code
        elif isinstance(frame, Killed):
            self.final["signal"] = frame.signal
        elif isinstance(frame, TimedOut):
            self.final["timed_out"] = True

    def answer(self) -> Answer:
        return {"stdout_b64": bytes(self.out), "stderr_b64": bytes(self.err), **self.final}


def exec_stream(line: bytes) -> Plan:
    r = R.decode(line, R.ExecStream)
    argv = [r.command, *(r.args or [])]
    timeout = None if r.timeout_ms is None else r.timeout_ms / 1000

    def sync(c: SyncClient) -> Answer:
        got = _Collected()
        with c.new.stream(argv, cwd=r.cwd, timeout=timeout) as frames:
            for f in frames:
                got.take(f)
        return got.answer()

    async def asynchronous(c: AsyncClient) -> Answer:
        got = _Collected()
        async with c.new.stream(argv, cwd=r.cwd, timeout=timeout) as frames:
            async for f in frames:
                got.take(f)
        return got.answer()

    return Plan(sync, asynchronous)
