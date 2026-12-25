"""The layer-1 ``job_*`` ops: each is the wire operation itself, or the core's loop over it."""

from __future__ import annotations

import re
import uuid
from typing import Literal

from beyond_execd import (
    ConflictError,
    InvalidRequestError,
    JobGoneError,
    JobKilled,
    PtySize,
    SignalName,
    SurvivorsError,
    _api,
)
from beyond_execd import _kernel as K
from beyond_execd._async import follow as async_follow
from beyond_execd._async.job import SIGNALS, beat
from beyond_execd._async.job import ask as async_ask
from beyond_execd._sync import follow as sync_follow
from beyond_execd._sync.job import ask

from . import requests as R
from .answers import Answer, b64
from .client import AsyncClient, Plan, SyncClient, plan

#: ``job_read``'s default window.
READ_MAX = 128 * 1024


_ID = re.compile(r"[0-9a-z_-]{1,64}")


def _checked(*ids: str) -> None:
    """A bad id is refused before anything is sent: a path or a log line must not carry it."""
    if not all(_ID.fullmatch(i) for i in ids):
        raise InvalidRequestError("a job id is 1 to 64 characters of [0-9a-z_-]")


def _grace(grace_ms: int | None) -> int:
    return K.KILL_GRACE_MS if grace_ms is None else grace_ms


def _survived(pids: list[int] | tuple[int, ...]) -> str:
    return f"pids {list(pids)} survived"


def wipe(line: bytes) -> Plan:
    r = R.decode(line, R.Wipe)
    op = _api.wipe_jobs(scope=r.scope, grace_ms=_grace(r.grace_ms))

    async def asynchronous(c: AsyncClient) -> _api.Survivors:
        return await c.transport.send(op)

    # Conformance wire: wipe survivors are detail strings (see DRIVER.md / TS driver).
    return plan(
        lambda c: c.transport.send(op),
        asynchronous,
        lambda s: {"survivors": [_survived(x.pids) for x in s.survivors]},
    )


def list_(line: bytes) -> Plan:
    op = _api.list_jobs(scope=R.decode(line, R.Scoped).scope)

    async def asynchronous(c: AsyncClient) -> _api.JobList:
        return await c.transport.send(op)

    return plan(lambda c: c.transport.send(op), asynchronous, _jobs)


def _size_of(p: _api.PtyState | None) -> Answer:
    if p is None or p.cols is None or p.rows is None:
        return {}
    return {"pty": {"cols": p.cols, "rows": p.rows, "open": p.open is not False}}


def _jobs(got: _api.JobList) -> Answer:
    return {
        "jobs": [
            {
                "id": j.id, "state": j.state, "code": j.code, "kept": j.kept, "num": j.num,
                "kind": j.kind, "seen": j.seen, "started": j.started, "ended": j.ended,
                "label": j.label, "mark": j.mark, "command": j.command, "args": j.args,
                "output_start": j.output_start, "output_end": j.output_end,
                **({} if j.signal is None else {"signal": j.signal}),
                **_size_of(j.pty),
            }
            for j in got.jobs
        ]
    }  # fmt: skip


def signal(line: bytes) -> Plan:
    r = R.decode(line, R.Signal)
    _checked(*(r.jobs or []))
    name: SignalName | None = next((n for n in SIGNALS if n == r.signal), None)
    if name is None:
        raise InvalidRequestError(f"no such signal {r.signal!r}")
    ops = [(i, _api.signal_job(i, _api.Signal(signal=name), scope=r.scope)) for i in r.jobs or []]

    def sync(c: SyncClient) -> list[str]:
        sent: list[str] = []
        for job, op in ops:
            try:
                ask(c.transport, job, op)
            except (JobGoneError, ConflictError):
                continue
            sent.append(job)
        return sent

    async def asynchronous(c: AsyncClient) -> list[str]:
        sent: list[str] = []
        for job, op in ops:
            try:
                await async_ask(c.transport, job, op)
            except (JobGoneError, ConflictError):
                continue
            sent.append(job)
        return sent

    return plan(sync, asynchronous, lambda sent: {"sent": sent})


def remove(line: bytes) -> Plan:
    """A running job is left and named; so is one whose mark is not the one ``marks`` names."""
    r = R.decode(line, R.Remove)
    _checked(*(r.jobs or []))
    ids, marks = r.jobs or [], r.marks or {}

    def skip(row: _api.Job) -> str | None:
        if marks.get(row.id, row.mark) != row.mark:
            return "mismatch"
        return None if row.state in ("ended", "lost") else "running"

    def sync(c: SyncClient) -> Answer:
        left: dict[str, list[str]] = {"running": [], "mismatch": []}
        for job in ids:
            try:
                row = ask(c.transport, job, _api.get_job(job, scope=r.scope))
                if why := skip(row):
                    left[why].append(job)
                    continue
                ask(c.transport, job, _api.delete_job(job, scope=r.scope, mark=row.mark))
            except JobGoneError:
                continue
        return dict(left)

    async def asynchronous(c: AsyncClient) -> Answer:
        left: dict[str, list[str]] = {"running": [], "mismatch": []}
        for job in ids:
            try:
                row = await async_ask(c.transport, job, _api.get_job(job, scope=r.scope))
                if why := skip(row):
                    left[why].append(job)
                    continue
                op = _api.delete_job(job, scope=r.scope, mark=row.mark)
                await async_ask(c.transport, job, op)
            except JobGoneError:
                continue
        return dict(left)

    return Plan(sync, asynchronous)


def kill(line: bytes) -> Plan:
    r = R.decode(line, R.Kill)
    _checked(*(r.jobs or []))
    ids, drop, grace = r.jobs or [], bool(r.remove), _grace(r.grace_ms)
    stop = _api.Stop(grace_ms=grace)

    def left(found: list[tuple[str, tuple[int, ...]]]) -> Answer:
        return {"survivors": [{"id": i, "detail": _survived(pids)} for i, pids in found]}

    def sync(c: SyncClient) -> Answer:
        found: list[tuple[str, tuple[int, ...]]] = []
        for job in ids:
            try:
                if drop:
                    op = _api.delete_job(job, scope=r.scope, grace_ms=grace)
                    ask(c.transport, job, op)
                else:
                    got = ask(c.transport, job, _api.stop_job(job, stop, scope=r.scope))
                    found += [(s.id, tuple(s.pids)) for s in got.survivors]
            except JobGoneError:
                continue
            except SurvivorsError as e:
                found += e.survivors
        return left(found)

    async def asynchronous(c: AsyncClient) -> Answer:
        found: list[tuple[str, tuple[int, ...]]] = []
        for job in ids:
            try:
                if drop:
                    op = _api.delete_job(job, scope=r.scope, grace_ms=grace)
                    await async_ask(c.transport, job, op)
                else:
                    stopping = _api.stop_job(job, stop, scope=r.scope)
                    got = await async_ask(c.transport, job, stopping)
                    found += [(s.id, tuple(s.pids)) for s in got.survivors]
            except JobGoneError:
                continue
            except SurvivorsError as e:
                found += e.survivors
        return left(found)

    return Plan(sync, asynchronous)


def _patched(line_job: str, scope: str, patch: _api.JobPatch, shape: Answer | None = None) -> Plan:
    op = _api.patch_job(line_job, patch, scope=scope)

    def sync(c: SyncClient) -> _api.Job:
        return ask(c.transport, line_job, op)

    async def asynchronous(c: AsyncClient) -> _api.Job:
        return await async_ask(c.transport, line_job, op)

    def answer(row: _api.Job) -> Answer:
        if shape is not None:
            return shape
        pty = row.pty
        return {} if pty is None else {"cols": pty.cols, "rows": pty.rows}

    return plan(sync, asynchronous, answer)


def resize(line: bytes) -> Plan:
    r = R.decode(line, R.Resize)
    _checked(r.job)
    return _patched(r.job, r.scope, _api.JobPatch(pty=_api.Pty(cols=r.cols, rows=r.rows)))


def keep(line: bytes) -> Plan:
    r = R.decode(line, R.Keep)
    _checked(r.job)
    patch = _api.JobPatch(kept=True, num=r.num, kind=r.kind, seen=r.seen)
    return _patched(r.job, r.scope, patch, {})


def seen(line: bytes) -> Plan:
    r = R.decode(line, R.Seen)
    _checked(r.job)
    return _patched(r.job, r.scope, _api.JobPatch(seen=r.offset or 0), {})


def _wrote(written: int | None, *, closed: bool, error: Exception | None) -> Answer:
    if error is not None:
        raise error
    return {"written": written, **({"closed": True} if closed else {})}


def write(line: bytes) -> Plan:
    r = R.decode(line, R.Write)
    _checked(r.job)
    eof = bool(r.eof)

    def sync(c: SyncClient) -> Answer:
        w = sync_follow.write_stdin(
            c.transport, r.scope, r.job, None, r.at, r.data_b64, eof=eof, limit=K.Limit(None)
        )
        return _wrote(w.written, closed=w.closed, error=w.error)

    async def asynchronous(c: AsyncClient) -> Answer:
        w = await async_follow.write_stdin(
            c.transport, r.scope, r.job, None, r.at, r.data_b64, eof=eof, limit=K.Limit(None)
        )
        return _wrote(w.written, closed=w.closed, error=w.error)

    return Plan(sync, asynchronous)


def start(line: bytes) -> Plan:
    r = R.decode(line, R.Start)
    argv = [r.command, *(r.args or [])]
    pty = None if r.pty is None else PtySize(r.pty.cols, r.pty.rows)
    stdin: Literal[True] | None = True if r.stdin_open else None
    echo: Answer = {} if pty is None else {"pty": {"cols": pty.cols, "rows": pty.rows}}

    def sync(c: SyncClient) -> Answer:
        job = c.sb.jobs.scope(r.scope).start(
            argv, id=r.job, cwd=r.cwd, label=r.label, env=r.env, stdin=stdin, pty=pty,
            idempotency_key=r.idempotency_key,
        )  # fmt: skip
        return {"pgid": job.pid, "mark": job.mark, **echo}

    async def asynchronous(c: AsyncClient) -> Answer:
        job = await c.sb.jobs.scope(r.scope).start(
            argv, id=r.job, cwd=r.cwd, label=r.label, env=r.env, stdin=stdin, pty=pty,
            idempotency_key=r.idempotency_key,
        )  # fmt: skip
        return {"pgid": job.pid, "mark": job.mark, **echo}

    return Plan(sync, asynchronous)


def start_held(line: bytes) -> Plan:
    """``job_start_held``: start held, learn the pgid from the first frame, optionally ``keep``, then
    drop the stream: a job nobody kept dies with it (wire ``hold: true``)."""
    r = R.decode(line, R.StartHeld)
    every = beat(r.heartbeat_seconds)
    size = None if r.pty is None else _api.Pty(cols=r.pty.cols, rows=r.pty.rows)
    echo: Answer = {} if size is None else {"pty": {"cols": size.cols, "rows": size.rows}}
    key = r.idempotency_key or uuid.uuid4().hex
    body = _api.JobStartRequest(
        id=r.job,
        command=r.command,
        args=r.args or [],
        cwd=r.cwd,
        env=r.env,
        label=r.label,
        stdin_open=True if r.stdin_open else None,
        pty=size,
        hold=True,
    )
    op = _api.start_job(body, scope=r.scope, idempotency_key=key, keepalive_ping_interval=every)
    keep_op = _api.patch_job(r.job, _api.JobPatch(kept=True), scope=r.scope)
    stdin = bool(r.stdin_open) or size is not None
    cols, rows = (0, 0) if r.pty is None else (r.pty.cols, r.pty.rows)

    def sync(c: SyncClient) -> Answer:
        launch = sync_follow.Launch(op, key, None, hold=True, stdin=stdin, cols=cols, rows=rows)
        frames = sync_follow.follow(
            c.transport, r.scope, r.job, launch, limit=K.Limit(None), heartbeat=every
        )
        try:
            for batch in frames:
                for event in batch:
                    if isinstance(event, sync_follow.Started):
                        if r.keep:
                            c.transport.send(keep_op)
                        return {"pgid": event.pid, "mark": event.mark, **echo}
        finally:
            frames.close()
        raise InvalidRequestError("the held start ended before `started`")

    async def asynchronous(c: AsyncClient) -> Answer:
        launch = async_follow.Launch(op, key, None, hold=True, stdin=stdin, cols=cols, rows=rows)
        frames = async_follow.follow(
            c.transport, r.scope, r.job, launch, limit=K.Limit(None), heartbeat=every
        )
        try:
            async for batch in frames:
                for event in batch:
                    if isinstance(event, async_follow.Started):
                        if r.keep:
                            await c.transport.send(keep_op)
                        return {"pgid": event.pid, "mark": event.mark, **echo}
        finally:
            await frames.aclose()
        raise InvalidRequestError("the held start ended before `started`")

    return Plan(sync, asynchronous)


def read(line: bytes) -> Plan:
    """``job_read``: the wire answers ``gone`` for a job that is not there, unless
    ``gone_as_error`` asks for the error, as a caller of the client gets it."""
    r = R.decode(line, R.Read)
    _checked(r.job)
    op = _api.read_job_output(
        r.job, scope=r.scope, offset=r.offset or 0, max_=READ_MAX if r.max is None else r.max
    )
    gone = _api.JobOutput(state="gone", code=None, offset=0, end=0, data=b"")

    def sync(c: SyncClient) -> _api.JobOutput:
        try:
            return ask(c.transport, r.job, op)
        except JobGoneError:
            if r.gone_as_error:
                raise
            return gone

    async def asynchronous(c: AsyncClient) -> _api.JobOutput:
        try:
            return await async_ask(c.transport, r.job, op)
        except JobGoneError:
            if r.gone_as_error:
                raise
            return gone

    return plan(sync, asynchronous, _read)


def _read(r: _api.JobOutput) -> Answer:
    return {
        "state": r.state, "code": r.code, "offset": r.offset, "end": r.end, "data_b64": b64(r.data),
        **({} if r.signal is None else {"signal": r.signal}),
        **({"stderr_ranges": r.stderr_ranges} if r.stderr_ranges else {}),
        **_size_of(r.pty),
    }  # fmt: skip


class _Attach:
    """What following a job to its end gave."""

    def __init__(self) -> None:
        self.first: Answer = {}
        self.out = bytearray()
        self.err = bytearray()
        self.gap = 0
        self.end: Answer = {}

    def take(self, events: list[sync_follow.Event] | list[async_follow.Event]) -> None:
        for e in events:
            if isinstance(e, (sync_follow.Attached, async_follow.Attached)):
                if not self.first:
                    self.first = {"attached": {"mark": e.mark, "from": e.offset}}
            elif isinstance(e, (sync_follow.Output, async_follow.Output)):
                self.out += e.data
                if e.stderr:
                    self.err += e.data
            elif isinstance(e, (sync_follow.Gap, async_follow.Gap)):
                self.gap += e.bytes
            elif isinstance(e, (sync_follow.Ended, async_follow.Ended)):
                # As ``exec_stream`` ends: ``signal`` in place of ``exit_code`` for a death by one.
                ended = e.end
                if isinstance(ended, JobKilled):
                    self.end = {"signal": ended.signal}
                else:
                    self.end = {"exit_code": getattr(ended, "exit_code", -1)}

    def answer(self) -> Answer:
        return {
            **self.first,
            **self.end,
            "output_b64": b64(bytes(self.out)),
            **({"stderr_b64": b64(bytes(self.err))} if self.err else {}),
            "gap": self.gap,
        }


def attach(line: bytes) -> Plan:
    r = R.decode(line, R.Attach)
    _checked(r.job)
    offset, output = r.offset or 0, r.output is not False
    every = beat(r.heartbeat_seconds)

    def sync(c: SyncClient) -> Answer:
        got = _Attach()
        what = sync_follow.Attach(r.mark or "", offset, output=output)
        for batch in sync_follow.follow(
            c.transport, r.scope, r.job, what, limit=K.Limit(None), heartbeat=every
        ):
            got.take(batch)
        return got.answer()

    async def asynchronous(c: AsyncClient) -> Answer:
        got = _Attach()
        what = async_follow.Attach(r.mark or "", offset, output=output)
        async for batch in async_follow.follow(
            c.transport, r.scope, r.job, what, limit=K.Limit(None), heartbeat=every
        ):
            got.take(batch)
        return got.answer()

    return Plan(sync, asynchronous)
