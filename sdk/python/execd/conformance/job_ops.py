"""The layer-1 ``job_*`` ops."""

from __future__ import annotations

from beyond_execd._errors_old import JobGoneError, ProtocolError
from beyond_execd._jobs import KILL_GRACE_MS, READ_MAX
from beyond_execd._models_old import (
    Attached,
    JobInfoWire,
    JobRead,
    JobRemoved,
    JobStart,
    JobStarted,
    Pty,
    StdinWritten,
    Survivor,
)

from . import requests as R
from .answers import Answer, pty_state
from .client import AsyncClient, Plan, SyncClient, plan


def wipe(line: bytes) -> Plan:
    r = R.decode(line, R.Wipe)
    grace = KILL_GRACE_MS if r.grace_ms is None else r.grace_ms
    # Conformance wire: wipe survivors are detail strings (see DRIVER.md / TS driver).
    return plan(
        lambda c: c.calls.wipe(r.scope, grace_ms=grace),
        lambda c: c.calls.wipe(r.scope, grace_ms=grace),
        lambda ss: {"survivors": [s.detail for s in ss]},
    )


def list_(line: bytes) -> Plan:
    r = R.decode(line, R.Scoped)
    return plan(lambda c: c.calls.list(r.scope), lambda c: c.calls.list(r.scope), _jobs)


def _jobs(jobs: list[JobInfoWire]) -> Answer:
    return {
        "jobs": [
            {
                "id": j.id, "state": j.state, "code": j.code, "kept": j.kept, "num": j.num,
                "kind": j.kind, "seen": j.seen, "started": j.started, "ended": j.ended,
                "label": j.label, "mark": j.mark, "command": j.command, "args": list(j.args),
                "output_start": j.output_start, "output_end": j.output_end,
                **({} if j.signal is None else {"signal": j.signal}),
                **pty_state(j.pty),
            }
            for j in jobs
        ]
    }  # fmt: skip


def signal(line: bytes) -> Plan:
    r = R.decode(line, R.Signal)
    ids = r.jobs or []
    return plan(
        lambda c: c.calls.signal(r.scope, ids, r.signal),
        lambda c: c.calls.signal(r.scope, ids, r.signal),
        lambda sent: {"sent": sent},
    )


def remove(line: bytes) -> Plan:
    r = R.decode(line, R.Remove)
    ids = r.jobs or []
    return plan(
        lambda c: c.calls.remove(r.scope, ids, marks=r.marks),
        lambda c: c.calls.remove(r.scope, ids, marks=r.marks),
        _removed,
    )


def _removed(r: JobRemoved) -> Answer:
    return {"running": list(r.running), "mismatch": list(r.mismatch)}


def kill(line: bytes) -> Plan:
    r = R.decode(line, R.Kill)
    ids, drop = r.jobs or [], bool(r.remove)
    grace = KILL_GRACE_MS if r.grace_ms is None else r.grace_ms
    return plan(
        lambda c: c.calls.kill(r.scope, ids, remove=drop, grace_ms=grace),
        lambda c: c.calls.kill(r.scope, ids, remove=drop, grace_ms=grace),
        _survivors,
    )


def _survivors(survivors: list[Survivor]) -> Answer:
    return {"survivors": [{"id": s.id, "detail": s.detail} for s in survivors]}


def resize(line: bytes) -> Plan:
    r = R.decode(line, R.Resize)
    return plan(
        lambda c: c.calls.resize(r.scope, r.job, r.cols, r.rows),
        lambda c: c.calls.resize(r.scope, r.job, r.cols, r.rows),
        lambda p: {"cols": p.cols, "rows": p.rows},
    )


def write(line: bytes) -> Plan:
    r = R.decode(line, R.Write)
    eof = bool(r.eof)
    return plan(
        lambda c: c.calls.write_stdin(r.scope, r.job, r.at, r.data_b64, eof),
        lambda c: c.calls.write_stdin(r.scope, r.job, r.at, r.data_b64, eof),
        _written,
    )


def _written(w: StdinWritten) -> Answer:
    return {"written": w.written, **({"closed": True} if w.closed else {})}


def keep(line: bytes) -> Plan:
    r = R.decode(line, R.Keep)
    return plan(
        lambda c: c.calls.keep(r.scope, r.job, num=r.num, kind=r.kind, seen=r.seen),
        lambda c: c.calls.keep(r.scope, r.job, num=r.num, kind=r.kind, seen=r.seen),
        lambda _: {},
    )


def seen(line: bytes) -> Plan:
    r = R.decode(line, R.Seen)
    at = r.offset or 0
    return plan(
        lambda c: c.calls.seen(r.scope, r.job, at),
        lambda c: c.calls.seen(r.scope, r.job, at),
        lambda _: {},
    )


def _size(pty: R.PtySize | None) -> Pty | None:
    """``pty``: ``{cols, rows}`` or nothing. The client checks the range."""
    return None if pty is None else Pty(pty.cols, pty.rows)


def _started(st: JobStart, pty: Pty | None) -> Answer:
    # The client refused (`not_offered`) an endpoint that did not echo `pty`, so a start that came
    # back echoed it.
    echo: Answer = {} if pty is None else {"pty": {"cols": pty.cols, "rows": pty.rows}}
    return {"pgid": st.pgid, "mark": st.mark, **echo}


def start(line: bytes) -> Plan:
    r = R.decode(line, R.Start)
    args, label, stdin_open, pty = r.args or [], r.label or "", bool(r.stdin_open), _size(r.pty)
    return plan(
        lambda c: c.calls.start(
            r.scope, r.job, r.command, args, cwd=r.cwd, label=label, env=r.env,
            stdin_open=stdin_open, pty=pty, idempotency_key=r.idempotency_key,
        ),
        lambda c: c.calls.start(
            r.scope, r.job, r.command, args, cwd=r.cwd, label=label, env=r.env,
            stdin_open=stdin_open, pty=pty, idempotency_key=r.idempotency_key,
        ),
        lambda st: _started(st, pty),
    )  # fmt: skip


def start_held(line: bytes) -> Plan:
    """``job_start_held``: start held, learn the pgid from the first frame, optionally ``keep``, then
    drop the stream: a job nobody kept dies with it (wire ``hold: true``)."""
    r = R.decode(line, R.StartHeld)
    args, label, stdin_open, pty = r.args or [], r.label or "", bool(r.stdin_open), _size(r.pty)

    def sync(c: SyncClient) -> Answer:
        stream = c.calls.start_held(
            r.scope, r.job, r.command, args, cwd=r.cwd, label=label, env=r.env,
            stdin_open=stdin_open, heartbeat_seconds=r.heartbeat_seconds, pty=pty,
            idempotency_key=r.idempotency_key,
        )  # fmt: skip
        try:
            for f in stream:
                if isinstance(f, JobStarted):
                    if r.keep:
                        c.calls.keep(r.scope, r.job)
                    return _started(JobStart(f.pgid, f.mark), pty)
        finally:
            stream.close()
        raise ProtocolError("the held start ended before `started`")

    async def asynchronous(c: AsyncClient) -> Answer:
        stream = c.calls.start_held(
            r.scope, r.job, r.command, args, cwd=r.cwd, label=label, env=r.env,
            stdin_open=stdin_open, heartbeat_seconds=r.heartbeat_seconds, pty=pty,
            idempotency_key=r.idempotency_key,
        )  # fmt: skip
        try:
            async for f in stream:
                if isinstance(f, JobStarted):
                    if r.keep:
                        await c.calls.keep(r.scope, r.job)
                    return _started(JobStart(f.pgid, f.mark), pty)
        finally:
            await stream.aclose()
        raise ProtocolError("the held start ended before `started`")

    return Plan(sync, asynchronous)


_GONE = JobRead("gone", None, 0, 0, b"")


def read(line: bytes) -> Plan:
    """``job_read``: the wire answers ``gone`` for a job that is not there; the client says
    ``JobGoneError``. ``gone_as_error`` asks for the error, as a caller of the client gets it."""
    r = R.decode(line, R.Read)
    offset, limit = r.offset or 0, READ_MAX if r.max is None else r.max

    def sync(c: SyncClient) -> JobRead:
        try:
            return c.calls.read(r.scope, r.job, offset, limit)
        except JobGoneError:
            if r.gone_as_error:
                raise
            return _GONE

    async def asynchronous(c: AsyncClient) -> JobRead:
        try:
            return await c.calls.read(r.scope, r.job, offset, limit)
        except JobGoneError:
            if r.gone_as_error:
                raise
            return _GONE

    return plan(sync, asynchronous, _read)


def _read(r: JobRead) -> Answer:
    return {
        "state": r.state, "code": r.code, "offset": r.offset, "end": r.end, "data_b64": r.data,
        **({} if r.signal is None else {"signal": r.signal}),
        **({"stderr_ranges": [list(p) for p in r.stderr_ranges]} if r.stderr_ranges else {}),
        **pty_state(r.pty),
    }  # fmt: skip


def attach(line: bytes) -> Plan:
    r = R.decode(line, R.Attach)
    offset, output = r.offset or 0, r.output is not False
    return plan(
        lambda c: c.calls.collect(
            r.scope, r.job, offset, mark=r.mark, output=output,
            heartbeat_seconds=r.heartbeat_seconds,
        ),
        lambda c: c.calls.collect(
            r.scope, r.job, offset, mark=r.mark, output=output,
            heartbeat_seconds=r.heartbeat_seconds,
        ),
        _attached,
    )  # fmt: skip


def _attached(a: Attached) -> Answer:
    # As ``exec_stream`` ends: ``signal`` in place of ``exit_code`` for a death by signal.
    first: Answer = (
        {"attached": {"mark": a.attached.mark, "from": a.attached.from_offset}}
        if a.attached
        else {}
    )
    return {
        **first,
        **({"exit_code": a.exit_code} if a.signal is None else {"signal": a.signal}),
        "output_b64": a.output,
        **({"stderr_b64": a.stderr} if a.stderr else {}),
        "gap": a.gap,
    }
