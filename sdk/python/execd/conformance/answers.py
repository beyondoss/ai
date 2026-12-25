"""The shapes of answers more than one op gives. msgspec writes ``bytes`` as base64."""

from __future__ import annotations

import base64

from beyond_execd._models_old import JobEnd, JobInfo, JobLost, PtyInfo

Answer = dict[str, object]


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def end(e: JobEnd) -> Answer:
    # The protocol's end (DRIVER.md) is the wire's: a lost job's status is -1.
    lost = isinstance(e, JobLost)
    return {
        "exit_code": -1 if lost else e.exit_code,
        "signal": e.signal,
        "status": -1 if lost else e.status,
        "ended_at": None if e.ended_at is None else e.ended_at.timestamp(),
    }


def info(j: JobInfo) -> Answer:
    return {
        "id": j.id, "state": j.state, "mark": j.mark, "command": j.command, "args": list(j.args),
        "label": j.label, "pty": None if j.pty is None else {"cols": j.pty.cols, "rows": j.pty.rows},
        "end": None if j.end is None else end(j.end), "kept": j.kept, "num": j.num,
        "kind": j.kind, "seen": j.seen, "output_start": j.output_start, "output_end": j.output_end,
        "started_at": j.started_at.timestamp(),
        "ended_at": None if j.ended_at is None else j.ended_at.timestamp(),
    }  # fmt: skip


def pty_state(p: PtyInfo | None) -> Answer:
    return {} if p is None else {"pty": {"cols": p.cols, "rows": p.rows, "open": p.open}}
