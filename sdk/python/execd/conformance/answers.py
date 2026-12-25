"""The shapes of answers more than one op gives. msgspec writes ``bytes`` as base64."""

from __future__ import annotations

import base64

from beyond_execd import JobEnd, JobExited, JobInfo, JobKilled, PtyInfo

Answer = dict[str, object]


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


#: The sandbox is Linux whatever the driver runs on.
_SIGNALS = {
    1: "SIGHUP", 2: "SIGINT", 3: "SIGQUIT", 4: "SIGILL", 5: "SIGTRAP", 6: "SIGABRT", 7: "SIGBUS",
    8: "SIGFPE", 9: "SIGKILL", 10: "SIGUSR1", 11: "SIGSEGV", 12: "SIGUSR2", 13: "SIGPIPE",
    14: "SIGALRM", 15: "SIGTERM", 24: "SIGXCPU", 25: "SIGXFSZ", 31: "SIGSYS",
}  # fmt: skip


def end(e: JobEnd) -> Answer:
    # The protocol's end (DRIVER.md) is the wire's: a lost job's status is -1.
    at = None if e.ended_at is None else e.ended_at.timestamp()
    if isinstance(e, JobExited):
        return {"exit_code": e.exit_code, "signal": None, "status": e.exit_code, "ended_at": at}
    if isinstance(e, JobKilled):
        name = _SIGNALS.get(e.signal, f"SIG{e.signal}")
        return {"exit_code": None, "signal": name, "status": 128 + e.signal, "ended_at": at}
    return {"exit_code": -1, "signal": None, "status": -1, "ended_at": at}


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
