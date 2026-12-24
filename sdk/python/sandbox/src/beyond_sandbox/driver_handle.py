"""The conformance driver's handle ops (sdk/conformance/DRIVER.md, "Job handles"): each is a call of the public
:class:`~beyond_sandbox.Job` surface. The driver keeps the handles a scenario names (``h``) for the life of its
process. One class per client: :class:`Handles` over the sync API, :class:`AsyncHandles` over the async one."""

from __future__ import annotations

import base64
from typing import Any

from .errors import InvalidRequestError
from .jobs import AsyncJob, AsyncPtyJob, Job, PtyJob
from .models import Collected, JobEnd, JobInfo, JobLost, Notify, Pty

Result = dict[str, Any]

HANDLE_OPS = [
    "handle_start", "handle_get", "handle_resume", "handle_output", "handle_collect",
    "handle_wait", "handle_info", "handle_kill", "handle_signal", "handle_remove", "handle_keep",
    "handle_mark_seen", "handle_stdin_write", "handle_stdin_end", "handle_stdin_position",
    "handle_resize", "handles_list", "handles_remove_ended", "handles_wipe",
]  # fmt: skip


def _str(req: dict[str, Any], key: str) -> str:
    v = req.get(key)
    if not isinstance(v, str):
        raise InvalidRequestError(f"`{key}` must be a string")
    return v


def _opt_str(req: dict[str, Any], key: str) -> str | None:
    v = req.get(key)
    if v is None or isinstance(v, str):
        return v
    raise InvalidRequestError(f"`{key}` must be a string")


def _int(req: dict[str, Any], key: str) -> int:
    v = req.get(key)
    if isinstance(v, bool) or not isinstance(v, int):
        raise InvalidRequestError(f"`{key}` must be a number")
    return v


def _opt_int(req: dict[str, Any], key: str) -> int | None:
    return None if req.get(key) is None else _int(req, key)


def _flag(req: dict[str, Any], key: str) -> bool:
    v = req.get(key)
    if v is None:
        return False
    if not isinstance(v, bool):
        raise InvalidRequestError(f"`{key}` must be true or false")
    return v


def _bytes(req: dict[str, Any], key: str) -> bytes:
    try:
        return base64.b64decode(_str(req, key), validate=True)
    except ValueError as e:
        raise InvalidRequestError(f"`{key}` is not base64: {e}") from None


def _b64(b: bytes) -> str:
    return base64.b64encode(b).decode("ascii")


def _end(e: JobEnd) -> Result:
    # The protocol's end (DRIVER.md) is the wire's: a lost job's status is -1.
    lost = isinstance(e, JobLost)
    return {
        "exit_code": -1 if lost else e.exit_code,
        "signal": e.signal,
        "status": -1 if lost else e.status,
        "ended_at": None if e.ended_at is None else e.ended_at.timestamp(),
    }


def _info(j: JobInfo) -> Result:
    return {
        "id": j.id, "state": j.state, "mark": j.mark, "command": j.command, "args": list(j.args),
        "label": j.label, "pty": None if j.pty is None else {"cols": j.pty.cols, "rows": j.pty.rows},
        "end": None if j.end is None else _end(j.end), "kept": j.kept, "num": j.num,
        "kind": j.kind, "seen": j.seen, "output_start": j.output_start, "output_end": j.output_end,
        "started_at": j.started_at.timestamp(),
        "ended_at": None if j.ended_at is None else j.ended_at.timestamp(),
    }  # fmt: skip


def _collected(c: Collected, cursor: str) -> Result:
    return {
        "end": _end(c.end), "output_b64": _b64(c.output), "stdout_b64": _b64(c.stdout),
        "stderr_b64": _b64(c.stderr), "dropped": c.dropped, "cursor": cursor,
    }  # fmt: skip


def _pty(req: dict[str, Any]) -> Pty | None:
    v = req.get("pty")
    if v is None:
        return None
    if not isinstance(v, dict):
        raise InvalidRequestError("`pty` must be an object")
    cols, rows = v.get("cols"), v.get("rows")
    if isinstance(cols, bool) or isinstance(rows, bool):
        raise InvalidRequestError("`pty` needs numeric `cols` and `rows`")
    if not isinstance(cols, int) or not isinstance(rows, int):
        raise InvalidRequestError("`pty` needs numeric `cols` and `rows`")
    return Pty(cols, rows)


def _start_kw(req: dict[str, Any]) -> dict[str, Any]:
    kw: dict[str, Any] = {}
    for key, name in (("job", "id"), ("cwd", "cwd"), ("label", "label"),
                      ("idempotency_key", "idempotency_key")):  # fmt: skip
        v = _opt_str(req, key)
        if v is not None:
            kw[name] = v
    env = req.get("env")
    if env is not None:
        if not isinstance(env, dict) or not all(isinstance(x, str) for x in env.values()):
            raise InvalidRequestError("`env` must be an object of strings")
        kw["env"] = dict(env)
    if _flag(req, "stdin"):
        kw["stdin"] = True
    if _flag(req, "hold"):
        kw["hold"] = True
    return kw


def _notify(req: dict[str, Any]) -> Notify | None:
    v = req.get("notify")
    if v is None:
        return None
    if (
        not isinstance(v, dict)
        or not isinstance(v.get("url"), str)
        or not isinstance(v.get("token"), str)
    ):
        raise InvalidRequestError("`notify` must be an object with a string `url` and `token`")
    return Notify(v["url"], v["token"])


class _Output:
    """What `handle_output` collects: the bytes or text, how many chunks, the loss, the offsets."""

    def __init__(self, text: bool, stop_after: int | None) -> None:
        self.text = text
        self.stop_after = stop_after
        self.out = bytearray()
        self.err = bytearray()
        self.texts: list[str] = []
        self.total = 0
        self.chunks = 0
        self.dropped = 0
        self.first: int | None = None
        self.last_end = 0
        self.streams: set[str] = set()

    def take(self, c: Any) -> bool:
        """Take a chunk; True when the iteration should stop."""
        self.chunks += 1
        self.streams.add(c.stream)
        self.dropped += c.dropped
        if self.first is None:
            self.first = c.offset
        self.last_end = c.end
        if isinstance(c.data, str):
            self.texts.append(c.data)
        elif c.stream == "stderr":
            self.err += c.data
        else:
            self.out += c.data
        self.total += c.end - c.offset
        return self.stop_after is not None and self.total >= self.stop_after

    def done(self) -> bool:
        return self.stop_after is None or self.total < self.stop_after

    def result(self, cursor: str, end: JobEnd | None) -> Result:
        body: Result = (
            {"text": "".join(self.texts)}
            if self.text
            else {"output_b64": _b64(bytes(self.out)), "stderr_b64": _b64(bytes(self.err))}
        )
        return {
            **body,
            "chunks": self.chunks,
            "streams": sorted(self.streams),
            "dropped": self.dropped,
            "first_offset": self.first,
            "end_offset": self.last_end,
            "cursor": cursor,
            **({} if end is None else {"end": _end(end)}),
        }


def _output_args(req: dict[str, Any]) -> tuple[dict[str, Any], _Output]:
    gaps = _opt_str(req, "gaps")
    if gaps not in (None, "report", "error"):
        raise InvalidRequestError("`gaps` must be report or error")
    kw: dict[str, Any] = {"text": _flag(req, "text")}
    if gaps is not None:
        kw["gaps"] = gaps
    if req.get("from") == "seen":
        kw["offset"] = "seen"
    elif _opt_int(req, "from") is not None:
        kw["offset"] = _int(req, "from")
    stop = _opt_int(req, "stop_after_bytes")
    return kw, _Output(kw["text"], stop)


class Handles:
    """The handle ops over the sync client."""

    def __init__(self) -> None:
        self._open: dict[str, Job] = {}

    def _job(self, req: dict[str, Any]) -> Job:
        h = _str(req, "h")
        if h not in self._open:
            raise InvalidRequestError(f"no handle named {h!r}")
        return self._open[h]

    def _keep(self, req: dict[str, Any], j: Job) -> Job:
        self._open[_str(req, "h")] = j
        return j

    def run(self, op: str, req: dict[str, Any], sb: Any) -> Result:
        jobs = sb.jobs.scope(_str(req, "scope"))
        if op == "handle_start":
            pty = _pty(req)
            args = req.get("args") or []
            kw = _start_kw(req)
            j = (
                jobs.start(_str(req, "command"), args, pty=pty, **kw)
                if pty is not None
                else jobs.start(_str(req, "command"), args, **kw)
            )
            self._keep(req, j)
            return {
                "id": j.id, "pid": j.pid, "mark": j.mark, "cursor": j.cursor,
                **({"pty": {"cols": pty.cols, "rows": pty.rows}} if isinstance(j, PtyJob) and pty else {}),
            }  # fmt: skip
        if op in ("handle_get", "handle_resume"):
            j = self._keep(
                req,
                jobs.get(_str(req, "job"))
                if op == "handle_get"
                else jobs.resume(_str(req, "cursor")),
            )
            return {"id": j.id, "mark": j.mark, "cursor": j.cursor}
        if op == "handles_list":
            return {"jobs": [_info(i) for i in jobs.list()]}
        if op == "handles_remove_ended":
            return {"removed": jobs.remove_ended()}
        if op == "handles_wipe":
            grace = _opt_int(req, "grace_ms")
            s = jobs.wipe() if grace is None else jobs.wipe(grace_ms=grace)
            return {"survivors": [x.detail for x in s]}
        j = self._job(req)
        if op == "handle_output":
            kw, acc = _output_args(req)
            it = j.output(**kw)
            try:
                for c in it:
                    if acc.take(c):
                        break
            finally:
                it.close()
            return acc.result(j.cursor, j.wait() if acc.done() else None)
        if op == "handle_collect":
            frm = _opt_int(req, "from")
            got = j.collect(offset=frm, remove=_flag(req, "remove"))
            return _collected(got, j.cursor)
        if op == "handle_wait":
            t = _opt_int(req, "timeout_ms")
            return _end(j.wait(None if t is None else t / 1000, remove=_flag(req, "remove")))
        if op == "handle_info":
            return _info(j.info())
        if op == "handle_kill":
            grace = _opt_int(req, "grace_ms")
            kw2: dict[str, Any] = {} if grace is None else {"grace_ms": grace}
            s = j.kill(remove=_flag(req, "remove"), **kw2)
            return {"survivors": [{"id": x.id, "detail": x.detail} for x in s]}
        if op == "handle_signal":
            return {"sent": j.send_signal(_str(req, "name"))}  # type: ignore[arg-type]
        if op == "handle_remove":
            j.remove()
            return {}
        if op == "handle_keep":
            j.keep(
                num=_opt_int(req, "num"),
                kind=_opt_str(req, "kind"),
                seen=_opt_int(req, "seen"),
                notify=_notify(req),
            )
            return {}
        if op == "handle_mark_seen":
            j.mark_seen(_int(req, "offset"))
            return {}
        if op == "handle_stdin_write":
            at = _opt_int(req, "at")
            if at is not None:
                w = j.stdin.write_at(at, _bytes(req, "data_b64"), eof=_flag(req, "eof"))
                return {"written": w.written, "closed": w.closed}
            j.stdin.write(_bytes(req, "data_b64"))
            return {"written": j.stdin.position()}
        if op == "handle_stdin_end":
            j.stdin.close()
            return {}
        if op == "handle_stdin_position":
            return {"written": j.stdin.position()}
        if op == "handle_resize":
            if not isinstance(j, PtyJob):
                raise InvalidRequestError("the handle is not a terminal job")
            j.resize(_int(req, "cols"), _int(req, "rows"))
            return {}
        raise InvalidRequestError(f"no such op {op!r}")


class AsyncHandles:
    """The handle ops over the asyncio client."""

    def __init__(self) -> None:
        self._open: dict[str, AsyncJob] = {}

    def _job(self, req: dict[str, Any]) -> AsyncJob:
        h = _str(req, "h")
        if h not in self._open:
            raise InvalidRequestError(f"no handle named {h!r}")
        return self._open[h]

    def _keep(self, req: dict[str, Any], j: AsyncJob) -> AsyncJob:
        self._open[_str(req, "h")] = j
        return j

    async def run(self, op: str, req: dict[str, Any], sb: Any) -> Result:
        jobs = sb.jobs.scope(_str(req, "scope"))
        if op == "handle_start":
            pty = _pty(req)
            args = req.get("args") or []
            kw = _start_kw(req)
            j = (
                await jobs.start(_str(req, "command"), args, pty=pty, **kw)
                if pty is not None
                else await jobs.start(_str(req, "command"), args, **kw)
            )
            self._keep(req, j)
            return {
                "id": j.id, "pid": j.pid, "mark": j.mark, "cursor": j.cursor,
                **({"pty": {"cols": pty.cols, "rows": pty.rows}} if isinstance(j, AsyncPtyJob) and pty else {}),
            }  # fmt: skip
        if op in ("handle_get", "handle_resume"):
            j = self._keep(
                req,
                await jobs.get(_str(req, "job"))
                if op == "handle_get"
                else await jobs.resume(_str(req, "cursor")),
            )
            return {"id": j.id, "mark": j.mark, "cursor": j.cursor}
        if op == "handles_list":
            return {"jobs": [_info(i) for i in await jobs.list()]}
        if op == "handles_remove_ended":
            return {"removed": await jobs.remove_ended()}
        if op == "handles_wipe":
            grace = _opt_int(req, "grace_ms")
            s = await jobs.wipe() if grace is None else await jobs.wipe(grace_ms=grace)
            return {"survivors": [x.detail for x in s]}
        j = self._job(req)
        if op == "handle_output":
            kw, acc = _output_args(req)
            it = j.output(**kw)
            try:
                async for c in it:
                    if acc.take(c):
                        break
            finally:
                await it.aclose()  # type: ignore[attr-defined]
            return acc.result(j.cursor, await j.wait() if acc.done() else None)
        if op == "handle_collect":
            frm = _opt_int(req, "from")
            got = await j.collect(offset=frm, remove=_flag(req, "remove"))
            return _collected(got, j.cursor)
        if op == "handle_wait":
            t = _opt_int(req, "timeout_ms")
            return _end(await j.wait(None if t is None else t / 1000, remove=_flag(req, "remove")))
        if op == "handle_info":
            return _info(await j.info())
        if op == "handle_kill":
            grace = _opt_int(req, "grace_ms")
            kw2: dict[str, Any] = {} if grace is None else {"grace_ms": grace}
            s = await j.kill(remove=_flag(req, "remove"), **kw2)
            return {"survivors": [{"id": x.id, "detail": x.detail} for x in s]}
        if op == "handle_signal":
            return {"sent": await j.send_signal(_str(req, "name"))}  # type: ignore[arg-type]
        if op == "handle_remove":
            await j.remove()
            return {}
        if op == "handle_keep":
            await j.keep(
                num=_opt_int(req, "num"),
                kind=_opt_str(req, "kind"),
                seen=_opt_int(req, "seen"),
                notify=_notify(req),
            )
            return {}
        if op == "handle_mark_seen":
            await j.mark_seen(_int(req, "offset"))
            return {}
        if op == "handle_stdin_write":
            at = _opt_int(req, "at")
            if at is not None:
                w = await j.stdin.write_at(at, _bytes(req, "data_b64"), eof=_flag(req, "eof"))
                return {"written": w.written, "closed": w.closed}
            await j.stdin.write(_bytes(req, "data_b64"))
            return {"written": await j.stdin.position()}
        if op == "handle_stdin_end":
            await j.stdin.close()
            return {}
        if op == "handle_stdin_position":
            return {"written": await j.stdin.position()}
        if op == "handle_resize":
            if not isinstance(j, AsyncPtyJob):
                raise InvalidRequestError("the handle is not a terminal job")
            await j.resize(_int(req, "cols"), _int(req, "rows"))
            return {}
        raise InvalidRequestError(f"no such op {op!r}")
