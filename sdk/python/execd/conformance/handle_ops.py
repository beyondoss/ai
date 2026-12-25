"""The handle ops (DRIVER.md, "Job handles"): each is a call of the public
:class:`~beyond_execd.Job` surface. The driver keeps the handles a scenario names (``h``) for the
life of its process. One class per client: :class:`Handles` over the sync API,
:class:`AsyncHandles` over the async one."""

from __future__ import annotations

from typing import Generic, TypeVar

from beyond_execd._errors_old import InvalidRequestError
from beyond_execd._jobs import KILL_GRACE_MS
from beyond_execd._models_old import Chunk, Collected, JobEnd, Notify, Pty
from beyond_execd.jobs import AsyncJob, AsyncPtyJob, Job, PtyJob
from beyond_execd.sandbox import AsyncSandbox, Sandbox

from . import requests as R
from .answers import Answer, b64, end, info

HANDLE_OPS = [
    "handle_start", "handle_get", "handle_resume", "handle_output", "handle_collect",
    "handle_wait", "handle_info", "handle_kill", "handle_signal", "handle_remove", "handle_keep",
    "handle_mark_seen", "handle_stdin_write", "handle_stdin_end", "handle_stdin_position",
    "handle_resize", "handles_list", "handles_remove_ended", "handles_wipe",
]  # fmt: skip


def _collected(c: Collected, cursor: str) -> Answer:
    return {
        "end": end(c.end), "output_b64": c.output, "stdout_b64": c.stdout, "stderr_b64": c.stderr,
        "dropped": c.dropped, "cursor": cursor,
    }  # fmt: skip


def _pty(size: R.PtySize | None) -> Pty | None:
    return None if size is None else Pty(size.cols, size.rows)


def _notify(to: R.NotifyTo | None) -> Notify | None:
    return None if to is None else Notify(to.url, to.token)


def _started(j: Job | AsyncJob, pty: Pty | None) -> Answer:
    echo: Answer = (
        {"pty": {"cols": pty.cols, "rows": pty.rows}}
        if isinstance(j, (PtyJob, AsyncPtyJob)) and pty
        else {}
    )
    return {"id": j.id, "pid": j.pid, "mark": j.mark, "cursor": j.cursor, **echo}


class _Output:
    """What `handle_output` collects: the bytes or text, how many chunks, the loss, the offsets."""

    def __init__(self, r: R.HandleOutput) -> None:
        self.text = bool(r.text)
        self.stop_after = r.stop_after_bytes
        self.out = bytearray()
        self.err = bytearray()
        self.texts: list[str] = []
        self.total = 0
        self.chunks = 0
        self.dropped = 0
        self.first: int | None = None
        self.last_end = 0
        self.streams: set[str] = set()

    def take(self, c: Chunk) -> bool:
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

    def result(self, cursor: str, ended: JobEnd | None) -> Answer:
        body: Answer = (
            {"text": "".join(self.texts)}
            if self.text
            else {"output_b64": b64(bytes(self.out)), "stderr_b64": b64(bytes(self.err))}
        )
        return {
            **body,
            "chunks": self.chunks,
            "streams": sorted(self.streams),
            "dropped": self.dropped,
            "first_offset": self.first,
            "end_offset": self.last_end,
            "cursor": cursor,
            **({} if ended is None else {"end": end(ended)}),
        }


J = TypeVar("J", Job, AsyncJob)


class _Open(Generic[J]):
    """The handles a scenario has named."""

    def __init__(self) -> None:
        self._open: dict[str, J] = {}

    def keep(self, h: str, job: J) -> J:
        self._open[h] = job
        return job

    def named(self, line: bytes) -> J:
        h = R.decode(line, R.Handle).h
        if h not in self._open:
            raise InvalidRequestError(f"no handle named {h!r}")
        return self._open[h]


class Handles:
    """The handle ops over the sync client."""

    def __init__(self) -> None:
        self._open = _Open[Job]()

    def run(self, op: str, line: bytes, sb: Sandbox) -> Answer:
        jobs = sb.jobs.scope(R.decode(line, R.Scoped).scope)
        if op == "handle_start":
            s = R.decode(line, R.HandleStart)
            args, label, hold, pty = s.args or [], s.label or "", bool(s.hold), _pty(s.pty)
            if pty is None:
                new = jobs.start(
                    s.command, args, id=s.job, cwd=s.cwd, label=label, env=s.env, hold=hold,
                    idempotency_key=s.idempotency_key, stdin=bool(s.stdin),
                )  # fmt: skip
            else:
                new = jobs.start(
                    s.command, args, id=s.job, cwd=s.cwd, label=label, env=s.env, hold=hold,
                    idempotency_key=s.idempotency_key, pty=pty,
                )  # fmt: skip
            return _started(self._open.keep(s.h, new), pty)
        if op in ("handle_get", "handle_resume"):
            if op == "handle_get":
                g = R.decode(line, R.HandleGet)
                j = self._open.keep(g.h, jobs.get(g.job))
            else:
                again = R.decode(line, R.HandleResume)
                j = self._open.keep(again.h, jobs.resume(again.cursor))
            return {"id": j.id, "mark": j.mark, "cursor": j.cursor}
        if op == "handles_list":
            return {"jobs": [info(i) for i in jobs.list()]}
        if op == "handles_remove_ended":
            return {"removed": jobs.remove_ended()}
        if op == "handles_wipe":
            grace = R.decode(line, R.Wipe).grace_ms
            survivors = jobs.wipe(grace_ms=KILL_GRACE_MS if grace is None else grace)
            return {"survivors": [x.detail for x in survivors]}
        j = self._open.named(line)
        if op == "handle_output":
            o = R.decode(line, R.HandleOutput)
            acc = _Output(o)
            chunks = j.output(offset=o.from_, text=acc.text, gaps=o.gaps or "report")
            try:
                for c in chunks:
                    if acc.take(c):
                        break
            finally:
                chunks.close()
            return acc.result(j.cursor, j.wait() if acc.done() else None)
        if op == "handle_collect":
            col = R.decode(line, R.HandleCollect)
            got = j.collect(offset=col.from_, remove=bool(col.remove))
            return _collected(got, j.cursor)
        if op == "handle_wait":
            w = R.decode(line, R.HandleWait)
            timeout = None if w.timeout_ms is None else w.timeout_ms / 1000
            return end(j.wait(timeout, remove=bool(w.remove)))
        if op == "handle_info":
            return info(j.info())
        if op == "handle_kill":
            k = R.decode(line, R.HandleKill)
            grace = KILL_GRACE_MS if k.grace_ms is None else k.grace_ms
            left = j.kill(remove=bool(k.remove), grace_ms=grace)
            return {"survivors": [{"id": x.id, "detail": x.detail} for x in left]}
        if op == "handle_signal":
            return {"sent": j.send_signal(R.decode(line, R.HandleSignal).name)}
        if op == "handle_remove":
            j.remove()
            return {}
        if op == "handle_keep":
            p = R.decode(line, R.HandleKeep)
            j.keep(num=p.num, kind=p.kind, seen=p.seen, notify=_notify(p.notify))
            return {}
        if op == "handle_mark_seen":
            j.mark_seen(R.decode(line, R.HandleMarkSeen).offset)
            return {}
        if op == "handle_stdin_write":
            wr = R.decode(line, R.HandleStdinWrite)
            if wr.at is not None:
                done = j.stdin.write_at(wr.at, wr.data_b64, eof=bool(wr.eof))
                return {"written": done.written, "closed": done.closed}
            j.stdin.write(wr.data_b64)
            return {"written": j.stdin.position()}
        if op == "handle_stdin_end":
            j.stdin.close()
            return {}
        if op == "handle_stdin_position":
            return {"written": j.stdin.position()}
        if op == "handle_resize":
            size = R.decode(line, R.HandleResize)
            if not isinstance(j, PtyJob):
                raise InvalidRequestError("the handle is not a terminal job")
            j.resize(size.cols, size.rows)
            return {}
        raise InvalidRequestError(f"no such op {op!r}")


class AsyncHandles:
    """The handle ops over the asyncio client."""

    def __init__(self) -> None:
        self._open = _Open[AsyncJob]()

    async def run(self, op: str, line: bytes, sb: AsyncSandbox) -> Answer:
        jobs = sb.jobs.scope(R.decode(line, R.Scoped).scope)
        if op == "handle_start":
            s = R.decode(line, R.HandleStart)
            args, label, hold, pty = s.args or [], s.label or "", bool(s.hold), _pty(s.pty)
            if pty is None:
                new = await jobs.start(
                    s.command, args, id=s.job, cwd=s.cwd, label=label, env=s.env, hold=hold,
                    idempotency_key=s.idempotency_key, stdin=bool(s.stdin),
                )  # fmt: skip
            else:
                new = await jobs.start(
                    s.command, args, id=s.job, cwd=s.cwd, label=label, env=s.env, hold=hold,
                    idempotency_key=s.idempotency_key, pty=pty,
                )  # fmt: skip
            return _started(self._open.keep(s.h, new), pty)
        if op in ("handle_get", "handle_resume"):
            if op == "handle_get":
                g = R.decode(line, R.HandleGet)
                j = self._open.keep(g.h, await jobs.get(g.job))
            else:
                again = R.decode(line, R.HandleResume)
                j = self._open.keep(again.h, await jobs.resume(again.cursor))
            return {"id": j.id, "mark": j.mark, "cursor": j.cursor}
        if op == "handles_list":
            return {"jobs": [info(i) for i in await jobs.list()]}
        if op == "handles_remove_ended":
            return {"removed": await jobs.remove_ended()}
        if op == "handles_wipe":
            grace = R.decode(line, R.Wipe).grace_ms
            survivors = await jobs.wipe(grace_ms=KILL_GRACE_MS if grace is None else grace)
            return {"survivors": [x.detail for x in survivors]}
        j = self._open.named(line)
        if op == "handle_output":
            o = R.decode(line, R.HandleOutput)
            acc = _Output(o)
            chunks = j.output(offset=o.from_, text=acc.text, gaps=o.gaps or "report")
            try:
                async for c in chunks:
                    if acc.take(c):
                        break
            finally:
                await chunks.aclose()
            return acc.result(j.cursor, await j.wait() if acc.done() else None)
        if op == "handle_collect":
            col = R.decode(line, R.HandleCollect)
            got = await j.collect(offset=col.from_, remove=bool(col.remove))
            return _collected(got, j.cursor)
        if op == "handle_wait":
            w = R.decode(line, R.HandleWait)
            timeout = None if w.timeout_ms is None else w.timeout_ms / 1000
            return end(await j.wait(timeout, remove=bool(w.remove)))
        if op == "handle_info":
            return info(await j.info())
        if op == "handle_kill":
            k = R.decode(line, R.HandleKill)
            grace = KILL_GRACE_MS if k.grace_ms is None else k.grace_ms
            left = await j.kill(remove=bool(k.remove), grace_ms=grace)
            return {"survivors": [{"id": x.id, "detail": x.detail} for x in left]}
        if op == "handle_signal":
            return {"sent": await j.send_signal(R.decode(line, R.HandleSignal).name)}
        if op == "handle_remove":
            await j.remove()
            return {}
        if op == "handle_keep":
            p = R.decode(line, R.HandleKeep)
            await j.keep(num=p.num, kind=p.kind, seen=p.seen, notify=_notify(p.notify))
            return {}
        if op == "handle_mark_seen":
            await j.mark_seen(R.decode(line, R.HandleMarkSeen).offset)
            return {}
        if op == "handle_stdin_write":
            wr = R.decode(line, R.HandleStdinWrite)
            if wr.at is not None:
                done = await j.stdin.write_at(wr.at, wr.data_b64, eof=bool(wr.eof))
                return {"written": done.written, "closed": done.closed}
            await j.stdin.write(wr.data_b64)
            return {"written": await j.stdin.position()}
        if op == "handle_stdin_end":
            await j.stdin.close()
            return {}
        if op == "handle_stdin_position":
            return {"written": await j.stdin.position()}
        if op == "handle_resize":
            size = R.decode(line, R.HandleResize)
            if not isinstance(j, AsyncPtyJob):
                raise InvalidRequestError("the handle is not a terminal job")
            await j.resize(size.cols, size.rows)
            return {}
        raise InvalidRequestError(f"no such op {op!r}")
