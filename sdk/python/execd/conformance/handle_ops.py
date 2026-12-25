"""The handle ops (DRIVER.md, "Job handles"): each is a call of the public
:class:`~beyond_execd.Job` surface. The driver keeps the handles a scenario names (``h``) for the
life of its process. One class per client: :class:`Handles` over the sync API,
:class:`AsyncHandles` over the async one."""

from __future__ import annotations

from typing import Generic, TypeVar

from beyond_execd import (
    AsyncPtyJob,
    AsyncSandbox,
    Chunk,
    Collected,
    InvalidRequestError,
    JobEnd,
    Notify,
    PtyJob,
    PtySize,
    Sandbox,
    SignalName,
    Survivor,
)
from beyond_execd._async.job import SIGNALS, AsyncPipedJob
from beyond_execd._sync.job import PipedJob

from . import requests as R
from .answers import Answer, b64, end, info

HANDLE_OPS = [
    "handle_start", "handle_get", "handle_resume", "handle_output", "handle_collect",
    "handle_wait", "handle_info", "handle_kill", "handle_signal", "handle_remove", "handle_keep",
    "handle_mark_seen", "handle_stdin_write", "handle_stdin_end", "handle_stdin_position",
    "handle_resize", "handles_list", "handles_remove_ended", "handles_wipe",
]  # fmt: skip


def _collected(c: Collected[bytes], cursor: str) -> Answer:
    return {
        "end": end(c.end), "output_b64": c.output, "stdout_b64": c.stdout, "stderr_b64": c.stderr,
        "dropped": c.dropped, "cursor": cursor,
    }  # fmt: skip


def _pty(size: R.PtySize | None) -> PtySize | None:
    return None if size is None else PtySize(size.cols, size.rows)


def _notify(to: R.NotifyTo | None) -> Notify | None:
    return None if to is None else Notify(to.url, token=to.token)


def _started(j: PipedJob | PtyJob | AsyncPipedJob | AsyncPtyJob, pty: PtySize | None) -> Answer:
    echo: Answer = (
        {"pty": {"cols": pty.cols, "rows": pty.rows}}
        if isinstance(j, (PtyJob, AsyncPtyJob)) and pty
        else {}
    )
    return {"id": j.id, "pid": j.pid, "mark": j.mark, "cursor": j.cursor, **echo}


def _signal(name: str) -> SignalName:
    for known in SIGNALS:
        if known == name:
            return known
    raise InvalidRequestError(f"no such signal {name!r}")


def _survivors(left: tuple[Survivor, ...]) -> list[Answer]:
    return [{"id": s.id, "detail": f"pids {list(s.pids)} survived"} for s in left]


def _grace(grace_ms: int | None) -> float | None:
    return None if grace_ms is None else grace_ms / 1000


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

    def take(self, c: Chunk[bytes] | Chunk[str]) -> bool:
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


J = TypeVar("J", PipedJob | PtyJob, AsyncPipedJob | AsyncPtyJob)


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
        self._open = _Open[PipedJob | PtyJob]()

    def run(self, op: str, line: bytes, sb: Sandbox) -> Answer:
        jobs = sb.jobs.scope(R.decode(line, R.Scoped).scope)
        if op == "handle_start":
            s = R.decode(line, R.HandleStart)
            argv, hold, pty = [s.command, *(s.args or [])], bool(s.hold), _pty(s.pty)
            new = jobs.start(
                argv, id=s.job, cwd=s.cwd, label=s.label, env=s.env, hold=hold,
                idempotency_key=s.idempotency_key, stdin=True if s.stdin else None, pty=pty,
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
            return {"removed": list(jobs.remove_ended())}
        if op == "handles_wipe":
            grace = R.decode(line, R.Wipe).grace_ms
            left = jobs.wipe(grace=_grace(grace))
            return {"survivors": [x["detail"] for x in _survivors(left)]}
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
            return end(j.wait(timeout=timeout, remove=bool(w.remove)))
        if op == "handle_info":
            return info(j.info())
        if op == "handle_kill":
            k = R.decode(line, R.HandleKill)
            left = j.kill(remove=bool(k.remove), grace=_grace(k.grace_ms))
            return {"survivors": _survivors(left)}
        if op == "handle_signal":
            name = _signal(R.decode(line, R.HandleSignal).name)
            return {"sent": j.send_signal(name)}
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
        self._open = _Open[AsyncPipedJob | AsyncPtyJob]()

    async def run(self, op: str, line: bytes, sb: AsyncSandbox) -> Answer:
        jobs = sb.jobs.scope(R.decode(line, R.Scoped).scope)
        if op == "handle_start":
            s = R.decode(line, R.HandleStart)
            argv, hold, pty = [s.command, *(s.args or [])], bool(s.hold), _pty(s.pty)
            new = await jobs.start(
                argv, id=s.job, cwd=s.cwd, label=s.label, env=s.env, hold=hold,
                idempotency_key=s.idempotency_key, stdin=True if s.stdin else None, pty=pty,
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
            return {"removed": list(await jobs.remove_ended())}
        if op == "handles_wipe":
            grace = R.decode(line, R.Wipe).grace_ms
            left = await jobs.wipe(grace=_grace(grace))
            return {"survivors": [x["detail"] for x in _survivors(left)]}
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
            return end(await j.wait(timeout=timeout, remove=bool(w.remove)))
        if op == "handle_info":
            return info(await j.info())
        if op == "handle_kill":
            k = R.decode(line, R.HandleKill)
            left = await j.kill(remove=bool(k.remove), grace=_grace(k.grace_ms))
            return {"survivors": _survivors(left)}
        if op == "handle_signal":
            name = _signal(R.decode(line, R.HandleSignal).name)
            return {"sent": await j.send_signal(name)}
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
