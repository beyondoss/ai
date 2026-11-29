"""Jobs: commands the sandbox keeps.

``sb.jobs.start(...)`` returns a :class:`Job`: a value (scope, id, mark, position) that holds no connection.
Iterate :meth:`Job.output` and it opens a stream the client kernel keeps alive across cuts; stop and it detaches.
A job is owned by the sandbox, so dropping a handle or leaving ``output()`` early never kills it. Rebuild a
handle from :attr:`Job.cursor` with :meth:`Jobs.resume`. Every wire op, under its wire name, is one level down at
``sb.transport``.

::

    sb = Sandbox.connect(url, token)
    job = sb.jobs.start("make", ["-j8"])
    for chunk in job.output():
        sys.stdout.buffer.write(chunk.data)
    end = job.wait(remove=True)          # end.exit_code, end.signal, end.status
"""

from __future__ import annotations

import builtins
import uuid
from typing import Any, AsyncIterator, Callable, Generator, Literal, Sequence, overload

from . import _jobs, _wire
from . import _kernel as K
from ._held import Term
from ._job import Shaper, cursor_of, info_of, split_cursor
from ._jobcalls import AsyncJobCalls, JobCalls
from .atransport import AsyncJobTransport
from .errors import InvalidRequestError, JobGoneError, JobRunningError, ProtocolError
from .models import (
    Chunk,
    Collected,
    JobEnd,
    JobInfo,
    Pty,
    Reconnecting,
    StdinWritten,
    Survivor,
)
from .transport import JobTransport

Gaps = Literal["report", "error"]
SignalName = Literal["SIGHUP", "SIGINT", "SIGQUIT", "SIGUSR1", "SIGUSR2", "SIGTERM", "SIGKILL"]
OnReconnecting = Callable[[Reconnecting], None]


def _count(name: str, v: int) -> int:
    if isinstance(v, bool) or not isinstance(v, int) or v < 0:
        raise InvalidRequestError(f"`{name}` must be a non-negative integer")
    return v


def _new_id() -> str:
    return uuid.uuid4().hex[:16]


class _Handle:
    """What both handles hold: who the job is, how far this handle has read, and how much stdin it has written."""

    def __init__(
        self,
        scope: str,
        job: str,
        mark: str,
        pid: int,
        position: int,
        stdin: bool | None,
        pty: Term | None,
    ) -> None:
        self.id = job
        self.scope = scope
        #: The job's leading process group; 0 for a handle from ``get`` or ``resume``.
        self.pid = pid
        #: The incarnation of the id this handle names.
        self.mark = mark
        self._position = position
        #: The terminal's latest size, for a job on one: shared with every stream this handle follows.
        self._term = pty
        self._end: JobEnd | None = None
        self._written: int | None = 0 if stdin else None

    @property
    def cursor(self) -> str:
        """Where this handle has delivered output up to, as a string to keep (``j1.scope.id.mark.offset.check``).
        Computed on read."""
        return cursor_of(self.mark, self._position, self.scope, self.id)

    @property
    def position(self) -> int:
        """The furthest offset this handle delivered."""
        return self._position


def _signal_ok(name: str) -> str:
    if name not in _jobs.SIGNALS:
        raise InvalidRequestError(f"unknown signal {name!r}: one of {_jobs.SIGNALS}")
    return name


def _gone(scope: str, job: str, why: str) -> JobGoneError:
    return JobGoneError(f"job {job} is gone: {why}", id=job)


# ---- sync ---------------------------------------------------------------------------------------------------


class JobStdin:
    """The job's stdin. Its decisions (a retry, a busy answer, a gap, the 128 KiB limit) are the client kernel's (``write.rs``)."""

    def __init__(self, job: Job) -> None:
        self._j = job

    def write(self, data: bytes | str) -> None:
        """Append at the handle's position."""
        j = self._j
        at = j._written if j._written is not None else self.position()
        j._write_at(at, data, False)

    def close(self) -> None:
        """Close stdin (wire ``eof``)."""
        j = self._j
        at = j._written if j._written is not None else self.position()
        j._write_at(at, b"", True)

    def position(self) -> int:
        """The bytes applied so far (asks the sandbox once, for a handle from ``get`` or ``resume``)."""
        j = self._j
        if j._written is not None:
            return j._written
        return j._write_at(0, b"", False).written

    def write_at(self, at: int, data: bytes | str, *, eof: bool = False) -> StdinWritten:
        """An explicit position, for a writer that tracks its own (wire ``at``)."""
        return self._j._write_at(at, data, eof)


class Job(_Handle):
    """One job of the sandbox. See the module docstring."""

    def __init__(
        self,
        calls: JobCalls,
        scope: str,
        job: str,
        mark: str,
        pid: int,
        position: int,
        stdin: bool | None,
        pty: Term | None,
    ) -> None:
        super().__init__(scope, job, mark, pid, position, stdin, pty)
        self._calls = calls
        self.stdin = JobStdin(self)

    def output(
        self,
        *,
        offset: int | Literal["seen"] | None = None,
        text: bool = False,
        gaps: Gaps = "report",
        heartbeat_seconds: int | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> Generator[Chunk, None, None]:
        """The job's output from ``offset`` (default: this handle's position; ``"seen"``: the offset
        :meth:`mark_seen` recorded) to its end. A cut stream is reopened where it stopped, with no code from you.
        Leaving the loop early detaches; the job runs on. ``text=True`` decodes with one incremental decoder per
        stream; offsets stay byte offsets. ``gaps="error"`` raises :class:`~beyond_sandbox.OutputLostError`
        instead of reporting ``chunk.dropped``."""
        start = (
            self.info().seen
            if offset == "seen"
            else self._position
            if offset is None
            else _count("offset", offset)
        )
        shaper = Shaper(text, gaps, self._term is not None, start)
        frames = self._calls.follow(
            self.scope,
            self.id,
            start,
            heartbeat_seconds=heartbeat_seconds,
            mark=self.mark,
            on_reconnecting=on_reconnecting,
            term=self._term,
        )
        try:
            for ev in frames:
                for chunk in shaper.take(ev):
                    self._position = max(self._position, shaper.position)
                    yield chunk
        finally:
            frames.close()
        if shaper.end is not None:
            self._end = shaper.end
        yield from shaper.finish()

    def collect(self, *, offset: int | None = None, remove: bool = False) -> Collected:
        """:meth:`output` to the end plus :meth:`wait`, in one result. ``remove=True`` deletes this incarnation
        once the end was taken."""
        start = self._position if offset is None else _count("offset", offset)
        shaper = Shaper(False, "report", self._term is not None, start)
        acc = _Acc()
        frames = self._calls.follow(
            self.scope, self.id, start, mark=self.mark, remove=remove, term=self._term
        )
        try:
            for ev in frames:
                for c in shaper.take(ev):
                    acc.add(c)
        finally:
            frames.close()
        self._position = max(self._position, shaper.position)
        end = _ended(shaper)
        self._end = end
        return acc.result(end)

    def wait(self, timeout: float | None = None, *, remove: bool = False) -> JobEnd:
        """The job's end. Memoized and side-effect free: it never consumes output and never kills. ``timeout``
        seconds raises :class:`~beyond_sandbox.TimeoutError` (also a builtin ``TimeoutError``); the job runs on.
        ``remove=True`` deletes this incarnation once the end was handed to you."""
        if self._end is not None and not remove:
            return self._end
        frames = self._calls.follow(
            self.scope,
            self.id,
            0,
            mark=self.mark,
            output=False,
            timeout=timeout,
            remove=remove,
            term=self._term,
        )
        shaper = Shaper(False, "report", self._term is not None, 0)
        try:
            for ev in frames:
                shaper.take(ev)
        finally:
            frames.close()
        end = _ended(shaper)
        self._end = end
        return end

    def info(self) -> JobInfo:
        """The job as the sandbox lists it now; :class:`~beyond_sandbox.JobGoneError` when it is gone or the id
        names another incarnation."""
        for w in self._calls.list(self.scope):
            if w.id == self.id:
                if w.mark != self.mark:
                    break
                return info_of(w)
        raise _gone(self.scope, self.id, "it was removed, or the id names another job now")

    def kill(
        self, *, grace_ms: int = _jobs.KILL_GRACE_MS, remove: bool = False
    ) -> builtins.list[Survivor]:
        """Stop the job and every process it spawned: SIGTERM to the group, a grace, SIGKILL. What survived."""
        return self._calls.kill(self.scope, [self.id], remove=remove, grace_ms=grace_ms)

    def send_signal(self, name: SignalName) -> bool:
        """Send one signal to the group, with no grace. True if the job was running and was signalled."""
        return self.id in self._calls.signal(self.scope, [self.id], _signal_ok(name))

    def remove(self) -> None:
        """Delete this incarnation and its output. A running job is :class:`~beyond_sandbox.JobRunningError`;
        an id that names another job now is :class:`~beyond_sandbox.JobGoneError`."""
        r = self._calls.remove(self.scope, [self.id], marks={self.id: self.mark})
        _removed(r.running, r.mismatch, self.id)

    def keep(
        self, *, num: int | None = None, kind: str | None = None, seen: int | None = None
    ) -> None:
        """Hand the job to the sandbox for good (wire ``keep``), recording ``num``, ``kind`` and ``seen``."""
        self._calls.keep(self.scope, self.id, num=num, kind=kind, seen=seen)

    def mark_seen(self, offset: int) -> None:
        """Record the offset of the output a person has been shown (wire ``seen``)."""
        self._calls.seen(self.scope, self.id, offset)

    def _write_at(self, at: int, data: bytes | str, eof: bool) -> StdinWritten:
        raw = data.encode("utf-8") if isinstance(data, str) else data
        w = self._calls.write_stdin(self.scope, self.id, at, raw, eof)
        self._written = w.written
        return w


def _resize_actions(job: _Handle, cols: int, rows: int) -> builtins.list[K.Resize]:
    """What the kernel says to send for a size set now: one handle, no stream, asked of it as the one that
    holds the job and is not reopening. The size is the handle's latest first, so a stream reopened later
    sends it."""
    _wire.check_pty(Pty(cols, rows))
    if job._term is not None:
        job._term.cols, job._term.rows = cols, rows
    k = K.load()
    at = k.state_for_attach("", 0, K.Policy(term=True, cols=cols, rows=rows))
    _, actions = k.step(at, K.Event.resize(cols, rows), K.now_ms(), 0)
    return [a for a in actions if isinstance(a, K.Resize)]


def _held_term(pty: Any) -> Term | None:
    """A terminal handle from ``get`` or ``resume`` holds no size until it sets one, so it never sends an older
    one over another viewer's."""
    return None if pty is None else Term()


class PtyJob(Job):
    """A job on a terminal: its output is one stream (``"pty"``) and stdin is the terminal's input. It keeps the
    latest size it set and sends it again after every reattach, before any output (the client kernel's
    ``ResizeOnOpen``): a terminal whose window changed while its stream was down is the size its viewer left."""

    def resize(self, cols: int, rows: int) -> None:
        """Set the terminal's size. Absolute, so a retry changes nothing; it is also the size every later attach
        of this handle sends first. ``cols`` and ``rows`` are integers from 1 to 1024, else
        :class:`~beyond_sandbox.InvalidRequestError` and nothing is sent. Whether the size goes out now is the
        kernel's: a stream that is reopening sends it at its reattach instead."""
        for action in _resize_actions(self, cols, rows):
            self._calls.resize(self.scope, self.id, action.cols, action.rows)


class _Acc:
    """The chunks of a collect, in order and by stream."""

    def __init__(self) -> None:
        self.both: builtins.list[bytes] = []
        self.out: builtins.list[bytes] = []
        self.err: builtins.list[bytes] = []
        self.dropped = 0

    def add(self, c: Chunk) -> None:
        assert isinstance(c.data, bytes)
        self.both.append(c.data)
        (self.err if c.stream == "stderr" else self.out).append(c.data)
        self.dropped += c.dropped

    def result(self, end: JobEnd) -> Collected:
        return Collected(
            end, b"".join(self.both), b"".join(self.out), b"".join(self.err), self.dropped
        )


def _ended(shaper: Shaper) -> JobEnd:
    if shaper.end is None:
        raise ProtocolError("the job stream ended before the job's end")
    return shaper.end


def _removed(running: Sequence[str], mismatch: Sequence[str], job: str) -> None:
    if job in running:
        raise JobRunningError(f"job {job} is running: kill it first", id=job)
    if job in mismatch:
        raise JobGoneError(f"job {job}: the id names another job now", id=job)


class Jobs:
    """The jobs of one scope. ``sb.jobs`` is the default scope; ``sb.jobs.scope("ci")`` is another view."""

    def __init__(self, transport: JobTransport, name: str = "default") -> None:
        self._t = transport
        self._calls = JobCalls(transport)
        #: This view's scope.
        self.name = name

    def scope(self, name: str) -> Jobs:
        """The same API over another scope."""
        return Jobs(self._t, name)

    @overload
    def start(
        self,
        command: str,
        args: Sequence[str] = ...,
        *,
        pty: Pty,
        id: str | None = ...,
        idempotency_key: str | None = ...,
        cwd: str | None = ...,
        env: dict[str, str] | None = ...,
        label: str = ...,
        heartbeat_seconds: int | None = ...,
    ) -> PtyJob: ...

    @overload
    def start(
        self,
        command: str,
        args: Sequence[str] = ...,
        *,
        pty: None = ...,
        id: str | None = ...,
        idempotency_key: str | None = ...,
        cwd: str | None = ...,
        env: dict[str, str] | None = ...,
        label: str = ...,
        stdin: bool = ...,
        heartbeat_seconds: int | None = ...,
    ) -> Job: ...

    def start(
        self,
        command: str,
        args: Sequence[str] = (),
        *,
        id: str | None = None,  # noqa: A002
        idempotency_key: str | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        label: str = "",
        stdin: bool = False,
        pty: Pty | None = None,
        heartbeat_seconds: int | None = None,
    ) -> Job:
        """Start a job the sandbox keeps from the start: it outlives your process and your connection. ``id`` is
        1 to 64 characters of ``[0-9a-z_-]`` (omitted: one is generated). The start carries an idempotency key,
        generated per call, so a start whose answer was lost is retried safely; pass your own to make a re-run of
        your whole program return the same job (the same id with another command is
        :class:`~beyond_sandbox.KeyConflictError`). An id that exists is :class:`~beyond_sandbox.JobExistsError`; a
        full disk is :class:`~beyond_sandbox.DiskFullError`. ``stdin=True`` keeps stdin open for ``job.stdin``;
        ``pty`` runs it on a terminal (its output is one stream, ``"pty"``) and returns a :class:`PtyJob`."""
        job = id if id is not None else _new_id()
        s = self._calls.start(
            self.name,
            job,
            command,
            args,
            cwd=cwd,
            label=label,
            env=env,
            stdin_open=stdin,
            heartbeat_seconds=heartbeat_seconds,
            pty=pty,
            idempotency_key=idempotency_key,
        )
        cls = Job if pty is None else PtyJob
        return cls(
            self._calls,
            self.name,
            job,
            s.mark,
            s.pgid,
            0,
            stdin or pty is not None,
            None if pty is None else Term(pty.cols, pty.rows),
        )

    def get(self, id: str) -> Job:  # noqa: A002
        """The current incarnation of ``id``, from offset 0. :class:`~beyond_sandbox.JobGoneError` when none."""
        for w in self._calls.list(self.name):
            if w.id == id:
                cls = Job if w.pty is None else PtyJob
                return cls(self._calls, self.name, id, w.mark, 0, 0, None, _held_term(w.pty))
        raise JobGoneError(f"job {id} does not exist in {self.name}", id=id)

    def resume(self, cursor: str) -> Job:
        """Exactly the incarnation and offset a :attr:`Job.cursor` named (it carries its own scope), after your own
        restart. An id reused since is :class:`~beyond_sandbox.JobGoneError`; a cut or changed cursor is
        :class:`~beyond_sandbox.InvalidRequestError`."""
        scope, job, mark, offset = split_cursor(cursor)
        for w in self._calls.list(scope):
            if w.id == job and w.mark == mark:
                cls = Job if w.pty is None else PtyJob
                return cls(self._calls, scope, job, mark, 0, offset, None, _held_term(w.pty))
        raise _gone(scope, job, "it was removed, or the id names another job now")

    def list(self) -> builtins.list[JobInfo]:
        """Every job of the scope."""
        return [info_of(w) for w in self._calls.list(self.name)]

    def remove_ended(self) -> builtins.list[str]:
        """Delete every ended job of the scope. The ids removed."""
        ended = [w.id for w in self._calls.list(self.name) if w.state in ("ended", "lost")]
        if not ended:
            return []
        r = self._calls.remove(self.name, ended)
        skipped = {*r.running, *r.mismatch}
        return [i for i in ended if i not in skipped]

    def wipe(self, *, grace_ms: int = _jobs.KILL_GRACE_MS) -> builtins.list[Survivor]:
        """Kill every job of the scope and delete it. What survived."""
        return self._calls.wipe(self.name, grace_ms=grace_ms)


# ---- async --------------------------------------------------------------------------------------------------


class AsyncJobStdin:
    """:class:`JobStdin` for asyncio."""

    def __init__(self, job: AsyncJob) -> None:
        self._j = job

    async def write(self, data: bytes | str) -> None:
        j = self._j
        at = j._written if j._written is not None else await self.position()
        await j._write_at(at, data, False)

    async def close(self) -> None:
        j = self._j
        at = j._written if j._written is not None else await self.position()
        await j._write_at(at, b"", True)

    async def position(self) -> int:
        j = self._j
        if j._written is not None:
            return j._written
        return (await j._write_at(0, b"", False)).written

    async def write_at(self, at: int, data: bytes | str, *, eof: bool = False) -> StdinWritten:
        return await self._j._write_at(at, data, eof)


class AsyncJob(_Handle):
    """:class:`Job` for asyncio: ``async for chunk in job.output()``, ``await job.wait()``."""

    def __init__(
        self,
        calls: AsyncJobCalls,
        scope: str,
        job: str,
        mark: str,
        pid: int,
        position: int,
        stdin: bool | None,
        pty: Term | None,
    ) -> None:
        super().__init__(scope, job, mark, pid, position, stdin, pty)
        self._calls = calls
        self.stdin = AsyncJobStdin(self)

    async def output(
        self,
        *,
        offset: int | Literal["seen"] | None = None,
        text: bool = False,
        gaps: Gaps = "report",
        heartbeat_seconds: int | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> AsyncIterator[Chunk]:
        """As :meth:`Job.output`. Cancelling the task or leaving the loop detaches; the job runs on."""
        start = (
            (await self.info()).seen
            if offset == "seen"
            else self._position
            if offset is None
            else _count("offset", offset)
        )
        shaper = Shaper(text, gaps, self._term is not None, start)
        frames = self._calls.follow(
            self.scope,
            self.id,
            start,
            heartbeat_seconds=heartbeat_seconds,
            mark=self.mark,
            on_reconnecting=on_reconnecting,
            term=self._term,
        )
        try:
            async for ev in frames:
                for chunk in shaper.take(ev):
                    self._position = max(self._position, shaper.position)
                    yield chunk
        finally:
            await _aclose(frames)
        if shaper.end is not None:
            self._end = shaper.end
        for chunk in shaper.finish():
            yield chunk

    async def collect(self, *, offset: int | None = None, remove: bool = False) -> Collected:
        start = self._position if offset is None else _count("offset", offset)
        shaper = Shaper(False, "report", self._term is not None, start)
        acc = _Acc()
        frames = self._calls.follow(
            self.scope, self.id, start, mark=self.mark, remove=remove, term=self._term
        )
        try:
            async for ev in frames:
                for c in shaper.take(ev):
                    acc.add(c)
        finally:
            await _aclose(frames)
        self._position = max(self._position, shaper.position)
        end = _ended(shaper)
        self._end = end
        return acc.result(end)

    async def wait(self, timeout: float | None = None, *, remove: bool = False) -> JobEnd:
        """As :meth:`Job.wait`. ``asyncio.timeout()`` and task cancellation detach too."""
        if self._end is not None and not remove:
            return self._end
        frames = self._calls.follow(
            self.scope,
            self.id,
            0,
            mark=self.mark,
            output=False,
            timeout=timeout,
            remove=remove,
            term=self._term,
        )
        shaper = Shaper(False, "report", self._term is not None, 0)
        try:
            async for ev in frames:
                shaper.take(ev)
        finally:
            await _aclose(frames)
        end = _ended(shaper)
        self._end = end
        return end

    async def info(self) -> JobInfo:
        for w in await self._calls.list(self.scope):
            if w.id == self.id:
                if w.mark != self.mark:
                    break
                return info_of(w)
        raise _gone(self.scope, self.id, "it was removed, or the id names another job now")

    async def kill(
        self, *, grace_ms: int = _jobs.KILL_GRACE_MS, remove: bool = False
    ) -> builtins.list[Survivor]:
        return await self._calls.kill(self.scope, [self.id], remove=remove, grace_ms=grace_ms)

    async def send_signal(self, name: SignalName) -> bool:
        return self.id in await self._calls.signal(self.scope, [self.id], _signal_ok(name))

    async def remove(self) -> None:
        r = await self._calls.remove(self.scope, [self.id], marks={self.id: self.mark})
        _removed(r.running, r.mismatch, self.id)

    async def keep(
        self, *, num: int | None = None, kind: str | None = None, seen: int | None = None
    ) -> None:
        await self._calls.keep(self.scope, self.id, num=num, kind=kind, seen=seen)

    async def mark_seen(self, offset: int) -> None:
        await self._calls.seen(self.scope, self.id, offset)

    async def _write_at(self, at: int, data: bytes | str, eof: bool) -> StdinWritten:
        raw = data.encode("utf-8") if isinstance(data, str) else data
        w = await self._calls.write_stdin(self.scope, self.id, at, raw, eof)
        self._written = w.written
        return w


class AsyncPtyJob(AsyncJob):
    """:class:`PtyJob` for asyncio."""

    async def resize(self, cols: int, rows: int) -> None:
        for action in _resize_actions(self, cols, rows):
            await self._calls.resize(self.scope, self.id, action.cols, action.rows)


async def _aclose(frames: AsyncIterator[object]) -> None:
    close = getattr(frames, "aclose", None)
    if close is not None:
        await close()


class AsyncJobs:
    """:class:`Jobs` for asyncio."""

    def __init__(self, transport: AsyncJobTransport, name: str = "default") -> None:
        self._t = transport
        self._calls = AsyncJobCalls(transport)
        self.name = name

    def scope(self, name: str) -> AsyncJobs:
        return AsyncJobs(self._t, name)

    @overload
    async def start(
        self,
        command: str,
        args: Sequence[str] = ...,
        *,
        pty: Pty,
        id: str | None = ...,
        idempotency_key: str | None = ...,
        cwd: str | None = ...,
        env: dict[str, str] | None = ...,
        label: str = ...,
        heartbeat_seconds: int | None = ...,
    ) -> AsyncPtyJob: ...

    @overload
    async def start(
        self,
        command: str,
        args: Sequence[str] = ...,
        *,
        pty: None = ...,
        id: str | None = ...,
        idempotency_key: str | None = ...,
        cwd: str | None = ...,
        env: dict[str, str] | None = ...,
        label: str = ...,
        stdin: bool = ...,
        heartbeat_seconds: int | None = ...,
    ) -> AsyncJob: ...

    async def start(
        self,
        command: str,
        args: Sequence[str] = (),
        *,
        id: str | None = None,  # noqa: A002
        idempotency_key: str | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        label: str = "",
        stdin: bool = False,
        pty: Pty | None = None,
        heartbeat_seconds: int | None = None,
    ) -> AsyncJob:
        """As :meth:`Jobs.start`."""
        job = id if id is not None else _new_id()
        s = await self._calls.start(
            self.name,
            job,
            command,
            args,
            cwd=cwd,
            label=label,
            env=env,
            stdin_open=stdin,
            heartbeat_seconds=heartbeat_seconds,
            pty=pty,
            idempotency_key=idempotency_key,
        )
        cls = AsyncJob if pty is None else AsyncPtyJob
        return cls(
            self._calls,
            self.name,
            job,
            s.mark,
            s.pgid,
            0,
            stdin or pty is not None,
            None if pty is None else Term(pty.cols, pty.rows),
        )

    async def get(self, id: str) -> AsyncJob:  # noqa: A002
        for w in await self._calls.list(self.name):
            if w.id == id:
                cls = AsyncJob if w.pty is None else AsyncPtyJob
                return cls(self._calls, self.name, id, w.mark, 0, 0, None, _held_term(w.pty))
        raise JobGoneError(f"job {id} does not exist in {self.name}", id=id)

    async def resume(self, cursor: str) -> AsyncJob:
        scope, job, mark, offset = split_cursor(cursor)
        for w in await self._calls.list(scope):
            if w.id == job and w.mark == mark:
                cls = AsyncJob if w.pty is None else AsyncPtyJob
                return cls(self._calls, scope, job, mark, 0, offset, None, _held_term(w.pty))
        raise _gone(scope, job, "it was removed, or the id names another job now")

    async def list(self) -> builtins.list[JobInfo]:
        return [info_of(w) for w in await self._calls.list(self.name)]

    async def remove_ended(self) -> builtins.list[str]:
        ended = [w.id for w in await self._calls.list(self.name) if w.state in ("ended", "lost")]
        if not ended:
            return []
        r = await self._calls.remove(self.name, ended)
        skipped = {*r.running, *r.mismatch}
        return [i for i in ended if i not in skipped]

    async def wipe(self, *, grace_ms: int = _jobs.KILL_GRACE_MS) -> builtins.list[Survivor]:
        return await self._calls.wipe(self.name, grace_ms=grace_ms)
