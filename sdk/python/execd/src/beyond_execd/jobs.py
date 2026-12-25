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

import asyncio
import builtins
import codecs
import re
import threading
import uuid
from typing import (
    Any,
    AsyncGenerator,
    AsyncIterator,
    Callable,
    Generator,
    Literal,
    Sequence,
    overload,
)

from . import _jobs, _wire
from . import _kernel as K
from ._errors_old import (
    EndedBeforeOutputError,
    InvalidRequestError,
    JobGoneError,
    JobRunningError,
    ProtocolError,
)
from ._held import Term
from ._job import Shaper, cursor_of, end_of, info_of, split_cursor
from ._jobcalls import AsyncJobCalls, JobCalls
from ._match import Matcher
from ._models_old import (
    Chunk,
    Collected,
    JobEnd,
    JobEndFrame,
    JobGap,
    JobInfo,
    JobOutput,
    JobStarted,
    Notify,
    Pty,
    Reconnecting,
    StdinWritten,
    Survivor,
)
from .atransport import AsyncJobTransport
from .transport import JobTransport

Gaps = Literal["report", "error"]
SignalName = Literal["SIGHUP", "SIGINT", "SIGQUIT", "SIGUSR1", "SIGUSR2", "SIGTERM", "SIGKILL"]
OnReconnecting = Callable[[Reconnecting], None]


#: How much of the end of the output ``EndedBeforeOutputError`` carries, in characters.
OUTPUT_TAIL = 4096


def _decoder() -> codecs.IncrementalDecoder:
    return codecs.getincrementaldecoder("utf-8")(errors="replace")


class _Search:
    """One ``wait_for_output``: a job's frames in, stdout and stderr searched each by itself."""

    def __init__(self, pattern: str | re.Pattern[str]) -> None:
        if isinstance(pattern, re.Pattern):
            if not isinstance(pattern.pattern, str):
                raise InvalidRequestError(
                    "the pattern must be a text one: output is decoded as UTF-8"
                )
        elif not isinstance(pattern, str) or not pattern:
            raise InvalidRequestError(
                "nothing to wait for: give a non-empty str or a compiled pattern"
            )
        self._what = repr(pattern[:200] if isinstance(pattern, str) else pattern.pattern[:200])
        self._streams = {stderr: (Matcher(pattern), _decoder()) for stderr in (False, True)}
        self._tail = ""
        self._dropped = 0
        #: How the job ended, once its frame came.
        self.end: JobEnd | None = None

    def take(self, ev: object) -> bool:
        """Whether this frame completes a match."""
        if isinstance(ev, JobGap):
            self._dropped += ev.bytes
            for stderr, (matcher, _) in self._streams.items():
                matcher.gap()
                self._streams[stderr] = (matcher, _decoder())
        elif isinstance(ev, JobOutput):
            matcher, decoder = self._streams[ev.stderr]
            text = decoder.decode(ev.data)
            if matcher.push(text):
                return True
            self._tail = (self._tail + text)[-OUTPUT_TAIL:]
        elif isinstance(ev, JobEndFrame):
            self.end = end_of(ev)
        return False

    def finish(self, job: str) -> None:
        """The stream is over with no match: return if the last, unfinished character makes one, else raise."""
        if self.end is None:
            raise ProtocolError("the job stream ended before the job's end")
        for matcher, decoder in self._streams.values():
            rest = decoder.decode(b"", True)
            if rest and matcher.push(rest):
                return
        raise EndedBeforeOutputError(
            id=job, what=self._what, end=self.end, output=self._tail, dropped=self._dropped
        )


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
        hold: _Hold | _AsyncHold | None = None,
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
        #: The connection a ``hold=True`` start keeps open until :meth:`keep`.
        self._hold = hold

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


def _started(frames: Generator[Any, None, None]) -> JobStarted:
    """The job's start, read off a held stream."""
    for f in frames:
        if isinstance(f, JobStarted):
            return f
    raise ProtocolError("the endpoint did not report the job's start")


async def _astarted(frames: AsyncIterator[Any]) -> JobStarted:
    async for f in frames:
        if isinstance(f, JobStarted):
            return f
    raise ProtocolError("the endpoint did not report the job's start")


class _Hold:
    """The connection a ``hold=True`` start keeps open: the held stream, drained on a daemon thread (its frames are
    not the caller's: output is read with ``output()``) until :meth:`release` or the job's end. The stream closing
    before ``keep`` is what kills the job's group, so the thread is a daemon: a process that ends takes the job
    with it, which is what holding is."""

    def __init__(self, frames: Generator[Any, None, None]) -> None:
        self._stop = threading.Event()
        self._frames = frames
        threading.Thread(target=self._drain, name="beyond-job-hold", daemon=True).start()

    def _drain(self) -> None:
        try:
            for _ in self._frames:
                if self._stop.is_set():
                    break
        except Exception:
            # The stream ended or broke: the sandbox decides what became of the job, and the handle reports it.
            pass
        finally:
            self._frames.close()

    def release(self) -> None:
        """Let the connection go: it closes when the stream next speaks (a heartbeat at the latest)."""
        self._stop.set()


class _AsyncHold:
    """:class:`_Hold` for asyncio: the held stream drained by a task, which :meth:`release` cancels."""

    def __init__(self, frames: AsyncIterator[Any]) -> None:
        self._task = asyncio.ensure_future(self._drain(frames))

    @staticmethod
    async def _drain(frames: AsyncIterator[Any]) -> None:
        try:
            async for _ in frames:
                pass
        except Exception:
            # The stream ended or broke: the sandbox decides what became of the job, and the handle reports it.
            pass
        finally:
            await _aclose(frames)

    def release(self) -> None:
        self._task.cancel()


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
        hold: _Hold | None = None,
    ) -> None:
        super().__init__(scope, job, mark, pid, position, stdin, pty, hold)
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
        stream; offsets stay byte offsets. ``gaps="error"`` raises :class:`~beyond_execd.OutputLostError`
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
        seconds raises :class:`~beyond_execd.TimeoutError` (also a builtin ``TimeoutError``); the job runs on.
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

    def wait_for_output(
        self,
        pattern: str | re.Pattern[str],
        timeout: float | None = None,
        *,
        heartbeat_seconds: int | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> None:
        """Return once the job has printed ``pattern`` on stdout or stderr (each is searched by itself, as UTF-8).
        It reads from the oldest output still kept, so what was printed before the call counts, and it leaves
        :attr:`position` alone. It never kills the job.

        A string is found however the output is cut into chunks. A compiled pattern is matched against output as it
        arrives, so ``$`` means the end of what has arrived (end a pattern with ``\\n`` to wait for a whole
        line), and a match longer than 16,384 characters may be missed.

        If the job ends first: :class:`~beyond_execd.EndedBeforeOutputError`, with how it ended and the end of its
        output; its ``dropped`` says when output was lost, and so the pattern may have been printed. ``timeout``
        seconds raises :class:`~beyond_execd.TimeoutError`."""
        search = _Search(pattern)
        frames = self._calls.follow(
            self.scope,
            self.id,
            0,
            heartbeat_seconds=heartbeat_seconds,
            mark=self.mark,
            on_reconnecting=on_reconnecting,
            timeout=timeout,
            term=self._term,
        )
        try:
            for ev in frames:
                if search.take(ev):
                    return
        finally:
            frames.close()
        if search.end is not None:
            self._end = search.end
        search.finish(self.id)

    def info(self) -> JobInfo:
        """The job as the sandbox lists it now; :class:`~beyond_execd.JobGoneError` when it is gone or the id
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
        """Delete this incarnation and its output. A running job is :class:`~beyond_execd.JobRunningError`;
        an id that names another job now is :class:`~beyond_execd.JobGoneError`."""
        r = self._calls.remove(self.scope, [self.id], marks={self.id: self.mark})
        _removed(r.running, r.mismatch, self.id)

    def keep(
        self,
        *,
        num: int | None = None,
        kind: str | None = None,
        seen: int | None = None,
        notify: Notify | None = None,
    ) -> None:
        """Hand the job to the sandbox for good (wire ``keep``), recording ``num``, ``kind`` and ``seen``, and
        ``notify`` where the sandbox reports its state changes. A job started with ``hold=True`` lives until this
        returns: it then outlives this handle's connection, which is released. Kept again, the latest ``keep``
        governs (one without ``notify`` removes it)."""
        self._calls.keep(self.scope, self.id, num=num, kind=kind, seen=seen, notify=notify)
        # Only after the sandbox has recorded it: a stream closed first would kill the job.
        if self._hold is not None:
            self._hold.release()
            self._hold = None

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
        :class:`~beyond_execd.InvalidRequestError` and nothing is sent. Whether the size goes out now is the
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
        name: str | None = ...,
        retain_bytes: int | None = ...,
        hold: bool = ...,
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
        name: str | None = ...,
        retain_bytes: int | None = ...,
        stdin: bool = ...,
        hold: bool = ...,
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
        name: str | None = None,
        retain_bytes: int | None = None,
        stdin: bool = False,
        pty: Pty | None = None,
        hold: bool = False,
        heartbeat_seconds: int | None = None,
    ) -> Job:
        """Start a job the sandbox keeps from the start: it outlives your process and your connection. ``id`` is
        1 to 64 characters of ``[0-9a-z_-]`` (omitted: one is generated). The start carries an idempotency key,
        generated per call, so a start whose answer was lost is retried safely; pass your own to make a re-run of
        your whole program return the same job (the same id with another command is
        :class:`~beyond_execd.KeyConflictError`). An id that exists is :class:`~beyond_execd.JobExistsError`; a
        full disk is :class:`~beyond_execd.DiskFullError`. ``stdin=True`` keeps stdin open for ``job.stdin``;
        ``pty`` runs it on a terminal (its output is one stream, ``"pty"``) and returns a :class:`PtyJob`.
        ``name`` names the job for ``logs()`` (a running job holds it: a second is a ``ConflictError``);
        ``retain_bytes`` is how much of its output the sandbox keeps.

        ``hold=True`` ties the job to this handle's connection until :meth:`Job.keep`: if the connection drops first
        (the process ends, the network is cut), the sandbox kills the job's group (wire ``hold: true``). The connection
        is held open on a background daemon thread until ``keep()`` or the job's end."""
        job = id if id is not None else _new_id()
        held: _Hold | None = None
        if hold:
            frames = self._calls.start_held(
                self.name,
                job,
                command,
                args,
                cwd=cwd,
                label=label,
                name=name,
                retain_bytes=retain_bytes,
                env=env,
                stdin_open=stdin,
                heartbeat_seconds=heartbeat_seconds,
                pty=pty,
                idempotency_key=idempotency_key,
            )
            try:
                s = _started(frames)
            except BaseException:
                frames.close()
                raise
            held = _Hold(frames)
            mark, pgid = s.mark, s.pgid
        else:
            k = self._calls.start(
                self.name,
                job,
                command,
                args,
                cwd=cwd,
                label=label,
                name=name,
                retain_bytes=retain_bytes,
                env=env,
                stdin_open=stdin,
                heartbeat_seconds=heartbeat_seconds,
                pty=pty,
                idempotency_key=idempotency_key,
            )
            mark, pgid = k.mark, k.pgid
        cls = Job if pty is None else PtyJob
        return cls(
            self._calls,
            self.name,
            job,
            mark,
            pgid,
            0,
            stdin or pty is not None,
            None if pty is None else Term(pty.cols, pty.rows),
            held,
        )

    def get(self, id: str) -> Job:  # noqa: A002
        """The current incarnation of ``id``, from offset 0. :class:`~beyond_execd.JobGoneError` when none."""
        for w in self._calls.list(self.name):
            if w.id == id:
                cls = Job if w.pty is None else PtyJob
                return cls(self._calls, self.name, id, w.mark, 0, 0, None, _held_term(w.pty))
        raise JobGoneError(f"job {id} does not exist in {self.name}", id=id)

    def resume(self, cursor: str) -> Job:
        """Exactly the incarnation and offset a :attr:`Job.cursor` named (it carries its own scope), after your own
        restart. An id reused since is :class:`~beyond_execd.JobGoneError`; a cut or changed cursor is
        :class:`~beyond_execd.InvalidRequestError`."""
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
        hold: _AsyncHold | None = None,
    ) -> None:
        super().__init__(scope, job, mark, pid, position, stdin, pty, hold)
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
    ) -> AsyncGenerator[Chunk, None]:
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

    async def wait_for_output(
        self,
        pattern: str | re.Pattern[str],
        timeout: float | None = None,
        *,
        heartbeat_seconds: int | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> None:
        """As :meth:`Job.wait_for_output`. Cancelling the task detaches too."""
        search = _Search(pattern)
        frames = self._calls.follow(
            self.scope,
            self.id,
            0,
            heartbeat_seconds=heartbeat_seconds,
            mark=self.mark,
            on_reconnecting=on_reconnecting,
            timeout=timeout,
            term=self._term,
        )
        try:
            async for ev in frames:
                if search.take(ev):
                    return
        finally:
            await _aclose(frames)
        if search.end is not None:
            self._end = search.end
        search.finish(self.id)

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
        self,
        *,
        num: int | None = None,
        kind: str | None = None,
        seen: int | None = None,
        notify: Notify | None = None,
    ) -> None:
        """As :meth:`Job.keep`."""
        await self._calls.keep(self.scope, self.id, num=num, kind=kind, seen=seen, notify=notify)
        if self._hold is not None:
            self._hold.release()
            self._hold = None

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
        name: str | None = ...,
        retain_bytes: int | None = ...,
        hold: bool = ...,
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
        name: str | None = ...,
        retain_bytes: int | None = ...,
        stdin: bool = ...,
        hold: bool = ...,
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
        name: str | None = None,
        retain_bytes: int | None = None,
        stdin: bool = False,
        pty: Pty | None = None,
        hold: bool = False,
        heartbeat_seconds: int | None = None,
    ) -> AsyncJob:
        """As :meth:`Jobs.start`. A held start's connection is drained by a task until ``keep()`` or the job's end."""
        job = id if id is not None else _new_id()
        held: _AsyncHold | None = None
        if hold:
            frames = self._calls.start_held(
                self.name,
                job,
                command,
                args,
                cwd=cwd,
                label=label,
                name=name,
                retain_bytes=retain_bytes,
                env=env,
                stdin_open=stdin,
                heartbeat_seconds=heartbeat_seconds,
                pty=pty,
                idempotency_key=idempotency_key,
            )
            try:
                s = await _astarted(frames)
            except BaseException:
                await _aclose(frames)
                raise
            held = _AsyncHold(frames)
            mark, pgid = s.mark, s.pgid
        else:
            k = await self._calls.start(
                self.name,
                job,
                command,
                args,
                cwd=cwd,
                label=label,
                name=name,
                retain_bytes=retain_bytes,
                env=env,
                stdin_open=stdin,
                heartbeat_seconds=heartbeat_seconds,
                pty=pty,
                idempotency_key=idempotency_key,
            )
            mark, pgid = k.mark, k.pgid
        cls = AsyncJob if pty is None else AsyncPtyJob
        return cls(
            self._calls,
            self.name,
            job,
            mark,
            pgid,
            0,
            stdin or pty is not None,
            None if pty is None else Term(pty.cols, pty.rows),
            held,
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
