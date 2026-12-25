"""A job handle: the job's id and mark, and how far this handle has read and written.

It holds no connection, but for a ``hold=True`` start's.

Every call names the incarnation (``mark``), so an id that was reused is ``JobGoneError`` and the new
job is not touched.
"""

from __future__ import annotations

import os
import re
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Final, Literal, Never, Self, TypeVar, overload

from .. import _api, _text
from .. import _kernel as K
from .._args import Duration, bounded, count, is_a, limit, seconds, text
from .._compat import for_async as compat
from .._match import Matcher
from ..errors import (
    ConflictError,
    EndedBeforeOutputError,
    ExecdError,
    InvalidRequestError,
    InvalidTypeError,
    JobFailedError,
    JobGoneError,
    JobRunningError,
    OutputLostError,
    OutputTooLargeError,
    ProtocolError,
    StdinTimeoutError,
    SurvivorsError,
    WaitTimeoutError,
)
from ..models import (
    Chunk,
    Collected,
    JobEnd,
    JobExited,
    JobInfo,
    JobLost,
    JobState,
    Notify,
    PtyInfo,
    PtySize,
    SignalName,
    StdinWritten,
    Survivor,
)
from .follow import (
    Attach,
    Ended,
    Event,
    Gap,
    OnReconnecting,
    Output,
    Term,
    follow,
    write_stdin,
)
from .reading import AsyncReading
from .transport import SILENCE, AsyncTransport

A = TypeVar("A")
F = TypeVar("F")

#: The most output ``collect`` holds, unless ``max_bytes`` says otherwise: as ``exec``.
MAX_COLLECT: Final = 16 * 1024 * 1024
#: How much of the end of the output ``EndedBeforeOutputError`` carries, in characters.
OUTPUT_TAIL: Final = 4096
#: How long a passed stdin write may take to learn how much the job took.
_ASK_LIMIT: Final = 5.0

#: pyright names a misspelt keyword of an overloaded call only when one overload takes any keyword:
#: the last of each, which no right call reaches. mypy names it without one, and reads ``MYPY`` as true.
MYPY = False

Gaps = Literal["report", "error"]
"""What lost output does: ``report`` it as a ``Chunk`` with ``gap``, or raise."""
#: The signals ``send_signal`` sends: names, never numbers.
SIGNALS: Final[tuple[SignalName, ...]] = (
    "SIGHUP",
    "SIGINT",
    "SIGQUIT",
    "SIGUSR1",
    "SIGUSR2",
    "SIGTERM",
    "SIGKILL",
)


def refuse(unknown: dict[str, Never]) -> None:
    """A keyword that an overloaded call does not have."""
    if unknown:
        raise InvalidTypeError(f"unexpected keyword argument {next(iter(unknown))!r}")


def beat(heartbeat: Duration | None) -> int | None:
    """``heartbeat`` in the whole seconds the request carries."""
    s = bounded(heartbeat, "heartbeat")
    if s is None:
        return None
    if not (s.is_integer() and 1 <= s <= 240):
        raise InvalidRequestError("heartbeat must be a whole number of seconds from 1 to 240")
    return int(s)


def check_size(size: PtySize) -> PtySize:
    if not is_a(size, PtySize):
        raise InvalidTypeError("pty is a PtySize")
    for n in (size.cols, size.rows):
        if not 1 <= count(n, "cols and rows") <= 1024:
            raise InvalidRequestError("cols and rows are whole numbers from 1 to 1024")
    return size


def grace_ms(grace: Duration | None) -> int:
    s = bounded(grace, "grace")
    return K.KILL_GRACE_MS if s is None else round(s * 1000)


def _when(epoch: int) -> datetime | None:
    return K.instant(epoch) if epoch else None


_STATES: Final[dict[str, JobState]] = {
    "running": "running",
    "exited": "exited",
    "ended": "ended",
    "lost": "lost",
    "gone": "lost",
}


def info_of(row: _api.Job) -> JobInfo:
    state: JobState = _STATES.get(row.state, "unknown")
    end: JobEnd | None = None
    if state == "lost":
        end = JobLost(_when(row.ended))
    elif row.code is not None:
        end = K.end_of(row.code, row.signal, row.ended)
    pty = row.pty
    return JobInfo(
        id=row.id,
        state=state,
        api_state=row.state,
        mark=row.mark,
        command=row.command,
        args=tuple(row.args),
        label=row.label,
        name=row.name,
        run=row.run,
        pty=None
        if pty is None or pty.cols is None or pty.rows is None
        else PtyInfo(pty.cols, pty.rows, pty.open is not False),
        end=end,
        started_at=K.instant(row.started),
        ended_at=_when(row.ended),
        kept=row.kept,
        num=row.num,
        kind=row.kind,
        seen=row.seen,
        output_start=row.output_start,
        output_end=row.output_end,
    )


def _succeeded(job: str, end: JobEnd, output: bytes = b"", stderr: bytes = b"") -> None:
    if not (isinstance(end, JobExited) and end.exit_code == 0):
        raise JobFailedError(job_id=job, end=end, output=output, stderr=stderr)


async def ask(
    transport: AsyncTransport, job: str, op: _api.Operation[A, F], *, silence: float = SILENCE
) -> A:
    """An operation on one job: a refusal that says the job is gone names it."""
    try:
        return await transport.send(op, silence=silence)
    except JobGoneError as e:
        raise JobGoneError(
            f"job {job}: {e.message}", job_id=job, code=e.code, status=e.status
        ) from None


# ---- stdin -------------------------------------------------------------------------------------


@dataclass(slots=True)
class _Line:
    """The writes queued together: when one fails, those behind it send nothing."""

    failed: BaseException | None = None


class AsyncJobStdin:
    """The job's stdin, as ``job.stdin``.

    Writes go one at a time, in the order they were called. When ``write`` or ``close`` fails,
    those already queued behind it fail with ``ConflictError`` and send nothing: no byte follows a
    hole. The order is this handle's; two handles of one job still collide. One write is at most
    128 KiB.
    """

    def __init__(
        self, transport: AsyncTransport, scope: str, job: str, mark: str, *, fresh: bool
    ) -> None:
        """Make the job's stdin. The job handle does.

        Args:
            transport: The connection it sends on.
            scope: The job's scope.
            job: Its id.
            mark: What tells it from another job of the same id.
            fresh: Whether nothing was written to it yet.
        """
        self._transport = transport
        self._scope = scope
        self._id = job
        self._mark = mark
        #: The job's stdin position; ``None``: not known, so it is asked before it is used.
        self._written: int | None = 0 if fresh else None
        self._lock = compat.Lock()
        self._line = _Line()

    async def write(self, data: bytes | str, *, timeout: Duration | None = None) -> None:
        """Append ``data`` at the position this handle has reached.

        Args:
            data: Bytes, or text sent as UTF-8.
            timeout: The limit, waiting for the writes before included. Left out, or
                ``math.inf``: no limit.

        Raises:
            StdinTimeoutError: The limit passed; ``written`` says what the job took of this write.
            StdinClosedError: The job takes no more input.
        """
        try:
            raw = _input(data)
            await self._queued(raw, eof=False, timeout=timeout)
        finally:
            data = raw = b""

    async def close(self, *, timeout: Duration | None = None) -> None:
        """Close the job's stdin.

        Args:
            timeout: As for ``write``. Left out, or ``math.inf``: no limit.

        Raises:
            StdinTimeoutError: The limit passed.
        """
        await self._queued(b"", eof=True, timeout=timeout)

    async def write_at(
        self, at: int, data: bytes | str, *, eof: bool = False, timeout: Duration | None = None
    ) -> StdinWritten:
        """Write at a position of your own: the bytes the job already has are skipped.

        Args:
            at: The stdin position of the first byte of ``data``.
            data: Bytes, or text sent as UTF-8.
            eof: Close stdin after it. Left out, it stays open.
            timeout: As for ``write``. Left out, or ``math.inf``: no limit.

        Returns:
            The job's stdin position, and whether it is closed.

        Raises:
            StdinGapError: The bytes before ``at`` never came.
            StdinTimeoutError: The limit passed.
            StdinClosedError: The job takes no more input.
        """
        try:
            count(at, "at")
            raw = _input(data)
            limit = K.Limit(seconds(timeout, "timeout"))
            await self._take(limit)
            try:
                return await self._send(at, raw, eof=eof, limit=limit)
            finally:
                self._lock.release()
        finally:
            data = raw = b""

    async def position(self, *, timeout: Duration | None = None) -> int:
        """Ask how many bytes of stdin the job has taken.

        Args:
            timeout: As for ``write``. Left out, or ``math.inf``: no limit.

        Returns:
            The position.
        """
        limit = K.Limit(seconds(timeout, "timeout"))
        await self._take(limit)
        try:
            return await self._position(limit)
        finally:
            self._lock.release()

    async def _take(self, limit: K.Limit) -> None:
        if not await self._lock.acquire(limit.at):
            raise StdinTimeoutError(
                f"job {self._id} stdin: the time limit passed waiting for the writes before",
                written=0,
            )

    async def _queued(self, data: bytes, *, eof: bool, timeout: Duration | None) -> None:
        line = self._line
        try:
            limit = K.Limit(seconds(timeout, "timeout"))
            await self._take(limit)
            try:
                if line.failed is not None:
                    raise ConflictError(
                        f"job {self._id} stdin: not sent, because a write before it failed "
                        "and these bytes would follow a hole"
                    ) from line.failed
                await self._send(await self._position(limit), data, eof=eof, limit=limit)
            finally:
                self._lock.release()
        except BaseException as e:
            data = b""
            if self._line is line:
                # What is called from now on is called knowing of this failure.
                line.failed = e
                self._line = _Line()
            raise

    async def _position(self, limit: K.Limit) -> int:
        if self._written is not None:
            return self._written
        return (await self._send(0, b"", eof=False, limit=limit)).written

    async def _send(self, at: int, data: bytes, *, eof: bool, limit: K.Limit) -> StdinWritten:
        length = len(data)
        try:
            # A cancel or Ctrl-C leaves it unknown: the next write asks, and never guesses.
            self._written = None
            out = await write_stdin(
                self._transport, self._scope, self._id, self._mark, at, data, eof=eof, limit=limit
            )
        finally:
            data = b""
        if not out.unknown:
            self._written = out.written
        if out.expired:
            if not out.sent:
                raise StdinTimeoutError(
                    f"job {self._id} stdin: the time limit passed before anything was sent",
                    written=0,
                )
            if self._written is None and (length or eof):
                self._written = await self._learn()
            if self._written is None:
                raise StdinTimeoutError(
                    f"job {self._id} stdin: the time limit passed, and how much the job took "
                    "is not known",
                    written=0,
                )
            took = max(0, min(length, self._written - at))
            raise StdinTimeoutError(
                f"job {self._id} stdin: the time limit passed; the job took {took} of {length} bytes",
                written=took,
            )
        if out.error is not None:
            raise out.error
        if out.written is None:
            raise ProtocolError(f"job {self._id} stdin: the write ended with no position")
        return StdinWritten(out.written, out.closed)

    async def _learn(self) -> int | None:
        try:
            out = await write_stdin(
                self._transport,
                self._scope,
                self._id,
                self._mark,
                0,
                b"",
                eof=False,
                limit=K.Limit(_ASK_LIMIT),
            )
        except ExecdError:
            return None
        return None if out.unknown or out.expired or out.error else out.written


def _input(data: bytes | str) -> bytes:
    """``data`` as bytes of the client's own: the caller's buffer is theirs again at once."""
    if isinstance(data, str):
        try:
            return data.encode("utf-8")
        except UnicodeError:
            # The exception holds the text, which may be a secret.
            raise InvalidRequestError("stdin holds text that is not UTF-8") from None
    if not is_a(data, (bytes, bytearray, memoryview)):
        data = b""
        raise InvalidTypeError("stdin is bytes or a str")
    return bytes(memoryview(data))


# ---- a held start ------------------------------------------------------------------------------


class Holding:
    """The stream a ``hold=True`` start keeps open, read beside the caller and discarded.

    The job lives as long as it does, until ``keep``.
    """

    def __init__(self, frames: AsyncGenerator[list[Event]]) -> None:
        #: The process that owns the job: a forked child's exit must not kill it.
        self.owner: int = os.getpid()
        self._frames = frames
        self._released = False
        self._task = compat.background(self._drain)

    async def _drain(self) -> None:
        try:
            async for _ in self._frames:
                if self._released:
                    break
        except Exception:
            # The stream ended or broke: the sandbox decides what became of the job, and the
            # handle's next call says so.
            pass
        finally:
            await self._frames.aclose()

    def release(self) -> None:
        self._released = True
        self._task.stop()


# ---- the handle --------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _Text:
    """What a handle's text reading holds, and the output offset that is true of."""

    upto: int
    stdout: _text.Held = field(default_factory=_text.Held)
    stderr: _text.Held = field(default_factory=_text.Held)

    def after_gap(self) -> _Text:
        """A character held across a gap has lost its end."""
        return _Text(
            self.upto,
            _text.Held(begun=self.stdout.begun),
            _text.Held(begun=self.stderr.begun),
        )


class AsyncJob:
    """A handle to one job: a ``PipedJob`` or a ``PtyJob``.

    It holds no connection, but for a ``hold=True`` start's. Leaving ``output`` early, or dropping
    the handle, never kills the job. As a context manager it kills a job that is still held
    (``hold=True`` and not kept).

    Attributes:
        scope: The scope the job is in.
        stdin: The job's stdin.
    """

    def __init__(
        self,
        transport: AsyncTransport,
        scope: str,
        job: str,
        *,
        mark: str,
        pid: int = 0,
        position: int = 0,
        fresh_stdin: bool = False,
        term: Term | None = None,
        holding: Holding | None = None,
    ) -> None:
        """Make a handle. ``jobs.start`` and ``jobs.get`` do; a caller does not.

        Args:
            transport: The connection it sends on.
            scope: The job's scope.
            job: Its id.
            mark: What tells it from another job of the same id.
            pid: Its process id; 0 when not yet known.
            position: The end of its stdin.
            fresh_stdin: Whether nothing was written to stdin yet.
            term: The client's own. The terminal, for a PTY job.
            holding: The client's own. What keeps a held job alive.
        """
        self._transport = transport
        self.scope: Final = scope
        self._id = job
        self._mark = mark
        self._pid = pid
        self._position = position
        self._term = term
        self._end: JobEnd | None = None
        self._text: _Text | None = None
        self._holding = holding
        self.stdin: Final = AsyncJobStdin(transport, scope, job, mark, fresh=fresh_stdin)

    def __repr__(self) -> str:
        return f"{type(self).__name__}(id={self.id!r}, scope={self.scope!r})"

    @property
    def id(self) -> str:
        """The job's id."""
        return self._id

    @property
    def mark(self) -> str:
        """Which incarnation of the id this handle names."""
        return self._mark

    @property
    def pid(self) -> int:
        """The job's process group; 0 for a handle from ``get`` or ``resume``."""
        return self._pid

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        holding = self._holding
        if holding is None or holding.owner != os.getpid():
            return
        try:
            await self.kill()
        finally:
            self._holding = None
            holding.release()

    @property
    def position(self) -> int:
        """The furthest byte offset of the output this handle has given."""
        return self._position

    @property
    def cursor(self) -> str:
        """Where this handle has read to, as a string to keep: ``jobs.resume`` goes on from it."""
        k = K.load()
        state = k.state_for_attach(self.mark, self._resume(), K.Policy())
        return k.cursor_of(state, self.scope, self.id)

    def _resume(self) -> int:
        """Where to read on from so that nothing is lost.

        That is before any byte held for a character that is not whole.

        Returns:
            The offset to resume at.
        """
        text = self._text
        if text is None or text.upto != self._position:
            return self._position
        held = [h.at for h in (text.stdout, text.stderr) if h.data]
        return min([self._position, *held])

    def _advance(self, end: int) -> None:
        if end > self._position:
            self._position = end
            # What is held for a character belongs to the position it was decoded up to.
            self._text = None

    def _stream(self, *, stderr: bool) -> Literal["stdout", "stderr", "pty"]:
        if self._term is not None:
            return "pty"
        return "stderr" if stderr else "stdout"

    def _follow(
        self,
        what: Attach,
        limit: K.Limit,
        heartbeat: int | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> AsyncGenerator[list[Event]]:
        return follow(
            self._transport,
            self.scope,
            self.id,
            what,
            limit=limit,
            heartbeat=heartbeat,
            on_reconnecting=on_reconnecting,
        )

    # ---- output ----

    @overload
    def output(
        self,
        *,
        text: Literal[False] = False,
        offset: int | Literal["seen"] | None = None,
        gaps: Gaps = "report",
        heartbeat: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> AsyncReading[Chunk[bytes]]: ...

    @overload
    def output(
        self,
        *,
        text: Literal[True],
        offset: int | Literal["seen"] | None = None,
        gaps: Gaps = "report",
        heartbeat: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> AsyncReading[Chunk[str]]: ...

    @overload
    def output(
        self,
        *,
        text: bool,
        offset: int | Literal["seen"] | None = None,
        gaps: Gaps = "report",
        heartbeat: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> AsyncReading[Chunk[bytes]] | AsyncReading[Chunk[str]]: ...

    if not MYPY:

        @overload
        def output(
            self,
            *,
            text: bool = False,
            offset: int | Literal["seen"] | None = None,
            gaps: Gaps = "report",
            heartbeat: Duration | None = None,
            on_reconnecting: OnReconnecting | None = None,
            **unknown: Never,
        ) -> AsyncReading[Chunk[bytes]] | AsyncReading[Chunk[str]]: ...

    def output(
        self,
        *,
        text: bool = False,
        offset: int | Literal["seen"] | None = None,
        gaps: Gaps = "report",
        heartbeat: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
        **unknown: Never,
    ) -> AsyncReading[Chunk[bytes]] | AsyncReading[Chunk[str]]:
        """Read the job's output as it comes, to its end.

        A cut stream is reopened where it stopped. Leaving the loop detaches; the job runs on.

        Example:
            ```python
            async for chunk in job.output(text=True):
                print(chunk.data, end="")
            ```

        Args:
            text: Give ``str``, each stream decoded by itself; offsets stay byte offsets. Left out,
                ``bytes``.
            offset: The byte offset to start at; ``"seen"`` for what ``mark_seen`` recorded. Left
                out, this handle's ``position``.
            gaps: ``"error"`` raises when output was lost. Left out, ``"report"``: it is
                ``chunk.dropped``.
            heartbeat: How often the sandbox says it is there, a whole number of seconds from 1 to
                240. Left out, every 5 seconds.
            on_reconnecting: Called on each attempt to reconnect. Left out, nothing is.
            **unknown: None: any other keyword is refused.

        Returns:
            The chunks, to be iterated once.

        Raises:
            OutputLostError: Output was lost and ``gaps="error"``.
            JobGoneError: The job was removed.
        """
        refuse(unknown)
        every = beat(heartbeat)
        if gaps not in ("report", "error"):
            raise InvalidRequestError('gaps is "report" or "error"')
        if isinstance(offset, str):
            if offset != "seen":
                raise InvalidRequestError('offset is a byte offset, or "seen"')
        elif offset is not None:
            count(offset, "offset")
        if text:
            return AsyncReading(self._decoded(offset, gaps, every, on_reconnecting))
        return AsyncReading(self._chunks(offset, gaps, every, on_reconnecting))

    async def _chunks(
        self,
        offset: int | Literal["seen"] | None,
        gaps: Gaps,
        heartbeat: int | None,
        on_reconnecting: OnReconnecting | None,
    ) -> AsyncGenerator[Chunk[bytes]]:
        if offset == "seen":
            start = (await self.info()).seen
        else:
            start = self._resume() if offset is None else offset
        what = Attach(self.mark, start, term=self._term)
        frames = self._follow(what, K.Limit(None), heartbeat, on_reconnecting)
        dropped = 0
        try:
            async for batch in frames:
                for event in batch:
                    if isinstance(event, Output):
                        end = event.at + len(event.data)
                        self._advance(end)
                        yield Chunk(
                            self._stream(stderr=event.stderr), event.data, event.at, end, dropped
                        )
                        dropped = 0
                    elif isinstance(event, Gap):
                        if gaps == "error":
                            raise OutputLostError(
                                f"{event.bytes} bytes of job {self.id}'s output were lost",
                                dropped=event.bytes,
                                offset=self._position,
                            )
                        dropped += event.bytes
                    elif isinstance(event, Ended):
                        self._end = event.end
        finally:
            await frames.aclose()
        if dropped:
            # A gap closed the output with no byte after it: a chunk with no data says so.
            at = self._position
            yield Chunk(self._stream(stderr=False), b"", at, at, dropped)

    async def _decoded(
        self,
        offset: int | Literal["seen"] | None,
        gaps: Gaps,
        heartbeat: int | None,
        on_reconnecting: OnReconnecting | None,
    ) -> AsyncGenerator[Chunk[str]]:
        asked = (await self.info()).seen if offset == "seen" else offset
        # It goes on from the position with the bytes it holds; anywhere else starts before them.
        state = self._text
        if state is None or state.upto != self._position or asked not in (None, self._position):
            state = None
        if asked is None:
            asked = self._position if state else self._resume()
        state = state or _Text(asked)
        chunks = self._chunks(asked, gaps, heartbeat, on_reconnecting)
        try:
            async for chunk in chunks:
                if chunk.dropped:
                    state = state.after_gap()
                text = ""
                if chunk.data:
                    stderr = chunk.stream == "stderr"
                    text, held = _text.step(
                        state.stderr if stderr else state.stdout, chunk.data, chunk.offset
                    )
                    state = (
                        replace(state, upto=chunk.end, stderr=held)
                        if stderr
                        else replace(state, upto=chunk.end, stdout=held)
                    )
                    # Kept before the yield, so a `break` there leaves the handle knowing what
                    # it holds.
                    if chunk.end == self._position:
                        self._text = state
                yield Chunk(chunk.stream, text, chunk.offset, chunk.end, chunk.dropped)
        finally:
            await chunks.aclose()
        for stderr, held in ((False, state.stdout), (True, state.stderr)):
            if rest := _text.end(held):
                state = (
                    replace(state, stderr=_text.Held())
                    if stderr
                    else replace(state, stdout=_text.Held())
                )
                if state.upto == self._position:
                    self._text = state
                at = self._position
                yield Chunk(self._stream(stderr=stderr), rest, at, at, 0)

    # ---- the end ----

    async def wait(
        self,
        *,
        timeout: Duration | None = None,
        check: bool = False,
        remove: bool = False,
        heartbeat: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> JobEnd:
        """Wait for the job to end. It reads no output and never kills.

        Example:
            ```python
            end = await job.wait(timeout=60)
            ```

        Args:
            timeout: How long to wait; the job runs on past it. Left out, or ``math.inf``: no limit.
            check: Raise for any end but exit 0. Left out, the end says.
            remove: Delete the job once its end was taken. Left out, it stays.
            heartbeat: As for ``output``. Left out, every 5 seconds.
            on_reconnecting: Called on each attempt to reconnect. Left out, nothing is.

        Returns:
            How the job ended.

        Raises:
            WaitTimeoutError: ``timeout`` passed.
            JobFailedError: ``check`` is set and the job did not exit 0.
            JobGoneError: The job was removed.
        """
        end = self._end
        if end is None or remove:
            limit = K.Limit(seconds(timeout, "timeout"))
            what = Attach(self.mark, output=False, remove=remove, term=self._term)
            frames = self._follow(what, limit, beat(heartbeat), on_reconnecting)
            end = None
            try:
                async for batch in frames:
                    for event in batch:
                        if isinstance(event, Ended):
                            end = event.end
            finally:
                await frames.aclose()
            if end is None:
                raise ProtocolError(f"job {self.id}: the stream ended before the job's end")
            self._end = end
        if check:
            _succeeded(self.id, end)
        return end

    @overload
    async def collect(
        self,
        *,
        text: Literal[False] = False,
        check: bool = False,
        max_bytes: float | None = None,
        timeout: Duration | None = None,
        remove: bool = False,
        offset: int | None = None,
        heartbeat: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> Collected[bytes]: ...

    @overload
    async def collect(
        self,
        *,
        text: Literal[True],
        check: bool = False,
        max_bytes: float | None = None,
        timeout: Duration | None = None,
        remove: bool = False,
        offset: int | None = None,
        heartbeat: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> Collected[str]: ...

    @overload
    async def collect(
        self,
        *,
        text: bool,
        check: bool = False,
        max_bytes: float | None = None,
        timeout: Duration | None = None,
        remove: bool = False,
        offset: int | None = None,
        heartbeat: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> Collected[bytes] | Collected[str]: ...

    if not MYPY:

        @overload
        async def collect(
            self,
            *,
            text: bool = False,
            check: bool = False,
            max_bytes: float | None = None,
            timeout: Duration | None = None,
            remove: bool = False,
            offset: int | None = None,
            heartbeat: Duration | None = None,
            on_reconnecting: OnReconnecting | None = None,
            **unknown: Never,
        ) -> Collected[bytes] | Collected[str]: ...

    async def collect(
        self,
        *,
        text: bool = False,
        check: bool = False,
        max_bytes: float | None = None,
        timeout: Duration | None = None,
        remove: bool = False,
        offset: int | None = None,
        heartbeat: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
        **unknown: Never,
    ) -> Collected[bytes] | Collected[str]:
        """Read the rest of the output and wait for the end.

        Example:
            ```python
            done = await job.collect(text=True)
            print(done.stdout)
            ```

        Args:
            text: Give ``str``. Left out, ``bytes``.
            check: Raise for any end but exit 0. Left out, ``end`` says.
            max_bytes: The most output to hold; ``math.inf``: no limit. Left out, 16 MiB.
            timeout: The limit; the job runs on past it. Left out, or ``math.inf``: no limit.
            remove: Delete the job once everything was taken. Left out, it stays.
            offset: The byte offset to start at. Left out, this handle's ``position``.
            heartbeat: As for ``output``. Left out, every 5 seconds.
            on_reconnecting: Called on each attempt to reconnect. Left out, nothing is.
            **unknown: None: any other keyword is refused.

        Returns:
            The output and the end.

        Raises:
            OutputTooLargeError: Over ``max_bytes``. It carries what was read; the job is not
                removed.
            WaitTimeoutError: ``timeout`` passed.
            JobFailedError: ``check`` is set and the job did not exit 0.
        """
        refuse(unknown)
        deadline = K.Limit(seconds(timeout, "timeout"))
        given = limit(max_bytes, "max_bytes")
        most = MAX_COLLECT if given is None else given
        start = self._resume() if offset is None else count(offset, "offset")
        what = Attach(self.mark, start, remove=remove, term=self._term)
        got = _Gathered(start)
        end: JobEnd | None = None
        frames = self._follow(what, deadline, beat(heartbeat), on_reconnecting)
        try:
            async for batch in frames:
                for event in batch:
                    if isinstance(event, Output):
                        if got.size + len(event.data) > most:
                            raise got.too_large(self.id, most)
                        got.add(event)
                        self._advance(event.at + len(event.data))
                    elif isinstance(event, Gap):
                        got.gap(event.bytes)
                    elif isinstance(event, Ended):
                        end = event.end
        finally:
            await frames.aclose()
        if end is None:
            raise ProtocolError(f"job {self.id}: the stream ended before the job's end")
        self._end = end
        if check:
            read = got.bytes_(end)
            _succeeded(self.id, end, read.output, read.stderr)
        return got.text(end) if text else got.bytes_(end)

    @overload
    async def wait_for_output(
        self,
        pattern: str,
        *,
        timeout: Duration | None = None,
        heartbeat: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> str: ...

    @overload
    async def wait_for_output(
        self,
        pattern: re.Pattern[str],
        *,
        timeout: Duration | None = None,
        heartbeat: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> re.Match[str]: ...

    if not MYPY:

        @overload
        async def wait_for_output(
            self,
            pattern: str,
            *,
            timeout: Duration | None = None,
            heartbeat: Duration | None = None,
            on_reconnecting: OnReconnecting | None = None,
            **unknown: Never,
        ) -> str: ...

    async def wait_for_output(
        self,
        pattern: str | re.Pattern[str],
        *,
        timeout: Duration | None = None,
        heartbeat: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
        **unknown: Never,
    ) -> str | re.Match[str]:
        r"""Wait until the job has printed ``pattern`` on stdout or stderr.

        Each is searched by itself as UTF-8, from the oldest output still kept. It leaves
        ``position`` alone and never kills. A string is found however the output is cut. A compiled
        pattern is matched against output as it arrives, so ``$`` is the end of what has arrived
        (end a pattern with ``\n`` to wait for a line), and a match over 16384 characters may be
        missed.

        Example:
            ```python
            await server.wait_for_output("listening", timeout=30)
            ```

        Args:
            pattern: A string, or a compiled pattern over ``str``.
            timeout: How long to wait; the job runs on past it. Left out, or ``math.inf``: no limit.
            heartbeat: As for ``output``. Left out, every 5 seconds.
            on_reconnecting: Called on each attempt to reconnect. Left out, nothing is.
            **unknown: None: any other keyword is refused.

        Returns:
            The string, or the match of the compiled pattern.

        Raises:
            EndedBeforeOutputError: The job ended first.
            WaitTimeoutError: ``timeout`` passed.
        """
        refuse(unknown)
        limit = K.Limit(seconds(timeout, "timeout"))
        search = _Search(pattern)
        what = Attach(self.mark, term=self._term)
        frames = self._follow(what, limit, beat(heartbeat), on_reconnecting)
        try:
            async for batch in frames:
                if found := search.take(batch):
                    return found
        except WaitTimeoutError:
            raise WaitTimeoutError(f"job {self.id} did not print {search.what} in time") from None
        finally:
            await frames.aclose()
        if search.end is None:
            raise ProtocolError(f"job {self.id}: the stream ended before the job's end")
        self._end = search.end
        if found := search.finish():
            return found
        raise EndedBeforeOutputError(
            job_id=self.id,
            what=search.what,
            end=search.end,
            output=search.tail,
            dropped=search.dropped,
        )

    # ---- the job ----

    async def _row(self) -> _api.Job:
        row = await ask(self._transport, self.id, _api.get_job(self.id, scope=self.scope))
        if row.mark != self.mark:
            raise JobGoneError(
                f"job {self.id}: the id names another job now",
                job_id=self.id,
                code="mark_mismatch",
            )
        return row

    async def info(self) -> JobInfo:
        """Ask for the job as the sandbox has it now.

        Returns:
            Its state and what it was started with.

        Raises:
            JobGoneError: The job was removed.
        """
        return info_of(await self._row())

    async def kill(
        self, *, grace: Duration | None = None, remove: bool = False
    ) -> tuple[Survivor, ...]:
        """Stop the job and what it spawned: SIGTERM, a grace, SIGKILL.

        An ended or removed job is left as it is.

        Args:
            grace: The time between the two signals. Left out, 0.3 seconds. There is no limit
                that is none: ``math.inf`` is refused.
            remove: Delete the job and its output too. Left out, it stays.

        Returns:
            What survived; empty when everything died.
        """
        wait_ms = grace_ms(grace)
        silence = SILENCE + K.seconds(wait_ms)
        try:
            if remove:
                op = _api.delete_job(self.id, scope=self.scope, grace_ms=wait_ms, mark=self.mark)
                await ask(self._transport, self.id, op, silence=silence)
                return ()
            await self._transport.prove()
            stop = _api.Stop(grace_ms=wait_ms, mark=self.mark)
            left = await ask(
                self._transport,
                self.id,
                _api.stop_job(self.id, stop, scope=self.scope),
                silence=silence,
            )
        except JobGoneError as e:
            if e.code == "job_not_found":
                return ()
            raise
        except SurvivorsError as e:
            return tuple(Survivor(job, pids) for job, pids in e.survivors)
        return tuple(Survivor(s.id, tuple(s.pids)) for s in left.survivors)

    async def send_signal(self, name: SignalName) -> bool:
        """Send one signal to the job's group.

        Args:
            name: The signal's name, such as ``"SIGINT"``.

        Returns:
            ``False`` if the job was not running.
        """
        if text(name, "name") not in SIGNALS:
            raise InvalidRequestError(f"unknown signal: one of {', '.join(SIGNALS)}")
        await self._transport.prove()
        signal = _api.Signal(signal=name, mark=self.mark)
        try:
            await ask(self._transport, self.id, _api.signal_job(self.id, signal, scope=self.scope))
        except JobGoneError as e:
            if e.code == "job_not_found":
                return False
            raise
        except ConflictError:
            return False
        return True

    async def remove(self) -> None:
        """Delete the job and its output. A job that is not there is no error.

        Raises:
            JobRunningError: The job is running: kill it first.
        """
        try:
            row = await self._row()
            if info_of(row).state not in ("ended", "lost"):
                raise JobRunningError(f"job {self.id} is running: kill it first", job_id=self.id)
            op = _api.delete_job(self.id, scope=self.scope, mark=self.mark)
            await ask(self._transport, self.id, op)
        except JobGoneError as e:
            if e.code != "job_not_found":
                raise

    async def keep(
        self,
        *,
        num: int | None = None,
        kind: str | None = None,
        seen: int | None = None,
        notify: Notify | None = None,
    ) -> None:
        """Give the job to the sandbox for good. A held job then outlives this handle.

        Args:
            num: A number of yours for it. Left out, as it was.
            kind: A kind of yours for it. Left out, as it was.
            seen: The offset of the output a person has been shown. Left out, as it was.
            notify: Where to report its changes. Left out, nowhere.
        """
        to: _api.JobPatchNotify | None = None
        patch: _api.JobPatch | None = None
        try:
            to = None if notify is None else _api.JobPatchNotify(url=notify.url, token=notify.token)
            patch = _api.JobPatch(
                kept=True,
                notify=to,
                num=None if num is None else count(num, "num"),
                kind=kind,
                seen=None if seen is None else count(seen, "seen"),
                mark=self.mark,
            )
            op = _api.patch_job(self.id, patch, scope=self.scope)
        finally:
            notify = to = patch = None
        await ask(self._transport, self.id, op)
        # Only after the sandbox has it: a stream closed first would kill the job.
        if self._holding is not None:
            self._holding.release()
            self._holding = None

    async def mark_seen(self, offset: int) -> None:
        """Record how far a person has been shown the output.

        Args:
            offset: The byte offset after what was shown.
        """
        patch = _api.JobPatch(seen=count(offset, "offset"), mark=self.mark)
        await ask(self._transport, self.id, _api.patch_job(self.id, patch, scope=self.scope))


class AsyncPipedJob(AsyncJob):
    """A job on pipes: stdout and stderr apart."""


class AsyncPtyJob(AsyncJob):
    """A job on a terminal: its output is one stream, ``"pty"``, and stdin is the terminal's input."""

    async def resize(self, cols: int, rows: int) -> None:
        """Set the terminal's size. It is also the size every later stream of this handle sends.

        Args:
            cols: The width, from 1 to 1024.
            rows: The height, from 1 to 1024.
        """
        check_size(PtySize(cols, rows))
        if self._term is not None:
            self._term.cols, self._term.rows = cols, rows
        # Asked of the kernel as a handle with no stream: what to send now.
        k = K.load()
        state = k.state_for_attach("", 0, K.Policy(term=True, cols=cols, rows=rows))
        _, actions = k.step(state, K.Event.resize(cols, rows), K.now_ms(), 0)
        for action in actions:
            if isinstance(action, K.Resize):
                size = _api.Pty(cols=action.cols, rows=action.rows)
                patch = _api.JobPatch(pty=size, mark=self.mark)
                op = _api.patch_job(self.id, patch, scope=self.scope)
                await ask(self._transport, self.id, op)


# ---- what collect and a search hold ------------------------------------------------------------


class _Gathered:
    """A job's output as ``collect`` reads it: each piece as it came."""

    def __init__(self, start: int) -> None:
        self.size = 0
        self.dropped = 0
        self._start = start
        #: (bytes, offset, stderr, output was lost before it)
        self._pieces: list[tuple[bytes, int, bool, bool]] = []
        self._gapped = False

    def add(self, piece: Output) -> None:
        self._pieces.append((piece.data, piece.at, piece.stderr, self._gapped))
        self._gapped = False
        self.size += len(piece.data)

    def gap(self, lost: int) -> None:
        self.dropped += lost
        self._gapped = True

    def bytes_(self, end: JobEnd) -> Collected[bytes]:
        ranges: list[tuple[int, int]] = []
        at = 0
        for data, _, stderr, _ in self._pieces:
            if stderr:
                ranges.append((at, len(data)))
            at += len(data)
        output = b"".join(data for data, _, _, _ in self._pieces)
        return Collected(end, output, tuple(ranges), self.dropped)

    def text(self, end: JobEnd) -> Collected[str]:
        held = [_text.Held(), _text.Held()]
        texts: list[str] = []
        ranges: list[tuple[int, int]] = []
        at = 0

        def put(text: str, *, stderr: bool) -> None:
            nonlocal at
            if stderr and text:
                ranges.append((at, len(text)))
            texts.append(text)
            at += len(text)

        for data, offset, stderr, gapped in self._pieces:
            if gapped:
                held = [_text.Held(begun=h.begun) for h in held]
            text, held[stderr] = _text.step(held[stderr], data, offset)
            put(text, stderr=stderr)
        for stderr in (False, True):
            put(_text.end(held[stderr]), stderr=stderr)
        return Collected(end, "".join(texts), tuple(ranges), self.dropped)

    def too_large(self, job: str, most: float) -> OutputTooLargeError:
        read = self.bytes_(JobLost())
        return OutputTooLargeError(
            f"job {job}: its output passed the {most}-byte limit of collect; the job is untouched. "
            "Raise max_bytes, or read it with output",
            output=read.output,
            stdout=read.stdout,
            stderr=read.stderr,
            dropped=self.dropped,
        )


def _check_pattern(pattern: str | re.Pattern[str]) -> None:
    """For a caller without a checker: a pattern over ``bytes`` would fail only once output came."""
    refusal = "wait for a non-empty str or a pattern compiled from one"
    if isinstance(pattern, str):
        if not pattern:
            raise InvalidRequestError(refusal)
        return
    try:
        # A pattern over bytes refuses a str; anything else has no ``search``.
        pattern.search("")
    except (TypeError, AttributeError):
        raise InvalidTypeError(refusal) from None


class _Search:
    """One ``wait_for_output``: stdout and stderr searched each by itself, once for each read."""

    def __init__(self, pattern: str | re.Pattern[str]) -> None:
        _check_pattern(pattern)
        self.what = repr(pattern[:200] if isinstance(pattern, str) else pattern.pattern[:200])
        self._matchers = (Matcher(pattern), Matcher(pattern))
        self._held = [_text.Held(), _text.Held()]
        self.tail = ""
        self.dropped = 0
        self.end: JobEnd | None = None

    def take(self, batch: list[Event]) -> str | re.Match[str] | None:
        arrived: tuple[list[str], list[str]] = ([], [])
        order: list[str] = []
        for event in batch:
            if isinstance(event, Output):
                stderr = event.stderr
                text, self._held[stderr] = _text.step(self._held[stderr], event.data, event.at)
                arrived[stderr].append(text)
                order.append(text)
            elif isinstance(event, Gap):
                # What came before the gap is searched by itself.
                if found := self._push(arrived):
                    return found
                for texts in arrived:
                    texts.clear()
                self.dropped += event.bytes
                for matcher in self._matchers:
                    matcher.gap()
                self._held = [_text.Held(), _text.Held()]
            elif isinstance(event, Ended):
                self.end = event.end
        if order:
            self.tail = (self.tail + "".join(order))[-OUTPUT_TAIL:]
        return self._push(arrived)

    def _push(self, arrived: tuple[list[str], list[str]]) -> str | re.Match[str] | None:
        for matcher, texts in zip(self._matchers, arrived, strict=True):
            if texts and (found := matcher.push("".join(texts))) is not None:
                return found
        return None

    def finish(self) -> str | re.Match[str] | None:
        """What the last, unfinished character makes."""
        for matcher, held in zip(self._matchers, self._held, strict=True):
            if (rest := _text.end(held)) and (found := matcher.push(rest)) is not None:
                return found
        return None
