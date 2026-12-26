"""The shell of the job kernel: held streams followed across cuts, and stdin writes.

The kernel is ``crates/job-client``, proven in Verus.

Each is one loop: step the kernel, do what it says through the transport, feed it what happened. No
status table, offset sum, retry count or time constant lives here; ``tests/test_no_decision.py`` fails
if one does. The only decisions a line makes are which fact an exception or an answer is, and which
error class a kernel fault is.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Callable, Iterator
from dataclasses import dataclass, replace
from typing import Never, TypeVar

from .. import _api
from .. import _kernel as K
from .._compat import for_async as compat
from ..errors import (
    UNREADABLE,
    AuthError,
    ConnectError,
    DiskFullError,
    ExecdError,
    InvalidRequestError,
    JobExistsError,
    JobGoneError,
    KeyConflictError,
    NotOfferedError,
    ProtocolError,
    RequestTimeoutError,
    SandboxGoneError,
    SessionEndedError,
    StdinClosedError,
    StdinGapError,
    StdinTakenError,
    TerminalStalledError,
    TransportError,
    WaitTimeoutError,
    from_elsewhere,
)
from ..models import JobEnd, Reconnecting
from .transport import MAX_ANSWER, AsyncStream, AsyncTransport, Refusal

OnReconnecting = Callable[[Reconnecting], object]
"""Called each time a lost connection is tried again."""

A = TypeVar("A")
#: How a line of any job stream is decoded.
_FRAME = _api.read_job_output("any").frame


# ---- what a stream says ------------------------------------------------------------------------


@dataclass(slots=True)
class Started:
    mark: str
    pid: int
    stdin: bool
    name: str | None
    run: int | None


@dataclass(slots=True)
class Attached:
    """A stream opened on the job: which incarnation, and the offset it starts at."""

    mark: str
    offset: int


@dataclass(slots=True)
class Output:
    data: bytes
    stderr: bool
    #: The offset of its first byte.
    at: int


@dataclass(slots=True)
class Gap:
    bytes: int


@dataclass(slots=True)
class Ended:
    end: JobEnd


Event = Attached | Started | Output | Gap | Ended


# ---- what to follow ----------------------------------------------------------------------------


@dataclass(slots=True)
class Term:
    """The latest size a terminal handle set.

    It is shared by the handle and every stream it follows with (0 and 0: none known).
    """

    cols: int = 0
    rows: int = 0


@dataclass(frozen=True, slots=True)
class Launch:
    """A job to start.

    ``op`` is the whole request, made once: every send of it carries the same key.
    """

    op: _api.Operation[_api.JobStarted, _api.Frame]
    key: str
    name: str | None
    hold: bool
    stdin: bool
    cols: int = 0
    rows: int = 0


@dataclass(frozen=True, slots=True)
class Attach:
    """A job to follow from ``offset``: the incarnation ``mark``."""

    mark: str
    offset: int = 0
    output: bool = True
    #: Remove this incarnation once its end was taken.
    remove: bool = False
    term: Term | None = None


def _policy(what: Launch | Attach, beat: int) -> K.Policy:
    if isinstance(what, Launch):
        return K.Policy(
            stdin_open=what.stdin,
            pty_open=bool(what.cols),
            key_sent=True,
            kept=not what.hold,
            beat_s=beat,
            cols=what.cols,
            rows=what.rows,
        )
    term = what.term
    return K.Policy(
        watch=not what.output,
        remove_on_exit=what.remove,
        beat_s=beat,
        term=term is not None,
        cols=term.cols if term else 0,
        rows=term.rows if term else 0,
    )


# ---- a fault -> an error -----------------------------------------------------------------------


def _fault(
    fault: str, status: int, refused: Refusal | None, note: str, job: str, *, waiting: bool
) -> ExecdError:
    """The error of each of the kernel's faults. It carries what the refusing answer said."""
    said = refused.error if refused else None
    detail = said.message if said else note
    message = f"job {job}: {detail}" if detail else f"job {job}: {fault}"
    code = said.code if said else None
    answered = status or None
    match fault:
        case "job_gone":
            return JobGoneError(message, job_id=job, code=code, status=answered)
        case "job_exists":
            if isinstance(said, KeyConflictError):
                return KeyConflictError(message, job_id=job, code=code, status=answered)
            if said is None or isinstance(said, JobExistsError):
                return JobExistsError(message, job_id=job, code=code, status=answered)
            # Another conflict on a start: the name is taken, or the output kept is over budget.
            return said
        case "disk_full":
            return said or DiskFullError(message, status=answered)
        case "no_pty" | "not_offered":
            return NotOfferedError(
                f"job {job}: the sandbox does not offer what was asked: {detail}"
            )
        case "deadline":
            if waiting:
                return WaitTimeoutError(f"job {job}: the time limit of the wait passed")
            return RequestTimeoutError(f"job {job}: the time limit of the start passed")
        case "transport":
            return ConnectError(message)
        case "auth":
            return said or AuthError(message, status=answered)
        case "sandbox_gone":
            return SandboxGoneError(
                f"job {job}: the sandbox no longer exists ({detail})", status=answered
            )
        case "session_ended":
            return SessionEndedError(
                f"job {job}: the session has ended ({detail})", status=answered
            )
        case _:
            return said or ProtocolError(message)


# ---- a held stream -----------------------------------------------------------------------------


@dataclass(slots=True)
class _Answer:
    """What a request got: the kernel's event, and what it opened or was refused with."""

    event: bytes
    stream: AsyncStream[_api.Frame] | None = None
    #: A whole answer that is not a stream: a kept job's start.
    lines: list[bytes] | None = None
    refused: Refusal | None = None


async def _open(
    transport: AsyncTransport,
    k: K.Kernel,
    op: _api.Operation[A, _api.Frame],
    silence_ms: int,
    deadline: float | None,
    *,
    whole: bool,
) -> _Answer:
    try:
        got = await transport.try_open(op, silence=K.seconds(silence_ms), deadline=deadline)
        if isinstance(got, Refusal):
            if isinstance(got.error, NotOfferedError) or from_elsewhere(got.error):
                raise got.error
            authority = K.authority_of(k, got.status, got.body, transport.sandbox_id or "")
            event = K.Event.answered(got.status, int(got.retry_after or 0), authority)
            return _Answer(event, refused=got)
        if whole:
            try:
                data = await got.read_all(MAX_ANSWER)
            finally:
                await got.aclose()
            return _Answer(K.Event.answered(got.status, 0), lines=[data])
        if got.content_type != "application/x-ndjson":
            await got.aclose()
            raise ProtocolError(f"{transport.label} answered a job stream with something else")
        return _Answer(K.Event.answered(got.status, 0), stream=got)
    except ConnectError:
        return _Answer(K.Event.UNREACHED)
    except (TransportError, RequestTimeoutError):
        return _Answer(K.Event.BROKE)


async def _remove(
    transport: AsyncTransport, scope: str, job: str, mark: str, deadline: float | None
) -> _Answer:
    """Remove the incarnation ``mark``, and what came back as an event."""
    try:
        await transport.send(_api.delete_job(job, scope=scope, mark=mark), deadline=deadline)
    except ConnectError:
        return _Answer(K.Event.UNREACHED)
    except (TransportError, RequestTimeoutError):
        return _Answer(K.Event.BROKE)
    except ExecdError as e:
        if from_elsewhere(e):
            raise
        return _Answer(K.Event.answered(e.status or 0, 0), refused=Refusal(0, e.code, None, e))
    return _Answer(K.Event.succeeded())


async def follow(
    transport: AsyncTransport,
    scope: str,
    job: str,
    what: Launch | Attach,
    *,
    limit: K.Limit,
    heartbeat: int | None = None,
    on_reconnecting: OnReconnecting | None = None,
) -> AsyncGenerator[list[Event]]:
    """The job's events, a list for each read of the stream, to its end.

    Closing it detaches. A start gives ``Started`` first; an end that was taken is ``Ended``, the
    last.

    Yields:
        The events of one read, never an empty list.
    """
    k = K.load()
    policy = _policy(what, heartbeat or 0)
    launch = what if isinstance(what, Launch) else None
    term = what.term if isinstance(what, Attach) else None
    # The incarnation followed, once the kernel named it.
    mark: str | None = None
    if isinstance(what, Launch):
        state = k.state_for_start(K.key(), policy)
    else:
        try:
            state = k.state_for_attach(what.mark, what.offset, policy)
        except ProtocolError as e:
            # The kernel refuses a mark that is not 1 to 32 hex digits: nothing was sent.
            raise InvalidRequestError("a job mark is 1 to 32 hex digits") from e

    stream: AsyncStream[_api.Frame] | None = None
    lines: Iterator[bytes] = iter(())
    batch: list[Event] = []
    line = K.Line(K.Frame.HEARTBEAT)
    refused: Refusal | None = None
    event: bytes | None = K.Event.GO
    # The event after ``event``, when an action asks for two (a wait: the size, then the tick).
    then: bytes | None = None
    try:
        while True:
            from_stream = False
            if limit.passed():
                event = K.Event.DEADLINE
            elif event is None:
                text = next(lines, None)
                if text is None:
                    if batch:
                        yield batch
                        batch = []
                    try:
                        got = await stream.next_lines() if stream else None
                    except (TransportError, RequestTimeoutError):
                        got = None
                    except ProtocolError as e:
                        got, line = [], K.bad_line(e.message)
                        event, from_stream = K.Event.frame(line.frame), True
                    if got:
                        lines = iter(got)
                        text = next(lines, None)
                if event is None:
                    if text is None:
                        event = K.Event.BROKE
                    else:
                        line = K.read_line(text, _FRAME, launch.key if launch else "")
                        event, from_stream = K.Event.frame(line.frame), True
                        text = None
            state, actions = k.step(state, event, K.now_ms(), K.draw())
            event = None
            for a in actions:
                if isinstance(a, K.Deliver):
                    if a.dropped:
                        batch.append(Gap(a.dropped))
                    if line.data is not None:
                        batch.append(Output(line.data, line.stderr, a.at))
                    continue
                if isinstance(a, K.Started):
                    asked = launch.name if launch else None
                    if asked is not None and line.name != asked:
                        # A replayed start: the job the key names has another name, and is left alone.
                        raise KeyConflictError(
                            f"job {job}: the idempotency key started it as {line.name!r}, "
                            f"not {asked!r}",
                            job_id=job,
                        )
                    mark = a.mark
                    # The start's time limit is over: a held stream goes on without one.
                    limit = K.Limit(None)
                    batch.append(Started(a.mark, line.pid, a.stdin, line.name, line.run))
                    continue
                if isinstance(a, K.DeliverExit):
                    if a.dropped:
                        batch.append(Gap(a.dropped))
                    signal = a.signal if a.killed else None
                    batch.append(
                        Ended(K.end_of(a.code, signal, line.ended, oom_killed=line.oom_killed))
                    )
                    yield batch
                    batch = []
                    event = K.Event.EXIT_TAKEN
                    # The end is in hand, so a wait for it is over. A remove is still bounded.
                    if isinstance(what, Attach) and not what.remove:
                        limit = K.Limit(None)
                    continue
                if isinstance(a, K.Attached):
                    mark = a.mark
                    batch.append(Attached(a.mark, a.from_offset))
                    continue
                if isinstance(a, K.ShellExit):
                    continue
                # Everything below waits or fails: what was read is given first.
                if batch:
                    yield batch
                    batch = []
                answer: _Answer | None = None
                if isinstance(a, K.Start) and launch:
                    await transport.prove(limit.at)
                    answer = await _open(
                        transport, k, launch.op, a.silence_ms, limit.at, whole=not launch.hold
                    )
                elif isinstance(a, K.OpenAttach):
                    op = _api.read_job_output(
                        job,
                        scope=scope,
                        offset=a.offset,
                        follow=True,
                        output=False if policy.watch else None,
                        mark=a.mark or None,
                        keepalive_ping_interval=heartbeat,
                    )
                    answer = await _open(transport, k, op, a.silence_ms, limit.at, whole=False)
                elif isinstance(a, K.Remove):
                    answer = await _remove(transport, scope, job, a.mark, limit.at)
                elif isinstance(a, K.CloseStream):
                    if stream:
                        await stream.aclose()
                        stream = None
                    lines = iter(())
                elif isinstance(a, K.Reconnecting):
                    if on_reconnecting:
                        elapsed = K.seconds(K.elapsed_ms(a.since_ms))
                        on_reconnecting(Reconnecting(a.attempts, elapsed))
                elif isinstance(a, K.Kill):
                    # A kept start whose answer was refused: nothing else can name the job.
                    with contextlib.suppress(ExecdError):
                        await transport.send(
                            _api.delete_job(job, scope=scope, grace_ms=K.KILL_GRACE_MS)
                        )
                elif isinstance(a, K.Sleep):
                    await compat.sleep(K.wait_s(a.until_ms, limit.ends_ms))
                    # The wait ends with the handle's latest size, so one set while the stream was
                    # down is the one the reattach sends, and then with the tick.
                    if term is None:
                        event = K.Event.TICK
                    else:
                        event, then = K.Event.resize(term.cols, term.rows), K.Event.TICK
                elif isinstance(a, K.Resize):
                    # A refusal is not the stream's to act on: a job that ended or a terminal that
                    # hung up shows on the stream.
                    patch = _api.JobPatch(pty=_api.Pty(cols=a.cols, rows=a.rows), mark=mark)
                    with contextlib.suppress(ExecdError):
                        await transport.send(
                            _api.patch_job(job, patch, scope=scope), deadline=limit.at
                        )
                elif isinstance(a, K.Fail):
                    note = line.note if from_stream else ""
                    raise _fault(
                        a.fault, a.status, refused, note, job, waiting=isinstance(what, Attach)
                    )
                elif isinstance(a, (K.Finish, K.Detached)):
                    return
                if answer:
                    event, refused = answer.event, answer.refused
                    if answer.stream:
                        stream = answer.stream
                    if answer.lines is not None:
                        lines = iter(answer.lines)
            if event is None and then is not None:
                event, then = then, None
    finally:
        if stream:
            await stream.aclose()


# ---- a stdin write -----------------------------------------------------------------------------

#: The sandbox's words for a stdin refusal, which the kernel reads, by ``/v1``'s codes.
_STDIN_WORDS = {
    "gap": "gap",
    "no_stdin": "the job has no stdin",
    "terminal_hung_up": "the terminal hung up",
    "stdin_closed": "stdin is closed",
    "stale_writer": "another writer has the job's stdin",
}


@dataclass(slots=True)
class Write:
    """How a write came out."""

    #: Where the stream stands after a write that is done; of one that failed, what the refusal said.
    written: int | None = None
    closed: bool = False
    #: The fence its bytes were sent under: the handle's, or what a take gave.
    fence: int | None = None
    #: The caller's time limit passed.
    expired: bool = False
    #: The stream position its first byte went to; ``None``: no byte left.
    start: int | None = None
    #: How many of its bytes the sandbox has said it holds.
    landed: int = 0
    error: ExecdError | None = None

    @property
    def done(self) -> bool:
        return self.error is None and not self.expired


def _write_fault(
    fault: str,
    status: int,
    refused: Refusal | None,
    held: int | None,
    out: Write,
    length: int,
    job: str,
) -> ExecdError:
    said = refused.error if refused else None
    message = f"job {job} stdin: {said.message if said else fault}"
    answered = status or None
    match fault:
        case "job_gone":
            return JobGoneError(message, job_id=job, status=answered)
        case "no_stdin":
            return StdinClosedError(message, code="no_stdin", status=answered)
        case "closed":
            return StdinClosedError(message, written=held, code="stdin_closed", status=answered)
        case "hung_up":
            return StdinClosedError(message, written=held, code="terminal_hung_up", status=answered)
        case "gap":
            return StdinGapError(message, written=held, status=answered)
        case "stale":
            return StdinTakenError(message, written=out.landed, position=held, status=answered)
        case "not_offered":
            return NotOfferedError(
                f"job {job} stdin: the sandbox's execd cannot take a stream over, so a write whose "
                "position is not known is not sent",
                status=answered,
            )
        case "too_large" | "invalid":
            if said:
                return InvalidRequestError(message, code=said.api_code, status=answered)
            return InvalidRequestError(
                f"job {job} stdin: one write is at most {K.WRITE_MAX} bytes and this one is "
                f"{length}, so nothing was sent: write it in pieces"
            )
        case "auth":
            return said or AuthError(message, status=answered)
        case _:
            return said or ProtocolError(message)


@dataclass(slots=True)
class _Wrote:
    """What one send of a write saw."""

    event: bytes
    refused: Refusal | None = None
    #: The request left, or may have.
    sent: bool = True


async def _write_once(
    transport: AsyncTransport,
    op: _api.Operation[_api.StdinResult, Never],
    job: str,
    limit: K.Limit,
) -> _Wrote:
    try:
        await transport.prove(limit.at)
    except (TransportError, RequestTimeoutError):
        return _Wrote(K.WriteEvent.BROKE, sent=False)
    try:
        got = await transport.try_open(op, deadline=limit.at)
        if isinstance(got, Refusal):
            said = got.code
            if from_elsewhere(got.error):
                raise got.error
            if said == "mark_mismatch":
                raise JobGoneError(
                    f"job {job}: the id names another job now", job_id=job, code="mark_mismatch"
                )
            error = got.error
            written = None
            if isinstance(error, (StdinClosedError, StdinGapError, TerminalStalledError)):
                written = error.written
            elif isinstance(error, StdinTakenError):
                written = error.position
            event = K.WriteEvent.answered(
                got.status,
                int(got.retry_after or 0),
                closed=said == "stdin_closed",
                written=written,
                error=_STDIN_WORDS.get(said, ""),
            )
            return _Wrote(event, got)
        try:
            data = await got.read_all(MAX_ANSWER)
        finally:
            await got.aclose()
    except (TransportError, RequestTimeoutError):
        return _Wrote(K.WriteEvent.BROKE)
    try:
        result = op.answer(data)
    except UNREADABLE:
        return _Wrote(K.WriteEvent.answered(got.status, 0))
    closed = result.closed is True
    event = K.WriteEvent.answered(
        got.status, 0, closed=closed, written=result.written, fence=result.fence
    )
    return _Wrote(event)


async def write_stdin(
    transport: AsyncTransport,
    scope: str,
    job: str,
    mark: str | None,
    at: int | None,
    data: bytes,
    *,
    eof: bool,
    limit: K.Limit,
    take: bool = False,
    fence: int | None = None,
) -> Write:
    """Write ``data`` at stdin position ``at``; ``None``: where the stream stands once it is taken.

    A busy sandbox, a cut and a short write are waited out and sent again from the first byte the
    sandbox does not hold. ``take``: first take the stream, so that no earlier write still on its way
    can land. ``fence`` is what this writer's last take was given.

    Returns:
        How the write came out.
    """
    out = Write(fence=fence)
    length = len(data)
    op: _api.Operation[_api.StdinResult, Never] | None = None
    try:
        k = K.load()
        state = k.write_state(at, length, take=take, fence=fence)
        event = K.WriteEvent.GO
        refused: Refusal | None = None
        while True:
            state, actions = k.write_step(state, event, K.now_ms(), K.draw())
            for a in actions:
                if isinstance(a, (K.WriteSend, K.WriteTake)):
                    if limit.passed():
                        event = K.WriteEvent.CLOSE
                        continue
                    wait = limit.server_wait_ms()
                    if isinstance(a, K.WriteTake):
                        op = _api.write_job_stdin(
                            job, scope=scope, take=True, timeout_ms=wait, mark=mark
                        )
                    else:
                        start = a.at if out.start is None else out.start
                        out.landed, out.fence = a.at - start, a.fence
                        op = replace(
                            _api.write_job_stdin(
                                job,
                                scope=scope,
                                at=a.at,
                                eof=eof,
                                timeout_ms=wait,
                                mark=mark,
                                fence=a.fence,
                            ),
                            body=data[a.at - start :],
                        )
                    wrote = await _write_once(transport, op, job, limit)
                    event, refused = wrote.event, wrote.refused
                    if isinstance(a, K.WriteSend) and wrote.sent and out.start is None:
                        out.start = a.at
                elif isinstance(a, K.WriteSleep):
                    await compat.sleep(K.wait_s(a.until_ms, limit.ends_ms))
                    event = K.WriteEvent.CLOSE if limit.passed() else K.WriteEvent.TICK
                elif isinstance(a, K.WriteDone):
                    out.written, out.closed = a.written, a.closed
                    return out
                elif a.fault == "cancelled":
                    out.expired = True
                    return out
                else:
                    out.written = a.held
                    out.error = _write_fault(a.fault, a.status, refused, a.held, out, length, job)
                    return out
    finally:
        data = b""
        op = None
