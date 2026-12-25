"""A held job, followed by the client kernel (``crates/job-client``, proven in Verus).

This file is the shell: it makes the request the kernel names, reads the answer, turns it into an event,
and does what the kernel's actions say. It holds no status table, no offset sum, no retry counter and no
time constant; every one of those is the kernel's. The only decision a line here makes is which fact an
exception or a frame is (a cut stream is ``broke``; a line past the cap is ``bad``).
``tests/test_no_decision.py`` fails if this file grows one.

It is a sans-IO generator, like every op: it yields the effects of ``_drive.py`` (open, read a line, sleep,
emit) and the sync and async drivers do them.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
from typing import Any, Callable, Sequence

from . import _kernel as K
from . import _wire
from ._drive import Call, Emit, NextLine, Op, Open, Release, Sleep
from ._errors_old import (
    AuthError,
    ConflictError,
    ConnectError,
    DiskFullError,
    EndpointError,
    InvalidRequestError,
    JobExistsError,
    JobGoneError,
    KeyConflictError,
    NotOfferedError,
    ProtocolError,
    SandboxError,
    SandboxGoneError,
    SessionEndedError,
    TimeoutError,
    TransportError,
    with_answer,
)
from ._models_old import (
    JobAttached,
    JobEndFrame,
    JobGap,
    JobOutput,
    JobShellExit,
    JobStarted,
    Pty,
    Reconnecting,
)
from .errors import ProtocolError as KernelProtocolError


@dataclass(slots=True)
class Term:
    """The latest size a terminal handle set, shared by the handle and every stream it follows with (0 and 0: none
    known). The stream hands it to the kernel after every wait, so a size set while it was down is the one the
    reattach sends."""

    cols: int = 0
    rows: int = 0


@dataclass(frozen=True, slots=True)
class Start:
    """A job to start: the command, held by the stream (``hold``) or kept from the start."""

    command: str
    args: Sequence[str] = ()
    cwd: str | None = None
    label: str = ""
    env: dict[str, str] | None = None
    stdin_open: bool = False
    hold: bool = False
    #: Run the command on a terminal of this size.
    pty: Pty | None = None
    #: The start's idempotency key, taken once per call: every send of the start carries it, and the
    #: endpoint's echo of it is checked (an endpoint that ignores keys is ``NotOfferedError``).
    key: str = ""
    #: The job's name (``logs()`` and a later start find it by this); a running job holds it.
    name: str | None = None
    #: How much output the sandbox keeps for this job.
    retain_bytes: int | None = None


@dataclass(frozen=True, slots=True)
class Attach:
    """A job to follow from ``offset``, naming the incarnation ``mark`` (empty: whichever holds the id)."""

    offset: int = 0
    mark: str = ""
    output: bool = True
    #: Remove this incarnation once its end was taken (the kernel's remove-on-exit-read).
    remove: bool = False
    #: The job is on a terminal: the size its handle holds.
    term: Term | None = None


def fault_error(
    fault: str, status: int, detail: str, job: str, retry_after_s: int = 0
) -> SandboxError:
    """The error class of each of the kernel's faults. One to one. It carries what the refusing answer said."""
    error = _fault_class(fault, status, detail, job)
    return with_answer(error, status, detail, retry_after_s) if status else error


def _fault_class(fault: str, status: int, detail: str, job: str) -> SandboxError:
    said = detail or f"status {status}"
    if fault == "job_gone":
        return JobGoneError(f"job {job}: {said}", id=job, status=status or None)
    if fault == "job_exists" and "key_conflict" in said:
        return KeyConflictError(f"job {job}: {said}", id=job, status=status or None)
    # A `409` on a start: the sentence says which conflict it is.
    if fault == "job_exists" and ("a running job has the name" in said or "retain_bytes:" in said):
        return ConflictError(f"job {job}: {said}", status=status or None)
    if fault == "job_exists":
        return JobExistsError(f"job {job} exists: {said}", id=job, status=status or None)
    if fault == "disk_full":
        return DiskFullError(said, status=status or None)
    if fault == "no_pty":
        return EndpointError(said, status=status or None)
    if fault == "deadline":
        return TimeoutError(f"job {job}: the deadline passed")
    if fault == "not_offered":
        return NotOfferedError(
            "the endpoint did not name the job's mark: it predates marks, so a cursor cannot be "
            "trusted to name one job"
        )
    if fault == "transport":
        return ConnectError(f"job {job}: {said}")
    if fault == "auth":
        return AuthError(said, status=status or None)
    if fault == "sandbox_gone":
        return SandboxGoneError(
            f"job {job}: the sandbox no longer exists" + (f" ({detail})" if detail else ""),
            status=status or None,
        )
    if fault == "session_ended":
        return SessionEndedError(
            f"job {job}: the session has ended" + (f" ({detail})" if detail else ""),
            status=status or None,
        )
    return EndpointError(said, status=status) if status else ProtocolError(said)


def held(
    scope: str,
    job: str,
    what: Start | Attach,
    heartbeat_seconds: int | None = None,
    on_reconnecting: Callable[[Reconnecting], None] | None = None,
    timeout: float | None = None,
) -> Op[None]:
    """Frames in order, ``started`` first for a start and the last a :class:`~beyond_execd.JobEndFrame`.
    Closing the generator detaches. Every decision is the kernel's; every request, read and wait is a
    driver's."""
    k = K.load()
    policy = K.Policy(
        watch=isinstance(what, Attach) and not what.output,
        remove_on_exit=isinstance(what, Attach) and what.remove,
        stdin_open=isinstance(what, Start) and what.stdin_open,
        pty_open=isinstance(what, Start) and what.pty is not None,
        key_sent=isinstance(what, Start) and bool(what.key),
        kept=isinstance(what, Start) and not what.hold,
        beat_s=heartbeat_seconds or 0,
        term=isinstance(what, Attach) and what.term is not None,
        cols=(what.pty.cols if what.pty else 0)
        if isinstance(what, Start)
        else (what.term.cols if what.term else 0),
        rows=(what.pty.rows if what.pty else 0)
        if isinstance(what, Start)
        else (what.term.rows if what.term else 0),
    )
    try:
        state = (
            k.state_for_start(K.key(), policy)
            if isinstance(what, Start)
            else k.state_for_attach(what.mark, what.offset, policy)
        )
    except (ProtocolError, KernelProtocolError) as e:
        # The kernel refuses a mark that is not 1 to 32 hex digits: nothing was sent.
        raise InvalidRequestError("a job mark is 1 to 32 hex digits") from e

    limit = K.Limit(timeout)
    line: _wire.JobLine | None = None
    refused = ""
    retry_after_s = 0
    event: bytes | None = K.Event.GO
    # The event that follows `event` when an action asks for two (a wait: the terminal's size, then the tick).
    then: bytes | None = None
    term = what.term if isinstance(what, Attach) else None
    while True:
        read = event is None
        if limit.passed():
            # The caller's deadline is the shell's clock and the kernel's event: it ends the handle.
            event, read = K.Event.DEADLINE, False
        elif event is None:
            event, line = yield from _read(what.key if isinstance(what, Start) else "")
        state, actions = k.step(state, event, K.now_ms(), K.draw())
        event = None
        for a in actions:
            if isinstance(a, K.Start) and isinstance(what, Start):
                event, refused, retry_after_s = yield from _send(
                    k, _start_open(scope, job, what, heartbeat_seconds, a.silence_ms)
                )
            elif isinstance(a, K.OpenAttach):
                event, refused, retry_after_s = yield from _send(
                    k, _attach_open(scope, job, what, a, heartbeat_seconds)
                )
            elif isinstance(a, K.Reconnecting):
                if on_reconnecting is not None:
                    on_reconnecting(Reconnecting(a.attempts, K.elapsed_ms(a.since_ms)))
            elif isinstance(a, K.Started):
                got = line.name if line else None
                asked = what.name if isinstance(what, Start) else None
                if asked is not None and got is None:
                    # An endpoint that does not echo the name ignored it: the job would be unfindable by it.
                    with contextlib.suppress(SandboxError):
                        yield Call(
                            _wire.job_op(
                                "kill", scope, ids=[job], remove=True, grace_ms=_wire.KILL_GRACE_MS
                            )
                        )
                    raise NotOfferedError("the endpoint ignores job names: the job was stopped")
                if asked is not None and got != asked:
                    # A replayed start: the job the key names has another name, and is left alone.
                    raise KeyConflictError(
                        f"job {job}: the idempotency key started it as {got!r}, not {asked!r}",
                        id=job,
                    )
                yield Emit(
                    JobStarted(
                        line.pgid if line else 0,
                        a.stdin,
                        a.mark,
                        line.pty if line else None,
                        got,
                        line.run if line else None,
                    )
                )
            elif isinstance(a, K.Attached):
                yield Emit(JobAttached(a.mark, a.from_offset))
            elif isinstance(a, K.ShellExit):
                yield Emit(JobShellExit(a.code))
            elif isinstance(a, K.Kill):
                with contextlib.suppress(SandboxError):
                    yield Call(
                        _wire.job_op(
                            "kill", scope, ids=[job], remove=True, grace_ms=_wire.KILL_GRACE_MS
                        )
                    )
            elif isinstance(a, K.CloseStream):
                yield Release()
            elif isinstance(a, K.Deliver):
                if a.dropped:
                    yield Emit(JobGap(a.dropped))
                if line is not None and line.data is not None:
                    yield Emit(JobOutput(line.data, line.stderr, a.at))
            elif isinstance(a, K.DeliverExit):
                if a.dropped:
                    yield Emit(JobGap(a.dropped))
                yield Emit(JobEndFrame.of(a.code, a.signal, a.killed, line.ended if line else None))
                event = K.Event.EXIT_TAKEN
            elif isinstance(a, K.Sleep):
                yield Sleep(a.until_ms, limit.ends_ms)
                # The wait ends with the handle's latest size, so a size set while the stream was down is the
                # one the reattach sends, and then with the tick.
                if term is None:
                    event = K.Event.TICK
                else:
                    event, then = K.Event.resize(term.cols, term.rows), K.Event.TICK
            elif isinstance(a, K.Resize):
                # The terminal's size, set where the kernel says (after an attach, or at once). A refusal is
                # not the handle's to act on: a job that ended or a terminal that hung up shows on the stream.
                with contextlib.suppress(SandboxError):
                    yield Call(_wire.job_op("resize", scope, id=job, cols=a.cols, rows=a.rows))
            elif isinstance(a, K.Fail):
                note = line.note if line is not None and read else ""
                raise fault_error(a.fault, a.status, note or refused, job, retry_after_s)
            elif isinstance(a, (K.Finish, K.Detached)):
                return
            elif isinstance(a, K.Remove):
                if not (isinstance(what, Attach) and what.remove):
                    raise ProtocolError("the kernel asked for a remove that was not requested")
                event, refused = yield from _send_remove(scope, job, a.mark)
        if event is None and then is not None:
            event, then = then, None


def _start_open(
    scope: str, job: str, s: Start, heartbeat_seconds: int | None, silence_ms: int
) -> Open:
    return Open(
        _wire.job_start_op(
            scope, job, s.hold, s.label, s.stdin_open, s.pty, s.key, s.name, s.retain_bytes
        ),
        silence_ms,
        s.command,
        s.args,
        s.cwd,
        s.env,
        heartbeat_seconds,
    )


def _attach_open(
    scope: str, job: str, what: Start | Attach, a: K.OpenAttach, heartbeat_seconds: int | None
) -> Open:
    fields: dict[str, Any] = {}
    if a.mark:
        fields["mark"] = a.mark
    if isinstance(what, Attach) and not what.output:
        fields["output"] = False
    return Open(
        _wire.job_op("attach", scope, id=job, offset=a.offset, **fields),
        a.silence_ms,
        heartbeat_seconds=heartbeat_seconds,
    )


def _send(k: K.Kernel, open_: Open) -> Op[tuple[bytes, str, int]]:
    """Send a request and report its answer as an event, with what a refusal said. The kernel decides whose word
    the refusal is; this only hands it the parsed body."""
    try:
        opened = yield open_
    except ConnectError as e:
        return K.Event.UNREACHED, e.detail, 0
    except (TransportError, TimeoutError):
        return K.Event.BROKE, "", 0
    authority = opened.refusal.authority(k) if opened.refusal is not None else "none"
    event = K.Event.answered(opened.status, opened.retry_after_s, authority)
    return event, opened.detail, opened.retry_after_s


def _send_remove(scope: str, job: str, mark: str) -> Op[tuple[bytes, str]]:
    """Remove the job's incarnation ``mark`` and report the answer as an event."""
    try:
        yield Call(_wire.job_op("remove", scope, ids=[job], marks={job: mark}))
    except ConnectError as e:
        return K.Event.UNREACHED, e.detail
    except (TransportError, TimeoutError):
        return K.Event.BROKE, ""
    except SandboxError as e:
        return K.Event.answered(e.status or 0, 0), e.detail
    return K.Event.succeeded(), ""


def _read(sent_key: str = "") -> Op[tuple[bytes, _wire.JobLine | None]]:
    """The next line of the open stream, as an event, and the line."""
    try:
        raw = yield NextLine()
    except (TransportError, TimeoutError):
        return K.Event.BROKE, None
    except ProtocolError as e:
        bad = _wire.JobLine(K.Frame.BAD, note=e.detail)
        return K.Event.frame(bad.frame), bad
    if raw is None:
        return K.Event.BROKE, None
    line = _wire.decode_job_line(raw, sent_key)
    return K.Event.frame(line.frame), line
