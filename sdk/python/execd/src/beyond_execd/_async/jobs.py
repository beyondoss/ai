"""``sb.jobs``: commands the sandbox keeps. A job runs until it exits or is killed, whichever
connection started it, and its output is read from any offset."""

from __future__ import annotations

import re
import uuid
from collections.abc import AsyncGenerator, Mapping
from typing import Final, Literal, overload

import msgspec

from .. import _api
from .. import _kernel as K
from .._args import Duration, command, seconds
from ..errors import (
    ConnectError,
    ExecdError,
    InvalidRequestError,
    JobGoneError,
    ProtocolError,
    RequestTimeoutError,
    TransportError,
)
from ..models import JobInfo, JobList, PtySize, Survivor
from .follow import Event, Launch, Started, Term, follow
from .job import (
    AsyncPipedJob,
    AsyncPtyJob,
    Holding,
    ask,
    beat,
    check_size,
    count,
    grace_ms,
    info_of,
)
from .transport import SILENCE, AsyncTransport

_ID: Final = re.compile(r"[0-9a-z_-]{1,64}")
_SCOPE: Final = re.compile(r"[0-9a-z-]{1,64}")
_KEY: Final = re.compile(r"[0-9A-Za-z._:-]{1,128}")


def _id(value: str, what: str) -> str:
    if not _ID.fullmatch(value):
        raise InvalidRequestError(f"a job {what} is 1 to 64 characters of [0-9a-z_-]")
    return value


def _key(value: str | None) -> str:
    if value is None:
        return uuid.uuid4().hex
    if not _KEY.fullmatch(value):
        raise InvalidRequestError("an idempotency key is 1 to 128 characters of [0-9A-Za-z._:-]")
    return value


async def _first(frames: AsyncGenerator[list[Event]]) -> Started:
    async for batch in frames:
        for event in batch:
            if isinstance(event, Started):
                return event
    raise ProtocolError("the sandbox did not report the job's start")


class AsyncJobs:
    """The sandbox's jobs of one scope."""

    def __init__(self, transport: AsyncTransport, scope: str) -> None:
        if not _SCOPE.fullmatch(scope):
            raise InvalidRequestError("a job scope is 1 to 64 characters of [0-9a-z-]")
        self._transport = transport
        self.name = scope

    def scope(self, name: str) -> AsyncJobs:
        """The same over another scope."""
        return AsyncJobs(self._transport, name)

    def __repr__(self) -> str:
        return f"{type(self).__name__}(scope={self.name!r})"

    @overload
    async def start(
        self,
        argv: list[str] | tuple[str, ...],
        *,
        pty: PtySize,
        id: str | None = None,
        name: str | None = None,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        stdin: Literal[True] | None = None,
        hold: bool = False,
        idempotency_key: str | None = None,
        retain_bytes: int | None = None,
        label: str | None = None,
        heartbeat: Duration | None = None,
        timeout: Duration | None = None,
    ) -> AsyncPtyJob: ...

    @overload
    async def start(
        self,
        argv: list[str] | tuple[str, ...],
        *,
        pty: None = None,
        id: str | None = None,
        name: str | None = None,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        stdin: bool | None = None,
        hold: bool = False,
        idempotency_key: str | None = None,
        retain_bytes: int | None = None,
        label: str | None = None,
        heartbeat: Duration | None = None,
        timeout: Duration | None = None,
    ) -> AsyncPipedJob: ...

    @overload
    async def start(
        self,
        argv: list[str] | tuple[str, ...],
        *,
        pty: PtySize | None,
        id: str | None = None,
        name: str | None = None,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        stdin: Literal[True] | None = None,
        hold: bool = False,
        idempotency_key: str | None = None,
        retain_bytes: int | None = None,
        label: str | None = None,
        heartbeat: Duration | None = None,
        timeout: Duration | None = None,
    ) -> AsyncPipedJob | AsyncPtyJob: ...

    async def start(
        self,
        argv: list[str] | tuple[str, ...],
        *,
        pty: PtySize | None = None,
        id: str | None = None,
        name: str | None = None,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        stdin: bool | None = None,
        hold: bool = False,
        idempotency_key: str | None = None,
        retain_bytes: int | None = None,
        label: str | None = None,
        heartbeat: Duration | None = None,
        timeout: Duration | None = None,
    ) -> AsyncPipedJob | AsyncPtyJob:
        """Start a job. It outlives this process and its connection, unless ``hold`` is set: then it
        lives while the handle's connection does, until ``keep``.

        The start carries an idempotency key, so one whose answer was lost is sent again safely.
        Give your own to have a second run of your program return the same job. ``stdin`` keeps the
        job's stdin open; ``pty`` runs it on a terminal. ``name`` names its output in the logs, and
        ``retain_bytes`` is how much of it the sandbox keeps. ``timeout`` bounds the start."""
        try:
            words = command(argv)
            job = uuid.uuid4().hex[:16] if id is None else _id(id, "id")
            key = _key(idempotency_key)
            if name is not None:
                _id(name, "name")
            if retain_bytes is not None and count(retain_bytes, "retain_bytes") == 0:
                raise InvalidRequestError("retain_bytes must be a positive whole number")
            if pty is not None:
                check_size(pty)
                if stdin is False:
                    raise InvalidRequestError("a terminal job's stdin is always open")
            every = beat(heartbeat)
            limit = K.Limit(seconds(timeout, "timeout"))
            body: _api.JobStartRequest | None = None
            try:
                body = _api.JobStartRequest(
                    id=job,
                    command=words[0],
                    args=list(words[1:]),
                    cwd=cwd,
                    env=dict(env) if env else None,
                    name=name,
                    label=label,
                    retain_bytes=retain_bytes,
                    stdin_open=True if stdin else None,
                    pty=None if pty is None else _api.Pty(cols=pty.cols, rows=pty.rows),
                    hold=hold,
                )
                op = _api.start_job(
                    body, scope=self.name, idempotency_key=key, keepalive_ping_interval=every
                )
            except (UnicodeError, msgspec.MsgspecError):
                # The exception holds the text that failed, which may be a secret.
                raise InvalidRequestError("the command holds text that is not UTF-8") from None
            finally:
                body = None
        finally:
            env = None
        launch = Launch(
            op,
            key,
            name,
            hold,
            stdin=bool(stdin) or pty is not None,
            cols=pty.cols if pty else 0,
            rows=pty.rows if pty else 0,
        )
        frames = follow(self._transport, self.name, job, launch, limit=limit, heartbeat=every)
        try:
            started = await _first(frames)
        except BaseException as e:
            await frames.aclose()
            cut = isinstance(e, (TransportError, RequestTimeoutError))
            if not isinstance(e, ExecdError) or (cut and not isinstance(e, ConnectError)):
                e.add_note(f"job {job!r} may have started (idempotency key {key!r})")
            raise
        holding: Holding | None = None
        if hold:
            holding = Holding(frames)
        else:
            await frames.aclose()
        kind = AsyncPipedJob if pty is None else AsyncPtyJob
        return kind(
            self._transport,
            self.name,
            job,
            mark=started.mark,
            pid=started.pid,
            fresh_stdin=launch.stdin,
            term=None if pty is None else Term(pty.cols, pty.rows),
            holding=holding,
        )

    async def get(self, id: str) -> AsyncPipedJob | AsyncPtyJob:
        """The job now under ``id``, read from offset 0. ``JobGoneError`` if there is none."""
        _id(id, "id")
        row = await ask(self._transport, id, _api.get_job(id, scope=self.name))
        return self._handle(self.name, row, 0)

    async def resume(self, cursor: str) -> AsyncPipedJob | AsyncPtyJob:
        """The job and offset a ``job.cursor`` named (it carries its scope). An id that was reused is
        ``JobGoneError``."""
        try:
            scope, job, mark, offset = K.load().decode_cursor(cursor)
        except ProtocolError:
            raise InvalidRequestError("not a job cursor") from None
        row = await ask(self._transport, job, _api.get_job(job, scope=scope))
        if row.mark != mark:
            raise JobGoneError(
                f"job {job}: the id names another job now", job_id=job, code="mark_mismatch"
            )
        return self._handle(scope, row, offset)

    def _handle(self, scope: str, row: _api.Job, position: int) -> AsyncPipedJob | AsyncPtyJob:
        # A terminal handle that did not set the size holds none, so it never sends an older one
        # over another viewer's.
        kind, term = (AsyncPipedJob, None) if row.pty is None else (AsyncPtyJob, Term())
        return kind(self._transport, scope, row.id, mark=row.mark, position=position, term=term)

    async def list(self) -> JobList:
        """Every job of the scope."""
        got = await self._transport.send(_api.list_jobs(scope=self.name))
        return JobList(tuple(info_of(row) for row in got.jobs), got.more or 0)

    async def remove_ended(self) -> tuple[str, ...]:
        """Delete every ended job of the scope; the ids removed."""
        ended: list[JobInfo] = [j for j in await self.list() if j.state in ("ended", "lost")]
        removed: list[str] = []
        for job in ended:
            # With its mark: an id reused since the list is left alone, with its output.
            op = _api.delete_job(job.id, scope=self.name, mark=job.mark)
            try:
                await self._transport.send(op)
            except JobGoneError as e:
                if e.code == "mark_mismatch":
                    continue
            removed.append(job.id)
        return tuple(removed)

    async def wipe(self, *, grace: Duration | None = None) -> tuple[Survivor, ...]:
        """Kill and delete every job of the scope; what survived."""
        wait_ms = grace_ms(grace)
        got = await self._transport.send(
            _api.wipe_jobs(scope=self.name, grace_ms=wait_ms),
            silence=SILENCE + K.seconds(wait_ms),
        )
        return tuple(Survivor(s.id, tuple(s.pids)) for s in got.survivors)
