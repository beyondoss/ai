"""``sb.jobs``: commands the sandbox keeps.

A job runs until it exits or is killed, whichever connection started it, and its output is read from
any offset.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import AsyncGenerator, Mapping
from typing import Final, Literal, Never, overload

import msgspec

from .. import _api
from .. import _kernel as K
from .._args import Duration, command, count, environment, seconds, text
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
    grace_ms,
    info_of,
    refuse,
)
from .transport import SILENCE, AsyncTransport

_ID: Final = re.compile(r"[0-9a-z_-]{1,64}")
_SCOPE: Final = re.compile(r"[0-9a-z-]{1,64}")
_KEY: Final = re.compile(r"[0-9A-Za-z._:-]{1,128}")


#: As in ``job.py``: the fallback overload is pyright's alone.
MYPY = False


def _id(value: str, what: str) -> str:
    if not _ID.fullmatch(text(value, f"a job {what}")):
        raise InvalidRequestError(f"a job {what} is 1 to 64 characters of [0-9a-z_-]")
    return value


def _key(value: str | None) -> str:
    if value is None:
        return uuid.uuid4().hex
    if not _KEY.fullmatch(text(value, "idempotency_key")):
        raise InvalidRequestError("an idempotency key is 1 to 128 characters of [0-9A-Za-z._:-]")
    return value


async def _first(frames: AsyncGenerator[list[Event]]) -> Started:
    async for batch in frames:
        for event in batch:
            if isinstance(event, Started):
                return event
    raise ProtocolError("the sandbox did not report the job's start")


class AsyncJobs:
    """The sandbox's jobs of one scope, as ``sandbox.jobs``.

    Attributes:
        name: The scope.
    """

    def __init__(self, transport: AsyncTransport, scope: str) -> None:
        """Make the jobs of a scope. Use ``sb.jobs``.

        Args:
            transport: The connection it sends on.
            scope: The scope.
        """
        if not _SCOPE.fullmatch(text(scope, "scope")):
            raise InvalidRequestError("a job scope is 1 to 64 characters of [0-9a-z-]")
        self._transport = transport
        self.name: Final = scope

    def scope(self, name: str) -> AsyncJobs:
        """Take the jobs of another scope.

        Args:
            name: The scope: 1 to 64 characters of ``[0-9a-z-]``.

        Returns:
            The same calls over that scope.
        """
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

    if not MYPY:

        @overload
        async def start(
            self,
            argv: list[str] | tuple[str, ...],
            *,
            pty: PtySize | None = None,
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
            **unknown: Never,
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
        **unknown: Never,
    ) -> AsyncPipedJob | AsyncPtyJob:
        """Start a job. It outlives this process and its connection, unless ``hold`` is set.

        The start carries an idempotency key, so one whose answer was lost is sent again safely.

        Example:
            ```python
            server = await sandbox.jobs.start(["npm", "run", "dev"], name="web")
            ```

        Args:
            argv: The program and its arguments.
            pty: Run it on a terminal of this size. Left out, on pipes.
            id: The job's id: 1 to 64 characters of ``[0-9a-z_-]``. Left out, a random one.
            name: What its output goes by in the logs. Left out, the id.
            cwd: The directory to run in. Left out, execd's root.
            env: Variables added to the job's environment. Left out, none.
            stdin: Keep its stdin open. Left out, closed; a terminal's is always open.
            hold: It lives while this handle's connection does, until ``keep``. Left out, it
                outlives the handle.
            idempotency_key: Give your own to have a second run of your program return the same job.
                Left out, a random one.
            retain_bytes: How much of its output the sandbox keeps, at least 8 MiB. Left out,
                8 MiB.
            label: A label of yours. Left out, none.
            heartbeat: How often a held job's stream says it is there, a whole number of seconds
                from 1 to 240. Left out, every 5 seconds.
            timeout: The limit of the start. Left out, or ``math.inf``: no limit of yours.
            **unknown: None: any other keyword is refused.

        Returns:
            A handle: a ``PtyJob`` with ``pty``, else a ``PipedJob``.

        Raises:
            JobExistsError: The id is taken.
            KeyConflictError: The key was used for another command or id.
            SpawnFailedError: The program could not be started.
            TransportError: The job may have started: a note names its id and key.
        """
        try:
            refuse(unknown)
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
                    cwd=None if cwd is None else text(cwd, "cwd"),
                    env=environment(env),
                    name=name,
                    label=None if label is None else text(label, "label"),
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
        """Take a handle to the job now under ``id``, reading from offset 0.

        Args:
            id: The job's id.

        Returns:
            A ``PipedJob`` or a ``PtyJob``.

        Raises:
            JobGoneError: There is none.
        """
        _id(id, "id")
        row = await ask(self._transport, id, _api.get_job(id, scope=self.name))
        return self._handle(self.name, row, 0)

    async def resume(self, cursor: str) -> AsyncPipedJob | AsyncPtyJob:
        """Take a handle to the job and offset a ``job.cursor`` named. It carries its scope.

        Args:
            cursor: What ``job.cursor`` gave.

        Returns:
            A ``PipedJob`` or a ``PtyJob``.

        Raises:
            JobGoneError: The job is not there, or its id was reused.
        """
        try:
            scope, job, mark, offset = K.load().decode_cursor(text(cursor, "cursor"))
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
        """List the jobs of the scope, in start order.

        Returns:
            Every running job and the newest 512 ended ones.
        """
        got = await self._transport.send(_api.list_jobs(scope=self.name))
        return JobList(tuple(info_of(row) for row in got.jobs), got.more or 0)

    async def remove_ended(self) -> tuple[str, ...]:
        """Delete every ended job of the scope.

        Returns:
            The ids removed.
        """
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
        """Kill and delete every job of the scope.

        Args:
            grace: The time between SIGTERM and SIGKILL. Left out, 0.3 seconds; ``math.inf`` is
                refused.

        Returns:
            What survived.
        """
        wait_ms = grace_ms(grace)
        got = await self._transport.send(
            _api.wipe_jobs(scope=self.name, grace_ms=wait_ms),
            silence=SILENCE + K.seconds(wait_ms),
        )
        return tuple(Survivor(s.id, tuple(s.pids)) for s in got.survivors)
