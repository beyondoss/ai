"""A sandbox: everything this package does, over one connection to its execd.

Each method here checks what it was given and documents it; the work is in the module named after it.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Final, Literal, Self

from .. import _api
from .._args import Duration, bounded, count, text
from .._compat import for_async as compat
from .._front import Attempt, Watch
from .._local import LocalPath
from ..models import (
    ExecResult,
    Frame,
    LogCalculation,
    LogCounts,
    LogFields,
    Transfer,
)
from . import bulk, logs
from . import exec as commands
from .files import AsyncFiles
from .follow import OnReconnecting
from .front import AsyncDirect, AsyncFront
from .jobs import AsyncJobs
from .logs import AsyncLogStream, When
from .reading import AsyncReading
from .transport import AsyncTransport


class AsyncSandbox:
    """One sandbox. Make it with ``connect``; close it, or use ``async with``.

    Calls may run at once. A forked child gets connections of its own.

    Attributes:
        files: The sandbox's files.
        jobs: The sandbox's jobs, of the scope given to ``connect``.
    """

    def __init__(self, transport: AsyncTransport, *, scope: str = "default") -> None:
        """Make a client over a connection. Use ``connect``.

        Args:
            transport: The connection it sends on.
            scope: The scope of ``jobs``.
        """
        self._transport = transport
        self._scope = scope
        self.files: Final[AsyncFiles] = AsyncFiles(transport)
        self.jobs: Final[AsyncJobs] = AsyncJobs(transport, scope)

    @classmethod
    def connect(
        cls,
        url: str,
        *,
        token: str | compat.AsyncTokenFn | None = None,
        headers: Mapping[str, str] | None = None,
        sandbox_id: str | None = None,
        scope: str = "default",
    ) -> compat.AsyncConnecting[AsyncSandbox]:
        """Connect to a sandbox. One request checks the URL and the token, so a bad one fails here.

        Example:
            ```python
            async with AsyncSandbox.connect(url, token=token) as sandbox:
                await sandbox.exec(["date"])
            ```

        Args:
            url: The sandbox's exec URL.
            token: The bearer, or a function that gives it: it is called once, and again after a
                ``401``. Left out, no ``Authorization`` is sent.
            headers: Sent with every request. Left out, none of your own.
            sandbox_id: The id of the sandbox, for a front whose answer names it when it is gone.
                Left out, such an answer is not ``SandboxGoneError``.
            scope: Keeps one caller's jobs and logs from another's. Left out, ``default``.

        Returns:
            The connected sandbox, to be closed.

        Raises:
            ConnectError: No connection was made.
            AuthError: The token was refused.
            NotOfferedError: The sandbox's execd is too old.
        """
        try:
            front = AsyncDirect(url, token=token, headers=headers)
        finally:
            url, token, headers = "", None, None
        return compat.connecting(cls._open(AsyncTransport(front, sandbox_id=sandbox_id), scope))

    @classmethod
    def behind(
        cls,
        front: AsyncFront,
        *,
        sandbox_id: str | None = None,
        scope: str = "default",
        on_request: Callable[[Attempt], None] | None = None,
        on_response: Callable[[Attempt, int], None] | None = None,
    ) -> AsyncSandbox:
        """Make a client whose address and tokens come from ``front``. Nothing is sent.

        For a sandbox that moves, sleeps or changes its tokens while the client lives.

        Args:
            front: Says where each request goes, and what a refusal means.
            sandbox_id: The id of the sandbox, for an answer that names it when it is gone.
                Left out, such an answer is not ``SandboxGoneError``.
            scope: Keeps one caller's jobs and logs from another's. Left out, ``default``.
            on_request: Called before each attempt at a request, with no secret in it. What it
                raises ends the call. Left out, nothing.
            on_response: Called with the attempt and its HTTP status when an answer begins, and
                not when none came. What it raises ends the call, which the sandbox may have done.
                Left out, nothing.

        Returns:
            The client, to be closed.
        """
        watch = Watch(on_request, on_response)
        return cls(AsyncTransport(front, sandbox_id=sandbox_id, watch=watch), scope=scope)

    @classmethod
    async def _open(cls, transport: AsyncTransport, scope: str) -> AsyncSandbox:
        try:
            await transport.prove()
        except BaseException:
            await transport.aclose()
            raise
        return cls(transport, scope=scope)

    async def aclose(self) -> None:
        """Close the connections."""
        await self._transport.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self._transport.label!r})"

    # ---- commands ------------------------------------------------------------------------------

    async def exec(
        self,
        argv: list[str] | tuple[str, ...],
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        stdin: bytes | str | None = None,
        timeout: Duration | None = None,
        check: bool = False,
    ) -> ExecResult:
        """Run a program and wait for it.

        No shell reads the arguments (``shell`` does). A command that fails is a result, not an
        exception, unless ``check`` is set.

        Example:
            ```python
            result = await sandbox.exec(["git", "status"], cwd="/work", timeout=30)
            print(result.exit_code, result.stdout_text)
            ```

        Args:
            argv: The program and its arguments, such as ``["ls", "-la"]``.
            cwd: The directory to run in. Left out, execd's root.
            env: Variables added to the command's environment. Left out, none.
            stdin: What the command reads from stdin. Left out, stdin is empty.
            timeout: Seconds after which the sandbox kills it; the result then has ``timed_out``.
                Left out, or ``math.inf``: no limit.
            check: Raise when it does not exit 0 in time. Left out, the result says.

        Returns:
            The exit code and what was written.

        Raises:
            CommandFailedError: ``check`` is set and the command did not exit 0 in time.
            TooLargeError: Over 16 MiB of output; the command ran.
            TransportError: The connection broke: the command may have run.
        """
        try:
            call = await commands.prepare(argv, cwd, env, stdin, timeout)
        finally:
            env = stdin = None
        return await commands.run(self._transport, call, check=check)

    async def shell(
        self,
        script: str,
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        stdin: bytes | str | None = None,
        timeout: Duration | None = None,
        check: bool = False,
    ) -> ExecResult:
        """Run a line of shell, as ``exec`` of ``sh -c``: pipes, ``&&`` and globs work.

        Args:
            script: The shell code.
            cwd: The directory to run in. Left out, execd's root.
            env: Variables added to the command's environment. Left out, none.
            stdin: What the script reads from stdin. Left out, stdin is empty.
            timeout: Seconds after which the sandbox kills it. Left out, or ``math.inf``: no limit.
            check: Raise when it does not exit 0 in time. Left out, the result says.

        Returns:
            The exit code and what was written.

        Raises:
            CommandFailedError: ``check`` is set and the script did not exit 0 in time.
            TooLargeError: Over 16 MiB of output; the script ran.
            TransportError: The connection broke: the script may have run.
        """
        try:
            call = await commands.prepare(
                ("sh", "-c", text(script, "script")), cwd, env, stdin, timeout
            )
        finally:
            env = stdin = None
        return await commands.run(self._transport, call, check=check)

    def stream(
        self,
        argv: list[str] | tuple[str, ...],
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout: Duration | None = None,
    ) -> compat.AbstractAsyncContextManager[AsyncReading[Frame]]:
        """Run a program and read what it writes as it writes it. Leaving the block kills it.

        The last frame is ``Exit``, ``Killed`` or ``TimedOut``.

        Example:
            ```python
            async with sandbox.stream(["make"]) as frames:
                async for frame in frames:
                    if isinstance(frame, Stdout):
                        print(frame.data.decode(), end="")
            ```

        Args:
            argv: The program and its arguments.
            cwd: The directory to run in. Left out, execd's root.
            env: Variables added to the command's environment. Left out, none.
            timeout: Seconds after which the sandbox kills it. Left out, or ``math.inf``: no limit.

        Returns:
            A context manager giving the frames.

        Raises:
            TransportError: The stream broke, or ended with no last frame: the command may have
                been killed.
        """
        try:
            call = commands.prepare_stream(argv, cwd, env, timeout)
        finally:
            env = None
        return commands.streaming(self._transport, call)

    # ---- trees ---------------------------------------------------------------------------------

    async def upload(self, sources: LocalPath | Sequence[LocalPath], *, to: str) -> Transfer:
        """Copy local files into the sandbox, replacing what has the same name.

        The rest is kept, and it is all or nothing. The tree is read as it is sent.

        Example:
            ```python
            await sandbox.upload("project", to="/work/project")
            await sandbox.upload(["a.txt", "b.txt"], to="/work")
            ```

        Args:
            sources: A directory, whose contents are copied, or a list of paths, each under its
                own name.
            to: The sandbox directory, made if missing.

        Returns:
            What was copied.

        Raises:
            ArchiveConflictError: A file would go where a directory is, or the reverse.
            OSError: A local file could not be read: nothing was written.
            TransportError: The connection broke; ``nothing_written`` says whether it can have
                been applied.
        """
        return await bulk.upload(self._transport, sources, to)

    async def download(self, path: str, *, to: LocalPath) -> Transfer:
        """Copy a sandbox directory's contents, or one file, to this machine.

        It is extracted as it arrives. The sandbox is not trusted: nothing is written through a link
        or outside ``to``, and links that lead out are skipped and listed.

        Example:
            ```python
            copied = await sandbox.download("/work/out", to="out")
            print(copied.files)
            ```

        Args:
            path: What to copy, in the sandbox.
            to: The local directory, made if missing.

        Returns:
            What was copied.

        Raises:
            RemoteFileNotFoundError: Nothing is at ``path``.
            ProtocolError: The archive is damaged or unsafe; what was extracted before stays.
            OSError: A local file could not be written.
        """
        return await bulk.download(self._transport, path, to)

    # ---- logs ----------------------------------------------------------------------------------

    def logs(
        self,
        *,
        query: str | None = None,
        job: str | list[str] | tuple[str, ...] | None = None,
        run: int | None = None,
        stream: Literal["stdout", "stderr", "both"] | None = None,
        since: When | None = None,
        until: When | None = None,
        tail: int | None = None,
        limit: float | None = None,
        context: int | None = None,
        follow: bool = False,
        all_scopes: bool = False,
        cursor: str | None = None,
        before: str | None = None,
        busy_timeout: Duration | None = None,
        on_reconnecting: OnReconnecting | None = None,
    ) -> AsyncLogStream:
        """Read what the jobs wrote, as typed entries in time order.

        With none of ``tail``, ``since``, ``limit`` or ``cursor``, the newest 100 lines.

        Example:
            ```python
            async with sandbox.logs(job="web", follow=True) as log:
                async for entry in log:
                    if isinstance(entry, LogLine):
                        print(entry.line)
            ```

        Args:
            query: Words, ``"phrases"``, ``/regex/``, ``field:value`` on JSON lines, ``OR`` and
                ``-x``. Left out, every line.
            job: A job's name, or its id when it has none, or a list of them. Left out, every job.
            run: One run of the name. Left out, every run.
            stream: ``stdout``, ``stderr`` or ``both``. Left out, both.
            since: The earliest time (included): a ``datetime`` with a zone, or a ``timedelta``
                ago. Left out, from the oldest kept.
            until: The end time (not included). Left out, up to now.
            tail: The newest this many lines. Left out, see above.
            limit: The most lines in all, oldest first; ``math.inf`` for every line. Left out, no
                limit once ``since``, ``cursor`` or ``follow`` sets where to start.
            context: Lines given around each match, at most 50. Left out, none.
            follow: Stay open and give entries as they happen; a lost connection is opened again
                where it stopped. It ends at ``limit``, once ``until`` has passed, or when you
                leave. Left out, what is there now.
            all_scopes: Read the jobs of every scope. Left out, this sandbox's scope.
            cursor: Go on from an earlier read's ``cursor``. Left out, not from one.
            before: Read the entries older than an earlier read's ``before``.
            busy_timeout: How long to wait while other searches hold the sandbox's search turn.
                Left out, 30 seconds; ``math.inf``: no limit.
            on_reconnecting: Called on each attempt to reconnect. Left out, nothing is.

        Returns:
            The entries, to be iterated once. It also says where the read is.

        Raises:
            InvalidQueryError: The query is refused.
            NotOfferedError: The sandbox does not keep logs.
            SearchBusyError: Other searches held the turn past ``busy_timeout``.
        """
        logs.positive(tail, "tail")
        logs.stream_filter(stream)
        read = logs.Read(
            filters=_api.LogsRequest(
                scope=None if all_scopes else self._scope,
                all_scopes=True if all_scopes else None,
                job=logs.job_filter(job),
                run=None if run is None else count(run, "run"),
                stream=stream,
                query=None if query is None else text(query, "query"),
                since=logs.bound(since, "since"),
                until=logs.bound(until, "until"),
                context=None if context is None else count(context, "context"),
            ),
            tail=tail,
            limit=logs.line_limit(limit),
            follow=follow,
            cursor=None if cursor is None else text(cursor, "cursor"),
            before=None if before is None else text(before, "before"),
            busy_timeout=logs.busy_limit(busy_timeout),
            on_reconnecting=on_reconnecting,
        )
        return logs.AsyncLogStream(self._transport, read)

    async def log_fields(
        self,
        *,
        query: str | None = None,
        job: str | list[str] | tuple[str, ...] | None = None,
        run: int | None = None,
        stream: Literal["stdout", "stderr", "both"] | None = None,
        since: When | None = None,
        until: When | None = None,
        all_scopes: bool = False,
        cursor: str | None = None,
        busy_timeout: Duration | None = None,
    ) -> LogFields:
        """Say which fields the lines that are JSON objects have, their types and commonest values.

        It is over the lines ``logs`` gives for the same filters. When the answer says ``more``,
        pass its ``cursor`` back with the same filters.

        Args:
            query: As for ``logs``. Left out, every line.
            job: A job's name or id, or a list of them. Left out, every job.
            run: One run of the name. Left out, every run.
            stream: ``stdout``, ``stderr`` or ``both``. Left out, both.
            since: The earliest time: a ``datetime`` with a zone, or a ``timedelta`` ago. Left out,
                from the oldest kept.
            until: The end time (not included). Left out, up to now.
            all_scopes: Read the jobs of every scope. Left out, this sandbox's scope.
            cursor: The ``cursor`` of an answer that said ``more``. Left out, from the start.
            busy_timeout: How long to wait for the search turn. Left out, 30 seconds;
                ``math.inf``: no limit.

        Returns:
            The fields, and what was left out of them.

        Raises:
            InvalidQueryError: The query is refused.
            SearchBusyError: Other searches held the turn past ``busy_timeout``.
        """
        logs.stream_filter(stream)
        request = _api.LogFieldsRequest(
            scope=None if all_scopes else self._scope,
            all_scopes=True if all_scopes else None,
            job=logs.job_filter(job),
            run=None if run is None else count(run, "run"),
            stream=stream,
            query=None if query is None else text(query, "query"),
            since=logs.bound(since, "since"),
            until=logs.bound(until, "until"),
            cursor=None if cursor is None else text(cursor, "cursor"),
        )
        busy = logs.Busy(logs.busy_limit(busy_timeout))
        op = logs.request(lambda: _api.read_log_fields_by_body(request))
        return logs.fields_of(op, await logs.ask(self._transport, op, busy))

    async def count_logs(
        self,
        *,
        since: When,
        until: When | None = None,
        query: str | None = None,
        granularity: Duration | None = None,
        calculations: list[LogCalculation] | tuple[LogCalculation, ...] | None = None,
        breakdowns: list[str] | tuple[str, ...] | None = None,
        all_scopes: bool = False,
        cursor: str | None = None,
        busy_timeout: Duration | None = None,
    ) -> LogCounts:
        """Count lines, or compute over their fields, in buckets of time.

        When the answer says ``more``, send the same call with its ``cursor`` and add the counts and
        sums: give ``datetime`` bounds then, so that they stay the same.

        Args:
            since: The start: a ``datetime`` with a zone, or a ``timedelta`` ago.
            until: The end (not included). Left out, now.
            query: As for ``logs``. Left out, every line.
            granularity: The width of a bucket, at least a minute. Left out, the sandbox chooses.
            calculations: What to compute. Left out, the lines are counted.
            breakdowns: Fields to group by. Left out, one group.
            all_scopes: Read the jobs of every scope. Left out, this sandbox's scope.
            cursor: The ``cursor`` of an answer that said ``more``. Left out, from the start.
            busy_timeout: How long to wait for the search turn. Left out, 30 seconds;
                ``math.inf``: no limit.

        Returns:
            A series for each calculation and group.

        Raises:
            InvalidQueryError: The query is refused.
            SearchBusyError: Other searches held the turn past ``busy_timeout``.
        """
        now = datetime.now(UTC)
        width = bounded(granularity, "granularity")
        request = _api.LogAggregationRequest(
            start=logs.instant(since, now, "since"),
            end=logs.instant(timedelta(0) if until is None else until, now, "until"),
            granularity=None if width is None else math.ceil(width),
            query=None if query is None else text(query, "query"),
            calculations=logs.calculation_inputs(calculations),
            breakdowns=logs.breakdown_names(breakdowns),
            cursor=None if cursor is None else text(cursor, "cursor"),
        )
        scope = None if all_scopes else self._scope
        busy = logs.Busy(logs.busy_limit(busy_timeout))
        op = logs.request(
            lambda: _api.aggregate_logs(
                request, scope=scope, all_scopes=True if all_scopes else None
            )
        )
        return logs.counts_of(op, await logs.ask(self._transport, op, busy))
