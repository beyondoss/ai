"""Layer 3: a :class:`Sandbox` that gathers exec, files and jobs, and always exposes raw exec."""

from __future__ import annotations

import datetime as dt
import os
import ssl
from typing import Callable, Literal, Sequence

from . import _bulk, _log_stats
from ._drive import adrive, drive
from ._logs import BUSY_TIMEOUT_MS, AsyncLogStream, LogStream, Query
from ._models_old import (
    Capabilities,
    ExecResult,
    Frame,
    LogCalculation,
    LogCounts,
    LogFields,
    LogReconnecting,
    Transfer,
)
from .atransport import AsyncFrameStream, AsyncHttpTransport, AsyncJobTransport, AsyncToken
from .files import AsyncFiles, CapsOverride, Files
from .jobs import AsyncJobs, Jobs
from .transport import FrameStream, HttpTransport, JobTransport, Token


class Frames:
    """The frames of a running command: iterate them; ``close()`` (or leaving ``with``) kills it."""

    def __init__(self, inner: FrameStream) -> None:
        self._inner = inner

    def __iter__(self) -> Frames:
        return self

    def __next__(self) -> Frame:
        return next(self._inner)

    def close(self) -> None:
        self._inner.close()

    def __enter__(self) -> Frames:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class AsyncFrames:
    """:class:`Frames` for asyncio: ``async for``, ``async with``, ``aclose()``."""

    def __init__(self, inner: AsyncFrameStream) -> None:
        self._inner = inner

    def __aiter__(self) -> AsyncFrames:
        return self

    async def __anext__(self) -> Frame:
        return await self._inner.__anext__()

    async def aclose(self) -> None:
        await self._inner.aclose()

    async def __aenter__(self) -> AsyncFrames:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()


class Sandbox:
    """One sandbox behind a :class:`Transport`.

    ``sandbox.exec`` and ``sandbox.stream`` are the raw calls; ``sandbox.files`` and
    ``sandbox.jobs`` are built on them. ``sandbox.transport`` is yours to use directly.
    """

    def __init__(
        self,
        transport: JobTransport,
        *,
        override: CapsOverride | None = None,
        scope: str = "default",
    ) -> None:
        self.transport = transport
        self.files = Files(transport, override=override)
        self.jobs = Jobs(transport, scope)

    @classmethod
    def connect(
        cls,
        url: str,
        token: Token = None,
        *,
        headers: dict[str, str] | None = None,
        ssl_context: ssl.SSLContext | None = None,
        override: CapsOverride | None = None,
        scope: str = "default",
    ) -> Sandbox:
        """Connect to an exec endpoint and probe once. A bad URL or token fails here.

        For a transport you already hold with no probe, construct :class:`Sandbox` directly.
        """
        http = HttpTransport(url, token, headers=headers, ssl_context=ssl_context)
        sb = cls(http, override=override, scope=scope)
        sb.capabilities()
        return sb

    def exec(
        self,
        command: str,
        args: Sequence[str] = (),
        *,
        cwd: str | None = None,
        timeout_ms: int | None = None,
        stdin: bytes | None = None,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        """Run one command. A non-zero exit is a result; a transport failure raises. ``env`` is the
        command's own environment (``NotOfferedError`` if the endpoint predates it)."""
        extra = {"env": env} if env else {}
        return self.transport.run(
            command, args, cwd=cwd, timeout_ms=timeout_ms, stdin=stdin, **extra
        )

    def stream(
        self,
        command: str,
        args: Sequence[str] = (),
        *,
        cwd: str | None = None,
        timeout_ms: int | None = None,
    ) -> Frames:
        """Run a command and iterate its frames as they arrive. ``close()`` kills it."""
        return Frames(self.transport.stream(command, args, cwd=cwd, timeout_ms=timeout_ms))

    def logs(
        self,
        *,
        query: str | None = None,
        job: str | Sequence[str] | None = None,
        run: int | None = None,
        stream: Literal["stdout", "stderr", "both"] | None = None,
        since: str | dt.datetime | None = None,
        until: str | dt.datetime | None = None,
        tail: int | None = None,
        limit: int | None = None,
        context: int | None = None,
        follow: bool = False,
        all_scopes: bool = False,
        cursor: str | None = None,
        before: str | None = None,
        on_reconnecting: Callable[[LogReconnecting], None] | None = None,
        busy_timeout_ms: int = BUSY_TIMEOUT_MS,
    ) -> LogStream:
        """The output of the sandbox's jobs (those of ``jobs``' scope) as typed entries, in time order.

        ``query`` is what to match, such as ``level:>=warn``. ``job`` names one program or several; ``run`` is one
        run of the name, ``stream`` one output stream.
        ``since`` (included) and ``until`` (not) are ``"10m"``, ``"2h"``, an RFC 3339 time or an aware
        ``datetime``. ``tail`` is the newest N lines; ``limit`` stops after N lines. ``context`` adds N
        lines around each match. A ``follow`` ends once ``until`` has passed. Without ``follow`` it reads to the end; with it, it stays open and
        reopens a lost connection where it stopped. ``cursor`` and ``before`` are an earlier read's, with
        the same filters. Searches run one at a time in a sandbox: a busy one is waited for, ``busy_timeout_ms`` at most,
        then raises ``SearchBusyError``."""
        q = Query(
            self.jobs.name,
            query=query,
            job=job,
            run=run,
            stream=stream,
            since=since,
            until=until,
            tail=tail,
            limit=limit,
            context=context,
            follow=follow,
            all_scopes=all_scopes,
            cursor=cursor,
            before=before,
            on_reconnecting=on_reconnecting,
            busy_timeout_ms=busy_timeout_ms,
        )
        return LogStream(q, self.transport)

    def log_fields(
        self,
        *,
        query: str | None = None,
        job: str | Sequence[str] | None = None,
        run: int | None = None,
        stream: Literal["stdout", "stderr", "both"] | None = None,
        since: str | dt.datetime | None = None,
        until: str | dt.datetime | None = None,
        all_scopes: bool = False,
        cursor: str | None = None,
        busy_timeout_ms: int = BUSY_TIMEOUT_MS,
    ) -> LogFields:
        """What fields the lines ``logs()`` gives for these filters have, with their most common values. When
        ``more``, pass ``cursor`` to count the rest."""
        q = Query(
            self.jobs.name,
            query=query,
            job=job,
            run=run,
            stream=stream,
            since=since,
            until=until,
            all_scopes=all_scopes,
            cursor=cursor,
            busy_timeout_ms=busy_timeout_ms,
        )
        return drive(_log_stats.fields(q), self.transport)

    def log_counts(
        self,
        start: str | dt.datetime,
        end: str | dt.datetime,
        *,
        granularity_seconds: int | None = None,
        query: str | None = None,
        calculations: Sequence[LogCalculation] | None = None,
        breakdowns: Sequence[str] | None = None,
        cursor: str | None = None,
        all_scopes: bool = False,
        busy_timeout_ms: int = BUSY_TIMEOUT_MS,
    ) -> LogCounts:
        """Counts over time of the lines from ``start`` to ``end``: up to 8 ``calculations``, grouped by up to 4
        ``breakdowns``, in buckets of at least 60 seconds. When ``more``, send ``cursor`` with the same
        arguments and add the counts and sums."""
        op = _log_stats.counts(
            self.jobs.name,
            start,
            end,
            granularity_seconds,
            query,
            calculations,
            breakdowns,
            cursor,
            all_scopes,
            busy_timeout_ms,
        )
        return drive(op, self.transport)

    def upload(
        self,
        sources: str | os.PathLike[str] | Sequence[str | os.PathLike[str]],
        remote_dir: str,
        *,
        chunk_bytes: int | None = None,
    ) -> Transfer:
        """Copy local files into the sandbox directory ``remote_dir`` as a tar stream.

        ``sources`` is a local directory (its contents land directly in ``remote_dir``) or a list
        of paths (each lands under its base name). Modes, symlinks and mtimes are kept; a link is
        never followed. One request when the archive fits ``chunk_bytes`` (default 16 MiB), else
        a staged upload in chunks.
        """
        return drive(_bulk.upload(sources, remote_dir, chunk_bytes), self.transport)

    def download(self, remote_path: str, local_dir: str | os.PathLike[str]) -> Transfer:
        """Copy a sandbox directory's contents (or one file) into ``local_dir`` (created if
        missing), streaming. Nothing is ever written through a link."""
        return drive(_bulk.download(remote_path, local_dir), self.transport)

    def capabilities(self) -> Capabilities:
        """What the sandbox's environment offers (probed once, cached)."""
        return self.files.capabilities()

    def close(self) -> None:
        close = getattr(self.transport, "close", None)
        if close:
            close()

    def __enter__(self) -> Sandbox:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class AsyncSandbox:
    """:class:`Sandbox` for asyncio."""

    def __init__(
        self,
        transport: AsyncJobTransport,
        *,
        override: CapsOverride | None = None,
        scope: str = "default",
    ) -> None:
        self.transport = transport
        self.files = AsyncFiles(transport, override=override)
        self.jobs = AsyncJobs(transport, scope)

    @classmethod
    async def connect(
        cls,
        url: str,
        token: AsyncToken = None,
        *,
        headers: dict[str, str] | None = None,
        ssl_context: ssl.SSLContext | None = None,
        override: CapsOverride | None = None,
        scope: str = "default",
    ) -> AsyncSandbox:
        """Connect to an exec endpoint and probe once. A bad URL or token fails here.

        For a transport you already hold with no probe, construct :class:`AsyncSandbox` directly.
        """
        http = AsyncHttpTransport(url, token, headers=headers, ssl_context=ssl_context)
        sb = cls(http, override=override, scope=scope)
        await sb.capabilities()
        return sb

    async def exec(
        self,
        command: str,
        args: Sequence[str] = (),
        *,
        cwd: str | None = None,
        timeout_ms: int | None = None,
        stdin: bytes | None = None,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        extra = {"env": env} if env else {}
        return await self.transport.run(
            command, args, cwd=cwd, timeout_ms=timeout_ms, stdin=stdin, **extra
        )

    async def stream(
        self,
        command: str,
        args: Sequence[str] = (),
        *,
        cwd: str | None = None,
        timeout_ms: int | None = None,
    ) -> AsyncFrames:
        return AsyncFrames(
            await self.transport.stream(command, args, cwd=cwd, timeout_ms=timeout_ms)
        )

    def logs(
        self,
        *,
        query: str | None = None,
        job: str | Sequence[str] | None = None,
        run: int | None = None,
        stream: Literal["stdout", "stderr", "both"] | None = None,
        since: str | dt.datetime | None = None,
        until: str | dt.datetime | None = None,
        tail: int | None = None,
        limit: int | None = None,
        context: int | None = None,
        follow: bool = False,
        all_scopes: bool = False,
        cursor: str | None = None,
        before: str | None = None,
        on_reconnecting: Callable[[LogReconnecting], None] | None = None,
        busy_timeout_ms: int = BUSY_TIMEOUT_MS,
    ) -> AsyncLogStream:
        """The output of the sandbox's jobs (those of ``jobs``' scope) as typed entries, in time order.

        ``query`` is what to match, such as ``level:>=warn``. ``job`` names one program or several; ``run`` is one
        run of the name, ``stream`` one output stream.
        ``since`` (included) and ``until`` (not) are ``"10m"``, ``"2h"``, an RFC 3339 time or an aware
        ``datetime``. ``tail`` is the newest N lines; ``limit`` stops after N lines. ``context`` adds N
        lines around each match. A ``follow`` ends once ``until`` has passed. Without ``follow`` it reads to the end; with it, it stays open and
        reopens a lost connection where it stopped. ``cursor`` and ``before`` are an earlier read's, with
        the same filters. Searches run one at a time in a sandbox: a busy one is waited for, ``busy_timeout_ms`` at most,
        then raises ``SearchBusyError``."""
        q = Query(
            self.jobs.name,
            query=query,
            job=job,
            run=run,
            stream=stream,
            since=since,
            until=until,
            tail=tail,
            limit=limit,
            context=context,
            follow=follow,
            all_scopes=all_scopes,
            cursor=cursor,
            before=before,
            on_reconnecting=on_reconnecting,
            busy_timeout_ms=busy_timeout_ms,
        )
        return AsyncLogStream(q, self.transport)

    async def log_fields(
        self,
        *,
        query: str | None = None,
        job: str | Sequence[str] | None = None,
        run: int | None = None,
        stream: Literal["stdout", "stderr", "both"] | None = None,
        since: str | dt.datetime | None = None,
        until: str | dt.datetime | None = None,
        all_scopes: bool = False,
        cursor: str | None = None,
        busy_timeout_ms: int = BUSY_TIMEOUT_MS,
    ) -> LogFields:
        """What fields the lines ``logs()`` gives for these filters have, with their most common values. When
        ``more``, pass ``cursor`` to count the rest."""
        q = Query(
            self.jobs.name,
            query=query,
            job=job,
            run=run,
            stream=stream,
            since=since,
            until=until,
            all_scopes=all_scopes,
            cursor=cursor,
            busy_timeout_ms=busy_timeout_ms,
        )
        return await adrive(_log_stats.fields(q), self.transport)

    async def log_counts(
        self,
        start: str | dt.datetime,
        end: str | dt.datetime,
        *,
        granularity_seconds: int | None = None,
        query: str | None = None,
        calculations: Sequence[LogCalculation] | None = None,
        breakdowns: Sequence[str] | None = None,
        cursor: str | None = None,
        all_scopes: bool = False,
        busy_timeout_ms: int = BUSY_TIMEOUT_MS,
    ) -> LogCounts:
        """Counts over time of the lines from ``start`` to ``end``: up to 8 ``calculations``, grouped by up to 4
        ``breakdowns``, in buckets of at least 60 seconds. When ``more``, send ``cursor`` with the same
        arguments and add the counts and sums."""
        op = _log_stats.counts(
            self.jobs.name,
            start,
            end,
            granularity_seconds,
            query,
            calculations,
            breakdowns,
            cursor,
            all_scopes,
            busy_timeout_ms,
        )
        return await adrive(op, self.transport)

    async def upload(
        self,
        sources: str | os.PathLike[str] | Sequence[str | os.PathLike[str]],
        remote_dir: str,
        *,
        chunk_bytes: int | None = None,
    ) -> Transfer:
        """Copy local files into the sandbox directory ``remote_dir`` as a tar stream.

        ``sources`` is a local directory (its contents land directly in ``remote_dir``) or a list
        of paths (each lands under its base name). Modes, symlinks and mtimes are kept; a link is
        never followed. One request when the archive fits ``chunk_bytes`` (default 16 MiB), else
        a staged upload in chunks.
        """
        return await adrive(_bulk.upload(sources, remote_dir, chunk_bytes), self.transport)

    async def download(self, remote_path: str, local_dir: str | os.PathLike[str]) -> Transfer:
        """Copy a sandbox directory's contents (or one file) into ``local_dir`` (created if
        missing), streaming. Nothing is ever written through a link."""
        return await adrive(_bulk.download(remote_path, local_dir), self.transport)

    async def capabilities(self) -> Capabilities:
        return await self.files.capabilities()

    async def aclose(self) -> None:
        close = getattr(self.transport, "aclose", None)
        if close:
            await close()

    async def __aenter__(self) -> AsyncSandbox:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()
