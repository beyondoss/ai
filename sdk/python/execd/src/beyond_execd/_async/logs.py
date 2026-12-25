"""``logs``, ``log_fields`` and ``count_logs``: the output of the sandbox's jobs.

A followed read is entries with cursor frames between them, each covering what came before it.
Entries are handed over only once their cursor frame arrived, so a cut connection loses what it had
not covered and reads it again from the last cursor. Nothing else is remembered.

There is no queue and no task: what reads the connection is the caller's own ``next``.
"""

from __future__ import annotations

import math
import random
import time
from collections.abc import AsyncGenerator, Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final, Literal, Never, Self, TypeVar

import msgspec
from msgspec import UNSET

from .. import _api, _kernel
from .._args import Duration, seconds
from .._compat import for_async as compat
from ..errors import (
    ConflictError,
    EndpointError,
    ExecdError,
    InvalidRequestError,
    NotOfferedError,
    ProtocolError,
    RequestTimeoutError,
    SearchBusyError,
    TooLargeError,
    TransportError,
)
from ..models import (
    LogCalculation,
    LogCapped,
    LogCounts,
    LogEntry,
    LogExited,
    LogField,
    LogFields,
    LogGap,
    LogLine,
    LogReconnecting,
    LogSeries,
    LogStarted,
    LogUnknown,
    LogValue,
)
from .transport import LARGE, MAX_ANSWER, AsyncStream, AsyncTransport, Refusal

#: The most lines one request may ask for.
_PAGE_MAX: Final = 10_000
#: The lines a read with no ``tail``, ``since``, ``limit`` or ``cursor`` gives.
_DEFAULT_TAIL: Final = 100
#: How much entry text is held before it is handed over: one batch of a followed read, or the pages
#: of one ``tail``, which are read newest first and given oldest first.
_HELD_MAX: Final = 4 * 1024 * 1024
_BACKOFF_FIRST: Final = 0.1
_BACKOFF_MAX: Final = 5.0

T = TypeVar("T")
F = TypeVar("F")

#: When: a time with a zone, or how long ago.
When = datetime | timedelta


# ---- what is sent ------------------------------------------------------------------------------


def _zoned(value: datetime, name: str) -> datetime:
    if value.utcoffset() is None:
        raise InvalidRequestError(f"{name} is a datetime with a time zone")
    return value.astimezone(UTC)


def _ago(value: timedelta, name: str) -> timedelta:
    if value < timedelta(0):
        raise InvalidRequestError(f"{name} is how long ago: zero or more")
    return value


def _bound(value: When | None, name: str) -> str | None:
    """As ``logs`` and ``log_fields`` send it: a time ago is kept by the sandbox's clock."""
    if value is None:
        return None
    if isinstance(value, timedelta):
        return f"{math.ceil(_ago(value, name).total_seconds())}s"
    return _zoned(value, name).isoformat()


def _instant(value: When, now: datetime, name: str) -> str:
    """As the counts send it: always a time."""
    if isinstance(value, timedelta):
        return (now - _ago(value, name)).isoformat()
    return _zoned(value, name).isoformat()


def _jobs(job: str | list[str] | tuple[str, ...] | None) -> list[str] | None:
    if isinstance(job, str):
        return [job]
    if job is None:
        return None
    if not job:
        # Sent as no filter, it would read every job.
        raise InvalidRequestError("job is an empty list: leave it out to read every job")
    return list(job)


def _positive(value: int | None, name: str) -> None:
    if value is not None and value < 1:
        raise InvalidRequestError(f"{name} is at least 1")


def _operation(build: Callable[[], T]) -> T:
    """``build()``, refusing a value that no request can carry."""
    try:
        return build()
    except (UnicodeError, OverflowError, msgspec.MsgspecError):
        raise InvalidRequestError("a logs argument cannot be sent") from None


# ---- what is received --------------------------------------------------------------------------


class _Kind(msgspec.Struct):
    type: str


class _Which(msgspec.Struct):
    """Which members a line of a followed read has."""

    type: object = UNSET
    error: object = UNSET
    cursor: object = UNSET


_KIND: Final = msgspec.json.Decoder(_Kind)
_WHICH: Final = msgspec.json.Decoder(_Which)
_CURSOR: Final = msgspec.json.Decoder(_api.LogsCursorFrame)
_ERROR: Final = msgspec.json.Decoder(_api.LogsErrorFrame)
_OBJECT: Final = msgspec.json.Decoder(dict[str, object])
_LINE: Final = msgspec.json.Decoder(LogLine)
_STARTED: Final = msgspec.json.Decoder(LogStarted)
_EXITED: Final = msgspec.json.Decoder(LogExited)
_GAP: Final = msgspec.json.Decoder(LogGap)


def _entry(raw: bytes | msgspec.Raw, kind: str) -> LogEntry:
    if kind == "line":
        return _LINE.decode(raw)
    if kind == "started":
        return _STARTED.decode(raw)
    if kind == "exited":
        return _EXITED.decode(raw)
    if kind == "gap":
        return _GAP.decode(raw)
    return LogUnknown(kind=kind, raw=_OBJECT.decode(raw))


def _unreadable(error: Exception) -> ProtocolError:
    return ProtocolError(f"unreadable logs answer: {error}")


def _is_line(entry: LogEntry) -> bool:
    """A line a ``limit`` or ``tail`` counts: not the ``context`` around a match."""
    return isinstance(entry, LogLine) and entry.match is not False


def _line_count(entries: Iterable[LogEntry]) -> int:
    return sum(map(_is_line, entries))


def _once(entries: list[LogEntry]) -> list[LogEntry]:
    """Each line once, where it first comes; a match if either copy says it is one."""
    seen: dict[tuple[str | None, str, int, str, int], int] = {}
    out: list[LogEntry] = []
    for e in entries:
        if not isinstance(e, LogLine):
            out.append(e)
            continue
        key = (e.scope, e.job, e.run, e.stream, e.offset)
        at = seen.get(key)
        if at is None:
            seen[key] = len(out)
            out.append(e)
        elif e.match is True:
            out[at] = e
    return out


@dataclass(slots=True)
class _Page:
    entries: list[LogEntry]
    cursor: str | None
    before: str | None
    more: bool
    size: int
    skipped: int


def _page(op: _api.Operation[_api.LogsPage, bytes], body: bytes) -> _Page:
    try:
        page = op.answer(body)
        entries = [_entry(raw, _KIND.decode(raw).type) for raw in page.entries]
    except (msgspec.MsgspecError, UnicodeError, RecursionError) as e:
        raise _unreadable(e) from None
    return _Page(
        entries, page.cursor, page.before, page.more, len(body), page.skipped_long_lines or 0
    )


def _no_progress() -> ProtocolError:
    return ProtocolError(
        "the logs answer says there is more and gives nowhere further to go on from"
    )


def _refused(refusal: Refusal, connected: bool) -> ExecdError:
    if refusal.status in (404, 405) and not connected:
        return NotOfferedError(refusal.error.message, status=refusal.status)
    return refusal.error


def _stopped(frame: _api.LogsErrorFrame) -> ExecdError:
    """The error a followed read ends with."""
    message = f"the logs stream stopped: {frame.error}"
    if frame.code == "read_failed":
        return EndpointError(message, code="read_failed", status=500)
    return ConflictError(message)


class _Busy:
    """The waits for the sandbox's one search turn since an answer last got through."""

    def __init__(self, limit: float | None) -> None:
        self._limit = limit
        self._since: float | None = None

    def through(self) -> None:
        self._since = None

    async def wait(self, retry_after: float | None, why: str) -> None:
        """As ``Retry-After`` says (a second without one) and up to a quarter more."""
        now = time.monotonic()
        if self._since is None:
            self._since = now
        pause = (retry_after or 1.0) * (1 + random.random() / 4)
        if self._limit is not None and now + pause - self._since > self._limit:
            raise SearchBusyError(
                f"the sandbox was busy with other log searches for {self._limit} s: {why}",
                status=503,
                retry_after=retry_after,
            )
        await compat.sleep(pause)


async def _ask(transport: AsyncTransport, op: _api.Operation[T, F], busy: _Busy) -> bytes:
    """One request's whole answer, waiting out other searches."""
    while True:
        got = await transport.try_open(op)
        if isinstance(got, Refusal):
            if got.code != "search_busy":
                raise _refused(got, False)
            await busy.wait(got.retry_after, got.error.message)
            continue
        try:
            return await got.read_all(MAX_ANSWER)
        finally:
            await got.aclose()


# ---- logs() ------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class _Read:
    """What ``logs()`` was asked."""

    #: The filters, and nothing about where in them to read.
    filters: _api.LogsRequest
    tail: int | None
    limit: int | None
    follow: bool
    cursor: str | None
    before: str | None
    busy_timeout: float | None
    on_reconnecting: Callable[[LogReconnecting], object] | None

    def operation(
        self,
        *,
        cursor: str | None = None,
        before: str | None = None,
        tail: int | None = None,
        limit: int | None = None,
    ) -> _api.Operation[_api.LogsPage, bytes]:
        limit = None if limit is None else min(limit, _PAGE_MAX)
        return _operation(
            lambda: _api.read_logs_by_body(
                msgspec.structs.replace(
                    self.filters,
                    cursor=cursor,
                    before=before,
                    tail=tail,
                    limit=limit,
                    follow=True if self.follow else None,
                )
            )
        )

    def newest(self) -> bool:
        """A read of the newest lines: what ``truncated`` is about."""
        return (
            self.tail is not None
            or self.before is not None
            or (self.cursor is None and self.filters.since is None and self.limit is None)
        )


@dataclass(slots=True)
class _Place:
    """Where a read is. The generator that reads holds this and not the stream, so that a stream
    nobody holds is closed at once, with no cycle to collect."""

    cursor: str | None
    before: str | None = None
    truncated: bool = False
    skipped_long_lines: int = 0


class AsyncLogStream:
    """The entries of one ``logs()``, iterated once. Leave the ``async with`` block, or call
    ``aclose``, to let the connection go."""

    def __init__(self, transport: AsyncTransport, read: _Read) -> None:
        self._place = _Place(read.cursor)
        reader = _Reader(transport, read, self._place)
        self._entries = reader.follow() if read.follow else reader.pages()
        self._reading = False

    @property
    def cursor(self) -> str | None:
        """After what you have been given: pass it back as ``cursor``, with the same filters, to go
        on. It moves once per batch, so a loop left inside a batch is given that batch again."""
        return self._place.cursor

    @property
    def before(self) -> str | None:
        """Where the entries older than this read's begin: pass it back as ``before``."""
        return self._place.before

    @property
    def truncated(self) -> bool:
        """A ``tail`` holds fewer lines than asked because the answer was cut short: ``before``
        goes on."""
        return self._place.truncated

    @property
    def skipped_long_lines(self) -> int:
        """Lines over 1 MiB a ``query`` left out, unsearched, so far."""
        return self._place.skipped_long_lines

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> LogEntry:
        if self._reading:
            raise InvalidRequestError(
                "a read of this stream was interrupted, which closed it, or is still running: "
                "go on with a new logs() and this stream's cursor"
            )
        self._reading = True
        try:
            entry = await anext(self._entries)
        except Exception:
            self._reading = False
            raise
        # Not after a cancellation: it closed the stream, and the next read would look like the end.
        self._reading = False
        return entry

    async def aclose(self) -> None:
        await self._entries.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


class _Reader:
    """The two ways of reading: pages, and a followed stream."""

    def __init__(self, transport: AsyncTransport, read: _Read, place: _Place) -> None:
        self._transport = transport
        self._asked = read
        self._place = place

    # ---- without follow ------------------------------------------------------------------------

    async def _fetch(self, op: _api.Operation[_api.LogsPage, bytes], busy: _Busy) -> _Page:
        body = await _ask(self._transport, op, busy)
        busy.through()
        # A page this large would hold the event loop for too long.
        large = len(body) > LARGE
        page = await compat.run_in_thread(_page, op, body) if large else _page(op, body)
        self._place.skipped_long_lines += page.skipped
        return page

    async def pages(self) -> AsyncGenerator[LogEntry]:
        read = self._asked
        busy = _Busy(read.busy_timeout)
        page = await self._fetch(
            read.operation(
                cursor=read.cursor, before=read.before, tail=read.tail, limit=read.limit
            ),
            busy,
        )
        self._place.before = page.before
        if read.newest():
            entries, cursor = await self._newest(page, busy)
            for at, entry in enumerate(entries, 1):
                if at == len(entries):
                    self._place.cursor = cursor
                yield entry
            self._place.cursor = cursor
            return

        remaining = read.limit
        while True:
            start = self._place.cursor
            entries = page.entries
            for at, entry in enumerate(entries, 1):
                if at == len(entries):
                    self._place.cursor = page.cursor or self._place.cursor
                yield entry
            self._place.cursor = page.cursor or self._place.cursor
            if remaining is not None:
                remaining -= _line_count(entries)
            if not page.more or (remaining is not None and remaining <= 0):
                return
            if self._place.cursor is None or (not entries and self._place.cursor == start):
                raise _no_progress()
            page = await self._fetch(
                read.operation(cursor=self._place.cursor, limit=remaining), busy
            )
            self._place.before = page.before

    async def _newest(self, page: _Page, busy: _Busy) -> tuple[list[LogEntry], str | None]:
        """The newest lines, oldest first, and the cursor after them. What does not fit one answer
        is older (read with ``before``) or, with ``context``, the rest of a page (read with its
        ``cursor``)."""
        read = self._asked
        want = _DEFAULT_TAIL if read.tail is None else read.tail
        context = (read.filters.context or 0) > 0
        pages: list[list[LogEntry]] = []  # newest first; each is in time order
        got = held = 0
        paged = read.before is not None
        cursor = page.cursor
        while True:
            entries, before, more = page.entries, page.before, page.more
            held += page.size
            # A page too big for one answer also gives a cursor, which reads the rest of it. Without
            # `context`, the first answer's cursor is where new output begins instead.
            if more and page.cursor is not None and (paged or context):
                rest = page
                while rest.more and rest.cursor is not None and held <= _HELD_MAX:
                    following = await self._fetch(read.operation(cursor=rest.cursor), busy)
                    if not following.entries and following.cursor == rest.cursor:
                        raise _no_progress()
                    entries += following.entries
                    held += following.size
                    rest = following
                if not paged:
                    cursor = rest.cursor or cursor
            pages.append(entries)
            got += _line_count(entries)
            self._place.before = before
            if not more or before is None or got >= want or held > _HELD_MAX:
                self._place.truncated = more and got < want
                break
            page = await self._fetch(read.operation(before=before, tail=want - got), busy)
            paged = True
            if page.more and not page.entries and page.before == before:
                raise _no_progress()
        everything = [e for p in reversed(pages) for e in p]
        # Two pages with `context` can share a line.
        return (_once(everything) if context else everything), cursor or self._place.cursor

    # ---- follow --------------------------------------------------------------------------------

    async def follow(self) -> AsyncGenerator[LogEntry]:
        read = self._asked
        kernel = _kernel.load()
        remaining = read.limit
        # The last cursor frame's, once one arrived: from then on the stream is read from it.
        resume: str | None = None
        connected = False
        attempts = 0  # drops since the cursor last moved
        since = 0.0
        newest = read.newest()
        busy = _Busy(read.busy_timeout)
        while True:
            if resume is None:
                op = read.operation(
                    cursor=read.cursor, before=read.before, tail=read.tail, limit=remaining
                )
            else:
                op = read.operation(cursor=resume, limit=remaining)
            retry_after: float | None = None
            turn_lost: tuple[float | None, str] | None = None
            # The sandbox ended the stream itself, at the limit it was asked for: nothing was lost.
            at_limit = False
            stream: AsyncStream[bytes] | None = None
            try:
                got = await self._transport.try_open(op)
                if isinstance(got, Refusal):
                    if got.code == "search_busy":
                        turn_lost = (got.retry_after, got.error.message)
                    elif not connected or kernel.classify("other", got.status) != _kernel.Class(
                        "retry"
                    ):
                        raise _refused(got, connected)
                    else:
                        retry_after = got.retry_after
                else:
                    stream = got
                    connected = True
                    pending: list[LogEntry] = []
                    held = 0
                    while (raw := await stream.next_line()) is not None:
                        if not raw:
                            continue
                        try:
                            which = _WHICH.decode(raw)
                            if which.error is not UNSET:
                                failed = _ERROR.decode(raw)
                                # Another search held the turn too long: wait, and open again.
                                if failed.code != "search_busy":
                                    raise _stopped(failed)
                                turn_lost = (None, failed.error)
                                break
                            if which.type is not UNSET:
                                held += len(raw)
                                if held > _HELD_MAX:
                                    raise TooLargeError(
                                        f"more than {_HELD_MAX} bytes of log entries came with no "
                                        "cursor after them"
                                    )
                                pending.append(_entry(raw, _KIND.decode(raw).type))
                                continue
                            if which.cursor is UNSET:
                                continue  # a heartbeat
                            frame = _CURSOR.decode(raw)
                        except (msgspec.MsgspecError, UnicodeError, RecursionError) as e:
                            raise _unreadable(e) from None
                        busy.through()
                        self._place.skipped_long_lines += frame.skipped_long_lines or 0
                        self._place.before = frame.before or self._place.before
                        if frame.more and newest and resume is None:
                            self._place.truncated = True
                        if frame.cursor != (read.cursor if resume is None else resume):
                            attempts = 0
                        at_limit = bool(frame.more) and remaining is not None
                        for at, entry in enumerate(pending, 1):
                            if at == len(pending):
                                self._place.cursor = resume = frame.cursor
                            yield entry
                        self._place.cursor = resume = frame.cursor
                        # Asked for no more lines than are left, so the whole batch is wanted and
                        # the cursor is right behind it.
                        if remaining is not None:
                            remaining -= _line_count(pending)
                            if remaining <= 0:
                                return
                        if frame.end:
                            return  # the range is over: the only end a follow has of its own
                        pending, held = [], 0
            except (TransportError, RequestTimeoutError):
                # Only a lost connection is read again. Before the first answer there is nothing
                # to go on from.
                if not connected:
                    raise
            finally:
                if stream is not None:
                    await stream.aclose()
            # More than one request may ask for, or `context` lines counted against it.
            if at_limit and attempts == 0:
                continue
            if turn_lost is not None:
                await busy.wait(*turn_lost)
                continue
            # The stream ended without saying so: it was dropped, and is opened again.
            now = time.monotonic()
            if attempts == 0:
                since = now
            attempts += 1
            if read.on_reconnecting is not None:
                read.on_reconnecting(LogReconnecting(attempts, now - since))
            backoff = min(_BACKOFF_FIRST * 2 ** min(attempts - 1, 16), _BACKOFF_MAX)
            await compat.sleep(max(retry_after or 0.0, backoff * (0.5 + random.random() / 2)))


# ---- log_fields() and count_logs() -------------------------------------------------------------


def _when(value: str | None) -> datetime | None:
    return None if value is None else msgspec.convert(value, datetime)


def _field(f: _api.LogFieldsFieldsItem) -> LogField:
    values = tuple(LogValue(v.value, v.count) for v in f.values)
    return LogField(name=f.name, type=f.type, count=f.count, values=values, capped=f.capped)


def _fields(op: _api.Operation[_api.LogFields, Never], body: bytes) -> LogFields:
    try:
        v = op.answer(body)
        return LogFields(
            fields=tuple(map(_field, v.fields)),
            capped=v.capped,
            reaches_from=_when(v.reaches_from),
            more=bool(v.more),
            cursor=v.cursor,
            counted_until=_when(v.counted_until),
            skipped_long_lines=v.skipped_long_lines or 0,
            unread_long_lines=v.unread_long_lines or 0,
        )
    except (msgspec.MsgspecError, UnicodeError, RecursionError) as e:
        raise _unreadable(e) from None


def _series(s: _api.LogAggregationSeriesItem) -> LogSeries:
    return LogSeries(
        op=s.calculation.op,
        field=s.calculation.field,
        group=s.group,
        values=tuple(s.values),
        total=s.total,
    )


def _counts(op: _api.Operation[_api.LogAggregation, Never], body: bytes) -> LogCounts:
    try:
        v = op.answer(body)
        capped = v.capped
        return LogCounts(
            period_start=msgspec.convert(v.period_start, datetime),
            period_end=msgspec.convert(v.period_end, datetime),
            granularity=timedelta(seconds=v.granularity),
            timestamps=tuple(msgspec.convert(t, datetime) for t in v.timestamps),
            series=tuple(map(_series, v.series)),
            capped=None
            if capped is None
            else LogCapped(capped.lines_dropped, capped.entries, capped.values),
            reaches_from=_when(v.reaches_from),
            more=bool(v.more),
            cursor=v.cursor,
            counted_until=_when(v.counted_until),
            skipped_long_lines=v.skipped_long_lines or 0,
            unread_long_lines=v.unread_long_lines or 0,
        )
    except (msgspec.MsgspecError, UnicodeError, RecursionError, OverflowError) as e:
        raise _unreadable(e) from None


def _calculations(
    calculations: list[LogCalculation] | tuple[LogCalculation, ...] | None,
) -> list[_api.LogCalculationInput] | None:
    if calculations is None:
        return None
    return [_api.LogCalculationInput(op=c.op, field=c.field) for c in calculations]


class AsyncLogMethods:
    """``logs``, ``log_fields`` and ``count_logs`` of a sandbox."""

    _transport: AsyncTransport
    _scope: str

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
        limit: int | None = None,
        context: int | None = None,
        follow: bool = False,
        all_scopes: bool = False,
        cursor: str | None = None,
        before: str | None = None,
        busy_timeout: Duration | None = 30.0,
        on_reconnecting: Callable[[LogReconnecting], object] | None = None,
    ) -> AsyncLogStream:
        """What the jobs wrote, as typed entries in time order. With none of ``tail``, ``since``,
        ``limit`` or ``cursor``, the newest 100 lines.

        ``query`` takes words, ``"phrases"``, ``/regex/``, ``field:value`` on JSON lines, ``OR`` and
        ``-x``. ``job`` is a job's name, or its id when it has none; ``run`` one run of the name.
        ``since`` (included) and ``until`` (not) are a ``datetime`` with a zone or a ``timedelta``
        ago. ``tail`` is the newest lines, ``limit`` the most lines in all, ``context`` the lines
        given around each match.

        ``follow`` stays open and gives entries as they happen. A lost connection is opened again
        where it stopped, so each entry comes once; ``on_reconnecting`` hears of each attempt. It
        ends at ``limit``, once ``until`` has passed, or when you leave.

        ``before`` reads the entries older than an earlier read's. ``busy_timeout`` is how long to
        wait while other searches hold the sandbox's search turn."""
        _positive(tail, "tail")
        _positive(limit, "limit")
        read = _Read(
            filters=_api.LogsRequest(
                scope=None if all_scopes else self._scope,
                all_scopes=True if all_scopes else None,
                job=_jobs(job),
                run=run,
                stream=stream,
                query=query,
                since=_bound(since, "since"),
                until=_bound(until, "until"),
                context=context,
            ),
            tail=tail,
            limit=limit,
            follow=follow,
            cursor=cursor,
            before=before,
            busy_timeout=seconds(busy_timeout, "busy_timeout"),
            on_reconnecting=on_reconnecting,
        )
        return AsyncLogStream(self._transport, read)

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
        busy_timeout: Duration | None = 30.0,
    ) -> LogFields:
        """The fields of the lines that are JSON objects, their types and commonest values, over the
        lines ``logs`` gives for the same filters. When the answer says ``more``, pass its
        ``cursor`` back with the same filters."""
        request = _api.LogFieldsRequest(
            scope=None if all_scopes else self._scope,
            all_scopes=True if all_scopes else None,
            job=_jobs(job),
            run=run,
            stream=stream,
            query=query,
            since=_bound(since, "since"),
            until=_bound(until, "until"),
            cursor=cursor,
        )
        busy = _Busy(seconds(busy_timeout, "busy_timeout"))
        op = _operation(lambda: _api.read_log_fields_by_body(request))
        return _fields(op, await _ask(self._transport, op, busy))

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
        busy_timeout: Duration | None = 30.0,
    ) -> LogCounts:
        """Counts and other calculations over the lines from ``since`` to ``until`` (default: now),
        in buckets of ``granularity`` (at least a minute; default: the sandbox chooses).

        Filter with ``query``. When the answer says ``more``, send the same call with its ``cursor``
        and add the counts and sums: give ``datetime`` bounds then, so that they stay the same."""
        now = datetime.now(UTC)
        width = seconds(granularity, "granularity")
        if isinstance(breakdowns, str):
            raise InvalidRequestError("breakdowns is a list of field names")
        request = _api.LogAggregationRequest(
            start=_instant(since, now, "since"),
            end=_instant(timedelta(0) if until is None else until, now, "until"),
            granularity=None if width is None else math.ceil(width),
            query=query,
            calculations=_calculations(calculations),
            breakdowns=None if breakdowns is None else list(breakdowns),
            cursor=cursor,
        )
        scope = None if all_scopes else self._scope
        busy = _Busy(seconds(busy_timeout, "busy_timeout"))
        op = _operation(
            lambda: _api.aggregate_logs(
                request, scope=scope, all_scopes=True if all_scopes else None
            )
        )
        return _counts(op, await _ask(self._transport, op, busy))
