"""What ``logs``, ``log_fields`` and ``count_logs`` of a sandbox do: the output of its jobs.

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
from typing import Final, Never, TypeVar, get_args

import msgspec
from msgspec import UNSET

from .. import _api, _kernel
from .._args import Duration, count, is_a, seconds, text
from .._compat import for_async as compat
from .._words import FIELD_TYPES, known
from ..errors import (
    UNREADABLE,
    ConflictError,
    EndpointError,
    ExecdError,
    InvalidRequestError,
    InvalidTypeError,
    NotOfferedError,
    ProtocolError,
    RequestTimeoutError,
    SearchBusyError,
    TooLargeError,
    TransportError,
    from_elsewhere,
)
from ..models import (
    CalculationOp,
    LogCalculation,
    LogCapped,
    LogCounts,
    LogEntry,
    LogExited,
    LogField,
    LogFields,
    LogGap,
    LogLine,
    LogSeries,
    LogStarted,
    LogUnknown,
    LogValue,
    Reconnecting,
)
from .reading import AsyncReading
from .transport import LARGE, AsyncStream, AsyncTransport, Refusal

#: The most lines one request may ask for.
_PAGE_MAX: Final = 10_000
#: The lines a read with no ``tail``, ``since``, ``limit`` or ``cursor`` gives.
_DEFAULT_TAIL: Final = 100
#: How much entry text is held before it is handed over: one batch of a followed read, or the pages
#: of one ``tail``, which are read newest first and given oldest first.
_HELD_MAX: Final = 4 * 1024 * 1024
#: The most a page may be: JSON can make 4 MiB of lines several times as long.
_MAX_PAGE: Final = 32 * 1024 * 1024
_BACKOFF_FIRST: Final = 0.1
_BACKOFF_MAX: Final = 5.0

T = TypeVar("T")
F = TypeVar("F")

When = datetime | timedelta
"""A moment, or how long before now."""


# ---- what is sent ------------------------------------------------------------------------------


def _zoned(value: object, name: str) -> datetime:
    if not isinstance(value, datetime):
        raise InvalidTypeError(f"{name} is a datetime, or a timedelta ago")
    if value.utcoffset() is None:
        raise InvalidRequestError(f"{name} is a datetime with a time zone")
    return value.astimezone(UTC)


def _ago(value: timedelta, name: str) -> timedelta:
    if value < timedelta(0):
        raise InvalidRequestError(f"{name} is how long ago: zero or more")
    return value


def bound(value: When | None, name: str) -> str | None:
    """As ``logs`` and ``log_fields`` send it: a time ago is kept by the sandbox's clock."""
    if value is None:
        return None
    given: object = value
    if isinstance(given, timedelta):
        return f"{math.ceil(_ago(given, name).total_seconds())}s"
    return _zoned(given, name).isoformat()


def instant(value: When, now: datetime, name: str) -> str:
    """As the counts send it: always a time."""
    given: object = value
    if isinstance(given, timedelta):
        return (now - _ago(given, name)).isoformat()
    return _zoned(given, name).isoformat()


def job_filter(job: str | list[str] | tuple[str, ...] | None) -> list[str] | None:
    """The jobs a read is of."""
    if job is None:
        return None
    given: object = job
    if isinstance(given, str):
        return [given]
    if not is_a(job, (list, tuple)):
        raise InvalidTypeError("job is a name, or a list of names")
    names = strings(job, "every job")
    if not names:
        # Sent as no filter, it would read every job.
        raise InvalidRequestError("job is an empty list: leave it out to read every job")
    return names


def strings(value: str | list[str] | tuple[str, ...], name: str) -> list[str]:
    """Each member of a list, which is a ``str``."""
    words: list[object] = [*value]
    return [text(word, name) for word in words]


def positive(value: int | None, name: str) -> None:
    """``value``, when given, is at least 1."""
    if value is not None and count(value, name) < 1:
        raise InvalidRequestError(f"{name} is at least 1")


def line_limit(value: float | None) -> float | None:
    """``limit``: at least 1, or ``math.inf`` for every line."""
    if value is None or value == math.inf:
        return value
    if count(value, "limit") < 1:
        raise InvalidRequestError("limit is at least 1")
    return value


def stream_filter(value: str | None) -> None:
    """``stream`` is one of the three the sandbox takes."""
    if value is not None and text(value, "stream") not in ("stdout", "stderr", "both"):
        raise InvalidRequestError('stream is "stdout", "stderr" or "both"')


def request(build: Callable[[], T]) -> T:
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


def _newer_line(raw: bytes | msgspec.Raw) -> LogLine:
    """A line of a stream this version does not know; any other fault of it is raised again."""
    said = _OBJECT.decode(raw)
    word = said.get("stream")
    if not isinstance(word, str) or word in ("stdout", "stderr"):
        return _LINE.decode(raw)
    return msgspec.convert({**said, "stream": "unknown", "api_stream": word}, LogLine)


def _entry(raw: bytes | msgspec.Raw, kind: str) -> LogEntry:
    if kind == "line":
        try:
            return _LINE.decode(raw)
        except msgspec.ValidationError:
            return _newer_line(raw)
    if kind == "started":
        return _STARTED.decode(raw)
    if kind == "exited":
        return _EXITED.decode(raw)
    if kind == "gap":
        return _GAP.decode(raw)
    return LogUnknown(api_type=kind, raw=_OBJECT.decode(raw))


def _unreadable(error: Exception) -> ProtocolError:
    return ProtocolError(f"unreadable logs answer: {error}")


def _is_line(entry: LogEntry) -> bool:
    """A line a ``limit`` or ``tail`` counts: not the ``context`` around a match."""
    return isinstance(entry, LogLine) and entry.match is not False


def _line_count(entries: Iterable[LogEntry]) -> int:
    return sum(map(_is_line, entries))


def _once(entries: list[LogEntry]) -> list[LogEntry]:
    """Each line once, where it first comes; a match if either copy says it is one."""
    seen: dict[tuple[str | None, str, int, str, str | None, int], int] = {}
    out: list[LogEntry] = []
    for e in entries:
        if not isinstance(e, LogLine):
            out.append(e)
            continue
        key = (e.scope, e.job, e.run, e.stream, e.api_stream, e.offset)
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
    except UNREADABLE as e:
        raise _unreadable(e) from None
    return _Page(
        entries, page.cursor, page.before, page.more, len(body), page.skipped_long_lines or 0
    )


def _no_progress() -> ProtocolError:
    return ProtocolError(
        "the logs answer says there is more and gives nowhere further to go on from"
    )


def _refused(refusal: Refusal, *, connected: bool) -> ExecdError:
    if refusal.status in (404, 405) and not connected and not from_elsewhere(refusal.error):
        return NotOfferedError(refusal.error.message, status=refusal.status)
    return refusal.error


def _stopped(frame: _api.LogsErrorFrame) -> ExecdError:
    """The error a followed read ends with."""
    message = f"the logs stream stopped: {frame.error}"
    if frame.code == "read_failed":
        return EndpointError(message, code="read_failed", status=500)
    return ConflictError(message)


class Busy:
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


async def ask(transport: AsyncTransport, op: _api.Operation[T, F], busy: Busy) -> bytes:
    """One request's whole answer, waiting out other searches."""
    while True:
        got = await transport.try_open(op)
        if isinstance(got, Refusal):
            if got.code != "search_busy":
                raise _refused(got, connected=False)
            await busy.wait(got.retry_after, got.error.message)
            continue
        try:
            return await got.read_all(_MAX_PAGE)
        finally:
            await got.aclose()


# ---- logs() ------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class Read:
    """What ``logs()`` was asked."""

    #: The filters, and nothing about where in them to read.
    filters: _api.LogsRequest
    tail: int | None
    #: ``math.inf``: every line.
    limit: float | None
    follow: bool
    cursor: str | None
    before: str | None
    busy_timeout: float | None
    on_reconnecting: Callable[[Reconnecting], object] | None

    def operation(
        self,
        *,
        cursor: str | None = None,
        before: str | None = None,
        tail: int | None = None,
        limit: float | None = None,
    ) -> _api.Operation[_api.LogsPage, bytes]:
        lines = None if limit is None else int(min(limit, _PAGE_MAX))
        return request(
            lambda: _api.read_logs_by_body(
                msgspec.structs.replace(
                    self.filters,
                    cursor=cursor,
                    before=before,
                    tail=tail,
                    limit=lines,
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
    """Where a read is.

    The generator that reads holds this and not the stream, so that a stream nobody holds is closed
    at once, with no cycle to collect.
    """

    cursor: str | None
    before: str | None = None
    truncated: bool = False
    skipped_long_lines: int = 0


class AsyncLogStream(AsyncReading[LogEntry]):
    """The entries of one ``logs()``, and where the read is."""

    def __init__(self, transport: AsyncTransport, read: Read) -> None:
        """Make the stream. ``logs`` does; a caller does not.

        Args:
            transport: The connection it sends on.
            read: The client's own. What to read.
        """
        self._place = _Place(read.cursor)
        reader = _Reader(transport, read, self._place)
        super().__init__(reader.follow() if read.follow else reader.pages())

    @property
    def cursor(self) -> str | None:
        """Where you have read to: pass it back as ``cursor`` to go on.

        Give the same filters with it. It moves once per batch, so a loop left inside a batch is
        given that batch again.
        """
        return self._place.cursor

    @property
    def before(self) -> str | None:
        """Where the entries older than this read's begin: pass it back as ``before``."""
        return self._place.before

    @property
    def truncated(self) -> bool:
        """Whether a ``tail`` holds fewer lines than asked because the answer was cut.

        ``before`` goes on.
        """
        return self._place.truncated

    @property
    def skipped_long_lines(self) -> int:
        """Lines over 1 MiB a ``query`` left out, unsearched, so far."""
        return self._place.skipped_long_lines


class _Reader:
    """The two ways of reading: pages, and a followed stream."""

    def __init__(self, transport: AsyncTransport, read: Read, place: _Place) -> None:
        self._transport = transport
        self._asked = read
        self._place = place

    # ---- without follow ------------------------------------------------------------------------

    async def _fetch(self, op: _api.Operation[_api.LogsPage, bytes], busy: Busy) -> _Page:
        body = await ask(self._transport, op, busy)
        busy.through()
        # A page this large would hold the event loop for too long.
        large = len(body) > LARGE
        page = await compat.run_in_thread(_page, op, body) if large else _page(op, body)
        self._place.skipped_long_lines += page.skipped
        return page

    async def pages(self) -> AsyncGenerator[LogEntry]:
        read = self._asked
        busy = Busy(read.busy_timeout)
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

    async def _newest(self, page: _Page, busy: Busy) -> tuple[list[LogEntry], str | None]:
        """The newest lines, oldest first, and the cursor after them.

        What does not fit one answer is older (read with ``before``) or, with ``context``, the rest
        of a page (read with its ``cursor``).

        Returns:
            The lines and the cursor, ``None`` at the end.
        """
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
        busy = Busy(read.busy_timeout)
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
                        raise _refused(got, connected=connected)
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
                        except UNREADABLE as e:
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
                read.on_reconnecting(Reconnecting(attempts, now - since))
            backoff = min(_BACKOFF_FIRST * 2 ** min(attempts - 1, 16), _BACKOFF_MAX)
            await compat.sleep(max(retry_after or 0.0, backoff * (0.5 + random.random() / 2)))


# ---- log_fields() and count_logs() -------------------------------------------------------------


def _when(value: str | None) -> datetime | None:
    return None if value is None else msgspec.convert(value, datetime)


def _field(f: _api.LogFieldsFieldsItem) -> LogField:
    values = tuple(LogValue(v.value, v.count) for v in f.values)
    return LogField(
        name=f.name,
        type=known(f.type, FIELD_TYPES) or "unknown",
        api_type=f.type,
        count=f.count,
        values=values,
        capped=f.capped,
    )


def fields_of(op: _api.Operation[_api.LogFields, Never], body: bytes) -> LogFields:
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
    except UNREADABLE as e:
        raise _unreadable(e) from None


_CALCULATIONS: Final = tuple[CalculationOp, ...](get_args(CalculationOp))


def _series(s: _api.LogAggregationSeriesItem) -> LogSeries:
    return LogSeries(
        op=known(s.calculation.op, _CALCULATIONS) or "unknown",
        api_op=s.calculation.op,
        field=s.calculation.field,
        group=s.group,
        values=tuple(s.values),
        total=s.total,
    )


def counts_of(op: _api.Operation[_api.LogAggregation, Never], body: bytes) -> LogCounts:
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
    except UNREADABLE as e:
        raise _unreadable(e) from None


def busy_limit(busy_timeout: Duration | None) -> float | None:
    """Left out is 30 s; ``math.inf`` is no limit."""
    return seconds(30.0 if busy_timeout is None else busy_timeout, "busy_timeout")


def calculation_inputs(
    calculations: list[LogCalculation] | tuple[LogCalculation, ...] | None,
) -> list[_api.LogCalculationInput] | None:
    """The calculations as the request carries them."""
    if calculations is None:
        return None
    if not is_a(calculations, (list, tuple)):
        raise InvalidTypeError("calculations is a list of LogCalculation")
    if not calculations:
        raise InvalidRequestError("calculations is an empty list: leave it out to count lines")
    items: list[object] = [*calculations]
    if not all(isinstance(c, LogCalculation) for c in items):
        raise InvalidTypeError("calculations is a list of LogCalculation")
    return [_api.LogCalculationInput(op=c.op, field=c.field) for c in calculations]


def breakdown_names(breakdowns: list[str] | tuple[str, ...] | None) -> list[str] | None:
    """The fields to group by."""
    if breakdowns is None:
        return None
    if not is_a(breakdowns, (list, tuple)):
        raise InvalidTypeError("breakdowns is a list of field names")
    if not breakdowns:
        raise InvalidRequestError("breakdowns is an empty list: leave it out to have no groups")
    return strings(breakdowns, "every breakdown")
