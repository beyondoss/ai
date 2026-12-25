"""``sandbox.logs()``: the output of the sandbox's jobs as typed entries, read from ``POST /v1/logs``.

The one promise is that no entry is lost or repeated while the loop runs. A ``follow`` stream is a list of entries
with ``{"cursor": ".."}`` frames between them, each covering everything before it: entries are handed over only
once their cursor frame arrived, so a connection that is cut drops what it had not covered and reads it again from
the last cursor. Nothing else is remembered.

The read is a sans-IO generator like every op (``_drive.py``), so sync and async share it. Each item it emits
carries the cursor that covers it, which :class:`LogStream` takes as it hands the entry over: the async driver runs
ahead of its caller, so the generator's own place would be too far.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import Any, AsyncGenerator, Callable, Final, Literal, Sequence, TypeVar

import msgspec

from . import _api
from . import _kernel as K
from ._api_readers import read_logs_frame
from ._drive import Emit, NextLine, Op, OpenLogs, Release, Sleep, aiter_items, iter_items
from ._errors_old import (
    AuthError,
    ConflictError,
    EndpointError,
    InvalidQueryError,
    InvalidRequestError,
    NotOfferedError,
    ProtocolError,
    SandboxError,
    SearchBusyError,
    TimeoutError,
    TooLargeError,
    TransportError,
    with_answer,
)
from ._models_old import (
    LogEntry,
    LogExited,
    LogGap,
    LogLine,
    LogReconnecting,
    LogStarted,
    LogUnknown,
)

#: The most lines one request may ask for.
PAGE_MAX = 10_000
#: The lines a read with no ``tail``, ``since``, ``limit`` or ``cursor`` answers.
DEFAULT_TAIL = 100
#: How much entry text is collected before it is handed over: one batch of a stream, or the pages of one ``tail``,
#: which are read newest first and given oldest first. A ``tail`` stops asking once it holds this much, so it can hold
#: one answer (about 1 MiB) more.
HELD_MAX = 4 * 1024 * 1024
BUSY_TIMEOUT_MS = 30_000
_BACKOFF_FIRST_MS = 100
_BACKOFF_MAX_MS = 5_000


@dataclass(frozen=True, slots=True)
class Query:
    """What ``logs()`` was asked."""

    scope: str
    query: str | None = None
    job: str | Sequence[str] | None = None
    run: int | None = None
    stream: Literal["stdout", "stderr", "both"] | None = None
    since: str | dt.datetime | None = None
    until: str | dt.datetime | None = None
    tail: int | None = None
    limit: int | None = None
    context: int | None = None
    follow: bool = False
    all_scopes: bool = False
    cursor: str | None = None
    before: str | None = None
    on_reconnecting: Callable[[LogReconnecting], None] | None = None
    busy_timeout_ms: int = BUSY_TIMEOUT_MS


@dataclass(frozen=True, slots=True)
class _Item:
    """An entry (or none) and what is true once the caller has it. ``None`` leaves a value as it was."""

    entry: LogEntry | None
    cursor: str | None = None
    before: str | None = None
    truncated: bool = False
    skipped: int = 0


def rfc3339(name: str, value: str | dt.datetime | None) -> str | None:
    if not isinstance(value, dt.datetime):
        return value
    if value.tzinfo is None:
        raise InvalidRequestError(f"`{name}` is a datetime with a time zone")
    return value.isoformat()


def _jobs(job: str | Sequence[str] | None) -> list[str] | None:
    jobs = [job] if isinstance(job, str) else list(job or ())
    return jobs or None


def logs_request(
    q: Query,
    *,
    cursor: str | None = None,
    before: str | None = None,
    tail: int | None = None,
    limit: int | None = None,
    follow: bool | None = None,
) -> _api.LogsRequest:
    """``q``'s filters, and one request's place in them."""
    return _api.LogsRequest(
        scope=None if q.all_scopes else q.scope,
        all_scopes=True if q.all_scopes else None,
        job=_jobs(q.job),
        run=q.run,
        stream=q.stream,
        query=q.query,
        since=rfc3339("since", q.since),
        until=rfc3339("until", q.until),
        context=q.context,
        cursor=cursor,
        before=before,
        tail=tail,
        limit=limit,
        follow=follow,
    )


R = TypeVar("R")
T = TypeVar("T")


def encoded(build: Callable[[R], T], body: R) -> T:
    """``build(body)``, refusing a value that no request can carry."""
    try:
        return build(body)
    except (UnicodeError, OverflowError) as e:
        raise InvalidRequestError(f"a logs argument cannot be sent: {e}") from None


def decoded(read: Callable[[R], T], raw: R, what: str = "logs answer") -> T:
    """``read(raw)``; whatever is wrong with the bytes is a ``ProtocolError``."""
    try:
        return read(raw)
    except (msgspec.DecodeError, UnicodeError, RecursionError) as e:
        shown = bytes(memoryview(raw)[:200]) if isinstance(raw, (bytes, msgspec.Raw)) else b""
        raise ProtocolError(f"unreadable {what}: {e}: {shown!r}") from None


def _page_limit(remaining: int | None) -> int | None:
    return None if remaining is None else min(remaining, PAGE_MAX)


def _counts(e: LogEntry) -> bool:
    """A line a ``limit`` or ``tail`` counts: not the ``context`` around a match."""
    return isinstance(e, LogLine) and e.match is not False


def _line_count(entries: list[LogEntry]) -> int:
    return sum(1 for e in entries if _counts(e))


_OBJECT: Final = msgspec.json.Decoder(dict[str, object])


def _public(e: _api.LogEntry | _api.UnknownVariant) -> LogEntry:
    if isinstance(e, _api.UnknownVariant):
        return LogUnknown(kind=e.tag, raw=decoded(_OBJECT.decode, e.raw, "log entry"))
    if isinstance(e, _api.LogLine):
        if e.stream not in ("stdout", "stderr"):
            raise ProtocolError(f"unreadable log entry: the stream {e.stream!r}")
        return LogLine(
            t=e.t,
            job=e.job,
            run=e.run,
            scope=e.scope,
            stream="stdout" if e.stream == "stdout" else "stderr",
            offset=e.offset,
            line=e.line,
            level=e.level,
            message=e.message,
            partial=bool(e.partial),
            match=e.match,
            context_cut=bool(e.context_cut),
        )
    if isinstance(e, _api.LogStarted):
        return LogStarted(t=e.t, job=e.job, run=e.run, scope=e.scope)
    if isinstance(e, _api.LogExited):
        return LogExited(t=e.t, job=e.job, run=e.run, scope=e.scope, code=e.code, signal=e.signal)
    return LogGap(t=e.t, job=e.job, run=e.run, scope=e.scope, bytes=e.bytes)


class _ErrorDetail(msgspec.Struct):
    """The ``error`` of a refusal when it is an object. Nothing about it is required: a refusal is quoted as
    far as it can be read."""

    code: object = None
    message: object = None
    at: object = None


class _Refusal(msgspec.Struct):
    error: str | _ErrorDetail | None = None


_REFUSAL: Final = msgspec.json.Decoder(_Refusal)


def _error_of(body: bytes) -> str | _ErrorDetail | None:
    """The ``error`` of a refusal's body: a sentence, or an object."""
    try:
        return _REFUSAL.decode(body).error
    except (msgspec.DecodeError, UnicodeError, RecursionError):
        return None


def _code(error: str | _ErrorDetail | None) -> str:
    return str(error.code or "") if isinstance(error, _ErrorDetail) else ""


def _said(code: str, message: str) -> str:
    return f"{code}: {message}" if code else message


def _stopped(error: str, code: str | None) -> SandboxError:
    """The error frame a stream ends with: a sentence, with ``code: "read_failed"`` when the disk did not give
    output up."""
    detail = f"the logs stream stopped: {error}"
    if code == "read_failed":
        return with_answer(EndpointError(detail, status=500), 500, '{"code": "read_failed"}')
    return ConflictError(detail)


def refused(status: int, body: bytes, connected: bool, retry_after_s: int = 0) -> SandboxError:
    """The error of a refused logs request, carrying what the answer said."""
    text = body.decode("utf-8", "replace")
    return with_answer(_refusal_class(status, body, connected), status, text, retry_after_s)


def _refusal_class(status: int, body: bytes, connected: bool) -> SandboxError:
    error = _error_of(body)
    code, message = _code(error), body[:400].decode("utf-8", "replace").strip()
    at = None
    if isinstance(error, str):
        message = error
    elif error is not None:
        message = str(error.message or "")
        at = error.at if isinstance(error.at, int) else None
    detail = f"logs returned {status}: {_said(code, message)}"
    if status in (401, 403):
        return AuthError(detail, status=status)
    if status == 400 and code == "invalid_query":
        return InvalidQueryError(detail, status=status, at=at)
    if status == 400:
        return InvalidRequestError(detail, status=status)
    if status == 409:
        return ConflictError(detail, status=status)
    if status in (404, 405) and not connected:
        return NotOfferedError(detail, status=status)
    return EndpointError(detail, status=status)


def body_lines() -> Op[bytes]:
    """Every line of the open answer, joined: a page's whole body."""
    body = bytearray()
    while (raw := (yield NextLine())) is not None:
        body += raw
    return bytes(body)


@dataclass(slots=True)
class _Page:
    entries: list[LogEntry]
    cursor: str | None
    before: str | None
    more: bool
    size: int
    skipped: int


class Busy:
    """The waits for the sandbox's search turn since an answer last got through."""

    def __init__(self, limit_ms: int) -> None:
        self.limit_ms = limit_ms
        self.since: int | None = None

    def through(self) -> None:
        self.since = None

    def wait(self, retry_after_s: int, why: str) -> Sleep:
        """As ``Retry-After`` says (a second without one) and up to a quarter more, or raises once it is too long."""
        now = K.now_ms()
        if self.since is None:
            self.since = now
        ms = (retry_after_s or 1) * (1000 + K.draw() % 251)
        if now + ms - self.since > self.limit_ms:
            raise SearchBusyError(
                f"the sandbox was busy with other log searches for {self.limit_ms} ms: {why}",
                status=503,
            )
        return Sleep(now + ms)


def search_busy(status: int, body: bytes) -> bool:
    """A ``503`` that says other searches held the turn: not a failure, only a wait."""
    return status == 503 and _code(_error_of(body)) == "search_busy"


def _fetch(request: _api.LogsRequest, busy_ms: int) -> Op[_Page]:
    op = encoded(_api.read_logs_by_body, request)
    busy = Busy(busy_ms)
    while True:
        opened = yield OpenLogs(op, follow=False)
        body = yield from body_lines()
        yield Release()
        if not search_busy(opened.status, body):
            break
        yield busy.wait(opened.retry_after_s, body.decode("utf-8", "replace"))
    if opened.status >= 300:
        raise refused(opened.status, body, False, opened.retry_after_s)
    page = decoded(op.answer, body)
    return _Page(
        [_public(decoded(_api.read_log_entry, e, "log entry")) for e in page.entries],
        page.cursor,
        page.before,
        page.more,
        len(body),
        page.skipped_long_lines or 0,
    )


def _no_progress() -> ProtocolError:
    return ProtocolError(
        "the logs answer says there is more and gives nowhere further to go on from"
    )


def _give(
    entries: list[LogEntry],
    cursor: str | None,
    before: str | None,
    truncated: bool = False,
    skipped: int = 0,
) -> Op[None]:
    """Emit ``entries``; the last carries the cursor that covers them all (alone, if there are none)."""
    for e in entries[:-1]:
        yield Emit(_Item(e, None, before, truncated, skipped))
        skipped = 0  # counted once
    yield Emit(_Item(entries[-1] if entries else None, cursor, before, truncated, skipped))


def _once(entries: list[LogEntry]) -> list[LogEntry]:
    """Each line once, where it first comes; a match if either copy says it is one."""
    seen: dict[tuple[object, ...], int] = {}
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


def _newest(q: Query, page: _Page) -> Op[None]:
    """A read of the newest lines: what does not fit one answer is older (read with ``before``) or, with ``context``,
    the rest of a page (read with its ``cursor``)."""
    want = DEFAULT_TAIL if q.tail is None else q.tail
    context = (q.context or 0) > 0
    pages: list[list[LogEntry]] = []  # newest first here; each is in time order
    got = held = 0
    skipped = page.skipped
    paged = q.before is not None
    cursor = page.cursor
    while True:
        entries, before, more = page.entries, page.before, page.more
        held += page.size
        # A page too big for one answer also gives a cursor, which reads the rest of it. Without `context`, the
        # first answer's cursor is where new output begins instead.
        if more and page.cursor is not None and (paged or context):
            rest = page
            while rest.more and rest.cursor is not None and held <= HELD_MAX:
                following = yield from _fetch(
                    logs_request(q, cursor=rest.cursor), q.busy_timeout_ms
                )
                skipped += following.skipped
                if not following.entries and following.cursor == rest.cursor:
                    raise _no_progress()
                entries += following.entries
                held += following.size
                rest = following
            if not paged:
                cursor = rest.cursor or cursor
        pages.append(entries)
        got += _line_count(entries)
        if not more or before is None or got >= want or held > HELD_MAX:
            break
        page = yield from _fetch(logs_request(q, before=before, tail=want - got), q.busy_timeout_ms)
        skipped += page.skipped
        paged = True
        if page.more and not page.entries and page.before == before:
            raise _no_progress()
    everything = [e for p in reversed(pages) for e in p]
    # Two pages with `context` can share a line.
    if context:
        everything = _once(everything)
    yield from _give(everything, cursor, before, more and got < want, skipped)


def _read(q: Query) -> Op[None]:
    remaining = q.limit
    newest = (
        q.tail is not None
        or q.before is not None
        or (q.cursor is None and q.since is None and q.limit is None)
    )
    first = logs_request(
        q, cursor=q.cursor, before=q.before, tail=q.tail, limit=_page_limit(remaining)
    )
    page = yield from _fetch(first, q.busy_timeout_ms)
    if newest:
        yield from _newest(q, page)
        return

    cursor = q.cursor
    while True:
        yield from _give(page.entries, page.cursor, page.before, skipped=page.skipped)
        if remaining is not None:
            remaining -= _line_count(page.entries)
        if not page.more or (remaining is not None and remaining <= 0):
            return
        if page.cursor is None or (not page.entries and page.cursor == cursor):
            raise _no_progress()
        cursor = page.cursor
        following = logs_request(q, cursor=cursor, limit=_page_limit(remaining))
        page = yield from _fetch(following, q.busy_timeout_ms)


def _follow(q: Query) -> Op[None]:
    remaining = q.limit
    if remaining is not None and remaining <= 0:
        raise InvalidRequestError("`limit` is at least 1")
    k = K.load()
    # The last cursor frame's, once one arrived: from then on the stream is read from it.
    resume: str | None = None
    connected = False
    attempts = since_ms = 0  # drops since the cursor last moved
    busy = Busy(q.busy_timeout_ms)
    # A read of the newest lines: what ``truncated`` is about.
    newest = q.tail is not None or (q.cursor is None and q.since is None and q.limit is None)
    while True:
        limit = _page_limit(remaining)
        request = (
            logs_request(q, cursor=q.cursor, before=q.before, tail=q.tail, limit=limit, follow=True)
            if resume is None
            else logs_request(q, cursor=resume, limit=limit, follow=True)
        )
        op = encoded(_api.read_logs_by_body, request)
        retry_after_s = 0
        turn_lost: tuple[int, str] | None = None
        # The sandbox ended the stream itself, at the limit it was asked for: nothing was lost.
        at_limit = False
        try:
            opened = yield OpenLogs(op, follow=True)
            if opened.status >= 300:
                body = yield from body_lines()
                if search_busy(opened.status, body):
                    turn_lost = (opened.retry_after_s, body.decode("utf-8", "replace"))
                elif not connected or k.classify("other", opened.status) != K.Class("retry"):
                    raise refused(opened.status, body, connected, opened.retry_after_s)
                else:
                    retry_after_s = opened.retry_after_s
            else:
                connected = True
                pending: list[LogEntry] = []
                held = 0
                before: str | None = None
                truncated = False
                while (raw := (yield NextLine())) is not None:
                    frame = decoded(read_logs_frame, raw) if raw else _api.LogsHeartbeat()
                    if isinstance(frame, _api.LogsErrorFrame):
                        # Another search held the turn too long: wait, and open again.
                        if frame.code == "search_busy":
                            turn_lost = (0, frame.error)
                            break
                        raise _stopped(frame.error, frame.code)
                    if isinstance(frame, _api.LogsHeartbeat):
                        continue
                    if not isinstance(frame, _api.LogsCursorFrame):
                        held += len(raw)
                        if held > HELD_MAX:
                            raise TooLargeError(
                                f"more than {HELD_MAX} bytes of log entries came with no cursor after them"
                            )
                        pending.append(_public(frame))
                        continue
                    cursor = frame.cursor
                    busy.through()
                    skipped = frame.skipped_long_lines or 0
                    before = frame.before or before
                    truncated = truncated or (frame.more is True and newest and resume is None)
                    if cursor != (q.cursor if resume is None else resume):
                        attempts = 0
                    at_limit = frame.more is True and remaining is not None
                    yield from _give(pending, cursor, before, truncated, skipped)
                    # Asked for no more lines than are left, so the whole batch is wanted and the cursor is
                    # right behind it.
                    if remaining is not None:
                        remaining -= _line_count(pending)
                        if remaining <= 0:
                            return
                    if frame.end is True:
                        return  # the range is over: the only end a follow has of its own
                    resume = cursor
                    pending, held = [], 0
        except (TransportError, TimeoutError):
            # Only a lost connection is read again. Before the first answer there is nothing to go on from.
            if not connected:
                raise
        yield Release()
        # More than one request may ask for, or ``context`` lines counted against it: ask for the rest.
        if at_limit and attempts == 0:
            continue
        if turn_lost is not None:
            yield busy.wait(*turn_lost)
            continue
        # The stream ended without saying so: it was dropped, and is opened again.
        if attempts == 0:
            since_ms = K.now_ms()
        attempts += 1
        if q.on_reconnecting is not None:
            q.on_reconnecting(LogReconnecting(attempts, K.elapsed_ms(since_ms)))
        backoff = min(_BACKOFF_FIRST_MS * 2 ** min(attempts - 1, 16), _BACKOFF_MAX_MS)
        jittered = backoff // 2 + K.draw() % (backoff // 2 + 1)
        yield Sleep(K.now_ms() + max(retry_after_s * 1000, jittered))


def _op(q: Query) -> Op[None]:
    return _follow(q) if q.follow else _read(q)


class _Stream:
    #: After what you have been given: pass it back as ``cursor``, with the same filters, to go on. The sandbox
    #: moves it once per batch, so a loop left in the middle of a batch is given that batch again, and never skips.
    cursor: str | None
    #: Where the page before this read begins, when the sandbox keeps older entries: pass it back as ``before``.
    before: str | None
    #: A ``tail`` that holds fewer lines than asked because the answer was cut short; ``before`` goes on.
    truncated: bool
    #: Lines over 1 MiB that a ``query`` left out, unsearched, in what has been read so far.
    skipped_long_lines: int

    def __init__(self, q: Query) -> None:
        self.cursor = q.cursor
        self.before = None
        self.truncated = False
        self.skipped_long_lines = 0

    def _take(self, item: _Item) -> LogEntry | None:
        self.cursor = item.cursor or self.cursor
        self.before = item.before or self.before
        self.truncated = self.truncated or item.truncated
        self.skipped_long_lines += item.skipped
        return item.entry


class LogStream(_Stream):
    """The entries of one read, iterated once. Dropping it, ``close()`` or leaving ``with`` closes the
    connection."""

    def __init__(self, q: Query, transport: Any) -> None:
        super().__init__(q)
        _check(transport)
        self._items = iter_items(_op(q), transport)

    def __iter__(self) -> LogStream:
        return self

    def __next__(self) -> LogEntry:
        while True:
            entry = self._take(next(self._items))
            if entry is not None:
                return entry

    def close(self) -> None:
        self._items.close()

    def __enter__(self) -> LogStream:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class AsyncLogStream(_Stream):
    """:class:`LogStream` for asyncio: ``async for``; ``aclose()`` or leaving ``async with`` closes the
    connection, as cancelling the task that reads it does."""

    def __init__(self, q: Query, transport: Any) -> None:
        super().__init__(q)
        _check(transport)
        self._items: AsyncGenerator[Any, None] = aiter_items(_op(q), transport)

    def __aiter__(self) -> AsyncLogStream:
        return self

    async def __anext__(self) -> LogEntry:
        while True:
            entry = self._take(await self._items.__anext__())
            if entry is not None:
                return entry

    async def aclose(self) -> None:
        await self._items.aclose()

    async def __aenter__(self) -> AsyncLogStream:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()


def _check(transport: Any) -> None:
    if not hasattr(transport, "logs_open"):
        raise NotOfferedError("this transport does not read logs")
