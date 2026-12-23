"""``sandbox.logs()``: the output of the sandbox's jobs as typed entries, read from ``GET /v1/logs``.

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
import json
from dataclasses import dataclass
from typing import Any, AsyncGenerator, Generator, Sequence

from . import _kernel as K
from ._drive import Emit, NextLine, Op, OpenLogs, Release, Sleep, aiter_items, iter_items
from .errors import (
    AuthError,
    ConflictError,
    EndpointError,
    InvalidRequestError,
    NotOfferedError,
    ProtocolError,
    SandboxError,
    TimeoutError,
    TooLargeError,
    TransportError,
)
from .models import LogEntry, LogExited, LogGap, LogLine, LogReconnecting, LogStarted

#: The most lines one request may ask for.
PAGE_MAX = 10_000
#: The lines a read with no ``tail``, ``since``, ``limit`` or ``cursor`` answers.
DEFAULT_TAIL = 100
#: The most entry text held before it is handed over: one batch of a stream, or the pages of one tail.
HELD_MAX = 32 * 1024 * 1024
_BACKOFF_FIRST_MS = 100
_BACKOFF_MAX_MS = 5_000
_INVALID = ("cursor_query_mismatch", "invalid_request", "invalid_query")

Params = list[tuple[str, str]]


@dataclass(frozen=True, slots=True)
class Query:
    """What ``logs()`` was asked."""

    scope: str
    query: str | None = None
    job: str | Sequence[str] | None = None
    since: str | dt.datetime | None = None
    until: str | dt.datetime | None = None
    tail: int | None = None
    limit: int | None = None
    context: int | None = None
    follow: bool = False
    all_scopes: bool = False
    cursor: str | None = None
    before: str | None = None
    on_reconnecting: Any = None


@dataclass(frozen=True, slots=True)
class _Item:
    """An entry (or none) and what is true once the caller has it. ``None`` leaves a value as it was."""

    entry: LogEntry | None
    cursor: str | None = None
    before: str | None = None
    truncated: bool = False


def _time(name: str, value: str | dt.datetime | None) -> str | None:
    if not isinstance(value, dt.datetime):
        return value
    if value.tzinfo is None:
        raise InvalidRequestError(f"`{name}` is a datetime with a time zone")
    return value.isoformat()


def _params(*pairs: tuple[str, object]) -> Params:
    return [(k, str(v)) for k, v in pairs if v is not None]


def _filters(q: Query) -> Params:
    out: Params = [("all_scopes", "true")] if q.all_scopes else [("scope", q.scope)]
    jobs = [q.job] if isinstance(q.job, str) else list(q.job or ())
    out += [("job", j) for j in jobs]
    return out + _params(
        ("query", q.query),
        ("since", _time("since", q.since)),
        ("until", _time("until", q.until)),
        ("context", q.context),
    )


def _page_limit(remaining: int | None) -> int | None:
    return None if remaining is None else min(remaining, PAGE_MAX)


def _counts(e: LogEntry) -> bool:
    """A line a ``limit`` or ``tail`` counts: not the ``context`` around a match."""
    return isinstance(e, LogLine) and e.match is not False


def _line_count(entries: list[LogEntry]) -> int:
    return sum(1 for e in entries if _counts(e))


def _object(raw: bytes) -> dict[str, Any]:
    try:
        value = json.loads(raw)
    except ValueError:
        raise ProtocolError(f"unreadable logs answer: {raw[:200]!r}") from None
    if not isinstance(value, dict):
        raise ProtocolError("unreadable logs answer: not an object")
    return value


def _entry(v: Any) -> LogEntry:
    try:
        kind = v["type"]
        t, job, run, scope = str(v["t"]), str(v["job"]), int(v["run"]), v.get("scope")
        if kind == "line" and v["stream"] in ("stdout", "stderr"):
            return LogLine(
                t=t,
                job=job,
                run=run,
                scope=scope,
                stream=v["stream"],
                offset=int(v["offset"]),
                line=str(v["line"]),
                level=v.get("level"),
                message=v.get("message"),
                partial=bool(v.get("partial", False)),
                match=v.get("match"),
            )
        if kind == "started":
            return LogStarted(t=t, job=job, run=run, scope=scope)
        if kind == "exited":
            code, signal = int(v["code"]), v.get("signal")
            return LogExited(t=t, job=job, run=run, scope=scope, code=code, signal=signal)
        if kind == "gap":
            lost = v.get("bytes")
            lost = None if lost is None else int(lost)
            return LogGap(t=t, job=job, run=run, scope=scope, bytes=lost)
    except (KeyError, TypeError, ValueError, AttributeError):
        pass
    raise ProtocolError(f"unreadable log entry: {json.dumps(v)[:200]}")


def _error_parts(error: Any) -> tuple[str, str]:
    """``code`` and ``message`` of an error, whether it is a sentence or an object."""
    if isinstance(error, str):
        return "", error
    if isinstance(error, dict):
        return str(error.get("code") or ""), str(error.get("message") or "")
    return "", ""


def _said(code: str, message: str) -> str:
    return f"{code}: {message}" if code else message


def _stopped(error: Any) -> SandboxError:
    """The error frame a stream ends with."""
    code, message = _error_parts(error)
    detail = f"the logs stream stopped: {_said(code, message)}"
    if code in _INVALID:
        return InvalidRequestError(detail)
    if code in ("", "conflict"):
        return ConflictError(detail)
    return EndpointError(detail)


def _refused(status: int, body: bytes, connected: bool) -> SandboxError:
    code, message = "", body[:400].decode("utf-8", "replace").strip()
    try:
        said = _object(body)
    except ProtocolError:
        said = {}
    if "error" in said:
        code, message = _error_parts(said["error"])
    detail = f"logs returned {status}: {_said(code, message)}"
    if status in (401, 403):
        return AuthError(detail, status=status)
    if status == 400:
        return InvalidRequestError(detail, status=status)
    if status == 409:
        return ConflictError(detail, status=status)
    if status in (404, 405) and not connected:
        return NotOfferedError(detail, status=status)
    return EndpointError(detail, status=status)


def _lines() -> Generator[Any, Any, bytes]:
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


def _fetch(params: Params) -> Generator[Any, Any, _Page]:
    opened = yield OpenLogs(params, follow=False)
    body = yield from _lines()
    yield Release()
    if opened.status >= 300:
        raise _refused(opened.status, body, False)
    v = _object(body)
    entries, more = v.get("entries"), v.get("more")
    if not isinstance(entries, list) or not isinstance(more, bool):
        raise ProtocolError("unreadable logs answer: no `entries` or `more`")
    return _Page([_entry(e) for e in entries], v.get("cursor"), v.get("before"), more, len(body))


def _no_progress() -> ProtocolError:
    return ProtocolError(
        "the logs answer says there is more and gives nowhere further to go on from"
    )


def _give(
    entries: list[LogEntry], cursor: str | None, before: str | None, truncated: bool = False
) -> Generator[Any, Any, None]:
    """Emit ``entries``; the last carries the cursor that covers them all (alone, if there are none)."""
    for e in entries[:-1]:
        yield Emit(_Item(e, None, before, truncated))
    yield Emit(_Item(entries[-1] if entries else None, cursor, before, truncated))


def _read(q: Query) -> Op[None]:
    filters = _filters(q)
    remaining = q.limit
    # A read of the newest lines: what it cut is older, and is read with `before`.
    newest = (
        q.tail is not None
        or q.before is not None
        or (q.cursor is None and q.since is None and q.limit is None)
    )
    first = _params(("cursor", q.cursor), ("before", q.before), ("tail", q.tail))
    page = yield from _fetch(filters + first + _params(("limit", _page_limit(remaining))))

    if newest and page.more and page.before is not None:
        want = DEFAULT_TAIL if q.tail is None else q.tail
        pages = [page.entries]
        got, held = _line_count(page.entries), page.size
        more: bool = page.more
        before: str | None = page.before
        while more and before is not None and got < want and held <= HELD_MAX:
            older = yield from _fetch(filters + _params(("before", before), ("tail", want - got)))
            if older.more and not older.entries and older.before == before:
                raise _no_progress()
            pages.append(older.entries)
            got, held = got + _line_count(older.entries), held + older.size
            more, before = older.more, older.before
        entries = [e for p in reversed(pages) for e in p]
        yield from _give(entries, page.cursor, before, more and got < want)
        return

    one = q.tail is not None or q.before is not None
    cursor = q.cursor
    while True:
        yield from _give(page.entries, page.cursor, page.before, one and page.more)
        if remaining is not None:
            remaining -= _line_count(page.entries)
        if one or not page.more or (remaining is not None and remaining <= 0):
            return
        if page.cursor is None or (not page.entries and page.cursor == cursor):
            raise _no_progress()
        cursor = page.cursor
        page = yield from _fetch(
            filters + _params(("cursor", cursor), ("limit", _page_limit(remaining)))
        )


def _follow(q: Query) -> Op[None]:
    remaining = q.limit
    if remaining is not None and remaining <= 0:
        raise InvalidRequestError("`limit` is at least 1")
    k = K.load()
    filters = _filters(q)
    # The last cursor frame's, once one arrived: from then on the stream is read from it.
    resume: str | None = None
    connected = False
    attempts = since_ms = 0
    while True:
        start = (
            _params(("cursor", q.cursor), ("before", q.before), ("tail", q.tail))
            if resume is None
            else [("cursor", resume)]
        )
        params = filters + start + _params(("limit", _page_limit(remaining)), ("follow", "true"))
        retry_after_s = 0
        try:
            opened = yield OpenLogs(params, follow=True)
            if opened.status >= 300:
                if not connected or k.classify("other", opened.status) != K.Class("retry"):
                    body = yield from _lines()
                    raise _refused(opened.status, body, connected)
                retry_after_s = opened.retry_after_s
            else:
                connected = True
                pending: list[LogEntry] = []
                held = 0
                before: str | None = None
                truncated = False
                while (raw := (yield NextLine())) is not None:
                    frame = _object(raw) if raw else {}
                    attempts = 0
                    if "error" in frame:
                        raise _stopped(frame["error"])
                    if "type" in frame:
                        held += len(raw)
                        if held > HELD_MAX:
                            raise TooLargeError(
                                f"more than {HELD_MAX} bytes of log entries came with no cursor after them"
                            )
                        pending.append(_entry(frame))
                        continue
                    cursor = frame.get("cursor")
                    if not isinstance(cursor, str):
                        continue  # a heartbeat
                    before = frame.get("before") or before
                    truncated = truncated or frame.get("more") is True
                    for i, e in enumerate(pending):
                        last = i == len(pending) - 1
                        if remaining is not None and _counts(e):
                            remaining -= 1
                        yield Emit(_Item(e, cursor if last else None, before, truncated))
                        if remaining == 0:
                            return
                    if not pending:
                        yield Emit(_Item(None, cursor, before, truncated))
                    if frame.get("end") is True:
                        return  # the range is over: the only end a follow has of its own
                    resume = cursor
                    pending, held = [], 0
        except (TransportError, TimeoutError):
            # Only a lost connection is read again. Before the first answer there is nothing to go on from.
            if not connected:
                raise
        yield Release()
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

    def __init__(self, q: Query) -> None:
        self.cursor = q.cursor
        self.before = None
        self.truncated = False

    def _take(self, item: _Item) -> LogEntry | None:
        self.cursor = item.cursor or self.cursor
        self.before = item.before or self.before
        self.truncated = self.truncated or item.truncated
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
