"""``log_fields()`` and ``log_counts()``: what is in the logs, from ``QUERY /v1/logs/fields`` and
``POST /v1/logs/aggregations`` beside the exec URL, as sans-IO generators. Both answer about the lines ``logs()``
gives for the same filters."""

from __future__ import annotations

import datetime as dt
import json
from typing import Any, Sequence

from . import _logs
from ._drive import LogsQuery, Op, Release
from .errors import ProtocolError
from .models import (
    LogCalculation,
    LogCapped,
    LogCounts,
    LogField,
    LogFields,
    LogSeries,
    LogValue,
)

_OPS = (
    "count",
    "count_distinct",
    "sum",
    "avg",
    "max",
    "min",
    "p50",
    "p75",
    "p90",
    "p95",
    "p99",
    "p999",
)
_TYPES = ("string", "number", "boolean", "mixed")


def _bad(what: str) -> ProtocolError:
    return ProtocolError(f"unreadable logs answer: `{what}`")


def _obj(v: Any, what: str) -> dict[str, Any]:
    if not isinstance(v, dict):
        raise _bad(what)
    return v


def _list(v: Any, what: str) -> list[Any]:
    if not isinstance(v, list):
        raise _bad(what)
    return v


def _str(v: Any, what: str) -> str:
    if not isinstance(v, str):
        raise _bad(what)
    return v


def _int(v: Any, what: str) -> int:
    if not isinstance(v, int) or isinstance(v, bool):
        raise _bad(what)
    return v


def _num(v: Any, what: str) -> float:
    if not isinstance(v, (int, float)) or isinstance(v, bool):
        raise _bad(what)
    return v


def _bool(v: Any, what: str) -> bool:
    if not isinstance(v, bool):
        raise _bad(what)
    return v


def _maybe(v: Any, what: str) -> str | None:
    return None if v is None else _str(v, what)


def _reach(v: dict[str, Any]) -> dict[str, Any]:
    return {
        "reaches_from": _maybe(v.get("reaches_from"), "reaches_from"),
        "more": v.get("more") is True,
        "cursor": _maybe(v.get("cursor"), "cursor"),
        "counted_until": _maybe(v.get("counted_until"), "counted_until"),
        "skipped_long_lines": _int(v.get("skipped_long_lines", 0), "skipped_long_lines"),
        "unread_long_lines": _int(v.get("unread_long_lines", 0), "unread_long_lines"),
    }


def _field(v: Any) -> LogField:
    f = _obj(v, "fields")
    if f.get("type") not in _TYPES:
        raise _bad("fields.type")
    values = []
    for x in _list(f.get("values"), "fields.values"):
        o = _obj(x, "fields.values")
        values.append(
            LogValue(_str(o.get("value"), "fields.values"), _int(o.get("count"), "fields.values"))
        )
    return LogField(
        _str(f.get("name"), "fields.name"),
        f["type"],
        _int(f.get("count"), "fields.count"),
        tuple(values),
        _bool(f.get("capped"), "fields.capped"),
    )


def _series(v: Any) -> LogSeries:
    s = _obj(v, "series")
    calculation = _obj(s.get("calculation"), "series.calculation")
    if calculation.get("op") not in _OPS:
        raise _bad("series.calculation")
    group = _obj(s.get("group"), "series.group")
    total = s.get("total")
    return LogSeries(
        LogCalculation(calculation["op"], _maybe(calculation.get("field"), "series.calculation")),
        {k: _str(x, "series.group") for k, x in group.items()},
        tuple(_num(x, "series.values") for x in _list(s.get("values"), "series.values")),
        None if total is None else _num(total, "series.total"),
    )


def _ask(route: str, params: _logs.Params, body: bytes | None, busy_ms: int) -> Op[dict[str, Any]]:
    """One request, waiting out the sandbox's one search turn as ``logs()`` does."""
    busy = _logs._Busy(busy_ms)
    while True:
        opened = yield LogsQuery(route, params, body)
        answer = yield from _logs._lines()
        yield Release()
        if not _logs._search_busy(opened.status, answer):
            break
        yield busy.wait(opened.retry_after_s, answer.decode("utf-8", "replace"))
    if opened.status >= 300:
        raise _logs._refused(opened.status, answer, False, opened.retry_after_s)
    return _logs._object(answer)


def fields(q: _logs.Query) -> Op[LogFields]:
    params = _logs._filters(q) + ([("cursor", q.cursor)] if q.cursor is not None else [])
    v = yield from _ask("fields", params, None, q.busy_timeout_ms)
    return LogFields(
        fields=tuple(_field(f) for f in _list(v.get("fields"), "fields")),
        capped=_bool(v.get("capped"), "capped"),
        **_reach(v),
    )


def counts(
    scope: str,
    start: str | dt.datetime,
    end: str | dt.datetime,
    granularity_seconds: int | None,
    query: str | None,
    calculations: Sequence[LogCalculation] | None,
    breakdowns: Sequence[str] | None,
    cursor: str | None,
    all_scopes: bool,
    busy_timeout_ms: int,
) -> Op[LogCounts]:
    params = [("all_scopes", "true")] if all_scopes else [("scope", scope)]
    body: dict[str, Any] = {
        "start": _logs._time("start", start),
        "end": _logs._time("end", end),
        "granularity": granularity_seconds,
        "query": query,
        "calculations": None
        if calculations is None
        else [
            {"op": c.op} if c.field is None else {"op": c.op, "field": c.field}
            for c in calculations
        ],
        "breakdowns": None if breakdowns is None else list(breakdowns),
        "cursor": cursor,
    }
    sent = json.dumps({k: x for k, x in body.items() if x is not None}).encode()
    v = yield from _ask("aggregations", params, sent, busy_timeout_ms)
    capped = v.get("capped")
    if capped is not None:
        c = _obj(capped, "capped")
        capped = LogCapped(
            _int(c.get("lines_dropped"), "capped"),
            _bool(c.get("entries"), "capped"),
            _bool(c.get("values"), "capped"),
        )
    return LogCounts(
        period_start=_str(v.get("period_start"), "period_start"),
        period_end=_str(v.get("period_end"), "period_end"),
        granularity_seconds=_int(v.get("granularity"), "granularity"),
        timestamps=tuple(_str(t, "timestamps") for t in _list(v.get("timestamps"), "timestamps")),
        series=tuple(_series(s) for s in _list(v.get("series"), "series")),
        capped=capped,
        **_reach(v),
    )
