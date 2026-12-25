"""``log_fields()`` and ``log_counts()``: what is in the logs, from ``POST /v1/logs/fields`` and
``POST /v1/logs/aggregations`` beside the exec URL, as sans-IO generators. Both answer about the lines ``logs()``
gives for the same filters."""

from __future__ import annotations

import datetime as dt
from typing import Sequence, TypeGuard, TypeVar, get_args

from . import _api
from ._drive import Op, OpenLogs, Release
from ._errors_old import InvalidRequestError
from ._logs import (
    Busy,
    Query,
    body_lines,
    decoded,
    encoded,
    logs_request,
    refused,
    rfc3339,
    search_busy,
)
from ._models_old import (
    LogCalculation,
    LogCapped,
    LogCounts,
    LogField,
    LogFields,
    LogSeries,
    LogValue,
)

A = TypeVar("A")
F = TypeVar("F")


def _ask(op: _api.Operation[A, F], busy_ms: int) -> Op[A]:
    """One request, waiting out the sandbox's one search turn as ``logs()`` does."""
    busy = Busy(busy_ms)
    while True:
        opened = yield OpenLogs(op, follow=False)
        answer = yield from body_lines()
        yield Release()
        if not search_busy(opened.status, answer):
            break
        yield busy.wait(opened.retry_after_s, answer.decode("utf-8", "replace"))
    if opened.status >= 300:
        raise refused(opened.status, answer, False, opened.retry_after_s)
    return decoded(op.answer, answer)


def fields(q: Query) -> Op[LogFields]:
    filters = logs_request(q, cursor=q.cursor)
    request = _api.LogFieldsRequest(
        scope=filters.scope,
        all_scopes=filters.all_scopes,
        job=filters.job,
        run=filters.run,
        stream=filters.stream,
        since=filters.since,
        until=filters.until,
        query=filters.query,
        cursor=filters.cursor,
    )
    op = encoded(_api.read_log_fields_by_body, request)
    v = yield from _ask(op, q.busy_timeout_ms)
    return LogFields(
        fields=tuple(_field(f) for f in v.fields),
        capped=v.capped,
        reaches_from=v.reaches_from,
        more=v.more is True,
        cursor=v.cursor,
        counted_until=v.counted_until,
        skipped_long_lines=v.skipped_long_lines or 0,
        unread_long_lines=v.unread_long_lines or 0,
    )


def _field(f: _api.LogFieldsFieldsItem) -> LogField:
    values = tuple(LogValue(v.value, v.count) for v in f.values)
    return LogField(f.name, f.type, f.count, values, f.capped)


def _series(s: _api.LogAggregationSeriesItem) -> LogSeries:
    calculation = LogCalculation(s.calculation.op, s.calculation.field)
    return LogSeries(calculation, s.group, tuple(s.values), s.total)


def _is_op(op: str) -> TypeGuard[_api.KnownLogCalculationOp]:
    return op in get_args(_api.KnownLogCalculationOp)


def _calculation(c: LogCalculation) -> _api.LogCalculationInput:
    if not _is_op(c.op):
        raise InvalidRequestError(f"no calculation is named {c.op!r}")
    return _api.LogCalculationInput(op=c.op, field=c.field)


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
    first, last = rfc3339("start", start), rfc3339("end", end)
    if first is None or last is None:
        raise InvalidRequestError("`log_counts` needs a `start` and an `end`")
    request = _api.LogAggregationRequest(
        start=first,
        end=last,
        granularity=granularity_seconds,
        query=query,
        calculations=None if calculations is None else [_calculation(c) for c in calculations],
        breakdowns=None if breakdowns is None else list(breakdowns),
        cursor=cursor,
    )
    op = encoded(
        lambda body: _api.aggregate_logs(
            body, scope=None if all_scopes else scope, all_scopes=True if all_scopes else None
        ),
        request,
    )
    v = yield from _ask(op, busy_timeout_ms)
    capped = v.capped
    return LogCounts(
        period_start=v.period_start,
        period_end=v.period_end,
        granularity_seconds=v.granularity,
        timestamps=tuple(v.timestamps),
        series=tuple(_series(s) for s in v.series),
        capped=None
        if capped is None
        else LogCapped(capped.lines_dropped, capped.entries, capped.values),
        reaches_from=v.reaches_from,
        more=v.more is True,
        cursor=v.cursor,
        counted_until=v.counted_until,
        skipped_long_lines=v.skipped_long_lines or 0,
        unread_long_lines=v.unread_long_lines or 0,
    )
