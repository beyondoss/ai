"""The layer-2 file ops."""

from __future__ import annotations

from beyond_execd._fs import DEFAULT_LIST_LIMIT, DEFAULT_SEARCH_LIMIT
from beyond_execd._models_old import Entry, SearchResult, Stat

from . import requests as R
from .answers import Answer
from .client import Plan, plan


def stat(line: bytes) -> Plan:
    r = R.decode(line, R.Path)
    return plan(lambda c: c.sb.files.stat(r.path), lambda c: c.sb.files.stat(r.path), _stat)


def _stat(st: Stat | None) -> Answer:
    if st is None:
        return {"exists": False}
    return {
        "exists": True,
        "kind": st.kind,
        "size": st.size,
        "mtime": st.mtime,
        "writable": st.writable,
    }


def read(line: bytes) -> Plan:
    r = R.decode(line, R.ReadFile)
    offset = r.offset or 0
    return plan(
        lambda c: c.sb.files.read(r.path, offset, r.max),
        lambda c: c.sb.files.read(r.path, offset, r.max),
        lambda data: {"data_b64": data},
    )


def write(line: bytes) -> Plan:
    r = R.decode(line, R.WriteFile)
    return plan(
        lambda c: c.sb.files.write(r.path, r.data_b64),
        lambda c: c.sb.files.write(r.path, r.data_b64),
        lambda _: {},
    )


def write_if_unchanged(line: bytes) -> Plan:
    r = R.decode(line, R.WriteIfUnchanged)
    return plan(
        lambda c: c.sb.files.write_if_unchanged(r.path, r.data_b64, r.expected_mtime),
        lambda c: c.sb.files.write_if_unchanged(r.path, r.data_b64, r.expected_mtime),
        lambda _: {},
    )


def mkdir(line: bytes) -> Plan:
    r = R.decode(line, R.Path)
    return plan(
        lambda c: c.sb.files.mkdir(r.path), lambda c: c.sb.files.mkdir(r.path), lambda _: {}
    )


def list_(line: bytes) -> Plan:
    r = R.decode(line, R.ListDir)
    hidden = bool(r.include_hidden)
    limit = DEFAULT_LIST_LIMIT if r.limit is None else r.limit
    return plan(
        lambda c: c.sb.files.list(r.path, include_hidden=hidden, limit=limit),
        lambda c: c.sb.files.list(r.path, include_hidden=hidden, limit=limit),
        _entries,
    )


def _entries(entries: list[Entry]) -> Answer:
    return {"entries": [{"name": e.name, "kind": e.kind, "size": e.size} for e in entries]}


def search(line: bytes) -> Plan:
    r = R.decode(line, R.Search)
    literal, ignore_case, exclude = bool(r.literal), bool(r.ignore_case), bool(r.glob_exclude)
    before, after = r.before or 0, r.after or 0
    limit = DEFAULT_SEARCH_LIMIT if r.limit is None else r.limit
    return plan(
        lambda c: c.sb.files.search(
            r.pattern, r.root, literal=literal, ignore_case=ignore_case, glob=r.glob,
            glob_exclude=exclude, before=before, after=after, limit=limit,
        ),
        lambda c: c.sb.files.search(
            r.pattern, r.root, literal=literal, ignore_case=ignore_case, glob=r.glob,
            glob_exclude=exclude, before=before, after=after, limit=limit,
        ),
        _hits,
    )  # fmt: skip


def _hits(r: SearchResult) -> Answer:
    return {
        "hits": [
            {"path": h.path, "line": h.line, "text": h.text, "is_match": h.is_match} for h in r.hits
        ],
        "truncated": r.truncated,
        "note": r.note,
    }
