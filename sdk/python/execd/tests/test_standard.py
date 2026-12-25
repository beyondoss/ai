"""What every public call keeps to: how a limit is left out, which errors a caller can catch, what an
error carries, and what a word this client does not know becomes."""

from __future__ import annotations

import copy
import json
import math
import pickle
from collections.abc import Callable

import pytest
from fake import Conn, Seen, error_body, fake, ok_exec

from beyond_execd import (
    CommandFailedError,
    ConnectError,
    ExecdError,
    InvalidRequestError,
    InvalidTypeError,
    Sandbox,
    SearchBusyError,
)
from beyond_execd._sync.front import Direct
from beyond_execd._sync.transport import Transport


def client(url: str) -> Sandbox:
    return Sandbox(Transport(Direct(url, token="s3cret")))


# ---- left out, and no limit --------------------------------------------------------------------


def test_no_limit_is_sent_as_no_limit() -> None:
    with fake(ok_exec) as server, client(server.url) as sb:
        sb.exec(["x"])
        sb.exec(["x"], timeout=None)
        sb.exec(["x"], timeout=math.inf)
    left_out, none, infinite = (r.body for r in server.requests)
    assert left_out == none == infinite


def text_file(conn: Conn, seen: Seen) -> bool:
    conn.answer(b"hello")
    return True


def test_a_size_without_limit_is_math_inf() -> None:
    with fake(text_file) as server, client(server.url) as sb:
        assert sb.files.read("/a", max_bytes=math.inf) == "hello"
        assert sb.files.read_bytes("/a", length=math.inf) == b"hello"
    assert "range" not in server.requests[1].headers


# ---- what can be caught ------------------------------------------------------------------------


#: Calls the checkers would refuse, as an unchecked program makes them.
WRONG: list[Callable[[Sandbox], object]] = [
    lambda sb: _call(sb.exec, "ls -la"),
    lambda sb: _call(sb.exec, ["x"], timeout=True),
    lambda sb: _call(sb.exec, ["x"], timeout="5"),
    lambda sb: _call(sb.exec, ["x"], env={"A": 1}),
    lambda sb: _call(sb.files.search, b"x", path="/"),
    lambda sb: _call(sb.files.write, "/a", 1),
    lambda sb: _call(sb.files.read, "/a", max_bytes=1.5),
    lambda sb: _call(sb.logs, job=1),
]


@pytest.mark.parametrize("call", WRONG)
def test_a_wrong_type_is_also_a_type_error(call: Callable[[Sandbox], object]) -> None:
    with fake(ok_exec) as server, client(server.url) as sb:
        with pytest.raises(InvalidTypeError) as raised:
            call(sb)
        assert isinstance(raised.value, TypeError)
        assert isinstance(raised.value, InvalidRequestError)
        assert server.requests == []


def _call(method: Callable[..., object], *args: object, **options: object) -> object:
    """``method``, whatever it says it takes."""
    return method(*args, **options)


def test_a_wrong_value_is_also_a_value_error() -> None:
    with fake(ok_exec) as server, client(server.url) as sb, pytest.raises(ValueError) as raised:
        sb.exec([])
    assert isinstance(raised.value, InvalidRequestError)
    assert not isinstance(raised.value, TypeError)


def test_the_builtin_kinds_an_error_also_is() -> None:
    assert issubclass(ConnectError, ConnectionError)
    assert issubclass(SearchBusyError, TimeoutError)


# ---- one note ----------------------------------------------------------------------------------


def busy(conn: Conn, seen: Seen) -> bool:
    conn.answer(error_body("overloaded"), status=429, headers=("Retry-After: 3",))
    return True


def fails(conn: Conn, seen: Seen) -> bool:
    conn.answer(b'{"exit_code":7,"stdout":"","stderr":"Ym9vbQo="}')
    return True


@pytest.mark.parametrize(
    ("handler", "said"),
    [
        (busy, ["hint: Wait for retry_after", "code: overloaded", "retry after: 3 s"]),
        (fails, ["exit code: 7", "end of stderr:\nboom"]),
    ],
)
def test_an_error_carries_one_note(handler: Callable[[Conn, Seen], bool], said: list[str]) -> None:
    with fake(handler) as server, client(server.url) as sb, pytest.raises(ExecdError) as raised:
        sb.exec(["x"], check=True)
    error = raised.value
    for again in (error, pickle.loads(pickle.dumps(error)), copy.copy(error), copy.deepcopy(error)):
        assert isinstance(again, type(error))
        (note,) = again.__notes__
        assert all(line in note for line in said)
        assert "s3cret" not in note + str(again) + repr(again)
    copied = copy.copy(error)
    copied.add_note("mine")
    assert len(error.__notes__) == 1


def test_an_error_keeps_its_own_fields_when_pickled() -> None:
    with fake(fails) as server, client(server.url) as sb, pytest.raises(CommandFailedError) as got:
        sb.exec(["x"], check=True)
    assert pickle.loads(pickle.dumps(got.value)).result == got.value.result


# ---- words this client does not know -----------------------------------------------------------


def newer_refusal(conn: Conn, seen: Seen) -> bool:
    conn.answer(error_body("brand_new"), status=409)
    return True


def test_a_new_error_code_is_unknown_and_kept() -> None:
    with fake(newer_refusal) as server, client(server.url) as sb, pytest.raises(ExecdError) as got:
        sb.exec(["x"])
    assert (got.value.code, got.value.api_code) == ("unknown", "brand_new")
    assert "brand_new" in str(got.value)


def newer_listing(conn: Conn, seen: Seen) -> bool:
    entry = {"name": "a", "path": "a", "kind": "portal", "size": 1, "mode": 420}
    entry["mtime"] = "2026-01-01T00:00:00Z"
    body = {"entries": [entry], "truncated": True, "truncated_by": "weather"}
    conn.answer(json.dumps(body).encode())
    return True


def test_a_new_entry_type_and_truncation_are_unknown_and_kept() -> None:
    with fake(newer_listing) as server, client(server.url) as sb:
        listed = sb.files.list("/")
    assert (listed.truncated_by, listed.api_truncated_by) == ("unknown", "weather")
    assert (listed.entries[0].kind, listed.entries[0].api_kind) == ("unknown", "portal")
