"""The two pure halves of the network: the HTTP/1.1 parser and writer, and the choice of a proxy."""

from __future__ import annotations

import pytest

from beyond_execd import InvalidRequestError
from beyond_execd._endpoint import Secret
from beyond_execd._http1 import MAX_HEAD, BadRequest, Cut, Malformed, Reply, request_head
from beyond_execd._proxy import bypassed, proxy_for

OK = b"HTTP/1.1 200 OK\r\n"
CHUNKED = OK + b"Transfer-Encoding: chunked\r\n\r\n"


def read(pieces: list[bytes], method: str = "GET", eof: bool = False) -> tuple[Reply, bytes]:
    reply = Reply(method)
    body = b"".join(reply.feed(p) for p in pieces if p)
    if eof:
        body += reply.feed(b"")
    return reply, body


WHOLE = [
    (OK + b"Content-Length: 5\r\n\r\nhello", b"hello", True),
    (CHUNKED + b"3;x=y\r\nhel\r\n2 ;a\r\nlo\r\n0\r\nX-T: 1\r\n\r\n", b"hello", True),
    (b"HTTP/1.1 100 Continue\r\n\r\n" + OK + b"Content-Length: 2\r\n\r\nhi", b"hi", True),
    (b"HTTP/1.1 204 No Content\r\n\r\n", b"", True),
    (b"HTTP/1.1 304 Not Modified\r\nContent-Length: 9\r\n\r\n", b"", True),
    (b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nhi", b"hi", False),
    (OK + b"Connection: Keep-Alive, close\r\nContent-Length: 2\r\n\r\nhi", b"hi", False),
    # What comes after a finished body is never read as an answer.
    (OK + b"Content-Length: 2\r\n\r\nhiHTTP/1.1", b"hi", False),
    (CHUNKED + b"2\r\nhi\r\n0\r\n\r\nx", b"hi", False),
]


@pytest.mark.parametrize(("wire", "body", "reusable"), WHOLE)
def test_a_response_split_at_every_byte(wire: bytes, body: bytes, reusable: bool) -> None:
    splits = [[wire[:at], wire[at:]] for at in range(1, len(wire))]
    splits.append([wire[i : i + 1] for i in range(len(wire))])
    splits.append([wire])
    for pieces in splits:
        reply, got = read(pieces)
        assert (got, reply.done, reply.reusable) == (body, True, reusable), pieces


def test_a_head_answer_has_no_body() -> None:
    reply, body = read([OK + b"Content-Length: 9\r\n\r\n"], "HEAD")
    assert (body, reply.done, reply.reusable) == (b"", True, True)


def test_a_body_without_a_length_ends_with_the_connection() -> None:
    reply, body = read([OK + b"\r\nab", b"cd"], eof=True)
    assert (body, reply.done, reply.reusable) == (b"abcd", True, False)


def test_many_chunks_in_one_read_are_one_piece() -> None:
    reply = Reply("GET")
    assert reply.feed(CHUNKED + b"1\r\na\r\n" * 1000) == b"a" * 1000


@pytest.mark.parametrize(
    "wire",
    [
        b"nonsense\r\n\r\n",
        b"HTTP/2 200 OK\r\n\r\n",
        b"HTTP/1.1 20 OK\r\n\r\n",
        b"HTTP/1.1 101 Switching\r\n\r\n",
        b"HTTP/1.1 100 Continue\r\n\r\n" * 9,
        OK + b"Content-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n",
        OK + b"Content-Length: 5\r\nContent-Length: 6\r\n\r\n",
        OK + b"Content-Length: 5\r\nContent-Length: 5\r\n\r\n",
        OK + b"Content-Length: -1\r\n\r\n",
        OK + b"Content-Length: 5, 5\r\n\r\n",
        OK + b"Content-Length: \xb2\r\n\r\n",
        OK + b"Transfer-Encoding: gzip, chunked\r\n\r\n",
        OK + b"Transfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n",
        b"HTTP/1.0 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
        OK + b"Transfer-Encoding : chunked\r\n\r\n",
        OK + b"X-A: 1\r\n  folded\r\n\r\n",
        OK + b"X A: 1\r\n\r\n",
        OK + b"no colon\r\n\r\n",
        OK + b"X-A: a\nContent-Length: 1\r\n\r\n",
        OK + b"X-A: \x00\r\n\r\n",
        OK + b"X-Big: " + b"a" * MAX_HEAD,
        OK + b"X-Big: " + b"a" * MAX_HEAD + b"\r\n\r\n",
        CHUNKED + b"+1\r\na\r\n",
        CHUNKED + b"0x1\r\na\r\n",
        CHUNKED + b"1_0\r\n",
        CHUNKED + b"\r\n",
        CHUNKED + b"f" * 17 + b"\r\n",
        CHUNKED + b"1\r\nab\r\n",
        CHUNKED + b"1\r\naXY",
        CHUNKED + b"1;" + b"a" * 5000,
        CHUNKED + b"0\r\n" + b"X-T: 1234567\r\n" * 6000,
    ],
)
def test_a_malformed_response_is_refused(wire: bytes) -> None:
    with pytest.raises(Malformed):
        read([wire])
    with pytest.raises(Malformed):
        read([wire[i : i + 7] for i in range(0, len(wire), 7)])


@pytest.mark.parametrize(
    "wire",
    [b"", OK, OK + b"Content-Length: 5\r\n\r\nhi", CHUNKED + b"2\r\nhi\r\n"],
)
def test_a_cut_response_is_not_a_shorter_success(wire: bytes) -> None:
    with pytest.raises(Cut):
        read([wire], eof=True)


@pytest.mark.parametrize(
    ("target", "name", "value"),
    [
        ("/a b", "x", "1"),
        ("/a\r\nX: 1", "x", "1"),
        ("/", "x", "1\r\nY: 2"),
        ("/", "x\n", "1"),
        ("/", "x:", "1"),
        ("/", "x", "é€"),
    ],
)
def test_a_request_that_would_smuggle_is_not_written(target: str, name: str, value: str) -> None:
    with pytest.raises(BadRequest):
        request_head("GET", target, [(name, value)])


def test_a_request_head_and_what_shows_it() -> None:
    made = request_head("GET", "/v1?a=1", [("Authorization", Secret("Bearer t"))], Secret("k=2"))
    assert made.data == b"GET /v1?a=1&k=2 HTTP/1.1\r\nAuthorization: Bearer t\r\n\r\n"
    assert "Bearer" not in repr(made)


@pytest.mark.parametrize(
    ("host", "listed", "direct"),
    [
        ("execd.test", "execd.test", True),
        ("execd.test", "EXECD.TEST", True),
        ("execd.test", "test", True),
        ("execd.test", ".test", True),
        ("execd.test", "*.test", True),
        ("test", ".test", False),
        ("execdtest", "test", False),
        ("execd.test", "other.test, execd.test:80", True),
        ("execd.test", "execd.test:81", False),
        ("execd.test", "*", True),
        ("execd.test", "", False),
        ("execd.test", "10.0.0.0/8", False),
        ("127.0.0.1", "127.0.0.1", True),
        ("127.0.0.1", "localhost", False),
        ("127.0.0.1", "127.0.0.0/8", True),
        ("127.0.0.1", "1", False),
        ("::1", "::1", True),
        ("::1", "[::1]:80", True),
        ("::1", "[::1]:81", False),
        ("fd00::5", "fd00::/8", True),
    ],
)
def test_no_proxy(host: str, listed: str, direct: bool) -> None:
    assert bypassed(host, 80, listed) is direct


def test_which_proxy_a_url_takes() -> None:
    env = {"http": "http://u%40:p%3A@one:3128", "all": "two"}
    first = proxy_for("http", "h", 80, env)
    assert first is not None and first.auth is not None
    assert (first.host, first.port, first.auth.reveal()) == ("one", 3128, "Basic dUA6cDo=")
    other = proxy_for("https", "h", 443, env)
    assert other is not None and (other.host, other.port, other.auth) == ("two", 80, None)
    assert proxy_for("https", "h", 443, {"http": "http://one"}) is None
    assert proxy_for("http", "h", 80, {**env, "no": "h"}) is None


@pytest.mark.parametrize("url", ["https://u:hunter2@p:1", "socks5://u:hunter2@p:1", "socks5h://p"])
def test_a_proxy_that_is_not_spoken_is_refused_and_never_skipped(url: str) -> None:
    with pytest.raises(InvalidRequestError) as e:
        proxy_for("http", "h", 80, {"http": url})
    assert "hunter2" not in str(e.value)
