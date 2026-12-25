"""HTTP/1.1 with no I/O: a request head to send, and a response read from the bytes pushed into it.

Strict: what another reader of the same bytes could take differently is refused.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Final

from ._endpoint import Secret

#: The longest response head accepted, and the most trailers.
MAX_HEAD: Final = 64 * 1024
#: The longest chunk-size or trailer line accepted.
MAX_LINE: Final = 4096
#: The most ``1xx`` answers before the real one.
_MAX_INTERIM: Final = 8

_HEX: Final = b"0123456789abcdefABCDEF"
_TCHAR: Final = b"!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"


class Malformed(Exception):
    """The peer did not speak HTTP/1.1."""


class Cut(Exception):
    """The connection ended before the message did."""


class BadRequest(ValueError):
    """A request that cannot be written. It quotes nothing: the value may be a secret."""


class Sealed:
    """Bytes that a traceback's locals and a ``repr`` do not show."""

    __slots__ = ("data",)

    def __init__(self, data: bytes) -> None:
        self.data = data

    def __repr__(self) -> str:
        return "Sealed(***)"


def _clean(text: str) -> bool:
    return "\r" not in text and "\n" not in text and "\0" not in text


def request_head(
    method: str,
    target: str,
    fields: Sequence[tuple[str, str | Secret]],
    query: Secret | None = None,
) -> Sealed:
    """A request's line and headers. ``query`` is added to ``target``."""
    lines: list[str] = []
    try:
        extra = "" if query is None else query.reveal()
        if extra:
            extra = ("&" if "?" in target else "?") + extra
        if " " in target or " " in extra or not _clean(target) or not _clean(extra):
            raise BadRequest("the request's path cannot be sent")
        lines.append(f"{method} {target}{extra} HTTP/1.1")
        for name, value in fields:
            text = value if isinstance(value, str) else value.reveal()
            if not name or ":" in name or " " in name or not _clean(name) or not _clean(text):
                raise BadRequest("a header cannot be sent")
            lines.append(f"{name}: {text}")
        lines += ("", "")
        try:
            return Sealed("\r\n".join(lines).encode("latin-1"))
        except UnicodeError:
            raise BadRequest("a header cannot be sent") from None
    finally:
        extra = text = ""
        lines.clear()


class Reply:
    """One response. ``feed`` takes what arrives and gives the body's bytes in it."""

    __slots__ = (
        "_buffer",
        "_crlf",
        "_interim",
        "_left",
        "_method",
        "_mode",
        "_trailers",
        "done",
        "headers",
        "reusable",
        "started",
        "status",
    )

    def __init__(self, method: str) -> None:
        self._method = method
        #: The head has been read: ``status`` and ``headers`` are it.
        self.started = False
        self.status = 0
        self.headers: dict[str, str] = {}
        #: The whole response has been read.
        self.done = False
        #: The connection may carry another request, once ``done``.
        self.reusable = False
        self._buffer = bytearray()
        self._mode = "close"  # close | length | chunked
        self._left = 0
        self._crlf = False
        #: ``None``: not in the trailers; else their bytes so far.
        self._trailers: int | None = None
        self._interim = 0

    def feed(self, data: bytes) -> bytes:
        """The body's bytes in ``data`` (and what was held of earlier ones). ``b""`` in is the end
        of the connection."""
        if not data:
            if self.done:
                self.reusable = False
            elif self.started and self._mode == "close":
                self.done = True
            else:
                raise Cut("the connection closed before the response was complete")
            return b""
        if self.done:
            self.reusable = False
            return b""
        if not self.started:
            data = self._head(data)
            if not self.started or not data:
                return b""
            if self.done:
                self.reusable = False
                return b""
        if self._mode == "chunked":
            return self._chunked(data)
        if self._mode == "length":
            if len(data) < self._left:
                self._left -= len(data)
                return data
            self.done = True
            if len(data) > self._left:
                self.reusable = False
                data = data[: self._left]
        return data

    def _head(self, data: bytes) -> bytes:
        """Reads the head when it is whole; gives what came after it."""
        buffer = self._buffer
        seen = max(0, len(buffer) - 3)
        buffer += data
        while not self.started:
            end = buffer.find(b"\r\n\r\n", seen)
            if end > MAX_HEAD or (end < 0 and len(buffer) > MAX_HEAD):
                raise Malformed("the response head is too long")
            if end < 0:
                return b""
            self._parse(bytes(buffer[:end]))
            del buffer[: end + 4]
            seen = 0
        rest = bytes(buffer)
        buffer.clear()
        return rest

    def _parse(self, head: bytes) -> None:
        lines = head.split(b"\r\n")
        breaks = len(lines) - 1
        if head.count(b"\r") != breaks or head.count(b"\n") != breaks or b"\0" in head:
            raise Malformed("a bare CR, LF or NUL in the response head")
        first = lines[0]
        code = first[9:12]
        if (
            first[:9] not in (b"HTTP/1.1 ", b"HTTP/1.0 ")
            or len(code) != 3
            or not code.isdigit()
            or first[12:13] not in (b"", b" ")
        ):
            raise Malformed(f"bad status line {first[:80]!r}")
        headers: dict[str, str] = {}
        for line in lines[1:]:
            name, colon, value = line.partition(b":")
            # A folded line starts with a space, which no name has.
            if not colon or not name or name.translate(None, _TCHAR):
                raise Malformed("bad header line")
            key = name.decode("ascii").lower()
            text = value.strip(b" \t").decode("latin-1")
            if key not in headers:
                headers[key] = text
            elif key in ("content-length", "transfer-encoding"):
                raise Malformed(f"two {key} headers")
            else:
                headers[key] += f", {text}"
        status = int(code)
        if status < 200:
            self._interim += 1
            if status < 100 or status == 101 or self._interim > _MAX_INTERIM:
                raise Malformed(f"an interim status {status} that cannot be skipped")
            return
        self.status, self.headers, self.started = status, headers, True
        old = first[7:8] == b"0"
        closing = headers.get("connection", "")
        self.reusable = not old and not (
            closing and "close" in (word.strip().lower() for word in closing.split(","))
        )
        coding = headers.get("transfer-encoding")
        length = headers.get("content-length")
        if length is not None and (not length or length.strip("0123456789") or len(length) > 18):
            raise Malformed("bad Content-Length")
        tunnel = self._method == "CONNECT" and status < 300
        if self._method == "HEAD" or status in (204, 304) or tunnel:
            self.done = True
        elif coding is not None:
            if old or coding.lower() != "chunked" or length is not None:
                raise Malformed("a Transfer-Encoding that is not only chunked")
            self._mode = "chunked"
        elif length is not None:
            self._mode, self._left = "length", int(length)
            self.done = self._left == 0
        else:
            self.reusable = False

    def _chunked(self, data: bytes) -> bytes:
        buffer = self._buffer
        if buffer:
            data = bytes(buffer) + data
            buffer.clear()
        view = memoryview(data)
        out: list[memoryview] = []
        at, end = 0, len(data)
        while at < end:
            left = self._left
            if left:
                take = min(left, end - at)
                out.append(view[at : at + take])
                at += take
                self._left = left - take
                self._crlf = take == left
                continue
            eol = data.find(b"\r\n", at)
            if self._crlf and eol != at and not b"\r\n".startswith(data[at : at + 2]):
                raise Malformed("a chunk is not followed by CRLF")
            if eol - at > MAX_LINE or (eol < 0 and end - at > MAX_LINE):
                raise Malformed("a chunk header line is too long")
            if eol < 0:
                buffer += data[at:]
                break
            line = data[at:eol]
            at = eol + 2
            if self._crlf:
                self._crlf = False
            elif self._trailers is not None:
                if not line:
                    self.done = True
                    if at < end:
                        self.reusable = False
                    break
                self._trailers += len(line)
                if self._trailers > MAX_HEAD:
                    raise Malformed("the trailers are too long")
            else:
                digits = line.partition(b";")[0].rstrip(b" \t") if b";" in line else line
                if not digits or len(digits) > 16 or digits.translate(None, _HEX):
                    raise Malformed("bad chunk size")
                self._left = int(digits, 16)
                if not self._left:
                    self._trailers = 0
        return b"".join(out)
