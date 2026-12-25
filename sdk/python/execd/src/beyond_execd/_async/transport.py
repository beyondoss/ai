"""HTTP to one sandbox: its pool of connections, its token, and each operation's answer.

What the rest of the package calls:

- ``send(op)``: one operation, its decoded answer.
- ``stream(op)``: an open answer, read as frames or bytes.
- ``upload(op, body)``: one operation whose body is streamed.
- ``try_open(op)``: as ``stream``, with a refusal as a value (the job kernel's).
"""

from __future__ import annotations

import ssl
import time
from collections.abc import AsyncGenerator, AsyncIterable, Callable, Mapping
from dataclasses import dataclass
from typing import Final, Generic, TypeVar

from .. import _api
from .._compat import for_async as compat
from .._decode import decoded
from .._endpoint import Endpoint, Secret, checked_headers, sendable
from .._http1 import BadRequest, Cut, Malformed, Reply, request_head
from .._proxy import environment
from ..errors import (
    AuthError,
    ConnectError,
    ExecdError,
    InvalidRequestError,
    NotOfferedError,
    ProtocolError,
    RequestTimeoutError,
    TooLargeError,
    TransportError,
    refusal,
)
from .connection import AsyncConnection, connect, live

A = TypeVar("A")
F = TypeVar("F")

#: The most an answer held in memory may be, unless the caller says otherwise.
MAX_ANSWER: Final = 64 * 1024 * 1024
#: The most a refusal's body may be.
_MAX_REFUSAL: Final = 4 * 1024 * 1024
#: The most a line of a stream may be.
_MAX_LINE: Final = 1024 * 1024
#: A body over this is read or written off the event loop.
LARGE: Final = 1024 * 1024
#: How long a stream may say nothing, unless the caller says otherwise: heartbeats come every 5 s.
SILENCE: Final = 30.0
#: How long the answer may take to begin. Never a limit on the body.
HEAD_LIMIT: Final = 60.0
#: The same after a large or streamed body: the wait includes sending it.
UPLOAD_HEAD_LIMIT: Final = 600.0
#: How long one write may make no progress.
_WRITE_LIMIT: Final = 600.0
_KEEP_IDLE: Final = 64
#: Shorter than a server or a proxy keeps an idle connection.
_IDLE_EXPIRY: Final = 5.0
#: A body up to this is sent with the head, in one write.
_WITH_HEAD: Final = 64 * 1024
#: The most a ``Retry-After`` is taken for.
_MAX_RETRY_AFTER: Final = 86400


def _retry_after(value: str) -> float | None:
    """The seconds of a ``Retry-After``. A date, or anything else, is ``None``."""
    digits = value.strip()
    # ASCII only: `isdigit` takes "\u00b2", which `float` does not.
    if not digits or digits.strip("0123456789"):
        return None
    digits = digits.lstrip("0") or "0"
    return float(_MAX_RETRY_AFTER if len(digits) > 5 else min(int(digits), _MAX_RETRY_AFTER))


@dataclass(frozen=True, slots=True)
class Refusal:
    """An answer that refused."""

    status: int
    code: str
    retry_after: float | None
    error: ExecdError
    #: What was said, for a reader of more than the code. (A front may word it its own way.)
    body: bytes = b""


class AsyncStream(Generic[F]):
    """An answer that began. Close it, or read it to its end."""

    def __init__(
        self,
        transport: AsyncTransport,
        conn: AsyncConnection,
        reply: Reply,
        first: bytes,
        frame: Callable[[bytes], F],
        silence: float,
        deadline: float | None,
    ) -> None:
        self.status = reply.status
        self._transport = transport
        #: ``None`` once given back to the pool or closed.
        self._conn: AsyncConnection | None = conn
        self._reply = reply
        #: Body bytes that came with the head.
        self._first = first
        self._frame = frame
        self._silence = silence
        self._deadline = deadline
        self._over = False
        self._pieces: list[bytes] = []
        self._lines: list[bytes] = []
        self._next = 0

    def header(self, name: str) -> str | None:
        return self._reply.headers.get(name.lower())

    @property
    def content_type(self) -> str:
        """The media type, without parameters, in lower case."""
        return (self.header("content-type") or "").partition(";")[0].strip().lower()

    async def read(self) -> bytes | None:
        """The next bytes of the body as they arrive, or ``None`` at its end."""
        conn = self._conn
        if self._over or conn is None:
            return None
        label = self._transport.label
        deadline = self._deadline
        try:
            piece, self._first = self._first, b""
            reply = self._reply
            while not piece and not reply.done:
                by = time.monotonic() + self._silence
                if deadline is not None and deadline < by:
                    by = deadline
                piece = reply.feed(await conn.recv(by))
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError
            if reply.done:
                self._release()
            return piece or None
        except TimeoutError as e:
            await self.aclose()
            if deadline is not None and time.monotonic() >= deadline:
                raise RequestTimeoutError(f"{label}: the time limit passed") from e
            raise TransportError(
                f"{label}: nothing arrived for too long, so the connection is presumed dead"
            ) from e
        except (OSError, Cut, Malformed) as e:
            await self.aclose()
            raise TransportError(f"{label}: the answer was cut: {type(e).__name__}: {e}") from e
        except BaseException:
            await self.aclose()
            raise

    def _release(self) -> None:
        """The body is read: the connection may carry another request."""
        conn, self._conn = self._conn, None
        self._over = True
        if conn is None:
            return
        if self._reply.reusable and not conn.leftover():
            self._transport.keep(conn)
        else:
            conn.close()

    async def read_all(self, cap: int) -> bytes:
        """The whole body. Over ``cap`` bytes is ``TooLargeError``. Spaces before the first byte
        (a long command's keep-alive) are dropped and not counted."""
        declared = self.header("content-length")
        parts: list[bytes] = []
        size = 0
        # The parser took it only as ASCII digits, and few.
        if declared is None or int(declared) <= cap:
            while (chunk := await self.read()) is not None:
                if not parts:
                    chunk = chunk.lstrip()
                    if not chunk:
                        continue
                size += len(chunk)
                if size > cap:
                    break
                parts.append(chunk)
            else:
                return b"".join(parts)
        await self.aclose()
        raise TooLargeError(
            f"{self._transport.label}: the answer is over {cap} bytes and was discarded"
        )

    async def next_line(self) -> bytes | None:
        """The next line, without its newline, or ``None`` at the end of the body."""
        while self._next >= len(self._lines):
            chunk = await self.read()
            if chunk is None:
                if self._pieces:
                    raise TransportError(
                        f"{self._transport.label}: the stream ended in the middle of a line"
                    )
                return None
            if b"\n" in chunk:
                lines = chunk.split(b"\n")
                if self._pieces:
                    lines[0] = b"".join([*self._pieces, lines[0]])
                last = lines.pop()
                self._pieces = [last] if last else []
                self._lines, self._next = lines, 0
            else:
                self._pieces.append(chunk)
            if sum(map(len, self._pieces)) > _MAX_LINE:
                await self.aclose()
                raise ProtocolError(f"{self._transport.label}: a line is over {_MAX_LINE} bytes")
        line = self._lines[self._next]
        self._next += 1
        return line

    async def next_lines(self) -> list[bytes] | None:
        """Every whole line that has arrived, reading until there is one; ``None`` at the end."""
        first = await self.next_line()
        if first is None:
            return None
        lines = [first, *self._lines[self._next :]]
        self._next = len(self._lines)
        return lines

    async def next_frame(self) -> F | None:
        """The next line, decoded by the operation, or ``None`` at the end of the body."""
        line = await self.next_line()
        while line is not None and not line.strip():
            line = await self.next_line()
        if line is None:
            return None
        try:
            return decoded(self._frame, line, self._transport.label)
        except ProtocolError:
            await self.aclose()
            raise

    async def aclose(self) -> None:
        """Let go. Unread, the connection is closed, which ends what the sandbox was doing for it."""
        conn = self._conn
        if conn is None:
            return
        self._over = True
        conn.close()
        self._conn = None


class AsyncTransport:
    """HTTP to one sandbox's execd. Connections are kept and reused; a request that could have run is
    never sent again, but for the one retry of a ``401`` with a fresh token."""

    def __init__(
        self,
        url: str,
        *,
        token: str | compat.TokenFn | None = None,
        headers: Mapping[str, str] | None = None,
        sandbox_id: str | None = None,
    ) -> None:
        fixed = token if isinstance(token, str) else None
        source = None if isinstance(token, str) else token
        token = None
        usable = fixed is None or (bool(fixed.strip()) and sendable(fixed))
        held = None if fixed is None else Secret(fixed)
        fixed = None
        given, headers = headers, None
        try:
            self._endpoint = Endpoint(url)
            self._headers = checked_headers(given)
        finally:
            url, given = "", None
        if not usable:
            raise InvalidRequestError("the token is empty or has a character a header cannot carry")
        #: The id of the sandbox this endpoint serves, for a front whose answer names it when it is gone.
        self.sandbox_id = sandbox_id
        self._source = source
        self._token = None if held is None else Secret(f"Bearer {held.reveal()}")
        self._proven = False
        self._closed = False
        self._tls: ssl.SSLContext | None = None
        #: The environment's proxies, read once, for the first connection.
        self._proxies: Mapping[str, str] | None = None
        #: Idle connections and since when, newest last. The sockets are ours and belong to no
        #: event loop, so one list serves every loop and thread. Only single ``list`` calls touch
        #: it: there is no lock to be left holding.
        self._idle: list[tuple[float, AsyncConnection]] = []

    @property
    def label(self) -> str:
        """The URL as errors name it: no query."""
        return self._endpoint.label

    def __repr__(self) -> str:
        # A crash reporter can see one that refused its URL, and has none.
        label = repr(self.label) if hasattr(self, "_endpoint") else ""
        return f"{type(self).__name__}({label})"

    async def aclose(self) -> None:
        """Close the idle connections and end what is still being read."""
        self._closed = True
        for conn in live():
            if conn.owner is self:
                conn.shut()
        while self._idle:
            self._idle.pop()[1].close()

    # ---- connections ---------------------------------------------------------------------------

    def _take(self) -> AsyncConnection | None:
        pool = self._idle
        while pool:
            try:
                since, conn = pool.pop()
            except IndexError:
                break
            if time.monotonic() - since < _IDLE_EXPIRY and conn.quiet():
                return conn
            conn.close()
        return None

    def keep(self, conn: AsyncConnection) -> None:
        """``conn`` has nothing of an answer left in it: it is for the next request."""
        if self._closed:
            conn.close()
            return
        pool = self._idle
        now = time.monotonic()
        try:
            while pool and (len(pool) >= _KEEP_IDLE or now - pool[0][0] >= _IDLE_EXPIRY):
                pool.pop(0)[1].close()
        except IndexError:
            pass
        pool.append((now, conn))

    def _context(self) -> ssl.SSLContext:
        context = self._tls
        if context is None:
            context = self._tls = ssl.create_default_context()
        return context

    # ---- the token -----------------------------------------------------------------------------

    async def _renew(self, deadline: float | None) -> None:
        source = self._source
        if source is None:
            return
        try:
            given = await compat.before(deadline, compat.fetch_token(source))
        except TimeoutError as e:
            raise RequestTimeoutError(f"{self.label}: no token in time") from e
        except ExecdError:
            raise
        except Exception as e:
            raise AuthError(f"the token function failed: {type(e).__name__}") from e
        usable = isinstance(given, str) and bool(given.strip()) and sendable(given)
        self._token = Secret(f"Bearer {given}") if usable and isinstance(given, str) else None
        given = None
        if not usable:
            raise AuthError("the token function gave no token that can be sent")

    # ---- one exchange --------------------------------------------------------------------------

    def _fields(self, op: _api.Request, conn: AsyncConnection) -> list[tuple[str, str | Secret]]:
        fields: dict[str, tuple[str, str | Secret]] = {
            "host": ("Host", self._endpoint.authority),
            "accept": ("Accept", "*/*"),
            "accept-encoding": ("Accept-Encoding", "identity"),
            "user-agent": ("User-Agent", "beyond-execd"),
        }
        for name, value in self._headers:
            fields[name.lower()] = (name, value)
        if conn.proxy is not None and conn.proxy.auth is not None:
            fields["proxy-authorization"] = ("Proxy-Authorization", conn.proxy.auth)
        if self._token is not None:
            fields["authorization"] = ("Authorization", self._token)
        for name, said in op.headers:
            if not sendable(said):
                raise BadRequest("a header cannot be sent")
            fields[name.lower()] = (name, said)
        if op.upload is not None:
            fields["content-type"] = ("Content-Type", op.upload)
        elif op.body is not None:
            fields["content-type"] = ("Content-Type", "application/json")
        return list(fields.values())

    def _head(self, op: _api.Request, conn: AsyncConnection, streamed: bool) -> bytes:
        fields = self._fields(op, conn)
        if streamed:
            fields.append(("Transfer-Encoding", "chunked"))
        elif op.body is not None or op.method in ("POST", "PUT", "PATCH"):
            fields.append(("Content-Length", str(len(op.body or b""))))
        target = self._endpoint.path(op.target)
        if conn.proxy is not None:
            target = f"http://{self._endpoint.authority}{target}"
        return request_head(op.method, target, fields, self._endpoint.query).data

    async def _write(
        self,
        op: _api.Request,
        conn: AsyncConnection,
        content: AsyncIterable[bytes] | None,
        by: Callable[[], float],
    ) -> OSError | None:
        """Send the request. A failure of the connection is given back, not raised, so that what
        ``content`` raises passes through as it is."""
        # The head holds the token and the body can hold the environment: neither stays in a local
        # of a frame that a traceback shows.
        body = b""
        try:
            if content is None:
                if len(op.body or b"") <= _WITH_HEAD:
                    body = self._head(op, conn, False) + (op.body or b"")
                    await conn.send(body, by)
                else:
                    await conn.send(self._head(op, conn, False), by)
                    await conn.send(op.body or b"", by)
                return None
            await conn.send(self._head(op, conn, True), by)
        except OSError as e:
            return e
        finally:
            body = b""
        async for piece in content:
            if piece:
                try:
                    await conn.send(b"%x\r\n%s\r\n" % (len(piece), piece), by)
                except OSError as e:
                    return e
        try:
            await conn.send(b"0\r\n\r\n", by)
        except OSError as e:
            return e
        return None

    async def _exchange(
        self,
        op: _api.Operation[A, F],
        content: AsyncIterable[bytes] | None,
        silence: float,
        deadline: float | None,
    ) -> AsyncStream[F]:
        """Send ``op`` once, on a kept connection or a new one, and read the answer's head."""
        label = self.label
        limit = HEAD_LIMIT
        if content is not None or len(op.body or b"") > LARGE:
            limit = UPLOAD_HEAD_LIMIT
        limit = max(limit, silence)

        def by(seconds: float) -> float:
            at = time.monotonic() + seconds
            return at if deadline is None or at < deadline else deadline

        def writing() -> float:
            return by(_WRITE_LIMIT)

        def failed(error: ExecdError, whole: bool) -> ExecdError:
            return error if whole or content is None else error.unwritten()

        if self._closed:
            raise InvalidRequestError("this sandbox client is closed")
        if deadline is not None and time.monotonic() >= deadline:
            raise failed(RequestTimeoutError(f"{label}: the time limit passed"), False)
        conn = self._take()
        if conn is None:
            try:
                if self._proxies is None:
                    self._proxies = environment()
                conn = await connect(self._endpoint, self._proxies, self._context, by(limit), self)
            except TimeoutError as e:
                if deadline is not None and time.monotonic() >= deadline:
                    raise failed(RequestTimeoutError(f"{label}: no answer in time"), False) from e
                raise failed(
                    ConnectError(f"{label}: no connection: it took too long"), False
                ) from e
            except (OSError, UnicodeError, Malformed) as e:
                raise failed(ConnectError(f"{label}: no connection: {e}"), False) from e
        # What this raises is the source's own, or about the request: every failure of the
        # connection is given back.
        try:
            broke = await self._write(op, conn, content, writing)
        except BadRequest as e:
            conn.close()
            raise InvalidRequestError(f"{label}: the request cannot be sent: {e}") from None
        except BaseException:
            conn.close()
            raise
        whole = broke is None
        try:
            if isinstance(broke, TimeoutError):
                raise broke
            # It may have answered before it stopped reading: that answer says why.
            reply = Reply(op.method)
            first = b""
            try:
                until = by(limit)
                while not reply.started:
                    first = reply.feed(await conn.recv(until))
            except (OSError, Cut) as e:
                if broke is None or isinstance(e, TimeoutError):
                    raise
                raise broke from e
            if broke is not None:
                reply.reusable = False
            return AsyncStream(self, conn, reply, first, op.frame, silence, deadline)
        except TimeoutError as e:
            conn.close()
            raise failed(RequestTimeoutError(f"{label}: no answer in time"), whole) from e
        except (OSError, Cut, Malformed) as e:
            conn.close()
            raise failed(TransportError(f"{label}: {type(e).__name__}: {e}"), whole) from e
        except BaseException:
            conn.close()
            raise

    async def try_open(
        self,
        op: _api.Operation[A, F],
        *,
        content: AsyncIterable[bytes] | None = None,
        silence: float = SILENCE,
        deadline: float | None = None,
    ) -> AsyncStream[F] | Refusal:
        """``op``'s answer, open. A status that is not a success is a ``Refusal``, not an exception;
        no answer at all raises. ``content`` is the streamed body of an upload. ``silence`` is how
        long the body may say nothing; ``deadline`` (``time.monotonic()``) ends everything.
        The caller closes the stream."""
        once = content is not None
        # A streamed body cannot be sent twice, so its token is asked for before.
        if once or self._token is None:
            await self._renew(deadline)
        stream = await self._exchange(op, content, silence, deadline)
        try:
            if stream.status == 401 and self._source is not None and not once:
                await stream.aclose()
                await self._renew(deadline)
                stream = await self._exchange(op, content, silence, deadline)
            encoding = stream.header("content-encoding") or "identity"
            if encoding.lower() != "identity":
                raise ProtocolError(f"{self.label}: a compressed answer, which was not asked for")
            if 200 <= stream.status < 300:
                return stream
            said = await stream.read_all(_MAX_REFUSAL)
        except BaseException:
            await stream.aclose()
            raise
        retry_after = _retry_after(stream.header("retry-after") or "")
        error = refusal(
            stream.status,
            said,
            what=f"{self.label}: {op.method} {op.path}",
            retry_after=retry_after,
        )
        return Refusal(stream.status, error.code, retry_after, error, said)

    async def open_stream(
        self,
        op: _api.Operation[A, F],
        *,
        content: AsyncIterable[bytes] | None = None,
        silence: float = SILENCE,
        deadline: float | None = None,
    ) -> AsyncStream[F]:
        """``try_open``, with a refusal raised. The caller closes the stream."""
        got = await self.try_open(op, content=content, silence=silence, deadline=deadline)
        if isinstance(got, Refusal):
            raise got.error
        return got

    @compat.contextmanager
    async def stream(
        self,
        op: _api.Operation[A, F],
        *,
        silence: float = SILENCE,
        deadline: float | None = None,
    ) -> AsyncGenerator[AsyncStream[F]]:
        """``op``'s answer, open for the block and closed after it."""
        stream = await self.open_stream(op, silence=silence, deadline=deadline)
        try:
            yield stream
        finally:
            await stream.aclose()

    async def send(
        self,
        op: _api.Operation[A, F],
        *,
        silence: float = SILENCE,
        deadline: float | None = None,
        cap: int = MAX_ANSWER,
    ) -> A:
        """One operation and its decoded answer."""
        stream = await self.open_stream(op, silence=silence, deadline=deadline)
        try:
            data = await stream.read_all(cap)
        finally:
            await stream.aclose()
        return await self._decode(op, stream.status, data)

    async def upload(
        self,
        op: _api.Operation[A, F],
        body: AsyncIterable[bytes],
        *,
        silence: float = SILENCE,
        deadline: float | None = None,
        cap: int = MAX_ANSWER,
    ) -> A:
        """``send`` with a streamed body. What ``body`` itself raises passes through as it is. A
        transport failure says ``nothing_written`` when the body never left whole."""
        try:
            stream = await self.open_stream(op, content=body, silence=silence, deadline=deadline)
        except ConnectError as e:
            raise e.unwritten() from e.__cause__
        try:
            data = await stream.read_all(cap)
        finally:
            await stream.aclose()
        return await self._decode(op, stream.status, data)

    async def _decode(self, op: _api.Operation[A, F], status: int, data: bytes) -> A:
        what = f"{self.label}: {op.method} {op.path} answered something else"
        try:
            if len(data) > LARGE:
                return await compat.run_in_thread(decoded, op.answer, data, what)
            return decoded(op.answer, data, what)
        except ProtocolError:
            # A long command's status is sent before its end, so a refusal arrives as the body.
            if data.lstrip().startswith(b'{"error"'):
                raise refusal(status, data, what=f"{self.label}: {op.method} {op.path}") from None
            raise

    async def prove(self, deadline: float | None = None) -> None:
        """One request that only an execd with ``/v1`` answers, with this token. An older one takes a
        ``POST`` to any path as a command of its own and ignores what it does not know."""
        if self._proven:
            return
        try:
            await self.send(_api.list_jobs(scope=""), deadline=deadline)
        except ProtocolError as e:
            raise NotOfferedError(
                f"{self.label}: the sandbox's execd predates the /v1 routes this client uses"
            ) from e
        self._proven = True
