"""The network: one HTTP client for one sandbox. Only this module (and its twin) touches ``httpx2``.

What the rest of the package calls:

- ``send(op)``: one operation, its decoded answer.
- ``stream(op)``: an open answer, read as frames or bytes.
- ``upload(op, body)``: one operation whose body is streamed.
- ``try_open(op)``: as ``stream``, with a refusal as a value (the job kernel's).
"""

from __future__ import annotations

import contextlib
import logging
import os
import sys
import time
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
    Callable,
    Generator,
)
from dataclasses import dataclass
from typing import Final, Generic, Protocol, TypeVar, runtime_checkable

import httpcore2
import httpx2

from .. import _api
from .._compat import for_async as compat
from .._endpoint import LOOPBACKS, Secret
from .._front import Attempt, Outgoing, OwnAddress, Reach, Refused, Watch
from .._weakly import Weakly
from ..errors import (
    UNREADABLE,
    ConnectError,
    ExecdError,
    InvalidRequestError,
    NotOfferedError,
    ProtocolError,
    RequestTimeoutError,
    TooLargeError,
    TransportError,
    from_elsewhere,
    refusal,
)
from .front import AsyncDirect, AsyncFront

A = TypeVar("A")
F = TypeVar("F")

#: The most an answer held in memory may be, unless the call says otherwise.
MAX_ANSWER: Final = 16 * 1024 * 1024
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
#: The longest ``Retry-After`` taken as said.
_DAY: Final = 86_400
#: The refusals a front is asked about, with a 404 that is not execd's: each can be about the way to
#: the sandbox.
_ASKED: Final = frozenset({401, 403, 409, 503})


def _retry_after(value: str) -> float | None:
    """``Retry-After`` in seconds, at most a day; anything but ASCII digits is ``None``."""
    if not (value.isascii() and value.isdigit()):
        return None
    digits = value.lstrip("0")
    # ``int`` refuses a few thousand digits.
    return float(min(int(digits or "0"), _DAY) if len(digits) <= 5 else _DAY)


def _named(label: str, op: _api.Request) -> str:
    """The request as errors name it, with the sandbox's path when it is about one."""
    path = next((value for name, value in op.query if name == "path"), None)
    return f"{label}: {op.method} {op.path}" + ("" if path is None else f" of {path!r}")


def _passed(deadline: float | None) -> bool:
    return deadline is not None and time.monotonic() >= deadline


@contextlib.contextmanager
def _in_time(label: str, deadline: float | None) -> Generator[None]:
    """What a front takes past ``deadline`` is a request's time limit. Its own errors pass."""
    try:
        yield
    except TimeoutError as e:
        if isinstance(e, ExecdError) or not _passed(deadline):
            raise
        raise RequestTimeoutError(f"{label}: no address in time") from None


@dataclass(frozen=True, slots=True)
class Refusal:
    """An answer that refused."""

    status: int
    code: str
    retry_after: float | None
    error: ExecdError
    #: What was said, for a reader of more than the code. (A front may word it its own way.)
    body: bytes = b""


@runtime_checkable
class _Filed(Protocol):
    def fileno(self) -> int: ...


class _Headers(httpx2.Auth):
    """Adds the address's headers inside the library, so no frame of ours holds them."""

    def __init__(self, headers: tuple[tuple[str, Secret], ...]) -> None:
        self._headers = headers

    def auth_flow(
        self, request: httpx2.Request
    ) -> Generator[httpx2.Request, httpx2.Response, None]:
        for name, value in self._headers:
            request.headers[name] = value.reveal()
        yield request


class _HideQuery(logging.Filter):
    """``httpx2`` logs each request's URL: a sandbox URL's own query is taken out of it."""

    def __init__(self) -> None:
        super().__init__()
        self.queries: set[bytes] = set()

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if isinstance(args, tuple):
            record.args = tuple(self._hidden(a) for a in args)
        return True

    def _hidden(self, value: object) -> object:
        if isinstance(value, httpx2.URL) and any(q in value.query for q in self.queries):
            return value.copy_with(query=None)
        return value


_HIDE: Final = _HideQuery()
logging.getLogger("httpx2").addFilter(_HIDE)


def _bare(error: BaseException) -> BaseException:
    """``error`` and what caused it without tracebacks: a library's frames hold the request."""
    seen: BaseException | None = error
    while seen is not None:
        seen.__traceback__ = None
        seen = seen.__cause__ or seen.__context__
    return error


def _sever(sock: object) -> None:
    """In a forked child, make the socket's descriptor name nothing.

    The parent keeps the connection. A close would be the child's alone, but a later one must not
    hit a reused number.
    """
    if isinstance(sock, _Filed) and (fd := sock.fileno()) >= 0:
        null = os.open(os.devnull, os.O_RDWR)
        os.dup2(null, fd, inheritable=False)
        os.close(null)


class _Forgets(Protocol):
    def forked(self) -> None: ...


class AsyncStream(Generic[F]):
    """An answer that began. Close it, or read it to its end."""

    def __init__(
        self,
        transport: AsyncTransport,
        response: httpx2.Response,
        frame: Callable[[bytes], F],
        deadline: float | None,
        lease: compat.Lease[httpx2.AsyncClient],
    ) -> None:
        body = response.stream
        if not isinstance(body, httpx2.AsyncByteStream):
            raise ProtocolError("the answer has no body to read")
        network: object = response.extensions.get("network_stream")
        sock: object = None
        if isinstance(network, httpcore2.AsyncNetworkStream):
            sock = network.get_extra_info("socket")
        self.status: int = response.status_code
        self._transport = transport
        self._response = response
        self._frame = frame
        self._sock = sock
        self._lease = lease
        self._reader = compat.Reader(aiter(body), sock, deadline, lease)
        self._over = False
        self._inherited = False
        self._pieces: list[bytes] = []
        self._lines: list[bytes] = []
        self._next = 0

    def header(self, name: str) -> str | None:
        return self._response.headers.get(name)

    @property
    def content_type(self) -> str:
        """The media type, without parameters, in lower case."""
        return (self.header("content-type") or "").partition(";")[0].strip().lower()

    async def read(self) -> bytes | None:
        """The next bytes of the body as they arrive, or ``None`` at its end."""
        if self._over:
            if self._inherited:
                # An end here would pass for the whole answer.
                raise TransportError(f"{self._transport.label}: the parent process has this answer")
            return None
        try:
            chunk = await self._reader.next()
            if chunk is None:
                await self.aclose()
            return chunk
        except TimeoutError as e:
            await self.aclose()
            raise RequestTimeoutError(f"{self._transport.label}: the time limit passed") from e
        except httpx2.ReadTimeout as e:
            await self.aclose()
            raise TransportError(
                f"{self._transport.label}: nothing arrived for too long, so the connection is presumed dead"
            ) from _bare(e)
        except httpx2.HTTPError as e:
            await self.aclose()
            raise TransportError(
                f"{self._transport.label}: the answer was cut: {type(e).__name__}: {e}"
            ) from _bare(e)
        except BaseException:
            await self.aclose()
            raise

    async def read_all(self, cap: int) -> bytes:
        """The whole body.

        Over ``cap`` bytes is ``TooLargeError``. Spaces before the first byte (a long command's
        keep-alive) are dropped and not counted.

        Returns:
            The body's bytes.
        """
        declared = self.header("content-length")
        parts: list[bytes] = []
        size = 0
        if (
            declared is None
            or not (declared.isascii() and declared.isdigit())
            or (len(declared) <= 18 and int(declared) <= cap)
        ):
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
            # A read that is one whole line, which a chatty job's mostly are.
            if not self._pieces and chunk.find(b"\n") == len(chunk) - 1 >= 0:
                return chunk[:-1]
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
            return self._frame(line)
        except UNREADABLE as e:
            await self.aclose()
            raise ProtocolError(f"{self._transport.label}: a frame that is not one: {e}") from e

    async def aclose(self) -> None:
        """Let go. Unread, the connection is closed, which ends what the sandbox was doing for it."""
        if self._over:
            return
        # First: an interrupt after this leaves no deadline's thread holding the socket.
        self._reader.close()
        self._over = True
        self._transport.let_go(self)
        if self._reader.unsafe():
            self._reader.sever()
            return
        with self._lease.call():
            await self._response.aclose()

    def forked(self) -> None:
        self._over = self._inherited = True
        self._reader.forked()
        _sever(self._sock)


class AsyncTransport:
    """HTTP to one sandbox's execd, through what stands in front of it.

    Connections are kept and reused; a request that could have run is never sent again, unless the
    front says that it did not.
    """

    def __init__(
        self, front: AsyncFront, *, sandbox_id: str | None = None, watch: Watch | None = None
    ) -> None:
        self._front = front
        self._watch = Watch() if watch is None else watch
        own = front.endpoint if isinstance(front, AsyncDirect) else None
        #: The URL last sent to, as errors name it: no query.
        self.label: str = "the sandbox" if own is None else own.label
        #: The id of the sandbox this endpoint serves, for a front whose answer names it when it is gone.
        self.sandbox_id = sandbox_id
        # A front knows the sandbox it stands for: it is asked nothing to prove what it runs.
        self._proven = own is None
        self._closed = False
        self._open: Weakly[_Forgets] = Weakly()
        # A loopback URL is this machine: a proxy would be sent the token, in clear for http.
        self._no_proxy = LOOPBACKS
        if own is not None and own.loopback is not None:
            self._no_proxy |= {own.loopback}
        if own is not None and own.query:
            _HIDE.queries.add(own.query.encode())
        self._clients = compat.Clients(self._new_client)
        _transports.add(self)

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.label!r})"

    def _new_client(self) -> httpx2.AsyncClient:
        # No `transport=`: with one, the environment's proxies are silently dropped.
        return httpx2.AsyncClient(
            http2=False,
            follow_redirects=False,
            trust_env=True,
            limits=httpx2.Limits(
                max_connections=None,
                max_keepalive_connections=_KEEP_IDLE,
                keepalive_expiry=_IDLE_EXPIRY,
            ),
            headers={"accept-encoding": "identity"},
            mounts=dict.fromkeys(self._no_proxy),
        )

    def let_go(self, stream: _Forgets) -> None:
        """``stream`` is closed: a fork has nothing of it to deal with."""
        self._open.discard(stream)

    async def aclose(self) -> None:
        """Close the connections.

        One that an interrupted call may have left locked is dropped, not closed, so this never
        blocks.
        """
        self._closed = True
        await self._clients.close()

    def forked(self) -> None:
        """In a forked child: a client of its own. The parent's connections are not touched."""
        for stream in self._open.alive():
            stream.forked()
        self._open = Weakly()
        self._clients.forget()

    # ---- one exchange --------------------------------------------------------------------------

    def _lease(self) -> compat.Lease[httpx2.AsyncClient]:
        if self._closed:
            raise InvalidRequestError("this sandbox client is closed")
        return self._clients.lease()

    def _request(
        self,
        client: httpx2.AsyncClient,
        reach: Reach,
        op: _api.Request,
        content: AsyncIterable[bytes] | None,
        timeouts: dict[str, float | None],
    ) -> httpx2.Request:
        headers = list(op.headers)
        if op.upload is not None:
            headers.append(("content-type", op.upload))
        elif op.body is not None:
            headers.append(("content-type", "application/json"))
        return client.build_request(
            op.method,
            reach.endpoint.url(op.target),
            headers=headers,
            content=op.body if content is None else content,
            extensions={"timeout": timeouts},
        )

    async def _exchange(
        self,
        lease: compat.Lease[httpx2.AsyncClient],
        reach: Reach,
        op: _api.Request,
        content: AsyncIterable[bytes] | None,
        silence: float,
        deadline: float | None,
        attempt: Attempt,
    ) -> httpx2.Response:
        limit = HEAD_LIMIT
        if content is not None or len(op.body or b"") > LARGE:
            limit = UPLOAD_HEAD_LIMIT
        limit = max(limit, silence)
        if deadline is not None:
            left = deadline - time.monotonic()
            # What came before (a token, a lock) used it up: nothing is sent.
            if left <= 0:
                raise RequestTimeoutError(f"{self.label}: no answer in time")
            limit = min(limit, left)
        # The library reads this dict again when the body begins: then it holds the silence limit.
        timeouts: dict[str, float | None] = {
            "connect": limit,
            "read": limit,
            "write": _WRITE_LIMIT,
            "pool": limit,
        }
        if self._watch.on_request is not None:
            self._watch.on_request(attempt)
        try:
            with lease.call():
                response = await compat.before(
                    deadline,
                    lease.client.send(
                        self._request(lease.client, reach, op, content, timeouts),
                        auth=_Headers(reach.headers),
                        stream=True,
                    ),
                )
        except (httpx2.ConnectError, httpx2.ConnectTimeout, httpx2.ProxyError) as e:
            raise ConnectError(f"{self.label}: no connection: {e}") from _bare(e)
        except (httpx2.TimeoutException, TimeoutError) as e:
            raise RequestTimeoutError(f"{self.label}: no answer in time") from _bare(e)
        except (httpx2.LocalProtocolError, httpx2.InvalidURL, UnicodeError):
            # Its message may quote what was refused.
            raise InvalidRequestError(f"{self.label}: the request cannot be sent") from None
        except httpx2.HTTPError as e:
            raise TransportError(f"{self.label}: {type(e).__name__}: {e}") from _bare(e)
        timeouts["read"] = silence
        return response

    async def try_open(
        self,
        op: _api.Operation[A, F],
        *,
        content: AsyncIterable[bytes] | None = None,
        silence: float = SILENCE,
        deadline: float | None = None,
    ) -> AsyncStream[F] | Refusal:
        """``op``'s answer, open.

        A status that is not a success is a ``Refusal``, not an exception; no answer at all raises.
        ``content`` is the streamed body of an upload. ``silence`` is how long the body may say
        nothing; ``deadline`` (``time.monotonic()``) ends everything. The caller closes the stream.

        One limit is not exact: blocking code, while the head arrives, has ``httpx2``'s limit for
        each read, so a server that sends its head a little at a time outlasts ``deadline``.

        Returns:
            The open answer, or the refusal.
        """
        lease = self._lease()
        # Marked until the stream is made: interrupted before then, nothing would close it.
        with lease.call():
            return await self._opened(lease, op, content, silence, deadline)

    async def _opened(
        self,
        lease: compat.Lease[httpx2.AsyncClient],
        op: _api.Operation[A, F],
        content: AsyncIterable[bytes] | None,
        silence: float,
        deadline: float | None,
    ) -> AsyncStream[F] | Refusal:
        key = next((v for name, v in op.headers if name.lower() == "idempotency-key"), None)
        # A streamed body cannot be sent twice.
        asked = Outgoing(op.method, op.path, key, content is not None, time.monotonic())
        attempt = 0
        while True:
            attempt += 1
            with _in_time(self.label, deadline):
                address = await compat.before(deadline, self._front.address(asked, deadline))
            reach = OwnAddress.reach(address)
            self.label = reach.endpoint.label
            sending = Attempt(op.method, op.path, attempt)
            got = await self._sent(lease, reach, op, content, silence, deadline, sending)
            if isinstance(got, AsyncStream) or asked.once:
                return got
            if got.status not in _ASKED and not from_elsewhere(got.error):
                return got
            refused = Refused(got.status, got.error.api_code, got.retry_after, attempt)
            with _in_time(self.label, deadline):
                again = await compat.before(
                    deadline, self._front.answered(asked, refused, address, deadline)
                )
            if not again:
                return got

    async def _sent(
        self,
        lease: compat.Lease[httpx2.AsyncClient],
        reach: Reach,
        op: _api.Operation[A, F],
        content: AsyncIterable[bytes] | None,
        silence: float,
        deadline: float | None,
        attempt: Attempt,
    ) -> AsyncStream[F] | Refusal:
        """One attempt."""
        response = await self._exchange(lease, reach, op, content, silence, deadline, attempt)
        try:
            if self._watch.on_response is not None:
                self._watch.on_response(attempt, response.status_code)
            encoding = response.headers.get("content-encoding", "identity")
            if encoding.lower() != "identity":
                raise ProtocolError(f"{self.label}: a compressed answer, which was not asked for")
            stream = AsyncStream(self, response, op.frame, deadline, lease)
        except BaseException:
            await response.aclose()
            raise
        self._open.add(stream)
        if 200 <= stream.status < 300:
            return stream
        try:
            said = await stream.read_all(_MAX_REFUSAL)
        finally:
            await stream.aclose()
        retry_after = _retry_after(response.headers.get("retry-after", ""))
        error = refusal(
            stream.status,
            said,
            what=_named(self.label, op),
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
        lease = self._lease()
        with lease.call():
            return await self._accepted(lease, op, content, silence, deadline)

    async def _accepted(
        self,
        lease: compat.Lease[httpx2.AsyncClient],
        op: _api.Operation[A, F],
        content: AsyncIterable[bytes] | None,
        silence: float,
        deadline: float | None,
    ) -> AsyncStream[F]:
        got = await self._opened(lease, op, content, silence, deadline)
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
        stream: AsyncStream[F] | None = None
        try:
            lease = self._lease()
            with lease.call():
                stream = await self._accepted(lease, op, None, silence, deadline)
            yield stream
        finally:
            if stream is not None:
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
        lease = self._lease()
        with lease.call():
            stream = await self._accepted(lease, op, None, silence, deadline)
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
        """``send`` with a streamed body.

        What ``body`` itself raises passes through as it is. A transport failure says
        ``nothing_written`` when the body never left whole.

        Returns:
            The decoded answer.
        """
        failed: list[BaseException] = []
        whole = False

        async def feed() -> AsyncIterator[bytes]:
            nonlocal whole
            try:
                chunks = aiter(body)
                while (chunk := await anext(chunks, None)) is not None:
                    yield chunk
                whole = True
            except GeneratorExit:
                raise
            except BaseException as e:
                failed.append(e)
                raise

        try:
            lease = self._lease()
            with lease.call():
                stream = await self._accepted(lease, op, feed(), silence, deadline)
                try:
                    data = await stream.read_all(cap)
                finally:
                    await stream.aclose()
        except BaseException as e:
            if failed:
                raise failed[0] from None
            if isinstance(e, ExecdError) and e.status is None and not whole:
                raise e.unwritten() from e.__cause__
            raise
        return await self._decode(op, stream.status, data)

    async def _decode(self, op: _api.Operation[A, F], status: int, data: bytes) -> A:
        what = _named(self.label, op)
        try:
            large = len(data) > LARGE
            answer = await compat.run_in_thread(op.answer, data) if large else op.answer(data)
        except UNREADABLE as e:
            # A long command's status is sent before its end, so a refusal arrives as the body.
            if data.lstrip().startswith(b'{"error"'):
                raise refusal(status, data, what=what) from None
            raise ProtocolError(f"{what} answered something else: {e}") from e
        # Only a 204 says that it was done and that there is nothing to tell.
        if answer is None and status != 204:
            raise ProtocolError(f"{what} answered {status} where only 204 means that it was done")
        return answer

    async def prove(self, deadline: float | None = None) -> None:
        """One request that only an execd with ``/v1`` answers, with this token.

        An older one takes a ``POST`` to any path as a command of its own and ignores what it does
        not know.
        """
        if self._proven:
            return
        try:
            await self.send(_api.list_jobs(scope=""), deadline=deadline)
        except ProtocolError as e:
            raise NotOfferedError(
                f"{self.label}: the sandbox's execd predates the /v1 routes this client uses"
            ) from e
        self._proven = True


_transports: Weakly[AsyncTransport] = Weakly()


def _after_fork() -> None:
    for transport in _transports.alive():
        transport.forked()


if sys.platform != "win32":
    os.register_at_fork(after_in_child=_after_fork)
