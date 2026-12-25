"""One connection to a sandbox, or to the proxy before it: TCP from ``compat``, TLS over it.

Nothing here takes a lock. A connection whose use was interrupted anywhere is never used again: it
is closed, or collected.
"""

from __future__ import annotations

import contextlib
import os
import select
import socket
import ssl
import sys
import time
import weakref
from collections.abc import Callable, Mapping
from typing import Final

from .._compat import for_async as compat
from .._endpoint import Endpoint, Secret
from .._http1 import Cut, Malformed, Reply, request_head
from .._proxy import Proxy, proxy_for

#: The most written under one time limit, so that the limit is on progress.
_PIECE: Final = 256 * 1024
#: Keepalive: probe after a minute of nothing, give up after another.
_KEEPALIVE: Final = (("TCP_KEEPIDLE", 60), ("TCP_KEEPINTVL", 10), ("TCP_KEEPCNT", 6))

#: Every open connection, by descriptor: a forked child closes them, a closed client shuts them.
#: A reused descriptor replaces its entry, so there is nothing to prune (and no weakref callback,
#: which would swallow an interrupt that landed in it).
_LIVE: dict[int, weakref.ref[AsyncConnection]] = {}


def live() -> list[AsyncConnection]:
    return [found for ref in list(_LIVE.values()) if (found := ref()) is not None]


class AsyncConnection:
    __slots__ = ("__weakref__", "_in", "_out", "_socket", "_tls", "owner", "proxy")

    def __init__(self, sock: compat.Socket, owner: object) -> None:
        self._socket = sock
        #: Whose it is.
        self.owner = owner
        self._tls: ssl.SSLObject | None = None
        self._in: ssl.MemoryBIO | None = None
        self._out: ssl.MemoryBIO | None = None
        #: Set when requests go to a proxy as they are (plain ``http``).
        self.proxy: Proxy | None = None
        raw = sock.raw
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        raw.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        for name, value in _KEEPALIVE:
            option: object = getattr(socket, name, None)
            if isinstance(option, int):
                raw.setsockopt(socket.IPPROTO_TCP, option, value)
        _LIVE[raw.fileno()] = weakref.ref(self)

    def close(self) -> None:
        """Without a ``close_notify``: a forked child's close must not speak for its parent."""
        self._socket.raw.close()

    def shut(self) -> None:
        """End it from beside whoever is reading it: their read ends at once."""
        # The other side may have closed it already.
        with contextlib.suppress(OSError):
            self._socket.raw.shutdown(socket.SHUT_RDWR)

    def quiet(self) -> bool:
        """Open, with nothing to read: an idle one that has something has been closed, or is
        confused."""
        raw = self._socket.raw
        if raw.fileno() < 0 or self.leftover():
            return False
        if sys.platform == "win32":
            return not select.select([raw], [], [], 0)[0]
        else:
            poll = select.poll()
            poll.register(raw, select.POLLIN)
            return not poll.poll(0)

    def leftover(self) -> bool:
        tls, taken = self._tls, self._in
        return tls is not None and taken is not None and (tls.pending() > 0 or taken.pending > 0)

    # ---- bytes ---------------------------------------------------------------------------------

    async def send(self, data: bytes, by: Callable[[], float]) -> None:
        """``by()`` is asked for each piece of a large one."""
        try:
            view = memoryview(data)
            for at in range(0, len(view), _PIECE):
                if self._tls is None:
                    await self._socket.send(view[at : at + _PIECE], by())
                else:
                    self._tls.write(view[at : at + _PIECE])
                    await self._flush(by())
        finally:
            data = b""
            view = memoryview(data)

    async def recv(self, by: float) -> bytes:
        """What has arrived, ``b""`` at the end."""
        if time.monotonic() >= by:
            raise TimeoutError
        tls, taken = self._tls, self._in
        if tls is None or taken is None:
            return await self._socket.recv(by)
        # Every record that has arrived, as one piece.
        pieces: list[bytes] = []
        while True:
            try:
                while piece := tls.read(65536):
                    pieces.append(piece)
                break
            except ssl.SSLZeroReturnError:
                break
            except ssl.SSLWantReadError:
                if pieces:
                    break
                await self._flush(by)
                await self._fill(by)
        return b"".join(pieces)

    async def _flush(self, by: float) -> None:
        if self._out is not None and self._out.pending:
            await self._socket.send(self._out.read(), by)

    async def _fill(self, by: float) -> None:
        assert self._in is not None
        data = await self._socket.recv(by)
        if data:
            self._in.write(data)
        else:
            self._in.write_eof()

    # ---- making one ----------------------------------------------------------------------------

    async def start_tls(self, context: ssl.SSLContext, host: str, by: float) -> None:
        self._in, self._out = ssl.MemoryBIO(), ssl.MemoryBIO()
        tls = context.wrap_bio(self._in, self._out, server_hostname=host)
        while True:
            try:
                tls.do_handshake()
                break
            except ssl.SSLWantReadError:
                await self._flush(by)
                await self._fill(by)
        await self._flush(by)
        self._tls = tls

    async def tunnel(self, to: Endpoint, proxy: Proxy, by: float) -> None:
        """``CONNECT`` through the proxy."""
        host = f"[{to.host}]" if ":" in to.host else to.host
        target = f"{host}:{to.port}"
        fields: list[tuple[str, str | Secret]] = [("Host", target)]
        if proxy.auth is not None:
            fields.append(("Proxy-Authorization", proxy.auth))
        await self.send(request_head("CONNECT", target, fields).data, lambda: by)
        reply = Reply("CONNECT")
        extra = b""
        while not reply.started:
            extra = reply.feed(await self.recv(by))
        if not 200 <= reply.status < 300:
            raise ConnectionError(f"the proxy refused the tunnel: {reply.status}")
        if extra or not reply.reusable:
            raise Malformed("the proxy's answer to CONNECT is not a tunnel")


async def connect(
    to: Endpoint,
    proxies: Mapping[str, str],
    context: Callable[[], ssl.SSLContext],
    by: float,
    owner: object,
) -> AsyncConnection:
    """A new connection to ``to``, through the one of ``proxies`` that takes it. Nothing of a
    request has been sent when this raises."""
    proxy = proxy_for(to.scheme, to.host, to.port, proxies)
    host, port = (to.host, to.port) if proxy is None else (proxy.host, proxy.port)
    made = AsyncConnection(await compat.Socket.open(host, port, by), owner)
    try:
        if to.scheme == "https":
            if proxy is not None:
                await made.tunnel(to, proxy, by)
            await made.start_tls(context(), to.host, by)
        else:
            made.proxy = proxy
    except Cut as e:
        made.close()
        raise ConnectionError(str(e)) from e
    except BaseException:
        made.close()
        raise
    return made


def _after_fork() -> None:
    # Closed, not shut: the parent keeps them. What the child makes afterwards is its own.
    for found in live():
        found.close()
    _LIVE.clear()
    compat.forked()


if sys.platform != "win32":
    os.register_at_fork(after_in_child=_after_fork)
