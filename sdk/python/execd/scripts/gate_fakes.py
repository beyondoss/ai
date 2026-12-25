"""Scripted servers for the behaviour checks: HTTP/1.1, a TCP tap that sees the client's FIN, a proxy."""

from __future__ import annotations

import os
import select
import socket
import ssl
import struct
import threading
import time

OK = b'{"exit_code":0,"stdout":"","stderr":""}'


def resp(body: bytes = OK, status: str = "200 OK", headers: tuple[str, ...] = ()) -> bytes:
    head = [
        f"HTTP/1.1 {status}",
        "Content-Type: application/json",
        f"Content-Length: {len(body)}",
        *headers,
    ]
    return ("\r\n".join(head) + "\r\n\r\n").encode() + body


CHUNKED_HEAD = (
    b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n"
)


def chunk(data: bytes) -> bytes:
    return b"%x\r\n%s\r\n" % (len(data), data)


def listener() -> socket.socket:
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("127.0.0.1", 0))
    s.listen(1024)
    return s


def server_ctx(alpn: list[str] | None = None) -> ssl.SSLContext:
    c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    c.load_cert_chain(os.environ["CERT"], os.environ["KEY"])
    if alpn:
        c.set_alpn_protocols(alpn)
    return c


class Base:
    def __init__(self) -> None:
        self.s = listener()
        self.port = self.s.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}/"
        self.conns = 0
        self.open: set[int] = set()
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            c, _ = self.s.accept()
            self.conns += 1
            threading.Thread(target=self._guard, args=(c, self.conns), daemon=True).start()

    def _guard(self, c: socket.socket, n: int) -> None:
        self.open.add(n)
        try:
            self.serve(c, n)
        except (OSError, ssl.SSLError):
            pass
        finally:
            self.open.discard(n)
            c.close()

    def serve(self, c: socket.socket, n: int) -> None:
        raise NotImplementedError


class Fake(Base):
    """``handler(conn, conn_id, nth, path)`` answers one request; returning False closes the connection.
    ``log`` holds (conn_id, method, path, headers) of every request whose head and body arrived."""

    def __init__(self, handler=None, tls: bool = False, host: str = "127.0.0.1") -> None:
        self.handler = handler or (lambda c, n, nth, path: c.sendall(resp()))
        self.log: list[tuple[int, str, str, str]] = []
        self.eofs: list[tuple[int, float]] = []
        self.tls = server_ctx() if tls else None
        super().__init__()
        if tls:
            self.url = f"https://{host}:{self.port}/"

    def serve(self, c: socket.socket, n: int) -> None:
        if self.tls:
            c = self.tls.wrap_socket(c, server_side=True)
        buf, nth = b"", 0
        while True:
            while b"\r\n\r\n" not in buf:
                d = c.recv(65536)
                if not d:
                    self.eofs.append((n, time.monotonic()))
                    return
                buf += d
            head, buf = buf.split(b"\r\n\r\n", 1)
            text = head.decode("latin-1")
            method, path = text.split()[:2]
            low = text.lower()
            if "content-length:" in low:
                size = int(low.split("content-length:")[1].split("\r\n")[0])
                while len(buf) < size:
                    buf += c.recv(65536)
                buf = buf[size:]
            elif "transfer-encoding: chunked" in low:
                while b"0\r\n\r\n" not in buf:
                    buf += c.recv(65536)
                buf = buf.split(b"0\r\n\r\n", 1)[1]
            nth += 1
            self.log.append((n, method, path, text))
            if self.handler(c, n, nth, path) is False:
                return

    def eof(self, c: socket.socket, wait: float = 30) -> None:
        """Inside a handler: hold the connection until the client goes, and note when."""
        c.settimeout(wait)
        try:
            while c.recv(65536):
                pass
        except TimeoutError:
            return
        except OSError:
            pass
        self.eofs.append((0, time.monotonic()))


class Tap(Base):
    """A byte pipe that never closes first: ``client_gone`` is when the client's FIN or RST arrived."""

    def __init__(self, target_port: int, scheme: str = "http", host: str = "127.0.0.1") -> None:
        self.target = target_port
        self.client_gone: list[float] = []
        super().__init__()
        self.url = f"{scheme}://{host}:{self.port}/"

    def serve(self, c: socket.socket, n: int) -> None:
        u = socket.create_connection(("127.0.0.1", self.target))
        socks = [c, u]
        while c in socks:
            for r in select.select(socks, [], [])[0]:
                try:
                    d = r.recv(65536)
                except OSError:
                    d = b""
                if r is c:
                    if not d:
                        self.client_gone.append(time.monotonic())
                        time.sleep(0.2)
                        u.close()
                        return
                    u.sendall(d)
                elif d:
                    c.sendall(d)
                else:
                    socks.remove(u)


class Proxy(Base):
    """CONNECT and absolute-form. Every name resolves to loopback here, and only here."""

    def __init__(self) -> None:
        self.log: list[str] = []
        self.gone: list[float] = []
        super().__init__()

    def serve(self, c: socket.socket, n: int) -> None:
        buf = b""
        while b"\r\n\r\n" not in buf:
            d = c.recv(65536)
            if not d:
                return
            buf += d
        head, rest = buf.split(b"\r\n\r\n", 1)
        method, target, ver = head.split(b"\r\n")[0].split()
        self.log.append(head.decode("latin-1"))
        if method == b"CONNECT":
            port = int(target.rsplit(b":", 1)[1])
            u = socket.create_connection(("127.0.0.1", port))
            c.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
        else:
            hostport, _, path = target.split(b"//", 1)[1].partition(b"/")
            u = socket.create_connection(("127.0.0.1", int(hostport.rsplit(b":", 1)[1])))
            first = b" ".join((method, b"/" + path, ver))
            rest = first + head[head.index(b"\r\n") :] + b"\r\n\r\n" + rest
        u.sendall(rest)
        while True:
            for r in select.select([c, u], [], [])[0]:
                d = r.recv(65536)
                if not d:
                    if r is c:
                        self.gone.append(time.monotonic())
                    u.close()
                    return
                (u if r is c else c).sendall(d)


def rst(c: socket.socket) -> None:
    c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
