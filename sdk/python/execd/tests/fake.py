"""A scripted HTTP/1.1 endpoint over raw sockets, for what a real execd cannot be made to do: what a
handler sends is exactly what arrives, and the server records when the client lets a connection go."""

from __future__ import annotations

import contextlib
import json
import select
import socket
import threading
import time
from collections.abc import Callable, Generator
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Seen:
    conn: int
    method: str
    target: str
    headers: dict[str, str]
    body: bytes


@dataclass
class Conn:
    sock: socket.socket
    number: int
    closed: threading.Event = field(default_factory=threading.Event)

    def send(self, data: bytes) -> None:
        self.sock.sendall(data)

    def answer(self, body: bytes, status: int = 200, headers: tuple[str, ...] = ()) -> None:
        head = [f"HTTP/1.1 {status} x", f"Content-Length: {len(body)}", *headers]
        self.send(("\r\n".join(head) + "\r\n\r\n").encode() + body)

    def stream(self) -> None:
        """The head of a chunked stream of frames."""
        self.send(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\n"
            b"Transfer-Encoding: chunked\r\n\r\n"
        )

    def chunk(self, data: bytes) -> None:
        self.send(b"%x\r\n%s\r\n" % (len(data), data))

    def end(self) -> None:
        self.send(b"0\r\n\r\n")

    def wait_closed(self, limit: float = 10.0) -> bool:
        """Whether the client closes within ``limit`` seconds."""
        deadline = time.monotonic() + limit
        while (left := deadline - time.monotonic()) > 0:
            if select.select([self.sock], [], [], left)[0]:
                try:
                    if not self.sock.recv(65536):
                        self.closed.set()
                        return True
                except OSError:
                    self.closed.set()
                    return True
        return False


#: Answers one request. ``False`` closes the connection.
Handler = Callable[[Conn, Seen], bool]


def error_body(code: str, message: str = "no", **more: int) -> bytes:
    return json.dumps({"error": {"code": code, "message": message, **more}}).encode()


def ok_exec(conn: Conn, seen: Seen) -> bool:
    conn.answer(b'{"exit_code":0,"stdout":"aGk=","stderr":""}')
    return True


class Fake:
    def __init__(self, handler: Handler) -> None:
        self.handler = handler
        self.requests: list[Seen] = []
        self.conns: list[Conn] = []
        self._listener = socket.create_server(("127.0.0.1", 0), backlog=128)
        self.port = int(self._listener.getsockname()[1])
        self.url = f"http://127.0.0.1:{self.port}/"
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        with contextlib.suppress(OSError):
            while True:
                sock, _ = self._listener.accept()
                conn = Conn(sock, len(self.conns) + 1)
                self.conns.append(conn)
                threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn: Conn) -> None:
        try:
            with contextlib.suppress(OSError), conn.sock.makefile("rb") as read:
                while seen := self._request(conn.number, read.readline, read.read):
                    self.requests.append(seen)
                    if not self.handler(conn, seen):
                        return
        finally:
            conn.closed.set()
            with contextlib.suppress(OSError):
                conn.sock.shutdown(socket.SHUT_RDWR)
            conn.sock.close()

    def _request(
        self, number: int, line: Callable[[], bytes], read: Callable[[int], bytes]
    ) -> Seen | None:
        first = line().decode().split()
        if not first:
            return None
        headers: dict[str, str] = {}
        while (raw := line()) not in (b"\r\n", b""):
            name, _, value = raw.decode().partition(":")
            headers[name.lower()] = value.strip()
        body = bytearray()
        if headers.get("transfer-encoding") == "chunked":
            while size := int(line() or b"0", 16):
                body += read(size)
                line()
            line()
        else:
            body += read(int(headers.get("content-length", "0")))
        return Seen(number, first[0], first[1], headers, bytes(body))

    def close(self) -> None:
        self._listener.close()
        for conn in self.conns:
            with contextlib.suppress(OSError):
                conn.sock.shutdown(socket.SHUT_RDWR)


@contextlib.contextmanager
def fake(handler: Handler) -> Generator[Fake]:
    server = Fake(handler)
    try:
        yield server
    finally:
        server.close()
