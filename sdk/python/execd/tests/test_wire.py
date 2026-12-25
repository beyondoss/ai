"""Answers and streams that are not what they should be, and the credentials of a request."""

from __future__ import annotations

import asyncio
import shutil
import ssl
import subprocess
from collections.abc import Callable
from pathlib import Path

import pytest
from fake import Conn, Fake, Seen, error_body, fake, ok_exec
from test_jobs_surface import aclient, client

from beyond_execd import (
    AuthError,
    ConnectError,
    Exit,
    ProtocolError,
    Sandbox,
    Stdout,
    TransportError,
)
from beyond_execd._sync.front import Direct
from beyond_execd._sync.transport import Transport

HI = b'{"stdout":"aGk="}\n'
END = b'{"exit_code":0}\n'


def streamed(*chunks: bytes, kind: str = "application/x-ndjson") -> Callable[[Conn, Seen], bool]:
    def handle(conn: Conn, seen: Seen) -> bool:
        conn.send(
            f"HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nTransfer-Encoding: chunked\r\n\r\n".encode()
        )
        for chunk in chunks:
            conn.chunk(chunk)
        conn.end()
        return True

    return handle


def test_a_frame_split_across_reads_is_one_frame() -> None:
    whole = HI + END
    pieces = [whole[i : i + 1] for i in range(len(whole))]
    with fake(streamed(*pieces)) as server, client(server.url).stream(["x"]) as frames:
        assert list(frames) == [Stdout(b"hi"), Exit(0)]


@pytest.mark.parametrize(
    "chunks,kind,error",
    [
        ((HI,), "application/x-ndjson", TransportError),
        ((b"not a frame\n",), "application/x-ndjson", ProtocolError),
        ((b"x" * (2 * 1024 * 1024),), "application/x-ndjson", ProtocolError),
        ((b'{"error":"the runner failed"}\n',), "application/x-ndjson", TransportError),
        ((b'{"exit_code":0}',), "application/json", ProtocolError),
    ],
    ids=["no final frame", "not a frame", "a line without end", "an error frame", "one shot"],
)
def test_a_broken_stream_is_an_error(
    chunks: tuple[bytes, ...], kind: str, error: type[Exception]
) -> None:
    with (
        fake(streamed(*chunks, kind=kind)) as server,
        pytest.raises(error),
        client(server.url).stream(["x"]) as frames,
    ):
        list(frames)


def test_a_200_that_is_not_json_is_a_protocol_error() -> None:
    def handle(conn: Conn, seen: Seen) -> bool:
        conn.answer(b"<html>")
        return True

    with fake(handle) as server, pytest.raises(ProtocolError):
        client(server.url).exec(["x"])


def authorizations(server: Fake) -> list[str | None]:
    return [s.headers.get("authorization") for s in server.requests]


def test_the_bearer_is_sent_and_without_a_token_none_is() -> None:
    with fake(ok_exec) as server:
        Sandbox(Transport(Direct(server.url, token="t"))).exec(["x"])
        client(server.url).exec(["x"])
    assert authorizations(server) == ["Bearer t", None]


@pytest.mark.parametrize("status", [401, 403])
def test_a_fixed_token_is_not_tried_again(status: int) -> None:
    def handle(conn: Conn, seen: Seen) -> bool:
        conn.answer(error_body("unauthorized"), status)
        return True

    with fake(handle) as server:
        with pytest.raises(AuthError):
            Sandbox(Transport(Direct(server.url, token="t"))).exec(["x"])
        assert len(server.requests) == 1


def test_a_403_asks_for_no_new_token() -> None:
    def handle(conn: Conn, seen: Seen) -> bool:
        conn.answer(error_body("forbidden"), 403)
        return True

    with fake(handle) as server:
        with pytest.raises(AuthError):
            Sandbox(Transport(Direct(server.url, token=lambda: "t"))).exec(["x"])
        assert len(server.requests) == 1


def test_a_refused_connection_is_a_connect_error() -> None:
    with pytest.raises(ConnectError):
        client("http://127.0.0.1:1/").exec(["x"])


def test_tls_is_verified_against_the_certificates_of_the_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert shutil.which("openssl") is not None, "openssl is needed to make a test certificate"
    cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", str(key),
         "-out", str(cert), "-days", "1", "-subj", "/CN=localhost",
         "-addext", "subjectAltName=IP:127.0.0.1"],
        check=True, capture_output=True,
    )  # fmt: skip
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)

    class TlsFake(Fake):
        def _serve(self, conn: Conn) -> None:
            try:
                conn.sock = context.wrap_socket(conn.sock, server_side=True)
            except OSError:
                return
            super()._serve(conn)

    server = TlsFake(ok_exec)
    url = f"https://127.0.0.1:{server.port}/"
    try:
        # A certificate nobody vouches for is refused.
        with pytest.raises(ConnectError):
            client(url).exec(["x"])
        monkeypatch.setenv("SSL_CERT_FILE", str(cert))
        assert client(url).exec(["x"]).stdout == b"hi"

        async def main() -> bytes:
            async with aclient(url) as sb:
                return (await sb.exec(["x"])).stdout

        assert asyncio.run(main()) == b"hi"
    finally:
        server.close()
