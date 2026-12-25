"""A wheel's smoke test, run by CI on the platform runner that built it (cibuildwheel's test command).

It imports the *installed* package (never the checkout's), loads the native kernel the wheel carries, and
follows a job over loopback with a cut stream: so ctypes, the library, ``httpx2`` and the client all work
on this platform, and the handle reattaches by the kernel's decision.
"""

from __future__ import annotations

import base64
import contextlib
import json
import platform
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import ClassVar
from urllib.parse import parse_qs, urlsplit

import beyond_execd
from beyond_execd import Sandbox, _kernel

MARK = "00ff1a"
OUTPUT = b"0123456789"
ROW: dict[str, object] = {
    "id": "smoke", "command": "sh", "args": [], "label": "", "mark": MARK, "state": "running",
    "code": None, "started": 1700000000, "ended": 0, "fenced": True, "kept": True, "kind": None,
    "num": None, "outputStart": 0, "outputEnd": 0, "seen": 0, "notify": None,
}  # fmt: skip


def check(cond: bool, what: str) -> None:
    if not cond:
        print(f"FAIL: {what}", file=sys.stderr)
        raise SystemExit(1)


class Endpoint(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    #: The offset each attach asked for.
    attaches: ClassVar[list[int]] = []

    def do_GET(self) -> None:
        url = urlsplit(self.path)
        if url.path == "/v1/jobs":
            self.answer({"jobs": []})
        elif url.path == "/v1/jobs/smoke":
            self.answer(ROW)
        elif url.path == "/v1/jobs/smoke/output":
            self.follow(int(parse_qs(url.query).get("offset", ["0"])[0]))
        else:
            self.send_error(404)

    def answer(self, body: object) -> None:
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def follow(self, at: int) -> None:
        Endpoint.attaches.append(at)
        first = len(Endpoint.attaches) == 1
        self.send_response(200)
        self.send_header("Content-Type", "application/x-ndjson")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        lines: list[dict[str, object]] = [{"attached": {"mark": MARK, "from": at}}]
        # The first stream sends four bytes and is cut; the reattach sends the rest.
        piece = OUTPUT[at : at + 4] if first else OUTPUT[at:]
        lines.append({"stdout": base64.b64encode(piece).decode()})
        if not first:
            lines.append({"exit_code": 0})
        for line in lines:
            data = json.dumps(line).encode() + b"\n"
            self.wfile.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")
        self.wfile.flush()
        if first:
            self.close_connection = True
        else:
            self.wfile.write(b"0\r\n\r\n")

    def handle(self) -> None:
        # The client drops the connection it was cut on: a reset is no error here.
        with contextlib.suppress(ConnectionResetError):
            super().handle()

    def log_message(self, format: str, *args: object) -> None:
        pass


def main() -> None:
    where = Path(beyond_execd.__file__).resolve()
    check("site-packages" in where.parts or "dist-packages" in where.parts, f"imported {where}")
    check((where.parent / "py.typed").is_file(), "the wheel carries py.typed")
    lib = _kernel.library_path()
    check(lib.is_file(), f"the wheel carries {lib}")
    k = _kernel.load()
    check([k.silence_ms(b) for b in (0, 60)] == [30_000, 130_000], "the kernel's silence limit")

    server = ThreadingHTTPServer(("127.0.0.1", 0), Endpoint)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    with Sandbox.connect(f"http://127.0.0.1:{server.server_address[1]}/") as sb:
        got = sb.jobs.get("smoke").collect()
    server.shutdown()
    check(got.output == OUTPUT and got.end == beyond_execd.JobExited(0), f"followed {got!r}")
    check(Endpoint.attaches == [0, 4], f"reattached at {Endpoint.attaches}")
    print(
        f"ok: beyond-execd {beyond_execd.__version__}, {platform.system()} {platform.machine()}, "
        f"Python {platform.python_version()}, {lib.name}"
    )


if __name__ == "__main__":
    main()
