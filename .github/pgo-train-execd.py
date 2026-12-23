#!/usr/bin/env python3
"""PGO training workload for `execd`: python3 .github/pgo-train-execd.py <instrumented execd> <profdir>

Drives a PGO-instrumented build through what a sandbox's execd does: one-shot commands (with and
without stdin), a stream, a kept job (start, read, list, kill), a command that leaves a
process behind, a client that disconnects, and reads of a program's logs. The point is the layout of the code that runs, which
decides resident text (see `.github/workflows/release-agent.yml`).

execd is stopped with SIGTERM, its graceful shutdown, because the profiling runtime writes the
profile at exit. Fails if no profile was written.
"""
import base64
import glob
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def call(port, body, read_all=True, wait=None):
    s = socket.create_connection(("127.0.0.1", port))
    b = json.dumps(body).encode()
    s.sendall(b"POST /exec HTTP/1.1\r\nHost: t\r\nContent-Type: application/json\r\n"
              b"Content-Length: %d\r\n\r\n" % len(b) + b)
    data = b""
    s.settimeout(10)
    try:
        while True:
            d = s.recv(65536)
            if not d:
                break
            data += d
            if not read_all or (wait and wait in data):
                break
            # A stream is chunked and the connection stays open after it: its last chunk ends the answer.
            if b"transfer-encoding: chunked" in data.lower() and data.endswith(b"\r\n0\r\n\r\n"):
                break
            if b"\r\n\r\n" in data and b"content-length" in data.lower():
                head, _, rest = data.partition(b"\r\n\r\n")
                n = int([l for l in head.lower().split(b"\r\n") if l.startswith(b"content-length")][0].split(b":")[1])
                if len(rest) >= n:
                    break
    except socket.timeout:
        pass
    s.close()
    return data


def req(cmd, args, cwd, **extra):
    r = {"command": cmd, "args": args, "cwd": cwd, "timeout_ms": 30000}
    r.update(extra)
    return r


def get_logs(port, query):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/v1/logs?{query}", timeout=30) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        sys.exit(f"the log read `{query}`: {e.code} {e.read().decode(errors='replace')}")


def logs(port, query):
    """One `GET /v1/logs` read that has to give lines: a training run that reads nothing lays nothing out."""
    doc = get_logs(port, query)
    if not any("line" in e for e in doc["entries"]):
        sys.exit(f"the log read `{query}` gave no lines")
    return doc


def follow(port, query):
    """A follow, left once it has given a line the program wrote and the cursor after it."""
    s = socket.create_connection(("127.0.0.1", port))
    s.settimeout(10)
    s.sendall(f"GET /v1/logs?{query}&follow=true HTTP/1.1\r\nHost: t\r\n\r\n".encode())
    data = b""
    deadline = time.time() + 10
    while not (b'"cursor"' in data and (b"request done" in data or b"still here" in data)):
        d = s.recv(65536)
        data += d
        if not d or time.time() > deadline or (b"\r\n" in data and not data.startswith(b"HTTP/1.1 200 ")):
            sys.exit(f"the log follow `{query}` gave no line: {data[:300]!r}")
    s.close()


def read_logs(port, root):
    """What a sandbox's owner does with its logs: a kept program writes, then a tail, a page back, a read
    onwards, searches and follows. About 10 MiB, so that some of it is read from disk."""
    lines = ("awk 'BEGIN{for(i=0;i<120000;i++)printf "
             "\"{\\\"level\\\":\\\"info\\\",\\\"n\\\":%d,\\\"msg\\\":\\\"request done\\\"}\\n\",i}'"
             "; while :; do echo still here; sleep 0.05; done")
    call(port, req("sh", ["-c", lines], root,
                   job={"op": "start", "scope": "l", "id": "a0", "hold": False, "label": "x"}))
    deadline = time.time() + 30
    # Wait for that line itself: a search also answers with the job's own events, which match any query.
    while not any('"n":119999,' in e.get("line", "") for e in get_logs(port, "scope=l&tail=1&query=n%3A119999")["entries"]):
        if time.time() > deadline:
            sys.exit("the program whose logs are read did not write them")
        time.sleep(0.1)
    for _ in range(20):
        tail = logs(port, "scope=l&tail=1000")
        logs(port, f"scope=l&before={tail['before']}&tail=1000")
    cursor = logs(port, "scope=l&since=2000-01-01T00:00:00Z&limit=1000")["cursor"]
    for _ in range(100):
        cursor = logs(port, f"scope=l&cursor={cursor}&limit=1000")["cursor"]
    for _ in range(5):
        logs(port, "scope=l&tail=100&query=level%3Ainfo")
        logs(port, "scope=l&tail=10&query=n%3A7")
        logs(port, "scope=l&since=2000-01-01T00:00:00Z&limit=100&query=request")
        follow(port, "scope=l&tail=100")
    call(port, req("true", [], root, job={"op": "kill", "scope": "l", "id": "a0", "remove": True}))


def main():
    exe, profdir = sys.argv[1], sys.argv[2]
    os.makedirs(profdir, exist_ok=True)
    port = free_port()
    with tempfile.TemporaryDirectory() as root:
        open(os.path.join(root, "f"), "wb").write(b"x" * 4096)
        # Configured by environment, which every execd build reads (flags are going away).
        env = dict(os.environ, LLVM_PROFILE_FILE=os.path.join(profdir, "execd-%p.profraw"),
                   EXECD_LISTEN=f"127.0.0.1:{port}", EXECD_ROOT=root, EXECD_HOME=root,
                   EXECD_KEPT_JOBS_SURVIVE_IDLE="true")
        # A ledger and a jobs directory, as a sandbox has them: without them the paths that write to disk and read
        # back are not trained.
        for var, name in (("EXECD_STATE_DIR", "state"), ("EXECD_JOBS_DIR", "jobs")):
            env[var] = os.path.join(root, name)
            os.mkdir(env[var], 0o700)
        p = subprocess.Popen([exe], env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL)
        try:
            for _ in range(200):
                try:
                    socket.create_connection(("127.0.0.1", port), timeout=1).close()
                    break
                except OSError:
                    time.sleep(0.02)
            call(port, req("true", [], root))  # warm
            for _ in range(200):
                call(port, req("cat", ["f"], root))
                call(port, req("cat", [], root, stdin=base64.b64encode(b"hello").decode()))
            call(port, req("sh", ["-c", "echo err >&2; exit 3"], root))
            call(port, req("no-such-command", [], root))
            # streams, finishing and abandoned.
            for _ in range(20):
                call(port, req("head", ["-c", "1048576", "/dev/zero"], root, stream=True))
            call(port, req("sh", ["-c", "printf a; sleep 30"], root, stream=True), wait=b'"a"')
            call(port, req("sh", ["-c", "printf a; sleep 30"], root, stream=True), wait=b"YQ==")
            # A command that leaves a process behind, then a disconnect.
            call(port, req("sh", ["-c", "sleep 1 & echo up"], root, stream=True))
            # Kept jobs.
            for i in range(4):
                jid = f"{i:02x}"
                call(port, req("sh", ["-c", "echo job; sleep 30"], root,
                               job={"op": "start", "scope": "t", "id": jid, "hold": False, "label": "x"}))
                time.sleep(0.1)
                call(port, req("true", [], root, job={"op": "read", "scope": "t", "id": jid, "offset": 0, "max": 100}))
                call(port, req("true", [], root, job={"op": "list", "scope": "t"}))
                call(port, req("true", [], root, job={"op": "kill", "scope": "t", "id": jid, "remove": True}))
            call(port, {"command": "true", "args": [], "timeout_ms": 1000})  # probe-ish
            read_logs(port, root)
            s = socket.create_connection(("127.0.0.1", port))
            s.sendall(b"GET /livez HTTP/1.1\r\nHost: t\r\n\r\n")
            s.recv(1000)
            s.close()
        finally:
            p.send_signal(signal.SIGTERM)
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()
    if not glob.glob(os.path.join(profdir, "*.profraw")):
        sys.exit("no profile was written")


if __name__ == "__main__":
    main()
