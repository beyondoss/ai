#!/usr/bin/env python3
"""First-byte latency of a streamed job: the time from sending a held `start` to the first frame that
carries the job's output, and of a streamed (non-job) command as the control; and the time from a
running job's write to its arrival at an attached client (`date +%s%N` prints the clock at the write,
the client reads the same clock on arrival: one host, one clock).

    benches/jobs_first_byte.py --bin /path/to/execd [--n 40] [--env K=V ...] [--state]

A job's output reaches a client through the job's spool file (execd tails it); a streamed command's
through a pipe. Prints JSON: p50 and p95 in ms over `n` runs of each. Standard library only.
"""
import argparse
import json
import os
import socket
import subprocess
import tempfile
import threading
import time


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def call(port, body):
    s = socket.create_connection(("127.0.0.1", port))
    b = json.dumps(body).encode()
    s.sendall(b"POST /exec HTTP/1.1\r\nHost: t\r\nContent-Length: %d\r\n\r\n" % len(b) + b)
    data = b""
    while b"\r\n\r\n" not in data:
        data += s.recv(1 << 16)
    head, _, rest = data.partition(b"\r\n\r\n")
    n = int([l for l in head.lower().split(b"\r\n") if l.startswith(b"content-length")][0].split(b":")[1])
    while len(rest) < n:
        rest += s.recv(1 << 16)
    s.close()
    return json.loads(rest)


def first_byte(port, body, needle=b"stdout"):
    """Seconds from sending `body` until the answer holds `needle`."""
    s = socket.create_connection(("127.0.0.1", port))
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    b = json.dumps(body).encode()
    t = time.perf_counter()
    s.sendall(b"POST /exec HTTP/1.1\r\nHost: t\r\nContent-Length: %d\r\n\r\n" % len(b) + b)
    seen = b""
    while needle not in seen:
        d = s.recv(1 << 16)
        if not d:
            raise SystemExit(f"no {needle!r} in {seen!r}")
        seen += d
    dt = time.perf_counter() - t
    s.close()
    return dt


def starts_at(port, root, rate, stop):
    """Start short named jobs at `rate` a second until `stop` is set."""
    i, due = 0, time.perf_counter()
    while not stop.is_set():
        call(port, {"command": "sh", "args": ["-c", "echo x"], "cwd": root, "timeout_ms": 60000,
                    "job": {"op": "start", "scope": "l", "id": f"l{i}", "name": f"l{i}", "hold": False,
                            "label": ""}})
        i += 1
        due += 1 / rate
        stop.wait(max(0.0, due - time.perf_counter()))


def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * q))] * 1e3


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--n", type=int, default=40)
    ap.add_argument("--env", action="append", default=[])
    ap.add_argument("--state", action="store_true",
                    help="run with EXECD_STATE_DIR, and measure a named held start too (its run's claim is a synced append)")
    a = ap.parse_args()
    port = free_port()
    env = dict(os.environ)
    for kv in a.env:
        k, v = kv.split("=", 1)
        env[k] = v
    env["EXECD_LISTEN"] = f"127.0.0.1:{port}"
    with tempfile.TemporaryDirectory() as root:
        env["EXECD_ROOT"] = env["EXECD_HOME"] = root
        if a.state:
            env["EXECD_STATE_DIR"] = os.path.join(root, "ledger")
        p = subprocess.Popen([a.bin], env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL)
        try:
            for _ in range(500):
                try:
                    socket.create_connection(("127.0.0.1", port), timeout=1).close()
                    break
                except OSError:
                    time.sleep(0.02)
            # Output at once, then the command stays alive past the first byte.
            script = "echo x; sleep 0.3"

            def req(i, job, named=False):
                r = {"command": "sh", "args": ["-c", script], "cwd": root, "timeout_ms": 60000, "stream": True}
                if job:
                    r["job"] = {"op": "start", "scope": "b", "id": f"j{i}", "hold": True, "label": ""}
                    if named:
                        r["job"]["name"] = f"n{i}".replace("_", "-").lower()
                return r

            out = {"bin": a.bin, "n": a.n}
            cases = [("streamed_command", False, False), ("held_job_start", True, False)]
            if a.state:
                cases.append(("held_job_start_named", True, True))
            for name, job, named in cases:
                for i in range(5):  # warm up
                    first_byte(port, req(f"w{name}{i}", job, named))
                xs = [first_byte(port, req(f"{name}{i}", job, named)) for i in range(a.n)]
                out[name] = {"p50_ms": round(pct(xs, 0.5), 3), "p95_ms": round(pct(xs, 0.95), 3), "n": a.n}
            if a.state:
                # The same start with nothing else in flight: 350 ms for the job before it to end and be synced.
                xs = []
                for i in range(a.n):
                    time.sleep(0.35)
                    xs.append(first_byte(port, req(f"apart{i}", True, True)))
                out["held_job_start_named_apart"] = {"p50_ms": round(pct(xs, 0.5), 3), "p95_ms": round(pct(xs, 0.95), 3), "n": a.n}
            # A held named job that prints and exits: the time to the stream's last frame, its end.
            def end_of(i):
                r = req(i, True, a.state)
                r["args"] = ["-c", "echo x"]
                return first_byte(port, r, b'"exit_code"')

            xs = [end_of(f"e{i}") for i in range(a.n)]
            out["held_job_end"] = {"p50_ms": round(pct(xs, 0.5), 3), "p95_ms": round(pct(xs, 0.95), 3), "n": a.n}
            # The same with nothing else in flight: 100 ms for the job before it to be synced.
            xs = []
            for i in range(a.n):
                time.sleep(0.1)
                xs.append(end_of(f"ea{i}"))
            out["held_job_end_apart"] = {"p50_ms": round(pct(xs, 0.5), 3), "p95_ms": round(pct(xs, 0.95), 3), "n": a.n}
            # A one-shot command while named jobs start (and end) at 20 a second.
            stop = threading.Event()
            load = threading.Thread(target=starts_at, args=(port, root, 20, stop))
            load.start()
            time.sleep(0.5)
            xs = []
            for _ in range(a.n * 5):
                t = time.perf_counter()
                call(port, {"command": "true", "cwd": root})
                xs.append(time.perf_counter() - t)
                time.sleep(0.01)
            stop.set()
            load.join()
            out["oneshot_while_starts_20s"] = {"p50_ms": round(pct(xs, 0.5), 3), "p95_ms": round(pct(xs, 0.95), 3), "n": len(xs)}
            # A job that is running and quiet writes once; a client attached to it times the arrival.
            xs = []
            for i in range(a.n + 5):
                jid = f"a{i}"
                start = {"command": "sh", "args": ["-c", "sleep 0.3; date +%s%N; sleep 5"], "cwd": root,
                         "timeout_ms": 60000,
                         "job": {"op": "start", "scope": "b", "id": jid, "hold": False, "label": ""}}
                call(port, start)
                att = {"command": "true", "stream": True,
                       "job": {"op": "attach", "scope": "b", "id": jid, "offset": 0}}
                s = socket.create_connection(("127.0.0.1", port))
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                b = json.dumps(att).encode()
                s.sendall(b"POST /exec HTTP/1.1\r\nHost: t\r\nContent-Length: %d\r\n\r\n" % len(b) + b)
                seen = b""
                while b"stdout" not in seen:
                    seen += s.recv(1 << 16)
                got = time.time_ns()
                s.close()
                # The frame is base64 of "<digits>\n".
                import base64, re
                m = re.search(rb'"stdout":"([A-Za-z0-9+/=]+)"', seen)
                wrote = int(base64.b64decode(m.group(1)).strip())
                if i >= 5:
                    xs.append((got - wrote) / 1e9)
                call(port, {"command": "true", "job": {"op": "kill", "scope": "b", "ids": [jid], "grace_ms": 0}})
                call(port, {"command": "true", "job": {"op": "remove", "scope": "b", "ids": [jid]}})
            out["attach_write_to_client"] = {"p50_ms": round(pct(xs, 0.5), 3), "p95_ms": round(pct(xs, 0.95), 3), "n": a.n}
            print(json.dumps(out, indent=1))
        finally:
            p.kill()
            p.wait()


if __name__ == "__main__":
    main()
