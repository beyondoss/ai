#!/usr/bin/env python3
"""The `logs` op over four named jobs of about 8 MiB each (ADR 0005, T1b): the time from sending the query to the last
byte of its answer (the final cursor frame), for a merge of everything, a field filter (`where`), a substring `match`,
and a resume from a cursor at the end (the floor: discovery, one ring read a job, a cursor frame).

    benches/logs_query.py --bin /path/to/execd [--n 30] [--lines 80000]

Each job writes `--lines` lines of 100 bytes (8 MB: under the 8 MiB retention, so no gap); the `api` job's lines are
JSON, one in 97 at level `error`. Prints JSON: p50 and p95 in ms over `n` queries of each, the lines and bytes each
answered, and MB/s of the answer at p50. Standard library only.
"""
import argparse
import json
import os
import socket
import subprocess
import tempfile
import time


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def post(port, body):
    """Send `body`; read the whole answer (chunked or sized). Returns (status, bytes of the body, lines)."""
    s = socket.create_connection(("127.0.0.1", port))
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    b = json.dumps(body).encode()
    s.sendall(b"POST /exec HTTP/1.1\r\nHost: t\r\nConnection: close\r\nContent-Length: %d\r\n\r\n" % len(b) + b)
    chunks = []
    while True:
        d = s.recv(1 << 20)
        if not d:
            break
        chunks.append(d)
    s.close()
    raw = b"".join(chunks)
    head, _, rest = raw.partition(b"\r\n\r\n")
    status = int(head.split(b" ")[1])
    if b"transfer-encoding: chunked" in head.lower():
        out, i = [], 0
        while True:
            j = rest.index(b"\r\n", i)
            n = int(rest[i:j].split(b";")[0], 16)
            if n == 0:
                break
            out.append(rest[j + 2:j + 2 + n])
            i = j + 2 + n + 2
        rest = b"".join(out)
    return status, rest


def drain(port, body):
    """Send `body`; read the answer into one reused buffer and drop it (the wire time: no join, no de-chunking).
    Returns the bytes read."""
    s = socket.create_connection(("127.0.0.1", port))
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    b = json.dumps(body).encode()
    s.sendall(b"POST /exec HTTP/1.1\r\nHost: t\r\nConnection: close\r\nContent-Length: %d\r\n\r\n" % len(b) + b)
    buf = bytearray(1 << 20)
    n = 0
    while True:
        k = s.recv_into(buf)
        if not k:
            break
        n += k
    s.close()
    return n


def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * q))] * 1e3


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--n", type=int, default=30)
    ap.add_argument("--lines", type=int, default=80000)
    ap.add_argument("--only", default="", help="run only this query (e.g. merge_all); skips the resume leg")
    ap.add_argument("--ready-file", default="", help="write execd's pid here once the jobs have ended (for a profiler)")
    a = ap.parse_args()
    port = free_port()
    env = dict(os.environ)
    env["EXECD_LISTEN"] = f"127.0.0.1:{port}"
    with tempfile.TemporaryDirectory() as root:
        env["EXECD_ROOT"] = env["EXECD_HOME"] = root
        p = subprocess.Popen([a.bin], env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL)
        try:
            for _ in range(500):
                try:
                    socket.create_connection(("127.0.0.1", port), timeout=1).close()
                    break
                except OSError:
                    time.sleep(0.02)
            pad = "x" * 80
            plain = ("awk 'BEGIN{for(i=1;i<=%d;i++)printf \"%%s#%%07d%s\\n\",\"NAME\",i}'" % (a.lines, "x" * 80))
            api = ("awk 'BEGIN{for(i=1;i<=%d;i++){l=(i%%97==0)?\"error\":\"info\";"
                   "printf \"{\\\"level\\\":\\\"%%s\\\",\\\"msg\\\":\\\"api#%%07d\\\",\\\"pad\\\":\\\"%s\\\"}\\n\",l,i}}'"
                   % (a.lines, "x" * 50))
            for name, script in (("web", plain.replace("NAME", "web")), ("worker", plain.replace("NAME", "worker")),
                                 ("db", plain.replace("NAME", "db") + " >&2"), ("api", api)):
                st, body = post(port, {"command": "sh", "args": ["-c", script], "cwd": root,
                                       "job": {"op": "start", "scope": "b", "id": "j" + name, "name": name,
                                               "hold": False}})
                assert st == 200, body
            deadline = time.time() + 120
            while True:
                st, body = post(port, {"command": "true", "job": {"op": "list", "scope": "b"}})
                rows = json.loads(body)["jobs"]
                if len(rows) == 4 and all(r["state"] == "ended" for r in rows):
                    break
                assert time.time() < deadline, rows
                time.sleep(0.2)
            out = {"bin": a.bin, "n": a.n, "lines_per_job": a.lines}
            cursor = None
            queries = {
                "merge_all": {"scope": "b"},
                "where_level_error": {"scope": "b", "where": {"level": "error"}},
                "match_error": {"scope": "b", "match": "error"},
                "name_api": {"scope": "b", "names": ["api"]},
            }
            if a.ready_file:
                with open(a.ready_file, "w") as f:
                    f.write(str(p.pid))
                time.sleep(2)
            for name, q in queries.items():
                if a.only and name != a.only:
                    continue
                q = dict(q, op="logs")
                for _ in range(3):  # warm up
                    post(port, {"command": "true", "job": q})
                xs = []
                for _ in range(a.n):
                    t = time.perf_counter()
                    st, body = post(port, {"command": "true", "job": q})
                    xs.append(time.perf_counter() - t)
                    assert st == 200, body
                nl = sum(1 for l in body.split(b"\n") if l.startswith(b'{"t"'))
                last = [l for l in body.split(b"\n") if l.startswith(b'{"cursor"')][-1]
                if name == "merge_all":
                    cursor = json.loads(last)["cursor"]
                p50 = pct(xs, 0.5)
                ws = []
                for _ in range(a.n):
                    t = time.perf_counter()
                    drain(port, {"command": "true", "job": q})
                    ws.append(time.perf_counter() - t)
                out[name + "_wire"] = {"p50_ms": round(pct(ws, 0.5), 2), "p95_ms": round(pct(ws, 0.95), 2)}
                out[name] = {"p50_ms": round(p50, 2), "p95_ms": round(pct(xs, 0.95), 2), "lines": nl,
                             "answer_bytes": len(body), "answer_MBps_at_p50": round(len(body) / 1e6 / (p50 / 1e3), 1)}
            if a.only:
                print(json.dumps(out, indent=1))
                return
            q = {"op": "logs", "scope": "b", "cursor": cursor}
            xs = []
            for _ in range(a.n):
                t = time.perf_counter()
                st, body = post(port, {"command": "true", "job": q})
                xs.append(time.perf_counter() - t)
                assert st == 200 and b'"line"' not in body, body[:200]
            out["resume_at_end"] = {"p50_ms": round(pct(xs, 0.5), 3), "p95_ms": round(pct(xs, 0.95), 3)}
            print(json.dumps(out, indent=1))
        finally:
            p.terminate()
            p.wait()


if __name__ == "__main__":
    main()
