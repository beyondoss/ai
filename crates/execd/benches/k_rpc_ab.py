#!/usr/bin/env python3
"""A/B of the RPC job ops this lane changed: keep, seen, signal (to a running job), kill (stop of an ended job).
usage: ab.py A_BIN B_BIN OUT_RAW ; alternating rounds, n per op per round; raw microseconds to OUT_RAW (json)."""
import json, os, socket, subprocess, sys, tempfile, time, statistics

def free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

def call(sock_f, body):
    b = json.dumps(body).encode()
    sock_f.sendall(b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: %d\r\n\r\n" % len(b) + b)
    data = b""
    while b"\r\n\r\n" not in data:
        data += sock_f.recv(1 << 20)
    head, _, rest = data.partition(b"\r\n\r\n")
    n = int([l for l in head.lower().split(b"\r\n") if l.startswith(b"content-length")][0].split(b":")[1])
    while len(rest) < n:
        rest += sock_f.recv(1 << 20)
    return json.loads(rest)

def run(binp, n):
    port = free_port(); env = dict(os.environ)
    env["EXECD_LISTEN"] = f"127.0.0.1:{port}"
    with tempfile.TemporaryDirectory() as root:
        env["EXECD_ROOT"] = env["EXECD_HOME"] = root
        p = subprocess.Popen([binp], env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            for _ in range(500):
                try: socket.create_connection(("127.0.0.1", port), timeout=1).close(); break
                except OSError: time.sleep(0.02)
            s = socket.create_connection(("127.0.0.1", port))
            def req(cmd, args, job):
                return {"command": cmd, "args": args, "cwd": root, "timeout_ms": 600000, "job": job}
            call(s, req("sleep", ["600"], {"op": "start", "scope": "b", "id": "r", "hold": False, "label": ""}))
            call(s, req("true", [], {"op": "start", "scope": "b", "id": "e", "hold": False, "label": ""}))
            while call(s, req("true", [], {"op": "read", "scope": "b", "id": "e", "offset": 0, "max": 1}))["state"] != "ended":
                time.sleep(0.05)
            ops = {
                "keep": lambda: call(s, req("true", [], {"op": "keep", "scope": "b", "id": "r", "num": 1, "kind": "k", "seen": 0})),
                "seen": lambda: call(s, req("true", [], {"op": "seen", "scope": "b", "id": "r", "offset": 0})),
                "signal": lambda: call(s, req("true", [], {"op": "signal", "scope": "b", "id": "r", "ids": ["r"], "signal": "SIGCONT"})),
                "signal_ended": lambda: call(s, req("true", [], {"op": "signal", "scope": "b", "id": "e", "ids": ["e"], "signal": "SIGCONT"})),
            }
            out = {}
            for name, f in ops.items():
                for _ in range(20): f()
                xs = []
                for _ in range(n):
                    t = time.perf_counter(); f(); xs.append((time.perf_counter() - t) * 1e6)
                out[name] = xs
            call(s, req('true', [], {'op': 'wipe', 'scope': 'b'}))
            return out
        finally:
            p.kill(); p.wait()

a, b, out = sys.argv[1:4]
rounds, n = 6, 500
raw = {"A": {}, "B": {}}
for r in range(rounds):
    for side in (["A", "B"] if r % 2 == 0 else ["B", "A"]):
        res = run(a if side == "A" else b, n)
        for k, xs in res.items(): raw[side].setdefault(k, []).extend(xs)
json.dump(raw, open(out, "w"))
def pct(xs, q): xs = sorted(xs); return xs[min(len(xs) - 1, int(q * len(xs)))]
for k in raw["A"]:
    print(f"{k:13s} " + "  ".join(f"{s}: n={len(raw[s][k])} p50={pct(raw[s][k],.5):7.1f} p95={pct(raw[s][k],.95):7.1f} p99={pct(raw[s][k],.99):7.1f}us" for s in "AB"))
