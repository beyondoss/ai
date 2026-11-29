#!/usr/bin/env python3
"""What a job's cgroup fence costs and buys: kill latency, end latency and the job cycle, n >= 30.

    benches/fence_latency.py --bin target/release/execd [--procs 0,730] [--n 30]

Run it once per binary (the build before the fence, and the one with it) and compare. Per process
count of the box (`--procs N` idle `sleep`s are added, children of this script) it reports p50 and
p95, in ms, of:

- `cycle`: start `echo hi`, wait for it to end, remove it (what a client pays per command; the end of
  the job is decided by `/proc` before the fence and by the job's cgroup after);
- `kill`: the round trip of `kill` on a job that runs two processes (a shell and a sleep that left its
  group), until the answer says the job is empty;
- `end_after_kill`: from that answer to a `read` that says `ended`.

Standard library only; the client and the server harness are `proc_scan.py`'s.
"""
import argparse
import json
import os
import statistics
import tempfile
import time

import proc_scan as ps


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p * (len(xs) - 1))))]


def one(binary, n):
    with tempfile.TemporaryDirectory() as root:
        s = ps.Server(binary, root)
        try:
            c = s.client()
            ps.run_cycles(c, root, ps.WARMUP, "warm")
            cycle = ps.run_cycles(c, root, n)
            kill, end = [], []
            for i in range(n):
                jid = "k%d" % i
                c.req({"command": "sh", "cwd": root,
                       "args": ["-c", "setsid sleep 600 & sleep 600 & wait"],
                       "job": {"op": "start", "scope": "p", "id": jid}})
                time.sleep(0.05)
                t = time.time()
                r = ps.jobop(c, root, jid, "kill", ids=[jid], grace_ms=300)
                t1 = time.time()
                assert r["survivors"] == [], r
                while ps.jobop(c, root, jid, "read", offset=ps.BIG, max=1)["state"] != "ended":
                    time.sleep(0.001)
                t2 = time.time()
                kill.append((t1 - t) * 1e3)
                end.append((t2 - t1) * 1e3)
                ps.jobop(c, root, jid, "remove", ids=[jid])
            c.close()
        finally:
            s.stop()
    return {"cycle": cycle, "kill": kill, "end_after_kill": end}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--procs", default="0")
    ap.add_argument("--n", type=int, default=30)
    a = ap.parse_args()
    for added in [int(x) for x in a.procs.split(",") if x.strip()]:
        pids = ps.spawn_sleeps(added)
        total = sum(1 for p in os.listdir("/proc") if p.isdigit())
        try:
            m = one(a.bin, a.n)
        finally:
            ps.kill(pids)
        row = {"procs": total, "n": a.n, "load1": os.getloadavg()[0]}
        for k, xs in m.items():
            row[k] = {"p50": round(statistics.median(xs), 2), "p95": round(pct(xs, 0.95), 2)}
        print(json.dumps(row), flush=True)


if __name__ == "__main__":
    main()
