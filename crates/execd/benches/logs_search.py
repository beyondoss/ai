#!/usr/bin/env python3
"""A search over 256 MiB of kept output (`GET /v1/logs?query=`): 32 ended jobs of 8 MB of 200-byte JSON lines, one in
1000 of which each query takes. For each query, over `n` runs: the first answer, the full result (reading on from each
answer's cursor until `more` is false) and execd's peak memory; then how long `/healthz` waits while the heaviest
search runs. execd is pinned to one CPU, the smallest a sandbox has.

    benches/logs_search.py --bin /path/to/execd [--n 30] [--concurrent]
    benches/logs_search.py --bin /path/to/old-execd --old     # before `query`: the RPC's `where` and `match`

`--concurrent` has the jobs write at once, so their lines interleave in time. Prints JSON. Standard library only.
"""
import argparse
import http.client
import json
import os
import socket
import subprocess
import tempfile
import threading
import time
import urllib.parse

JOBS = 32
LINES = 40000
QUERIES = {"word": "needle", "level": "level:error", "pattern": "/ERR-[0-9]+/", "status": "status:>=500"}


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def request(port, method, path, body=None):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=600)
    c.request(method, path, body=body)
    r = c.getresponse()
    data = r.read()
    c.close()
    assert r.status == 200, (r.status, data[:300])
    return data


def rpc(port, job, cwd=None):
    doc = {"command": "true", "job": job}
    if cwd:
        doc["cwd"] = cwd
    return request(port, "POST", "/exec", json.dumps(doc))


def status_kb(pid, key):
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            if line.startswith(key + ":"):
                return int(line.split()[1])
    raise KeyError(key)


def pcts(xs):
    xs = sorted(xs)
    at = lambda q: round(xs[min(len(xs) - 1, int(len(xs) * q))] * 1e3, 2)
    return {"p50_ms": at(0.5), "p95_ms": at(0.95), "max_ms": round(xs[-1] * 1e3, 2), "n": len(xs)}


def answer(port, query, cursor=None):
    params = {"scope": "b", "query": query, "limit": 10000}
    if cursor:
        params["cursor"] = cursor
    return json.loads(request(port, "GET", "/v1/logs?" + urllib.parse.urlencode(params)))


def full(port, query):
    """Read on until `more` is false: (lines, answers)."""
    cursor, lines, answers = None, 0, 0
    while True:
        d = answer(port, query, cursor)
        answers += 1
        lines += sum(1 for e in d["entries"] if e["type"] == "line")
        if not d["more"]:
            return lines, answers
        assert d["cursor"] != cursor
        cursor = d["cursor"]


def healthz_during(port, work, times):
    """`/healthz` latency while `work` runs `times` times."""
    stop, waits = threading.Event(), []

    def probe():
        while not stop.is_set():
            t = time.perf_counter()
            request(port, "GET", "/healthz")
            waits.append(time.perf_counter() - t)
            time.sleep(0.005)

    p = threading.Thread(target=probe)
    p.start()
    for _ in range(times):
        work()
    stop.set()
    p.join()
    return pcts(waits)


def start_jobs(port, root, concurrent):
    go = os.path.join(root, "go")
    awk = ("awk 'BEGIN{for(i=1;i<=%d;i++){r=(i%%1000==500);printf \"{\\\"level\\\":\\\"%%s\\\",\\\"status\\\":%%d,"
           "\\\"msg\\\":\\\"job%%02d line %%07d %%s\\\",\\\"pad\\\":\\\"%%0110d\\\"}\\n\","
           "r?\"error\":\"info\",r?503:200,J,i,r?\"needle ERR-42\":\"ok\",0}}' J=%%d" % LINES)

    def wait(n):
        deadline = time.time() + 600
        while True:
            rows = json.loads(rpc(port, {"op": "list", "scope": "b"}))["jobs"]
            if len(rows) == n and all(r["state"] == "ended" for r in rows):
                return
            assert time.time() < deadline, rows
            time.sleep(0.1)

    for i in range(JOBS):
        script = awk.replace("J=%d", "J=%d" % i)
        if concurrent:
            script = f"while [ ! -e {go} ]; do sleep 0.01; done; {script}"
        request(port, "POST", "/exec", json.dumps({"command": "sh", "args": ["-c", script], "cwd": root,
                "job": {"op": "start", "scope": "b", "id": f"j{i}", "name": f"j{i}", "hold": False}}))
        if not concurrent:
            wait(i + 1)
    if concurrent:
        open(go, "w").close()
        wait(JOBS)


def old_search(port, job):
    body = rpc(port, dict(job, op="logs", scope="b"))
    return sum(1 for line in body.split(b"\n") if line.startswith(b'{"type":"line"'))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--n", type=int, default=30)
    ap.add_argument("--concurrent", action="store_true")
    ap.add_argument("--old", action="store_true")
    a = ap.parse_args()
    cpus = sorted(os.sched_getaffinity(0))
    port = free_port()
    with tempfile.TemporaryDirectory() as root:
        env = dict(os.environ, EXECD_LISTEN=f"127.0.0.1:{port}", EXECD_ROOT=root, EXECD_HOME=root, EXECD_JOBS_DIR=root,
                   EXECD_JOB_OUTPUT_MS="0")
        p = subprocess.Popen([a.bin], env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL)
        try:
            for _ in range(500):
                try:
                    socket.create_connection(("127.0.0.1", port), timeout=1).close()
                    break
                except OSError:
                    time.sleep(0.02)
            start_jobs(port, root, a.concurrent)
            # One CPU for execd, the others for this client: every thread it has by now.
            for tid in os.listdir(f"/proc/{p.pid}/task"):
                os.sched_setaffinity(int(tid), {cpus[0]})
            os.sched_setaffinity(0, set(cpus[1:]) or {cpus[0]})
            out = {"bin": a.bin, "n": a.n, "jobs": JOBS, "lines_per_job": LINES, "concurrent": a.concurrent,
                   "rss_before_kb": status_kb(p.pid, "VmRSS")}
            out["healthz_idle"] = healthz_during(port, lambda: time.sleep(1), 3)

            def reset_peak():
                with open(f"/proc/{p.pid}/clear_refs", "w") as f:
                    f.write("5")

            if a.old:
                for name, job in (("where_status", {"where": {"status": "503"}}), ("match_word", {"match": "needle"})):
                    reset_peak()
                    xs, got = [], 0
                    for _ in range(a.n):
                        t = time.perf_counter()
                        got = old_search(port, job)
                        xs.append(time.perf_counter() - t)
                    out[name] = {"full": pcts(xs), "lines": got, "peak_rss_kb": status_kb(p.pid, "VmHWM")}
                out["healthz_during_search"] = healthz_during(
                    port, lambda: old_search(port, {"where": {"status": "503"}}), a.n)
            else:
                for name, query in QUERIES.items():
                    reset_peak()
                    firsts, fulls, first_lines, got = [], [], 0, (0, 0)
                    for _ in range(a.n):
                        t = time.perf_counter()
                        d = answer(port, query)
                        firsts.append(time.perf_counter() - t)
                        first_lines = sum(1 for e in d["entries"] if e["type"] == "line")
                        t = time.perf_counter()
                        got = full(port, query)
                        fulls.append(time.perf_counter() - t)
                    out[name] = {"query": query, "first_answer": pcts(firsts), "first_answer_lines": first_lines,
                                 "full": pcts(fulls), "lines": got[0], "answers": got[1],
                                 "peak_rss_kb": status_kb(p.pid, "VmHWM")}
                out["healthz_during_search"] = healthz_during(port, lambda: full(port, QUERIES["status"]), a.n)
            print(json.dumps(out, indent=1))
        finally:
            p.terminate()
            p.wait()


if __name__ == "__main__":
    main()
