#!/usr/bin/env python3
"""Memory of one exec endpoint binary: idle, 100 idle streams, 20 kept jobs, a burst of slow readers.

    benches/memory.py --label musl --bin /path/to/execd [--env K=V ...] [--cpus 0,1] [--n 3]
        [--scenarios idle,streams,jobs,burst] [--stub] [--style execd|addr|busybox]
(--stub: `beyond-ai-demo exec-stub`; --style addr: the Rust floor; --style busybox: busybox httpd)

`--scenarios gate` is the merge queue's memory limit (`mise run test:execd-memory`): on fresh servers it takes
the Pss of every process of the binary idle, after a burst of 16 programs and after 30 reads of their logs,
and exits 1 when one is over its limit (`GATE_LIMITS`).

Prints one JSON object: per scenario, the median of `--n` fresh servers of smaps_rollup fields in
KiB (Rss, Pss, Pss_Anon, Pss_File, Private_Dirty, Anonymous, AnonHugePages), VmRSS and the thread
count, and the THP setting. Standard library only. The server runs with its stdio discarded;
`--cpus` pins it with taskset(1). Measure the artifact that ships: a static musl release build.
"""
import argparse
import json
import os
import shutil
import socket
import statistics
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

# KiB of Pss, all execd's processes: the p95 (the highest) of 10 runs on the CI runner (ubuntu-24.04, x86_64,
# 2026-12-22) plus 10%. The ten: idle 4684 to 4692, after the burst 7224 to 7784, after the reads 7616 to 8156.
# 2 MiB held on purpose in `main` puts all three over. Idle was lowered with `start.ld` (2604 to 2608 on E2B, five
# runs, plus 11%), so that a list gone stale is told here.
GATE_LIMITS = {"idle": 2900, "after_burst": 8562, "after_reads": 8971}
# KiB under which a sum is not execd: the lookup missed it.
GATE_FLOOR = 2048
# The section `cold.ld` links the counting routes into, apart from what a busy sandbox runs. Its globs match symbol
# names: should they stop matching (a rename, another symbol mangling), nothing else says so while the sums above
# are under their limits.
COLD_SECTION = ".text.cold_counts"
COLD_FLOOR = 32 << 10
ROLLUP = ["Rss", "Pss", "Pss_Anon", "Pss_File", "Private_Dirty", "Anonymous", "AnonHugePages"]


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class Server:
    def __init__(self, a, root):
        self.port = free_port()
        cmd = []
        if a.cpus:
            cmd += ["taskset", "-c", a.cpus]
        cmd += [a.bin]
        if a.style == "addr":  # the Rust floor: `floor ADDR`
            cmd += [f"127.0.0.1:{self.port}"]
        elif a.style == "busybox":  # the C reference: `busybox httpd -f -p PORT -h DIR`
            cmd += ["httpd", "-f", "-p", f"127.0.0.1:{self.port}", "-h", root]
        else:
            if a.stub:  # the stub predates the environment-only configuration: flags
                cmd += ["exec-stub", "--listen", f"127.0.0.1:{self.port}", "--root", root, "--home", root]
        env = dict(os.environ)
        if a.style == "execd" and not a.stub:
            env.update(EXECD_LISTEN=f"127.0.0.1:{self.port}", EXECD_ROOT=root, EXECD_HOME=root)
            if "gate" in a.scenarios:
                # A ledger and a jobs directory, as a sandbox has them.
                for var, name in (("EXECD_STATE_DIR", "state"), ("EXECD_JOBS_DIR", "jobs")):
                    env[var] = os.path.join(root, name)
                    os.mkdir(env[var], 0o700)
        for kv in a.env:
            k, v = kv.split("=", 1)
            env[k] = v
        def no_thp():
            # PR_SET_THP_DISABLE: no transparent huge pages for this process, so a result does not
            # depend on the host's THP setting.
            import ctypes
            ctypes.CDLL(None, use_errno=True).prctl(41, 1, 0, 0, 0)

        self.p = subprocess.Popen(cmd, env=env, preexec_fn=no_thp if a.no_thp else None,
                                  stdin=subprocess.DEVNULL,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.pid = self.p.pid
        t = time.time()
        while True:
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=1).close()
                break
            except OSError:
                if time.time() - t > 20:
                    raise
                time.sleep(0.02)

    def measure(self):
        out = {}
        with open(f"/proc/{self.pid}/smaps_rollup") as f:
            for line in f:
                k = line.split(":")[0]
                if k in ROLLUP:
                    out[k] = int(line.split()[1])
        with open(f"/proc/{self.pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    out["VmRSS"] = int(line.split()[1])
                if line.startswith("Threads:"):
                    out["Threads"] = int(line.split()[1])
        return out

    def close(self):
        # Whatever it still runs dies with it.
        kids = []
        for d in os.listdir("/proc"):
            if d.isdigit():
                try:
                    st = open(f"/proc/{d}/stat").read()
                    if int(st.rsplit(")", 1)[1].split()[1]) == self.pid:
                        kids.append(int(d))
                except (OSError, ValueError, IndexError):
                    pass
        self.p.kill()
        self.p.wait()
        for k in kids:
            try:
                os.killpg(k, 9)
            except OSError:
                pass


def post(port, body, stream=False):
    s = socket.create_connection(("127.0.0.1", port))
    b = json.dumps(body).encode()
    s.sendall(b"POST /exec HTTP/1.1\r\nHost: m\r\nContent-Type: application/json\r\n"
              b"Content-Length: %d\r\n\r\n" % len(b) + b)
    return s


def read_head(s):
    buf = b""
    while b"\r\n\r\n" not in buf:
        d = s.recv(65536)
        if not d:
            break
        buf += d
    return buf


def request(cmd, args, root, **extra):
    r = {"command": cmd, "args": args, "cwd": root, "timeout_ms": 600000}
    r.update(extra)
    return r


def scen_idle(a, srv, root):
    time.sleep(1.0)
    return {"idle": srv.measure()}


def scen_streams(a, srv, root):
    time.sleep(1.0)
    base = srv.measure()
    socks = []
    for _ in range(100):
        s = post(srv.port, request("sleep", ["30"], root, stream=True))
        read_head(s)
        socks.append(s)
    time.sleep(1.0)
    m = srv.measure()
    for s in socks:
        s.close()
    return {"streams100": m,
            "per_stream_pss_kib": (m["Pss"] - base["Pss"]) / 100.0,
            "per_stream_rss_kib": (m["Rss"] - base["Rss"]) / 100.0}


def scen_jobs(a, srv, root):
    time.sleep(1.0)
    base = srv.measure()
    n = 20
    for i in range(n):
        body = request("sh", ["-c", "head -c 9437184 /dev/zero"], root)
        body["job"] = {"op": "start", "scope": "m", "id": f"{i:02x}", "hold": False, "label": ""}
        s = post(srv.port, body)
        read_head(s)
        s.close()
    # `head` writes 9 MiB in milliseconds; give every job time to end with its output held.
    time.sleep(3.0)
    time.sleep(1.0)
    m = srv.measure()
    spool = 0
    for kv in a.env:
        if kv.startswith("EXECD_JOBS_DIR="):
            for dp, _, fs in os.walk(kv.split("=", 1)[1]):
                spool += sum(os.path.getsize(os.path.join(dp, f)) for f in fs)
    return {"jobs20_9MiB": m, "jobs20_spool_files_kib": spool // 1024, "per_job_pss_kib": (m["Pss"] - base["Pss"]) / n,
            "per_job_rss_kib": (m["Rss"] - base["Rss"]) / n}


def scen_burst(a, srv, root):
    time.sleep(1.0)
    base = srv.measure()
    stop = threading.Event()
    socks = []

    def slow(s):
        try:
            while not stop.is_set():
                if not s.recv(65536):
                    return
                time.sleep(0.05)
        except OSError:
            pass

    ts = []
    for _ in range(16):
        s = post(srv.port, request("head", ["-c", "268435456", "/dev/zero"], root, stream=True))
        socks.append(s)
        t = threading.Thread(target=slow, args=(s,), daemon=True)
        t.start()
        ts.append(t)
    peak = 0
    t0 = time.time()
    while time.time() - t0 < 8:
        peak = max(peak, srv.measure()["Rss"])
        time.sleep(0.1)
    hwm = 0
    with open(f"/proc/{srv.pid}/status") as f:
        for line in f:
            if line.startswith("VmHWM:"):
                hwm = int(line.split()[1])
    stop.set()
    for s in socks:
        s.close()
    time.sleep(1.0)
    after_drop = srv.measure()
    time.sleep(float(os.environ.get("MEM_BURST_IDLE_SECS", "30")))
    after_idle = srv.measure()
    return {"burst_peak_rss_kib": peak, "burst_hwm_kib": hwm, "burst_after_drop": after_drop,
            "burst_after_idle": after_idle, "burst_baseline": base}


def processes(binary):
    """The pids running `binary`: execd and the processes it keeps of itself (one outlives it, by design). One
    that cannot be looked at is an error, not one left out."""
    want, out = os.path.realpath(binary), []
    for d in os.listdir("/proc"):
        if not d.isdigit():
            continue
        try:
            if os.readlink(f"/proc/{d}/exe") == want:
                out.append(int(d))
        except (FileNotFoundError, ProcessLookupError):
            pass  # gone, or a kernel thread: neither runs anything
        except PermissionError:
            # Another user's, unless it says it is this binary.
            line = cmdline(int(d))
            if want in line or "--execd-run-as-helper" in line:
                raise SystemExit(f"gate: cannot read process {d}, which is this binary's: {line!r}")
    return out


def cmdline(pid):
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            return f.read().replace(b"\0", b" ").decode(errors="replace")
    except (FileNotFoundError, ProcessLookupError):
        return ""


def pss_of_all(binary, server, programs, step):
    """(KiB of Pss, how many processes) over every process of `binary`. Fails unless the server is among them, and
    with `programs` running a keeper too, and the sum is one execd could have: a lookup that finds too little
    must not pass a limit."""
    pids = processes(binary)
    if server not in pids:
        raise SystemExit(f"gate: {step}: the server, pid {server}, is not among the processes counted: {pids}")
    if programs and not any("--execd-run-as-helper keep" in cmdline(p) for p in pids if p != server):
        raise SystemExit(f"gate: {step}: programs run and no keeper is among the processes counted: {pids}")
    total = 0
    for pid in pids:
        try:
            with open(f"/proc/{pid}/smaps_rollup") as f:
                total += sum(int(line.split()[1]) for line in f if line.startswith("Pss:"))
        except OSError as e:
            raise SystemExit(f"gate: {step}: cannot read the memory of process {pid}: {e}")
    if total < GATE_FLOOR:
        raise SystemExit(f"gate: {step}: {total} KiB of Pss over {len(pids)} processes is under {GATE_FLOOR}: not a measure")
    return total, len(pids)


def api(port, method, path, body=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={"content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read()


def scen_gate(a, srv, root):
    def start(name, script):
        api(srv.port, "POST", "/v1/jobs", {"id": name, "command": "sh", "args": ["-c", script]})

    time.sleep(1.0)
    idle = pss_of_all(a.bin, srv.pid, False, "idle")
    # What a sandbox has running: ten quiet programs and one server that prints.
    for i in range(10):
        start(f"quiet{i}", "exec sleep 600")
    start("server", "while :; do echo 'a normal log line of some length'; sleep 0.02; done")
    time.sleep(1.0)
    line = 'printf "{\\"level\\":\\"info\\",\\"status\\":%d,\\"n\\":%d,\\"msg\\":\\"request done in some time\\"}\\n",200+i%4,i'
    for i in range(16):
        start(f"burst{i}", f"exec awk 'BEGIN{{for(i=0;i<120000;i++){line}}}'")
    deadline = time.time() + 60
    while any(j["state"] == "running" and j["id"].startswith("burst")
              for j in json.loads(api(srv.port, "GET", "/v1/jobs"))["jobs"]):
        if time.time() > deadline:
            raise SystemExit("gate: the burst did not end")
        time.sleep(0.1)
    # The runtime's idle blocking threads are gone after ten seconds: what is left is what stays.
    time.sleep(11.0)
    burst = pss_of_all(a.bin, srv.pid, True, "after_burst")
    for _ in range(30):
        doc = json.loads(api(srv.port, "GET", "/v1/logs?tail=1000"))
        if len(doc["entries"]) < 1000:
            raise SystemExit(f"gate: a read gave {len(doc['entries'])} entries, not 1000")
    time.sleep(2.0)
    reads = pss_of_all(a.bin, srv.pid, True, "after_reads")
    steps = {"idle": idle, "after_burst": burst, "after_reads": reads}
    return {"gate": {k: v[0] for k, v in steps.items()}, "gate_processes": {k: v[1] for k, v in steps.items()}}


SCEN = {"gate": scen_gate, "idle": scen_idle, "streams": scen_streams, "jobs": scen_jobs, "burst": scen_burst}


def median_of(runs):
    out = {}
    for k in runs[0]:
        vals = [r[k] for r in runs]
        if isinstance(vals[0], dict):
            out[k] = median_of(vals)
        else:
            out[k] = statistics.median(vals)
    return out


def section_size(binary, name):
    """The bytes of a 64-bit little-endian ELF's section `name`, 0 when it has none. A stripped binary keeps them."""
    with open(binary, "rb") as f:
        head = f.read(64)
        table = struct.unpack_from("<Q", head, 0x28)[0]
        each, count, names = struct.unpack_from("<HHH", head, 0x3A)
        rows = []
        for i in range(count):
            f.seek(table + i * each)
            rows.append(struct.unpack_from("<IIQQQQ", f.read(each)))
        f.seek(rows[names][4])
        strings = f.read(rows[names][5])
    for row in rows:
        if strings[row[0] : strings.index(b"\0", row[0])] == name.encode():
            return row[5]
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--label", default="")
    ap.add_argument("--env", action="append", default=[])
    ap.add_argument("--cpus", default="")
    ap.add_argument("--n", type=int, default=3)
    ap.add_argument("--scenarios", default="idle,streams,jobs")
    ap.add_argument("--stub", action="store_true")
    ap.add_argument("--no-thp", action="store_true", help="PR_SET_THP_DISABLE on the server")
    ap.add_argument("--style", default="execd", choices=["execd", "addr", "busybox"])
    a = ap.parse_args()
    res = {}
    for name in a.scenarios.split(","):
        runs = []
        for _ in range(a.n):
            with tempfile.TemporaryDirectory() as root:
                run = a
                if name == "gate":
                    # A copy of its own: what runs it is this server's and nothing else's.
                    run = argparse.Namespace(**vars(a))
                    run.bin = shutil.copy(a.bin, os.path.join(root, "execd"))
                srv = Server(run, root)
                try:
                    runs.append(SCEN[name](run, srv, root))
                finally:
                    srv.close()
                    if name == "gate":
                        for pid in processes(run.bin):
                            os.kill(pid, 9)
        res.update(median_of(runs))
    try:
        thp = open("/sys/kernel/mm/transparent_hugepage/enabled").read().strip()
    except OSError:
        thp = "unknown"
    over = {k: v for k, v in res.get("gate", {}).items() if v > GATE_LIMITS[k]}
    json.dump({"label": a.label, "bin": a.bin, "env": a.env, "cpus": a.cpus, "n": a.n,
               "thp": thp, "thp_disabled_for_server": a.no_thp, "unit": "KiB (medians)", "results": res}, sys.stdout, indent=1)
    print()
    if "gate" in res:
        for k, v in res["gate"].items():
            print(f"gate: {k}: {v:.0f} KiB of Pss over {res['gate_processes'][k]:.0f} processes, limit {GATE_LIMITS[k]}{'  OVER' if k in over else ''}")
    moved = section_size(a.bin, COLD_SECTION) if "gate" in res else COLD_FLOOR
    if "gate" in res:
        print(f"gate: {COLD_SECTION}: {moved} bytes, at least {COLD_FLOOR}{'  UNDER: cold.ld moves nothing' if moved < COLD_FLOOR else ''}")
    if "idle" in over:
        print("gate: idle: if start-up code was added or renamed, `mise run execd:start-layout` writes start.ld again")
    if over or moved < COLD_FLOOR:
        sys.exit(1)


if __name__ == "__main__":
    main()
