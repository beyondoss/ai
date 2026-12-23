#!/usr/bin/env python3
"""The cost of logs on one machine: the write path, reads, follow and memory.

    python3 -I benches/logs_perf.py --bin base=/path/execd [--bin after=/path/execd2] [--section write,read,follow,memory]
        [--n 30] [--limit] [--json out.json]

Every sample is a fresh execd, and with several binaries they alternate within each repetition. `--limit` puts execd and
its jobs in a cgroup of 1 CPU and 512 MiB (needs root through `sudo`). Spools go under `--dir` (default
$TMPDIR): use a disk-backed filesystem. Standard library only.

write:  W programs (1, 8, 64) print `--mib` MiB at once, lines of 40 bytes or 4096 bytes, as kept jobs. MB/s from the
        first start to the last job ended; CPU seconds of execd and its keeper per GB; the program's own time against
        /dev/null and a plain file; peak RSS.
read:   a full read of 8 MiB and 256 MiB of 100-byte lines by pages of 1000 and 10000; `tail=200` while 64 programs
        print.
follow: from a program's write to a `follow_ms` reader having the line (1 and 50 readers); CPU of execd over 60 s
        with a reader on a quiet job, and with no reader.
memory: resident bytes of one ended job kept.
"""
import argparse
import json
import os
import selectors
import shutil
import socket
import subprocess
import sys
import tempfile
import time

TICK = os.sysconf("SC_CLK_TCK")
MIB = 1 << 20
CGROUP = "/sys/fs/cgroup/logs-perf"
SHORT = "GET /v1/items/42 200 12ms user=ab cd ef"
LONG = "x" * 4095


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def request(method, path, body=b""):
    return (
        b"%s %s HTTP/1.1\r\nHost: t\r\nConnection: close\r\nContent-Length: %d\r\n\r\n"
        % (method.encode(), path.encode(), len(body))
        + body
    )


def parse(raw):
    head, _, rest = raw.partition(b"\r\n\r\n")
    status = int(head.split(b" ", 2)[1])
    if b"transfer-encoding: chunked" in head.lower():
        out, i = [], 0
        while True:
            j = rest.index(b"\r\n", i)
            n = int(rest[i:j].split(b";")[0], 16)
            if n == 0:
                break
            out.append(rest[j + 2 : j + 2 + n])
            i = j + 4 + n
        rest = b"".join(out)
    return status, rest


class Server:
    def __init__(self, path, base_dir, limit):
        self.dir = tempfile.mkdtemp(prefix="lp-", dir=base_dir)
        self.port = free_port()
        self.path = os.path.realpath(path)
        env = dict(os.environ)
        env.update(
            EXECD_LISTEN=f"127.0.0.1:{self.port}",
            EXECD_ROOT=self.dir,
            EXECD_HOME=self.dir,
            EXECD_JOBS_DIR=self.dir,
            EXECD_LOG="warn",
        )
        cmd = [self.path]
        if limit:
            # The shell joins the group, then becomes execd: everything it starts is born inside.
            cmd = ["sh", "-c", f'echo $$ > {CGROUP}/cgroup.procs && exec "$0"', self.path]
        self.p = subprocess.Popen(
            cmd, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, start_new_session=True
        )
        for _ in range(1000):
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=1).close()
                break
            except OSError:
                time.sleep(0.01)
        else:
            raise SystemExit("execd did not listen")

    def call(self, method, path, body=b""):
        s = socket.create_connection(("127.0.0.1", self.port))
        s.sendall(request(method, path, body))
        chunks = []
        while True:
            d = s.recv(1 << 20)
            if not d:
                break
            chunks.append(d)
        s.close()
        status, rest = parse(b"".join(chunks))
        assert status < 300, (status, rest[:300])
        return rest

    def exec(self, doc):
        return self.call("POST", "/exec", json.dumps(doc).encode())

    def start(self, jid, script, **job):
        j = {"op": "start", "scope": "p", "id": jid, "name": jid, "hold": False}
        j.update(job)
        self.exec({"command": "sh", "args": ["-c", script], "cwd": self.dir, "job": j})

    def jobs(self):
        return json.loads(self.exec({"command": "true", "job": {"op": "list", "scope": "p"}}))["jobs"]

    def wait_ended(self, n, timeout=900):
        end = time.monotonic() + timeout
        while True:
            rows = self.jobs()
            if len(rows) == n and all(r["state"] == "ended" for r in rows):
                return rows
            assert time.monotonic() < end, rows[:3]
            time.sleep(0.01)

    def pids(self):
        """execd and its keeper (re-parented to it or to init): every process running this binary."""
        out = []
        for d in os.listdir("/proc"):
            if d.isdigit():
                try:
                    if os.readlink(f"/proc/{d}/exe") == self.path:
                        out.append(int(d))
                except OSError:
                    pass
        return out

    def cpu(self):
        total = 0.0
        for pid in self.pids():
            f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
            total += (int(f[11]) + int(f[12])) / TICK
        return total

    def status(self, pid, key):
        for line in open(f"/proc/{pid}/status"):
            if line.startswith(key + ":"):
                return int(line.split()[1]) * 1024
        return 0

    def rss(self, key="VmHWM"):
        """(execd, keeper) resident bytes."""
        me = self.status(self.p.pid, key)
        return me, sum(self.status(p, key) for p in self.pids() if p != self.p.pid)

    def stop(self):
        for pid in self.pids():
            try:
                os.kill(pid, 9)
            except OSError:
                pass
        try:
            os.killpg(self.p.pid, 9)
        except OSError:
            pass
        # Jobs are their own groups: what still runs under this server's directory.
        for d in os.listdir("/proc"):
            if d.isdigit():
                try:
                    if os.readlink(f"/proc/{d}/cwd").startswith(self.dir):
                        os.kill(int(d), 9)
                except OSError:
                    pass
        self.p.wait()
        shutil.rmtree(self.dir, ignore_errors=True)


def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round((len(xs) - 1) * q)))]


def stat(xs, digits=1):
    return {"p50": round(pct(xs, 0.5), digits), "p95": round(pct(xs, 0.95), digits), "n": len(xs)}


def summarize(samples):
    keys = sorted({k for s in samples for k in s})
    return {k: stat([s[k] for s in samples if k in s], 3) for k in keys}


def alternate(a, i):
    return a.bins if i % 2 == 0 else a.bins[::-1]


# ---------------------------------------------------------------------------------------------- write


def producer(line, size, out):
    """A shell script that prints `size` bytes of `line` and writes its own nanoseconds to `out`."""
    return f"S=$(date +%s%N); yes '{line}' | head -c {size}; E=$(date +%s%N); echo $((E-S)) > {out}"


def read_times(paths):
    xs = []
    for p in paths:
        for _ in range(200):
            try:
                t = open(p).read().strip()
                if t:
                    xs.append(int(t) / 1e9)
                    break
            except OSError:
                pass
            time.sleep(0.01)
    return sum(xs) / len(xs)


def plain(dir_, writers, line, size, to_file, limit):
    d = tempfile.mkdtemp(prefix="pl-", dir=dir_)
    ps = []
    for i in range(writers):
        out = f"{d}/out{i}" if to_file else "/dev/null"
        cmd = ["sh", "-c", producer(line, size, f"{d}/t{i}").replace(f"head -c {size};", f"head -c {size} > {out};")]
        if limit:
            cmd = ["sh", "-c", f'echo $$ > {CGROUP}/cgroup.procs && exec sh -c "$0"', cmd[2]]
        ps.append(subprocess.Popen(cmd))
    for p in ps:
        p.wait()
    t = read_times([f"{d}/t{i}" for i in range(writers)])
    shutil.rmtree(d)
    return t


def write_sample(a, path, writers, line, size):
    s = Server(path, a.dir, a.limit)
    try:
        cpu0 = s.cpu()
        t0 = time.monotonic()
        for i in range(writers):
            s.start(f"w{i}", producer(line, size, f"{s.dir}/t{i}"))
        s.wait_ended(writers)
        wall = time.monotonic() - t0
        cpu = s.cpu() - cpu0
        total = writers * size
        execd, keeper = s.rss()
        return {
            "MB_s": total / 1e6 / wall,
            "cpu_s_per_GB": cpu / (total / 1e9),
            "program_s": read_times([f"{s.dir}/t{i}" for i in range(writers)]),
            "execd_peak_MB": execd / 1e6,
            "keeper_peak_MB": keeper / 1e6,
        }
    finally:
        s.stop()


def section_write(a, out):
    for writers in a.writers:
        size = a.mib[writers] * MIB
        for shape, line in (("short", SHORT), ("long", LONG)):
            if shape not in a.shapes:
                continue
            got = {label: [] for label, _ in a.bins}
            base = []
            for i in range(a.n):
                for label, path in alternate(a, i):
                    got[label].append(write_sample(a, path, writers, line, size))
                base.append(
                    {
                        "devnull_program_s": plain(a.dir, writers, line, size, False, a.limit),
                        "file_program_s": plain(a.dir, writers, line, size, True, a.limit),
                    }
                )
            row = {label: summarize(got[label]) for label, _ in a.bins}
            row["plain"] = summarize(base)
            row["MiB_per_writer"] = a.mib[writers]
            emit(out, f"write_{writers}_{shape}", row)


# ---------------------------------------------------------------------------------------------- read


def pages(s, limit):
    """Read a job from the oldest byte to the end by pages; (seconds, per page ms, lines, answer bytes)."""
    cursor, per, lines, size = None, [], 0, 0
    t0 = time.monotonic()
    while True:
        q = f"/v1/logs?scope=p&limit={limit}" + (f"&cursor={cursor}" if cursor else "")
        t = time.monotonic()
        body = s.call("GET", q)
        per.append((time.monotonic() - t) * 1e3)
        doc = json.loads(body)
        n = sum(1 for e in doc["entries"] if e["type"] == "line")
        lines += n
        size += len(body)
        cursor = doc["cursor"]
        if not doc["entries"] and not doc["more"]:
            break
        if not doc["more"] and n < limit:
            break
    return time.monotonic() - t0, per, lines, size


def section_read(a, out):
    line = "y" * 99
    for mib, n in ((8, a.n), (256, a.n_big)):
        for label, path in a.bins:
            s = Server(path, a.dir, a.limit)
            try:
                size = mib * MIB
                s.start("big", f"yes '{line}' | head -c {size}", retain_bytes=max(size, 8 * MIB))
                s.wait_ended(1)
                for limit in (1000, 10000):
                    total, per = [], []
                    for _ in range(n):
                        t, p, lines, bytes_ = pages(s, limit)
                        total.append(t)
                        per += p
                    emit(
                        out,
                        f"read_{mib}MiB_by_{limit}_{label}",
                        {
                            "full_s": stat(total, 3),
                            "page_ms": stat(per, 2),
                            "lines": lines,
                            "answer_MB": round(bytes_ / 1e6, 1),
                            "MB_s_of_output_p50": round(size / 1e6 / pct(total, 0.5), 1),
                            "execd_peak_MB": round(s.rss()[0] / 1e6, 1),
                        },
                    )
            finally:
                s.stop()
    for label, path in a.bins:
        s = Server(path, a.dir, a.limit)
        try:
            for i in range(64):
                s.start(f"w{i}", f"exec yes '{SHORT}'")
            time.sleep(3)
            ms = []
            for _ in range(a.n):
                t = time.monotonic()
                doc = json.loads(s.call("GET", "/v1/logs?scope=p&tail=200"))
                ms.append((time.monotonic() - t) * 1e3)
                time.sleep(0.05)
            emit(
                out,
                f"tail200_64_printing_{label}",
                {"ms": stat(ms, 2), "entries": len(doc["entries"]), "execd_peak_MB": round(s.rss()[0] / 1e6, 1)},
            )
        finally:
            s.stop()


# ---------------------------------------------------------------------------------------------- follow

TICKER = "import time\nfor i in range({n}):\n print(time.time_ns(),flush=True); time.sleep({gap})\n"


class Follower:
    """A `follow_ms` long poll on a socket of its own, sent again with the cursor each time it answers."""

    def __init__(self, server, sel, cursor, lat):
        self.server, self.sel, self.cursor, self.lat = server, sel, cursor, lat
        self.answers = 0
        self.send()

    def send(self):
        self.sock = socket.create_connection(("127.0.0.1", self.server.port))
        self.sock.sendall(request("GET", f"/v1/logs?scope=p&follow_ms=60000&cursor={self.cursor}"))
        self.buf = []
        self.at = None
        self.sel.register(self.sock, selectors.EVENT_READ, self)

    def ready(self):
        d = self.sock.recv(1 << 20)
        if d:
            if self.at is None:
                self.at = time.time_ns()
            self.buf.append(d)
            return False
        self.sel.unregister(self.sock)
        self.sock.close()
        status, body = parse(b"".join(self.buf))
        assert status == 200, body
        doc = json.loads(body)
        self.answers += 1
        self.cursor = doc["cursor"]
        ended = False
        for e in doc["entries"]:
            if e["type"] == "line":
                self.lat.append((self.at - int(e["line"])) / 1e6)
            ended |= e["type"] == "exited"
        if ended:
            return True
        self.send()
        return False


def follow_latency(a, path, readers, lines):
    s = Server(path, a.dir, a.limit)
    try:
        script = TICKER.format(n=lines, gap=0.02)
        s.start("tick", f"sleep 1; exec python3 -u -c '{script}'")
        cursor = json.loads(s.call("GET", "/v1/logs?scope=p&tail=1"))["cursor"]
        sel, lat = selectors.DefaultSelector(), []
        cpu0 = s.cpu()
        fs = [Follower(s, sel, cursor, lat) for _ in range(readers)]
        left = readers
        while left:
            events = sel.select(timeout=70)
            assert events, "followers stalled"
            for key, _ in events:
                left -= key.data.ready()
        cpu = s.cpu() - cpu0
        assert len(lat) == readers * lines, (len(lat), readers * lines)
        return lat, cpu, sum(f.answers for f in fs), s.rss()[0]
    finally:
        s.stop()


def cpu_over(a, path, script, reader, seconds):
    s = Server(path, a.dir, a.limit)
    try:
        s.start("q", script)
        time.sleep(1)
        sock = None
        if reader:
            cursor = json.loads(s.call("GET", "/v1/logs?scope=p&tail=1"))["cursor"]
            sock = socket.create_connection(("127.0.0.1", s.port))
            sock.sendall(request("GET", f"/v1/logs?scope=p&follow_ms=60000&cursor={cursor}"))
            time.sleep(0.2)
        c = s.cpu()
        time.sleep(seconds - 1)
        used = s.cpu() - c
        if sock:
            sock.close()
        return round(used, 3)
    finally:
        s.stop()


def section_follow(a, out):
    for readers in (1, 50):
        for label, path in a.bins:
            lat, cpu, answers, rss = follow_latency(a, path, readers, 500)
            emit(
                out,
                f"follow_{readers}_readers_{label}",
                {"latency_ms": stat(lat, 2), "execd_cpu_s_over_10s": round(cpu, 2), "answers": answers,
                 "execd_peak_MB": round(rss / 1e6, 1)},
            )
    printing = "while :; do echo tick; sleep 0.02; done"
    for label, path in a.bins:
        emit(
            out,
            f"cpu_s_per_60s_{label}",
            {
                "quiet_job_no_reader": cpu_over(a, path, "sleep 600", False, 60),
                "quiet_job_idle_follower": cpu_over(a, path, "sleep 600", True, 60),
                "printing_50_lines_s_no_reader": cpu_over(a, path, printing, False, 60),
            },
        )


# ---------------------------------------------------------------------------------------------- memory


def section_memory(a, out):
    for label, path in a.bins:
        for name, script in (("silent", "true"), ("1MiB", f"yes '{SHORT}' | head -c {MIB}")):
            xs = []
            for _ in range(5):
                s = Server(path, a.dir, a.limit)
                try:
                    s.start("j0", script)
                    s.wait_ended(1)
                    one = s.rss("VmRSS")[0]
                    for i in range(1, 201):
                        s.start(f"j{i}", script)
                    s.wait_ended(201)
                    time.sleep(1)
                    xs.append((s.rss("VmRSS")[0] - one) / 200 / 1024)
                finally:
                    s.stop()
            emit(out, f"kept_job_{name}_{label}", {"execd_KiB_per_job": stat(xs, 1)})


def emit(out, key, value):
    out[key] = value
    print(json.dumps({key: value}), flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", action="append", required=True, help="label=/path/to/execd")
    ap.add_argument("--section", default="write,read,follow,memory")
    ap.add_argument("--n", type=int, default=30)
    ap.add_argument("--n-big", type=int, default=3, help="full reads of 256 MiB")
    ap.add_argument("--writers", default="1,8,64")
    ap.add_argument("--mib", default="256,32,12", help="MiB each writer prints, per --writers")
    ap.add_argument("--shapes", default="short,long", help="write: line lengths")
    ap.add_argument("--limit", action="store_true", help="1 CPU and 512 MiB for execd and its jobs")
    ap.add_argument("--dir", default=tempfile.gettempdir())
    ap.add_argument("--json", default="")
    a = ap.parse_args()
    a.bins = [b.split("=", 1) for b in a.bin]
    a.writers = [int(w) for w in a.writers.split(",")]
    a.mib = dict(zip(a.writers, (int(m) for m in a.mib.split(","))))
    if a.limit:
        sh = (
            f"mkdir -p {CGROUP} && echo '+cpu +memory' > /sys/fs/cgroup/cgroup.subtree_control; "
            f"echo '100000 100000' > {CGROUP}/cpu.max && echo {512 * MIB} > {CGROUP}/memory.max && "
            f"echo 0 > {CGROUP}/memory.swap.max 2>/dev/null; chown -R {os.getuid()} {CGROUP}; "
            f"chmod o+w /sys/fs/cgroup/cgroup.procs"
        )
        subprocess.run(["sudo", "sh", "-c", sh], check=True)
    out = {}
    for name in a.section.split(","):
        {"write": section_write, "read": section_read, "follow": section_follow, "memory": section_memory}[name](a, out)
    if a.json:
        with open(a.json, "w") as f:
            json.dump(out, f, indent=1)


if __name__ == "__main__":
    sys.exit(main())
