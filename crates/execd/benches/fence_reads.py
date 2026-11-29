#!/usr/bin/env python3
"""Read syscalls execd makes per job cycle (start, end, remove), against the box's process table.

    benches/fence_reads.py BIN ADDED_SLEEPS idle|busy

`busy` keeps one long-lived job running so execd has a child of its own: the case where an unfenced
job's end cannot be answered from the child list and falls to a `/proc` scan, one read per process
(the cost "What a busy `/proc` cost" measures). A fenced job's end is its cgroup's, so the number does
not move with the box. The count is execd's own `syscr` (`/proc/<pid>/io`), which needs no `strace`
and does not depend on the host's load. Standard library only; the harness is `proc_scan.py`'s.
"""
import sys, os, tempfile, json
sys.path.insert(0, os.getcwd())
import proc_scan as ps
def syscr(pid):
    for l in open("/proc/%d/io" % pid):
        if l.startswith("syscr"):
            return int(l.split()[1])
def run(binary, added, busy, n=30):
    pids = ps.spawn_sleeps(added)
    total = sum(1 for p in os.listdir("/proc") if p.isdigit())
    try:
        with tempfile.TemporaryDirectory() as root:
            s = ps.Server(binary, root)
            try:
                c = s.client()
                if busy:
                    ps.run_busy(c, root); import time; time.sleep(0.1)
                ps.run_cycles(c, root, 3, "warm")
                a = syscr(s.proc.pid)
                ps.run_cycles(c, root, n)
                b = syscr(s.proc.pid)
                return {"procs": total, "busy": busy, "reads_per_cycle": round((b - a) / n, 1)}
            finally:
                s.stop()
    finally:
        ps.kill(pids)
print(json.dumps(run(sys.argv[1], int(sys.argv[2]), sys.argv[3] == "busy")))
