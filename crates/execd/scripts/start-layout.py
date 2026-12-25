#!/usr/bin/env python3
"""Writes `start.ld`: the functions execd runs from its start to idle, which the linker puts together.

    scripts/start-layout.py BIN          (`mise run execd:start-layout` builds BIN and runs it; x86_64 Linux)

BIN is an execd release build with its symbols. It is run as a sandbox runs it, with a breakpoint on every
function (ptrace; the keeper it starts is followed), and every function hit goes into the list. Names lose
their hashes, so the list matches the next build too. Standard library and readelf(1) only.
"""
import ctypes
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "start.ld")
TRACEME, CONT, GETREGS, SETREGS, DETACH, SETOPTIONS = 0, 7, 12, 13, 17, 0x4200
OPTIONS = 0x2 | 0x4 | 0x8 | 0x10 | 0x100000  # follow fork, vfork, clone, exec; kill them if we die
EXEC_EVENT = 4
WALL = 0x40000000

libc = ctypes.CDLL(None, use_errno=True)
libc.ptrace.argtypes = [ctypes.c_long, ctypes.c_long, ctypes.c_void_p, ctypes.c_void_p]
libc.ptrace.restype = ctypes.c_long


def ptrace(request, pid, addr=0, data=0):
    ctypes.set_errno(0)
    if libc.ptrace(request, pid, addr, data) == -1 and ctypes.get_errno():
        raise OSError(ctypes.get_errno(), f"ptrace {request} of {pid}")


def functions(binary):
    """address -> name of every function of `binary`."""
    out = {}
    table = subprocess.run(["readelf", "-sW", binary], capture_output=True, text=True, check=True).stdout
    for line in table.splitlines():
        f = line.split()
        if len(f) >= 8 and f[3] == "FUNC" and f[6] != "UND":
            out[int(f[1], 16)] = f[7]
    if not out:
        raise SystemExit(f"{binary} has no symbols: build it with CARGO_PROFILE_RELEASE_STRIP=false")
    return out


def poke(pid, addresses, byte_at):
    with open(f"/proc/{pid}/mem", "r+b", buffering=0) as mem:
        for a in addresses:
            mem.seek(a)
            mem.write(byte_at(a))


def run(binary, funcs, seconds=3.0):
    """The addresses hit by `binary` and what it keeps of itself, from the first instruction to idle."""
    code = open(binary, "rb").read()
    base = 0x400000  # not position independent: a file offset is this far below its address
    root = tempfile.mkdtemp()
    exe = os.path.realpath(shutil.copy(binary, os.path.join(root, "execd")))
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    env = dict(os.environ, EXECD_LISTEN=f"127.0.0.1:{port}", EXECD_ROOT=root, EXECD_HOME=root)
    for var, name in (("EXECD_STATE_DIR", "state"), ("EXECD_JOBS_DIR", "jobs")):
        env[var] = os.path.join(root, name)
        os.mkdir(env[var], 0o700)
    server = subprocess.Popen([exe], env=env, preexec_fn=lambda: libc.ptrace(TRACEME, 0, None, None),
                              stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    os.waitpid(server.pid, 0)
    ptrace(SETOPTIONS, server.pid, 0, OPTIONS)
    poke(server.pid, funcs, lambda a: b"\xcc")
    ptrace(CONT, server.pid)

    hit, seen, stopped = set(), {server.pid}, set()
    regs = (ctypes.c_ulonglong * 27)()
    end, served = None, False
    deadline = time.time() + 60
    while True:
        try:
            pid, status = os.waitpid(-1, WALL | os.WNOHANG)
        except ChildProcessError:
            break
        now = time.time()
        if end is None:
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.01).close()
                served, end = True, now + seconds
            except OSError:
                pass
        if now > (end or deadline):
            for p in seen:
                try:
                    os.kill(p, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        if pid == 0:
            time.sleep(0.001)
            continue
        if not os.WIFSTOPPED(status):
            seen.discard(pid)
            continue
        sig, event, deliver = os.WSTOPSIG(status), status >> 16, 0
        seen.add(pid)
        try:
            if event == EXEC_EVENT:
                if os.readlink(f"/proc/{pid}/exe") != exe:  # a command, not execd
                    ptrace(DETACH, pid)
                    seen.discard(pid)
                    continue
                poke(pid, funcs, lambda a: b"\xcc")
            elif event:
                pass
            elif sig == signal.SIGTRAP:
                ptrace(GETREGS, pid, 0, ctypes.addressof(regs))
                at = regs[16] - 1  # rip, past the breakpoint
                if at in funcs:
                    hit.add(at)
                    poke(pid, [at], lambda a: code[a - base : a - base + 1])
                    regs[16] = at
                    ptrace(SETREGS, pid, 0, ctypes.addressof(regs))
                else:
                    deliver = sig
            elif sig == signal.SIGSTOP and pid != server.pid and pid not in stopped:
                stopped.add(pid)  # a new child's first stop
            else:
                deliver = sig
            ptrace(CONT, pid, 0, deliver)
        except (ProcessLookupError, FileNotFoundError):
            pass
    shutil.rmtree(root, ignore_errors=True)
    if not served:
        raise SystemExit("execd never listened")
    return hit


HEADER = """\
/*
 * The functions execd runs from its start to idle, together at the front of the code. A touched page brings its
 * 64 KiB neighbourhood into memory (the kernel's fault-around): spread over the whole binary, these cost an idle
 * sandbox about 4 MiB of code; together, well under 1 MiB. A function not listed costs memory, not behaviour, and
 * the `execd memory` check measures it.
 *
 * Written by scripts/start-layout.py (`mise run execd:start-layout`): run it again, do not edit.
 */
SECTIONS
{
  .text.start :
  {
    /* The C library and start files, whole: small, and most of it runs before `main`. */
    *crt1.o(.text .text.*) *crti.o(.text .text.*) *crtn.o(.text .text.*) *libc.a:*(.text .text.*)
"""
FOOTER = """\
  }
}
INSERT BEFORE .text;
"""


def main():
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    funcs = functions(sys.argv[1])
    names = set()
    for at in run(sys.argv[1], funcs):
        # A Rust name ends in its hash; anything else is the C library's, listed whole above.
        m = re.match(r"(_ZN[\w$.]*?17h)[0-9a-f]{16}E(\.llvm\.\d+)?$", funcs[at])
        if m:
            names.add(m[1] + "*")
    if len(names) < 100:
        raise SystemExit(f"only {len(names)} functions ran: not a start of execd")
    with open(OUT, "w") as f:
        # `.text*.` takes `.text.unlikely.` too.
        f.write(HEADER + "".join(f"    *(.text*.{n})\n" for n in sorted(names)) + FOOTER)
    print(f"{OUT}: {len(names)} functions")


if __name__ == "__main__":
    main()
