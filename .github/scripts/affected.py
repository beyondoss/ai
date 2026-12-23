#!/usr/bin/env python3
"""Which jobs a change can affect, from the crate graph rather than a hand-kept list of crates.

usage: affected.py < changed-files     (one repo-relative path per line)
prints `execd=`, `sim=`, `memory=`, `clients=`, `mcpapps=` and `agent=` lines, each `true` or `false`.

A job is affected by a change under any workspace crate it builds: the crates named below and every
workspace crate they link (normal and build dependencies), or under one of the paths given beside
them. Dev-dependencies are not followed: the one that matters is named as a root (test-support), and
execd's tests use only the agent's exec-endpoint verifier, which is a path.
"""

import json
import pathlib
import re
import subprocess
import sys

# job -> (the crates it builds, what else it reads)
JOBS = {
    # execd's suite and models, and the agent's side of the protocol they are verified against.
    "execd": (
        ["beyond-execd", "beyond-test-support"],
        r"^crates/sandbox/|^crates/agent/src/exec_endpoint",
    ),
    "sim": (["beyond-execd", "beyond-execd-sim-run"], r"^$"),
    # The memory limit: what execd's binary is built from, the script that measures it (under the crate) and
    # how both are run.
    "memory": (["beyond-execd"], r"^Cargo\.(toml|lock)$|^mise\.toml$"),
    # The harness, the drivers, execd behind them, the SDKs and their shared scenarios, and the
    # agent's reference implementation of the file helpers and its oracle.
    "clients": (
        ["beyond-execd", "beyond-sandbox-conformance", "beyond-sandbox-mcp", "beyond-job-client-ffi"],
        r"^sdk/|^mise\.toml$|^crates/agent/src/(exec_endpoint|tools/fs/|tools/exec\.rs)"
        r"|^crates/agent/tests/(sdk_conformance|shellfs_props_env/)",
    ),
    # MCP Apps interop and MCP Events conformance run the real `agent serve`, so anything it links.
    "mcpapps": (["beyond-agent"], r"^$"),
    "agent": (["beyond-agent"], r"^mise\.toml$"),
}
# An edit to the jobs, or to this file, runs them.
ALWAYS = r"^\.github/workflows/ci\.yml$|^\.github/scripts/affected\.py$"


def crates() -> dict:
    """name -> (directory relative to the root, names of the workspace crates it links)."""
    meta = json.loads(
        subprocess.run(
            ["cargo", "metadata", "--no-deps", "--format-version", "1"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    )
    root = pathlib.Path(meta["workspace_root"])
    return {
        p["name"]: (
            pathlib.Path(p["manifest_path"]).parent.relative_to(root).as_posix(),
            [d["name"] for d in p["dependencies"] if d.get("path") and d["kind"] != "dev"],
        )
        for p in meta["packages"]
    }


def closure(graph: dict, roots: list) -> set:
    """The directories of `roots` and of every workspace crate they need."""
    seen, todo = set(), list(roots)
    while todo:
        name = todo.pop()
        if name in seen:
            continue
        seen.add(name)
        # A crate that is gone or renamed is a KeyError: `changes` fails, never skips.
        todo += graph[name][1]
    return {graph[name][0] for name in seen}


def main() -> None:
    changed = [line for line in sys.stdin.read().split("\n") if line]
    graph = crates()
    for job, (roots, extra) in JOBS.items():
        dirs = tuple(d + "/" for d in closure(graph, roots))
        hit = any(
            f.startswith(dirs) or re.search(extra, f) or re.search(ALWAYS, f) for f in changed
        )
        print(f"{job}={'true' if hit else 'false'}")


if __name__ == "__main__":
    main()
