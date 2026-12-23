#!/usr/bin/env python3
"""The cargo target flags of one test archive (ci.yml `archive`, cache-warm.yml `tests`).

usage: archive-targets.py gateway|agent|rest

Every area selects the whole workspace and narrows only the targets, so dependency features unify as
they do for the whole suite: with `-p`, a package's tests are built without features other members
turn on (the agent's lost reqwest's TLS provider). The areas are the integration tests of the gateway,
those of the agent, and `rest`: every unit test and every other integration test. A target name two
packages share is built by each area that names it; each shard's filter still runs it once.
"""

import json
import subprocess
import sys

OWN = {"gateway": "beyond-gateway", "agent": "beyond-agent"}


def main() -> None:
    area = sys.argv[1]
    meta = json.loads(
        subprocess.run(
            ["cargo", "metadata", "--no-deps", "--format-version", "1"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    )
    tests = sorted(
        {
            t["name"]
            for p in meta["packages"]
            if (p["name"] == OWN[area] if area in OWN else p["name"] not in OWN.values())
            for t in p["targets"]
            # Naming a target whose features are off is an error; the whole-workspace build skips it.
            if "test" in t["kind"] and not t.get("required-features")
        }
    )
    if not tests:
        sys.exit(f"archive-targets: no test target in area {area}")
    flags = ["--workspace"] + [f"--test={t}" for t in tests]
    if area == "rest":
        flags += ["--lib", "--bins"]
    elif area == "agent":
        # The agent's tests start execd. An archive carries a package's binaries only with one of its
        # integration tests, so take one of execd's (the agent shards' filters never run it).
        flags.append("--test=binary")
    print(" ".join(flags))


if __name__ == "__main__":
    main()
