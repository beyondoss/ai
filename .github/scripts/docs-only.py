#!/usr/bin/env python3
"""Decide whether a change is docs-only, so CI can skip the Rust jobs.

usage: docs-only.py [REPO_ROOT] < changed-files     (one repo-relative path per line)
prints `code=true` or `code=false`; `code=false` means every changed file is a markdown file that
no build, test or tool reads. Anything else (any non-.md file, a deleted-and-unreadable path, a
doubt) is code. Wrong in the safe direction only: a doc misread as code costs CI time, never a
skipped check.

A markdown file is code when:
  - it sits where markdown is data (verify/ rate sources and truth tables, deploy/, sdk/, .agents/,
    an eval/, tests/ or fixtures/ directory), or
  - some tracked non-markdown file reads it: a line naming it that also holds a read construct
    (`include_str!`, `include_bytes!`, `read_to_string`, `fs::read`, `repo_file(`, `read_text`,
    `readFileSync`, `open(`). `include_*!("../README.md")` resolves against the including file;
    any other mention counts when it names the path, `parent/name`, or the bare name of a file in
    the mentioning file's own crate root (`CARGO_MANIFEST_DIR.join("NAME.md")`).
  Prose that merely mentions a doc ("see ARCHITECTURE.md") has no read construct and does not count.
`.github/scripts/check-module-tables.py` reads every ARCHITECTURE.md, but it runs in the `fmt` job,
which always runs.
"""

import os
import pathlib
import re
import subprocess
import sys

DATA_DIRS = re.compile(r"^(verify|deploy|sdk|\.agents)/|(^|/)(eval|tests|fixtures)/")
READ = re.compile(
    r"include_str!|include_bytes!|include!|read_to_string|fs::read|repo_file\(|read_text|readFileSync|open\("
)
INCLUDE = re.compile(r"""include_(?:str|bytes)!\(\s*"([^"]+)"\s*\)""")
SOURCE = re.compile(r"\.(rs|py|sh|ts|mjs|js|toml|yml|yaml|json)$")


def crate_root(path: str) -> str:
    parts = path.split("/")
    return "/".join(parts[:2]) if parts[0] == "crates" and len(parts) > 2 else ""


def reads(root: pathlib.Path, doc: str) -> bool:
    name = doc.rsplit("/", 1)[-1]
    tail = "/".join(doc.split("/")[-2:])
    out = subprocess.run(
        ["git", "-C", str(root), "ls-files"], capture_output=True, text=True, check=True
    ).stdout.split("\n")
    for src in out:
        if not SOURCE.search(src) or src.endswith("Cargo.toml") or src.startswith(".github/"):
            continue
        try:
            text = (root / src).read_text(errors="replace")
        except OSError:
            continue
        if name not in text:
            continue
        here = os.path.dirname(src)
        for line in text.split("\n"):
            if name not in line or not READ.search(line):
                continue
            for rel in INCLUDE.findall(line):
                if os.path.normpath(os.path.join(here, rel)) == doc:
                    return True
            if "/" in doc and (doc in line or tail in line):
                return True
            if f'"{name}"' in line and os.path.dirname(doc) == crate_root(src) != "":
                return True
    return False


def main() -> int:
    root = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(__file__), "..", ".."))
    changed = [l.strip() for l in sys.stdin if l.strip()]
    docs_only = bool(changed)
    for f in changed:
        if not f.endswith(".md") or DATA_DIRS.search(f) or reads(root, f):
            docs_only = False
            break
    print(f"code={'false' if docs_only else 'true'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
