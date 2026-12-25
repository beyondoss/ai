"""Fails on what turns a type checker off.

That is ``Any``, ``cast`` and a comment that silences a checker or the linter. ``python
scripts/no_escapes.py PATH...``
"""

from __future__ import annotations

import io
import re
import sys
import tokenize
from pathlib import Path

#: A comment that silences mypy, pyright, ty, pyrefly or ruff.
_SILENCER = re.compile(
    r"#\s*(type|pyright|ty|pyrefly|ruff)\s*:\s*(ignore|basic|off|noqa)|#\s*noqa\b"
)
_NAMES = frozenset({"Any", "cast"})


def escapes(source: str) -> list[tuple[int, str]]:
    """``(line, what)`` of each one in ``source``. Words in strings and prose are not code."""
    found: list[tuple[int, str]] = []
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        name = token.type == tokenize.NAME and token.string in _NAMES
        if name or (token.type == tokenize.COMMENT and _SILENCER.search(token.string)):
            found.append((token.start[0], token.string))
    return found


def main(paths: list[str]) -> int:
    files = [
        f
        for path in map(Path, paths)
        for f in (sorted(path.rglob("*.py")) if path.is_dir() else [path])
        if ".venv" not in f.parts
    ]
    bad = [f"{f}:{line}: {what}" for f in files for line, what in escapes(f.read_text("utf-8"))]
    print("\n".join(bad) if bad else f"no Any, cast or ignore comment in {len(files)} files")
    return 1 if bad or not files else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
