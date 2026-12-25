"""The Python blocks of README.md and ADVANCED.md, each a program of its own, as written."""

from __future__ import annotations

import re
from pathlib import Path

PACKAGE = Path(__file__).resolve().parent.parent
FILES = ("README.md", "ADVANCED.md")

_PART = re.compile(r"^#{2,3} ([^\n]+)$|^```python\n(.*?)^```$", re.MULTILINE | re.DOTALL)


def blocks() -> list[tuple[str, str]]:
    """``(file and heading, code)`` of each block, in order. A heading with two is numbered."""
    found: list[tuple[str, str]] = []
    for file in FILES:
        heading = ""
        for part in _PART.finditer((PACKAGE / file).read_text()):
            if part[1] is not None:
                heading = part[1]
            else:
                name = f"{file}: {heading}"
                if any(n == name for n, _ in found):
                    name += " (again)"
                found.append((name, part[2]))
    return found
