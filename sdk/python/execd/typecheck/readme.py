"""The Python blocks of README.md, each a program of its own once ``PREAMBLE`` is before it."""

from __future__ import annotations

import re
from pathlib import Path

README = Path(__file__).resolve().parent.parent / "README.md"

#: What a block may take for granted.
PREAMBLE = """\
import os

from beyond_execd import Sandbox

url: str = os.environ["EXECD_URL"]
token: str = os.environ.get("EXECD_TOKEN", "unused")
sb: Sandbox = Sandbox.connect(url, token=token)
"""

#: Blocks whose calls are not written yet: each must still fail, so that none is left here.
PENDING = frozenset(
    {
        "Read and write files",
        "Find things in files",
        "Copy folders up and down",
        "Start a server and wait until it is ready",
        "Send input to a program",
        "Come back to a job later",
    }
)

_PART = re.compile(r"^#{2,3} ([^\n]+)$|^```python\n(.*?)^```$", re.MULTILINE | re.DOTALL)


def blocks() -> list[tuple[str, str]]:
    """``(heading, code)`` of each block, in order. A heading with two is numbered."""
    found: list[tuple[str, str]] = []
    heading = ""
    for part in _PART.finditer(README.read_text()):
        if part[1] is not None:
            heading = part[1]
        else:
            name = heading
            if any(n == name for n, _ in found):
                name = f"{heading} (again)"
            found.append((name, part[2]))
    return found
