"""What the examples of the docstrings take from the code around them, for ``docstrings.py``.

These are for the calls that do not use ``asyncio``.
"""

from __future__ import annotations

from typing import BinaryIO

from beyond_execd import LogLine, PipedJob, Sandbox, Stdout

__all__ = [
    "LogLine",
    "PipedJob",
    "Sandbox",
    "Stdout",
    "job",
    "out",
    "sandbox",
    "server",
    "token",
    "url",
]

job: PipedJob
out: BinaryIO
sandbox: Sandbox
server: PipedJob
token: str = ""
url: str = ""
