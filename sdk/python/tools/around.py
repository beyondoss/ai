"""What the examples of the docstrings take from the code around them, for ``docstrings.py``."""

from __future__ import annotations

from typing import BinaryIO

from beyond_execd import AsyncPipedJob, AsyncSandbox, LogLine, Stdout

__all__ = [
    "AsyncPipedJob",
    "AsyncSandbox",
    "LogLine",
    "Stdout",
    "job",
    "out",
    "sandbox",
    "server",
    "token",
    "url",
]

job: AsyncPipedJob
out: BinaryIO
sandbox: AsyncSandbox
server: AsyncPipedJob
token: str = ""
url: str = ""
