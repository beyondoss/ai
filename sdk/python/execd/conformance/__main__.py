"""Serve requests from stdin until it closes."""

from __future__ import annotations

import asyncio
import os
import sys

from .driver import Driver


def _emit(answer: bytes) -> None:
    sys.stdout.buffer.write(answer + b"\n")
    sys.stdout.buffer.flush()


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    use_async = "--async" in args or os.environ.get("BEYOND_EXECD_DRIVER") == "async"
    driver = Driver(use_async=use_async)
    if use_async:
        asyncio.run(_serve_async(driver))
    else:
        for line in sys.stdin:
            if line.strip():
                _emit(driver.handle(line))
    return 0


async def _serve_async(driver: Driver) -> None:
    # One request at a time and nothing else to run, so a blocking read of stdin is fine.
    while line := sys.stdin.readline():
        if line.strip():
            _emit(await driver.ahandle(line))
    await driver.aclose()


if __name__ == "__main__":
    raise SystemExit(main())
