"""Every Python block of README.md and ADVANCED.md runs, as written, against a real execd."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
from readme import blocks

SOURCE = Path(__file__).resolve().parents[1] / "src"


@pytest.mark.parametrize(
    "code",
    [pytest.param(code, id=heading) for heading, code in blocks()],
)
def test_a_readme_block_runs(code: str, execd_url: str, tmp_path: Path) -> None:
    # The fixture's execd has no bearer, so any token is taken.
    env = {**os.environ, "EXECD_URL": execd_url, "EXECD_TOKEN": "unused", "PYTHONPATH": str(SOURCE)}
    done = subprocess.run(
        [sys.executable, "-c", code],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, done.stderr
