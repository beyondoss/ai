"""Every Python block of README.md runs against a real execd."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from beyond_execd import _api
from beyond_execd._sync.transport import Transport
from typecheck.readme import PENDING, PREAMBLE, blocks

SOURCE = Path(__file__).resolve().parents[1] / "src"


@pytest.fixture(scope="module")
def web_job(execd_url: str) -> None:
    """The job named ``web`` the log examples read."""
    script = """echo '{"level":"warn","ms":5}'; echo '{"level":"info","ms":7}'"""
    body = _api.JobStartRequest(id="readme-web", name="web", command="sh", args=["-c", script])
    transport = Transport(execd_url)
    transport.send(_api.start_job(body, scope="default"))
    transport.close()


@pytest.mark.parametrize(
    "code",
    [
        pytest.param(
            code,
            id=heading,
            marks=pytest.mark.xfail(strict=True, reason="not written yet")
            if heading in PENDING
            else (),
        )
        for heading, code in blocks()
    ],
)
def test_a_readme_block_runs(code: str, execd_url: str, web_job: None, tmp_path: Path) -> None:
    (tmp_path / "project").mkdir()
    (tmp_path / "project" / "a.txt").write_text("a\n")
    env = {**os.environ, "EXECD_URL": execd_url, "PYTHONPATH": str(SOURCE)}
    done = subprocess.run(
        [sys.executable, "-c", PREAMBLE + code],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, done.stderr
