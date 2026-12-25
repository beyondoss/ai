"""``python typecheck/run.py``: pyright and mypy over ``wrong.py``. Each must report an error on every
line marked ``# wrong`` and on no other."""

from __future__ import annotations

import subprocess
import sys
import tempfile
from pathlib import Path

import msgspec
from readme import PENDING, PREAMBLE, blocks

HERE = Path(__file__).resolve().parent


class _Position(msgspec.Struct):
    line: int


class _Range(msgspec.Struct):
    start: _Position


class _Diagnostic(msgspec.Struct):
    file: str
    severity: str
    range: _Range


class _Pyright(msgspec.Struct):
    generalDiagnostics: list[_Diagnostic]


class _Mypy(msgspec.Struct):
    file: str
    line: int
    severity: str


def _run(*command: str) -> str:
    done = subprocess.run(command, capture_output=True, text=True, cwd=HERE.parent)
    if done.returncode not in (0, 1):
        raise SystemExit(f"{command[2]} failed: {done.stdout}{done.stderr}")
    return done.stdout


def _pyright(target: Path) -> set[int]:
    out = _run(
        sys.executable, "-m", "pyright", "--outputjson", "--pythonpath", sys.executable, str(target)
    )
    found = msgspec.json.decode(out, type=_Pyright).generalDiagnostics
    return {d.range.start.line + 1 for d in found if d.severity == "error"}


def _mypy(target: Path) -> set[int]:
    out = _run(sys.executable, "-m", "mypy", "--output=json", str(target))
    found = [
        msgspec.json.decode(line, type=_Mypy) for line in out.splitlines() if line.startswith("{")
    ]
    return {d.line for d in found if d.severity == "error" and d.file.endswith(target.name)}


def main() -> None:
    target = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else HERE / "wrong.py"
    wrong = {
        n for n, line in enumerate(target.read_text().splitlines(), 1) if line.endswith("# wrong")
    }
    failed = False
    for name, check in (("pyright", _pyright), ("mypy", _mypy)):
        errors = check(target)
        for line in sorted(wrong - errors):
            print(f"{name}: {target.name}:{line} type-checks and must not")
        for line in sorted(errors - wrong):
            print(f"{name}: {target.name}:{line} is refused and is right")
        failed |= errors != wrong
        print(f"{name}: {len(wrong & errors)} of {len(wrong)} wrong programs refused")
    failed |= _readme()
    raise SystemExit(1 if failed else 0)


def _readme() -> bool:
    """Every README block type-checks; a pending one does not yet."""
    failed = False
    with tempfile.TemporaryDirectory(prefix="readme_", dir=HERE) as made:
        for number, (heading, code) in enumerate(blocks()):
            target = Path(made) / f"block_{number}.py"
            target.write_text(PREAMBLE + code)
            for name, check in (("pyright", _pyright), ("mypy", _mypy)):
                errors = check(target)
                if bool(errors) != (heading in PENDING):
                    failed = True
                    said = "is pending and type-checks" if heading in PENDING else "does not check"
                    lines = sorted(line - PREAMBLE.count("\n") for line in errors)
                    print(f"{name}: README, {heading!r} {said} {lines}")
    print(f"README: {len(blocks())} blocks, {len(PENDING)} pending")
    return failed


main()
