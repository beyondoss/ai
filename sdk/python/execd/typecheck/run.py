"""``python typecheck/run.py``: pyright and mypy over ``wrong.py``.

Each must report an error on every line marked ``# wrong`` and on no other. On a line marked
``# wrong: name`` the message must say ``name``.
"""

from __future__ import annotations

import re
import subprocess
import sys
import tempfile
from collections.abc import Iterable
from pathlib import Path

import msgspec
from readme import PREAMBLE, blocks

HERE = Path(__file__).resolve().parent
_MARK = re.compile(r"# wrong(?:: (?P<name>\w+))?$")


class _Position(msgspec.Struct):
    line: int


class _Range(msgspec.Struct):
    start: _Position


class _Diagnostic(msgspec.Struct):
    file: str
    severity: str
    range: _Range
    message: str


class _Pyright(msgspec.Struct):
    diagnostics: list[_Diagnostic] = msgspec.field(name="generalDiagnostics")


class _Mypy(msgspec.Struct):
    file: str
    line: int
    severity: str
    message: str


def _run(*command: str) -> str:
    done = subprocess.run(command, capture_output=True, text=True, cwd=HERE.parent)
    if done.returncode not in (0, 1):
        raise SystemExit(f"{command[2]} failed: {done.stdout}{done.stderr}")
    return done.stdout


def _pyright(target: Path) -> dict[int, str]:
    out = _run(
        sys.executable, "-m", "pyright", "--outputjson", "--pythonpath", sys.executable, str(target)
    )
    found = msgspec.json.decode(out, type=_Pyright).diagnostics
    return _by_line((d.range.start.line + 1, d.message) for d in found if d.severity == "error")


def _mypy(target: Path) -> dict[int, str]:
    out = _run(sys.executable, "-m", "mypy", "--output=json", str(target))
    found = [
        msgspec.json.decode(line, type=_Mypy) for line in out.splitlines() if line.startswith("{")
    ]
    return _by_line(
        (d.line, d.message) for d in found if d.severity == "error" and d.file.endswith(target.name)
    )


def _by_line(said: Iterable[tuple[int, str]]) -> dict[int, str]:
    lines: dict[int, str] = {}
    for line, message in said:
        lines[line] = f"{lines.get(line, '')}\n{message}"
    return lines


def main() -> None:
    target = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else HERE / "wrong.py"
    marks = (_MARK.search(line) for line in target.read_text().splitlines())
    wrong = {n: mark["name"] for n, mark in enumerate(marks, 1) if mark}
    failed = False
    for name, check in (("pyright", _pyright), ("mypy", _mypy)):
        errors = check(target)
        refused = wrong.keys() & errors.keys()
        for line in sorted(wrong.keys() - errors.keys()):
            print(f"{name}: {target.name}:{line} type-checks and must not")
        for line in sorted(errors.keys() - wrong.keys()):
            print(f"{name}: {target.name}:{line} is refused and is right")
        unnamed = [n for n in sorted(refused) if wrong[n] and f'"{wrong[n]}"' not in errors[n]]
        for line in unnamed:
            print(f"{name}: {target.name}:{line} does not name {wrong[line]!r}: {errors[line]}")
        failed |= errors.keys() != wrong.keys() or bool(unnamed)
        print(f"{name}: {len(refused)} of {len(wrong)} wrong programs refused")
    failed |= _readme()
    raise SystemExit(1 if failed else 0)


def _readme() -> bool:
    """Every README block type-checks."""
    failed = False
    with tempfile.TemporaryDirectory(prefix="readme_", dir=HERE) as made:
        for number, (heading, code) in enumerate(blocks()):
            target = Path(made) / f"block_{number}.py"
            target.write_text(PREAMBLE + code)
            for name, check in (("pyright", _pyright), ("mypy", _mypy)):
                errors = check(target)
                if errors:
                    failed = True
                    lines = sorted(line - PREAMBLE.count("\n") for line in errors)
                    print(f"{name}: README, {heading!r} does not check: {lines}")
    print(f"README: {len(blocks())} blocks")
    return failed


main()
