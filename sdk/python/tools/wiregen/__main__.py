"""``python wiregen SPEC > module.py``: the Python types and operations of an OpenAPI 3.0 file.

Unions that nothing tells apart are named on stderr: each needs a hand-written reader beside the module.
"""

from __future__ import annotations

import sys
from pathlib import Path

from render import generate
from spec import load


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("usage: wiregen SPEC.json")
    spec = Path(sys.argv[1])
    module, _, untagged = generate(load(spec.read_bytes()), spec.name)
    for union in untagged:
        print(
            f"wiregen: nothing tells the members of {union} apart: read it by hand", file=sys.stderr
        )
    sys.stdout.write(module)


main()
