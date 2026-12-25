#!/bin/sh
# src/beyond_execd/_api.py from execd's openapi.json. `--check`: fail, with the difference, when it is not current.
set -eu
cd "$(dirname "$0")/../execd"
bin=${PY_BIN:-.venv/bin}
out=src/beyond_execd/_api.py
new=$(mktemp)
trap 'rm -f "$new" "$new.py"' EXIT
"$bin/python" ../tools/wiregen ../../../crates/execd/src/rest/openapi.json >"$new.py"
"$bin/ruff" format --config pyproject.toml --stdin-filename "$out" - <"$new.py" >"$new"
if [ "${1:-}" = --check ]; then
  diff -u "$out" "$new" || {
    echo "$out is not what openapi.json gives: run \`mise run gen:py\`" >&2
    exit 1
  }
else
  cp "$new" "$out"
fi
