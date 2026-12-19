#!/usr/bin/env bash
# `mise run check:fast`: every cheap check CI can fail a PR on, in the order that finds a red
# soonest. Run it before every push. It does not replace CI: it is the part of `fmt` and `clippy`
# that is seconds to a few minutes locally, so a nit is found here and not 20 minutes into a run.
#
#   1. dprint check            (CI: fmt)
#   2. cargo fmt --all --check (CI: fmt)
#   3. module tables           (CI: fmt)
#   4. docs-only.py self-check (CI: changes) - skipped when only docs changed
#   5. clippy -D warnings on the crates changed against origin/main, every crate when a Cargo.toml,
#      Cargo.lock, toolchain or .cargo file changed (CI: clippy; beyond-agent also with code-mode)
#   6. ports_lint, the one lint that only greps the tree but lives in the agent's `it` test binary
#      (CI: test), when a .rs file changed
#
# Dependents of a changed crate are not clippied (a signature change that breaks one is CI's to
# find). BASE overrides the comparison point (default: merge-base with origin/main).
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

base=${BASE:-$(git merge-base HEAD origin/main)}
# Committed since base, plus staged, unstaged and untracked: what a push would carry.
# --no-renames: a rename lists its old path too, so moving a file something reads is not "docs only".
# Each git runs on its own line so a failing one stops the script (set -e) instead of being masked.
tracked=$(git diff --no-renames --name-only "$base")
untracked=$(git ls-files --others --exclude-standard)
changed=$(printf '%s\n%s\n' "$tracked" "$untracked" | sed '/^$/d' | sort -u)

step() { printf '\n== %s\n' "$*"; }

step "dprint check"
dprint check
step "cargo fmt --check"
cargo fmt --all --check
step "module tables"
python3 -I .github/scripts/check-module-tables.py

code=$(printf '%s\n' "$changed" | python3 -I .github/scripts/docs-only.py | sed 's/^code=//')
if [ "$code" = false ]; then
  echo "docs only: no clippy, no lints"
  exit 0
fi

step "clippy -D warnings"
if grep -qE '(^|/)Cargo\.toml$|^Cargo\.lock$|^\.cargo/|(^|/)rust-toolchain(\.toml)?$' <<<"$changed"; then
  args=(--workspace)
else
  pkgs=$(printf '%s\n' "$changed" | sed -n 's#^crates/\([^/]*\)/.*#\1#p' | sort -u)
  args=()
  for d in $pkgs; do
    [ -f "crates/$d/Cargo.toml" ] || continue # deleted crate
    name=$(sed -n 's/^name *= *"\(.*\)"/\1/p' "crates/$d/Cargo.toml" | head -1)
    args+=(-p "$name")
  done
fi
if [ "${#args[@]}" -gt 0 ]; then
  cargo clippy "${args[@]}" --all-targets --locked -- -D warnings
  if [[ " ${args[*]} " == *" beyond-agent "* || " ${args[*]} " == *" --workspace "* ]]; then
    cargo clippy -p beyond-agent --all-targets --features code-mode --locked -- -D warnings
  fi
else
  echo "no crate changed"
fi

if grep -q '\.rs$' <<<"$changed"; then
  step "ports_lint"
  cargo test -p beyond-agent --test it --locked -- ports_lint::
fi
echo
echo "check:fast OK"
