#!/usr/bin/env bash
# The table of what people come to logs for (benches/logs_jtbd.mjs), built and run: one command.
#   crates/execd/benches/logs_jtbd.sh [logs_jtbd.mjs's options, e.g. --cpus 1 --shapes web]
# Needs Linux, cargo, musl-gcc, node 22 (fetched if missing), python3; `--cpus 1` needs passwordless sudo for its cgroup.
# INSIGHT_BIN=<path> times h and i on a second build (one with those routes) where this one has none.
set -euo pipefail
cd "$(dirname "$0")/../../.."
if ! command -v node >/dev/null; then
  d=$(mktemp -d)
  f=$(curl -fsSL https://nodejs.org/dist/latest-v22.x/SHASUMS256.txt | awk '/linux-x64.tar.xz/{print $2}')
  curl -fsSL "https://nodejs.org/dist/latest-v22.x/$f" | tar -xJf - -C "$d" --strip-components=1
  export PATH="$d/bin:$PATH"
fi
# The artifact that ships: a static, non-PIE musl release build (ARCHITECTURE.md "Memory").
t=x86_64-unknown-linux-musl
rustup target add "$t"
CC_x86_64_unknown_linux_musl=musl-gcc CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=musl-gcc \
  RUSTFLAGS="-C relocation-model=static" cargo build --locked --release -q --target "$t" -p beyond-execd --bin execd
bin=${CARGO_TARGET_DIR:-target}/$t/release/execd
(cd sdk/ts/sandbox && npm install --silent --no-audit --no-fund --no-package-lock && npm run --silent build >/dev/null)
exec node crates/execd/benches/logs_jtbd.mjs --bin "$bin" ${INSIGHT_BIN:+--insight-bin "$INSIGHT_BIN"} "$@"
