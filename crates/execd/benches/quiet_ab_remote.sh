# Runs ON a dedicated quiet box, in ~/tree (the candidate tree with this harness overlaid); a launcher stages the trees and prepends the QAB_* exports.
# The driver prepends `export QAB_*=...` lines. Output goes to stdout; the driver pulls it from the run log.
#
#   1. release builds of base (~/base, `git archive` of the base ref) and candidate (~/tree)
#   2. pins the client to one physical core and the servers to two others (never a shared SMT sibling)
#   3. A/A (base vs a copy of itself) then A/B (base vs candidate), `exec_compare` with EXEC_BENCH_A_PLAIN=1
#   4. quiet_ab_report.py: the budget table of both; a tarball of every result file, base64, between markers
set -euo pipefail
. "$HOME/.cargo/env"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
ROUNDS=${QAB_ROUNDS:-16} SCALE=${QAB_SCALE:-3} MEM_ROUNDS=${QAB_MEM_ROUNDS:-6}
PARTS=${QAB_PARTS:-v11,sleepers,stream,stream16,ttff,kill,mem,jobs}
OUT=$HOME/qab-out
rm -rf "$OUT" ~/base; mkdir -p "$OUT" ~/base
echo "== quiet-ab: base=$QAB_BASE_REV cand=$QAB_CAND_REV rounds=$ROUNDS scale=$SCALE parts=$PARTS"
echo "== host: $(uname -r) $(nproc) vcpus $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2) load $(cut -d' ' -f1-3 /proc/loadavg)"
tar xzf .quiet-ab/base.tgz -C ~/base

# --- builds (sequential: nothing else runs when the measurement starts)
build() { (cd "$1" && CARGO_TARGET_DIR="$2" cargo build --release -p beyond-execd --bin execd 2>&1 | tail -n 2); }
s=$(date +%s)
build ~/base ~/tgt-base
build ~/tree ~/tgt-cand
BENCH=$(cd ~/tree && CARGO_TARGET_DIR=~/tgt-cand cargo bench -p beyond-execd --bench exec_compare --no-run --message-format=json 2>/dev/null |
  jq -r 'select(.executable != null and .target.name == "exec_compare") | .executable' | tail -n 1)
[ -x "$BENCH" ] || { echo "no exec_compare binary"; exit 1; }
echo "== built in $(( $(date +%s) - s ))s"
BASE=$OUT/execd-base CAND=$OUT/execd-cand BASE2=$OUT/execd-base-copy
cp ~/tgt-base/release/execd "$BASE"; cp ~/tgt-base/release/execd "$BASE2"; cp ~/tgt-cand/release/execd "$CAND"
echo "base $(sha256sum "$BASE" | cut -c1-12) $(stat -c %s "$BASE") B; cand $(sha256sum "$CAND" | cut -c1-12) $(stat -c %s "$CAND") B"

# --- pinning: client = physical core #0 (both SMT siblings), servers = cores #1 and #2
mapfile -t CORES < <(lscpu -p=CORE,CPU | grep -v '^#' | awk -F, '{c[$1]=c[$1] (c[$1] ? "," : "") $2} END {for (k in c) print k, c[k]}' | sort -n | awk '{print $2}')
[ "${#CORES[@]}" -ge 4 ] || { echo "need 4+ physical cores, have ${#CORES[@]}"; exit 1; }
CLIENT=${CORES[0]} SERVER="${CORES[1]},${CORES[2]}"
echo "== pinning: client cpus $CLIENT, servers cpus $SERVER (spare: ${CORES[*]:3})"

run() { # name, A binary, B binary
  echo "== run $1 ($(date +%T))"
  taskset -c "$CLIENT" env EXEC_BENCH_CPUS="$SERVER" EXEC_BENCH_A="$2" EXEC_BENCH_A_PLAIN=1 EXEC_BENCH_B="$3" \
    EXEC_BENCH_ROUNDS="$ROUNDS" EXEC_BENCH_SCALE="$SCALE" EXEC_BENCH_MEM_ROUNDS="$MEM_ROUNDS" EXEC_BENCH_PARTS="$PARTS" \
    EXEC_BENCH_LABEL="$1" EXEC_BENCH_OUT="$OUT/$1.json" EXEC_BENCH_RAW=1 EXEC_BENCH_RAW_OUT="$OUT/$1-raw.json" \
    "$BENCH" >"$OUT/$1.txt" 2>"$OUT/$1.err"
  tail -n 1 "$OUT/$1.err"
}
run aa "$BASE" "$BASE2"
python3 -I ~/tree/crates/execd/benches/quiet_ab_report.py --aa "$OUT/aa.json" | tee "$OUT/aa-report.txt"
run ab "$BASE" "$CAND"
python3 -I ~/tree/crates/execd/benches/quiet_ab_report.py --aa "$OUT/aa.json" --ab "$OUT/ab.json" | tee "$OUT/report.txt"
echo "== load at end: $(cut -d' ' -f1-3 /proc/loadavg)"

rm -f "$OUT"/execd-*
echo "=====QAB-BEGIN"
tar czf - -C "$OUT" . | base64 -w 0
echo
echo "=====QAB-END"
