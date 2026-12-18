#!/usr/bin/env bash
# One-command quiet-box A/B of execd's RPC path: base ref vs candidate ref, on a dedicated AWS spot instance.
#
#   crates/execd/benches/quiet_ab.sh [--cand REF] [--base REF] [--name LABEL] [--rounds N] [--scale N] [--type T] [--out DIR]
#
#   --cand   candidate ref (default execd-openapi)         --base   baseline ref (default main, the branch point 5945ede8)
#   --name   run label, [a-z0-9-] (default quiet)          --rounds / --scale   exec_compare rounds and request-count multiplier (16 / 3)
#   --type   instance type (default c8i.4xlarge)           --out    results dir (default ~/.cache/tmp/execd-rest/bench/quiet-<name>)
#
# What it does: stages the candidate's tree (with THIS checkout's exec_compare.rs, quiet_ab_remote.sh and quiet_ab_report.py overlaid, so
# the same client measures both sides) plus a `git archive` of the base, launches ONE dedicated spot instance through
# ~/.cache/tmp/model-run-aws-fresh.sh (never the builder pool), builds both release binaries there, runs A/A (base vs a copy of base),
# then A/B (base vs candidate) with the client and the servers pinned to different physical cores, and brings the results back.
# Output: DIR/{aa,ab}.json (summaries), {aa,ab}-raw.json (every sample), {aa,ab}.txt/.err, report.txt (budget tables + verdicts), run.log.
# Instance: c8i.4xlarge = 16 vCPU / 8 physical cores, compute-optimized, not burstable: the client takes core 0, the servers cores 1-2,
# five cores stay idle for the kernel and ssh, so the bench is the limit and not the box. Teardown is verified by the launcher
# (the last lines of run.log) and re-checked here with `aws ec2 describe-instances`.
# Budgets (PLAN.md): p50 +5%, p95/p99 +10%, throughput -5%, idle RSS/PSS max(2 MiB, 10%). Read the A/B only if the A/A verdict is QUIET.
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
REPO=$(git -C "$HERE" rev-parse --show-toplevel)
CAND=execd-openapi BASE=main NAME=quiet ROUNDS=16 SCALE=3 TYPE=c8i.4xlarge OUT=""
while [ $# -gt 0 ]; do
  case "$1" in
    --cand) CAND=$2; shift 2 ;; --base) BASE=$2; shift 2 ;; --name) NAME=$2; shift 2 ;;
    --rounds) ROUNDS=$2; shift 2 ;; --scale) SCALE=$2; shift 2 ;; --type) TYPE=$2; shift 2 ;; --out) OUT=$2; shift 2 ;;
    -h | --help) sed -n '2,19p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown arg: $1" >&2; exit 2 ;;
  esac
done
[[ $NAME =~ ^[a-z0-9][a-z0-9-]*$ ]] || { echo "--name must match ^[a-z0-9][a-z0-9-]*\$" >&2; exit 2; }
OUT=${OUT:-$HOME/.cache/tmp/execd-rest/bench/quiet-$NAME}
CSHA=$(git -C "$REPO" rev-parse --verify "$CAND^{commit}") BSHA=$(git -C "$REPO" rev-parse --verify "$BASE^{commit}")
RUN=qab-$NAME
STAGE=$HOME/.cache/wt/$RUN
SCR=$(mktemp -d "$HOME/.cache/tmp/$RUN.XXXXXX")
cleanup() { git -C "$REPO" worktree remove --force "$STAGE" >/dev/null 2>&1 || true; rm -rf "$SCR"; }
trap cleanup EXIT
mkdir -p "$OUT"
echo "== base $BASE ${BSHA:0:8}  cand $CAND ${CSHA:0:8}  -> $OUT" >&2

# stage: candidate tree + overlay + base archive
git -C "$REPO" worktree remove --force "$STAGE" >/dev/null 2>&1 || true
git -C "$REPO" worktree add --detach "$STAGE" "$CSHA" >/dev/null
B=crates/execd/benches
for f in exec_compare.rs quiet_ab.sh quiet_ab_remote.sh quiet_ab_report.py; do cp "$HERE/$f" "$STAGE/$B/$f"; done
mkdir -p "$STAGE/.quiet-ab"
git -C "$REPO" archive "$BSHA" | gzip -1 >"$STAGE/.quiet-ab/base.tgz"

# the remote script: the knobs, then the body
{
  echo "export QAB_ROUNDS=$ROUNDS QAB_SCALE=$SCALE QAB_BASE_REV=${BSHA:0:8} QAB_CAND_REV=${CSHA:0:8}"
  cat "$HERE/quiet_ab_remote.sh"
} >"$SCR/remote.sh"

# model-run-aws-fresh.sh runs `cargo test` per variant; a copy with the pool launcher's MR_SCRIPT hook runs our script instead.
FRESH=$HOME/.cache/tmp/model-run-aws-fresh.sh
cp "$FRESH" "$SCR/fresh.sh"; chmod u+w "$SCR/fresh.sh"
python3 -I - "$SCR/fresh.sh" <<'PY'
import sys
p = sys.argv[1]
s = open(p).read()
hook = '''    if [ -n "${MR_SCRIPT:-}" ]; then
      echo "( export X_=1 $envs; s=\\$(date +%s); bash ~/mr-script.sh >~/logs/v$i.log 2>&1; rc=\\$?; echo \\"\\$rc \\$((\\$(date +%s)-s))\\" >~/logs/v$i.rc )"
      continue
    fi
'''
anchor = '    echo "( export X_=1 $envs; s=\\$(date +%s); cargo test$qa $fl --no-run'
assert s.count(anchor) == 1
s = s.replace(anchor, hook + anchor)
scp = 'scp -q "${SSHO[@]}" "$WORK/tree.tgz" "$WORK/remote-setup.sh" "$WORK/remote-run.sh" "ubuntu@$IP:" || exit 1\n'
assert s.count(scp) == 1
s = s.replace(scp, scp + '[ -z "${MR_SCRIPT:-}" ] || scp -q "${SSHO[@]}" "$MR_SCRIPT" "ubuntu@$IP:mr-script.sh" || exit 1\n')
open(p, "w").write(s)
PY
chmod +x "$SCR/fresh.sh"

set +e
MR_LAUNCH_TREE=/home/jared/beyond MR_SCRIPT="$SCR/remote.sh" MR_WAIT_MIN=${MR_WAIT_MIN:-240} \
  bash "$SCR/fresh.sh" --worktree "$STAGE" --name "$RUN" --type "$TYPE" --ttl-min 300 -- unused 2>&1 | tee "$OUT/run.log"
rc=${PIPESTATUS[0]}
set -e
LOGS=$HOME/.cache/$RUN/aws-logs
cp "$LOGS"/v0.log "$OUT/remote.log" 2>/dev/null || true
if grep -q '^=====QAB-BEGIN' "$OUT/remote.log" 2>/dev/null; then
  sed -n '/^=====QAB-BEGIN/,/^=====QAB-END/p' "$OUT/remote.log" | sed '1d;$d' | base64 -d | tar xz -C "$OUT"
  sed '/^=====QAB-BEGIN/,$d' "$OUT/remote.log" >"$OUT/remote-stdout.txt"
  cat "$OUT/report.txt"
else
  echo "no results came back (rc=$rc); see $OUT/remote.log and $LOGS" >&2
  rc=1
fi
if [ -s "$LOGS/builder.txt" ]; then
  iid=$(awk '{print $2}' "$LOGS/builder.txt")
  echo "teardown re-check: $iid $(aws ec2 describe-instances --region us-west-2 --instance-ids "$iid" --query 'Reservations[0].Instances[0].State.Name' --output text 2>&1)"
fi
exit "$rc"
