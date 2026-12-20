#!/usr/bin/env bash
# Lightweight planner/benchmark regression gate for CI.
#
# Runs the deterministic 10k-node planner regression test and writes a JSON
# latency/counter report (p50-ish per-query timings + execution-path counters).
# The test fails if an indexed lookup regresses to a full label scan, if
# streaming LIMIT scans visit too many nodes, or if result correctness breaks.
#
# Usage:
#   ./bench/ci_gate.sh
#   GRAPHDB_CI_BENCH_OUT=bench/results/ci-gate.json ./bench/ci_gate.sh
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"

OUT=${GRAPHDB_CI_BENCH_OUT:-bench/results/ci-gate.json}
mkdir -p "$(dirname "$OUT")"

echo "==> planner regression gate (10k labeled nodes)"
GRAPHDB_CI_BENCH_OUT="$OUT" go test -count=1 -run '^TestPlannerRegressionGate$' .

echo "==> report: $OUT"
if [ -f "$OUT" ]; then
  python3 - "$OUT" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    data = json.load(f)
for name, c in data.get("checks", {}).items():
    print(f"  {name:20s} rows={c.get('rows'):<3d} {c.get('latency_ms', 0):8.3f}ms "
          f"label_scans={c.get('label_scans_delta', 0)} visited={c.get('label_nodes_visited', 0)}")
PY
fi
