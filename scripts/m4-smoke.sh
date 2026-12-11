#!/usr/bin/env sh
# Short cluster checks for the M4 pieces (not the policy comparison): p95 rollback, ownership
# fencing between two Rollouts on one target, and seeded-fault pairing. Writes reports/m4-smoke.json.
set -eu
cd "$(dirname "$0")/.."
. scripts/common.sh
docker tag insightpulse:r001 insightpulse:r002
for spec in "r002-slow FAULT=latency:600" "r002-seeded FAULT=errors:0.2 FAULT_SEED=7"; do
  set -- $spec; tag=$1; shift
  { echo "FROM insightpulse:r001"; for kv in "$@"; do echo "ENV $kv"; done; } | docker build -q -t "insightpulse:$tag" - >/dev/null
done
docker save insightpulse:r001 insightpulse:r002 insightpulse:r002-slow | docker exec -i canary-k3s ctr -n k8s.io images import - >/dev/null
start_operator reports/m4-smoke-operator.log
python3 scripts/m4_smoke.py
