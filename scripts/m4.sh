#!/usr/bin/env sh
# M4 driver: images with background noise / a fault, then scripts/m4.py. N=20 takes several hours.
set -eu
cd "$(dirname "$0")/.."
. scripts/common.sh
for spec in "r001-noise errors:0.01" "r002-noise errors:0.01" "r002-bad errors:0.20"; do
  set -- $spec
  printf 'FROM insightpulse:r001\nENV FAULT=%s\nENV FAULT_SEED=7\n' "$2" | docker build -q -t "insightpulse:$1" - >/dev/null
  docker save "insightpulse:$1" | docker exec -i canary-k3s ctr -n k8s.io images import - >/dev/null
done
start_operator reports/m4-operator.log
python3 scripts/m4.py
