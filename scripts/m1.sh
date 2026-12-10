#!/usr/bin/env sh
# M1: the operator reconciles a Rollout to its first step (5%) and replayed load shows the split.
set -eu
cd "$(dirname "$0")/.."
N=${REQUESTS:-1000}
. scripts/common.sh
start_operator reports/m1-operator.log
kubectl apply -f examples/rollout.yaml >/dev/null
for i in $(seq 60); do
  [ "$(kubectl get rollout insightpulse -o jsonpath='{.status.canaryWeight}' 2>/dev/null)" = "5" ] && break; sleep 1
done
kubectl rollout status deploy/insightpulse-stable --timeout=120s >/dev/null
kubectl rollout status deploy/insightpulse-canary --timeout=120s >/dev/null
wait_routes r001 r002
python3 load/replay.py --requests "$N" --rate "${RATE:-8}" --out reports/m1-load.json >/dev/null
python3 - "$N" <<'PY'
import json, subprocess, sys
n = int(sys.argv[1])
k = lambda *a: json.loads(subprocess.check_output(["kubectl", *a, "-o", "json"]))
ro = k("get", "rollout", "insightpulse")
ts = k("get", "traefikservices.traefik.io", "insightpulse")
load = json.load(open("reports/m1-load.json"))
weights = {s["name"]: s["weight"] for s in ts["spec"]["weighted"]["services"]}
canary, stable = load["by_release"].get("r002", 0), load["by_release"].get("r001", 0)
checks = {
    "status_step0_weight5": ro["status"]["step"] == 0 and ro["status"]["canaryWeight"] == 5 and ro["status"]["phase"] == "Progressing",
    "traefik_weights_95_5": weights == {"insightpulse-stable": 95, "insightpulse-canary": 5},
    "all_requests_attributed": canary + stable == n,
    "canary_share_near_5pct": abs(canary / n - 0.05) <= 0.02,
}
report = {"rollout_status": ro["status"], "traefik_weights": weights, "load": load, "checks": checks,
          "passed": all(checks.values()), "note": "under replayed load on local k3s; same image for both releases"}
json.dump(report, open("reports/m1.json", "w"), indent=2, sort_keys=True)
print(json.dumps({"passed": report["passed"], "checks": checks, "by_release": load["by_release"], "weights": weights}, indent=2))
sys.exit(0 if report["passed"] else 1)
PY
