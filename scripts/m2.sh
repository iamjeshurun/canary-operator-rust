#!/usr/bin/env sh
# M2: a canary returning 5xx on ~20% of analyses is rolled back under replayed load.
set -eu
cd "$(dirname "$0")/.."
. scripts/common.sh
printf 'FROM insightpulse:r001\nENV FAULT=errors:0.2\n' | docker build -q -t insightpulse:r002-faulty - >/dev/null
docker save insightpulse:r002-faulty | docker exec -i canary-k3s ctr -n k8s.io images import - >/dev/null
start_operator reports/m2-operator.log
kubectl apply -f examples/rollout-faulty.yaml >/dev/null
kubectl rollout status deploy/insightpulse-stable --timeout=120s >/dev/null
kubectl rollout status deploy/insightpulse-canary --timeout=120s >/dev/null
wait_routes r001 r002-faulty
python3 load/replay.py --requests "${REQUESTS:-1200}" --rate "${RATE:-8}" --timeline --out reports/m2-load.json >/dev/null
python3 - <<'PY'
import json, subprocess, sys
from datetime import datetime
k = lambda *a: json.loads(subprocess.check_output(["kubectl", *a, "-o", "json"]))
ro = k("get", "rollout", "insightpulse")
ts = k("get", "traefikservices.traefik.io", "insightpulse")
load = json.load(open("reports/m2-load.json"))
weights = {s["name"]: s["weight"] for s in ts["spec"]["weighted"]["services"]}
st = ro["status"]
ts_of = lambda d: datetime.fromisoformat(d["at"]).timestamp()
start = next(d for d in st["decisions"] if d["action"] == "set_weight")
rb = next((d for d in st["decisions"] if d["action"] == "rollback"), None)
bad = "r002-faulty"
tl = load.pop("timeline")
first_bad = min((t for t, r, _ in tl if r == bad), default=None)
exposed = [x for x in tl if x[1] == bad]
after = [x for x in exposed if rb and x[0] > ts_of(rb) + 5]   # 5 s for Traefik to apply new weights
checks = {
    "rolled_back": st["phase"] == "RolledBack" and st["canaryWeight"] == 0,
    "traefik_canary_weight_0": weights.get("insightpulse-canary") == 0,
    "no_canary_traffic_5s_after_rollback": rb is not None and not after,
    "all_requests_attributed": load["by_release"].get("unknown", 0) + load["by_release"].get("error", 0) == 0,
}
report = {
    "rollout_status": st, "traefik_weights": weights, "load": load, "checks": checks, "passed": all(checks.values()),
    "rollback_decision": rb,
    "seconds_rollout_start_to_rollback": round(ts_of(rb) - ts_of(start), 1) if rb else None,
    "seconds_first_bad_response_to_rollback": round(ts_of(rb) - first_bad, 1) if rb and first_bad else None,
    "requests_exposed_to_bad_release": len(exposed),
    "errors_served_by_bad_release": sum(1 for x in exposed if x[2] >= 500),
    "exposed_after_rollback_plus_5s": len(after),
    "note": "under replayed load on local k3s; canary = same image with FAULT=errors:0.2",
}
json.dump(report, open("reports/m2.json", "w"), indent=2, sort_keys=True)
print(json.dumps({k: report[k] for k in ("passed", "checks", "seconds_rollout_start_to_rollback",
      "seconds_first_bad_response_to_rollback", "requests_exposed_to_bad_release", "errors_served_by_bad_release")}, indent=2))
print(json.dumps(rb, indent=2))
sys.exit(0 if report["passed"] else 1)
PY
