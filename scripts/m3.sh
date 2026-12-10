#!/usr/bin/env sh
# M3: (a) SIGKILL the operator mid-rollout; the restarted process resumes from status without
# skipping or repeating a step. (b) With 30 s of injected scrape lag (max metric age 15 s) the
# operator never acts on a faulty canary; once fresh metrics return, it rolls back.
set -eu
cd "$(dirname "$0")/.."
. scripts/common.sh
st() { kubectl get rollout insightpulse -o jsonpath="$1" 2>/dev/null; }

# (a) restart mid-rollout
start_operator reports/m3a-operator-1.log
kubectl apply -f examples/rollout-steps.yaml >/dev/null
kubectl rollout status deploy/insightpulse-canary --timeout=120s >/dev/null
wait_routes r001 r002
python3 load/replay.py --requests 2000 --rate 8 --out reports/m3a-load.json >/dev/null &
LOAD=$!
for i in $(seq 180); do [ "$(st '{.status.step}')" = "1" ] && break; sleep 1; done
kill -9 $OP
KILLED_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ)
BEFORE=$(st '{.status}')
sleep 15
AFTER=$(st '{.status}')
[ "$BEFORE" = "$AFTER" ] || { echo "status changed while the operator was down"; exit 1; }
start_operator reports/m3a-operator-2.log
for i in $(seq 300); do [ "$(st '{.status.phase}')" = "Promoted" ] && break; sleep 1; done
kill $OP 2>/dev/null || true
kubectl get rollout insightpulse -o json > reports/m3a-rollout.json
wait $LOAD || true

# (b) stale metrics
kubectl delete rollout insightpulse --wait=true >/dev/null
kubectl wait --for=delete pod -l app=insightpulse --timeout=120s >/dev/null 2>&1 || true
export METRICS_LAG_S=30; start_operator reports/m3b-operator-lagged.log; unset METRICS_LAG_S
kubectl apply -f examples/rollout-faulty.yaml >/dev/null
kubectl rollout status deploy/insightpulse-canary --timeout=120s >/dev/null
wait_routes r001 r002-faulty
python3 load/replay.py --requests 640 --rate 8 --out reports/m3b-load-lagged.json >/dev/null
kubectl get rollout insightpulse -o json > reports/m3b-rollout-lagged.json
kill $OP
start_operator reports/m3b-operator-fresh.log
python3 load/replay.py --requests 640 --rate 8 --out reports/m3b-load-fresh.json >/dev/null
kill $OP 2>/dev/null || true
kubectl get rollout insightpulse -o json > reports/m3b-rollout-fresh.json

python3 - "$KILLED_AT" <<'PY'
import json, sys
a = json.load(open("reports/m3a-rollout.json"))["status"]
acts = [(d["action"], d["step"]) for d in a["decisions"]]
lag = json.load(open("reports/m3b-rollout-lagged.json"))["status"]
fresh = json.load(open("reports/m3b-rollout-fresh.json"))["status"]
lag_log = open("reports/m3b-operator-lagged.log").read()
checks = {
    "a_promoted": a["phase"] == "Promoted" and a["canaryWeight"] == 100,
    "a_each_step_once_in_order": acts == [("set_weight", 0), ("advance", 1), ("advance", 2), ("advance", 3), ("promote", 3)],
    "a_killed_at_step1_and_resumed": any(d["action"] == "advance" and d["step"] == 2 for d in a["decisions"]),
    "b_no_action_on_stale_metrics": lag["phase"] == "Progressing" and [d["action"] for d in lag["decisions"]] == ["set_weight"],
    "b_hold_reason_logged": "stale metrics" in lag_log,
    "b_rollback_once_fresh": fresh["phase"] == "RolledBack" and fresh["canaryWeight"] == 0,
}
rb = next((d for d in fresh["decisions"] if d["action"] == "rollback"), None)
report = {"checks": checks, "passed": all(checks.values()), "killed_at": sys.argv[1],
          "restart_decisions": a["decisions"], "lagged_status": lag, "fresh_rollback": rb,
          "lagged_load": json.load(open("reports/m3b-load-lagged.json"))["by_release_status"],
          "note": "under replayed load on local k3s; operator runs as a host process (SIGKILL), not an in-cluster pod"}
json.dump(report, open("reports/m3.json", "w"), indent=2, sort_keys=True)
print(json.dumps({"passed": report["passed"], "checks": checks, "actions": acts,
                  "lagged_canary_responses": report["lagged_load"]}, indent=2))
sys.exit(0 if report["passed"] else 1)
PY
