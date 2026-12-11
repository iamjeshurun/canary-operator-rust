import json, subprocess, sys, time, urllib.request

def k(*a, input=None):
    return subprocess.run(["kubectl", *a], check=True, text=True, capture_output=True, input=input).stdout

def rollout(name, canary, **spec):
    body = {"stableImage": "insightpulse:r001", "canaryImage": canary, "steps": [10, 50, 100],
            "metrics": {"errorRate": 0.08, "p95Ms": 300}, "policy": "fixed", "deadlineS": 600,
            "stepIntervalS": 30, "minRequests": 20, **spec}
    k("apply", "-f", "-", input=json.dumps({"apiVersion": "canary.flagship.dev/v1alpha1", "kind": "Rollout",
      "metadata": {"name": name, "namespace": "default"}, "spec": body}))

def st(name):
    return json.loads(k("get", "rollout", name, "-o", "json")).get("status", {})

def until(pred, seconds):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if pred():
            return True
        time.sleep(1)
    return False

def replay(n, rate, prefix, url="http://127.0.0.1:8088", timeline=False, out="/tmp/m4s.json"):
    args = [sys.executable, "load/replay.py", "--url", url, "--requests", str(n), "--rate", str(rate),
            "--id-prefix", prefix, "--out", out] + (["--timeline"] if timeline else [])
    return subprocess.Popen(args, stdout=subprocess.DEVNULL)

def deployed(track="canary"):
    """Wait for the operator to create the Deployment, then for it to be available."""
    until(lambda: subprocess.run(["kubectl", "get", f"deploy/insightpulse-{track}"], capture_output=True).returncode == 0, 60)
    k("rollout", "status", f"deploy/insightpulse-{track}", "--timeout=180s")

def wait_routes(want, seconds=180):
    """Both releases must answer through the ingress before load starts."""
    def seen_all():
        seen = set()
        for _ in range(100):
            try:
                with urllib.request.urlopen("http://127.0.0.1:8088/release/current", timeout=5) as r:
                    seen.add(json.load(r)["release_id"])
            except OSError:
                pass
        return want <= seen
    if not until(seen_all, seconds):
        raise SystemExit(f"ingress never routed to {sorted(want)}")

def clean():
    k("delete", "rollout", "--all", "--wait=true")
    subprocess.run(["kubectl", "wait", "--for=delete", "pod", "-l", "app=insightpulse", "--timeout=120s"], capture_output=True)

report, checks = {}, {}

# (a) p95: canary adds 600 ms to analyses; limit p95 300 ms (Traefik bucket 0.3 s).
clean()
rollout("insightpulse", "insightpulse:r002-slow")
deployed()
wait_routes({"r001", "r002-slow"})
load = replay(1200, 8, "lat")
until(lambda: st("insightpulse").get("phase") != "Progressing", 150)
load.terminate(); load.wait()
a = st("insightpulse")
rb = next((d for d in a["decisions"] if d["action"] == "rollback"), None)
checks["latency_rollback"] = a["phase"] == "RolledBack" and rb is not None and rb["evidence"]["window"]["slow"] > 0
report["latency"] = {"phase": a["phase"], "rollback": rb}

# (b) fencing: A owns target "insightpulse"; B targets it too and must wait until A finishes.
clean()
rollout("insightpulse", "insightpulse:r002", stepIntervalS=5, minRequests=5)
until(lambda: st("insightpulse").get("phase") == "Progressing", 30)
rollout("insightpulse-b", "insightpulse:r002", target="insightpulse", stepIntervalS=3600)
blocked = until(lambda: st("insightpulse-b").get("phase") == "Blocked", 30)
load = replay(2000, 8, "fence")
a_done = until(lambda: st("insightpulse").get("phase") in ("Promoted", "RolledBack"), 200)
b_took = until(lambda: st("insightpulse-b").get("phase") == "Progressing", 60)
time.sleep(70)  # A's next reconcile (60 s) must not touch the target
ts = json.loads(k("get", "traefikservices.traefik.io", "insightpulse", "-o", "json"))
load.terminate(); load.wait()
owner = ts["metadata"]["annotations"].get("canary.flagship.dev/owner", "")
fenced_log = "fenced out of target" in open("reports/m4-smoke-operator.log").read()
b = st("insightpulse-b")
checks["fence_blocks_second_owner"] = blocked
checks["fence_hands_over_after_owner_finishes"] = a_done and b_took and owner.startswith("insightpulse-b/")
checks["finished_owner_fenced_out"] = fenced_log and b["phase"] == "Progressing"
report["fencing"] = {"a": st("insightpulse")["decisions"], "b": b["decisions"], "owner_annotation": owner,
                     "weights": {s["name"]: s["weight"] for s in ts["spec"]["weighted"]["services"]}}

# (c) seeded pairing, against one container outside the cluster: same IDs -> same failures.
clean()
cid = subprocess.check_output(["docker", "run", "-d", "-p", "127.0.0.1::8000", "-e", "INSIGHTPULSE_RATE_LIMIT_PER_MINUTE=0",
                               "insightpulse:r002-seeded"], text=True).strip()
try:
    url = "http://" + subprocess.check_output(["docker", "port", cid, "8000"], text=True).splitlines()[0]
    until(lambda: subprocess.run(["curl", "-sf", url + "/ready"], capture_output=True).returncode == 0, 60)
    runs = []
    for prefix, out in (("pair", "/tmp/m4s-1.json"), ("pair", "/tmp/m4s-2.json"), ("other", "/tmp/m4s-3.json")):
        replay(300, 20, prefix, url=url, timeline=True, out=out).wait()
        runs.append([s for _, _, s in json.load(open(out))["timeline"]])
finally:
    subprocess.run(["docker", "rm", "-f", cid], capture_output=True)
fails = [sum(1 for s in r if s == 500) for r in runs]
checks["seeded_same_ids_same_failures"] = runs[0] == runs[1]
checks["seeded_other_ids_differ"] = runs[0] != runs[2]
report["seeded"] = {"failures_per_run": fails, "requests": 300}

report.update(checks=checks, passed=all(checks.values()),
              note="smoke checks on local k3s under replayed load; not the N=20 policy comparison")
json.dump(report, open("reports/m4-smoke.json", "w"), indent=2, sort_keys=True)
print(json.dumps({"passed": report["passed"], "checks": checks, "seeded_failures": fails,
                  "latency_rollback_reason": rb and rb["reason"], "owner": owner}, indent=2))
sys.exit(0 if report["passed"] else 1)
