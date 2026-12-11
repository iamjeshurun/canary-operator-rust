"""M4: fixed-threshold vs evidence policy over paired replayed runs (run via scripts/m4.sh).

Releases: stable and "healthy" canary both carry background noise FAULT=errors:0.01; the "faulty"
canary has FAULT=errors:0.20. Threshold 8% 5xx. Steps 10/50/100, 10 s step interval, 120 s deadline.
Traffic: normal 8 req/s, low 2 req/s, same fixed request file and schedule for both policies.
For each (traffic, release, run i) both policies run back to back on the same Rollout (a spec
change restarts it at step 0). A run ends at a terminal phase or after CAP seconds.
Outcome per run: Promoted, RolledBack, Paused or Unfinished; requests served by the canary release.
Faults are seeded (FAULT_SEED) and keyed on X-Request-ID, which is identical within a pair.
Not covered here: overlapping releases (exercised separately by scripts/m4-smoke.sh).
"""
import json, os, subprocess, sys, time, urllib.request
from collections import defaultdict

N = int(os.environ.get("N", "20"))
CAP = int(os.environ.get("CAP", "150"))
TRAFFIC = {"normal": 8, "low": 2}
CANARY = {"healthy": "insightpulse:r002-noise", "faulty": "insightpulse:r002-bad"}


def kubectl(*a, input=None):
    return subprocess.run(["kubectl", *a], check=True, text=True, capture_output=True, input=input).stdout


def apply(policy, canary):
    doc = {"apiVersion": "canary.flagship.dev/v1alpha1", "kind": "Rollout",
           "metadata": {"name": "insightpulse", "namespace": "default"},
           "spec": {"stableImage": "insightpulse:r001-noise", "canaryImage": canary, "steps": [10, 50, 100],
                    "metrics": {"errorRate": 0.08, "p95Ms": 500}, "policy": policy, "deadlineS": 120,
                    "stepIntervalS": 10, "minRequests": 20}}
    kubectl("apply", "-f", "-", input=json.dumps(doc))


def status():
    return json.loads(kubectl("get", "rollout", "insightpulse", "-o", "json")).get("status", {})


def wait_generation():
    for _ in range(60):
        ro = json.loads(kubectl("get", "rollout", "insightpulse", "-o", "json"))
        if ro.get("status", {}).get("observedGeneration") == ro["metadata"]["generation"]:
            return
        time.sleep(0.5)
    raise TimeoutError("operator did not observe the new generation")


def canary_counts():
    """Traefik's own counters for the canary backend (requests, 5xx)."""
    pod = kubectl("get", "pod", "-n", "kube-system", "-l", "app.kubernetes.io/name=traefik",
                  "-o", "jsonpath={.items[0].metadata.name}")
    text = kubectl("get", "--raw", f"/api/v1/namespaces/kube-system/pods/{pod}:9100/proxy/metrics")
    req = err = 0
    for line in text.splitlines():
        if line.startswith("traefik_service_requests_total{") and 'service="default-insightpulse-canary-8000@kubernetescrd"' in line:
            n = int(float(line.rsplit(" ", 1)[1]))
            req += n
            err += n if 'code="5' in line else 0
    return req, err


def warm(canary):
    """Switch the canary image outside any measured run, so pod restarts never pollute a window."""
    apply("fixed", canary)
    wait_generation()
    kubectl("rollout", "status", "deploy/insightpulse-canary", "--timeout=180s")
    time.sleep(5)


def one_run(policy, canary, release_id, rate, id_prefix):
    before = canary_counts()
    load_start = os.getloadavg()[0]
    apply(policy, canary)
    wait_generation()
    out = f"/tmp/m4-load-{os.getpid()}.json"
    load = subprocess.Popen([sys.executable, "load/replay.py", "--requests", str(int(rate * (CAP + 5))),
                             "--rate", str(rate), "--id-prefix", id_prefix, "--out", out], stdout=subprocess.DEVNULL)
    start, phase = time.monotonic(), "Progressing"
    while time.monotonic() - start < CAP:
        phase = status().get("phase", "Progressing")
        if phase != "Progressing":
            break
        time.sleep(1)
    elapsed = time.monotonic() - start
    load.terminate()
    load.wait()
    st = status()
    after = canary_counts()
    exposed = after if after[0] < before[0] else (after[0] - before[0], after[1] - before[1])
    final = [d for d in st["decisions"] if d["action"] in ("rollback", "pause", "promote")]
    return {"policy": policy, "phase": phase if phase != "Progressing" else "Unfinished",
            "seconds": round(elapsed, 1), "decisions": [(d["action"], d["step"]) for d in st["decisions"]],
            "canary_requests": exposed[0], "canary_5xx": exposed[1],
            "final_reason": final[-1]["reason"] if final else None,
            "loadavg_1m": {"start": round(load_start, 2), "end": round(os.getloadavg()[0], 2)}}


def main():
    results = []
    for traffic, rate in TRAFFIC.items():
        for release, image in CANARY.items():
            warm(image)
            for i in range(N):
                for policy in ("fixed", "evidence"):
                    # Same request IDs for both policies in a pair: seeded faults hit the same requests.
                    r = one_run(policy, image, image.split(":")[1], rate, f"{traffic}-{release}-{i}")
                    r.update(traffic=traffic, release=release, run=i)
                    results.append(r)
                    print(json.dumps(r), flush=True)
    json.dump(results, open("reports/m4-runs.json", "w"), indent=1)
    table = defaultdict(lambda: defaultdict(int))
    for r in results:
        cell = table[(r["traffic"], r["release"], r["policy"])]
        cell[r["phase"]] += 1
        cell["exposed"] += r["canary_requests"]
        cell["seconds"] += r["seconds"]
    lines = ["# M4: fixed vs evidence policy (under replayed load, local k3s)", "",
             f"N = {N} paired runs per cell. Threshold 8% 5xx; background noise 1% on stable and healthy canary;",
             "faulty canary 20%. Steps 10/50/100, 10 s interval, 120 s deadline, run cap "
             f"{CAP} s. Normal 8 req/s, low 2 req/s, fixed request file.", "",
             "| traffic | canary | policy | promoted | rolled back | paused | unfinished | mean canary requests | mean seconds |", "|---|---|---|---:|---:|---:|---:|---:|---:|"]
    for (traffic, release, policy), c in sorted(table.items()):
        lines.append(f"| {traffic} | {release} | {policy} | {c['Promoted']} | {c['RolledBack']} | {c['Paused']} | {c['Unfinished']} | {c['exposed'] / N:.1f} | {c['seconds'] / N:.0f} |")
    loads = [r["loadavg_1m"]["end"] for r in results]
    lines += ["", f"Host 1-minute load average at run end: median {sorted(loads)[len(loads) // 2]:.2f}, max {max(loads):.2f}.",
              "Latency is judged relative to stable over the same window (canary slow share may exceed stable's by 5 points).",
              "", "False rollback = healthy canary rolled back. Missed fault = faulty canary promoted.",
              "Canary requests are Traefik counter deltas per run (proxy-side, header-independent).",
              "Faults are seeded and keyed on request ID, identical within each pair; Traefik routing is not.",
              "Not covered: overlapping releases in the comparison (see m4-smoke.json). Per-run data: m4-runs.json."]
    open("reports/policy.md", "w").write("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
