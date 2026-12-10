# Sourced by mN.sh: cluster, CRD, a fresh operator process, and a converged route for a rollout file.
export KUBECONFIG="$PWD/.kube/config"
scripts/cluster.sh up
cargo build -q --release
./target/release/canary-operator crd > deploy/crd.json
kubectl apply -f deploy/crd.json >/dev/null
kubectl wait --for=condition=Established crd/rollouts.canary.flagship.dev --timeout=60s >/dev/null
kubectl delete rollout insightpulse --ignore-not-found --wait=true >/dev/null
kubectl wait --for=delete pod -l app=insightpulse --timeout=120s >/dev/null 2>&1 || true

start_operator() { # $1: log file
  RUST_LOG=info ./target/release/canary-operator > "$1" 2>&1 &
  OP=$!
  trap 'kill $OP 2>/dev/null || true' EXIT
}

wait_routes() { # $1 $2: release ids that must both answer through the ingress
  python3 - "$1" "$2" <<'PY'
import json, sys, time, urllib.request
want = set(sys.argv[1:])
deadline = time.monotonic() + 180
while time.monotonic() < deadline:
    seen = set()
    for _ in range(100):
        try:
            with urllib.request.urlopen("http://127.0.0.1:8088/release/current", timeout=5) as r:
                seen.add(json.load(r)["release_id"])
        except OSError:
            pass
    if want <= seen:
        sys.exit(0)
    time.sleep(1)
sys.exit("ingress never routed to " + ", ".join(sorted(want)))
PY
}
