# canary-operator-rust

A Kubernetes operator in Rust (kube-rs) that shifts traffic to a new release of the [InsightPulse](https://github.com/iamjeshurun/InsightPulse) API in steps, watches the canary's error rate and latency from Traefik's metrics, and rolls it back on regression. It runs on k3s with Traefik weighted routing. All rollout state lives in the `Rollout` resource's status, so the operator can be killed at any point and resume.

## The decision

**Roll back on evidence, not on a fixed threshold.** The evidence policy computes a 95% Wilson interval on the canary's 5xx rate. It rolls back only when the whole interval is above the threshold and advances only when the whole interval is below it. Otherwise it keeps collecting until a deadline, then pauses with canary traffic at 0.

- **Rejected alternative:** a fixed threshold (roll back once the windowed error rate exceeds 5% after 20 requests).
- **Why:** at low traffic, a few unlucky requests can push a healthy release over a fixed threshold.
- **Cost:** the evidence policy is slower to decide, so more requests can reach a bad release before it acts. The deadline caps that.
- **Status:** the policy comparison has only a smoke run (N=1 per cell). It is not yet evidence either way; see "Not done yet".

## Results (local k3s, one replica per release, under replayed load)

- **Rollback on regression (M2):** a canary returning 5xx on 20% of requests was rolled back 45.5 s after the rollout started and about 36 s after its first bad response, in two consecutive runs. 15 replayed requests reached the bad release (4 of them failed), and none reached it in the 5 s after rollback.
- **Restart safety (M3):** the operator was SIGKILLed mid-rollout. The restarted process resumed from status and the decision log was exactly `set_weight(0), advance(1), advance(2), advance(3), promote(3)`, with no step skipped or repeated.
- **Stale metrics (M3):** with 30 s of injected metrics lag, the operator refused to act on stale samples (11 holds). That held a faulty canary in place for 80 s, exposing 32 requests. It rolled back once fresh data arrived. This trade-off is deliberate and recorded.
- **Ownership fencing and latency rollback (M4 smoke):** a second Rollout on the same routes went Blocked until the first finished, and the first could not write after it was fenced out. A canary with 600 ms added latency was rolled back on the p95 rule.
- `cargo test`: 22 unit tests pass.

Full log of what was verified, and how: [STATUS.md](STATUS.md). Milestones: [SPEC.md](SPEC.md). Raw results: [reports/](reports/).

## Run it

Needs Docker, kubectl, a Rust toolchain and Python 3.

```bash
make test          # unit tests
make m1            # k3s in Docker, apply the CRD, run the operator, apply examples/rollout.yaml, replay load
make m2            # faulty canary is rolled back -> reports/m2.json
make m3            # operator restart mid-rollout, and stale metrics
make cluster-down
```

M1–M3 need the InsightPulse images `insightpulse:r001`, `insightpulse:r002` and `insightpulse:r002-faulty`, built from InsightPulse with release headers and fault injection, then imported into the cluster:

```bash
docker save insightpulse:r001 insightpulse:r002 insightpulse:r002-faulty | docker exec -i canary-k3s ctr -n k8s.io images import -
```

## Not done yet

- **M4 policy comparison:** the paired N=20 run of fixed vs evidence policy, at normal and low traffic (`make m4 N=20` → `reports/policy.md`, about 4–5 hours). Only the N=1 smoke run exists.
- The operator runs as a host process; there is no in-cluster image or RBAC manifest yet.
