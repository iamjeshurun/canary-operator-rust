# canary-operator-rust

A Kubernetes operator in Rust (kube-rs) that shifts traffic to a new release of the [InsightPulse](https://github.com/iamjeshurun/InsightPulse) API in steps, watches the canary's error rate and latency from Traefik's metrics, and rolls it back on regression. It runs on k3s with Traefik weighted routing. All rollout state lives in the `Rollout` resource's status, so the operator can be killed at any point and resume.

## The decision

**Roll back on evidence, not on a fixed threshold.** The evidence policy computes a 95% Wilson interval on the canary's 5xx rate. It rolls back only when the whole interval is above the threshold and advances only when the whole interval is below it. Otherwise it keeps collecting until a deadline, then pauses with canary traffic at 0.

- **Rejected alternative:** a fixed threshold (roll back once the windowed error rate exceeds 5% after 20 requests).
- **Why:** at low traffic, a few unlucky requests can push a healthy release over a fixed threshold.
- **Cost:** the evidence policy is slower to decide, so more requests can reach a bad release before it acts. The deadline caps that.
- **Status:** in the N=20 paired comparison (160 runs at 1% background errors, 8% threshold, 20-request minimum), neither policy had a false rollback or missed fault. Fixed decided every run, whereas evidence paused at the 120 s deadline in 20/20 low-traffic healthy runs (and 2/20 normal healthy, 5/40 faulty). At low traffic, evidence caught faulty releases with roughly half the exposure (mean 10.5 canary requests and 2.4 5xx vs 21.1 and 4.5 for fixed).

## Results (local k3s, one replica per release, under replayed load)

- **Rollback on regression (M2):** a canary returning 5xx on 20% of requests was rolled back 45.5 s after the rollout started and about 36 s after its first bad response, in two consecutive runs. 15 replayed requests reached the bad release (4 of them failed), and none reached it in the 5 s after rollback.
- **Restart safety (M3):** the operator was SIGKILLed mid-rollout. The restarted process resumed from status and the decision log was exactly `set_weight(0), advance(1), advance(2), advance(3), promote(3)`, with no step skipped or repeated.
- **Stale metrics (M3):** with 30 s of injected metrics lag, the operator refused to act on stale samples (11 holds). That held a faulty canary in place for 80 s, exposing 32 requests. It rolled back once fresh data arrived. This trade-off is deliberate and recorded.
- **Ownership fencing and latency rollback (M4 smoke):** a second Rollout on the same routes went Blocked until the first finished, and the first could not write after it was fenced out. A canary with 600 ms added latency was rolled back on the p95 rule.
- **Policy comparison (M4, N=20 clean rerun, December 11, 2026; [reports/policy.md](reports/policy.md)):** 160 paired runs (8% threshold, 1% background noise on stable and healthy canary, 20% on faulty, steps 10/50/100, 10 s interval, 120 s deadline, latency judged relative to stable):

| traffic | canary | policy | promoted | rolled back | paused | mean canary req | mean 5xx | mean s |
|---|---|---|---:|---:|---:|---:|---:|---:|
| normal | healthy | fixed | 20 | 0 | 0 | 147.4 | – | 48 |
| normal | healthy | evidence | 18 | 0 | 2 | 249.8 | – | 130 |
| normal | faulty | fixed | 0 | 20 | 0 | 23.9 | 4.5 | 31 |
| normal | faulty | evidence | 0 | 19 | 1 | 27.8 | 5.1 | 37 |
| low | healthy | fixed | 20 | 0 | 0 | 62.6 | – | 134 |
| low | healthy | evidence | 0 | 0 | 20 | 24.4 | – | 122 |
| low | faulty | fixed | 0 | 20 | 0 | 21.1 | 4.5 | 103 |
| low | faulty | evidence | 0 | 16 | 4 | 10.5 | 2.4 | 57 |

  An earlier N=20 run (`reports/m4-n20-contaminated.md`, stopped at 87/160 runs) under an absolute latency rule on a loaded host falsely rolled back 32/40 normal-traffic healthy canaries (30% stable requests > 1.2 s vs 11% canary); judging latency relative to stable fixed this, and all 31 clean-rerun runs ending above host load 8 (median 5.14, max 21.99) held the same outcomes. The premise that fixed rolls back healthy releases on low-traffic noise did not appear at these settings.
- `cargo test --locked`: 23 unit tests pass.

Full log of what was verified, and how: [STATUS.md](STATUS.md). Milestones: [SPEC.md](SPEC.md). Raw results: [reports/](reports/).

## Run it

Needs Docker, kubectl, a Rust toolchain and Python 3.

```bash
make test          # unit tests
make m1            # k3s in Docker, apply the CRD, run the operator, apply examples/rollout.yaml, replay load
make m2            # faulty canary is rolled back -> reports/m2.json
make m3            # operator restart mid-rollout, and stale metrics
make m4            # paired N=20 policy comparison -> reports/policy.md
make cluster-down
```

M1–M3 need the InsightPulse images `insightpulse:r001`, `insightpulse:r002` and `insightpulse:r002-faulty`, built from InsightPulse with release headers and fault injection, then imported into the cluster:

```bash
docker save insightpulse:r001 insightpulse:r002 insightpulse:r002-faulty | docker exec -i canary-k3s ctr -n k8s.io images import -
```

## Not done yet

- The operator runs as a host process; there is no in-cluster image or RBAC manifest yet.
- Testing smaller `minRequests` or noise closer to the threshold to probe where fixed-threshold false rollbacks begin (the M4 comparison ran sequential pairs; overlapping-release fencing is covered only in `scripts/m4-smoke.sh`).
