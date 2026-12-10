# Canary rollout operator (Rust, new) — target résumés: Cloud (lead), SWE

## One-line pitch
A Kubernetes operator in Rust that shifts traffic to a new InsightPulse release, watches its metrics, and rolls back on regression and measures false rollbacks under low replayed load.

## Stack (fixed, no substitutions)
Rust stable, kube-rs, k3s via k3d (local), Traefik weighted routing (bundled with k3s), Prometheus, k6 or a Python script for load.

## Interfaces
- CRD `Rollout`:
  - spec: `{stable_image, canary_image, steps: [5, 25, 50, 100], metrics: {error_rate, p95_ms}, policy: fixed|evidence, deadline_s}`
  - status: `{phase, step, decisions: [{at, step, action, reason, evidence}]}`
- The operator owns two Deployments (stable, canary) and the TraefikService weights.
- Load: replays a fixed InsightPulse request file at a set rate; counts which release served each request (`X-Model-Release` header).
- Fault image: the canary build takes `FAULT=errors:<rate>` or `FAULT=latency:<ms>`.

## Milestones
- **M1: rollout reconciles.** `scripts/cluster.sh` creates the cluster; InsightPulse stable is deployed; applying a `Rollout` moves the canary to 5%.
  Done when: `make m1` passes (checks weights and records actual backend request counts under replayed staging load).
- **M2: rollback on regression.** A canary with `FAULT=errors:0.2` is rolled back. Record rollback time and number of requests exposed to the bad release.
  Done when: `make m2` writes `reports/m2.json` and asserts rollback.
- **M3: survives restarts and delayed metrics.** Kill the operator pod mid-rollout; it resumes from status without skipping or repeating a step. With scrape lag injected, it does not act on stale data.
  Done when: `make m3` passes.
- **M4 (L3): fixed threshold vs evidence policy.** The evidence policy waits for a minimum sample (sequential test) and pauses at the deadline instead of guessing. Replay identical healthy and faulty releases N times each, at normal traffic, low traffic, and with overlapping releases. Fence ownership per target using rollout UID/generation; serialize concurrent owners and ignore stale measurements. On deadline revert canary traffic to zero and record paused status. Attribute failed requests without release headers using proxy/backend telemetry, with unknowns counted explicitly. Fix trace seeds and rate schedules across paired runs, record workload mix and request counts, and label every chart and résumé claim “under replayed load”. Report false rollbacks, missed faults and exposed requests per policy.
  Done when: `make m4 N=20` writes `reports/policy.md`.

## Out of scope
Service mesh, multi-cluster, production AWS (optional later), Argo-style UI.

## Interview story
- **Decision:** an evidence-based rollback policy instead of a fixed error threshold.
- **Alternative rejected:** a fixed threshold.
- **Failure that changed my mind:** at low traffic, the fixed threshold rolls back healthy releases on noise.
- **Where it breaks:** the evidence policy is slower to catch real faults, so exposure rises; the deadline caps it.
