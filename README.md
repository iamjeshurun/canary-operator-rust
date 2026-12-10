# canary-operator-rust

A Kubernetes operator in Rust that shifts traffic to a new InsightPulse release in steps and (from M2) rolls it back on regression. See SPEC.md for the milestones and STATUS.md for verified results.

```bash
make test      # unit tests
make m1        # k3s in Docker, apply the CRD, run the operator, apply examples/rollout.yaml, replay load
make cluster-down
```

`make m1` needs Docker, kubectl, a Rust toolchain, and the `insightpulse:r001` and `insightpulse:r002` images imported into the cluster:

```bash
docker save insightpulse:r001 insightpulse:r002 | docker exec -i canary-k3s ctr -n k8s.io images import -
```
