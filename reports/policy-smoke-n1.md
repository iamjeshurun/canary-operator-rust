# M4: fixed vs evidence policy (under replayed load, local k3s)

N = 1 paired runs per cell. Threshold 8% 5xx; background noise 1% on stable and healthy canary;
faulty canary 20%. Steps 10/50/100, 10 s interval, 120 s deadline, run cap 150 s. Normal 8 req/s, low 2 req/s, fixed request file.

| traffic | canary | policy | promoted | rolled back | paused | unfinished | mean canary requests | mean seconds |
|---|---|---|---:|---:|---:|---:|---:|---:|
| low | faulty | evidence | 0 | 0 | 1 | 0 | 24.0 | 122 |
| low | faulty | fixed | 0 | 1 | 0 | 0 | 20.0 | 102 |
| low | healthy | evidence | 0 | 0 | 1 | 0 | 25.0 | 122 |
| low | healthy | fixed | 1 | 0 | 0 | 0 | 61.0 | 132 |
| normal | faulty | evidence | 0 | 1 | 0 | 0 | 19.0 | 26 |
| normal | faulty | fixed | 0 | 1 | 0 | 0 | 20.0 | 27 |
| normal | healthy | evidence | 1 | 0 | 0 | 0 | 251.0 | 91 |
| normal | healthy | fixed | 1 | 0 | 0 | 0 | 141.0 | 46 |

False rollback = healthy canary rolled back. Missed fault = faulty canary promoted.
Canary requests are Traefik counter deltas per run (proxy-side, header-independent).
Not covered: overlapping releases, p95 latency, seeded fault randomness. Per-run data: m4-runs.json.
