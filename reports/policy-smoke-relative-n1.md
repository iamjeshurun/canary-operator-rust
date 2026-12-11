# M4: fixed vs evidence policy (under replayed load, local k3s)

N = 1 paired runs per cell. Threshold 8% 5xx; background noise 1% on stable and healthy canary;
faulty canary 20%. Steps 10/50/100, 10 s interval, 120 s deadline, run cap 150 s. Normal 8 req/s, low 2 req/s, fixed request file.

| traffic | canary | policy | promoted | rolled back | paused | unfinished | mean canary requests | mean seconds |
|---|---|---|---:|---:|---:|---:|---:|---:|
| low | faulty | evidence | 0 | 1 | 0 | 0 | 2.0 | 16 |
| low | faulty | fixed | 0 | 1 | 0 | 0 | 20.0 | 102 |
| low | healthy | evidence | 0 | 0 | 1 | 0 | 25.0 | 122 |
| low | healthy | fixed | 1 | 0 | 0 | 0 | 62.0 | 133 |
| normal | faulty | evidence | 0 | 1 | 0 | 0 | 2.0 | 5 |
| normal | faulty | fixed | 0 | 1 | 0 | 0 | 20.0 | 26 |
| normal | healthy | evidence | 1 | 0 | 0 | 0 | 245.0 | 123 |
| normal | healthy | fixed | 1 | 0 | 0 | 0 | 146.0 | 47 |

Host 1-minute load average at run end: median 5.74, max 8.66.
Latency is judged relative to stable over the same window (canary slow share may exceed stable's by 5 points).

False rollback = healthy canary rolled back. Missed fault = faulty canary promoted.
Canary requests are Traefik counter deltas per run (proxy-side, header-independent).
Faults are seeded and keyed on request ID, identical within each pair; Traefik routing is not.
Not covered: overlapping releases in the comparison (see m4-smoke.json). Per-run data: m4-runs.json.
