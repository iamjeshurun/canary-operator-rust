# M4: fixed vs evidence policy (under replayed load, local k3s)

N = 20 paired runs per cell. Threshold 8% 5xx; background noise 1% on stable and healthy canary;
faulty canary 20%. Steps 10/50/100, 10 s interval, 120 s deadline, run cap 150 s. Normal 8 req/s, low 2 req/s, fixed request file.

| traffic | canary | policy | promoted | rolled back | paused | unfinished | mean canary requests | mean seconds |
|---|---|---|---:|---:|---:|---:|---:|---:|
| low | faulty | evidence | 0 | 16 | 4 | 0 | 10.5 | 57 |
| low | faulty | fixed | 0 | 20 | 0 | 0 | 21.1 | 103 |
| low | healthy | evidence | 0 | 0 | 20 | 0 | 24.4 | 122 |
| low | healthy | fixed | 20 | 0 | 0 | 0 | 62.6 | 134 |
| normal | faulty | evidence | 0 | 19 | 1 | 0 | 27.8 | 37 |
| normal | faulty | fixed | 0 | 20 | 0 | 0 | 23.9 | 31 |
| normal | healthy | evidence | 18 | 0 | 2 | 0 | 249.8 | 130 |
| normal | healthy | fixed | 20 | 0 | 0 | 0 | 147.4 | 48 |

Host 1-minute load average at run end: median 5.14, max 21.99.
Latency is judged relative to stable over the same window (canary slow share may exceed stable's by 5 points).

False rollback = healthy canary rolled back. Missed fault = faulty canary promoted.
Canary requests are Traefik counter deltas per run (proxy-side, header-independent).
Faults are seeded and keyed on request ID, identical within each pair; Traefik routing is not.
Not covered: overlapping releases in the comparison (see m4-smoke.json). Per-run data: m4-runs.json.
