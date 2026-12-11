# Contaminated N=20 run (stopped 2026-12-11, 87 of 160 runs): not a policy result

The run was stopped on purpose. At normal traffic, 32 of 40 healthy canaries were rolled back (fixed 17/20, evidence 15/20). In 30 of those 32 the canary's 5xx rate was under the 8% limit: the **absolute** latency rule fired.

Traefik's counters showed the stable release was slower than the canary over the same period: 30% of stable requests took over 1.2 s, against 11% for the canary. Both run the same image. The host was loaded by unrelated Docker builds and test jobs; the 1-minute load average peaked around 9. Faulty canaries were rolled back in 40/40 normal-traffic runs.

The fix, in the next PR: the latency rule compares the canary's slow share against stable's over the same window, each run records the host load average, and the rerun is made with nothing else running. The raw per-run lines are in m4-n20-contaminated.out.
