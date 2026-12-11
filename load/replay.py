"""Replay load/requests.jsonl against the ingress at a fixed rate; count responses by X-Model-Release.

Each request carries X-Request-ID <id-prefix>-<index>, so with FAULT_SEED the same index fails in
every paired run. Usage: python load/replay.py --url http://127.0.0.1:8088 --requests 1000 --rate 50 --out reports/x.json
Requests cycle through the fixed file in order; the schedule is deterministic. Responses without the
header are counted as "unknown"; transport failures as "error".
"""
import argparse, collections, json, sys, threading, time, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor


def send(url: str, body: bytes, request_id: str):
    req = urllib.request.Request(url + "/api/v1/analyze", data=body,
                                 headers={"Content-Type": "application/json", "X-Request-ID": request_id})
    sent_at, started = time.time(), time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.headers.get("X-Model-Release", "unknown"), r.status, time.monotonic() - started, sent_at
    except urllib.error.HTTPError as e:
        return e.headers.get("X-Model-Release", "unknown"), e.code, time.monotonic() - started, sent_at
    except OSError:
        return "error", 0, time.monotonic() - started, sent_at


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://127.0.0.1:8088")
    p.add_argument("--requests", type=int, default=1000)
    p.add_argument("--rate", type=float, default=50.0)
    p.add_argument("--file", default="load/requests.jsonl")
    p.add_argument("--out")
    p.add_argument("--id-prefix", default="replay", help="X-Request-ID is <prefix>-<index>; seeded faults key on it")
    p.add_argument("--timeline", action="store_true", help="include [unix_time, release, status] per request")
    a = p.parse_args()
    bodies = [line.encode() for line in open(a.file) if line.strip()]
    results = []
    lock = threading.Lock()
    start = time.monotonic()
    with ThreadPoolExecutor(32) as pool:
        futures = []
        for i in range(a.requests):
            delay = start + i / a.rate - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            futures.append(pool.submit(send, a.url, bodies[i % len(bodies)], f"{a.id_prefix}-{i}"))
        for f in futures:
            results.append(f.result())
    elapsed = time.monotonic() - start
    by_release = collections.Counter(r for r, _, _, _ in results)
    by_status = collections.Counter(f"{r}:{s}" for r, s, _, _ in results)
    lat = sorted(t * 1000 for _, _, t, _ in results)
    out = {"requests": a.requests, "target_rate": a.rate, "elapsed_s": round(elapsed, 2),
           "by_release": dict(sorted(by_release.items())), "by_release_status": dict(sorted(by_status.items())),
           "p50_ms": round(lat[len(lat) // 2], 1), "p95_ms": round(lat[int(len(lat) * .95) - 1], 1),
           "workload": {"file": a.file, "distinct_bodies": len(bodies)}}
    if a.timeline:
        out["timeline"] = [[round(at, 3), r, st] for r, st, _, at in results]
    if a.out:
        json.dump(out, open(a.out, "w"), indent=2, sort_keys=True)
    print(json.dumps({k: v for k, v in out.items() if k != "timeline"}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
