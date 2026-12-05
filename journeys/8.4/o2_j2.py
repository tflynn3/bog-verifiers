"""Measure exact raw search with concurrent acknowledged appends."""

import json
import sys
from pathlib import Path

from archive import Bog, expect, run
from bench import cpus, instant, microstamp, mixed
from search import Probe, compare_raw


def cases(batches):
    cases = {key: [] for key in ("rare", "window", "hit", "miss")}
    start, end = "2026-01-01T00:00:00Z", "2026-01-03T00:00:00Z"
    for k in range(4, 40):
        batch = 25 * k
        token = f"rarebog83{batch}"
        marked = json.loads(batches[batch].splitlines()[201])
        ts = marked["ts"]
        hit = Probe(start, end, [marked], " " + token, token)
        cases["rare"].append(hit)
        cases["hit"].append(hit)
        cases["window"].append(Probe(ts, microstamp(instant(ts) + 1), [marked], window_wire_ts=ts))
        cases["miss"].append(Probe(start, end, [], " " + token + "absent", token))
    return cases


def journey(args, _bog: Bog):
    cpus()
    batches = mixed()
    times, sizes, _ = compare_raw(args, Path(args.workdir), batches, cases(batches), indexed=True)
    rc = times["rc"]
    print(f"raw search p95 seconds {times!r}; allocated bytes {sizes!r}", file=sys.stderr)
    for family, latency in rc.items():
        expect(latency <= times["baseline"][family], f"{family} RC p95 at most v8.3.0",
               f"{latency:.6f}s vs {times['baseline'][family]:.6f}s")
    for family, threshold, peers, ratio in (
        ("rare", .010, ("vl", "ch", "zstd3", "zstd19"), 1),
        ("window", .0015, ("vl",), 1),
        ("hit", .001, ("sqlite",), 2), ("miss", .001, ("sqlite",), 2),
    ):
        expect(rc[family] < threshold, f"{family} RC p95 below {threshold}s", f"{rc[family]:.6f}s")
        for peer in peers:
            limit = ratio * times[peer][family]
            expect(rc[family] < limit if ratio == 1 else rc[family] <= limit,
                   f"{family} RC p95 {'below' if ratio == 1 else 'at most twice'} {peer}",
                   f"RC {rc[family]:.6f}s, {peer} {times[peer][family]:.6f}s")
    expect(sizes["rc"] * 10 <= sizes["sqlite"], "RC allocation at most 10% of SQLite",
           f"{sizes['rc']} vs {sizes['sqlite']} bytes")


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
