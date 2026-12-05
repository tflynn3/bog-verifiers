"""Local and offloaded comparisons for the secondary and non-Loghub fixtures."""

import sys
from datetime import datetime, timezone

from archive import Bog, allocated, checkpoint, expect, installation, offload
from bench import intake, partition, running
from parquet import archive_families, prepare
from search import Probe, compare_raw


def raw_cases(rows, indices, end, window):
    families = {"hit": [], "miss": [], "window": []}
    for index, fragment in indices:
        families["hit"].append(Probe("2026-01-02T00:00:00Z", end, [rows[index]], fragment))
        families["miss"].append(Probe("2026-01-02T00:00:00Z", end, [], "!bog84miss!" + fragment))
        families["window"].append(window(rows, index))
    return families


def compare(args, work, prefix, rows, raw, archive, end, *, writers=8, tail=False, events=None):
    work.mkdir()
    batches = partition(rows)
    times, sizes, rates = compare_raw(args, work, batches, raw, writers=writers, term=2, kill=1, timeout=2)
    if events is not None:
        for name, elapsed in events.items():
            times["rc"][name], times["baseline"][name] = elapsed
    previous = sizes["baseline"]
    expect(sizes["rc"] <= previous and rates["rc"] >= rates["baseline"],
           "local RC allocation at most v8.3.0 and ACK rate at least v8.3.0",
           f"RC {sizes['rc']} bytes/{rates['rc']:.0f} rows/s, baseline {previous} bytes/{rates['baseline']:.0f} rows/s")
    for family in times["rc"]:
        expect(times["rc"][family] <= times["baseline"][family], f"local {family} RC p95 at most v8.3.0",
               f"{times['rc'][family]:.6f}s versus {times['baseline'][family]:.6f}s")

    source = work / "input.ndjson"
    with source.open("wb") as output:
        output.writelines(batches)
    files = prepare(work, source)
    server = Bog(args.bog, work, name="archive")
    with installation(server, prefix, term=2, kill=1, launch=False) as store:
        for file in files:
            store.publish_parquet(file)
        with running(server, ready=3, http=2, term=2, kill=1):
            intake(server, batches, writers, args.deadline - 3, http=2)
            checkpoint(server, len(rows), 8)
            pre = allocated(server.data_dir)
            offload(server, end, len(rows), timeout=8)
        start = int((datetime.fromisoformat(end.replace("Z", "+00:00"))
                     - datetime(2026, 1, 2, tzinfo=timezone.utc)).total_seconds())
        measurements = archive_families(server, store, work, files, archive, startup=3, term=2, kill=1,
                                        with_tail=tail, hot_at=start)
        local = allocated(server.data_dir)
        archived = store.size() - sum(file.stat().st_size for file in files)
    print(f"{work.name} {times!r} {measurements!r} local={local} objects={archived}", file=sys.stderr)
    for family, (latency, rc, other) in measurements.items():
        expect(latency < 1 and rc < other, f"archive {family} p95 below 1s and fewer S3 bytes than DuckDB",
               f"p95 {latency:.6f}s, {rc} versus {other} bytes")
    expect(local * 4 <= pre and local + archived <= previous,
           "local archive allocation at most 25% of pre-offload and combined at most v8.3.0",
           f"local {local}, pre-offload {pre}, S3 {archived}, v8.3.0 {previous}")
