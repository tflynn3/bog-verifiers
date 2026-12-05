"""Check archive reads, byte amplification and memory on one million mixed logs."""

import json
import sys
from pathlib import Path

from archive import Bog, allocated, checkpoint, expect, installation, offload, run
from bench import FIXTURES, mixed, running, intake
from parquet import archive_families, prepare
from search import Probe


def journey(args, bog: Bog):
    batches = mixed()
    work = Path(args.workdir)
    files = prepare(work, FIXTURES / "loghub-84-default.ndjson")
    families = {"raw": [], "ssh": []}
    start, end = "2026-01-01T00:00:00Z", "2026-01-03T00:00:00Z"
    for k in range(4, 40):
        b = k * 25
        rows = batches[b].splitlines()
        families["raw"].append((Probe(start, end, [json.loads(rows[201])], f" rarebog83{b}"), {}, {}))
        filters = {"class_uid": 3002, "user.name": f"witness{b}"}
        families["ssh"].append((Probe(start, end, [json.loads(rows[0])]), filters, filters))
    with installation(bog, "loghub", term=3, launch=False) as store:
        for file in files:
            store.publish_parquet(file)
        with running(bog, ready=5, http=2, memory=128):
            intake(bog, batches, 8, args.deadline - 5, http=5)
            checkpoint(bog, 1_000_000, 20)
            pre = allocated(bog.data_dir)
            offload(bog, end, 1_000_000, timeout=25)
        measurements = archive_families(bog, store, work, files, families, memory=128, require_zero=True)
        local = allocated(bog.data_dir)
        archived = store.size() - sum(file.stat().st_size for file in files)
    print(f"archive runs {measurements!r}, allocation local={local}, objects={archived}, before={pre}", file=sys.stderr)
    for family, (latency, rc, other) in measurements.items():
        expect(latency < 1 and rc * 10 <= other, f"{family} p95 below 1s and Bog S3 bytes at most 10% of DuckDB",
               f"p95 {latency:.6f}s, S3 {rc} versus {other} bytes")
    expect(local * 4 <= pre and local + archived <= pre, "local allocation at most 25% and combined at most baseline",
           f"local {local}, S3 {archived}, baseline {pre} bytes")


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
