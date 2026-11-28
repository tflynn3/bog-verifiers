"""Recover exact compressed raw history and measure whole-directory allocation."""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from support import (
    ACCESS, APP, SYSTEM, SYSTEM_BYTES, SYSTEM_ROWS, allocation, check_recovered_checkpoint,
    ingest, query_all, require_linux, serving, wait_checkpoint,
)

CASES = (
    ("app", APP, 104_000, 17_058_946),
    ("access", ACCESS, 114_000, 17_051_640),
    ("system", SYSTEM, SYSTEM_ROWS, SYSTEM_BYTES),
)


def journey(args, bog: Bog):
    require_linux()
    allocations = []
    for name, templates, count, ndjson_bytes in CASES:
        started = time.monotonic()
        deadline = min(args.deadline, started + 38)
        case = Bog(bog.binary, args.workdir, name=name)
        with serving(case, deadline, 6, crash=True):
            acknowledged = ingest(case, deadline, 1, count, templates, ndjson_bytes)
            selected = wait_checkpoint(case, deadline, acknowledged, count, count * 9 // 10)
            before = allocation(case, deadline)
        with serving(case, deadline, 6):
            check_recovered_checkpoint(case, deadline, selected)
            after = allocation(case, deadline)
            query_all(case, deadline, 1, count, templates)
        expect(time.monotonic() <= deadline, f"{name} case to finish within 38s including teardown",
               f"{time.monotonic() - started:.3f}s elapsed")
        allocations.append((name, before, after, ndjson_bytes))
    within_budget = sum(5 * max(before, after) <= ndjson for _, before, after, ndjson in allocations)
    observed = ", ".join(f"{name} {before}/{after} bytes (NDJSON {ndjson})"
                         for name, before, after, ndjson in allocations)
    expect(within_budget >= 2, "at least 2 corpora to use <= one-fifth of NDJSON allocation before and after crash",
           observed)


if __name__ == "__main__":
    run(journey, timeout=114, cleanup=False)
