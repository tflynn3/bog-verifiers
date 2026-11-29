"""Find rare markers in checkpointed history before and after a clean restart."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import checkpoint, ingest, record, search, serving


def row(i):
    templates = (
        f"app WARN checkout req={i} ms={i % 503}",
        f"access 192.0.2.{1 + i % 254} GET /orders/{i % 997} 502",
        f"kernel WARN dev=vd{i % 8} block={i} retry",
    )
    line = templates[i % 3]
    if i in (1024, 12000):
        line += " code=E7"
    elif i == 12001:
        line += " code=e7"
    return record(i, i, line)


def queries(bog, deadline, phase):
    hits = [row(1024), row(12000)]
    for literal in ("E7", "=E7", "e=E7"):
        search(bog, 16384, literal, hits, deadline, phase)
    search(bog, 16384, "e7", [row(12001)], deadline, phase)
    search(bog, 16384, "Z9", [], deadline, phase)


def journey(args, bog: Bog):
    bog.extra_args.append("-query-work-budget=4194304")
    with serving(args, bog) as deadline:
        ingest(bog, row, 0, 20480, 512, deadline)
        checkpoint(bog, deadline, minimum=16384, poll_seconds=25)
        queries(bog, deadline, "before restart")

    with serving(args, bog, restart=True) as deadline:
        checkpoint(bog, deadline, minimum=16384)
        queries(bog, deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
