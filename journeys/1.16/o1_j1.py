"""Find rare one-byte markers in checkpointed history across a clean restart."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import TOTAL_SECONDS, checkpoint, ingest, query, record, search, serving


CHECKPOINT_FLOOR = 16384


def row(i):
    templates = (
        f"app WARN checkout req={i} ms={i % 503}",
        f"access 192.0.2.{1 + i % 254} GET /orders/{i} 502",
        f"kernel WARN dev=vd{i % 8} block={i} retry",
    )
    line = templates[i % 3]
    if i in (1024, 12000, 16384):
        line += " state=Z"
    elif i in (1025, 11999):
        line += " state=z"
    return record(i, i, line, subnet=0, route="svc")


def queries(bog, deadline, phase):
    search(bog, CHECKPOINT_FLOOR, "Z", [row(1024), row(12000)], deadline, phase)
    search(bog, CHECKPOINT_FLOOR, "z", [row(1025), row(11999)], deadline, phase)
    search(bog, CHECKPOINT_FLOOR, "?", [], deadline, phase)
    search(bog, 12000, "Z", [row(1024)], deadline, phase)
    search(bog, CHECKPOINT_FLOOR, "=", [row(0)], deadline, phase, limit=1)

    status, cursors, body = query(bog, CHECKPOINT_FLOOR, "=", deadline, phase, limit=1, page=1)
    error_body = b"query work budget exhausted\n"
    expect(status == 503 and body == error_body and not cursors,
           f"{phase} paged GET /query for '=' to return HTTP 503 with {error_body!r} and no cursor",
           f"HTTP {status}, body {body[:100]!r}, {len(cursors)} cursor headers")


def journey(args, bog: Bog):
    with serving(args, bog) as deadline:
        ingest(bog, row, 0, 20480, 512, deadline)
        checkpoint(bog, deadline, minimum=CHECKPOINT_FLOOR, poll_seconds=25)
        queries(bog, deadline, "before restart")

    with serving(args, bog, restart=True) as deadline:
        checkpoint(bog, deadline, minimum=CHECKPOINT_FLOOR)
        queries(bog, deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
