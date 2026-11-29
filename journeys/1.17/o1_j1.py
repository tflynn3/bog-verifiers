"""Find rare incident codes in checkpointed history across a clean restart."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import TOTAL_SECONDS, checkpoint, ingest, query, record, search, serving


CHECKPOINT_FLOOR = 16384
HITS = (1024, 12000)


def row(i):
    return record(i, HITS)


def queries(bog, deadline, phase):
    search(bog, CHECKPOINT_FLOOR, "E502A", [row(i) for i in HITS], deadline, phase)
    search(bog, CHECKPOINT_FLOOR, "E502B", [], deadline, phase)
    status, cursors, body = query(bog, CHECKPOINT_FLOOR, "E502", deadline, phase, limit=1, page=1)
    error_body = b"query work budget exhausted\n"
    expect(status == 503 and body == error_body and not cursors,
           f"{phase} paged GET /query for 'E502' to return HTTP 503 with {error_body!r} and no cursor",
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
