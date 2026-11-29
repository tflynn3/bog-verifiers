"""Find rare longer incident codes in checkpointed history across a clean restart."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import TOTAL_SECONDS, checkpoint, ingest, query, record, search, serving


CHECKPOINT_FLOOR = 16384
HITS = (1024, 12000, 16384)


def row(i):
    return record(i, HITS)


def selective_queries(bog, deadline, phase):
    hits = [row(i) for i in HITS if i < CHECKPOINT_FLOOR]
    for literal in ("E502AX", "E502AX-retry"):
        search(bog, CHECKPOINT_FLOOR, literal, hits, deadline, phase)
    for literal in ("E502BX", "E502BX-retry"):
        search(bog, CHECKPOINT_FLOOR, literal, [], deadline, phase)


def journey(args, bog: Bog):
    with serving(args, bog) as deadline:
        ingest(bog, row, 0, 20480, 512, deadline)
        checkpoint(bog, deadline, minimum=CHECKPOINT_FLOOR, poll_seconds=25)
        selective_queries(bog, deadline, "before restart")
        status, cursors, body = query(bog, CHECKPOINT_FLOOR, "E502", deadline, "before restart", limit=1, page=1)
        error_body = b"query work budget exhausted\n"
        expect(status == 503 and body == error_body and not cursors,
               f"paged GET /query for 'E502' to return HTTP 503 with {error_body!r} and no cursor",
               f"HTTP {status}, body {body[:100]!r}, {len(cursors)} cursor headers")

    with serving(args, bog) as deadline:
        checkpoint(bog, deadline, minimum=CHECKPOINT_FLOOR)
        selective_queries(bog, deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
