"""Find a rare incident code in checkpointed history across a clean restart."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import TOTAL_SECONDS, checkpoint, ingest, ordinary_queries, record, serving


END = 16384
HITS = (1024, 12000, 16384)


def journey(args, bog: Bog):
    rows = [record(i, HITS) for i in HITS if i < END]
    with serving(args, bog) as deadline:
        ingest(bog, 20480, HITS, 512, deadline)
        checkpoint(bog, deadline, "before restart", minimum=END, poll=True)
        ordinary_queries(bog, END, rows, deadline, "before restart")

    with serving(args, bog) as deadline:
        checkpoint(bog, deadline, "after restart", minimum=END)
        ordinary_queries(bog, END, rows, deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
