"""Find and page through a rare incident code across recovery from SIGKILL."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import HIT, TOTAL_SECONDS, checkpoint, ingest, ordinary_queries, record, search, serving


END = 12288
HITS = (1024, 12287)


def check_acknowledged_rows(bog, rows, deadline, phase):
    checkpoint(bog, deadline, phase)
    ordinary_queries(bog, END, rows, deadline, phase)
    cursor = search(bog, END, HIT, rows[:1], deadline, phase, limit=1, page=1)
    search(bog, END, HIT, rows[1:], deadline, phase, limit=1, cursor=cursor)


def journey(args, bog: Bog):
    rows = [record(i, HITS) for i in HITS]
    with serving(args, bog, crash=True) as deadline:
        ingest(bog, END, HITS, 64, deadline)
        check_acknowledged_rows(bog, rows, deadline, "before crash")

    with serving(args, bog) as deadline:
        check_acknowledged_rows(bog, rows, deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
