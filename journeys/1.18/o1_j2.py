"""Find rare longer incident codes in acknowledged logs across paging and crash recovery."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import REQUEST_SECONDS, TOTAL_SECONDS, checkpoint, ingest, record, search, serving


END = 12288
HITS = (1024, 12287, 12288)
HIT = "E502AX-retry"


def row(i):
    return record(i, HITS, milliseconds=END - 1 if i == END else i)


def ordinary_queries(bog, hits, deadline, phase):
    search(bog, END, HIT, hits, deadline, phase)
    search(bog, END, "E502BX-retry", [], deadline, phase)


def journey(args, bog: Bog):
    hits = [row(i) for i in HITS]
    with serving(args, bog, crash=True) as deadline:
        ingest(bog, row, 0, END, 64, deadline)
        checkpoint(bog, deadline)
        cursor = search(bog, END, HIT, hits[:1], deadline, "opening snapshot",
                        limit=1, page=1, seconds=REQUEST_SECONDS)
        ingest(bog, row, END, END + 1, 1, deadline, seconds=REQUEST_SECONDS)
        search(bog, END, HIT, hits[1:2], deadline, "continuing snapshot",
               limit=1, cursor=cursor, seconds=REQUEST_SECONDS)
        ordinary_queries(bog, hits, deadline, "before crash")
        checkpoint(bog, deadline)

    with serving(args, bog) as deadline:
        checkpoint(bog, deadline)
        ordinary_queries(bog, hits, deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
