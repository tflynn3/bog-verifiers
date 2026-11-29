"""Find rare incident codes in acknowledged logs across paging and crash recovery."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import REQUEST_SECONDS, TOTAL_SECONDS, checkpoint, ingest, record, search, serving


END = 12288
HITS = (1024, 12287, 12288)


def row(i):
    return record(i, HITS, milliseconds=END - 1 if i == END else i)


def ordinary_queries(bog, hits, deadline, phase):
    search(bog, END, "E502A", hits, deadline, phase)
    search(bog, END, "E502B", [], deadline, phase)


def journey(args, bog: Bog):
    hits = [row(i) for i in HITS]
    first, last = hits[:2]
    with serving(args, bog, crash=True) as deadline:
        ingest(bog, row, 0, END, 64, deadline)
        checkpoint(bog, deadline)
        cursor, _ = search(bog, END, "E502A", [first], deadline, "opening snapshot", limit=1, page=1)
        ingest(bog, row, END, END + 1, 1, deadline, seconds=REQUEST_SECONDS)
        _, final_body = search(bog, END, "E502A", [last], deadline, "continuing snapshot", limit=1, cursor=cursor)
        _, replay_body = search(bog, END, "E502A", [last], deadline, "replaying continuation", limit=1, cursor=cursor)
        expect(replay_body == final_body, "continuation replay to return the identical response body",
               f"different bodies ({len(replay_body)} replay bytes, {len(final_body)} original bytes)")
        ordinary_queries(bog, hits, deadline, "before crash")
        checkpoint(bog, deadline)

    with serving(args, bog, restart=True) as deadline:
        ordinary_queries(bog, hits, deadline, "after restart")
        checkpoint(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
