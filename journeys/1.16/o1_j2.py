"""Find one-byte markers in acknowledged logs across snapshot paging and crash recovery."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import REQUEST_SECONDS, TOTAL_SECONDS, checkpoint, ingest, record, search, serving


END = 12288


def row(i):
    templates = (
        f"app WARN job={i} ms={i % 503}",
        f"access 198.51.100.{1 + i % 254} GET /jobs/{i} 503",
        f"kernel WARN dev=vd{i % 8} block={i} retry",
    )
    line = templates[i % 3]
    if i in (1024, 12287, 12288):
        line += " state=Z"
    return record(i, min(i, END - 1), line, subnet=1, route="job")


def journey(args, bog: Bog):
    first, last, appended = (row(i) for i in (1024, 12287, 12288))
    hits = [first, last, appended]
    with serving(args, bog, crash=True) as deadline:
        ingest(bog, row, 0, END, 64, deadline)
        cursor, _ = search(bog, END, "Z", [first], deadline, "opening snapshot", limit=1, page=1)
        ingest(bog, row, END, END + 1, 1, deadline, seconds=REQUEST_SECONDS)
        _, final_body = search(bog, END, "Z", [last], deadline, "continuing snapshot", limit=1, cursor=cursor)
        _, replay_body = search(bog, END, "Z", [last], deadline, "replaying continuation", limit=1, cursor=cursor)
        expect(replay_body == final_body, "continuation replay to return the identical response body",
               f"different bodies ({len(replay_body)} replay bytes, {len(final_body)} original bytes)")
        search(bog, END, "Z", hits, deadline, "before crash")
        search(bog, END, "?", [], deadline, "before crash")
        checkpoint(bog, deadline)

    with serving(args, bog, restart=True) as deadline:
        checkpoint(bog, deadline)
        search(bog, END, "Z", hits, deadline, "after restart")
        search(bog, END, "?", [], deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
