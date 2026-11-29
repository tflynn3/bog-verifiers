"""Find a UTF-8 marker in acknowledged logs across pagination and crash recovery."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import checkpoint, ingest, record, search, serving


END = 12288
MARKER = "µ"


def row(i):
    templates = (
        f"app WARN job={i} ms={i % 503}",
        f"access 198.51.100.{1 + i % 254} GET /jobs/{i % 997} 503",
        f"kernel WARN dev=vd{i % 8} block={i} retry",
    )
    line = templates[i % 3]
    if i in (1024, 12287, 12288):
        line += f" unit={MARKER}"
    return record(i, min(i, 12287), line)


def journey(args, bog: Bog):
    bog.extra_args.append("-query-work-budget=4194304")
    first, last, appended = (row(i) for i in (1024, 12287, 12288))
    with serving(args, bog, crash=True) as deadline:
        ingest(bog, row, 0, END, 64, deadline)
        checkpoint(bog, deadline)
        search(bog, END, "Z9", [], deadline, "before crash")
        cursor = search(bog, END, MARKER, [first], deadline, "opening snapshot", limit=1, page=1)
        ingest(bog, row, END, END + 1, 1, deadline, seconds=2)
        search(bog, END, MARKER, [last], deadline, "continuing snapshot", limit=1, cursor=cursor)
        search(bog, END, MARKER, [first, last, appended], deadline, "before crash")
        checkpoint(bog, deadline)

    with serving(args, bog, restart=True) as deadline:
        checkpoint(bog, deadline)
        search(bog, END, "Z9", [], deadline, "after restart")
        search(bog, END, MARKER, [first, last, appended], deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=110, cleanup=False)
