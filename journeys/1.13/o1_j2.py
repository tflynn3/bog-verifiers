"""Keep a rare-marker snapshot stable across a write with an older timestamp."""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import RARE, REQUEST_SECONDS, START, checkpoint, expect_query, ingest, serving, time_left, timestamp


END = "2025-01-01T00:00:16.384Z"
CHECKPOINT_ROWS = 16384
LATE_ROW = 19456
MATCHES = (1535, 17920, LATE_ROW)


def row(i):
    if i < CHECKPOINT_ROWS:
        milliseconds = i
    elif i < LATE_ROW:
        milliseconds = 19455 - i
    else:
        milliseconds = 100

    templates = (
        f"app WARN job={i}",
        f"access 198.51.100.{1 + i % 254} GET /jobs/{i} 503",
        f"kernel WARN block={i} io_retry",
    )
    line = templates[i % 3]
    if i in MATCHES:
        line += f" {RARE}"
    j = 0
    while len(line) < 980:
        line += f" hop={j} peer=10.1.{(i + j) % 31}.{1 + (i + 7 * j) % 254}"
        j += 1
    return {"ts": timestamp(milliseconds), "line": line[:980]}


def journey(args, bog: Bog):
    bog.extra_args.append("-query-work-budget=4194304")
    with serving(args, bog) as work_deadline:
        ingest(bog, row, 0, CHECKPOINT_ROWS, min(work_deadline, time.monotonic() + 30))
        checkpoint(bog, CHECKPOINT_ROWS, min(work_deadline, time.monotonic() + 25), poll=True)
        ingest(bog, row, CHECKPOINT_ROWS, LATE_ROW, min(work_deadline, time.monotonic() + 15))

        first, second, late = (row(i) for i in MATCHES)
        deadline = min(work_deadline, time.monotonic() + 15)

        def search(limit, **params):
            timeout = min(REQUEST_SECONDS, time_left(deadline, "the pagination steps to finish within 15s"))
            return bog.query_response(START, END, contains=RARE, limit=limit, timeout=timeout, **params)

        cursor = expect_query(search(1, page=1), "first snapshot page", [first], has_cursor=True)
        ingest(bog, row, LATE_ROW, LATE_ROW + 1, deadline)

        continuation = search(1, cursor=cursor)
        expect_query(continuation, "snapshot continuation", [second])
        replay = search(1, cursor=cursor)
        expect_query(replay, "replayed snapshot continuation", [second])
        expect(replay[2] == continuation[2], "the replay to return identical continuation body bytes",
               "different continuation body bytes")

        expect_query(search(10), "fresh unpaginated search", [late, first, second])
        checkpoint(bog, CHECKPOINT_ROWS, deadline)


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
