"""Check case-sensitive Unicode search, snapshot order, and restart persistence."""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import REQUEST_SECONDS, expect_query, ingest, serving, time_left, timestamp, wait_checkpoint


START = timestamp(0)
END = timestamp(1000)
LITERAL = "edge café/blue"


def background(i):
    templates = (
        f"app INFO cache id={i}",
        f"access 198.51.100.{1 + i % 254} GET /item/{i} 200",
        f"kernel WARN dev=vd{i % 8} sector={i}",
    )
    line = templates[i % 3]
    j = 0
    while len(line) < 980:
        line += (f" hop={j} peer=10.1.{(i + j) % 31}.{1 + (i + 7 * j) % 254}"
                 f" latency_ms={(i + j) % 251}")
        j += 1
    return {"ts": timestamp(10000 if i == 0 else 3000 + i), "line": line[:980]}


def journey(args, bog: Bog):
    def search(deadline, contains, limit, **params):
        timeout = min(REQUEST_SECONDS, time_left(deadline, "query to finish in time for cleanup"))
        return bog.query_response(START, END, contains=contains, limit=limit, timeout=timeout, **params)

    with serving(args, bog) as work_deadline:
        ingest_deadline = min(work_deadline, time.monotonic() + 25)
        first_row = {"ts": START, "line": f"{LITERAL} id=A"}
        second_row = {"ts": START, "line": f"{LITERAL} id=B"}
        case_row = {"ts": START, "line": "edge CAFÉ/blue id=case"}
        end_row = {"ts": END, "line": f"{LITERAL} id=end"}
        ingest(bog, [first_row, second_row, case_row, end_row], ingest_deadline,
               "POST /ingest of seed rows within 25s")
        for first in range(0, 6144, 256):
            ingest(bog, (background(i) for i in range(first, first + 256)), ingest_deadline,
                   f"POST /ingest of background rows {first} through {first + 255} within the 25s ingest phase",
                   record_bytes=1024)
        wait_checkpoint(bog, 4100, work_deadline)

        cursor = expect_query(search(work_deadline, LITERAL, 1, page=1), "first snapshot page",
                              [first_row], has_cursor=True)
        third_row = {"ts": START, "line": f"{LITERAL} id=C"}
        ingest(bog, [third_row], work_deadline, "POST /ingest of C between pages")
        expect_query(search(work_deadline, LITERAL, 1, cursor=cursor), "snapshot continuation", [second_row])
        expected_rows = [first_row, second_row, third_row]
        expect_query(search(work_deadline, "é/", 10), "ordinary Unicode query before restart", expected_rows)

    with serving(args, bog, restart=True) as work_deadline:
        expect_query(search(work_deadline, "é/", 10), "ordinary Unicode query after restart", expected_rows)


if __name__ == "__main__":
    run(journey, timeout=110, cleanup=False)
