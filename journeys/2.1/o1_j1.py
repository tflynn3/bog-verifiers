"""Import two application logs, follow a complete append, and resume after restart."""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from follow import append, file_row, kill_remaining, live_tail, next_row, query_unchanged, query_until, start, stop

A = "2026-01-02T00:00:02.123456789Z api GET /ready status=200"
B = "2026-01-01T19:00:01-05:00 worker deploy=d42 retry=1" + "  "
NEW_A = "2026-01-02T00:00:01.5Z api GET /café id=43"
STOPPED_B = "2026-01-02T00:00:03Z worker deploy=d42 done"


def journey(args, bog: Bog):
    work = Path(args.workdir).resolve()
    a_log, b_log = work / "a.log", work / "b.log"
    append(a_log, A + "\n")
    append(b_log, B + "\n")
    bog.extra_args = ["-follow-file", str(a_log), "-follow-file", str(b_log)]
    initial = [file_row(B), file_row(A)]
    updated = [file_row(B), file_row(NEW_A), file_row(A)]

    try:
        start(bog, first=True)
        query_until(bog, initial, time.monotonic() + 10)
        with live_tail(bog) as tail:
            append(a_log, NEW_A)
            query_unchanged(bog, initial)
            append(a_log, "\n")
            deadline = time.monotonic() + 10
            next_row(tail, file_row(NEW_A), deadline)
            query_until(bog, updated, deadline)
        stop(bog)

        append(b_log, STOPPED_B + "\n")
        start(bog)
        query_until(bog, updated + [file_row(STOPPED_B)], time.monotonic() + 10)
        stop(bog)
    finally:
        kill_remaining(bog.proc)


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
