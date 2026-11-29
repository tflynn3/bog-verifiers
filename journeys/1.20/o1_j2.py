"""Find a rare incident code in committed WAL across recovery from SIGKILL."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import TOTAL_SECONDS, checkpoint, ingest, record, search, serving


END = 12288
HITS = (1024, 12287)


def check_wal(bog, rows, deadline, phase):
    checkpoint(bog, deadline, phase)
    search(bog, END, "E7142AX", rows, deadline, phase)
    search(bog, END, "E7142BX", (), deadline, phase)


def journey(args, bog: Bog):
    rows = [record(i, HITS) for i in HITS]
    with serving(args, bog, crash=True, health_request_timeout=1) as deadline:
        ingest(bog, END, HITS, 64, deadline)
        check_wal(bog, rows, deadline, "before crash")

    with serving(args, bog, health_request_timeout=1) as deadline:
        check_wal(bog, rows, deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
