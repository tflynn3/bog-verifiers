"""Find rare incident codes in acknowledged WAL rows across SIGKILL recovery."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import TOTAL_SECONDS, checkpoint, ingest, record, search_codes, serving


END = 12288
HITS = (1024, 12286, 12287)
TIMESTAMP_OVERRIDES = {12287: 12286}


def check_wal(bog, rows, deadline, phase):
    checkpoint(bog, deadline, phase)
    search_codes(bog, END, rows, deadline, phase)


def journey(args, bog: Bog):
    rows = [record(i, HITS, TIMESTAMP_OVERRIDES) for i in HITS]
    with serving(args, bog, crash=True) as deadline:
        ingest(bog, END, HITS, 64, deadline, timestamp_overrides=TIMESTAMP_OVERRIDES)
        check_wal(bog, rows, deadline, "before crash")

    with serving(args, bog) as deadline:
        check_wal(bog, rows, deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
