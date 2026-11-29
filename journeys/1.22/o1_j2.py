"""Find nine-byte and longer incident codes among acknowledged rows after SIGKILL."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import TOTAL_SECONDS, checkpoint, ingest, record, search_codes, serving


END = 12288
HITS = (1024, 12286, 12287)
TIMESTAMP_OVERRIDES = {12287: 12286}


def check_acknowledged(bog, rows, deadline, phase):
    checkpoint(bog, deadline, phase)
    search_codes(bog, END, rows, deadline, phase)


def journey(args, bog: Bog):
    rows = [record(i, HITS, TIMESTAMP_OVERRIDES) for i in HITS]
    with serving(args, bog, crash=True) as deadline:
        ingest(bog, 128, 96, HITS, TIMESTAMP_OVERRIDES, deadline)
        check_acknowledged(bog, rows, deadline, "before SIGKILL")

    with serving(args, bog) as deadline:
        check_acknowledged(bog, rows, deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
