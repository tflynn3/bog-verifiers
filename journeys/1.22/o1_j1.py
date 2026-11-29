"""Find nine-byte and longer incident codes in checkpointed history after restart."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import TOTAL_SECONDS, checkpoint, expect_budget_refusal, ingest, record, search_codes, serving


END = 16384
HITS = (0, 12000, 12001, 16384)
TIMESTAMP_OVERRIDES = {12001: 12000}


def check_history(bog, rows, deadline, phase, *, poll_seconds=None):
    checkpoint(bog, deadline, phase, minimum=END, poll_seconds=poll_seconds)
    search_codes(bog, END, rows, deadline, phase)
    expect_budget_refusal(bog, END, deadline, phase)


def journey(args, bog: Bog):
    rows = [record(i, HITS, TIMESTAMP_OVERRIDES) for i in HITS if i < END]
    with serving(args, bog) as deadline:
        ingest(bog, 40, 512, HITS, TIMESTAMP_OVERRIDES, deadline)
        check_history(bog, rows, deadline, "before restart", poll_seconds=25)

    with serving(args, bog) as deadline:
        check_history(bog, rows, deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
