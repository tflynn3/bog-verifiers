"""Find a rare incident code in checkpointed history across a clean restart."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import TOTAL_SECONDS, checkpoint, ingest, record, search, serving


END = 16384
HITS = (1024, 12000, 16384)


def check_history(bog, rows, deadline, phase, poll_seconds):
    checkpoint(bog, deadline, phase, minimum=END, poll_seconds=poll_seconds)
    search(bog, END, "E7142AX-retry", rows, deadline, phase)
    search(bog, END, "E7142BX-retry", (), deadline, phase)


def journey(args, bog: Bog):
    rows = [record(i, HITS) for i in HITS if i < END]
    with serving(args, bog) as deadline:
        ingest(bog, 20480, HITS, 512, deadline)
        check_history(bog, rows, deadline, "before restart", 25)

    with serving(args, bog) as deadline:
        check_history(bog, rows, deadline, "after restart", 1)


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
