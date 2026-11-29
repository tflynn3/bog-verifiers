"""Find rare three-byte markers in the committed WAL before and after a crash."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import TOTAL_SECONDS, checkpoint, ingest, queries, serving


def journey(args, bog: Bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure Bog VmHWM")
    bog.extra_args.append("-query-work-budget=4194304")
    with serving(args, bog, crash=True) as deadline:
        ingest(bog, 12288, 64, 30, deadline, euro=True)
        checkpoint(bog, deadline)
        queries(bog, 12288, deadline, "before crash", euro=True)

    with serving(args, bog, restart=True) as deadline:
        checkpoint(bog, deadline)
        queries(bog, 12288, deadline, "after restart", euro=True)


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
