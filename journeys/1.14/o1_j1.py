"""Find rare three-byte markers in checkpointed history before and after restart."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import TOTAL_SECONDS, checkpoint, ingest, queries, serving


def journey(args, bog: Bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure Bog VmHWM")
    bog.extra_args.append("-query-work-budget=4194304")
    with serving(args, bog) as deadline:
        ingest(bog, 20480, 512, 25, deadline)
        checkpoint(bog, deadline, minimum=16384, poll_seconds=20)
        queries(bog, 16384, deadline, "before restart")

    with serving(args, bog, restart=True) as deadline:
        checkpoint(bog, deadline, minimum=16384)
        queries(bog, 16384, deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
