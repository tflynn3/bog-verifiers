"""Diagnose an unreadable commit marker and recover after an abrupt stop."""

import signal
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from startup import failed_start, ingest, query, start, stop, storage, storage_mode, time_left

FIRST = {"ts": "2026-01-02T00:00:01Z", "line": "scheduler WARN job=72 queue=email attempt=2"}
SECOND = {"ts": "2026-01-02T00:00:02Z", "line": "scheduler INFO job=72 queue=email attempt=3 sent"}


def journey(args, bog: Bog):
    with storage(args, bog) as deadline:
        start(bog, deadline)
        ingest(bog, deadline, FIRST)
        code = bog.kill(timeout=time_left(deadline, 2))
        expect(code == -signal.SIGKILL, "Bog to be reaped after SIGKILL", f"exit {bog.proc.returncode}")

        storage_mode(bog, "bog.commit", 0o000)
        failed_start(
            bog, deadline, operation="open_commit_marker",
            next_step="Restore owner read access on bog.commit, then retry.",
        )

        storage_mode(bog, "bog.commit", 0o600)
        start(bog, deadline)
        ingest(bog, deadline, SECOND)
        query(bog, deadline, [FIRST, SECOND])
        stop(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
