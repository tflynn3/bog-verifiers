"""Diagnose unreadable parent permissions and recover acknowledged logs."""

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from startup import TIMEOUT, ingest, query, start, stop, storage


def journey(args, bog: Bog):
    if (os.geteuid(), os.getegid()) != (65532, 65532):
        raise RuntimeError("the permissions fixture requires UID/GID 65532:65532")
    deadline = args.deadline - 5  # Reserve four seconds for child reaping and one for fixture cleanup.
    before = {"ts": "2026-01-02T00:00:02Z", "line": "startup before"}
    after = {"ts": "2026-01-02T00:00:01Z", "line": "startup after"}

    with storage(bog, args.workdir) as parent:
        start(bog, deadline)
        ingest(bog, before, deadline)
        stop(bog, deadline)

        parent.chmod(0o100)
        start(bog, deadline, error=(
            "open data directory parent",
            "permission denied",
            "grant the service user read and search access to the parent directory",
        ))
        parent.chmod(0o700)

        start(bog, deadline)
        ingest(bog, after, deadline)
        query(bog, [after, before], deadline)
        stop(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=TIMEOUT, cleanup=False)
