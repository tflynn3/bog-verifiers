"""Diagnose an unreadable data directory parent and recover the acknowledged row."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from startup import CLEANUP_RESERVE, expect_failed_json, ingest, query, start, stop, storage

# The specified row encodes to 128 bytes as compact JSON plus LF.
ROW = {
    "ts": "2026-01-02T00:00:02Z",
    "line": "Jan 2 00:00:02 node1 sshd[2711]: Failed password for ana from 192.0.2.42 port 41123 ssh2",
}


def journey(args, bog: Bog):
    deadline = args.deadline - CLEANUP_RESERVE
    with storage(bog, args.workdir) as parent:
        start(bog, deadline)
        ingest(bog, deadline, ROW)
        stop(bog, deadline)

        parent.chmod(0o300)
        expect_failed_json(
            bog, deadline, reason="parent_access_denied", operation="open_data_directory_parent",
            next_step="Grant the service user read and search access to the parent directory and retry.",
        )
        parent.chmod(0o700)

        start(bog, deadline)
        query(bog, deadline, ROW)
        stop(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
