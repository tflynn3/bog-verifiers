"""Diagnose denied bootstrap WAL preparation in plain text and JSON."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from startup import CLEANUP_RESERVE, START, expect_failed_json, failed_start, ingest, query, start, stop, storage

ROW = {"ts": START, "line": "service=checkout level=INFO request=41 path=/orders"}


def journey(args, bog: Bog):
    deadline = args.deadline - CLEANUP_RESERVE
    with storage(bog, args.workdir):
        bog.data_dir.chmod(0o500)
        err = failed_start(bog, deadline)
        for phrase in (str(bog.data_dir), "prepare bootstrap WAL",
                       "grant the service user write and search access to the data directory"):
            expect(phrase.encode() in err, f"startup stderr to contain {phrase!r}", repr(err[:240]))

        expect_failed_json(
            bog, deadline, reason="data_directory_access_denied", operation="prepare_bootstrap_wal",
            next_step="Grant the service user write and search access to the data directory and retry.",
        )

        bog.data_dir.chmod(0o700)
        start(bog, deadline)
        ingest(bog, deadline, ROW)
        query(bog, deadline, ROW)
        stop(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=45, cleanup=False)
