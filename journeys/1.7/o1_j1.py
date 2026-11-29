"""Check the locked and available states, default output, and row recovery."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from storage_check import START, check_storage, ingest, query, start, stop, storage_fixture, time_left

ROW = {"ts": START, "line": "api INFO request=417 path=/orders status=200"}


def journey(args, bog: Bog):
    deadline = args.deadline
    with storage_fixture(bog, args.workdir) as checks:
        start(bog, deadline)
        ingest(bog, deadline, ROW)
        check_storage(bog, deadline, checks, failure={
            "reason": "directory_locked",
            "operation": "lock_data_directory",
            "next_step": "Stop the Bog process using this directory and retry.",
        })
        status, _, _ = bog.request("GET", "/healthz", timeout=time_left(deadline, 2))
        expect(status == 200, "the running server's GET /healthz to return HTTP 200", f"HTTP {status}")
        stop(bog, deadline)

        check_storage(bog, deadline, checks)
        check_storage(bog, deadline, checks, human=True)

        start(bog, deadline)
        query(bog, deadline, ROW)
        stop(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=55, cleanup=False)
