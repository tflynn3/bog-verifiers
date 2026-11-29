"""Distinguish missing parent read access from missing data directory write access."""

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from storage_check import check_storage, query, start, stop, storage_fixture


def journey(args, bog: Bog):
    if os.geteuid() != 65532:
        raise RuntimeError("the storage permissions fixture requires UID 65532")

    deadline = args.deadline
    with storage_fixture(bog, args.workdir) as checks:
        parent = bog.data_dir.parent
        parent.chmod(0o300)
        try:
            check_storage(bog, deadline, checks, failure={
                "reason": "parent_access_denied",
                "operation": "open_data_directory_parent",
                "next_step": "Grant the service user read and search access to the parent directory and retry.",
            })
        finally:
            parent.chmod(0o700)

        bog.data_dir.chmod(0o500)
        try:
            check_storage(bog, deadline, checks, failure={
                "reason": "data_directory_access_denied",
                "operation": "write_data_directory",
                "next_step": "Grant the service user write and search access to the data directory and retry.",
            })
        finally:
            bog.data_dir.chmod(0o700)

        check_storage(bog, deadline, checks)
        start(bog, deadline)
        query(bog, deadline)
        stop(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=55, cleanup=False)
