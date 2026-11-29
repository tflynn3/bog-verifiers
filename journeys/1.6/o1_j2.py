"""Diagnose parent and data directory permissions before starting the server."""

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from storage_check import check_storage, storage_parent


def journey(args, bog: Bog):
    if os.geteuid() != 65532:
        raise RuntimeError("the storage permissions fixture requires UID 65532")

    with storage_parent(args.workdir, bog) as parent:
        data_dir = parent / "data"
        data_dir.mkdir(mode=0o700)
        data_dir.chmod(0o700)

        parent.chmod(0o300)
        try:
            check_storage(bog, data_dir, errors=(
                "open data directory parent",
                "grant the service user read and search access to the parent directory",
            ))
        finally:
            parent.chmod(0o700)

        data_dir.chmod(0o500)
        try:
            check_storage(bog, data_dir, errors=(
                "write data directory",
                "grant the service user write and search access to the data directory",
            ))
        finally:
            data_dir.chmod(0o700)

        check_storage(bog, data_dir)


if __name__ == "__main__":
    run(journey, timeout=40, cleanup=False)
