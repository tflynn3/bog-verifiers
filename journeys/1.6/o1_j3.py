"""Check directory lock contention without binding the HTTP address."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from storage_check import check_storage, stop, storage_parent


def journey(args, bog: Bog):
    with storage_parent(args.workdir, bog) as parent:
        bog.data_dir = parent / "A"
        other = parent / "B"
        other.mkdir(mode=0o700)
        other.chmod(0o700)
        address = f"127.0.0.1:{bog.port}"

        bog.start(timeout=10)
        check_storage(bog, bog.data_dir, address=address, errors=(
            "data directory is locked",
            "stop the process using it and retry",
        ))
        check_storage(bog, other, address=address)

        status, _, _ = bog.request("GET", "/healthz", timeout=3)
        expect(status == 200, "the original server's GET /healthz to return HTTP 200", f"HTTP {status}")
        stop(bog)
        check_storage(bog, bog.data_dir, address=address)


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
