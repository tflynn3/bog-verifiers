"""Diagnose exhausted tmpfs blocks during normal startup and retry after freeing space."""

import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from startup import CLEANUP_RESERVE, check_storage, expect_failed_json, ingest, query, start, stop, storage, time_left

ROW = {
    "ts": "2026-01-02T00:00:01Z",
    "line": '192.0.2.41 - - [02/Jan/2026:00:00:01 +0000] "GET /health HTTP/1.1" 200 17',
}


def available_blocks(path, deadline):
    result = subprocess.run(["stat", "-f", "-c", "%T %a %S", "--", str(path)],
                            check=True, capture_output=True, text=True, timeout=time_left(deadline, 5))
    kind, blocks, block_size = result.stdout.split()
    if kind != "tmpfs":
        raise RuntimeError(f"ENOSPC fixture requires tmpfs at {path}, found {kind}")
    return int(blocks), int(block_size)


def fill(filler, deadline):
    blocks, block_size = available_blocks(filler.parent, deadline)
    if blocks <= 0:
        raise RuntimeError("ENOSPC fixture has no available blocks before fallocate")
    subprocess.run(["fallocate", "-l", str(blocks * block_size), "--", str(filler)],
                   check=True, capture_output=True, timeout=time_left(deadline, 8))
    remaining, _ = available_blocks(filler.parent, deadline)
    if remaining != 0:
        raise RuntimeError(f"ENOSPC fixture has {remaining} available blocks after fallocate")


def journey(args, bog: Bog):
    deadline = args.deadline - CLEANUP_RESERVE
    root = os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm"
    with storage(bog, root) as parent:
        check_storage(bog, deadline)
        filler = parent / "filler"
        fill(filler, deadline)
        expect_failed_json(
            bog, deadline, reason="insufficient_space", operation="prepare_bootstrap_wal",
            next_step="Free space on the data filesystem and retry.",
        )
        filler.unlink()

        start(bog, deadline)
        ingest(bog, deadline, ROW)
        query(bog, deadline, ROW)
        stop(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=55, cleanup=False)
