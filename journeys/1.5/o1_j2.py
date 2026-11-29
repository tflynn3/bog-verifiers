"""Diagnose full-disk startup and ingest after freeing space."""

import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from startup import TIMEOUT, ingest, query, start, stop, storage, time_left


def filesystem(path, deadline):
    result = subprocess.run(["stat", "-f", "-c", "%T %a %S %b", str(path)], check=True,
                            capture_output=True, text=True, timeout=time_left(deadline, 8))
    kind, available, block_size, total = result.stdout.split()
    return kind, int(available), int(block_size), int(total)


def fill_disk(filler, deadline):
    deadline = min(deadline, time.monotonic() + 8)
    _, available, block_size, _ = filesystem(filler.parent, deadline)
    if available <= 0:
        raise RuntimeError("ENOSPC fixture had no available blocks before fallocate")
    subprocess.run(["fallocate", "-l", str(available * block_size), str(filler)], check=True,
                   capture_output=True, timeout=time_left(deadline, 8))
    _, available, _, _ = filesystem(filler.parent, deadline)
    if available != 0:
        raise RuntimeError(f"ENOSPC fixture needs zero available blocks after fallocate, found {available}")


def journey(args, bog: Bog):
    if (os.geteuid(), os.getegid()) != (65532, 65532):
        raise RuntimeError("the ENOSPC fixture requires UID/GID 65532:65532")
    deadline = args.deadline - 5  # Reserve four seconds for child reaping and one for fixture cleanup.
    root = Path(os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm").resolve()
    kind, _, block_size, total = filesystem(root, deadline)
    if kind != "tmpfs" or not 0 < total * block_size <= 256 * 1024**2:
        raise RuntimeError(f"ENOSPC fixture requires a tmpfs of at most 256 MiB at {root}")
    after = {"ts": "2026-01-02T00:00:03Z", "line": "startup after space freed"}

    with storage(bog, root) as parent:
        filler = parent / "filler"
        fill_disk(filler, deadline)
        start(bog, deadline, error=(
            "initialize writable WAL",
            "no space left on device",
            "free space on the data filesystem and retry",
        ))
        filler.unlink()

        start(bog, deadline)
        ingest(bog, after, deadline)
        query(bog, [after], deadline)
        stop(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=TIMEOUT, cleanup=False)
