"""Diagnose exhausted filesystem blocks and recover a row after freeing space."""

import errno
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from storage_check import START, check_storage, ingest, query, start, stop, storage_fixture, time_left

ROW = {"ts": START, "line": "kernel WARN device=vda io_retry=3"}
MIB = 1024**2


def filesystem(path, deadline):
    result = subprocess.run(["stat", "-f", "-c", "%T %S %b %a %d", "--", str(path)],
                            check=True, capture_output=True, text=True, timeout=time_left(deadline, 5))
    kind, block_size, blocks, available, inodes = result.stdout.split()
    return kind, int(block_size) * int(blocks), int(available), int(inodes)


def fill(filler, deadline):
    chunk = bytes(MIB)
    timeout_message = "ENOSPC fixture did not fill within 15s"

    def expire(signum, frame):
        raise TimeoutError(timeout_message)

    previous = signal.signal(signal.SIGALRM, expire)
    try:
        seconds = time_left(deadline, 15)
        finish = time.monotonic() + seconds
        signal.setitimer(signal.ITIMER_REAL, seconds)
        with filler.open("xb", buffering=0) as stream:
            try:
                while True:
                    os.write(stream.fileno(), chunk)
            except OSError as exc:
                if exc.errno != errno.ENOSPC:
                    raise
        if time.monotonic() > finish:
            raise TimeoutError(timeout_message)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def journey(args, bog: Bog):
    deadline = args.deadline
    root = Path(os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm").resolve()
    kind, size, _, _ = filesystem(root, deadline)
    if kind != "tmpfs" or not 0 < size <= 128 * MIB or not os.access(root, os.W_OK | os.X_OK):
        raise RuntimeError(f"ENOSPC fixture requires a writable tmpfs of at most 128 MiB at {root}")

    with storage_fixture(bog, root) as checks:
        start(bog, deadline)
        ingest(bog, deadline, ROW)
        stop(bog, deadline)

        filler = bog.data_dir.with_name("filler")
        fill(filler, deadline)
        _, _, blocks, inodes = filesystem(bog.data_dir, deadline)
        if blocks != 0 or inodes < 3:
            raise RuntimeError(f"ENOSPC fixture needs zero available blocks and at least three free inodes, "
                               f"found {blocks} available blocks and {inodes} free inodes")
        check_storage(bog, deadline, checks, failure={
            "reason": "insufficient_space",
            "operation": "write_scratch_file",
            "next_step": "Free space on the data filesystem and retry.",
        })

        filler.unlink()
        check_storage(bog, deadline, checks)
        start(bog, deadline)
        query(bog, deadline, ROW)
        stop(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
