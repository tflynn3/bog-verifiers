"""Upgrade from a v0.2.0 checkpoint and recover both days after a crash."""

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from support import (
    SYSTEM, SYSTEM_BYTES, SYSTEM_ROWS, check_recovered_checkpoint, ingest, query_all, require_linux,
    serving, wait_checkpoint,
)

V02_BINARY = Path(__file__).resolve().parents[2] / "bog-v0.2.0"


def journey(args, bog: Bog):
    require_linux()
    if not V02_BINARY.is_file() or not os.access(V02_BINARY, os.X_OK):
        raise RuntimeError(f"bundled executable is missing: {V02_BINARY}")
    bog.binary = str(V02_BINARY)
    with serving(bog, args.deadline, 8, measure=False):
        ingest(bog, args.deadline, 1, SYSTEM_ROWS, SYSTEM, SYSTEM_BYTES)
    with serving(bog, args.deadline, 8, measure=False):
        pass
    bog.binary = args.bog
    with serving(bog, args.deadline, 8, crash=True):
        acknowledged = ingest(bog, args.deadline, 2, SYSTEM_ROWS, SYSTEM, SYSTEM_BYTES)
        selected = wait_checkpoint(bog, args.deadline, acknowledged, 2 * SYSTEM_ROWS, 91_800)
    with serving(bog, args.deadline, 8):
        check_recovered_checkpoint(bog, args.deadline, selected)
        for day in (1, 2):
            query_all(bog, args.deadline, day, SYSTEM_ROWS, SYSTEM)
        query_all(bog, args.deadline, 2, SYSTEM_ROWS, SYSTEM, contains="sshd")


if __name__ == "__main__":
    run(journey, timeout=110, cleanup=False)
