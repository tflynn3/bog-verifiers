"""Diagnose a read-only existing WAL and recover the acknowledged row."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from startup import check_storage, failed_start, ingest, query, start, stop, storage, storage_mode

ROW = {"ts": "2026-01-02T00:00:01Z", "line": "checkout INFO request=41 path=/orders created"}


def journey(args, bog: Bog):
    with storage(args, bog) as deadline:
        start(bog, deadline)
        ingest(bog, deadline, ROW)
        stop(bog, deadline)

        storage_mode(bog, "bog.wal", 0o400)
        check_storage(bog, deadline)
        err = failed_start(bog, deadline)
        expect(str(bog.data_dir).encode() in err,
               f"startup stderr to name {str(bog.data_dir)!r}", repr(err[:240]))
        for phrase in ("open existing WAL", "restore owner read and write access on bog.wal"):
            expect(phrase.lower().encode() in err.lower(),
                   f"startup stderr to contain {phrase!r} (case-insensitive)", repr(err[:240]))
        failed_start(
            bog, deadline, operation="open_existing_wal",
            next_step="Restore owner read and write access on bog.wal, then retry.",
        )

        storage_mode(bog, "bog.wal", 0o600)
        start(bog, deadline)
        query(bog, deadline, [ROW])
        stop(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
