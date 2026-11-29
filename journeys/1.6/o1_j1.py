"""Check storage offline and recover a previously acknowledged row."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from storage_check import check_storage, stop, storage_parent

START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"
PAYLOAD = b'{"ts":"2026-01-02T00:00:00Z","line":"storage-ready"}\n'
PASS_LINE = ("storage check passed: directory lock, file sync, data directory sync, "
             "parent directory sync, atomic replace, renameat2(RENAME_NOREPLACE)")


def journey(args, bog: Bog):
    with storage_parent(args.workdir, bog) as parent:
        bog.data_dir = parent / "data"
        bog.start(timeout=10)
        status, _, _ = bog.request("POST", "/ingest", PAYLOAD,
                                   {"Content-Type": "application/x-ndjson"}, timeout=3)
        expect(status == 204, "POST /ingest to return HTTP 204", f"HTTP {status}")
        stop(bog)

        check_storage(bog, bog.data_dir, exact_stdout=PASS_LINE)

        bog.restart(timeout=10)
        bog.expect_query(START, END, [{"ts": START, "line": "storage-ready"}], limit=10, timeout=3)
        stop(bog)


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
