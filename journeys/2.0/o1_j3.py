"""Reject changed and truncated references before listening on the upgrade copy."""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from upgrade import (
    END, START, check_export, encode_rows, export_stopped, ingest, ordinary_query, reject_reference,
    row, serving, setup, stopped_copies,
)


def journey(args, upgraded: Bog):
    original, work, deadline = setup(args, upgraded)
    rows = [row(START, line) for line in (
        "api INFO deploy=42", "proxy GET /jobs/42 200", "systemd: worker online",
    )]
    with serving(original, deadline):
        ingest(original, deadline, encode_rows(rows), "v1.23.0 three-row batch")
    stopped_copies(original, work, deadline)
    reference = export_stopped(upgraded.binary, work, deadline, 8)
    check_export(reference, rows, deadline)

    with reference.open("rb") as stream:
        first, second, third = stream
    other = json.loads(second)
    other["line"] = "proxy GET /jobs/42 500"
    changed = work / "changed.ndjson"
    changed.write_bytes(first + encode_rows([other]) + third)
    short = work / "short.ndjson"
    short.write_bytes(first + second)

    reject_reference(upgraded, deadline, changed, row_number=2)
    reject_reference(upgraded, deadline, short, row_number=3)
    with serving(upgraded, deadline, reference=reference, rows=3, startup=12):
        ordinary_query(upgraded, deadline, START, END, None, rows, "verified copy history")


if __name__ == "__main__":
    run(journey, timeout=80, cleanup=False)
