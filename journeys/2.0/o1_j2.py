"""Verify all committed rows even when v1.23.0 refuses the paginated query."""

import sys
import time
from itertools import chain, repeat
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run
from upgrade import (
    END, HTTP_SECONDS, START, check_export, cursor_headers, encode_rows, expect_wire_size,
    export_stopped, ingest, json_object, ordinary_query, pause, query, row, serving, setup,
    stamp, stopped_copies, within,
)

DUPLICATE = row(START, "systemd: session closed")
BATCHES = 257
BATCH_SIZE = 2_000


def wait_checkpoint(bog, deadline):
    deadline = within(deadline, 10)
    expected = "v1.23.0 GET /checkpointz to report rows > 0 within 10s"
    observed = "no checkpoint response"
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            status, _, body = bog.request("GET", "/checkpointz", timeout=min(HTTP_SECONDS, remaining))
        except JourneyFailed as failure:
            observed = str(failure).partition("; observed ")[2]
        else:
            rows = json_object(body).get("rows")
            if status == 200 and type(rows) is int and rows > 0 and time.monotonic() <= deadline:
                return
            observed = f"HTTP {status} with body {body[:120]!r}"
        pause(deadline, 0.1)
    expect(False, expected, observed)


def journey(args, upgraded: Bog):
    original, work, deadline = setup(args, upgraded)
    duplicate_batch = encode_rows([DUPLICATE]) * BATCH_SIZE
    controls = [row(stamp(1, i), "api INFO req=%03d path=/jobs/%03d" % (i, i)) for i in range(60)]
    control_batch = encode_rows(controls)
    expect_wire_size(BATCHES * len(duplicate_batch) + len(control_batch), 32_386_500)
    with serving(original, deadline):
        ingest_deadline = within(deadline, 30)
        for i in range(1, BATCHES + 1):
            ingest(original, ingest_deadline, duplicate_batch, f"v1.23.0 duplicate batch {i}")
        ingest(original, ingest_deadline, control_batch, "v1.23.0 control batch")
        wait_checkpoint(original, deadline)

        status, headers, body = query(original, deadline, START, END, page=1, limit=1000, timeout=20)
        cursors = cursor_headers(headers)
        expect(status == 503 and body == b"query work budget exhausted\n" and not cursors,
               "v1.23.0 paginated GET /query to return HTTP 503 with 'query work budget exhausted\\n' and no Bog-Next-Cursor",
               f"HTTP {status}, body {body[:120]!r}, Bog-Next-Cursor {repr(cursors)[:80]}")

    stopped_copies(original, work, deadline)
    reference = export_stopped(upgraded.binary, work, deadline, 14)
    check_export(reference, chain(repeat(DUPLICATE, BATCHES * BATCH_SIZE), controls), deadline)
    with serving(upgraded, deadline, reference=reference, rows=514060, startup=20):
        ordinary_query(upgraded, deadline, START, END, 3, [DUPLICATE] * 3, "duplicate range")
        ordinary_query(upgraded, deadline, END, stamp(2), 100, controls, "control range")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
