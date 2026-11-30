"""Verify a stopped v1.23.0 copy, resume intake, and restart the original."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from upgrade import (
    check_export, encode_rows, expect_wire_size, export_stopped, ingest, row,
    serving, setup, stamp, stopped_copies, walk,
)


def history():
    rows = []
    for i in range(4608):
        if i % 3 == 0:
            line = "api INFO req=%06d path=/jobs/%06d ms=%02d msg=réessai" % (i, i, i % 100)
        elif i % 3 == 1:
            line = ('192.0.2.%d - - [02/Jan/2026:00:00:00 +0000] "GET /jobs/%06d HTTP/1.1" 200 42'
                    % (1 + i % 250, i))
        else:
            line = "Jan 2 00:00:00 app-%02d systemd[%06d]: worker restarted" % (i % 10, i)
        rows.append(row(stamp(0, (37 * i) % 768), line))
    return rows + rows[:2]


def journey(args, upgraded: Bog):
    original, work, deadline = setup(args, upgraded)
    rows = history()
    # One optional JSON solidus escape per original access-log row gives the specified
    # wire size. The appended duplicates still decode to the same timestamp and line.
    original_wire = encode_rows(rows[:-2]).replace(b"GET /", b"GET \\/")
    wire_rows = original_wire.splitlines(keepends=True) + [encode_rows([record]) for record in rows[-2:]]
    batches = [b"".join(wire_rows[i:i + 800]) for i in range(0, len(rows), 800)]
    expect_wire_size(sum(map(len, batches)), 498_739)
    with serving(original, deadline):
        for i, batch in enumerate(batches, 1):
            ingest(original, deadline, batch, f"v1.23.0 batch {i}")

    stopped_copies(original, work, deadline)
    reference = export_stopped(upgraded.binary, work, deadline, 12)
    # All fixture timestamps use the same precision and zone. Stable sort preserves append order.
    sorted_rows = sorted(rows, key=lambda record: record["ts"])
    check_export(reference, sorted_rows, deadline)

    new_row = row(stamp(2), "upgrade-new")
    with serving(upgraded, deadline, reference=reference, rows=4610, startup=20):
        walk(upgraded, deadline, stamp(10), sorted_rows, "verified copy history")
        ingest(upgraded, deadline, encode_rows([new_row]), "on the verified copy")
    with serving(upgraded, deadline):
        walk(upgraded, deadline, stamp(10), sorted_rows + [new_row], "restarted upgrade history")
    with serving(original, deadline):
        walk(original, deadline, stamp(10), sorted_rows, "restarted v1.23.0 history")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
