"""Walk checkpointed history and its acknowledged suffix after a full-disk restart."""

import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from full_disk import (CLEANUP, END, START, TIMEOUT, decode_rows, encode_row, expect_status, fill_disk,
                       ingest, match_row, start, stop, time_left, tmpfs_bog)

ROW_COUNT = 9_216
BATCH_ROWS = 1_536
LINE_BYTES = 2_004
TOTAL_BYTES = 18_874_368
WAL_KIB = 18_432
TAIL = {"ts": "2026-01-02T00:00:50Z", "line": "worker INFO job=9220 queue=mail"}


def row(i):
    seconds, milliseconds = divmod(i, 1000)
    stamp = f"2026-01-02T00:00:{seconds:02d}.{milliseconds:03d}Z"
    if i % 3 == 0:
        prefix = f"api INFO request={i} path=/orders/{i % 79}"
    elif i % 3 == 1:
        prefix = f"access src=192.0.2.{1 + i % 254} method=GET path=/items/{i % 97} status=200"
    else:
        prefix = f"kernel WARN dev=vd{i % 4} block={i} io_retry"
    parts = [prefix]
    length = len(prefix)
    j = 0
    while length < LINE_BYTES:
        hop = f" hop={j} peer=10.0.{(i + j) % 31}.{1 + (i + 7 * j) % 254} route=/svc/{(i + j) % 83}"
        parts.append(hop)
        length += len(hop)
        j += 1
    return {"ts": stamp, "line": "".join(parts)[:LINE_BYTES]}


def wait_for_wal_retirement(data_dir, deadline):
    expected = f"du -sk on Bog's data directory to report below {WAL_KIB} KiB within 20s"
    observed = "no disk usage measurement"
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            result = subprocess.run(["du", "-sk", str(data_dir)], capture_output=True, timeout=remaining)
        except subprocess.TimeoutExpired:
            expect(False, expected, "du -sk timed out")
        if result.returncode == 0:
            allocated = int(result.stdout.split()[0])
            if allocated < WAL_KIB and time.monotonic() <= deadline:
                return
            observed = f"du -sk reported {allocated} KiB"
        else:
            observed = f"du -sk exited {result.returncode} with stderr {result.stderr[:100]!r}"
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    expect(False, expected, observed)


def walk(bog, rows, deadline):
    expected = "the full-disk GET /query cursor walk to finish within 25s"
    cursor = None
    offset = 0
    while True:
        phase = f"GET /query on the full disk after {offset} rows"
        status, headers, body = bog.query_response(
            START, END, limit=1000, page=1 if cursor is None else None, cursor=cursor,
            timeout=time_left(deadline, 4, expected),
        )
        expect_status(status, body, 200, phase)
        actual = decode_rows(body, phase)
        expect(len(actual) <= 1000, f"{phase} to honor limit=1000", f"{len(actual)} rows")
        expect(offset + len(actual) <= len(rows), f"the cursor walk to return exactly {len(rows)} rows",
               f"at least {offset + len(actual)} rows")
        for index, record in enumerate(actual, offset):
            match_row(record, rows[index], "GET /query on the full disk", index + 1)
        offset += len(actual)
        time_left(deadline, 4, expected)
        cursor = next((value for name, value in headers.items() if name.lower() == "bog-next-cursor"), None)
        if cursor is None:
            break
        expect(bool(cursor), "Bog-Next-Cursor to contain a continuation token", "an empty header")
    expect(offset == len(rows), f"the cursor walk to return exactly {len(rows)} rows", f"{offset} rows")


def journey(args, bog: Bog):
    active = args.deadline - CLEANUP
    rows = [row(i) for i in range(ROW_COUNT)]
    tail_body = encode_row(TAIL)
    if len(tail_body) != 71:
        raise RuntimeError("the ingest suffix fixture must be 71 bytes")

    with tmpfs_bog(args, bog, active) as filler:
        start(bog, active, 4)
        wire_bytes = 0
        for first in range(0, ROW_COUNT, BATCH_ROWS):
            payload = b"".join(map(encode_row, rows[first:first + BATCH_ROWS]))
            wire_bytes += len(payload)
            ingest(bog, payload, time_left(active, 4), f"for batch {first // BATCH_ROWS + 1} of 6")
        if wire_bytes != TOTAL_BYTES:
            raise RuntimeError(f"the ingest fixture has {wire_bytes} bytes, expected {TOTAL_BYTES}")
        wait_for_wal_retirement(bog.data_dir, min(active, time.monotonic() + 20))
        ingest(bog, tail_body, time_left(active, 4), "for the post-checkpoint row")
        stop(bog, active)

        fill_disk(filler, active)
        start(bog, active, 4)
        walk(bog, rows + [TAIL], min(active, time.monotonic() + 25))
        stop(bog, active)


if __name__ == "__main__":
    run(journey, timeout=TIMEOUT, cleanup=False)
