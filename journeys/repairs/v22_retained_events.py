"""Exercise the Bog 2.2 mappings on checkpointed and recent v2.1.0 logs."""

import json
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlencode

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(JOURNEYS), str(JOURNEYS / "2.2"), str(JOURNEYS / "2.0")]
from checks import START, expect_events, request, row
from lib import Bog, expect, run
from upgrade import KILL_SECONDS, TERM_SECONDS, cursor_headers, encode_rows, ingest, serving

BASELINE = JOURNEYS.parent / "bog-v2.1.0"
TOTAL_SECONDS = 115
FILLER_ROWS = 9216
BATCH_ROWS = 1024
ROW_BYTES = 512


def filler_batches():
    start = datetime(2026, 1, 3)
    for first in range(0, FILLER_ROWS, BATCH_ROWS):
        rows, payload = [], bytearray()
        for i in range(first, first + BATCH_ROWS):
            ts = (start + timedelta(seconds=FILLER_ROWS - 1 - i)).isoformat() + "Z"
            template = (
                f"INFO deploy id={i} detail={{p}}",
                f'192.0.2.{1 + i % 250} - - [03/Jan/2026:00:00:00 +0000] "GET /api/{i}/{{p}} HTTP/1.1" 200 12',
                f"systemd[{1 + i % 99}]: Started svc-{i} detail={{p}}",
            )[i % 3]
            record = {"ts": ts, "line": template.format(p="")}
            padding = ROW_BYTES - len(encode_rows([record]))
            record["line"] = template.format(p="x" * padding)
            wire = encode_rows([record])
            if len(wire) != ROW_BYTES:
                raise RuntimeError(f"filler row {i} encoded to {len(wire)} bytes, expected {ROW_BYTES}")
            rows.append(record)
            payload.extend(wire)
        yield rows, bytes(payload)


def checkpoint_rows(bog, deadline):
    _, body = request(bog, deadline, "GET", "/checkpointz", 200)
    try:
        count = json.loads(body)["rows"]
    except (ValueError, TypeError, KeyError, RecursionError):
        expect(False, "GET /checkpointz to report a checkpoint row count", repr(body[:160]))
    expect(type(count) is int and count >= 0, "a nonnegative integer checkpoint row count", repr(count))
    return count


def wait_for_checkpoint(bog, deadline):
    until = min(deadline, time.monotonic() + 20)
    count = 0
    while time.monotonic() < until:
        count = checkpoint_rows(bog, until)
        if count >= 2 and time.monotonic() <= until:
            return
        time.sleep(max(0, min(0.1, until - time.monotonic())))
    expect(False, "at least 2 checkpoint rows within 20s", f"{count} rows")


def expect_history(bog, deadline, wanted):
    bounds = {"start": START, "end": "2026-01-04T00:00:00Z", "limit": 1000}
    params = {"page": 1}
    seen_cursors = set()
    offset = 0
    while True:
        headers, body = request(bog, deadline, "GET", "/query?" + urlencode(bounds | params), 200)
        lines = body.splitlines()
        expect(len(lines) <= bounds["limit"], "GET /query to respect limit=1000", f"{len(lines)} rows")
        for line in lines:
            expect(offset < len(wanted), f"exactly {len(wanted)} raw rows", f"extra row {offset + 1}")
            expected = f"raw row {offset + 1} to match the original timestamp and line"
            try:
                actual = json.loads(line)
            except (ValueError, RecursionError):
                expect(False, expected, repr(line[:160]))
            expect(actual == wanted[offset], expected, repr(actual)[:160])
            offset += 1
        cursors = cursor_headers(headers)
        if not cursors:
            break
        expect(len(cursors) == 1 and cursors[0] and cursors[0] not in seen_cursors,
               "GET /query to supply a fresh next cursor", repr(cursors)[:160])
        seen_cursors.add(cursors[0])
        params = {"cursor": cursors[0]}
    expect(offset == len(wanted), f"exactly {len(wanted)} raw rows", f"{offset} rows")


def expect_mapped_events(bog, deadline, audit, http, ssh):
    expect_events(bog, deadline, 3001, [(audit, {"activity_id": 1})], **{"user.uid": "1001"})
    expect_events(bog, deadline, 4002, [(http, {})], **{"src_endpoint.ip": "192.0.2.8"})
    expect_events(bog, deadline, 3002, [(ssh, {"status_id": 1})], **{"user.name": "ana"})


def journey(args, candidate: Bog):
    if not BASELINE.is_file() or not os.access(BASELINE, os.X_OK):
        raise RuntimeError(f"bundled executable is missing or not executable: {BASELINE}")
    baseline = Bog(BASELINE, args.workdir)
    baseline.data_dir = candidate.data_dir
    baseline.log_path = Path(args.workdir) / "baseline.log"
    deadline = args.deadline - TERM_SECONDS - KILL_SECONDS

    audit = row(1, "type=ADD_USER msg=audit(1767312001.001:31): pid=31 uid=0 auid=1000 ses=4 "
                   "msg='op=adding user id=1001 addr=? res=success'")
    http = row(2, '192.0.2.8 - - [02/Jan/2026:00:00:02 +0000] "GET /old HTTP/1.1" 200 12')
    ssh = row(3, "Jan  2 00:00:03 host sshd[41]: Accepted publickey for ana from 192.0.2.8 port 4222 ssh2")
    filler = []
    with serving(baseline, deadline, startup=15):
        ingest(baseline, deadline, encode_rows([audit, http]), "seed rows on v2.1.0")
        for batch, (rows, payload) in enumerate(filler_batches(), 1):
            ingest(baseline, deadline, payload, f"filler batch {batch} on v2.1.0")
            filler.extend(rows)
        wait_for_checkpoint(baseline, deadline)
        ingest(baseline, deadline, encode_rows([ssh]), "recent sign-in on v2.1.0")
        count = checkpoint_rows(baseline, deadline)
        expect(count < 9219, "fewer than 9219 checkpoint rows", f"{count} rows")
        expect_events(baseline, deadline, 3002, [])
        expect_events(baseline, deadline, 4002, [(http, {})])

    with serving(candidate, deadline, startup=15):
        expect_history(candidate, deadline, [audit, http, ssh, *reversed(filler)])
        expect_mapped_events(candidate, deadline, audit, http, ssh)
    with serving(candidate, deadline, startup=15):
        expect_mapped_events(candidate, deadline, audit, http, ssh)


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS, cleanup=False)
