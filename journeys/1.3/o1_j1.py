"""Recover raw search at zero free blocks and resume event search and durable ingest."""

import signal
import sys
import time
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run
from full_disk import (CLEANUP, END, START, TIMEOUT, decode_rows, encode_row, expect_status, fill_disk,
                       ingest, match_row, start, stop, time_left, tmpfs_bog)

ROWS = [
    {"ts": "2026-01-02T00:00:01Z", "line": '192.0.2.1 - - [02/Jan/2026:00:00:01 +0000] "GET /login HTTP/1.1" 200 123'},
    {"ts": "2026-01-02T00:00:02Z", "line": "Jan 2 00:00:02 host kernel: disk vda retry"},
    {"ts": "2026-01-02T00:00:03Z", "line": "worker WARN job=77 queue=mail"},
    {"ts": "2026-01-02T00:00:04Z", "line": "worker INFO job=78 queue=mail"},
]
EVENT_PATH = "/events?" + urlencode({
    "start": START, "end": END, "class_uid": 4002, "http_request.url.path": "/login",
}, safe=":")
EXPECTED_EVENT_FIELDS = {
    "class_uid": 4002,
    "src_endpoint.ip": "192.0.2.1",
    "http_request.http_method": "GET",
    "http_request.url.path": "/login",
    "http_response.code": 200,
}


def query(bog, rows, active, phase):
    status, _, body = bog.query_response(START, END, timeout=time_left(active, 3))
    expect_status(status, body, 200, phase)
    records = decode_rows(body, phase)
    expect(len(records) == len(rows), f"{phase} to return exactly {len(rows)} rows", f"{len(records)} rows")
    for index, (actual, wanted) in enumerate(zip(records, rows), 1):
        match_row(actual, wanted, phase, index)


def event_field(event, path):
    for key in path.split("."):
        event = event.get(key) if isinstance(event, dict) else None
    return event


def check_event(body, phase):
    records = decode_rows(body, phase)
    expect(len(records) == 1 and isinstance(records[0], dict),
           f"{phase} to return one event record", f"{len(records)} records, first {records[:1]!r}"[:130])
    record = records[0]
    match_row({key: record.get(key) for key in ROWS[0]}, ROWS[0], phase, 1)
    for path, wanted in EXPECTED_EVENT_FIELDS.items():
        actual = event_field(record.get("event"), path)
        expect(type(actual) is type(wanted) and actual == wanted, f"{phase} to return event.{path}={wanted!r}",
               f"event.{path}={repr(actual)[:80]}")


def wait_for_events(bog, deadline):
    phase = "GET /events after freeing space"
    observed = "no response"
    while (remaining := deadline - time.monotonic()) > 0:
        status, _, body = bog.request("GET", EVENT_PATH, timeout=min(3, remaining))
        try:
            expect_status(status, body, 200, phase)
            check_event(body, phase)
            if time.monotonic() <= deadline:
                return
            observed = "matching event arrived after the recovery deadline"
        except JourneyFailed as exc:
            assertion, _, result = str(exc).partition("; observed ")
            observed = f"{result} ({assertion.removeprefix('expected ')})"
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    expect(False, f"{phase} in the same process to return the mapped login event within 12s", observed)


def journey(args, bog: Bog):
    active = args.deadline - CLEANUP
    # Escape one slash to reach the specified wire size with the original decoded line.
    seed = encode_row(ROWS[0]).replace(b"/", b"\\/", 1) + b"".join(map(encode_row, ROWS[1:3]))
    fourth = encode_row(ROWS[3])
    if (len(seed), len(fourth)) != (266, 69):
        raise RuntimeError("ingest fixture byte counts differ from the release criteria")

    with tmpfs_bog(args, bog, active) as filler:
        start(bog, active, 3)
        ingest(bog, seed, time_left(active, 3), "for the seed batch")
        stop(bog, active)

        fill_disk(filler, active)
        start(bog, active, 3)
        query(bog, ROWS[:3], active, "GET /query after the full-disk restart")
        status, _, body = bog.request("GET", EVENT_PATH, timeout=time_left(active, 3))
        expect_status(status, body, 503, "GET /events while the disk is full", error=b"event index unavailable\n")
        ingest(bog, fourth, time_left(active, 3), "while the disk is full", status=503, error=b"disk full\n")

        filler.unlink()
        wait_for_events(bog, min(active, time.monotonic() + 12))
        ingest(bog, fourth, time_left(active, 3), "after freeing space")
        stop(bog, active, signal.SIGKILL, 2, -signal.SIGKILL)
        start(bog, active, 3)
        query(bog, ROWS, active, "GET /query after restarting from SIGKILL")
        stop(bog, active)


if __name__ == "__main__":
    run(journey, timeout=TIMEOUT, cleanup=False)
