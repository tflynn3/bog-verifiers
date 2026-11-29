"""Public HTTP and lifecycle checks for the 1.11 capture journeys."""

import json
import sys
import time
from contextlib import contextmanager

from lib import JourneyFailed, expect, query_difference


def time_left(deadline, cap, expected):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, expected, "deadline expired")
    return min(remaining, cap)


@contextmanager
def serving(bog, *, work_seconds, request_seconds, total_seconds):
    launched = time.monotonic()
    work_deadline = launched + work_seconds
    total_deadline = launched + total_seconds
    try:
        bog.start(timeout=8, request_timeout=request_seconds)
        yield work_deadline, time.monotonic()
        expect(time.monotonic() <= work_deadline,
               f"journey work to finish within {work_seconds}s of launch", "deadline expired")
    finally:
        if bog.proc is not None:
            expected = "Bog to exit 0 and be reaped within 4s of SIGTERM"
            try:
                timeout = max(0, min(4, total_deadline - 2 - time.monotonic()))
                code = bog.stop(timeout=timeout)
            except JourneyFailed as term_error:
                try:
                    bog.kill(timeout=max(0, min(2, total_deadline - time.monotonic())))
                except JourneyFailed as kill_error:
                    expect(False, expected, f"SIGTERM and SIGKILL reap timed out ({kill_error})")
                observed = str(term_error).partition("; observed ")[2]
                expect(False, expected, f"{observed}; reaped during cleanup with exit {bog.proc.returncode}")
            # A health, request, or memory failure can already explain a dead server.
            if code is not None or sys.exc_info()[0] is None:
                expect(code == 0, expected, f"exit {bog.proc.returncode}")
    expect(time.monotonic() <= total_deadline,
           f"journey to finish within {total_seconds}s of launch", "deadline expired")


def response(result, phase, status, body=None):
    actual_status, headers, actual_body = result
    expected = f"{phase} to return HTTP {status}"
    if body is not None:
        expected += f" with body {body!r}"
    expect(actual_status == status and (body is None or actual_body == body), expected,
           f"HTTP {actual_status} with body {actual_body[:120]!r}")
    return headers, actual_body


def header(headers, name):
    return next((value for key, value in headers.items() if key.lower() == name.lower()), None)


def expect_rows(result, phase, rows, *, has_cursor=False):
    headers, body = response(result, phase, 200)
    try:
        actual = [json.loads(line.decode("utf-8")) for line in body.splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{phase} to return UTF-8 NDJSON records", repr(exc))
    expect(len(actual) == len(rows), f"{phase} to return {len(rows)} rows", f"{len(actual)} rows")
    for number, (wanted, got) in enumerate(zip(rows, actual), 1):
        if wanted != got:
            expect(False, f"{phase} row {number} to match the original timestamp and line",
                   query_difference(wanted, got))
    cursor = header(headers, "Bog-Next-Cursor")
    if has_cursor:
        expect(bool(cursor), f"{phase} to include a nonempty Bog-Next-Cursor", repr(cursor))
    else:
        expect(cursor is None, f"{phase} to omit Bog-Next-Cursor", repr(cursor)[:120])
    return cursor


def fill_slots(open_walk, first_row):
    cursors = []
    for number in range(1, 65):
        phase = f"walk {number} opening"
        cursor = expect_rows(open_walk(), phase, [first_row], has_cursor=True)
        expect(cursor not in cursors, f"{phase} to return a distinct cursor", "a previously issued cursor")
        cursors.append(cursor)
    return cursors


def expect_full(result, phase):
    headers, _ = response(result, phase, 503, b"query capacity exhausted\n")
    cursor = header(headers, "Bog-Next-Cursor")
    expect(cursor is None, f"{phase} to omit Bog-Next-Cursor", repr(cursor)[:120])
