"""Shared public API and process checks for the 1.13 journeys."""

import json
import re
import signal
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

from lib import JourneyFailed, expect, query_difference


EPOCH = datetime(2025, 1, 1, tzinfo=timezone.utc)
START = "2025-01-01T00:00:00Z"
RARE = "fault=RESET/svc"
BATCH_ROWS = 64
REQUEST_SECONDS = 2
RFC3339 = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.([0-9]{1,9}))?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
    re.IGNORECASE,
)


def timestamp(milliseconds):
    return (EPOCH + timedelta(milliseconds=milliseconds)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def time_left(deadline, expected):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, expected, "deadline expired")
    return remaining


@contextmanager
def serving(args, bog, *, restart=False, crash=False):
    previous = bog.proc
    work_deadline = args.deadline - 6  # Leave up to 4s for SIGTERM and 2s for the fallback.
    try:
        startup = time_left(work_deadline, "journey to have time for startup and cleanup")
        bog.start(timeout=min(12, startup), request_timeout=REQUEST_SECONDS, create_data_dir=not restart)
        yield work_deadline
    finally:
        if bog.proc is not None and bog.proc is not previous:
            failing = sys.exc_info()[0] is not None
            try:
                if crash:
                    code = bog.kill(timeout=2)
                    expect(code == -signal.SIGKILL, "Bog to be killed and reaped within 2s of SIGKILL",
                           f"exit {bog.proc.returncode}")
                else:
                    try:
                        code = bog.stop(timeout=4)
                        observed = f"exit {code}" if code is not None else f"already exited with {bog.proc.returncode}"
                        expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM", observed)
                    except JourneyFailed:
                        bog.kill(timeout=2)
                        raise
            except JourneyFailed:
                if not failing:
                    raise


def ingest(bog, make_row, first, end, deadline):
    for start in range(first, end, BATCH_ROWS):
        stop = min(start + BATCH_ROWS, end)
        records = [(json.dumps(make_row(i), separators=(",", ":"), ensure_ascii=False) + "\n").encode("ascii")
                   for i in range(start, stop)]
        if any(len(record) != 1024 for record in records):
            raise RuntimeError(f"incorrect fixture record size in rows {start} through {stop - 1}")
        expected = f"POST /ingest for rows {start} through {stop - 1} to return HTTP 204 before the ingest deadline"
        status, _, body = bog.request("POST", "/ingest", b"".join(records),
                                      {"Content-Type": "application/x-ndjson"},
                                      timeout=min(REQUEST_SECONDS, time_left(deadline, expected)))
        expect(status == 204, expected, f"HTTP {status} with body {body[:120]!r}")
        time_left(deadline, expected)


def checkpoint(bog, rows, deadline, *, poll=False):
    expected = f"GET /checkpointz to return HTTP 200 with integer rows={rows}"
    if poll:
        expected += " within 25s after ingest"
    observed = "no response before the deadline"
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            status, _, body = bog.request("GET", "/checkpointz", timeout=min(REQUEST_SECONDS, remaining))
        except JourneyFailed as exc:
            if not poll:
                raise
            observed = str(exc).partition("; observed ")[2]
        else:
            try:
                value = json.loads(body) if status == 200 else None
            except (ValueError, RecursionError):
                value = None
            count = value.get("rows") if isinstance(value, dict) else None
            if type(count) is int and count == rows:
                time_left(deadline, expected)
                return
            observed = f"HTTP {status} with body {body[:120]!r}"
        if not poll:
            break
        if bog.proc.poll() is not None:
            observed = f"process exit {bog.proc.returncode} ({observed})"
            break
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    expect(False, expected, observed)


def same_timestamp(actual, expected):
    if not isinstance(actual, str) or (match := RFC3339.fullmatch(actual)) is None:
        return False
    # fromisoformat accepts microseconds. Detect changes in the other digits first.
    if (match[1] or "")[6:].strip("0"):
        return False
    try:
        return datetime.fromisoformat(actual.upper().replace("Z", "+00:00")) == datetime.fromisoformat(
            expected.replace("Z", "+00:00"))
    except (ValueError, OverflowError):
        return False


def expect_query(result, phase, rows, *, has_cursor=False):
    status, headers, body = result
    expect(status == 200, f"{phase} to return HTTP 200", f"HTTP {status} with body {body[:120]!r}")
    cursor = next((value for key, value in headers.items() if key.lower() == "bog-next-cursor"), None)
    if has_cursor:
        expect(bool(cursor and cursor.strip()), f"{phase} to include a nonempty Bog-Next-Cursor", repr(cursor))
    else:
        expect(cursor is None, f"{phase} to omit Bog-Next-Cursor", repr(cursor)[:120])
    if not rows:
        expect(body == b"", f"{phase} to return an empty body", f"{len(body)} bytes")
        return cursor

    try:
        records = [json.loads(line.decode("utf-8")) for line in body.splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{phase} to return UTF-8 NDJSON records", repr(exc))
    expect(len(records) == len(rows), f"{phase} to return {len(rows)} rows", f"{len(records)} rows")
    for index, (actual, wanted) in enumerate(zip(records, rows), 1):
        expected = f"{phase} row {index} to preserve its original timestamp and line"
        expect(isinstance(actual, dict), expected, repr(actual)[:120])
        ts = actual.get("ts")
        expect(same_timestamp(ts, wanted["ts"]), expected, f"timestamp {ts!r} instead of {wanted['ts']!r}"[:120])
        if actual.get("line") != wanted["line"]:
            expect(False, expected, query_difference(wanted, {"ts": wanted["ts"], "line": actual.get("line")}))
    return cursor
