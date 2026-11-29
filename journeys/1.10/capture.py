"""Process and HTTP checks for the 1.10 capture release journeys."""

import json
import os
import re
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlencode

from lib import expect, query_difference


REQUEST_TIMEOUT = 2
TERM_TIMEOUT = 4
KILL_TIMEOUT = 2


def row(second, line):
    return {"ts": f"2026-01-02T00:00:{second:02d}Z", "line": line}


def time_left(deadline, cap):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, "journey steps to finish with time for server cleanup", "deadline expired")
    return min(remaining, cap)


@contextmanager
def private_data(args, bog):
    os.environ.pop("BOG_CAPACITY_CONTROL", None)
    with tempfile.TemporaryDirectory(dir=args.workdir) as directory:
        bog.data_dir = Path(directory).resolve() / "data"
        bog.log_path = bog.data_dir.with_suffix(".log")
        # Reserve both reap windows and time to remove the private directory.
        yield args.deadline - TERM_TIMEOUT - KILL_TIMEOUT - 1


@contextmanager
def serving(bog, deadline):
    previous = bog.proc
    try:
        bog.start(timeout=time_left(deadline, 8), request_timeout=REQUEST_TIMEOUT,
                  create_data_dir=previous is None)
        yield
    finally:
        if bog.proc is not previous:
            try:
                code = bog.stop(timeout=TERM_TIMEOUT)
                observed = (f"already exited with status {bog.proc.returncode} ({bog.log_tail()})"
                            if code is None else f"exit {code}")
                expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM", observed)
            finally:
                bog.kill(timeout=KILL_TIMEOUT)


def expect_response(result, phase, status, body=None):
    actual_status, headers, actual_body = result
    expected = f"{phase} to return HTTP {status}"
    if body is not None:
        expected += f" with body {body!r}"
    expect(actual_status == status and (body is None or actual_body == body), expected,
           f"HTTP {actual_status} with body {actual_body[:150]!r}")
    return headers, actual_body


def ingest(bog, deadline, rows, wire_bytes):
    body = b"".join(json.dumps(record, separators=(",", ":")).encode("utf-8") + b"\n" for record in rows)
    if len(body) != wire_bytes:
        raise RuntimeError(f"ingest fixture has {len(body)} bytes, expected {wire_bytes}")
    result = bog.request("POST", "/ingest", body, {"Content-Type": "application/x-ndjson"},
                         timeout=time_left(deadline, REQUEST_TIMEOUT))
    expect_response(result, f"POST /ingest ({wire_bytes} bytes)", 204)


def query(bog, deadline, *, end, **params):
    return bog.query_response("2026-01-02T00:00:00Z", end,
                              timeout=time_left(deadline, REQUEST_TIMEOUT), **params)


def delete(bog, deadline, phase, status, body, *, cursor=None):
    path = "/query" if cursor is None else "/query?" + urlencode({"cursor": cursor})
    result = bog.request("DELETE", path, timeout=time_left(deadline, REQUEST_TIMEOUT))
    expect_response(result, f"DELETE /query {phase}", status, body)


def next_cursor(headers, phase, has_next):
    cursor = next((value for key, value in headers.items() if key.lower() == "bog-next-cursor"), None)
    if has_next:
        expect(bool(cursor), f"{phase} to include a nonempty Bog-Next-Cursor", repr(cursor))
    else:
        expect(cursor is None, f"{phase} to omit Bog-Next-Cursor", repr(cursor)[:120])
    return cursor


def expect_page(result, phase, rows, *, has_next=False):
    headers, body = expect_response(result, phase, 200)
    try:
        actual = [json.loads(line.decode("utf-8")) for line in body.splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{phase} to return UTF-8 NDJSON records", repr(exc))
    expect(len(actual) == len(rows), f"{phase} to return {len(rows)} rows", f"{len(actual)} rows")
    for index, (got, wanted) in enumerate(zip(actual, rows), 1):
        if isinstance(got, dict) and isinstance(got.get("ts"), str):
            # These timestamps are whole UTC seconds. Accept equivalent zero fractions.
            stamp = re.escape(wanted["ts"][:-1]) + r"(?:\.0{1,9})?(?:Z|\+00:00)"
            if re.fullmatch(stamp, got["ts"]):
                got = dict(got, ts=wanted["ts"])
        if got != wanted:
            expect(False, f"{phase} row {index} to match the original timestamp and line",
                   query_difference(wanted, got))
    return next_cursor(headers, phase, has_next)


def expect_query_error(result, phase, status, body):
    headers, _ = expect_response(result, phase, status, body)
    next_cursor(headers, phase, False)
