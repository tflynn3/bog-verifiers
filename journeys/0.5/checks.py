"""Shared public-API assertions and process deadlines for release 0.5."""

import json
import time
from contextlib import contextmanager
from urllib.parse import urlencode

from lib import JourneyFailed, expect


START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"
HTTP_TIMEOUT = 5
BOG_CLEANUP = 6


def deadline(args, seconds, reserve=BOG_CLEANUP):
    return min(time.monotonic() + seconds, args.deadline - reserve)


def remaining(until, expected):
    seconds = until - time.monotonic()
    expect(seconds > 0, expected, "deadline expired")
    return seconds


@contextmanager
def serving(args, bog):
    started = False
    try:
        bog.start(timeout=remaining(deadline(args, 10), "Bog to become healthy within 10s"),
                  request_timeout=HTTP_TIMEOUT)
        started = True
        yield
    finally:
        if started or (bog.proc is not None and bog.proc.poll() is None):
            stop_bog(bog)


def stop_bog(bog):
    expected = "Bog to exit 0 and be reaped within 4s of SIGTERM"
    try:
        code = bog.stop(timeout=4)
    except JourneyFailed as exc:
        try:
            bog.kill(timeout=2)
        except JourneyFailed as kill_error:
            expect(False, expected, f"{exc} ({kill_error})")
        expect(False, expected, str(exc).partition("; observed ")[2])
    expect(code == 0, expected, f"exit {code}" if code is not None else
           f"already exited with status {bog.proc.returncode}")


def ssh_row(second, action, user):
    stamp = f"00:00:{second:02d}"
    return {
        "ts": f"2026-01-02T{stamp}Z",
        "line": f"Jan 2 {stamp} host sshd[42]: {action} password for {user} from 192.0.2.10 port 4242 ssh2",
    }


def ingest(bog, rows, *, size=None):
    body = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows).encode("utf-8")
    if size is not None and len(body) != size:
        raise ValueError(f"ingest fixture has {len(body)} bytes, expected {size}")
    status, _, _ = bog.request("POST", "/ingest", body, {"Content-Type": "application/x-ndjson"},
                               timeout=HTTP_TIMEOUT)
    expect(status == 204, "POST /ingest to return HTTP 204", f"HTTP {status}")


def event_path(filters, *, end=END):
    return "/events?" + urlencode({"start": START, "end": end, **filters, "limit": 10}, safe=":/")


def header(headers, target):
    return next((value for name, value in headers.items() if name.lower() == target.lower()), None)


def expect_media_type(headers, wanted, step):
    actual = header(headers, "Content-Type")
    expect((actual or "").partition(";")[0].strip().lower() == wanted,
           f"{step} to return {wanted}", f"Content-Type {actual!r}")


def expect_events(bog, path, rows):
    status, headers, body = bog.request("GET", path, timeout=HTTP_TIMEOUT)
    step = f"GET {path}"
    expect(status == 200, f"{step} to return HTTP 200", f"HTTP {status}")
    expect_media_type(headers, "application/x-ndjson", step)
    if not rows:
        expect(body == b"", f"{step} to return an empty body", repr(body[:200]))
        return
    try:
        records = [json.loads(line) for line in body.decode("utf-8").splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{step} to return UTF-8 NDJSON", repr(exc))
    expect(len(records) == len(rows), f"{step} to return {len(rows)} rows", f"{len(records)} rows")
    for index, (record, (original, fields)) in enumerate(zip(records, rows), 1):
        row = f"{step} row {index}"
        expect(isinstance(record, dict), f"{row} to be an object", repr(record)[:200])
        for key, value in original.items():
            actual = record.get(key)
            expect(actual == value, f"{row} {key} to equal {value!r}", repr(actual)[:200])
        for field, value in fields.items():
            actual = record.get("event")
            for key in field.split("."):
                actual = actual.get(key) if isinstance(actual, dict) else None
            expect(type(actual) is type(value) and actual == value,
                   f"{row} event.{field} to equal {value!r}", repr(actual)[:200])
