"""Public HTTP and process checks for the Bog 3.2 mapping journeys."""

import json
import re
import time
from contextlib import contextmanager
from datetime import datetime
from urllib.parse import urlencode

from lib import expect

START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"
TERM_SECONDS = 4
KILL_SECONDS = 2
RFC3339 = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2})"
    r"(?:\.([0-9]{1,9}))?([Zz]|[+-][0-9]{2}:[0-9]{2})"
)


def time_budget(deadline, limit, expected):
    remaining = min(limit, deadline - time.monotonic())
    expect(remaining > 0, expected, "deadline expired")
    return remaining


@contextmanager
def serving(args, bog, startup_seconds, http_seconds):
    deadline = args.deadline - TERM_SECONDS - KILL_SECONDS
    try:
        expected = f"GET /healthz to return HTTP 200 within {startup_seconds}s of launch"
        bog.start(timeout=time_budget(deadline, startup_seconds, expected), request_timeout=http_seconds)
        yield deadline
        expected = "Bog to exit 0 and be reaped within 4s of SIGTERM"
        code = bog.stop(timeout=time_budget(args.deadline - KILL_SECONDS, TERM_SECONDS, expected))
        expect(code == 0, expected,
               f"already exited with status {bog.proc.returncode}" if code is None else f"exit {code}")
    finally:
        bog.kill(timeout=KILL_SECONDS)


def mapping(pattern, class_uid, fields):
    return {"pattern": pattern, "class_uid": class_uid, "fields": fields}


def write_rules(path, *mappings):
    path.write_text(json.dumps({"mappings": mappings}), encoding="utf-8")


def ndjson(rows):
    return "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows).encode("utf-8")


def request(bog, deadline, seconds, method, path, wanted, *, label=None, body=None):
    action = label or f"{method} {path}"
    headers = {"Content-Type": "application/x-ndjson"} if body is not None else None
    status, response_headers, response_body = bog.request(
        method, path, body, headers, timeout=time_budget(deadline, seconds, f"{action} to complete")
    )
    expect(status == wanted, f"{action} to return HTTP {wanted}",
           f"HTTP {status} with body {response_body[:120]!r}")
    return {name.lower(): value for name, value in response_headers.items()}, response_body


def instant(value):
    match = RFC3339.fullmatch(value) if isinstance(value, str) else None
    if match is not None:
        seconds, fraction, zone = match.groups()
        try:
            whole = datetime.fromisoformat(seconds + ("+00:00" if zone.upper() == "Z" else zone))
            return whole, (fraction or "").ljust(9, "0")
        except (ValueError, OverflowError):
            pass
    return None


def field(record, path):
    for key in path.split("."):
        record = record.get(key) if isinstance(record, dict) else None
    return record


def expect_search(bog, deadline, seconds, route, rows, *, filters=None, event_fields=None):
    filters = filters or {}
    label = f"GET /{route}"
    if filters:
        label += " " + ", ".join(f"{key}={value}" for key, value in filters.items())
    path = f"/{route}?" + urlencode({"start": START, "end": END, **filters})
    headers, body = request(bog, deadline, seconds, "GET", path, 200, label=label)
    if rows:
        content_type = headers.get("content-type", "")
        expect(content_type.partition(";")[0].strip().lower() == "application/x-ndjson",
               f"{label} to return application/x-ndjson", f"Content-Type {content_type!r}")
    lines = body.splitlines()
    expected = f"{label} to return exactly {len(rows)} ordered NDJSON rows"
    expect(len(lines) == len(rows), expected, f"{len(lines)} response lines")
    for number, (line, raw) in enumerate(zip(lines, rows), 1):
        row_label = f"{label} row {number}"
        try:
            record = json.loads(line.decode("utf-8"))
        except (ValueError, RecursionError) as exc:
            expect(False, f"{row_label} to be a UTF-8 JSON object", repr(exc))
        ts = field(record, "ts")
        expect(instant(ts) == instant(raw["ts"]), f"{row_label} timestamp instant {raw['ts']}",
               repr(ts)[:80])
        actual_line = field(record, "line")
        expect(actual_line == raw["line"], f"{row_label} to preserve the exact original line",
               f"line {repr(actual_line)[:120]} (original {len(raw['line'])} characters)")
        for key, wanted in (event_fields or {}).items():
            actual = field(record, f"event.{key}")
            expect(type(actual) is type(wanted) and actual == wanted,
                   f"{row_label} event.{key} to be {wanted!r}", repr(actual)[:120])
