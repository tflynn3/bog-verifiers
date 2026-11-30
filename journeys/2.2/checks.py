"""Public HTTP checks and process deadlines for the Bog 2.2 journeys."""

import json
import time
from contextlib import contextmanager
from urllib.parse import urlencode

from lib import JourneyFailed, expect

START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"
JOURNEY_SECONDS = 45
HTTP_SECONDS = 2
TERM_SECONDS = 4
KILL_SECONDS = 1
ABSENT = object()


def remaining(deadline):
    seconds = deadline - time.monotonic()
    expect(seconds > 0, "the journey to finish within 45s including reaping Bog", "work deadline expired")
    return seconds


@contextmanager
def serving(args, bog):
    # Reserve both shutdown windows before issuing any requests.
    deadline = args.deadline - TERM_SECONDS - KILL_SECONDS
    try:
        bog.start(timeout=min(10, remaining(deadline)), request_timeout=HTTP_SECONDS)
        yield deadline
        remaining(deadline)
        code = bog.stop(timeout=TERM_SECONDS)
        expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM",
               f"exit status {bog.proc.returncode}" if code is not None else
               f"already exited with status {bog.proc.returncode}")
    except BaseException as failure:
        try:
            bog.kill(timeout=KILL_SECONDS)
        except JourneyFailed as cleanup:
            if isinstance(failure, JourneyFailed):
                raise JourneyFailed(f"{failure} (SIGKILL cleanup failed: {cleanup})") from None
            raise
        raise


def row(second, line):
    return {"ts": f"2026-01-02T00:00:{second:02d}Z", "line": line}


def ingest(bog, deadline, rows):
    status, _, body = bog.ingest_response(rows, timeout=min(HTTP_SECONDS, remaining(deadline)))
    expect(status == 204, "POST /ingest to return HTTP 204", f"HTTP {status} with body {body[:100]!r}")


def request(bog, deadline, method, path, status):
    actual, headers, body = bog.request(
        method, path, timeout=min(HTTP_SECONDS, remaining(deadline)), raw_headers=True,
    )
    expect(actual == status, f"{method} {path} to return HTTP {status}",
           f"HTTP {actual} with body {body[:100]!r}")
    return headers, body


def search_path(route, **filters):
    return f"/{route}?" + urlencode({"start": START, "end": END, **filters}, doseq=True)


def expect_ndjson(label, headers, body, count):
    if count:
        media_types = [value.partition(";")[0].strip().lower()
                       for name, value in headers if name.lower() == "content-type"]
        expect(media_types == ["application/x-ndjson"], f"{label} to return application/x-ndjson",
               f"Content-Type values {media_types!r}")
    lines = body.splitlines()
    expected = f"{label} to return exactly {count} NDJSON rows"
    expect(len(lines) == count, expected, f"{len(lines)} lines in the response")
    try:
        return [json.loads(line.decode("utf-8")) for line in lines]
    except (ValueError, RecursionError) as failure:
        expect(False, expected, repr(failure))


def field(record, path):
    for name in path.split("."):
        if not isinstance(record, dict) or name not in record:
            return ABSENT
        record = record[name]
    return record


def expect_events(bog, deadline, class_uid, rows, **filters):
    path = search_path("events", class_uid=class_uid, **filters)
    label = f"GET /events class_uid={class_uid}"
    if filters:
        label += " with " + ", ".join(f"{key}={value}" for key, value in filters.items())
    headers, body = request(bog, deadline, "GET", path, 200)
    records = expect_ndjson(label, headers, body, len(rows))
    for number, (record, (raw, event)) in enumerate(zip(records, rows), 1):
        expected = {**raw, "event.class_uid": class_uid, **{f"event.{key}": value for key, value in event.items()}}
        for key, wanted in expected.items():
            actual = field(record, key)
            wanted_text = "absent" if wanted is ABSENT else repr(wanted)
            actual_text = "absent" if actual is ABSENT else repr(actual)
            expect(type(actual) is type(wanted) and actual == wanted,
                   f"{label} row {number} {key} to be {wanted_text}", actual_text)


def expect_raw(bog, deadline, rows):
    headers, body = request(bog, deadline, "GET", search_path("query"), 200)
    records = expect_ndjson("GET /query", headers, body, len(rows))
    for number, (record, wanted) in enumerate(zip(records, rows), 1):
        expect(record == wanted, f"GET /query row {number} to match the original timestamp and line",
               repr(record)[:240])
