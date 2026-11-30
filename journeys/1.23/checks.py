"""HTTP fixtures and process lifecycle for the 1.23 journeys."""

import json
import time
from contextlib import contextmanager
from urllib.parse import urlencode

from lib import JourneyFailed, expect

START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"


def time_left(deadline, cap):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, "the operation to finish within its deadline", "deadline expired")
    return min(remaining, cap)


def stop(bog):
    try:
        code = bog.stop(timeout=4)
    except JourneyFailed as failure:
        try:
            bog.kill(timeout=2)
        except JourneyFailed as cleanup:
            raise JourneyFailed(f"{failure} (SIGKILL cleanup failed: {cleanup})") from None
        raise
    observed = f"exit {code}" if code is not None else f"already exited with status {bog.proc.returncode}"
    expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM", observed)


@contextmanager
def serving(args, bog, *, probe_path="/healthz"):
    # Leave time for SIGTERM, SIGKILL, and removal of the tmpfs fixture.
    deadline = args.deadline - 7
    try:
        bog.start(timeout=time_left(deadline, 8), request_timeout=3, probe_path=probe_path)
        yield deadline
    except BaseException:
        if bog.proc is not None and bog.proc.poll() is None:
            try:
                stop(bog)
            except JourneyFailed:
                pass  # Preserve the diagnostic that caused the journey to fail.
        raise
    else:
        stop(bog)


def request(bog, deadline, method, path, status, *, payload=None, error=None, phase=""):
    headers = {"Content-Type": "application/x-ndjson"} if payload is not None else None
    actual, fields, body = bog.request(method, path, body=payload, headers=headers,
                                      timeout=time_left(deadline, 3), raw_headers=True)
    label = f"{method} {path}" + (f" {phase}" if phase else "")
    expected = f"{label} to return HTTP {status}"
    if error is not None:
        expected += f" with body {error!r}"
    expect(actual == status and (error is None or body == error), expected,
           f"HTTP {actual} with body {body[:160]!r}")
    return fields, body


def expect_allow(headers, route, methods):
    values = [value for name, value in headers if name.lower() == "allow"]
    actual = {token.strip() for value in values for token in value.split(",") if token.strip()}
    expect(actual == methods, f"{route} Allow to list {', '.join(sorted(methods))}", repr(values))


def row(second, line):
    return {"ts": f"2026-01-02T00:00:{second:02d}Z", "line": line}


def encode_rows(rows):
    return b"".join(json.dumps(record, separators=(",", ":")).encode("utf-8") + b"\n" for record in rows)


def ingest(bog, deadline, payload, size, status=204, *, error=None, phase=""):
    if len(payload) != size:
        raise RuntimeError(f"ingest fixture is {len(payload)} bytes, expected {size}")
    request(bog, deadline, "POST", "/ingest", status, payload=payload, error=error, phase=phase)


def search(route, **filters):
    return f"/{route}?" + urlencode({"start": START, "end": END, **filters}, safe=":")


def expect_rows(path, body, rows, *, class_uid=None):
    if not rows:
        expect(body == b"", f"GET {path} to return an empty body", repr(body[:160]))
        return
    expected = f"GET {path} to return exactly {len(rows)} timestamp/line pairs in order"
    try:
        records = [json.loads(line.decode("utf-8")) for line in body.splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, expected, repr(exc))
    pairs = [{key: record.get(key) for key in ("ts", "line")} if isinstance(record, dict) else record
             for record in records]
    expect(pairs == rows, expected, repr(pairs)[:220])
    if class_uid is not None:
        event = records[0].get("event")
        actual = event.get("class_uid") if isinstance(event, dict) else None
        expect(type(actual) is int and actual == class_uid, f"GET {path} event.class_uid to be {class_uid}",
               repr(actual))
