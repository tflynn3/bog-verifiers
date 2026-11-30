"""Public HTTP fixtures and bounded process lifecycle for the 3.0 journeys."""

import json
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode

from lib import JourneyFailed, expect


def stamp(seconds):
    return (datetime(2026, 1, 2, tzinfo=timezone.utc) +
            timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def row(seconds, line):
    return {"ts": stamp(seconds), "line": line}


def access(seconds, address, path, request_id, code, size):
    return row(seconds, f'{address} - - [02/Jan/2026:00:00:{seconds:02d} +0000] '
                        f'"GET {path}?request_id={request_id} HTTP/1.1" {code} {size}')


def timeline(start, key, value, end=None):
    params = {"start": stamp(start), "key": key, "value": value}
    if end is not None:
        params["end"] = stamp(end)
    return "/timeline?" + urlencode(params)


def until(args, seconds, reserve=6):
    return min(time.monotonic() + seconds, args.deadline - reserve)


def remaining(deadline, expected):
    left = deadline - time.monotonic()
    expect(left > 0, expected, "deadline expired")
    return left


@contextmanager
def serving(args, bog, file_rows=()):
    app = Path(args.workdir) / "application.log"
    if file_rows:
        app.write_bytes("".join(record["line"] + "\n" for record in file_rows).encode())
        bog.extra_args.extend(("-follow-file", str(app)))
    try:
        bog.start(timeout=remaining(until(args, 8), "GET /healthz to return 200 within 8s"),
                  request_timeout=5)
        yield app
        expected = "Bog to exit 0 and be reaped within 4s of SIGTERM"
        code = bog.stop(timeout=remaining(until(args, 4, reserve=2), expected))
        expect(code == 0, expected, f"already exited with status {bog.proc.returncode}"
               if code is None else f"exit {code}")
    finally:
        bog.kill(timeout=2)


def await_file(args, bog, record, start, end):
    path = "/query?" + urlencode({"start": stamp(start), "end": stamp(end)})
    deadline = until(args, 8)
    expected = f"GET /query to show the followed row {record['line']!r} within 8s"
    observed = "no response"
    while (left := deadline - time.monotonic()) > 0:
        try:
            status, _, body = bog.request("GET", path, timeout=min(5, left))
            observed = f"HTTP {status}, body {body[:200]!r}"
            if (status == 200 and record in [json.loads(line) for line in body.splitlines() if line.strip()]
                    and time.monotonic() <= deadline):
                return
        except (JourneyFailed, ValueError) as exc:
            observed = repr(exc)
        time.sleep(min(0.05, max(0, deadline - time.monotonic())))
    expect(False, expected, observed)


def request(args, bog, method, path):
    return bog.request(method, path, timeout=remaining(until(args, 5), f"{method} {path} to complete within 5s"))


def ingest(args, bog, rows):
    expected = "POST /ingest to return HTTP 204"
    status, _, body = bog.ingest_response(rows, timeout=remaining(until(args, 5), expected))
    expect(status == 204, expected, f"HTTP {status}, body {body[:200]!r}")


def header(headers, name):
    return next((value for key, value in headers.items() if key.lower() == name.lower()), "")


def get_html(args, bog, path):
    status, headers, body = request(args, bog, "GET", path)
    expect(status == 200, f"GET {path} to return HTTP 200", f"HTTP {status}, body {body[:200]!r}")
    media_type = header(headers, "Content-Type").partition(";")[0].strip().lower()
    expect(media_type == "text/html", f"GET {path} to return HTML", repr(media_type))
    charset = html_charset(header(headers, "Content-Type"))
    try:
        return body.decode(charset)
    except (LookupError, UnicodeError) as exc:
        expect(False, "the timeline HTML to be decodable", repr(exc))


def html_charset(content_type):
    for parameter in content_type.split(";")[1:]:
        name, _, value = parameter.partition("=")
        if name.strip().lower() == "charset":
            return value.strip().strip('"')
    return "utf-8"
