"""Search reverse-time ingest before and after restart and exercise the work budget."""

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, free_port, run
from checks import HTTP_TIMEOUT, event_path, expect_events, expect_media_type, header, ingest, serving


def web_row(i):
    ts = datetime(2026, 1, 2, tzinfo=timezone.utc) + timedelta(seconds=i)
    method, code = ("POST", 404) if i % 2 else ("GET", 200)
    path = "/target" if i in (17, 231) else f"/items/{i}"
    return {
        "ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "line": (f'192.0.2.{1 + i % 200} - - [02/Jan/2026:00:{ts:%M:%S} +0000] '
                 f'"{method} {path} HTTP/1.1" {code} {100 + i}'),
    }


def journey(args, bog: Bog):
    path = event_path({"class_uid": 4002, "http_request.url.path": "/target"},
                      end="2026-01-02T00:05:00Z")
    fields = {"class_uid": 4002, "http_request.url.path": "/target"}
    matches = [(web_row(i), fields) for i in (17, 231)]

    bog.extra_args = ["-query-work-budget", "8192"]
    with serving(args, bog):
        ingest(bog, (web_row(i) for i in range(257, -1, -1)), size=30_799)
        expect_events(bog, path, matches)

    bog.port = free_port()
    with serving(args, bog):
        expect_events(bog, path, matches)

    bog.port = free_port()
    bog.extra_args = ["-query-work-budget", "1"]
    with serving(args, bog):
        status, headers, body = bog.request("GET", path, timeout=HTTP_TIMEOUT)
        step = "GET /events with work budget 1"
        expect(status == 503, f"{step} to return HTTP 503", f"HTTP {status}")
        expect_media_type(headers, "text/plain", step)
        wanted = b"query work budget exhausted\n"
        expect(body == wanted, f"{step} to return {wanted!r}", repr(body[:200]))
        cursor = header(headers, "Bog-Next-Cursor")
        expect(cursor is None, f"{step} to omit Bog-Next-Cursor", repr(cursor))


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
