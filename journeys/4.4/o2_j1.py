"""Keep project a's search slot through delivery and let beta search project b."""

import hashlib
import sys
import time
from pathlib import Path

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOURNEYS))
sys.path.append(str(JOURNEYS / "4.2"))
from common import html_page, timeline_rows
from lib import Bog, expect, run
from limits import (configure, ingest, poll, problem, project_limits, read_rows, request,
                    require_rows, require_status, response_headers, row, search, serving, wire_request)

B_LINE = ('192.0.2.9 - - [02/Jan/2026:00:00:20 +0000] '
          '"GET /beta?request_id=beta HTTP/1.1" 200 17')
PREFIXES = ("app job={i} ", "http ip=192.0.2.{i} path=/{i} ", "kernel worker={i} ")
LINE_SIZE = 655360


def large_row(i):
    prefix = PREFIXES[(i - 1) % len(PREFIXES)].format(i=i)
    blocks = (LINE_SIZE - len(prefix) + 63) // 64
    padding = "".join(hashlib.sha256(f"{i}:{j}".encode("ascii")).hexdigest() for j in range(blocks))
    return row(i, (prefix + padding)[:LINE_SIZE])


def journey(args, bog: Bog):
    configure(bog, {p: {"search_concurrency": 1} for p in ("a", "b")}, {
        "team": {p: ["send", "search"] for p in ("a", "b")},
        "beta": {"b": ["search"]},
    }, monitors=("ops",), extra_args=("-query-concurrency", "2"))
    first, beta = large_row(1), row(20, B_LINE)
    query_a = search("/projects/a/query")
    query_b = search("/projects/b/query")
    events_a = search("/projects/a/events", class_uid=4002)
    events_b = search("/projects/b/events", class_uid=4002)
    timeline = search("/projects/timeline", key="request", value="beta")
    slow_query = search("/projects/a/query", limit=12)
    retry_query = search("/projects/a/query", limit=1)

    with serving(bog, request_timeout=4):
        for i in range(1, 13):
            ingest(bog, "a", "team", first if i == 1 else large_row(i), timeout=4)
        ingest(bog, "b", "team", beta, timeout=4)

        headers_deadline = time.monotonic() + 6
        with wire_request(bog, "GET", slow_query, "team", headers_deadline, receive_buffer=4096) as sock:
            headers = response_headers(sock, 200, headers_deadline)
            held = time.monotonic() + 15
            length = headers.get("Content-Length", "")
            expect(length.isascii() and length.isdecimal() and int(length) > 7500000,
                   "slow query Content-Length greater than 7500000", repr(length[:100]))

            for path in (query_a, events_a, timeline):
                response = request(bog, "GET", path, "team", timeout=4, deadline=held)
                problem(response, "search", f"GET {path.split('?')[0]} as team while a is held", no_cursor=True)
            response = request(bog, "PATCH", query_a, "team", timeout=4, deadline=held)
            require_status(response, 405, "PATCH /projects/a/query as team while a is held")

            raw = request(bog, "GET", query_b, "beta", timeout=4, deadline=held)
            action = "GET /projects/b/query as beta"
            require_rows(read_rows(raw, action), [beta], action)

            events = request(bog, "GET", events_b, "beta", timeout=4, deadline=held)
            action = "GET /projects/b/events as beta"
            matches = read_rows(events, action)
            expect(len(matches) == 1 and isinstance(matches[0], dict),
                   f"{action} to return exactly one event", f"{len(matches)} rows, {repr(matches)[:120]}")
            match = matches[0]
            require_rows([{key: match.get(key) for key in beta}], [beta], action)
            event = match.get("event")
            expect(isinstance(event, dict) and event.get("class_uid") == 4002,
                   f"{action} to return an HTTP Activity event", repr(event)[:120])

            response = request(bog, "GET", timeline, "beta", timeout=4, deadline=held)
            require_status(response, 200, "GET /projects/timeline as beta")
            timeline_rows(html_page(response), [B_LINE], [("b", 20, B_LINE)])

            response = request(bog, "GET", "/statusz", "ops", timeout=4, deadline=held)
            actual = project_limits(response, "a", "searches")
            in_flight, at_limit, refused = (actual.get(name) for name in ("in_flight", "at_limit", "refused"))
            expect(type(in_flight) is int and in_flight == 1 and at_limit is True
                   and type(refused) is int and refused == 3,
                   "project a searches in_flight=1, at_limit=true and refused=3",
                   f"in_flight={in_flight!r}, at_limit={at_limit!r}, refused={refused!r}")

        retry_deadline = time.monotonic() + 5

        def retry_after_disconnect():
            response = request(bog, "GET", retry_query, "team", timeout=4, deadline=retry_deadline)
            if response[0] == 429:
                return False, "HTTP 429 after closing the slow client"
            action = "GET /projects/a/query?limit=1 as team after closing the slow client"
            require_rows(read_rows(response, action), [first], action)
            return True, "HTTP 200 with the first row"

        poll(retry_deadline, "the first row from project a within 5s of disconnect", retry_after_disconnect)


if __name__ == "__main__":
    run(journey, timeout=105, cleanup=False)
