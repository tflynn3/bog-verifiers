"""Hold project a's write slot while project b commits independently."""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from limits import (configure, ingest, ndjson, problem, read_rows, request, require_rows,
                    response_headers, row, search, send_body, serving, wire_request)


def check_query(bog, project, wanted):
    path = f"/projects/{project}/query"
    action = f"GET {path} as team"
    require_rows(read_rows(request(bog, "GET", search(path), "team"), action), wanted, action)


def journey(args, bog: Bog):
    configure(bog, {p: {"write_concurrency": 1} for p in ("a", "b")}, {
        "team": {p: ["send", "search"] for p in ("a", "b")},
        "sender": {"a": ["send"]},
    })
    first, retry, other = [row(1, line) for line in ("a-first", "a-retry", "b-first")]
    path = "/projects/a/ingest"
    body = ndjson(first)
    with serving(bog):
        step = time.monotonic() + 3
        held = step + 9
        with wire_request(bog, "POST", path, "team", step, body_length=len(body)) as sock:
            response_headers(sock, 100, step)
            response = request(bog, "POST", path, "sender", body=ndjson(retry), deadline=held)
            problem(response, "write", f"POST {path} as sender while a is held")
            ingest(bog, "b", "team", other, deadline=held)
            step = min(held, time.monotonic() + 3)
            send_body(sock, body, step)
            response_headers(sock, 204, step)
        check_query(bog, "a", [first])
        ingest(bog, "a", "sender", retry)

    with serving(bog):
        check_query(bog, "a", [first, retry])
        check_query(bog, "b", [other])


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
