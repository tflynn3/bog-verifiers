"""Export a stable history with project- and account-bound cursors."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from common import (BOUNDS, NDJSON, config, cursor, ingest, invalid_cursor, no_logs, project, request,
                    row, rows, serving, with_params)


def journey(args, bog: Bog):
    config(bog, ["a", "b"], {
        "w": {"a": ["send"], "b": ["send"]}, "e": {"a": ["export"], "b": ["export"]},
        "f": {"a": ["export"]}, "r": {"a": ["search"]},
    })
    a = [row(1, "app=api id=A1"), row(2, "app=db id=A2"), row(3, "app=worker id=A3")]
    b = row(2, "kernel: id=B1")
    path = project("a", "export")
    bounds = {**BOUNDS, "limit": 1}
    start = with_params(path, {**bounds, "page": 1})

    with serving(bog):
        ingest(bog, project("a", "ingest"), a[:2], "w")
        ingest(bog, project("b", "ingest"), [b], "w")
        first = request(bog, "GET", start, "e", status=200)
        media_type = first[1].get("content-type", "").partition(";")[0].strip().lower()
        expect(media_type == NDJSON, f"export Content-Type {NDJSON}", repr(media_type))
        rows(first, a[:1])
        token = cursor(first, present=True)
        params = {**bounds, "cursor": token}
        for account, endpoint in (("f", path), ("e", project("b", "export"))):
            response = request(bog, "GET", with_params(endpoint, params), account, status=400)
            invalid_cursor(response)
            cursor(response, present=False)
        continuation = with_params(path, params)
        denied = request(bog, "GET", continuation, "r", status=403)
        cursor(denied, present=False)
        no_logs(denied, [*a, b], "denied export to omit rows")

        ingest(bog, project("a", "ingest"), a[2:], "w")
        last = request(bog, "GET", continuation, "e", status=200)
        rows(last, a[1:2])
        cursor(last, present=False)

        next_page = start
        for index, record in enumerate(a):
            response = request(bog, "GET", next_page, "f", status=200)
            rows(response, [record])
            token = cursor(response, present=index < len(a) - 1)
            if token:
                next_page = with_params(path, {**bounds, "cursor": token})
        request(bog, "GET", with_params(project("a", "query"), BOUNDS), "e", status=403)


if __name__ == "__main__":
    run(journey, timeout=70, cleanup=False)
