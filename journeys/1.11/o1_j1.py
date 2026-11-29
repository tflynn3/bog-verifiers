"""Search fresh raw history while 64 idle walks retain their snapshots."""

import sys
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from capture import expect_full, expect_rows, fill_slots, header, response, serving, time_left


A0 = {"ts": "2026-01-02T00:00:00Z", "line": "app CHECKOUT queued id=A0"}
A1 = {"ts": "2026-01-02T00:00:01Z", "line": "app checkout queued id=A1"}
A2 = {"ts": "2026-01-02T00:00:02Z", "line": "app checkout complete id=A2"}
A3 = {"ts": "2026-01-02T00:00:01Z", "line": "app checkout retry id=A3"}
A4 = {"ts": "2026-01-02T00:00:04Z", "line": "app checkout complete id=A4"}


def journey(args, bog: Bog):
    with serving(bog, work_seconds=50, request_seconds=2, total_seconds=56) as (deadline, _):
        def budget():
            return time_left(deadline, 2, "journey work to finish within 50s of launch")

        def search(**params):
            return bog.query_response(A0["ts"], A4["ts"], contains="checkout", timeout=budget(), **params)

        def open_walk():
            return search(page=1, limit=1)

        response(bog.ingest_response([A2, A1, A2, A0, A4], timeout=budget()), "initial POST /ingest", 204)
        cursors = fill_slots(open_walk, A1)
        expect_full(open_walk(), "65th walk opening")

        response(bog.ingest_response([A3], timeout=budget()), "POST /ingest of A3", 204)
        expect_rows(search(limit=10), "ordinary search with all slots occupied", [A1, A3, A2, A2])
        token = cursors[0]
        expect_rows(search(cursor=token, limit=10), "held walk continuation", [A2, A2])
        expect_full(open_walk(), "walk opening after the held walk's final page")

        path = "/query?" + urlencode({"cursor": token})
        response(bog.request("DELETE", path, timeout=budget()), "DELETE /query for the held walk", 204, b"")
        expect_rows(open_walk(), "walk opening after retirement", [A1], has_cursor=True)

        headers, _ = response(bog.request("PUT", "/query", timeout=budget()), "PUT /query", 405)
        allow = header(headers, "Allow")
        expect(allow == "GET, DELETE", "PUT /query to return Allow: GET, DELETE", repr(allow))


if __name__ == "__main__":
    run(journey, cleanup=False)
