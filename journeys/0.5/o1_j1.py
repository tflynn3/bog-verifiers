"""Search mapped Authentication and HTTP Activity alongside an unmapped raw row."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import END, HTTP_TIMEOUT, START, event_path, expect_events, ingest, serving, ssh_row


def journey(args, bog: Bog):
    accepted = ssh_row(1, "Accepted", "ana")
    failed = ssh_row(2, "Failed", "ana")
    other_user = ssh_row(3, "Failed", "bob")
    missing = {
        "ts": "2026-01-02T00:00:04Z",
        "line": '192.0.2.20 - - [02/Jan/2026:00:00:04 +0000] "GET /miss HTTP/1.1" 404 12',
    }
    raw = {"ts": "2026-01-02T00:00:05Z", "line": "app queue=jobs depth=7"}
    auth = {"class_uid": 3002, "user.name": "ana", "src_endpoint.ip": "192.0.2.10"}
    accepted_event = (accepted, {**auth, "status_id": 1})
    failed_event = (failed, {**auth, "status_id": 2})
    http = {
        "class_uid": 4002,
        "src_endpoint.ip": "192.0.2.20",
        "http_request.http_method": "GET",
        "http_request.url.path": "/miss",
        "http_response.code": 404,
    }
    with serving(args, bog):
        ingest(bog, [accepted, failed, other_user, missing, raw])
        filters = {"class_uid": 3002, "user.name": "ana"}
        expect_events(bog, event_path(filters), [accepted_event, failed_event])
        expect_events(bog, event_path({**filters, "status_id": 2}), [failed_event])
        expect_events(bog, event_path({"class_uid": 4002, "http_response.code": 404}), [(missing, http)])
        expect_events(bog, event_path({"class_uid": 4002, "http_response.code": 200}), [])
        bog.expect_query(START, END, [raw], contains="queue", limit=10, timeout=HTTP_TIMEOUT)


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
