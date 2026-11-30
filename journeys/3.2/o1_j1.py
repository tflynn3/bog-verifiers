"""Search local and built-in OCSF events while preserving their raw lines."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import expect_search, mapping, ndjson, request, serving, write_rules

HTTP_SECONDS = 2


def journey(args, bog: Bog):
    rules = Path(args.workdir) / "rules.json"
    write_rules(
        rules,
        mapping(r"^gate allow (?P<u>[^ ]+) (?P<i>[^ ]+)$", 3002,
                {"user.name": "${u}", "src_endpoint.ip": "${i}", "status_id": 1}),
        mapping(r"^edge (?P<m>[^ ]+) (?P<p>[^ ]+) (?P<c>[0-9]+)$", 4002,
                {"http_request.http_method": "${m}", "http_request.url.path": "${p}",
                 "http_response.code": "${c}"}),
        mapping(r"^iam create (?P<u>[^ ]+)$", 3001, {"activity_id": 1, "user.name": "${u}"}),
        mapping(r"^Jan.*$", 3002, {"user.name": "wrong", "status_id": 2}),
    )
    bog.extra_args.extend(("-ocsf-mappings", str(rules)))
    lines = [
        "gate allow ana 2001:0DB8:0:0::8",
        "Jan 2 00:00:01 host sshd[21]: Accepted password for ana from 2001:db8::8 port 4242 ssh2",
        "edge PATCH /orders/a%2Fb 204",
        "iam create sam",
        "edge PATCH /orders/a%2Fb 700",
    ]
    rows = [{"ts": f"2026-01-02T00:00:0{i}Z", "line": line} for i, line in enumerate(lines)]
    auth = {"class_uid": 3002, "user.name": "ana", "status_id": 1, "src_endpoint.ip": "2001:db8::8"}
    http = {"class_uid": 4002, "http_request.url.path": "/orders/a%2Fb", "http_response.code": 204}
    account = {"class_uid": 3001, "activity_id": 1, "user.name": "sam"}

    with serving(args, bog, 8, HTTP_SECONDS) as deadline:
        request(bog, deadline, HTTP_SECONDS, "POST", "/ingest", 204, body=ndjson(rows))
        for filters in (auth, {"class_uid": 3002}):
            expect_search(bog, deadline, HTTP_SECONDS, "events", rows[:2],
                          filters=filters, event_fields=auth)
        for filters in (http, {"class_uid": 4002}):
            expect_search(bog, deadline, HTTP_SECONDS, "events", rows[2:3],
                          filters=filters, event_fields={**http, "http_request.http_method": "PATCH"})
        expect_search(bog, deadline, HTTP_SECONDS, "events", rows[3:4], filters=account, event_fields=account)
        expect_search(bog, deadline, HTTP_SECONDS, "query", rows)
        headers, _ = request(bog, deadline, HTTP_SECONDS, "POST", "/events", 405)
        allow = headers.get("allow", "")
        expect(allow.strip() == "GET", "POST /events to return Allow: GET", repr(allow))


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
