"""Filter OpenSSH and HTTP events by exact IPv6 source address."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import JOURNEY_SECONDS, expect_events, ingest, request, row, search_path, serving


def journey(args, bog: Bog):
    rows = [
        row(1, "Jan 2 00:00:01 host sshd[41]: Accepted password for ana from 2001:db8::8 port 4222 ssh2"),
        row(2, "Jan 2 00:00:02 host sshd[42]: Accepted publickey for ana from 2001:db8::9 port 4223 ssh2"),
        row(3, '2001:db8::8 - - [02/Jan/2026:00:00:03 +0000] "GET /audit?trace=3 HTTP/1.1" 200 12'),
        row(4, '2001:db8::9 - - [02/Jan/2026:00:00:04 +0000] "GET /audit?trace=4 HTTP/1.1" 200 13'),
    ]
    ssh_filters = {"user.name": "ana", "status_id": 1}
    http_filters = {"http_request.url.path": "/audit", "http_response.code": 200}
    with serving(args, bog) as deadline:
        ingest(bog, deadline, rows)
        for address, canonical, ssh, http in (
            ("2001:0DB8:0:0:0:0:0:8", "2001:db8::8", rows[0], rows[2]),
            ("2001:db8::9", "2001:db8::9", rows[1], rows[3]),
        ):
            ip = {"src_endpoint.ip": address}
            mapped_ip = {"src_endpoint.ip": canonical}
            expect_events(bog, deadline, 3002, [(ssh, mapped_ip)], **ip, **ssh_filters)
            expect_events(bog, deadline, 4002, [(http, mapped_ip)], **ip, **http_filters)
        expect_events(bog, deadline, 4002, [], **{"src_endpoint.ip": "2001:db8::10"}, **http_filters)

        for invalid in ("2001:db8::/64", ["2001:db8::8", "2001:db8::9"]):
            path = search_path("events", class_uid=4002, **{"src_endpoint.ip": invalid})
            request(bog, deadline, "GET", path, 400)

        headers, _ = request(bog, deadline, "POST", "/events", 405)
        allow = [value.strip() for name, value in headers if name.lower() == "allow"]
        expect(allow == ["GET"], "POST /events to return Allow: GET", f"Allow values {allow!r}")


if __name__ == "__main__":
    run(journey, timeout=JOURNEY_SECONDS, cleanup=False)
