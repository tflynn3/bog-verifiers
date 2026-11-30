"""Count matching and empty searches on both latency histogram routes."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import encode_rows, expect_rows, ingest, request, row, search, serving
from metrics import match_empty_histogram, poll_metrics, scrape

ROWS = [
    row(1, "orders[41] retry job=731"),
    row(2, '192.0.2.7 - - [02/Jan/2026:00:00:02 +0000] "GET /orders/731 HTTP/1.1" 503 187'),
    row(3, "Jan 2 00:00:03 edge systemd[1]: Started orders.service."),
]


def journey(args, bog: Bog):
    with serving(args, bog) as deadline:
        # Escape one slash to reach 279 bytes of compact JSON without changing the log line.
        payload = encode_rows(ROWS).replace(b"02/Jan", br"02\/Jan", 1)
        ingest(bog, deadline, payload, 279)

        for literal, rows in (("job=731", [ROWS[0]]), ("job=999", [])):
            path = search("query", contains=literal)
            _, body = request(bog, deadline, "GET", path, 200)
            expect_rows(path, body, rows)
        for url, rows in (("/orders/731", [ROWS[1]]), ("/orders/999", [])):
            path = search("events", class_uid=4002, **{"http_request.url.path": url})
            _, body = request(bog, deadline, "GET", path, 200)
            expect_rows(path, body, rows, class_uid=4002)

        first = poll_metrics(bog, deadline, match_empty_histogram)
        second = match_empty_histogram(scrape(bog, deadline))
        differences = sorted(key for key in first.keys() | second.keys() if first.get(key) != second.get(key))
        expect(not differences, "identical histogram values on the second scrape", f"changed samples {differences!r}")


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
