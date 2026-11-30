"""Match a decoded request ID across followed and ingested logs within the range."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import access, await_file, get_html, ingest, row, serving, stamp, timeline
from markup import Page, check_rows, check_text


def journey(args, bog: Bog):
    followed = row(4, f"{stamp(4)} INFO service=orders request_id=r-7 retry=1")
    outside = access(6, "192.0.2.6", "/v1/orders", "r-7", 200, 532)
    other = access(3, "192.0.2.3", "/v1/orders", "r-70", 200, 532)
    matched = access(4, "192.0.2.4", "/v1/orders", "r-%37", 503, 532)
    fixtures = [followed, outside, other, matched]
    with serving(args, bog, [followed]):
        await_file(args, bog, followed, 3, 7)
        ingest(args, bog, [outside, other, matched])

        page = Page(get_html(args, bog, timeline(3, "request", "r-7", 6)), fixtures)
        check_rows(page, [followed, matched], exact_raw=True)
        page.check_details(matched, {"class_uid": "4002", "http_request.url.path": "/v1/orders",
                                     "http_response.code": "503"})

        empty = Page(get_html(args, bog, timeline(3, "request", "r-8", 6)), fixtures)
        check_rows(empty, [])
        check_text(empty, r"\bNo matches\b", "a visible 'No matches' message")


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
