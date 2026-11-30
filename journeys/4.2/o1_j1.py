"""Follow an incident across searchable projects and refresh the open timeline."""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from common import (TIMELINE, check_absent, check_context, grants, html_page, ingest, label,
                    local_target, request, search, serving, timeline_rows, visible)

A = [(1, "db queue warm"), (4, "app request_id=r-7 job=sync"), (7, "db sync done")]
B = [(2, "edge upstream ready"),
     (3, '192.0.2.8 - - [02/Jan/2026:00:00:03 +0000] "GET /jobs?request_id=r-7 HTTP/1.1" 503 91'),
     (6, "edge upstream retry")]
C = [(5, "secret request_id=r-7")]
NEW = (8, "edge request_id=r-7 retry=2")


def journey(args, bog: Bog):
    raw_lines = [line for _, line in A + B + C + [NEW]]
    wanted = [("b", *B[1]), ("a", *A[1])]
    path = search("request", "r-7")
    with serving(args, bog, reader=grants("search", projects=("a", "b"))):
        for project, rows, size in (("a", A, 172), ("b", B, 245), ("c", C, 61)):
            ingest(args, bog, project, rows, size)

        home = html_page(request(args, bog, "GET", "/", "reader"))
        links = [node.attrs["href"] for node in home.nodes if node.tag == "a" and visible(node)
                 and node.attrs.get("href") and label(node) == "incident timeline"]
        expect(any(local_target(bog, "/", href) == TIMELINE for href in links),
               f"an Incident timeline link to {TIMELINE}", repr(links))
        request(args, bog, "GET", TIMELINE, "reader")

        page = html_page(request(args, bog, "GET", path, "reader"))
        b, a = timeline_rows(page, raw_lines, wanted)
        check_context(b, raw_lines, B[0][1], B[1][1], B[2][1],
                      {"class_uid": "4002", "http_response.code": "503"})
        check_context(a, raw_lines, A[0][1], A[1][1], A[2][1])
        check_absent(page, "c", [C[0][1]])
        expect(any((node.tag in {"button", "input", "a"} or node.attrs.get("role") == "button")
                   and visible(node) and "disabled" not in node.attrs
                   and node.attrs.get("aria-disabled") != "true" and label(node) == "watch"
                   for node in page.nodes), "an available Watch control", "no enabled Watch control")

        ingest(args, bog, "b", [NEW], 67)
        watch_deadline = time.monotonic() + 10
        refreshed = html_page(request(args, bog, "GET", path, "reader", deadline=watch_deadline))
        timeline_rows(refreshed, raw_lines, [*wanted, ("b", *NEW)])
        check_absent(refreshed, "c", [C[0][1]])
        expect(time.monotonic() <= watch_deadline, "the Watch refresh within 10s", "deadline expired")


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
