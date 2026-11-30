"""Reject a stale selection atomically and download a fresh, single-entry report."""

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import (attachment, check_report, check_status, decode, disposition, fixture, header,
                    ingest, Page, request, row, serving, submit, timeline)

OLDER = (r"\bolder\b[^.!?]*\b(?:omitted|hidden|excluded|not (?:shown|displayed))\b|"
         r"\b(?:omitted|hid(?:den)?|excluded)\b[^.!?]*\bolder\b|"
         r"\b(?:showing|displaying)\s+(?:the\s+)?(?:latest|newest|most recent)\s+100\b|"
         r"\b100\s+(?:latest|newest|most recent)\s+matches\b|\b100\s+(?:of|out of)\s+101\b")
RESELECT = (r"\b(?:re[ -]?select|(?:select|choose|pick)\b[^.!?]*\b"
            r"(?:again|(?:current|refreshed|updated) (?:timeline|results))|"
            r"(?:fresh|new|another) selection|start (?:a new selection|over)|"
            r"(?:refresh|reload)\b[^.!?]*\b(?:select|choose|pick))\b")


def records_for_request():
    records = []
    for i in range(101):
        if i % 2 == 0:
            line = f"INFO service=orders request_id=r-7 job=job-{i:03d}"
        else:
            line = (f'192.0.2.{i + 1} - - [02/Jan/2026:00:{i // 60:02d}:{i % 60:02d} +0000] '
                    f'"GET /orders/{i:03d}?request_id=r-7 HTTP/1.1" 200 532')
        records.append(row(i, line))
    return records


def check_choices(choices, indices):
    actual = [index for index, _ in choices]
    expect(actual == indices, f"timeline checkboxes for rows {indices[0]} through {indices[-1]} in order",
           f"{len(actual)} rows, first {actual[:8]!r}, last {actual[-8:]!r}")


def journey(args, bog: Bog):
    records = records_for_request()
    before, after = fixture(records[:2]), fixture(records[2:])
    if len(before) + len(after) != 11133:
        raise ValueError(f"J2 fixture is {len(before) + len(after)} bytes instead of 11133")

    with serving(args, bog):
        ingest(args, bog, before)
        _, fields, choices = timeline(args, bog, 0, 120, "request", "r-7", records)
        check_choices(choices, [0, 1])
        check_status(submit(args, bog, fields), 400, "POST /timeline/report with no rows selected")

        ingest(args, bog, after)
        stale = submit(args, bog, fields, *(token for _, token in choices))
        check_status(stale, 409, "POST /timeline/report with the stale selection")
        stale_text = " ".join(Page(decode(stale)).root.text.split())
        expect(re.search(RESELECT, stale_text, re.I), "HTTP 409 to ask for a fresh selection", repr(stale_text[:400]))
        expect(disposition(stale)[0] != "attachment" and
               not any(record["line"] in stale_text for record in records),
               "HTTP 409 without an attachment or partial report",
               f"Content-Disposition {header(stale, 'Content-Disposition')!r}, text {stale_text[:400]!r}")

        page, fields, choices = timeline(args, bog, 0, 120, "request", "r-7", records)
        check_choices(choices, list(range(1, 101)))
        text = " ".join(page.root.text.split())
        expect(re.search(OLDER, text, re.I), "a notice that older timeline matches were omitted", repr(text[:400]))
        fresh = submit(args, bog, fields, dict(choices)[99])
        attachment(fresh)
        check_report(decode(fresh), records, [(records[98], records[99], records[100],
                                              {"class_uid": "4002", "http_request.url.path": "/orders/099",
                                               "http_response.code": "200"})])

        for method, path, allowed in (("GET", "/timeline/report", ["POST"]),
                                      ("POST", "/timeline", ["GET"]),
                                      ("POST", "/query", ["DELETE", "GET"])):
            response = request(args, bog, method, path)
            allow = header(response, "Allow")
            expect(response[0] == 405 and sorted(value.strip() for value in allow.split(",")) == allowed,
                   f"{method} {path} to return HTTP 405 with Allow {', '.join(reversed(allowed))}",
                   f"HTTP {response[0]}, Allow {allow!r}")


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
