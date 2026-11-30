"""Bound the timeline to the latest 100 matches and preserve /query methods."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import get_html, header, ingest, request, row, serving, timeline
from markup import Page, check_rows, check_text


def journey(args, bog: Bog):
    levels = [("INFO", "api"), ("WARN", "worker"), ("ERROR", "scheduler")]
    records = []
    for number in range(101):
        level, service = levels[number % len(levels)]
        records.append(row(number, f"{level} service={service} host=edge-01 "
                                   f"seq={number:03d} path=/jobs/{number:03d}"))
    with serving(args, bog):
        ingest(args, bog, records)
        page = Page(get_html(args, bog, timeline(0, "host", "edge-01", 120)), records)
        check_rows(page, records[1:])
        check_text(page, r"(?:\bolder\b[^.!?]*\b(?:omitted|hidden|excluded|not (?:shown|displayed))\b|"
                         r"\b(?:omitted|hid(?:den)?|excluded)\b[^.!?]*\bolder\b|"
                         r"\b(?:showing|displaying)\s+(?:the\s+)?(?:latest|newest|most recent)\s+100\b|"
                         r"\b100\s+(?:latest|newest|most recent)\s+matches\b|"
                         r"\b100\s+(?:of|out of)\s+101\b)",
                   "a visible indication that older matches were omitted")

        status, headers, _ = request(args, bog, "POST", "/query")
        allow = header(headers, "Allow")
        methods = [method.strip() for method in allow.split(",")]
        expect(status == 405 and sorted(methods) == ["DELETE", "GET"],
               "POST /query to return HTTP 405 with Allow GET, DELETE", f"HTTP {status}, Allow {allow!r}")

        status, _, body = request(args, bog, "DELETE", "/query")
        expect(status == 400 and body == b"invalid cursor\n",
               "cursorless DELETE /query to return HTTP 400 with 'invalid cursor\\n'",
               f"HTTP {status}, body {body[:200]!r}")


if __name__ == "__main__":
    run(journey, timeout=45, cleanup=False)
