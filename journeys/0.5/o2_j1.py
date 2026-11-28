"""Inspect mapped Authentication and HTTP Activity through the built-in browser UI."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from browser import EventBrowser
from checks import END, START, ingest, serving, ssh_row


def journey(args, bog: Bog):
    accepted = ssh_row(1, "Accepted", "ana")
    failed = ssh_row(2, "Failed", "bob")
    web = {
        "ts": "2026-01-02T00:00:03Z",
        "line": '192.0.2.20 - - [02/Jan/2026:00:00:03 +0000] "GET /health HTTP/1.1" 200 12',
    }
    with serving(args, bog):
        ingest(bog, [accepted, failed, web])
        with EventBrowser(args, bog) as page:
            page.search(START, END, "Authentication", "user", "ana", accepted["ts"])
            page.inspect(accepted["ts"], accepted["line"], "Authentication")
            page.search(START, END, "Authentication", "user", "nobody")
            page.search(START, END, "HTTP Activity", "path", "/health", web["ts"])
            page.inspect(web["ts"], web["line"], "HTTP Activity")


if __name__ == "__main__":
    run(journey, timeout=100, cleanup=False)
