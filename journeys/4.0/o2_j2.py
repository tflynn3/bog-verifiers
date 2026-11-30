"""Keep incident timeline matches, context and Watch tokens scoped to a project."""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from common import START, config, ingest, invalid_cursor, no_logs, project, request, row, serving, with_params
from html_checks import check_timeline, links, search_fields

WATCH = "Bog-Timeline-Watch"
REVISION = "Bog-Timeline-Revision"


def watch_headers(response):
    headers = response[1]
    token = headers.get(WATCH.lower(), "")
    revision = headers.get(REVISION.lower(), "")
    expect(bool(token.strip()) and revision.isascii() and revision.isdecimal() and len(revision) <= 100,
           "a Watch token and a numeric timeline revision",
           f"token present={bool(token.strip())}, revision={revision[:100]!r}")
    return {WATCH: token, REVISION: revision}


def no_watch_headers(response):
    leaked = [header for header in (WATCH, REVISION) if header.lower() in response[1]]
    expect(not leaked, "neither Watch response header", repr(leaked))


def journey(args, bog: Bog):
    config(bog, ["a", "b"], {
        "w": {"a": ["send"], "b": ["send"]}, "r": {"a": ["search"], "b": ["search"]},
        "s": {"a": ["search"]}, "x": {"b": ["search"]},
    })
    a1 = row(1, "app=api user=ana id=A1")
    a2 = row(3, "app=db context=A2")
    a3 = row(4, "app=worker user=ana id=A3")
    b1 = row(2, "app=api user=ana id=B1")
    fixtures = [a1, b1, a2, a3]
    filters = {"start": START, "end": "", "key": "user", "value": "ana"}
    home = project("a", "")
    timeline = project("a", "timeline")

    with serving(bog):
        ingest(bog, project("a", "ingest"), [a1, a2], "w")
        ingest(bog, project("b", "ingest"), [b1], "w")
        targets = links(bog, home, request(bog, "GET", home, "r", status=200))
        expect(targets.get(timeline, "").casefold() == "incident timeline",
               "the project page to link to its Incident timeline", repr(targets))
        form = request(bog, "GET", timeline, "r", status=200)
        initial = request(bog, "GET", with_params(*search_fields(bog, timeline, form, filters)), "r", status=200)
        check_timeline(initial, fixtures, [a1], a2, b1)
        original = watch_headers(initial)
        ingest(bog, project("a", "ingest"), [a3], "w")

        cutoff = time.monotonic() + 8
        path = with_params(project("a", "timeline/watch"), filters)
        current = original
        while True:
            left = cutoff - time.monotonic()
            expect(left > 0, "Watch to return HTTP 200 within 8s", "only HTTP 202 responses")
            response = request(bog, "GET", path, "r", status=(200, 202), headers=current, timeout=min(2, left))
            current = watch_headers(response)
            if response[0] == 200:
                expect(time.monotonic() <= cutoff, "Watch to return HTTP 200 within 8s", "HTTP 200 arrived late")
                break
            time.sleep(min(0.05, max(0, cutoff - time.monotonic())))
        expect(current[WATCH] == original[WATCH] and int(current[REVISION]) > int(original[REVISION]),
               "the same Watch token and an increased revision",
               f"same token={current[WATCH] == original[WATCH]}, revision {original[REVISION]} to {current[REVISION]}")
        check_timeline(response, fixtures, [a1, a3], a2, b1)

        for account, endpoint in (("s", path), ("r", with_params(project("b", "timeline/watch"), filters))):
            response = request(bog, "GET", endpoint, account, headers=current, status=400)
            invalid_cursor(response)
            no_watch_headers(response)
        denied = request(bog, "GET", path, "x", headers=current, status=403)
        no_watch_headers(denied)
        no_logs(denied, fixtures, "unauthorized Watch to return no matches")


if __name__ == "__main__":
    run(journey, timeout=70, cleanup=False)
