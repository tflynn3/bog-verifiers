"""Scope project discovery, raw query cursors and cursor retirement."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from common import BOUNDS, config, cursor, ingest, invalid_cursor, project, request, row, rows, serving, with_params
from html_checks import links


def journey(args, bog: Bog):
    config(bog, ["a", "b"], {
        "w": {"a": ["send"], "b": ["send"]}, "r": {"a": ["search"], "b": ["search"]},
        "s": {"a": ["search"]},
    })
    a = [row(1, "a1"), row(2, "a2")]
    b = [row(1, "b1"), row(2, "b2")]
    with serving(bog):
        for project_id, records in (("a", a), ("b", b)):
            ingest(bog, project(project_id, "ingest"), records, "w")

        targets = links(bog, "/", request(bog, "GET", "/", "s", status=200))
        expect(project("a", "") in targets and not {project("b", ""), "/projects/b"} & targets.keys(),
               "the project list for s to link to /projects/a/ and omit b", repr(list(targets)))
        forbidden = request(bog, "GET", project("b", "query"), "s", status=403)
        unknown = request(bog, "GET", project("unknown", "query"), "s", status=403)
        expect(forbidden[2] == unknown[2], "equal 403 bodies for inaccessible and unknown projects",
               f"{forbidden[2][:100]!r} and {unknown[2][:100]!r}")
        cursor(forbidden, present=False)
        cursor(unknown, present=False)

        path = project("a", "query")
        first = request(bog, "GET", with_params(path, {**BOUNDS, "page": 1, "limit": 1}), "r", status=200)
        rows(first, a[:1])
        token = cursor(first, present=True)
        params = {**BOUNDS, "limit": 1, "cursor": token}
        for account, endpoint in (("s", path), ("r", project("b", "query"))):
            response = request(bog, "GET", with_params(endpoint, params), account, status=400)
            invalid_cursor(response)
            cursor(response, present=False)
        continuation = with_params(path, params)
        last = request(bog, "GET", continuation, "r", status=200)
        rows(last, a[1:])
        cursor(last, present=False)
        release = with_params(path, {"cursor": token})
        request(bog, "DELETE", release, "s", status=400)
        request(bog, "DELETE", release, "r", status=204)
        cursor(request(bog, "GET", continuation, "r", status=410), present=False)


if __name__ == "__main__":
    run(journey, timeout=65, cleanup=False)
