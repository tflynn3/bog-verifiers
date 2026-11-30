"""Download two selected project entries and inspect the report offline."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from common import (attachment, check_context, grants, html_page, ingest, report_form, request,
                    search, serving, submit_report, timeline_rows)
from offline import check_offline

A = [(1, "a before <b>&"), (2, "a user=ana action=deploy"), (3, "a after"), (4, "a user=ana action=retry")]
B = [(1, "b before <b>&"),
     (2, "Jan  2 00:00:02 edge-b sshd[42]: Accepted password for ana from 192.0.2.42 port 2222 ssh2"),
     (3, "b after")]
C = [(1, "c before <b>&"), (2, "c user=ana action=deploy"), (3, "c after")]


def journey(args, bog: Bog):
    fixtures = [line for _, line in A + B + C]
    selected = [("a", *A[1]), ("b", *B[1])]
    matches = [*selected, ("c", *C[1]), ("a", *A[3])]
    with serving(args, bog, analyst={**grants("search"), **grants("search", "export", projects=("a", "b"))}):
        for project, rows, size in (("a", A, 227), ("b", B, 229), ("c", C, 164)):
            ingest(args, bog, project, rows, size)

        path = search("user", "ana")
        page = html_page(request(args, bog, "GET", path, "analyst"))
        entries = timeline_rows(page, fixtures, matches)
        fields, choices = report_form(bog, path, page, entries)
        allowed = sorted(index for index, _ in choices)
        expect(allowed == [0, 1, 3], "selection controls on both a matches and the b match only", repr(allowed))
        tokens = dict(choices)
        response = submit_report(args, bog, "analyst", fields, tokens[1], tokens[0])

    page = attachment(response)
    a, b = timeline_rows(page, fixtures, selected, report=True)
    check_context(a, fixtures, A[0][1], A[1][1], A[2][1])
    check_context(b, fixtures, B[0][1], B[1][1], B[2][1],
                  {"class_uid": "3002", "user.name": "ana", "status_id": "1"})
    check_offline(args, response[2], [A[0][1], B[0][1]])


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
