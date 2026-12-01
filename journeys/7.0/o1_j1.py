"""Discover qualifying shapes across projects and adjacent half-open windows."""

from shared import TIMELINE, changes, configure, ingest, request, row, serving
from findings import Finding, check_findings, follow_changes
from lib import Bog, run


A = "checkout dependency timed out req=req_{}"
B = "kernel: nvme controller reset on queue {}"
C = "cache refresh complete key=/objects/{}"
D = "replica lease lost term={}"


def journey(args, bog: Bog):
    configure(args, bog, ["edge", "api"], {"op": {p: ["send", "search"] for p in ("edge", "api")}})
    fixtures = {
        "edge": [(A, (61, 62, 63)), (B, (11, 66, 67, 71)), (C, (1, 2, 3, 72, 73, 74, 75, 76, 77))],
        "api": [(A, (68, 69, 70, 120)), (B, (12, 60, 64, 65)), (D, (80, 81, 82, 83))],
    }
    with serving(args, bog):
        for project, groups in fixtures.items():
            rows = [row(s, shape.format(s)) for shape, offsets in groups for s in offsets]
            ingest(args, bog, project, "op", sorted(rows, key=lambda record: record["ts"], reverse=True))

        timeline = request(args, bog, "GET", TIMELINE, "op")
        path = follow_changes(bog, timeline)
        check_findings(changes(args, bog, "op", path=path), fixtures, (
            Finding("checkout dependency timed out", "New", (0, 6), (("edge", 0, 3, 61), ("api", 0, 3, 68))),
            Finding("nvme controller reset on queue", "Rising", (2, 6), (("api", 1, 3, 60), ("edge", 1, 3, 66))),
        ), require_first_project=True)


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
