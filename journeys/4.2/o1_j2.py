"""Bound the merged timeline and preserve project authorization and query methods."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from common import OLDER, check_absent, grants, html_page, ingest, request, search, serving, timeline_rows


def journey(args, bog: Bog):
    a = [(i // 2, f"api user=ana path=/orders/{i} latency_ms={i + 1}") for i in range(60)]
    b = [(i // 2, f"worker user=ana job=dispatch-{i} attempts={i % 3 + 1}") for i in range(60)]
    c = [(i // 2, f"private user=ana node=c-{i} state=retry") for i in range(60)]
    fixtures = [line for _, line in a + b + c]
    wanted = [(project, *rows[index]) for offset in range(5, 30)
              for project, rows in (("a", a), ("b", b))
              for index in (2 * offset, 2 * offset + 1)]

    with serving(args, bog, reader=grants("search", projects=("a", "b")), svc=grants("send", projects=("c",))):
        for project, rows, size in (("a", a, 4901), ("b", b, 4910), ("c", c, 4670)):
            ingest(args, bog, project, rows, size)

        path = search("user", "ana", end=60)
        page = html_page(request(args, bog, "GET", path, "reader"))
        readable = " ".join(page.root.preview.split())
        expect(OLDER.search(readable), "a notice that older matches were omitted", repr(readable[:280]))
        timeline_rows(page, fixtures, wanted)
        check_absent(page, "c", [line for _, line in c])
        request(args, bog, "GET", path, status=401)
        request(args, bog, "GET", path, "svc", status=403)
        request(args, bog, "PATCH", "/projects/a/query", "reader", status=405)


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
