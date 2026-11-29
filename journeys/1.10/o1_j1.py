"""Release one search capture, preserve another, and reject a prior process's cursor."""

import sys
from functools import partial
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from capture import delete, expect_page, expect_query_error, ingest, private_data, query, row, serving


A = row(3, "checkout completed id=A7 path=/orders/7")
B = row(1, "checkout queued id=A7")
C = row(2, "sshd failed user=ana ip=192.0.2.9")
D = row(3, "checkout timed out id=B9 path=/orders/9")
E = row(2, "checkout retry id=A7 path=/orders/7")
INVALID = b"invalid cursor\n"


def journey(args, bog: Bog):
    with private_data(args, bog) as deadline:
        search = partial(query, bog, deadline, end="2026-01-02T00:00:10Z", contains="checkout")
        with serving(bog, deadline):
            ingest(bog, deadline, [A, B, C, A, D], 371)
            x = expect_page(search(page=1, limit=1), "first walk opening", [B], has_next=True)
            y = expect_page(search(page=1, limit=1), "second walk opening", [B], has_next=True)
            expect(x != y, "the two walk openings to return distinct cursors", "the same cursor twice")
            ingest(bog, deadline, [E], 75)

            delete(bog, deadline, "without a cursor", 400, INVALID)
            delete(bog, deadline, "with a malformed cursor", 400, INVALID, cursor="bad")
            delete(bog, deadline, "for the first walk", 204, b"", cursor=x)
            delete(bog, deadline, "again for the first walk", 204, b"", cursor=x)
            expect_query_error(search(cursor=x, limit=10), "released walk continuation", 410,
                               b"query capture expired\n")
            expect_page(search(cursor=y, limit=10), "second walk continuation", [A, A, D])

        with serving(bog, deadline):
            delete(bog, deadline, "with a cursor from before restart", 400, INVALID, cursor=y)
            expect_page(search(page=1, limit=10), "fresh walk after restart", [B, E, A, A, D])


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
