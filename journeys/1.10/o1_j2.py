"""Reclaim exactly one search capture slot with an idempotent release."""

import sys
from functools import partial
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from capture import delete, expect_page, expect_query_error, ingest, private_data, query, row, serving


A = row(1, "worker started pid=42")
B = row(2, "192.0.2.7 GET /orders/7 status=200")
C = row(3, "sshd failed user=ana ip=192.0.2.9")
CAPACITY_EXHAUSTED = b"query capacity exhausted\n"


def journey(args, bog: Bog):
    with private_data(args, bog) as deadline, serving(bog, deadline):
        ingest(bog, deadline, [A, B, C], 208)
        search = partial(query, bog, deadline, end="2026-01-02T00:00:04Z")
        open_walk = partial(search, page=1, limit=1)
        cursors = []
        for number in range(1, 65):
            phase = f"walk {number} opening"
            cursor = expect_page(open_walk(), phase, [A], has_next=True)
            expect(cursor not in cursors, f"{phase} to return a distinct cursor", "a previously issued cursor")
            cursors.append(cursor)

        expect_query_error(open_walk(), "65th walk opening", 503, CAPACITY_EXHAUSTED)
        expect_page(search(cursor=cursors[0], limit=2), "first walk continuation", [B, C])
        expect_query_error(open_walk(), "walk opening after the first walk's final page", 503, CAPACITY_EXHAUSTED)

        delete(bog, deadline, "for the first walk", 204, b"", cursor=cursors[0])
        replacement = expect_page(open_walk(), "replacement walk opening", [A], has_next=True)
        expect(replacement not in cursors, "the replacement walk to return a new cursor", "a previously issued cursor")
        delete(bog, deadline, "again for the first walk", 204, b"", cursor=cursors[0])
        expect_query_error(open_walk(), "walk opening after the repeated release", 503, CAPACITY_EXHAUSTED)

        expect_page(search(cursor=cursors[1], limit=2), "second walk continuation", [B, C])
        expect_page(search(cursor=replacement, limit=2), "replacement walk continuation", [B, C])


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
