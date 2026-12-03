"""Verify raw search ordering, cursor snapshots, and durability across upgrade."""

from contextlib import closing
from hashlib import sha256
from urllib.parse import quote

from contract import (Bog, bundled, check_rows, connection, crash, encode, exchange, expect, raw_query,
                      run, running, wait_count)
from fixture import BATCH, stamp

CONTAINS = "Worker retry"
X = (2, " café Worker retry ")


def seed_row(i):
    digest = sha256(str(i).encode()).hexdigest()
    return i, f"service=api request_id={digest} Worker retry"


def post(conn, deadline, rows):
    exchange(conn, deadline, "POST", "/ingest", data=encode(rows), status=204)


def walk(conn, deadline, wanted, after_first=None):
    base = raw_query(1, 4, contains=CONTAINS, limit=2)
    query = base + "&page=1"
    seen = set()
    found = 0
    while True:
        headers, body = exchange(conn, deadline, "GET", query)
        count = len(body.splitlines())
        expect(0 < count <= 2 and found + count <= len(wanted),
               "cursor page to advance by one or two of the expected rows",
               f"{count} rows after {found} of {len(wanted)}")
        check_rows(body, wanted[found:found + count], f"cursor page after {found} rows")
        found += count
        if after_first is not None:
            after_first()
            after_first = None
        cursor = headers.get("Bog-Next-Cursor")
        if cursor is None:
            expect(found == len(wanted), f"cursor walk to return {len(wanted)} rows", f"{found} rows")
            break
        expect(cursor and cursor not in seen, "a new nonempty Bog-Next-Cursor", "empty or repeated header")
        seen.add(cursor)
        query = base + "&cursor=" + quote(cursor, safe="")


def miss(conn, deadline):
    _, body = exchange(conn, deadline, "GET", raw_query(1, 4, contains="Worker Retry"))
    check_rows(body, [], "case-sensitive Worker Retry query")


def journey(args, bog: Bog):
    baseline = Bog(bundled("bog-v8.1.0"), args.workdir)
    deadline = args.deadline - 6
    with running(baseline, deadline, clean=True), closing(connection(baseline)) as conn:
        rows = [seed_row(i) for i in range(8192)] + [X, X]
        for first in range(0, len(rows), BATCH):
            post(conn, deadline, rows[first:first + BATCH])
        wait_count(conn, deadline, "/checkpointz", 8194)

    a, b, c, d = (1, "Worker retry A"), (2, "Worker retry B"), (4, "Worker retry C"), (2, "Worker retry D")
    original = [seed_row(1), a, seed_row(2), X, X, b, seed_row(3)]
    fresh = original[:-1] + [d, original[-1]]
    with running(bog, deadline, fresh=False), closing(connection(bog)) as conn:
        post(conn, deadline, [a, b, c, (2, "worker retry")])
        _, body = exchange(conn, deadline, "GET", raw_query(1, 4, contains=CONTAINS))
        check_rows(body, original, f"immediate query in [{stamp(1)},{stamp(4)})")
        walk(conn, deadline, original, after_first=lambda: post(conn, deadline, [d]))
        walk(conn, deadline, fresh)
        miss(conn, deadline)
        exchange(conn, deadline, "POST", "/query", status=405)
        crash(bog, deadline)

    with running(bog, deadline, fresh=False), closing(connection(bog)) as conn:
        walk(conn, deadline, fresh)
        miss(conn, deadline)


if __name__ == "__main__":
    run(journey, timeout=100, cleanup=False)
