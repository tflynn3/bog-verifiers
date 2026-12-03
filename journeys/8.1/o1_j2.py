"""Read v8.0 archives, new archives and acknowledged writes after a crash."""

import hashlib
import signal
import time
from itertools import chain

from contract import (Bog, Client, bundled, check_row, checkpoint, encode, expect, remaining, route,
                      run, running)

LATE = [(1, " 雪\t0007 "), (1, " 雪\t0007 "), (1, '雪 "07"')]


def row(i):
    digest = hashlib.sha256(str(i).encode()).hexdigest()
    return i, f"worker batch={i} req={digest} payload= café\t0X000a "


def seed(client, start, end, deadline, *, archived=False):
    seed_deadline = deadline
    for offset in range(start, end, 500):
        body = encode(row(i) for i in range(offset, offset + 500))
        sent, _ = client.post(body, seed_deadline)
        if offset == start:
            seed_deadline = min(deadline, sent + 25)
    checkpoint(client, seed_deadline, end, archived=archived)


def recovered(client, deadline):
    ordered = chain(map(row, range(2)), LATE, map(row, range(2, 96_000)))
    path = "/query"
    params = {"page": 1}
    seen = set()
    count = 0
    while True:
        data, headers, _, _ = client.exchange("GET", route(path, 0, 96_000, limit=1000, **params), deadline)
        rows = data.splitlines()
        expect(len(rows) <= 1000, "at most 1000 rows per /query page", f"{len(rows)} rows")
        for record in rows:
            expected = next(ordered, None)
            expect(expected is not None, "exactly 96003 ordered recovery rows", "extra row")
            count += 1
            check_row(record, expected, f"/query recovery row {count}")
        cursor = headers.get("Bog-Next-Cursor")
        if cursor is None:
            break
        expect(cursor and cursor not in seen, "Bog-Next-Cursor to advance or be absent", "empty or repeated cursor")
        seen.add(cursor)
        params = {"cursor": cursor}
    expect(count == 96_003, "exactly 96003 ordered recovery rows", f"{count} rows")


def journey(args, bog):
    baseline = Bog(bundled("bog-v8.0.0"), args.workdir, extra_args=["-ocsf=false"])
    bog.extra_args = ["-ocsf=false"]
    deadline = time.monotonic() + 110
    with running(baseline, deadline), Client(baseline, 3) as client:
        seed(client, 0, 48_000, deadline, archived=True)

    with running(bog, deadline, fresh=False, clean=False), Client(bog, 3) as client:
        seed(client, 48_000, 96_000, deadline)
        client.post(encode(LATE), deadline)
        code = bog.kill(timeout=2)
        expect(code == -signal.SIGKILL, "Bog to be reaped after SIGKILL", f"exit {bog.proc.returncode}")

    with running(bog, deadline, fresh=False), Client(bog, 3) as client:
        recovered(client, deadline)
        data, _, _, _ = client.exchange("GET", route("/events", 0, 96_000, class_uid=3002), deadline, status=403)
        expect(data == b"OCSF disabled\n", "/events 403 body 'OCSF disabled\\n'", repr(data[:120]))
        remaining(deadline, "recovery checks to finish within 110s of first launch")


if __name__ == "__main__":
    run(journey, cleanup=False)
