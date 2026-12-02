"""Walk migrated history and verify acknowledged raw and projected rows after a crash."""

import itertools
import signal
from contextlib import closing

from contract import (baseline_binary, boot, check_original, check_rows, connection, decode_rows,
                      exchange, managed, p95, post, raw_reply, remaining, url, wait_checkpoint)
from fixture import encode, row, seed_batches, seed_rows, timestamp
from lib import Bog, expect, free_port, run

N = 120_000
W = 360_000
WITNESSES = [row(W, ' café "case" '),
             row(W, "Jan 2 00:06:00 edge1 sshd[1]: Failed password for audit-witness from 192.0.2.4 port 2345 ssh2")]


def events_p95(conn, deadline, access):
    samples = []
    for i, original, path in access:
        query = url("/events", start=timestamp(i), end=timestamp(i + 1), limit=1, class_uid=4002,
                    **{"http_request.url.path": path})
        _, data, elapsed = exchange(conn, deadline, "GET", query, reuse=True)
        action = f"HTTP activity query at row {i}"
        entry, = check_rows(decode_rows(data, action), [original], action)
        event = entry.get("event")
        request = event.get("http_request") if isinstance(event, dict) else None
        projected_url = request.get("url") if isinstance(request, dict) else None
        got = projected_url.get("path") if isinstance(projected_url, dict) else None
        expect(got == path, f"{action} to project path {path!r}", repr(got)[:140])
        samples.append(elapsed)
    return p95(samples)


def first_access_rows():
    access = []
    for i, original in enumerate(seed_rows(0, 100_000, N)):
        if ' HTTP/1.1"' in original["line"]:
            request = original["line"].split('"')[1]
            path = request.split()[1].partition("?")[0]
            access.append((i, original, path))
            if len(access) == 40:
                return access
    raise RuntimeError("the pinned fixture does not contain 40 access rows")


def history(conn, deadline, witnesses):
    wanted = itertools.chain(seed_rows(0, N, N), witnesses)
    cursor = None
    last_cursor = None
    seen = 0
    while True:
        params = {"page": 1} if cursor is None else {"cursor": cursor}
        path = url("/query", start=timestamp(0), end=timestamp(W + 1000), limit=1000, **params)
        headers, body, _ = exchange(conn, deadline, "GET", path)
        for entry in decode_rows(body, "GET /query history walk"):
            original = next(wanted, None)
            expect(original is not None, "history walk to return exactly 120004 rows", f"at least {seen + 1} rows")
            check_original(entry, original, f"history row {seen + 1}")
            seen += 1
        cursor = headers.get("Bog-Next-Cursor")
        if cursor is None:
            break
        expect(bool(cursor), "Bog-Next-Cursor to contain a continuation token", "empty header")
        last_cursor = cursor
    expect(seen == N + len(witnesses), "history walk to return exactly 120004 rows", f"{seen} rows")
    expect(last_cursor is not None, "history walk to issue a cursor to retire", "no cursor")
    exchange(conn, deadline, "DELETE", url("/query", cursor=last_cursor), 204)


def check_witnesses(conn, deadline):
    bounds = {"start": timestamp(W), "end": timestamp(W + 1000)}
    _, body, _ = exchange(conn, deadline, "GET", url("/query", contains="café", **bounds))
    raw_reply(body, [WITNESSES[0]] * 2, "café literal query")
    exchange(conn, deadline, "POST", "/query", 405)
    query = url("/events", class_uid=3002, **bounds, **{"user.name": "audit-witness"})
    _, body, _ = exchange(conn, deadline, "GET", query)
    action = "audit-witness authentication query"
    for entry in check_rows(decode_rows(body, action), [WITNESSES[1]] * 2, action):
        event = entry.get("event")
        status = event.get("status_id") if isinstance(event, dict) else None
        expect(type(status) is int and status == 2, f"{action} to project event.status_id=2", repr(status))


def journey(args, bog: Bog):
    baseline = Bog(baseline_binary(), args.workdir)
    deadline = args.deadline - 7
    access = first_access_rows()
    with managed(baseline, args.deadline):
        boot(baseline, deadline)
        with closing(connection(baseline.port)) as conn:
            for batch in seed_batches(stop=100_000, count=N):
                post(conn, deadline, batch)
            wait_checkpoint(conn, deadline, 100_000)
            old = events_p95(conn, deadline, access)

    witnesses = WITNESSES * 2
    with managed(bog, args.deadline):
        boot(bog, deadline, fresh=False)
        with closing(connection(bog.port)) as conn:
            for batch in seed_batches(start=100_000, stop=N, count=N):
                post(conn, deadline, batch)
            wait_checkpoint(conn, deadline, N)
            post(conn, deadline, encode(witnesses))
            code = bog.kill(timeout=min(2, remaining(deadline, "RC SIGKILL and reap within 2s")))
            expect(code == -signal.SIGKILL, "RC to be reaped after SIGKILL", f"exit {bog.proc.returncode}")
        bog.port = free_port()
        boot(bog, deadline, fresh=False)
        with closing(connection(bog.port)) as conn:
            history(conn, deadline, witnesses)
            check_witnesses(conn, deadline)
            candidate = events_p95(conn, deadline, access)

    expect(5 * candidate <= 6 * old + 1_250_000, "RC /events p95 at most 1.2 times v7.2 plus 0.25ms",
           f"{candidate / 1e6:.3f}ms versus {old / 1e6:.3f}ms")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
