"""Check raw-only archive rollover, restart and full raw history fidelity."""

from contract import (Client, Work, checkpoint, cleanup, document, ingest_range, post,
                      route, search, start, stop, walk)
from fixture import exact_row, rollover_row
from lib import Bog, expect, run

FIRST, SEALED = 120_000, 240_000
RAW = route(contains="rollprobe", limit=3)


def archive_fields(value):
    count, oldest = value.get("archive_count"), value.get("oldest_archive_id")
    expect(type(count) is int and count > 0 and isinstance(oldest, str) and bool(oldest),
           "/checkpointz to report a positive archive_count and nonempty oldest_archive_id",
           f"count={count!r}, oldest ID={oldest!r}")
    return count, oldest


def disabled_events(client, deadline):
    path = route("/events", class_uid=3002)
    data, headers, _ = client.exchange(deadline, "GET", path, status=403)
    content_type = headers.get("Content-Type")
    expect(content_type == "text/plain; charset=utf-8" and data == b"OCSF disabled\n",
           "valid GET /events with OCSF disabled to return text/plain; charset=utf-8 and 'OCSF disabled\\n'",
           f"Content-Type {content_type!r}, body {data[:100]!r}")
    client.exchange(deadline, "GET", "/events", status=400)
    data, headers, _ = client.exchange(deadline, "POST", "/events", status=405)
    expect(headers.get("Allow") == "GET" and data == b"",
           "POST /events to return Allow: GET and an empty body",
           f"Allow {headers.get('Allow')!r}, body {data[:100]!r}")


def journey(args, bog: Bog):
    bog.extra_args.append("-ocsf=false")
    work = Work(92)
    first, last = rollover_row(0), rollover_row(SEALED)

    with cleanup(bog):
        start(bog)
        with work.phase() as deadline, Client(bog) as admin:
            total = ingest_range(bog, rollover_row, 0, FIRST, deadline)
            first_count, first_id = archive_fields(checkpoint(admin, deadline, "archived_rows", FIRST))

            def during_rollover(index, _ack):
                if index == FIRST:
                    with Client(bog) as reader:
                        search(reader, RAW, [first], deadline)

            total += ingest_range(bog, rollover_row, FIRST, SEALED, deadline, on_ack=during_rollover)
            sealed_count, sealed_id = archive_fields(checkpoint(admin, deadline, "archived_rows", SEALED))
            expect(sealed_count > first_count and sealed_id == first_id,
                   "archive_count to increase through rollover with the same oldest_archive_id",
                   f"count {first_count} to {sealed_count}, oldest ID {first_id!r} to {sealed_id!r}")
            post(admin, [last], deadline)
            search(admin, RAW, [first, last], deadline)
            archived = document(admin, "/checkpointz", deadline).get("archived_rows")
            expect(archived == SEALED, f"archived_rows={SEALED} alongside the newly acknowledged raw match",
                   f"archived_rows={archived!r}")
            if total + len(last["line"]) + 1 != 21_121_655:
                raise RuntimeError(f"wrong rollover fixture size: {total + len(last['line']) + 1}")
        stop(bog)

        start(bog, fresh=False)
        with work.phase() as deadline, Client(bog) as admin:
            restart_count, restart_id = archive_fields(document(admin, "/checkpointz", deadline))
            expect(restart_count >= sealed_count and restart_id == first_id,
                   "restart to preserve the oldest_archive_id and at least the pre-restart archive_count",
                   f"count {sealed_count} to {restart_count}, oldest ID {first_id!r} to {restart_id!r}")
            search(admin, RAW, [first, last], deadline)
            recovered = 0
            for i, row in enumerate(walk(admin, deadline)):
                expect(i <= SEALED, f"the raw snapshot to contain exactly {SEALED + 1} rows", f"extra row {i}")
                exact_row(row, rollover_row(i), "paginated /query", index=i)
                recovered += 1
            expect(recovered == SEALED + 1, f"the raw snapshot to contain {SEALED + 1} exact ordered rows",
                   f"{recovered} rows")
            disabled_events(admin, deadline)
        stop(bog)


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
