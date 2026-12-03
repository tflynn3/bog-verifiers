"""Check raw, SSH and audit search across archives, the live prefix and restart."""

from contract import (Client, Work, checkpoint, cleanup, document, ingest_range, peak,
                      post, route, search, start, stop, watch_memory)
from fixture import address, audit_row, digest
from lib import Bog, expect, run

FIRST, SEALED = 160_000, 164_000
MARKER = "auditprobe"
COMMAND = f"stat /var/lib/{MARKER}"
RAW = route(contains=MARKER, limit=5)


def event_path(class_uid, field, value):
    return route("/events", class_uid=class_uid, status_id=1, limit=3, **{field: value})


def check_hits(client, deadline):
    search(client, RAW, [audit_row(i) for i in (0, 1, SEALED, SEALED + 1)], deadline)
    for class_uid, field, value, indices in (
        (3002, "user.name", MARKER, (0, SEALED)),
        (1007, "process.cmd_line", COMMAND, (1, SEALED + 1)),
    ):
        search(client, event_path(class_uid, field, value), [audit_row(i) for i in indices], deadline,
               events=[{"class_uid": class_uid, "status_id": 1, field: value,
                        "src_endpoint.ip": address(*digest(i)[:3])} for i in indices])


def journey(args, bog: Bog):
    work = Work(92)
    with cleanup(bog), watch_memory(bog):
        start(bog)
        with work.phase() as deadline, Client(bog) as admin:
            total = ingest_range(bog, audit_row, 0, FIRST, deadline)
            checkpoint(admin, deadline, "archived_rows", FIRST)
            total += ingest_range(bog, audit_row, FIRST, SEALED, deadline)
            checkpoint(admin, deadline, "archived_rows", SEALED)
            live = [audit_row(SEALED), audit_row(SEALED + 1)]
            ack = post(admin, live, deadline)
            check_hits(admin, min(deadline, ack + 1))
            archived = document(admin, "/checkpointz", deadline).get("archived_rows")
            expect(archived == SEALED, f"archived_rows={SEALED} immediately after the mixed archive and live searches",
                   f"archived_rows={archived!r}")
            total += sum(len(row["line"]) + 1 for row in live)
            if total != 19_178_823:
                raise RuntimeError(f"wrong OCSF fixture size: {total}")
            peak(bog)
        stop(bog)

        start(bog, fresh=False)
        with work.phase() as deadline, Client(bog) as admin:
            check_hits(admin, deadline)
            search(admin, event_path(3002, "user.name", MARKER + "x"), [], deadline, events=[])
            search(admin, event_path(1007, "process.cmd_line", COMMAND + "x"), [], deadline, events=[])
            peak(bog)
        stop(bog)


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
