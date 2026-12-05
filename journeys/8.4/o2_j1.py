"""Search archived and late local rows with exact raw and OCSF filters."""

from archive import (AUDIT, SSH, Bog, checkpoint, events, events_path, expect, header, ingest, installation,
                     offload, query_page, restart, row, run, stamp, status_is, walk)


def journey(args, bog: Bog):
    start, end = stamp(), stamp(2)
    success, audit = row(SSH), row(AUDIT)
    failure = row(SSH.replace("Accepted", "Failed", 1), 1)
    original = [success, success, audit]
    expected = [*original, success, failure]

    def search():
        first = query_page(bog, start, end, contains="arch84", page=1, limit=1)
        expect(len(first[0]) == 1 and first[1], "raw first page of one row with continuation",
               f"{len(first[0])} rows, cursor present={bool(first[1])}")
        walk(bog, first, start, end, expected, 1, contains="arch84")

    with installation(bog, "mixed", term=5):
        ingest(bog, original)
        checkpoint(bog, 3, 8)
        offload(bog, stamp(1), 3)
        restart(bog, term=5)
        ingest(bog, [success, failure])
        search()
        for status, expected_ssh in ((1, [success] * 3), (2, [failure])):
            filters = {"class_uid": 3002, "user.name": "arch84", "status_id": status}
            for event in events(bog, start, end, expected_ssh, **filters):
                expect(event.get("status_id") == status and isinstance(event.get("user"), dict)
                       and event["user"].get("name") == "arch84",
                       "OCSF authentication projection of arch84 and requested status", repr(event)[:240])
        event, = events(bog, start, end, [audit], class_uid=1007, **{"process.cmd_line": "stat /srv/arch84"})
        actor = event.get("actor")
        user = actor.get("user") if isinstance(actor, dict) else None
        expect(isinstance(user, dict) and user.get("uid") == "1000", "OCSF audit actor.user.uid 1000", repr(actor))
        status_is(bog.query_response(start, end, contains="absentarch84", timeout=3), 200, "literal miss", b"")
        headers, _ = status_is(bog.request("POST", "/query", timeout=3), 405, "POST /query")
        allow = {method.strip() for method in (header(headers, "Allow") or "").split(",")}
        expect(allow == {"GET", "DELETE"}, "Allow GET, DELETE", repr(header(headers, "Allow")))
        status_is(bog.request("DELETE", "/query", timeout=3), 400, "DELETE /query without a cursor")
        bog.extra_args.append("-ocsf=false")
        restart(bog, term=5)
        search()
        url = events_path(start, end, {"class_uid": 3002})
        status_is(bog.request("GET", url, timeout=3), 403, "valid OCSF query with OCSF disabled")


if __name__ == "__main__":
    run(journey, timeout=100, cleanup=False)
