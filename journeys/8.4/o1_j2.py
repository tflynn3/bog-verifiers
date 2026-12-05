"""Recover an interrupted archive publication and fail closed on bad objects."""

from archive import (SSH, Bog, Tail, checkpoint, events, events_path, expect, header, held_offload, ingest,
                     installation, offload, query_page, restart, row, run, same_rows, stamp, status_is)


def journey(args, bog: Bog):
    day = 86400
    start, cutoff, end = stamp(), stamp(day), stamp(2 * day)
    original, hot, hot2 = row(SSH), row("hot", day), row("hot2", day + 1)
    with installation(bog, "j2") as s3:
        ingest(bog, [original])
        checkpoint(bog, 1, 8)
        with Tail(bog) as tail, held_offload(bog, s3, cutoff, 12):
            tail.expect_row(hot, ingest(bog, [hot], timeout=1))
            expect(not s3.replied.is_set(), "first S3 PUT reply held through SIGKILL", "reply already released")
            bog.kill(timeout=2)
            s3.fault("down")
        restart(bog)
        same_rows(query_page(bog, start, end)[0], [original, hot], "raw recovery during S3 outage")
        offload(bog, cutoff, None)
        s3.fault("ok")
        offload(bog, cutoff, 1, 1)
        with Tail(bog) as tail:
            s3.fault("missing")
            tail.expect_row(hot2, ingest(bog, [hot2], timeout=1))
        restart(bog)
        for mode in ("missing", "corrupt"):
            faults = s3.fault(mode)
            raw = bog.query_response(start, end, page=1, timeout=3)
            url = events_path(start, end, {"class_uid": 3002})
            projected = bog.request("GET", url, timeout=3)
            for action, result in (("paginated raw query", raw), ("OCSF query", projected)):
                headers, _ = status_is(result, 503, f"{action} with S3 {mode}", b"archive unavailable\n")
                expect(header(headers, "Bog-Next-Cursor") is None, f"{action} failure without a cursor", repr(headers))
            expect(s3.fault(mode) > faults, f"an S3 object read subject to {mode}", "no fault reached")
            same_rows(query_page(bog, cutoff, stamp(day + 1))[0], [hot], f"local-only query with S3 {mode}")
        s3.fault("ok")
        same_rows(query_page(bog, start, end)[0], [original, hot, hot2], "raw query after restoring S3")
        events(bog, start, end, [original], class_uid=3002)


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
