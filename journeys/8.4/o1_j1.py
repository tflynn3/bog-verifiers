"""Keep a captured local view through concurrent archive publication."""

from hashlib import sha256
from urllib.parse import urlencode

from archive import (Bog, Tail, allocated, checkpoint, expect, held_offload, ingest, installation,
                     offload, query_page, receipt, row, run, same_rows, stamp, status_is, wait_for, walk)


def fixture(i):
    digest = sha256(str(i).encode()).hexdigest()
    lines = (f"svc=api trace={digest} path=/orders/{i}",
             f'192.0.2.7 - - [02/Jan/2026:00:00:00 +0000] "GET /v1/{digest} HTTP/1.1" 200 {i}',
             f"Jan 2 00:00:00 edge kernel: retry device {digest} block {i}")
    return row(lines[i % 3], milliseconds=i)


def journey(args, bog: Bog):
    originals = [fixture(i) for i in range(16384)]
    day = 86400
    start, cutoff, end = stamp(), stamp(day), stamp(2 * day)
    hot = row("hot", day)
    with installation(bog, "j1") as s3:
        for i in range(0, len(originals), 512):
            ingest(bog, originals[i:i + 512])
        checkpoint(bog, len(originals), 15)
        baseline = allocated(bog.data_dir)
        first = query_page(bog, start, end, page=1, limit=1000)
        expect(0 < len(first[0]) <= 1000 and first[1], "first snapshot page and next cursor",
               f"{len(first[0])} rows, cursor present={bool(first[1])}")
        with Tail(bog) as tail, held_offload(bog, s3, cutoff, 20) as result:
            tail.expect_row(hot, ingest(bog, [hot], timeout=1))
            expect(not s3.replied.is_set(), "first S3 PUT reply held through hot SSE", "reply already released")
            s3.release.set()
            receipt(result(), len(originals), len(originals))
        token = walk(bog, first, start, end, originals, 1000)
        pinned = allocated(bog.data_dir)
        expect(pinned * 4 >= baseline, "at least 25% of baseline local allocation before cursor retirement",
               f"{pinned} of {baseline} bytes")
        response = bog.request("DELETE", "/query?" + urlencode({"cursor": token}), timeout=3)
        status_is(response, 204, "DELETE /query with capture cursor", b"")

        def reclaimed(left):
            size = allocated(bog.data_dir, timeout=min(3, left))
            return size * 4 < baseline, f"{size} of {baseline} bytes"

        wait_for(reclaimed, 8, "local allocation below 25% of baseline within 8s of DELETE")
        objects = s3.snapshot()
        offload(bog, cutoff, 0, timeout=20)
        expect(s3.snapshot() == objects, "repeated cutoff to create no new S3 objects",
               f"{len(s3.snapshot() - objects)} new objects")
        checkpoint(bog, len(originals) + 1, 8)
        offload(bog, end, 1, len(originals) + 1, timeout=20)
        same_rows(query_page(bog, cutoff, end)[0], [hot], "next-day query")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
