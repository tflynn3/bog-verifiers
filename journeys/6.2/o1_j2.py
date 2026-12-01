"""Continue exact raw pagination across a v6.1.0 upgrade and RC crash."""

import time
from itertools import islice
from pathlib import Path
from urllib.parse import urlencode

from common import (BASELINE, check_row, checkpoint, ingest, raw_line, reap_on_failure,
                    remaining, request, row, start, stop, timestamp)
from lib import Bog, expect, run

KEY = "req-6429c0daef0c7e98126b"
A = row(0, f"café {KEY} A ")
B = row(0, f"café {KEY} B")
C = row(0, f"café {KEY} C")
START, END = timestamp(-2000), timestamp(1000)


def seed(bog, corpus, deadline):
    with (corpus / "loghub-6.2" / "Apache.log").open("rb") as apache:
        for first in (0, 1000):
            lines = list(islice(apache, 1000))
            if len(lines) != 1000:
                raise ValueError("bundled Apache prefix has fewer than 2000 lines")
            ingest(bog, deadline, (row(i - 2000, raw_line(raw).decode("utf-8", errors="replace"))
                                   for i, raw in enumerate(lines, first)))
    ingest(bog, deadline, [A, B, row(0, f"café REQ-{KEY[4:]} other"),
                           row(1000, f"café {KEY} outside")])
    checkpoint(bog, deadline, 2004, packed=True)


def walk(bog, deadline):
    cursor = None
    for index, wanted in enumerate((A, B, C, C), 1):
        action = f"GET /query page {index}"
        status, headers, body = bog.query_response(START, END, contains=KEY, limit=1,
                                                   page=1 if index == 1 else None, cursor=cursor,
                                                   timeout=remaining(deadline, action), raw_headers=True)
        expect(status == 200, f"{action} to return HTTP 200", f"HTTP {status}, body {body[:100]!r}")
        check_row(body, wanted, action)
        next_cursors = [value for name, value in headers if name.lower() == "bog-next-cursor"]
        if index < 4:
            expect(len(next_cursors) == 1 and next_cursors[0], f"{action} to return one nonempty Bog-Next-Cursor",
                   f"{len(next_cursors)} cursor headers, {sum(map(bool, next_cursors))} nonempty")
            cursor = next_cursors[0]
        else:
            expect(not next_cursors, f"{action} to return no Bog-Next-Cursor", "a cursor header")
    request(bog, deadline, "DELETE", "/query?" + urlencode({"cursor": cursor}), 204)


def journey(args, bog: Bog):
    baseline = Bog(BASELINE, args.workdir)
    deadline = args.deadline - 2
    with reap_on_failure(args.deadline, baseline, bog):
        start(baseline, deadline)
        seed(baseline, Path(args.corpus), min(deadline, time.monotonic() + 20))
        stop(baseline, deadline)

        start(bog, deadline)
        ingest(bog, deadline, [C, C])
        stop(bog, deadline, crash=True)
        start(bog, deadline)

        walk(bog, deadline)
        status, _, body = bog.query_response(START, END, contains=KEY + "!",
                                             timeout=remaining(deadline, "ordinary GET /query miss"))
        expect(status == 200 and body == b"", "ordinary GET /query miss to return 200 with an empty body",
               f"HTTP {status}, body {body[:100]!r}")
        request(bog, deadline, "PUT", "/query", 405)
        stop(bog, deadline)


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
