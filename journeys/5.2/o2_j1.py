"""Expose the paused shared follower only to accounts with monitor permission."""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from file_follow import A, configure_shared, follow_errors, missing_file, poll, query, request, serving, write_line

B = "2026-01-02T03:04:02Z WARN request=19 timeout"
C = "2026-01-02T03:04:03Z INFO GET /jobs status=200"


def journey(args, bog: Bog):
    deadline = args.deadline - 2
    source = Path(args.workdir).resolve() / "app.log"
    rotated = source.with_name("app.log.1")
    configure_shared(bog, source, ["api"], monitor=True)
    write_line(source, A)

    with serving(bog, deadline):
        poll(query, bog, deadline, [A], project="api")

    write_line(source, B, append=True)
    source.rename(rotated)
    write_line(source, C)
    rotated.unlink()

    with serving(bog, deadline):
        poll(follow_errors, bog, deadline, [dict(missing_file(source), project="api")], account="operator")
        request(bog, deadline, "GET", "/statusz", 403, account="reader")
        headers, _ = request(bog, deadline, "POST", "/statusz", 405, account="operator")
        allow = [value for name, value in headers.items() if name.lower() == "allow"]
        expect(allow == ["GET"], "operator POST /statusz to return Allow: GET", repr(allow))

        started = time.monotonic()
        for tick in range(10):
            time.sleep(max(0, started + tick * 0.2 - time.monotonic()))
            query(bog, deadline, [A], project="api")
        time.sleep(max(0, started + 2 - time.monotonic()))


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
