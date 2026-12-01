"""Drain a running standalone follower's renamed file before the replacement."""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from file_follow import A, paused, poll, query, request, serving, write_line

B = "2026-01-02T03:04:02Z WARN retry request=18"
C = "2026-01-02T03:04:02Z INFO GET /ready status=200"


def journey(args, bog: Bog):
    deadline = args.deadline - 10  # Leave time for SIGTERM and SIGKILL on failure.
    source = Path(args.workdir).resolve() / "app.log"
    rotated = source.with_name("app.log.1")
    write_line(source, A)
    bog.extra_args = ["-follow-file", str(source)]

    with serving(bog, deadline, graceful_cleanup=True):
        poll(query, bog, deadline, [A])
        source.rename(rotated)
        time.sleep(1)
        request(bog, deadline, "GET", "/healthz", 200)
        expect(not source.exists(), "app.log to remain absent during the health check", "app.log exists")
        with paused(bog, deadline):
            write_line(rotated, B, append=True)
            write_line(source, C)
        poll(query, bog, deadline, [A, B, C])


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
