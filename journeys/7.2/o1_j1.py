"""Trace retained and newly acknowledged rows before and after an abrupt restart."""

import json
import signal

from contract import (boot, encode_rows, exchange, has_rows, lookup, managed, phase, post,
                      remaining, requests_path, wait_checkpoint)
from lib import Bog, expect, run

T = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:00:03Z"


def row(seconds, line):
    return {"ts": f"2026-01-02T00:00:0{seconds}Z", "line": line}


def journey(args, bog: Bog):
    old = row(0, "service=api request_id=r-7 stage=old")
    access = row(2, '192.0.2.5 - - [02/Jan/2026:00:00:02 +0000] '
                 '"GET /v1?service=api&request_id=r%2D7 HTTP/1.1" 200 17')
    late = row(2, "service=api request_id=r-7 stage=late café")
    early = row(1, "service=api request_id=r-7 stage=early")
    added = [late, early, row(1, "service=api request_id=r-70"),
             row(1, "service=worker request_id=r-7"), row(1, "service=api request_id=R-7"),
             row(3, "service=api request_id=r-7 stage=end")]
    wanted = [old, early, access, late]
    deadline = args.deadline - 2

    with managed(bog, args.deadline):
        boot(args, bog)
        post(bog, deadline, encode_rows([old, access]))
        wait_checkpoint(bog, min(deadline, phase(args, 12)), 2,
                        description="GET /checkpointz to report rows=2 within 12s")

        post(bog, deadline, encode_rows(added))
        lookup(bog, deadline, "r-7", T, END, 10, wanted)
        _, _, body = exchange(bog, deadline, "GET", "/checkpointz", call_timeout=2)
        try:
            report = json.loads(body.decode("utf-8"))
        except (ValueError, RecursionError) as exc:
            expect(False, "GET /checkpointz to return JSON with rows=2", repr(exc))
        expect(isinstance(report, dict) and has_rows(report, 2),
               "GET /checkpointz immediately after the hit to report rows=2", repr(report)[:150])

        lookup(bog, deadline, "absent", T, END, 10, [])
        exchange(bog, deadline, "GET", requests_path("r-7", T, END, 10, include_service=False),
                 400, call_timeout=2)
        for path in ("/query", "/query/requests"):
            exchange(bog, deadline, "POST", path, 405, call_timeout=2)

        code = bog.kill(timeout=min(2, remaining(deadline, "SIGKILL and reap within 2s")))
        expect(code == -signal.SIGKILL, "Bog to be killed and reaped within 2s", f"exit {bog.proc.returncode}")
        boot(args, bog, fresh=False)
        lookup(bog, deadline, "r-7", T, END, 10, wanted)
        lookup(bog, deadline, "absent", T, END, 10, [])


if __name__ == "__main__":
    run(journey, timeout=50, cleanup=False)
