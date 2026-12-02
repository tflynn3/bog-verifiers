"""HTTP assertions and bounded cleanup for the 7.2 request journeys."""

import signal
import sys
import time
from contextlib import contextmanager
from pathlib import Path

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOURNEYS))
sys.path.append(str(JOURNEYS / "7.1"))
from lib import JourneyFailed, expect
from common import (NDJSON, check_rows, checkpoint, decode_rows, encode_rows, exchange,
                    has_rows, phase, remaining, timestamp, url, watch_peak)


def requests_path(request_id, start, end, limit, *, include_service=True):
    service = {"service": "api"} if include_service else {}
    return url("/query/requests", request_id=request_id, start=start, end=end, limit=limit, **service)


def verify_reply(response, originals, action, *, comparator_id=None):
    status, headers, body = response
    expect(status == 200, f"{action} to return HTTP 200", f"HTTP {status}, body {body[:120]!r}")
    if not originals:
        expect(body == b"", f"{action} to return zero bytes", repr(body[:160]))
        return
    expect(body.endswith(b"\n"), f"{action} to return complete NDJSON records", repr(body[-120:]))
    rows = decode_rows(body, action)
    if comparator_id is not None:
        mapped = []
        for row in rows:
            fields = row.get("service"), row.get("request_id")
            expect(fields == ("api", comparator_id), f"{action} to return exact service and request_id", repr(fields))
            mapped.append({"ts": row.get("_time"), "line": row.get("_msg")})
        rows = mapped
    else:
        media = next((value for name, value in headers.items() if name.lower() == "content-type"), "")
        expect(media.partition(";")[0].strip().lower() == "application/x-ndjson",
               f"{action} to return application/x-ndjson", f"Content-Type {media!r}")
    check_rows(rows, originals, action)


def lookup(bog, deadline, request_id, start, end, limit, originals):
    response = exchange(bog, deadline, "GET", requests_path(request_id, start, end, limit),
                        status=None, call_timeout=2)
    verify_reply(response, originals, f"GET /query/requests for {request_id}")


def post(bog, deadline, body, *, path="/ingest", status=204, call_timeout=2):
    exchange(bog, deadline, "POST", path, status, body=body, headers=NDJSON, call_timeout=call_timeout)


@contextmanager
def managed(server, deadline, *, require_success=False):
    """Attempt graceful shutdown on every path, then force reaping if needed."""
    try:
        yield
    finally:
        failed = sys.exc_info()[0] is not None
        proc = server.proc
        if proc is not None:
            try:
                code = server.stop(timeout=max(0.001, min(4, deadline - time.monotonic() - 2)))
                if not failed:
                    expected = "process to exit and be reaped on SIGTERM within 4s"
                    expect(code is not None, expected, f"process already exited with status {proc.returncode}")
                    if require_success:
                        expect(code == 0, "SIGTERM shutdown to exit 0", f"process status {code}")
            except JourneyFailed:
                if not failed:
                    raise
            finally:
                if proc.poll() is None:
                    try:
                        server.kill(timeout=max(0.001, min(2, deadline - time.monotonic())))
                    except JourneyFailed:
                        if not failed:
                            raise


def boot(args, bog, *, fresh=True):
    bog.start(timeout=min(8, remaining(args.deadline - 2, "Bog to become healthy within the journey cap")),
              request_timeout=2, create_data_dir=fresh)


def wait_checkpoint(bog, deadline, count, *, retired=False, description, call_timeout=2):
    checkpoint(bog, deadline,
               lambda report: has_rows(report, count) and
               (not retired or report.get("ordinary_wal_retired") is True),
               description, call_timeout=call_timeout)
