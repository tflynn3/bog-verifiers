"""Wire and process checks shared by the 6.2 journeys."""

import json
import signal
import sys
import time
from contextlib import contextmanager
from pathlib import Path

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOURNEYS))
sys.path.append(str(JOURNEYS / "6.1"))
from lib import JourneyFailed, expect
from packed import NDJSON, encode_rows, records, remaining, request, same_timestamp, timestamp, wait_for

BASELINE = JOURNEYS.parent / "bog-v6.1.0"


def raw_line(raw):
    return raw.removesuffix(b"\n").removesuffix(b"\r")


def row(ms, line):
    return {"ts": timestamp(ms), "line": line}


def ingest(bog, deadline, rows):
    request(bog, deadline, "POST", "/ingest", 204, body=encode_rows(rows), headers=NDJSON)


def checkpoint(bog, deadline, rows, *, packed=False):
    action = f"GET /checkpointz to report rows={rows}"
    if packed:
        action += " and packed_rows>0"

    def sample():
        try:
            status, _, body = bog.request("GET", "/checkpointz", timeout=min(1, remaining(deadline, action)))
        except JourneyFailed as exc:
            return False, str(exc).partition("; observed ")[2]
        if status != 200:
            return False, f"HTTP {status}, body {body[:100]!r}"
        try:
            payload = json.loads(body)
            actual = payload["rows"]
            packed_rows = payload.get("packed_rows")
        except (ValueError, KeyError, TypeError, RecursionError):
            return False, f"invalid checkpoint status {body[:100]!r}"
        good = type(actual) is int and actual == rows
        if packed:
            good = good and type(packed_rows) is int and packed_rows > 0
        return good, f"rows={repr(actual)[:60]}, packed_rows={repr(packed_rows)[:60]}"

    wait_for(deadline, action + " before the seed deadline", sample)


def check_row(body, wanted, action):
    actual = iter(records(body, action))
    first = next(actual, None)
    count = 0 if first is None else 1 + (next(actual, None) is not None)
    expect(count == 1, f"{action} to return exactly one row", "at least 2 rows" if count == 2 else "0 rows")
    expect(same_timestamp(first[0], wanted["ts"]) and first[1] == wanted["line"].encode("utf-8"),
           f"{action} to return the original row {repr(wanted)[:155]}", repr(first)[:155])


def start(bog, deadline):
    action = "GET /ready to return 200 within 8s of launch"
    bog.start(timeout=min(8, remaining(deadline, action)), probe_path="/ready",
              create_data_dir=not bog.data_dir.exists())


def stop(bog, deadline, *, crash=False):
    sig, seconds, wanted = (signal.SIGKILL, 2, -signal.SIGKILL) if crash else (signal.SIGTERM, 4, 0)
    action = f"Bog to exit {wanted} and be reaped within {seconds}s of {sig.name}"
    code = bog.stop(sig, timeout=min(seconds, remaining(deadline, action)))
    expect(code == wanted, action, f"exit {bog.proc.returncode}")


@contextmanager
def reap_on_failure(hard_deadline, *servers):
    try:
        yield
    finally:
        for bog in servers:
            if bog.proc is not None and bog.proc.poll() is None:
                stop(bog, hard_deadline, crash=True)
