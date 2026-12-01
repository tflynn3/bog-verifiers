"""Public HTTP and process checks shared by the 6.4 journeys."""

import json
import re
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOURNEYS))
sys.path.append(str(JOURNEYS / "6.1"))
from lib import JourneyFailed, expect
from packed import NDJSON, encode_rows, remaining, timestamp_key, wait_for

T = datetime(2026, 1, 1, tzinfo=timezone.utc)
T_SHARED = T + timedelta(days=1)
TERM_SECONDS = 8
KILL_SECONDS = 2


def timestamp(ms, epoch=T):
    return (epoch + timedelta(milliseconds=ms)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def row(ms, line, epoch=T):
    return {"ts": timestamp(ms, epoch), "line": line}


def bounds(start, end, epoch=T):
    return {"start": timestamp(start, epoch), "end": timestamp(end, epoch)}


def query(path, **params):
    return path + "?" + urlencode(params, safe=":")


def work_deadline(args):
    return args.deadline - TERM_SECONDS - KILL_SECONDS


def start(bog, deadline, *, reuse=False):
    bog.start(timeout=min(8, remaining(deadline, "GET /healthz to return 200 within 8s")),
              request_timeout=4, create_data_dir=not reuse)
    return time.monotonic()


def terminate(bog, deadline):
    action = "Bog to be reaped within 8s of SIGTERM"
    try:
        timeout = min(TERM_SECONDS, remaining(deadline - KILL_SECONDS, action))
        code = bog.stop(timeout=timeout)
        expect(code is not None, action, f"process already exited with status {bog.proc.returncode}")
    finally:
        bog.kill(timeout=KILL_SECONDS)


@contextmanager
def serving(args, bog, *, reuse=False):
    try:
        yield start(bog, work_deadline(args), reuse=reuse)
    except BaseException as failure:
        if bog.proc is not None and bog.proc.poll() is None:
            try:
                terminate(bog, args.deadline)
            except JourneyFailed as cleanup:
                raise JourneyFailed(f"{failure} (shutdown: {cleanup})") from None
        raise
    else:
        terminate(bog, args.deadline)


def exchange(bog, deadline, method, path, *, headers=None, body=None):
    action = f"{method} {path.partition('?')[0]} to complete within 4s and before its deadline"
    before = time.monotonic()
    response = bog.request(method, path, body=body, headers=headers, timeout=min(4, remaining(deadline, action)))
    expect(time.monotonic() <= min(before + 4, deadline), action, "response arrived after the deadline")
    return response


def checked(bog, deadline, method, path, status=200, **kwargs):
    response = exchange(bog, deadline, method, path, **kwargs)
    actual, _, body = response
    expect(actual == status, f"{method} {path.partition('?')[0]} to return HTTP {status}",
           f"HTTP {actual}, body {body[:150]!r}")
    return response


def ingest(bog, deadline, rows, path="/ingest", headers=None):
    checked(bog, deadline, "POST", path, 204, headers={**NDJSON, **(headers or {})},
            body=encode_rows(rows))


def identifier(value):
    return (isinstance(value, str) and bool(value)) or type(value) is int


def records(body, action, *, learned=False):
    rows = {}
    if not body:
        return rows
    for line in body.removesuffix(b"\n").split(b"\n"):
        try:
            record = json.loads(line.decode("utf-8"))
            key = timestamp_key(record["ts"])
            if key is None or not isinstance(record["line"], str):
                raise ValueError("invalid ts or line")
            if learned:
                if not identifier(record["pattern"]) or not isinstance(record["fields"], list):
                    raise ValueError("invalid pattern ID or fields list")
                field_ids = set()
                for field in record["fields"]:
                    field_id = field["id"]
                    if (not identifier(field_id) or field_id in field_ids or
                            not isinstance(field["type"], str) or not field["type"] or "value" not in field):
                        raise ValueError("invalid or duplicate field ID, type or value")
                    field_ids.add(field_id)
        except (ValueError, KeyError, TypeError, RecursionError) as exc:
            expect(False, f"{action} to return valid UTF-8 NDJSON rows", repr(exc))
        expect(key not in rows, f"{action} to return rows with unique timestamps", f"repeated {record['ts']!r}")
        rows[key] = record
    return rows


def matching_fields(record, kind, value):
    ids = set()
    for field in record["fields"]:
        if field["type"] != kind:
            continue
        actual = field["value"]
        if kind == "integer":
            if isinstance(actual, str) and re.fullmatch(r"[+-]?[0-9]+", actual):
                try:
                    actual = int(actual)
                except ValueError:
                    continue
            if type(actual) is not int:
                continue
        if actual == value:
            ids.add(field["id"])
    return ids


def exact_rows(rows, originals, action):
    """Require exact source lines at all returned timestamps; omissions are scored separately."""
    for key, record in rows.items():
        expect(key in originals, f"{action} to return timestamps only within bounds and present in the fixture",
               repr(record["ts"]))
        expect(record["line"] == originals[key], f"{action} to preserve the raw line at {record['ts']}",
               repr(record["line"])[:180])


def only_row(body, wanted, action, *, learned=False):
    rows = records(body, action, learned=learned)
    expect(len(rows) == 1, f"{action} to return exactly one row", f"{len(rows)} rows")
    exact_rows(rows, {timestamp_key(wanted["ts"]): wanted["line"]}, action)


def originals(rows):
    return {timestamp_key(record["ts"]): record["line"] for record in rows}
