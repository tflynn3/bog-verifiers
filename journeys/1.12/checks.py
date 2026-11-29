"""Public API and process checks shared by the 1.12 journeys."""

import json
import re
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

from lib import JourneyFailed, expect, query_difference


T = datetime(2025, 1, 1, tzinfo=timezone.utc)
REQUEST_SECONDS = 2
CLEANUP_SECONDS = 6
NDJSON = {"Content-Type": "application/x-ndjson"}
RFC3339 = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.(?P<fraction>[0-9]{1,9}))?(?P<zone>[Zz]|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)


def timestamp(milliseconds):
    return (T + timedelta(milliseconds=milliseconds)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def time_left(deadline, expected):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, expected, "deadline expired")
    return remaining


@contextmanager
def serving(args, bog, *, restart=False):
    previous = bog.proc
    work_deadline = args.deadline - CLEANUP_SECONDS
    try:
        startup = time_left(work_deadline, "journey to have time for startup and cleanup")
        bog.start(timeout=min(8, startup), request_timeout=REQUEST_SECONDS, create_data_dir=not restart)
        yield work_deadline
        time_left(work_deadline, "journey work to finish in time for cleanup")
    finally:
        if bog.proc is not None and bog.proc is not previous:
            active_error = sys.exc_info()[1]
            expected = "Bog to exit 0 and be reaped within 4s of SIGTERM"
            try:
                code = bog.stop(timeout=max(0, min(4, args.deadline - 2 - time.monotonic())))
            except JourneyFailed as term_error:
                try:
                    bog.kill(timeout=max(0, min(2, args.deadline - time.monotonic())))
                except JourneyFailed as kill_error:
                    expect(False, expected, f"SIGTERM timed out and SIGKILL reap failed ({kill_error})")
                observed = str(term_error).partition("; observed ")[2]
                expect(False, expected, f"{observed} (exit {bog.proc.returncode} after SIGKILL fallback)")
            if active_error is None:
                observed = f"exit {code}" if code is not None else f"already exited with {bog.proc.returncode}"
                expect(code == 0, expected, observed)


def ingest(bog, rows, deadline, phase, *, record_bytes=None):
    records = [(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
               for row in rows]
    if record_bytes is not None and any(len(record) != record_bytes for record in records):
        raise RuntimeError(f"incorrect fixture record size in {phase}")
    body = b"".join(records)
    expected = f"{phase} to return HTTP 204 before the ingest deadline"
    status, _, reply = bog.request("POST", "/ingest", body, NDJSON,
                                   timeout=min(REQUEST_SECONDS, time_left(deadline, expected)))
    expect(status == 204, expected, f"HTTP {status} with body {reply[:120]!r}")
    time_left(deadline, expected)


def wait_checkpoint(bog, rows, work_deadline):
    deadline = min(work_deadline, time.monotonic() + 25)
    expected = f"GET /checkpointz to return HTTP 200 with JSON rows >= {rows} within 25s after ingest"
    observed = "no qualifying response"
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            status, _, body = bog.request("GET", "/checkpointz", timeout=min(REQUEST_SECONDS, remaining))
        except JourneyFailed as exc:
            observed = str(exc).partition("; observed ")[2]
            if bog.proc.poll() is not None:
                expect(False, expected, f"Bog exited with {bog.proc.returncode} ({observed})")
        else:
            try:
                value = json.loads(body) if status == 200 else None
            except (ValueError, RecursionError):
                value = None
            count = value.get("rows") if isinstance(value, dict) else None
            if type(count) is int and count >= rows and time.monotonic() <= deadline:
                return
            observed = f"HTTP {status} with body {body[:120]!r}"
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    expect(False, expected, observed)


def same_instant(actual, wanted):
    match = RFC3339.fullmatch(actual) if isinstance(actual, str) else None
    if not match:
        return False
    fraction = match["fraction"] or ""
    # The fixtures use milliseconds, so a nonzero sub-microsecond component differs.
    if fraction[6:].strip("0"):
        return False
    zone = match["zone"].upper().replace("Z", "+00:00")
    normalized = f"{actual[:19].upper()}.{fraction[:6].ljust(6, '0')}{zone}"
    try:
        return datetime.fromisoformat(normalized) == datetime.fromisoformat(wanted.replace("Z", "+00:00"))
    except ValueError:
        return False


def expect_query(result, phase, rows, *, has_cursor=False):
    status, headers, body = result
    expect(status == 200, f"{phase} to return HTTP 200", f"HTTP {status} with body {body[:120]!r}")
    cursor = next((value for key, value in headers.items() if key.lower() == "bog-next-cursor"), None)
    if has_cursor:
        expect(bool(cursor), f"{phase} to include a nonempty Bog-Next-Cursor", repr(cursor))
    else:
        expect(cursor is None, f"{phase} to omit Bog-Next-Cursor", repr(cursor)[:120])
    if not rows:
        expect(body == b"", f"{phase} to return zero body bytes", f"{len(body)} bytes")
        return cursor

    try:
        actual = [json.loads(raw.decode("utf-8")) for raw in body.splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{phase} to return UTF-8 NDJSON records", repr(exc))
    expect(len(actual) == len(rows), f"{phase} to return {len(rows)} rows", f"{len(actual)} rows")
    for index, (got, wanted) in enumerate(zip(actual, rows), 1):
        expected = f"{phase} row {index} to preserve its timestamp instant and raw line"
        expect(isinstance(got, dict), expected, repr(got)[:120])
        expect(same_instant(got.get("ts"), wanted["ts"]), expected, f"timestamp {got.get('ts')!r}"[:120])
        if got.get("line") != wanted["line"]:
            expect(False, expected, query_difference(wanted, {"ts": wanted["ts"], "line": got.get("line")}))
    return cursor
