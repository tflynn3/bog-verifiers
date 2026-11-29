"""Fixtures and public API checks for the Bog 1.21 journeys."""

import json
import re
import signal
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from lib import JourneyFailed, expect, query_difference


TOTAL_SECONDS = 114
HTTP_SECONDS = 5
REAP_SECONDS = 2
PEAK_LIMIT_KIB = 262144
A = "E7142AX9-retry"
B = "E7142BX9-retry"
WINDOWS = " ".join(code[i:i + 7] for code in (A, B) for i in range(len(code) - 6))
EPOCH = datetime(2025, 1, 1, tzinfo=timezone.utc)
RFC3339 = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.([0-9]{1,9}))?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
    re.IGNORECASE,
)


def timestamp(i):
    instant = EPOCH + timedelta(milliseconds=i)
    return instant.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def record(i, hits, timestamp_overrides=None):
    templates = (
        f"app WARN req={i} ms={i % 503}",
        f"access 192.0.2.{1 + i % 254} GET /orders/{i} 502",
        f"kernel WARN dev=vd{i % 8} sector={i}",
    )
    line = f"{templates[i % 3]} {WINDOWS}"
    if i in hits:
        line += f" {A}"
    j = 0
    while len(line) < 980:
        line += f" hop={j} peer=10.0.0.{1 + (i + j) % 61} route=/svc/{(i + j) % 31}"
        j += 1
    ts_index = i if timestamp_overrides is None else timestamp_overrides.get(i, i)
    return {"ts": timestamp(ts_index), "line": line[:980]}


def time_left(deadline, expected):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, expected, "deadline expired")
    return remaining


def check_peak(proc):
    path = Path(f"/proc/{proc.pid}/status")
    try:
        for line in path.read_text().splitlines():
            if line.startswith("VmHWM:"):
                amount, unit = line.split()[1:]
                if unit != "kB":
                    raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
                expect(int(amount) <= PEAK_LIMIT_KIB, f"Bog VmHWM <= {PEAK_LIMIT_KIB} KiB", f"{amount} KiB")
                return
    except FileNotFoundError:
        pass
    code = proc.poll()
    expect(code is None, "Bog to stay running while measuring VmHWM", f"exit {code}")
    raise RuntimeError(f"missing VmHWM in {path}")


def kill_on_failure(bog, failure):
    try:
        bog.kill(timeout=REAP_SECONDS)
    except JourneyFailed as cleanup_error:
        if isinstance(failure, JourneyFailed):
            return JourneyFailed(f"{failure} (cleanup: {cleanup_error})")
    return failure


@contextmanager
def watch_peak(bog):
    done = threading.Event()
    failures = []

    def monitor():
        try:
            while not done.is_set():
                check_peak(bog.proc)
                done.wait(0.02)
        except Exception as failure:
            # Kill promptly even if the main thread is waiting for a response.
            failures.append(kill_on_failure(bog, failure))

    watcher = threading.Thread(target=monitor)
    watcher.start()
    try:
        yield
    finally:
        done.set()
        watcher.join()
        if failures:
            raise failures[0]
    check_peak(bog.proc)


@contextmanager
def serving(args, bog, *, crash=False):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure Bog VmHWM")
    work_deadline = args.deadline
    expected = f"the journey's normal steps to finish within {TOTAL_SECONDS}s"
    try:
        bog.extra_args[:] = ["-query-work-budget=4194304"]
        bog.start(timeout=min(12, time_left(work_deadline, expected)), request_timeout=HTTP_SECONDS)
        with watch_peak(bog):
            yield work_deadline
        remaining = time_left(work_deadline, expected)
        if crash:
            code = bog.kill(timeout=min(REAP_SECONDS, remaining))
            expect(code == -signal.SIGKILL, "Bog to be killed by SIGKILL and reaped within 2s",
                   f"exit {bog.proc.returncode}")
        else:
            code = bog.stop(timeout=min(4, remaining))
            expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM", f"exit {bog.proc.returncode}")
    except BaseException as failure:
        raise kill_on_failure(bog, failure) from None


def ingest(bog, count, hits, batch_size, work_deadline, *, timestamp_overrides=None):
    deadline = min(work_deadline, time.monotonic() + 30)
    for start in range(0, count, batch_size):
        stop = min(start + batch_size, count)
        records = [
            (json.dumps(record(i, hits, timestamp_overrides), separators=(",", ":")) + "\n").encode("ascii")
            for i in range(start, stop)
        ]
        if any(len(row) != 1024 for row in records):
            raise RuntimeError(f"incorrect fixture record size in rows {start} through {stop - 1}")
        expected = f"POST /ingest for rows {start} through {stop - 1} to return HTTP 204 within the 30s ingest window"
        status, _, body = bog.request(
            "POST", "/ingest", b"".join(records), {"Content-Type": "application/x-ndjson"},
            timeout=min(HTTP_SECONDS, time_left(deadline, expected)),
        )
        time_left(deadline, expected)
        expect(status == 204, expected, f"HTTP {status} with body {body[:100]!r}")


def checkpoint(bog, work_deadline, phase, *, minimum=None, poll_seconds=None):
    seconds = HTTP_SECONDS if poll_seconds is None else poll_seconds
    deadline = min(work_deadline, time.monotonic() + seconds)
    rows_rule = "rows=0" if minimum is None else f"rows >= {minimum}"
    expected = f"{phase} GET /checkpointz to return HTTP 200 with {rows_rule} within {seconds}s"
    observed = "no response before the deadline"
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            status, _, body = bog.request("GET", "/checkpointz", timeout=min(HTTP_SECONDS, remaining))
        except JourneyFailed as exc:
            observed = str(exc).partition("; observed ")[2]
        else:
            try:
                value = json.loads(body) if status == 200 else None
            except (ValueError, RecursionError):
                value = None
            rows = value.get("rows") if isinstance(value, dict) else None
            if type(rows) is int and (rows == 0 if minimum is None else rows >= minimum):
                time_left(deadline, expected)
                return
            observed = f"HTTP {status} with body {body[:100]!r}"
        if poll_seconds is None or bog.proc.poll() is not None:
            break
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    expect(False, expected, observed)


def same_instant(actual, expected):
    if not isinstance(actual, str) or (match := RFC3339.fullmatch(actual)) is None:
        return False
    fraction = match[1] or ""
    # datetime stores microseconds. Compare any remaining nanoseconds separately.
    if fraction[6:].strip("0"):
        return False
    try:
        return datetime.fromisoformat(actual.upper().replace("Z", "+00:00")) == datetime.fromisoformat(
            expected.replace("Z", "+00:00")
        )
    except (ValueError, OverflowError):
        return False


def query(bog, end, literal, work_deadline, phase, *, limit, page=None, expected_status=200):
    label = f"{phase} GET /query for {literal!r}"
    expected = f"{label} to return HTTP {expected_status} and finish reading within 1s"
    deadline = min(work_deadline, time.monotonic() + 1)
    try:
        status, headers, body = bog.query_response(
            timestamp(0), timestamp(end), contains=literal, limit=limit, page=page,
            timeout=time_left(deadline, expected), raw_headers=True,
        )
    except JourneyFailed as exc:
        expect(False, expected, str(exc).partition("; observed ")[2])
    time_left(deadline, expected)
    expect(status == expected_status, expected, f"HTTP {status} with body {body[:100]!r}")
    cursors = sum(name.lower() == "bog-next-cursor" for name, _ in headers)
    expect(cursors == 0, f"{label} to omit Bog-Next-Cursor", f"{cursors} cursor headers")
    return label, headers, body


def search_codes(bog, end, rows, deadline, phase):
    for literal, expected_rows in ((A, rows), (B, ()), (A[:8], rows), (B[:8], ())):
        label, headers, body = query(bog, end, literal, deadline, phase, limit=10)
        media_types = [value.partition(";")[0].strip().lower()
                       for name, value in headers if name.lower() == "content-type"]
        expect(media_types == ["application/x-ndjson"],
               f"{label} to return application/x-ndjson", f"Content-Type values {media_types!r}")
        expect_rows(label, body, expected_rows)


def expect_budget_refusal(bog, end, literal, deadline, phase):
    label, _, body = query(bog, end, literal, deadline, phase, limit=1, page=1, expected_status=503)
    refusal = b"query work budget exhausted\n"
    expect(body == refusal, f"{label} to return {refusal!r}", repr(body[:100]))


def expect_rows(label, body, rows):
    if not rows:
        expect(body == b"", f"{label} to return a zero-byte body", f"{len(body)} bytes")
        return

    try:
        actual = [json.loads(line.decode("utf-8")) for line in body.splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{label} to return UTF-8 NDJSON records", repr(exc))
    expect(len(actual) == len(rows), f"{label} to return {len(rows)} rows", f"{len(actual)} rows")
    for index, (got, wanted) in enumerate(zip(actual, rows), 1):
        expected = f"{label} row {index} to preserve the timestamp and raw line"
        expect(isinstance(got, dict) and got.keys() == wanted.keys(), expected, repr(got)[:100])
        expect(same_instant(got["ts"], wanted["ts"]), expected, f"timestamp {got['ts']!r}"[:100])
        if got["line"] != wanted["line"]:
            expect(False, expected, query_difference(wanted, {"ts": wanted["ts"], "line": got["line"]}))
