"""Fixtures and black-box checks shared by the Bog 1.19 journeys."""

import json
import re
import signal
import sys
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from lib import JourneyFailed, expect, query_difference


KILL_AT_SECONDS = 113
REAP_SECONDS = 2
TOTAL_SECONDS = KILL_AT_SECONDS + REAP_SECONDS
PEAK_LIMIT_KIB = 262144
HIT = "E502AX-retry"
MISS = "E502BX-retry"
EPOCH = datetime(2025, 1, 1, tzinfo=timezone.utc)
RFC3339 = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})"
    r"(?:\.([0-9]{1,9}))?(Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
    re.IGNORECASE,
)


def timestamp(milliseconds):
    instant = EPOCH + timedelta(milliseconds=milliseconds)
    return instant.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def record(i, hits):
    templates = (
        f"app WARN req={i} ms={i % 503}",
        f"access 192.0.2.{1 + i % 254} GET /orders/{i} 502",
        f"kernel WARN dev=vd{i % 8} sector={i}",
    )
    line = f"{templates[i % 3]} codes=E502A-cancel,F502AX-retry,E502B-cancel,F502BX-retry"
    if i in hits:
        line += f" incident={HIT}"
    j = 0
    while len(line) < 980:
        line += f" hop={j} peer=10.0.0.{1 + (i + j) % 61} route=/svc/{(i + j) % 31}"
        j += 1
    return {"ts": timestamp(i), "line": line[:980]}


def time_left(deadline, expected):
    seconds = deadline - time.monotonic()
    expect(seconds > 0, expected, "deadline expired")
    return seconds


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


def kill_on_failure(bog, deadline, failure):
    try:
        bog.kill(timeout=min(REAP_SECONDS, max(0, deadline - time.monotonic())))
    except JourneyFailed as cleanup_error:
        if isinstance(failure, JourneyFailed):
            return JourneyFailed(f"{failure} (cleanup: {cleanup_error})")
    return failure


@contextmanager
def watch_peak(bog, deadline, cleanup_deadline):
    done = threading.Event()
    failures = []

    def monitor():
        try:
            while not done.is_set():
                remaining = time_left(deadline, f"the journey to finish serving within {KILL_AT_SECONDS}s")
                check_peak(bog.proc)
                done.wait(min(0.02, remaining))
        except Exception as exc:
            failures.append(kill_on_failure(bog, cleanup_deadline, exc))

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
    if sys.platform != "linux" or not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure Bog VmHWM")
    # Reserve two seconds after the serving deadline for SIGKILL and reaping.
    work_deadline = args.deadline - REAP_SECONDS
    try:
        bog.extra_args[:] = ["-query-work-budget=4194304"]
        startup = time_left(work_deadline, "the journey to have time for startup and cleanup")
        bog.start(timeout=min(12, startup))
        with watch_peak(bog, work_deadline, args.deadline):
            yield work_deadline
        remaining = time_left(work_deadline, f"the journey to finish serving within {KILL_AT_SECONDS}s")
        if crash:
            code = bog.kill(timeout=min(REAP_SECONDS, remaining))
            expect(code == -signal.SIGKILL, "Bog to exit by SIGKILL and be reaped within 2s",
                   f"exit {bog.proc.returncode}")
        else:
            code = bog.stop(timeout=min(5, remaining))
            expect(code == 0, "Bog to exit 0 and be reaped within 5s of SIGTERM", f"exit {bog.proc.returncode}")
    except BaseException as failure:
        raise kill_on_failure(bog, args.deadline, failure) from None


def ingest(bog, count, hits, batch_size, work_deadline):
    deadline = min(work_deadline, time.monotonic() + 30)
    for start in range(0, count, batch_size):
        stop = start + batch_size
        records = [
            (json.dumps(record(i, hits), separators=(",", ":")) + "\n").encode("ascii")
            for i in range(start, stop)
        ]
        if any(len(row) != 1024 for row in records):
            raise RuntimeError(f"incorrect fixture record size in rows {start} through {stop - 1}")
        expected = f"POST /ingest for rows {start} through {stop - 1} to return HTTP 204 within the 30s ingest window"
        status, _, body = bog.request(
            "POST", "/ingest", b"".join(records), {"Content-Type": "application/x-ndjson"},
            timeout=time_left(deadline, expected),
        )
        time_left(deadline, expected)
        expect(status == 204, expected, f"HTTP {status} with body {body[:100]!r}")


def checkpoint(bog, work_deadline, phase, *, minimum=None, poll=False):
    seconds = 25 if poll else 2
    deadline = min(work_deadline, time.monotonic() + seconds)
    rows_rule = "rows=0" if minimum is None else f"rows >= {minimum}"
    expected = f"{phase} GET /checkpointz to return HTTP 200 with {rows_rule} within {seconds}s"
    observed = "no response before the deadline"
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            status, _, body = bog.request("GET", "/checkpointz", timeout=remaining)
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
        if not poll or bog.proc.poll() is not None:
            break
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    expect(False, expected, observed)


def same_instant(actual, expected):
    if not isinstance(actual, str) or (match := RFC3339.fullmatch(actual)) is None:
        return False
    whole, fraction, zone = match.groups()
    fraction = fraction or ""
    # datetime stores microseconds, so check any remaining nanoseconds separately.
    if fraction[6:].strip("0"):
        return False
    normalized = f"{whole.upper()}.{fraction[:6].ljust(6, '0')}{zone.upper().replace('Z', '+00:00')}"
    try:
        return datetime.fromisoformat(normalized) == datetime.fromisoformat(expected.replace("Z", "+00:00"))
    except (ValueError, OverflowError):
        return False


def search(bog, end, literal, rows, work_deadline, phase, *, limit=10, page=None, cursor=None):
    label = f"{phase} GET /query for {literal!r}"
    if page is not None:
        label += " opening page"
    if cursor is not None:
        label += " continuation"
    expected = f"{label} to return HTTP 200 and finish reading within 1s"
    deadline = min(work_deadline, time.monotonic() + 1)
    try:
        status, headers, body = bog.query_response(
            timestamp(0), timestamp(end), contains=literal, limit=limit, page=page, cursor=cursor,
            timeout=time_left(deadline, expected), raw_headers=True,
        )
    except JourneyFailed as exc:
        expect(False, expected, str(exc).partition("; observed ")[2])
    time_left(deadline, expected)
    expect(status == 200, expected, f"HTTP {status} with body {body[:100]!r}")
    cursors = [value for name, value in headers if name.lower() == "bog-next-cursor"]
    if page == 1:
        expect(len(cursors) == 1 and cursors[0].strip(), f"{label} to include one nonempty Bog-Next-Cursor",
               f"{len(cursors)} cursor headers with {sum(bool(value.strip()) for value in cursors)} nonempty")
    else:
        expect(not cursors, f"{label} to omit Bog-Next-Cursor", f"{len(cursors)} cursor headers")
    if not rows:
        expect(body == b"", f"{label} to return an empty body", f"{len(body)} bytes")
        return None

    try:
        actual = [json.loads(line.decode("utf-8")) for line in body.splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{label} to return UTF-8 NDJSON records", repr(exc))
    expect(len(actual) == len(rows), f"{label} to return {len(rows)} rows", f"{len(actual)} rows")
    for index, (got, wanted) in enumerate(zip(actual, rows), 1):
        expected = f"{label} row {index} to preserve its timestamp and raw line"
        expect(isinstance(got, dict), expected, repr(got)[:100])
        expect(same_instant(got.get("ts"), wanted["ts"]), expected, f"timestamp {got.get('ts')!r}"[:100])
        line = got.get("line")
        # Exact decoded equality also compares the bytes of these ASCII lines.
        if line != wanted["line"]:
            expect(False, expected, query_difference(wanted, {"ts": wanted["ts"], "line": line}))
    return cursors[0].strip() if page == 1 else None


def ordinary_queries(bog, end, rows, deadline, phase):
    search(bog, end, HIT, rows, deadline, phase)
    search(bog, end, MISS, [], deadline, phase)
