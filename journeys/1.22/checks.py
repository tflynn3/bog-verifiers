"""Corpus and public API checks shared by the Bog 1.22 journeys."""

import json
import re
import signal
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from lib import JourneyFailed, expect, free_port, query_difference


TOTAL_SECONDS = 115
REAP_SECONDS = 2
PEAK_LIMIT_KIB = 262144
HIT_CODE = "E7142AX9Q-retry"
MISS_CODE = "E7142BX9Q-retry"
WINDOWS = "".join(f" {code[i:i + 8]}" for code in (HIT_CODE, MISS_CODE) for i in range(len(code) - 7))
EPOCH = datetime(2026, 1, 2, tzinfo=timezone.utc)
RFC3339 = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.([0-9]{1,9}))?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
    re.IGNORECASE,
)


def timestamp(milliseconds):
    instant = EPOCH + timedelta(milliseconds=milliseconds)
    return instant.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def record(i, hits, timestamp_overrides):
    prefixes = (
        f"app WARN req={i} ms={i % 503}",
        f"access 192.0.2.{1 + i % 254} GET /orders/{i} 502",
        f"kernel WARN dev=vd{i % 8} sector={i}",
    )
    line = prefixes[i % 3] + WINDOWS
    if i in hits:
        line += f" {HIT_CODE}"
    j = 0
    while len(line) < 980:
        line += f" hop={j} peer=10.0.0.{1 + (i + j) % 61} route=/svc/{(i + j) % 31}"
        j += 1
    return {"ts": timestamp(timestamp_overrides.get(i, i)), "line": line[:980]}


def time_left(deadline, expected):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, expected, "deadline expired")
    return remaining


def check_peak(proc):
    path = Path(f"/proc/{proc.pid}/status")
    try:
        status = path.read_text()
    except FileNotFoundError:
        status = ""
    for line in status.splitlines():
        if line.startswith("VmHWM:"):
            amount, unit = line.split()[1:]
            if unit != "kB":
                raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
            expect(int(amount) <= PEAK_LIMIT_KIB, f"Bog VmHWM <= {PEAK_LIMIT_KIB} KiB", f"{amount} KiB")
            return
    code = proc.poll()
    expect(False, "Bog to stay running with a measurable VmHWM", f"missing VmHWM, exit status {code}")


def kill_on_failure(bog, failure):
    try:
        bog.kill(timeout=REAP_SECONDS)
    except Exception as cleanup:
        if isinstance(failure, JourneyFailed):
            return JourneyFailed(f"{failure} (SIGKILL cleanup failed: {cleanup!r})")
    return failure


@contextmanager
def serving(args, bog, *, crash=False):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure Bog VmHWM")

    # Leave time for SIGKILL and reaping even when an operation runs to its deadline.
    deadline = args.deadline - REAP_SECONDS
    expected = f"the journey including cleanup to complete within {TOTAL_SECONDS}s"
    done = threading.Event()
    failures = []

    def monitor():
        try:
            while not done.is_set():
                check_peak(bog.proc)
                done.wait(0.02)
        except Exception as failure:
            # Stop Bog promptly even if the main thread is blocked in HTTP.
            failures.append(kill_on_failure(bog, failure))

    try:
        if bog.proc is not None:
            bog.port = free_port()
        bog.extra_args[:] = ["-query-work-budget", "4194304"]
        bog.start(timeout=min(12, time_left(deadline, expected)), request_timeout=12)
        watcher = threading.Thread(target=monitor)
        watcher.start()
        try:
            yield deadline
        finally:
            done.set()
            watcher.join()
            if failures:
                raise failures[0]
        check_peak(bog.proc)

        remaining = time_left(deadline, expected)
        if crash:
            code = bog.kill(timeout=min(REAP_SECONDS, remaining))
            expect(code == -signal.SIGKILL, "Bog to die by SIGKILL and be reaped within 2s",
                   f"exit status {bog.proc.returncode}")
        else:
            code = bog.stop(timeout=min(4, remaining))
            expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM",
                   f"exit status {bog.proc.returncode}")
    except BaseException as failure:
        # The monitor already attempted cleanup when it detected the failure.
        if not failures:
            failure = kill_on_failure(bog, failure)
        raise failure from None


def ingest(bog, batches, batch_size, hits, timestamp_overrides, work_deadline):
    deadline = min(work_deadline, time.monotonic() + 30)
    for batch in range(batches):
        first = batch * batch_size
        rows = [
            (json.dumps(record(i, hits, timestamp_overrides), separators=(",", ":")) + "\n").encode("ascii")
            for i in range(first, first + batch_size)
        ]
        if any(len(row) != 1024 for row in rows):
            raise RuntimeError(f"fixture batch {batch + 1} contains a row of a different size than 1024 bytes")
        expected = f"POST /ingest batch {batch + 1}/{batches} to return HTTP 204 within the 30s ingest window"
        status, _, body = bog.request(
            "POST", "/ingest", b"".join(rows), {"Content-Type": "application/x-ndjson"},
            timeout=time_left(deadline, expected),
        )
        time_left(deadline, expected)
        expect(status == 204, expected, f"HTTP {status} with body {body[:100]!r}")


def checkpoint(bog, work_deadline, phase, *, minimum=None, poll_seconds=None):
    deadline = work_deadline if poll_seconds is None else min(work_deadline, time.monotonic() + poll_seconds)
    rule = "rows=0" if minimum is None else f"rows >= {minimum}"
    expected = f"{phase} GET /checkpointz to return HTTP 200 with {rule}"
    if poll_seconds is not None:
        expected += f" within {poll_seconds}s"
    observed = "deadline expired before a response"
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            status, _, body = bog.request("GET", "/checkpointz", timeout=remaining)
        except JourneyFailed as failure:
            observed = str(failure).partition("; observed ")[2]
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
    # The fixtures have millisecond precision. Check digits beyond datetime's microseconds too.
    if (match[1] or "")[6:].strip("0"):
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
    except JourneyFailed as failure:
        expect(False, expected, str(failure).partition("; observed ")[2])
    time_left(deadline, expected)
    expect(status == expected_status, expected, f"HTTP {status} with body {body[:100]!r}")
    cursors = sum(name.lower() == "bog-next-cursor" for name, _ in headers)
    expect(cursors == 0, f"{label} to omit Bog-Next-Cursor", f"{cursors} cursor headers")
    return label, headers, body


def expect_rows(label, body, rows):
    if not rows:
        expect(body == b"", f"{label} to return an empty body", f"{len(body)} bytes")
        return
    expected = f"{label} to return {len(rows)} UTF-8 NDJSON records"
    expect(body.endswith(b"\n"), expected, "body without a final LF")
    lines = body[:-1].split(b"\n")
    expect(len(lines) == len(rows), expected, f"{len(lines)} lines")
    for index, (line, wanted) in enumerate(zip(lines, rows), 1):
        try:
            got = json.loads(line.decode("utf-8"))
        except (ValueError, RecursionError) as failure:
            expect(False, expected, repr(failure))
        expected_row = f"{label} row {index} to match the original timestamp and line in order"
        expect(isinstance(got, dict) and got.keys() == wanted.keys(), expected_row, repr(got)[:100])
        expect(same_instant(got["ts"], wanted["ts"]), expected_row, f"timestamp {got['ts']!r}"[:100])
        if got["line"] != wanted["line"]:
            expect(False, expected_row, query_difference(wanted, {"ts": wanted["ts"], "line": got["line"]}))


def search_codes(bog, end, rows, deadline, phase):
    for literal, expected_rows in ((HIT_CODE, rows), ("E7142AX9Q", rows), (MISS_CODE, ()), ("E7142BX9Q", ())):
        label, headers, body = query(bog, end, literal, deadline, phase, limit=10)
        media_types = [value.partition(";")[0].strip().lower()
                       for name, value in headers if name.lower() == "content-type"]
        expect(media_types == ["application/x-ndjson"],
               f"{label} to return application/x-ndjson", f"Content-Type values {media_types!r}")
        expect_rows(label, body, expected_rows)


def expect_budget_refusal(bog, end, deadline, phase):
    label, _, body = query(bog, end, "E7142AX9", deadline, phase, limit=1, page=1, expected_status=503)
    refusal = b"query work budget exhausted\n"
    expect(body == refusal, f"{label} to return {refusal!r}", repr(body[:100]))
