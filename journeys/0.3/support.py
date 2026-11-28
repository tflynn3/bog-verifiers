"""Black-box workload, lifecycle and resource checks for bog 0.3."""
import json
import re
import signal
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from lib import JourneyFailed, expect

APP = (
    "%T INFO checkout req=%I client=%P GET /orders/%D status=200 msg=inventory reserved",
    "%T WARN payments req=%I client=%P POST /charges/%D status=504 msg=upstream timed out",
)
ACCESS = (
    "%P - api [%T] GET /v1/items/%D HTTP/1.1 200 512 ua=Mozilla/5.0 rid=%I",
    "%P - api [%T] POST /v1/cart/%D HTTP/2.0 503 128 ua=curl/8.5.0 rid=%I",
)
SYSTEM = (
    "%T node-%D sshd[814]: Accepted publickey for deploy from %P port 41122 ssh2 session=%I",
    "%T node-%D kernel: eth0 dropped packet SRC=%P DST=10.0.0.2 PROTO=TCP DPT=443 id=%I",
)
SYSTEM_ROWS = 102_000
SYSTEM_BYTES = 16_831_790
MIB_256_KIB = 262_144
RFC3339 = re.compile(
    r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.(\d{1,9}))?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)",
    re.ASCII,
)


def require_linux():
    if sys.platform != "linux" or not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required")


def budget(deadline, activity, maximum=float("inf")):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, activity, "deadline expired")
    return min(remaining, maximum)


def check_rss(proc):
    if proc is None or proc.returncode is not None:
        return
    try:
        status = Path(f"/proc/{proc.pid}/status").read_text()
        fields = dict(line.split(":", 1) for line in status.splitlines() if ":" in line)
        if fields["State"].split()[0] in {"Z", "X"}:
            return
        readings = {}
        for field in ("VmHWM", "VmRSS"):
            amount, unit = fields[field].split()
            readings[field] = int(amount)
            if unit != "kB":
                raise ValueError(f"unexpected {field} unit {unit!r}")
    except (OSError, KeyError, ValueError) as exc:
        if proc.poll() is not None:
            return
        raise RuntimeError(f"cannot read memory metrics for Bog PID {proc.pid}: {exc}") from exc
    expect(max(readings.values()) <= MIB_256_KIB,
           "Bog VmHWM and VmRSS to stay at or below 262144 KiB",
           f"PID {proc.pid} VmHWM={readings['VmHWM']} KiB, VmRSS={readings['VmRSS']} KiB")


@contextmanager
def serving(bog, deadline, startup_seconds, *, crash=False, measure=True):
    """Sample memory through startup, requests, and shutdown for each RC PID."""
    previous = bog.proc
    done = threading.Event()
    failures = []

    def monitor():
        while not done.wait(0.02):
            proc = bog.proc
            if proc is previous:
                continue
            try:
                check_rss(proc)
            except (JourneyFailed, RuntimeError) as exc:
                failures.append(exc)
                proc.kill()
                return

    watcher = threading.Thread(target=monitor) if measure else None
    if watcher is not None:
        watcher.start()
    try:
        bog.start(timeout=budget(deadline, "Bog to start within the journey deadline", startup_seconds),
                  request_timeout=1)
        yield
        if measure:
            check_rss(bog.proc)
        reap = "Bog to be reaped within the journey deadline"
        if crash:
            code = bog.kill(timeout=budget(deadline, reap, 2))
            expect(code == -signal.SIGKILL, "Bog to be killed and reaped by SIGKILL within 2s",
                   f"process wait result {code!r}")
        else:
            code = bog.stop(timeout=budget(deadline, reap, 4))
            expect(code == 0, "Bog to exit 0 and be reaped after SIGTERM within 4s",
                   f"process wait result {code!r}")
    finally:
        try:
            if bog.proc is not previous and bog.proc.poll() is None:
                try:
                    if measure:
                        check_rss(bog.proc)
                finally:
                    bog.kill(timeout=2)
        finally:
            if watcher is not None:
                done.set()
                watcher.join()
                if failures:
                    raise failures[0]


def row(day, i, templates):
    seconds, milliseconds = divmod(i, 1000)
    minutes, seconds = divmod(seconds, 60)
    timestamp = f"2025-01-{day:02d}T00:{minutes:02d}:{seconds:02d}.{milliseconds:03d}Z"
    ip = f"10.0.{i // 256 % 256}.{i % 256}"
    line = (templates[i % 2].replace("%T", timestamp).replace("%I", f"{i:08x}")
            .replace("%P", ip).replace("%D", f"{i % 64:02x}"))
    return timestamp, line


def ingest(bog, deadline, day, count, templates, ndjson_bytes):
    prefix = count - 4000
    starts = range(0, prefix, 16_000)
    total = 0
    for first in (*starts, prefix):
        last = min(first + 16_000, prefix) if first < prefix else count
        body = bytearray()
        for i in range(first, last):
            stamp, line = row(day, i, templates)
            body.extend((json.dumps({"ts": stamp, "line": line}, separators=(",", ":")) + "\n").encode("ascii"))
        total += len(body)
        expected = f"POST /ingest for day {day}, rows {first + 1}–{last}, to return HTTP 204"
        status, _, _ = bog.request("POST", "/ingest", body, {"Content-Type": "application/x-ndjson"},
                                   timeout=budget(deadline, expected))
        acknowledged = time.monotonic()
        expect(status == 204, expected, f"HTTP {status}")
    if total != ndjson_bytes:
        raise RuntimeError(f"generated {total} NDJSON bytes, expected {ndjson_bytes}")
    return acknowledged


def checkpoint(bog, deadline):
    status, _, body = bog.request("GET", "/checkpointz", timeout=budget(
        deadline, "GET /checkpointz to return before the deadline", 1))
    if status != 200:
        return None, f"HTTP {status}"
    try:
        fields = json.loads(body)
    except (ValueError, RecursionError):
        return None, "HTTP 200 with invalid JSON"
    if not isinstance(fields, dict):
        return None, "HTTP 200 with a non-object JSON body"
    keys = ("rows", "dictionary_rows", "ordinary_wal_retired")
    values = tuple(fields.get(key) for key in keys)
    observed = ", ".join(f"{key}={repr(value)[:55]}" for key, value in zip(keys, values))
    if type(values[0]) is not int or type(values[1]) is not int or values[2] is not True:
        return None, observed
    return values, observed


def wait_checkpoint(bog, deadline, acknowledged, rows, dictionary_rows):
    deadline = min(deadline, acknowledged + 10)
    expected = (f"GET /checkpointz HTTP 200 with rows={rows}, dictionary_rows>={dictionary_rows} "
                "and ordinary_wal_retired=true within 10s of the final ingest")
    observed = "no checkpoint response"
    while time.monotonic() < deadline:
        try:
            values, observed = checkpoint(bog, deadline)
        except JourneyFailed as exc:
            observed = str(exc).partition("; observed ")[2]
            if bog.proc.poll() is not None:
                break
        else:
            if values and values[0] == rows and dictionary_rows <= values[1] <= rows:
                if time.monotonic() <= deadline:
                    return values
                observed += " after the deadline"
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    expect(False, expected, observed)


def check_recovered_checkpoint(bog, deadline, selected):
    values, observed = checkpoint(bog, deadline)
    rows, dictionary_rows, _ = selected
    expect(values == selected, f"GET /checkpointz after restart to return HTTP 200 with rows={rows}, "
           f"dictionary_rows={dictionary_rows} and ordinary_wal_retired=true", observed)


def allocation(bog, deadline):
    timeout = budget(deadline, "du to complete within the case deadline")
    try:
        result = subprocess.run(["du", "-s", "-B1", str(bog.data_dir)], check=True,
                                capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        expect(False, "du to complete within the case deadline", "du timed out")
    return int(result.stdout.split()[0])


def same_instant(actual, expected):
    if actual == expected:
        return True
    match = RFC3339.fullmatch(actual) if isinstance(actual, str) else None
    if not match or (match[1] or "")[3:].strip("0"):
        return False
    # Normalize an equivalent offset or shortened fraction without losing sub-millisecond digits.
    try:
        return datetime.fromisoformat(actual.replace("Z", "+00:00")) == datetime.fromisoformat(
            expected.replace("Z", "+00:00"))
    except ValueError:
        return False


def query_all(bog, deadline, day, count, templates, *, contains=None):
    start = f"2025-01-{day:02d}T00:00:00Z"
    end = f"2025-01-{day + 1:02d}T00:00:00Z"
    expected_indices = range(0, count, 2 if contains == "sshd" else 1)
    label = f"day {day} query" + (f" with contains={contains}" if contains is not None else "")
    cursor = None
    seen = 0
    while True:
        expected = f"{label} at row {seen + 1} to return HTTP 200"
        status, headers, body = bog.query_response(start, end, contains, limit=1000,
                                                  page=1 if cursor is None else None, cursor=cursor,
                                                  timeout=budget(deadline, expected))
        expect(status == 200, expected, f"HTTP {status}")
        records = body.removesuffix(b"\n").split(b"\n") if body else []
        for line in records:
            expect(seen < len(expected_indices), f"{label} to return exactly {len(expected_indices)} rows",
                   f"an extra row at position {seen + 1}")
            expected = f"{label} row {seen + 1} to preserve the timestamp instant and raw line"
            try:
                actual = json.loads(line.decode("utf-8"))
            except (ValueError, RecursionError):
                expect(False, expected, f"invalid UTF-8 NDJSON record {line[:90]!r}")
            expect(isinstance(actual, dict), expected, f"non-object record {repr(actual)[:90]}")
            stamp, raw = row(day, expected_indices[seen], templates)
            expect(same_instant(actual.get("ts"), stamp), expected,
                   f"timestamp {repr(actual.get('ts'))[:75]} instead of {stamp}")
            expect(actual.get("line") == raw, expected, f"raw line {repr(actual.get('line'))[:145]}")
            seen += 1
        cursor = next((value for name, value in headers.items() if name.lower() == "bog-next-cursor"), None)
        if cursor is None:
            break
        expect(bool(cursor), f"{label} to return a usable Bog-Next-Cursor", "empty cursor header")
    expect(seen == len(expected_indices), f"{label} to return {len(expected_indices)} rows",
           f"{seen} rows before the final page")
