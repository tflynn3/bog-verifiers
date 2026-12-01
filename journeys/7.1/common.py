"""Public HTTP, process and wire checks for the 7.1 journeys."""

import json
import signal
import sys
import threading
import time
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlencode

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOURNEYS))
sys.path.append(str(JOURNEYS / "6.1"))
from lib import expect
from packed import NDJSON, T, encode_rows, remaining, timestamp_key, wait_for

BASELINE = JOURNEYS.parent / "bog-v7.0.0"
PEAK_KIB = 65536


def timestamp(ms):
    return (T + timedelta(milliseconds=ms)).isoformat(timespec="milliseconds").removesuffix("+00:00") + "Z"


def phase(args, seconds):
    return min(args.deadline, time.monotonic() + seconds)


def boot(args, bog, *, fresh=True, call_timeout=4):
    bog.start(timeout=min(8, remaining(args.deadline, "Bog to become healthy within the journey cap")),
              request_timeout=call_timeout, create_data_dir=fresh)


def stop(args, bog, *, crash=False):
    sig = signal.SIGKILL if crash else signal.SIGTERM
    wanted = -sig if crash else 0
    expected = f"Bog to be reaped with status {int(wanted)} within 4s of {sig.name}"
    code = bog.stop(sig, timeout=min(4, remaining(args.deadline, expected)))
    expect(code == wanted, expected, f"process status {bog.proc.returncode}")
    bog.proc = None


def url(path, **params):
    return path + "?" + urlencode(params, safe=":")


def exchange(bog, deadline, method, path, status=200, *, call_timeout=None, **kwargs):
    action = f"{method} {path.partition('?')[0]}"
    timeout = remaining(deadline, f"{action} to finish before its deadline")
    if call_timeout is not None:
        timeout = min(call_timeout, timeout)
    completed_by = min(deadline, time.monotonic() + timeout)
    actual, headers, body = bog.request(method, path, timeout=timeout, **kwargs)
    expect(time.monotonic() <= completed_by, f"{action} to finish within {timeout:g}s",
           "response arrived after the deadline")
    if status is not None:
        expect(actual == status, f"{action} to return HTTP {status}", f"HTTP {actual}, body {body[:120]!r}")
    return actual, headers, body


def post_batch(bog, deadline, data, *, call_timeout=None):
    exchange(bog, deadline, "POST", "/ingest", 204, body=data, headers=NDJSON, call_timeout=call_timeout)


def ingest(bog, deadline, rows):
    for start in range(0, len(rows), 512):
        post_batch(bog, deadline, encode_rows(rows[start:start + 512]), call_timeout=4)


def checkpoint(bog, deadline, matches, description, *, call_timeout=None, extra=None):
    def sample():
        status, _, body = exchange(bog, deadline, "GET", "/checkpointz", None, call_timeout=call_timeout)
        if status != 200:
            return False, f"GET /checkpointz returned HTTP {status}, body {body[:100]!r}"
        try:
            report = json.loads(body.decode("utf-8"))
        except (ValueError, RecursionError) as exc:
            expect(False, "GET /checkpointz to return a JSON object", repr(exc))
        expect(isinstance(report, dict), "GET /checkpointz to return a JSON object", repr(report)[:100])
        matched = matches(report)
        if matched and extra is not None:
            return extra()
        return matched, f"GET /checkpointz reported {repr(report)[:240]}"

    wait_for(deadline, description, sample)


def has_rows(report, count):
    return type(report.get("rows")) is int and report["rows"] == count


def decode_rows(body, action):
    if not body:
        return
    for line in body.removesuffix(b"\n").split(b"\n"):
        try:
            entry = json.loads(line.decode("utf-8"))
        except (ValueError, RecursionError) as exc:
            expect(False, f"{action} to return UTF-8 NDJSON records", repr(exc))
        expect(isinstance(entry, dict), f"{action} to return NDJSON objects", repr(entry)[:120])
        yield entry


def check_original(actual, original, action):
    ts, line = actual.get("ts"), actual.get("line")
    expected_ts = original["ts"]
    expect(isinstance(ts, str) and (ts == expected_ts or timestamp_key(ts) == timestamp_key(expected_ts)),
           f"{action} to preserve timestamp {expected_ts}", repr(ts)[:100])
    expected_line = original["line"]
    if line != expected_line:
        expect(isinstance(line, str), f"{action} to return an original line string", repr(line)[:120])
        offset = next((i for i, (a, b) in enumerate(zip(line, expected_line)) if a != b),
                      min(len(line), len(expected_line)))
        expect(False, f"{action} to preserve the original line (length {len(expected_line)})",
               f"length {len(line)}, difference at character {offset}: "
               f"{line[offset:offset + 20]!r} instead of {expected_line[offset:offset + 20]!r}")


def check_rows(actual, originals, action):
    rows = list(actual)
    expect(len(rows) == len(originals), f"{action} to return {len(originals)} rows", f"{len(rows)} rows")
    for offset, (entry, original) in enumerate(zip(rows, originals)):
        check_original(entry, original, f"{action} row {offset}")
    return rows


def check_walk(bog, deadline, end, originals, count, *, call_timeout=None):
    originals = iter(originals)
    cursor = None
    seen = 0
    while True:
        page = {"page": 1} if cursor is None else {"cursor": cursor}
        path = url("/query", start=timestamp(0), end=timestamp(end), limit=1000, **page)
        _, headers, body = exchange(bog, deadline, "GET", path, call_timeout=call_timeout)
        for entry in decode_rows(body, "GET /query"):
            original = next(originals, None)
            expect(original is not None, f"the history walk to return exactly {count} rows",
                   f"at least {seen + 1} rows")
            check_original(entry, original, f"GET /query history row {seen}")
            seen += 1
        cursor = next((value for name, value in headers.items() if name.lower() == "bog-next-cursor"), None)
        expect(cursor != "", "Bog-Next-Cursor to contain a continuation token when present", "empty header")
        if cursor is None:
            break
    expect(seen == count, f"the history walk to return exactly {count} rows", f"{seen} rows")
    remaining(deadline, "the complete history walk to finish before its deadline")


def check_peak(proc, *, required=True):
    try:
        status = Path(f"/proc/{proc.pid}/status").read_text()
    except (FileNotFoundError, ProcessLookupError):
        status = ""
    for line in status.splitlines():
        if line.startswith("VmHWM:"):
            _, amount, unit = line.split()
            if unit != "kB":
                raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
            expect(int(amount) <= PEAK_KIB, f"RC VmHWM at or below {PEAK_KIB} kB", f"{amount} kB")
            return
    expect(not required, "RC to be running with a measurable VmHWM", f"process status {proc.poll()}")


@contextmanager
def watch_peak(bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required for the RC memory check")
    done = threading.Event()
    failures = []

    def sample():
        while not done.is_set():
            proc = bog.proc
            if proc is not None:
                try:
                    check_peak(proc, required=False)
                except Exception as exc:
                    failures.append(exc)
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass
                    return
            done.wait(0.02)

    watcher = threading.Thread(target=sample)
    watcher.start()
    try:
        yield
        check_peak(bog.proc)
    finally:
        done.set()
        watcher.join()
        if failures:
            raise failures[0]
