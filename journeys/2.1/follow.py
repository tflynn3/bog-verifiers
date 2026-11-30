"""Public query, tail, and process checks shared by the log-follow journeys."""

import http.client
import json
import os
import re
import signal
import subprocess
import time
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime

from lib import JourneyFailed, expect

START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"
RFC3339 = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2})"
    r"(?:\.([0-9]{1,9}))?([Zz]|[+-][0-9]{2}:[0-9]{2})"
)


def append(path, text):
    with path.open("ab") as stream:
        stream.write(text.encode("utf-8"))


def file_row(line):
    return line.split(" ", 1)[0], line


def instant(ts):
    match = RFC3339.fullmatch(ts) if isinstance(ts, str) else None
    if match is None:
        raise ValueError("invalid RFC3339 timestamp")
    seconds, fraction, zone = match.groups()
    whole = datetime.fromisoformat(seconds + ("+00:00" if zone.upper() == "Z" else zone))
    return whole, int((fraction or "").ljust(9, "0"))


def row_difference(data, wanted):
    try:
        row = json.loads(data.decode("utf-8"))
        if instant(row["ts"]) == instant(wanted[0]) and row["line"] == wanted[1]:
            return None
    except (ValueError, KeyError, TypeError, RecursionError):
        pass
    return f"{data[:160]!r} instead of timestamp {wanted[0]!r} and line {wanted[1]!r}"


def query_difference(bog, rows, timeout):
    try:
        status, _, payload = bog.query_response(START, END, limit=10, timeout=timeout)
    except JourneyFailed as exc:
        return str(exc).partition("; observed ")[2]
    if status != 200:
        return f"HTTP {status} with body {payload[:120]!r}"
    records = payload.splitlines()
    if len(records) != len(rows):
        return f"HTTP 200 with {len(records)} rows: {payload[:140]!r}"
    for index, (record, wanted) in enumerate(zip(records, rows), 1):
        difference = row_difference(record, wanted)
        if difference is not None:
            return f"HTTP 200, row {index}: {difference}"
    return None


def query_until(bog, rows, deadline):
    expected = f"GET /query to return HTTP 200 with exactly {len(rows)} ordered source rows within 10s"
    observed = "no time left for a matching query"
    while (remaining := deadline - time.monotonic()) > 0:
        difference = query_difference(bog, rows, min(2, remaining))
        if difference is None and time.monotonic() <= deadline:
            return
        observed = difference or "the matching response arrived after the deadline"
        time.sleep(max(0, min(0.1, deadline - time.monotonic())))
    expect(False, expected, observed)


def query_unchanged(bog, rows):
    deadline = time.monotonic() + 10
    expected = f"every GET /query before LF to return HTTP 200 with exactly the initial {len(rows)} rows"
    while time.monotonic() < deadline:
        difference = query_difference(bog, rows, 2)
        expect(difference is None, expected, difference)
        time.sleep(max(0, min(0.1, deadline - time.monotonic())))


@contextmanager
def sse_deadline(deadline, expected):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, expected, "deadline expired")

    def expire(signum, frame):
        raise TimeoutError("deadline expired")

    previous = signal.signal(signal.SIGALRM, expire)
    signal.setitimer(signal.ITIMER_REAL, remaining)
    try:
        yield
        expect(time.monotonic() <= deadline, expected, "deadline expired")
    except (OSError, http.client.HTTPException) as exc:
        expect(False, expected, repr(exc))
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def sse_frame(response, expected):
    ready, event, data = False, b"", []
    while True:
        raw = response.readline()
        expect(raw, expected, "SSE stream closed")
        line = raw.removesuffix(b"\n").removesuffix(b"\r")
        if not line:
            return ready or event == b"ready", b"\n".join(data) if data else None
        field, _, value = line.partition(b":")
        value = value.removeprefix(b" ")
        if not field and value == b"ready":
            ready = True
        elif field == b"event":
            event = value
        elif field == b"data":
            data.append(value)


@contextmanager
def live_tail(bog):
    deadline = time.monotonic() + 2
    expected = "GET /tail to return HTTP 200 and SSE ready within 2s"
    connection = http.client.HTTPConnection("127.0.0.1", bog.port, timeout=10)
    with closing(connection), ExitStack() as stream:
        with sse_deadline(deadline, expected):
            connection.request("GET", "/tail", headers={"Accept": "text/event-stream"})
            response = stream.enter_context(connection.getresponse())
            expect(response.status == 200, expected, f"HTTP {response.status}")
            media_type = response.getheader("Content-Type", "").partition(";")[0].strip().lower()
            expect(media_type == "text/event-stream", expected, f"Content-Type {media_type!r}")
            ready, _ = sse_frame(response, expected)
            while not ready:
                ready, _ = sse_frame(response, expected)
        yield response


def next_row(response, wanted, deadline):
    expected = "the next SSE data row to match the newly committed source row within 10s"
    with sse_deadline(deadline, expected):
        _, data = sse_frame(response, expected)
        while data is None:
            _, data = sse_frame(response, expected)
        difference = row_difference(data, wanted)
        expect(difference is None, expected, difference)


def start(bog, *, first=False):
    bog.start(timeout=10, request_timeout=2, preexec_fn=os.setsid, create_data_dir=first)


def stop(bog):
    code = bog.stop(timeout=5)
    observed = bog.proc.returncode if code is None else code
    expect(code == 0, "Bog to exit 0 and be reaped within 5s of SIGTERM", f"exit {observed}")
    bog.proc = None


def kill_remaining(*processes):
    deadline = time.monotonic() + 2
    active = [proc for proc in processes if proc is not None]
    for proc in active:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    for proc in active:
        try:
            proc.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(f"could not reap test process {proc.pid} within 2s of SIGKILL") from exc
