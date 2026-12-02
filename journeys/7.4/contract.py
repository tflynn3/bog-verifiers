"""Public API assertions, persistent HTTP timing, and bounded process cleanup."""

import http.client
import json
import math
import os
import signal
import socket
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlencode

from fixture import ROWS, timestamp

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOURNEYS))
sys.path.append(str(JOURNEYS / "7.1"))
from common import check_rows, decode_rows, encode_rows, remaining
from lib import JourneyFailed, expect

BASELINE = JOURNEYS.parent / "bog-v7.1.0"
NDJSON = {"Content-Type": "application/x-ndjson"}
JOURNEY_SECONDS = 115


def baseline_binary():
    if not BASELINE.is_file() or not os.access(BASELINE, os.X_OK):
        raise RuntimeError(f"bundled executable is missing or not executable: {BASELINE}")
    return BASELINE


def boot(bog, deadline, *, fresh=True):
    bog.start(timeout=min(8, remaining(deadline, "Bog startup before the journey deadline")),
              request_timeout=2, create_data_dir=fresh)


@contextmanager
def managed(bog, deadline, *, exit_zero=False, crash=False):
    """Reserve four seconds for SIGTERM and two for SIGKILL."""
    try:
        yield deadline - 6
        if crash:
            action = "Bog to exit on SIGKILL and be reaped within 2s"
            code = bog.kill(timeout=min(2, remaining(deadline, action)))
            expect(code == -signal.SIGKILL, action, f"exit {bog.proc.returncode}")
        else:
            action = "Bog to exit and be reaped within 4s of SIGTERM"
            code = bog.stop(timeout=min(4, remaining(deadline - 2, action)))
            expect(code is not None, action, f"already exited with status {bog.proc.returncode}")
            if exit_zero:
                expect(code == 0, "Bog to exit 0 after SIGTERM", f"exit {code}")
    finally:
        original = sys.exc_info()[1]
        if bog.proc is not None and bog.proc.poll() is None:
            try:
                bog.kill(timeout=min(2, max(0, deadline - time.monotonic())))
            except JourneyFailed as exc:
                # Preserve the original diagnosis while reporting a cleanup failure.
                if isinstance(original, JourneyFailed):
                    raise JourneyFailed(f"{original} (cleanup: {exc})") from None
                if original is None:
                    raise


def connection(port):
    return http.client.HTTPConnection("127.0.0.1", port, timeout=2)


class Reply(NamedTuple):
    status: int
    headers: object
    body: bytes
    started: int
    finished: int

    @property
    def elapsed(self):
        return self.finished - self.started


def exchange(conn, deadline, method, path, status=200, *, body=None, reuse=False):
    endpoint = path.partition("?")[0]
    action = f"{method} {endpoint} to complete within 2s and before its phase deadline"
    expires = min(deadline, time.monotonic() + 2)
    on_main = threading.current_thread() is threading.main_thread()
    timer = None

    def expire(signum, frame):
        raise TimeoutError("request deadline expired")

    def interrupt(sock):
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    if on_main:
        previous = signal.signal(signal.SIGALRM, expire)
    try:
        conn.timeout = remaining(expires, action)
        if on_main:
            signal.setitimer(signal.ITIMER_REAL, conn.timeout)
        if reuse:
            expect(conn.sock is not None, f"{method} {endpoint} on a persistent connection", "connection closed")
        if conn.sock is None:
            conn.connect()
        conn.sock.settimeout(remaining(expires, action))
        if not on_main:
            timer = threading.Timer(remaining(expires, action), interrupt, (conn.sock,))
            timer.daemon = True
            timer.start()
        headers = NDJSON if body is not None else {}
        started = time.monotonic_ns()
        conn.request(method, path, body=body, headers=headers)
        with conn.getresponse() as response:
            data = response.read()
            finished = time.monotonic_ns()
            reply = Reply(response.status, response.headers, data, started, finished)
        remaining(expires, action)
    except (OSError, http.client.HTTPException) as exc:
        expect(False, action, repr(exc))
    finally:
        if on_main:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, previous)
        elif timer is not None:
            timer.cancel()
    if status is not None:
        expect(reply.status == status, f"{method} {path} to return HTTP {status}",
               f"HTTP {reply.status}, body {reply.body[:120]!r}")
    return reply


def encode_batch(factory, indexes):
    return encode_rows(factory(i)[0] for i in indexes)


def seed_batches(factory):
    return [encode_batch(factory, range(first, first + 500)) for first in range(0, ROWS, 500)]


def ingest(conn, deadline, bodies):
    """Time consecutive 16,000-row waves from first send through final ACK."""
    stop = deadline
    waves = []
    for n, body in enumerate(bodies):
        reply = exchange(conn, stop, "POST", "/ingest", 204, body=body, reuse=n > 0)
        if n == 0:
            first_send = reply.started
            stop = min(stop, first_send / 1e9 + 12)
        if n % 32 == 0:
            started = reply.started
        if n % 32 == 31:
            waves.append(reply.finished - started)
    elapsed = reply.finished - first_send
    expect(elapsed <= 12_000_000_000, "all 48000 rows to ACK within 12s of the first send",
           f"{elapsed / 1e9:.3f}s")
    return waves


def checkpoint(conn, deadline):
    reply = exchange(conn, deadline, "GET", "/checkpointz", status=None)
    if reply.status != 200:
        return {}, f"HTTP {reply.status}, body {reply.body[:100]!r}"
    try:
        report = json.loads(reply.body.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        expect(False, "GET /checkpointz to return a UTF-8 JSON object", repr(exc))
    expect(isinstance(report, dict), "GET /checkpointz to return a JSON object", repr(report)[:140])
    return report, f"rows={report.get('rows')!r}, ordinary_wal_retired={report.get('ordinary_wal_retired')!r}"


def has_checkpoint_rows(report):
    return type(report.get("rows")) is int and report["rows"] == ROWS


def wait_checkpoint(conn, deadline, seconds, *, retired=False):
    stop = min(deadline, time.monotonic() + seconds)
    retirement = " and ordinary_wal_retired=true" if retired else ""
    action = f"GET /checkpointz rows={ROWS}{retirement} within {seconds}s"
    observed = "no response"
    while time.monotonic() < stop:
        report, observed = checkpoint(conn, stop)
        if has_checkpoint_rows(report) and (not retired or report.get("ordinary_wal_retired") is True):
            return
        time.sleep(max(0, min(0.05, stop - time.monotonic())))
    expect(False, action, observed)


def query_path(route, start, end, limit, **filters):
    return route + "?" + urlencode({"start": timestamp(start), "end": timestamp(end), "limit": limit, **filters},
                                   safe=":")


def event_path(start, end, limit, class_uid, **filters):
    return query_path("/events", start, end, limit, class_uid=class_uid, **filters)


def event_request(conn, deadline, path, expected, *, reuse=True):
    reply = exchange(conn, deadline, "GET", path, reuse=reuse)
    if not expected:
        expect(reply.body == b"", f"GET {path} to return an empty body", repr(reply.body[:120]))
        return reply
    action = f"GET {path}"
    records = check_rows(decode_rows(reply.body, action), [row for row, _ in expected], action)
    for record, (_, fields) in zip(records, expected):
        for key, value in fields.items():
            actual = record.get("event")
            for part in key.split("."):
                actual = actual.get(part) if isinstance(actual, dict) else None
            expect(type(actual) is type(value) and actual == value,
                   f"{action} to project {key}={value!r}", repr(actual)[:100])
    return reply


class ProbePace:
    def __init__(self):
        self.last_start = 0

    def request(self, conn, deadline, path, expected):
        while (delay := self.last_start + 2_000_000 - time.monotonic_ns()) > 0:
            time.sleep(delay / 1e9)
        reply = event_request(conn, deadline, path, expected, reuse=self.last_start != 0)
        self.last_start = reply.started
        return reply


def require_p95(samples, milliseconds, label):
    value = sorted(samples)[math.ceil(0.95 * len(samples)) - 1]
    expect(value < milliseconds * 1_000_000, f"{label} p95 under {milliseconds}ms",
           f"{value / 1e6:.3f}ms")
