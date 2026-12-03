"""HTTP and lifecycle checks shared by the 8.1 journeys."""

import http.client
import json
import math
import os
import re
import signal
import socket
import sys
import threading
import time
from concurrent.futures import Future, wait
from contextlib import contextmanager, suppress
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from urllib.parse import quote, urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run

ROOT = Path(__file__).resolve().parents[2]
EPOCH = datetime(2026, 1, 2, tzinfo=timezone.utc)
RFC3339 = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)")
NDJSON = {"Content-Type": "application/x-ndjson"}


def bundled(name):
    path = ROOT / name
    if not os.access(path, os.X_OK):
        raise RuntimeError(f"missing bundled executable {path}")
    return path


@lru_cache(maxsize=1024)
def second_stamp(second):
    return (EPOCH + timedelta(seconds=second)).strftime("%Y-%m-%dT%H:%M:%S")


def stamp(ms):
    second, fraction = divmod(ms, 1000)
    return f"{second_stamp(second)}.{fraction:03d}Z"


def route(path, first, end, **params):
    return path + "?" + urlencode(dict(start=stamp(first), end=stamp(end), **params),
                                 safe=":", quote_via=quote)


def remaining(deadline, action):
    seconds = deadline - time.monotonic()
    expect(seconds > 0, action, "deadline expired")
    return seconds


def p95(samples):
    return sorted(samples)[math.ceil(0.95 * len(samples)) - 1]


def encode(rows):
    return "".join(json.dumps({"ts": stamp(ms), "line": line}, ensure_ascii=False,
                              separators=(",", ":")) + "\n" for ms, line in rows).encode()


class Client(http.client.HTTPConnection):
    def __init__(self, bog, cap):
        super().__init__("127.0.0.1", bog.port)
        self.cap = cap

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def exchange(self, method, path, deadline, body=None, *, status=200, reuse=False):
        reused_socket = self.sock
        if reuse:
            expect(reused_socket is not None, f"{method} {path} on the reused connection", "no open connection")
        action = f"{method} {path} to return HTTP {status} within {self.cap:g}s and before the deadline"
        start = time.monotonic()
        end = min(deadline, start + self.cap)
        self.timeout = remaining(end, action)
        on_main = threading.current_thread() is threading.main_thread()

        def expire(*_):
            raise TimeoutError("request deadline expired")

        def interrupt():
            with suppress(OSError, AttributeError):
                watched_socket.shutdown(socket.SHUT_RDWR)

        try:
            if on_main:
                previous = signal.signal(signal.SIGALRM, expire)
                signal.setitimer(signal.ITIMER_REAL, self.timeout)
            else:
                # Establish the socket so the watchdog can interrupt a dribbling response.
                if self.sock is None:
                    self.connect()
                watched_socket = self.sock
                watchdog = threading.Timer(remaining(end, action), interrupt)
                watchdog.daemon = True
                watchdog.start()
            try:
                if self.sock is not None:
                    self.sock.settimeout(remaining(end, action))
                sent = time.monotonic()
                self.request(method, path, body, NDJSON if body is not None else {})
                with self.getresponse() as response:
                    data = response.read()
                    received = time.monotonic()
                    if reuse:
                        expect(self.sock is reused_socket, f"{method} {path} on the reused connection",
                               "server closed the connection")
                    expect(response.status == status, action, f"HTTP {response.status} {data[:120]!r}")
                    expect(received <= end, action, f"{received - start:.3f}s elapsed")
                    return data, response.headers, sent, received
            finally:
                if on_main:
                    signal.setitimer(signal.ITIMER_REAL, 0)
                    signal.signal(signal.SIGALRM, previous)
                else:
                    watchdog.cancel()
                    watchdog.join()
        except (OSError, http.client.HTTPException) as exc:
            expect(False, action, repr(exc))

    def post(self, body, deadline):
        return self.exchange("POST", "/ingest", deadline, body, status=204)[2:]


def launch(function, *args):
    result = Future()

    def work():
        try:
            result.set_result(function(*args))
        except Exception as exc:
            result.set_exception(exc)

    threading.Thread(target=work, daemon=True).start()
    return result


def finish(future, deadline, action):
    done, _ = wait([future], timeout=remaining(deadline, action))
    expect(done, action, "deadline expired")
    return future.result()


@contextmanager
def running(bog, deadline, *, fresh=True, cap=3, clean=True):
    try:
        bog.start(timeout=min(8, remaining(deadline, "Bog to start on time")), request_timeout=cap,
                  create_data_dir=fresh, probe_path="/ready")
        yield
    except BaseException:
        if bog.proc is not None and bog.proc.poll() is None:
            with suppress(JourneyFailed):
                bog.stop(timeout=4)
        raise
    else:
        if clean:
            code = bog.stop(timeout=4)
            expect(code == 0, "Bog to exit zero within 4s of SIGTERM", f"exit {bog.proc.returncode}")
    finally:
        bog.kill(timeout=1)


def decode(data, source):
    try:
        return json.loads(data)
    except (ValueError, RecursionError):
        expect(False, f"{source} to return valid UTF-8 JSON", repr(data[:120]))


def checkpoint(client, deadline, rows, *, archived=False):
    target = f"/checkpointz to report rows={rows}" + (" and archive_count>0" if archived else "")
    while True:
        remaining(deadline, target)
        data, _, _, _ = client.exchange("GET", "/checkpointz", deadline)
        document = decode(data, "/checkpointz")
        expect(isinstance(document, dict), target, repr(document)[:120])
        count = document.get("rows")
        archives = document.get("archive_count")
        expect(type(count) is int and count <= rows, target, f"rows={count!r}")
        if count == rows and (not archived or type(archives) is int and archives > 0):
            return
        left = deadline - time.monotonic()
        expect(left > 0, target, f"rows={count}, archive_count={archives!r}")
        time.sleep(min(0.05, left))


def check_row(record, expected, source):
    ms, line = expected
    row = decode(record, source)
    ts = row.get("ts") if isinstance(row, dict) else None
    match = RFC3339.fullmatch(ts) if isinstance(ts, str) else None
    instant = None
    if match:
        seconds, fraction, zone = match.groups()
        try:
            nanos = int((fraction or "").ljust(9, "0"))
            if nanos % 1_000_000 == 0:
                second = datetime.fromisoformat(seconds + ("+00:00" if zone == "Z" else zone))
                instant = (second - EPOCH) // timedelta(milliseconds=1) + nanos // 1_000_000
        except ValueError:
            pass
    expect(instant == ms, f"{source} timestamp {stamp(ms)}", repr(ts)[:100])
    original = row.get("line")
    expect(original == line, f"{source} original line {line[:115]!r}", repr(original)[:125])
    return row


def records(data, count, source):
    rows = data.splitlines()
    expect(len(rows) == count, f"{source} to return {count} rows", f"{len(rows)} rows")
    return rows
