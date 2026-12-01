"""Public HTTP, fixture, and process helpers for the 6.3 journeys."""

import http.client
import json
import queue
import socket
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from itertools import islice
from pathlib import Path
from urllib.parse import urlencode

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOURNEYS))
sys.path.append(str(JOURNEYS / "6.1"))
from lib import JourneyFailed, expect, query_difference
from packed import NDJSON, encode_rows, remaining, timestamp, timestamp_key

FAMILIES = ("SSH", "Apache", "Linux", "HDFS")
START = timestamp(0)
END = "2026-01-03T00:00:00Z"


def prefix(corpus, family, count):
    path = Path(corpus) / "loghub-6.2" / f"{family}.log"
    with path.open("rb") as stream:
        seen = 0
        for raw in islice(stream, count):
            seen += 1
            yield raw.removesuffix(b"\n").removesuffix(b"\r").decode("utf-8", errors="replace")
        if seen != count:
            raise ValueError(f"{path.name} has {seen} of the required {count} fixture lines")


def row(ms, line):
    return {"ts": timestamp(ms), "line": line}


def filesystem(path):
    return subprocess.run(["stat", "-f", "-c", "%T", str(path)], check=True,
                          capture_output=True, text=True, timeout=1).stdout.strip()


def require_disk(path):
    if filesystem(path) in ("tmpfs", "ramfs"):
        raise RuntimeError(f"the journey work directory must be disk-backed: {path}")


@contextmanager
def reap_on_failure(bog):
    try:
        yield
    finally:
        bog.kill(timeout=2)


def start(bog, deadline, seconds, http_limit):
    bog.start(timeout=min(seconds, remaining(deadline, "Bog to start within the journey deadline")),
              request_timeout=http_limit, create_data_dir=not bog.data_dir.exists())


def stop(bog, deadline, *, require_zero=True):
    action = "Bog to be reaped within 4s of SIGTERM"
    code = bog.stop(timeout=min(4, remaining(deadline, action)))
    expect(code is not None, action, f"already exited with status {bog.proc.returncode}")
    if require_zero:
        expect(code == 0, "Bog to exit 0 after SIGTERM", f"exit {code}")


def checkpoint(bog, deadline, count, http_limit):
    deadline = min(deadline, time.monotonic() + 8)
    action = f"GET /checkpointz to return 200 and report rows={count} within 8s"
    observed = "no response"
    while time.monotonic() < deadline:
        try:
            status, _, body = bog.request("GET", "/checkpointz",
                                          timeout=min(http_limit, remaining(deadline, action)))
            observed = f"HTTP {status}, body {body[:120]!r}"
            if status == 200:
                actual = json.loads(body)["rows"]
                observed = f"rows={actual!r}"
                if type(actual) is int and actual == count and time.monotonic() <= deadline:
                    return
        except JourneyFailed as exc:
            observed = str(exc).partition("; observed ")[2]
        except (ValueError, TypeError, KeyError, RecursionError):
            pass
        time.sleep(max(0, min(0.05, deadline - time.monotonic())))
    expect(False, action, observed)


def check_response(status, body, wanted, action, *, wanted_body=None):
    expected = f"{action} to return HTTP {wanted}"
    if wanted_body is not None:
        expected += f" with body {wanted_body!r}"
    expect(status == wanted and (wanted_body is None or body == wanted_body),
           expected, f"HTTP {status}, body {body[:120]!r}")


def fanout(workers, deadline, action, *, seconds=None, sample=None):
    """Release the senders together and collect their results by sender index."""
    results = queue.Queue()

    def release():
        nonlocal started, end
        started = time.monotonic()
        end = min(deadline, started + seconds) if seconds is not None else deadline

    started, end = None, None
    gate = threading.Barrier(len(workers) + 1, action=release)

    def worker(index, send):
        try:
            gate.wait(timeout=remaining(deadline, action))
            results.put((index, send(end), None))
        except Exception as exc:
            results.put((index, None, exc))

    for index, send in enumerate(workers):
        threading.Thread(target=worker, args=(index, send), daemon=True).start()
    try:
        gate.wait(timeout=remaining(deadline, action))
    except threading.BrokenBarrierError:
        expect(False, action, "senders did not reach the release barrier")

    ordered = [None] * len(workers)
    for _ in workers:
        while True:
            if sample is not None:
                sample()
            left = remaining(end, action)
            try:
                index, result, failure = results.get(timeout=min(left, 0.02) if sample else left)
            except queue.Empty:
                continue
            if failure is not None:
                raise failure
            ordered[index] = result
            break
    return started, ordered


def connection(bog):
    return http.client.HTTPConnection("127.0.0.1", bog.port)


def post(conn, payload, deadline, *, watchdog=False):
    """Use one exchange on a sender socket, with no retry."""
    def left():
        seconds = deadline - time.monotonic()
        if seconds <= 0:
            raise TimeoutError("POST /ingest deadline expired")
        return seconds

    if conn.sock is None:
        conn.timeout = left()
        conn.connect()
    sock = conn.sock

    def interrupt():
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    timer = None
    if watchdog:
        # A peer can otherwise extend the per-read socket timeout with partial headers.
        timer = threading.Timer(left(), interrupt)
        timer.daemon = True
        timer.start()
    try:
        sock.settimeout(left())
        conn.request("POST", "/ingest", payload, {**NDJSON, "Connection": "keep-alive"})
        sock.settimeout(left())
        with conn.getresponse() as response:
            body = response.read()
            finished = time.monotonic()
            if finished > deadline:
                raise TimeoutError("POST /ingest deadline expired")
            return response.status, body, finished
    finally:
        if timer is not None:
            timer.cancel()


def checked_post(conn, payload, deadline, action, wanted, *, wanted_body=None, watchdog=False):
    try:
        status, body, finished = post(conn, payload, deadline, watchdog=watchdog)
    except (OSError, http.client.HTTPException) as exc:
        expect(False, f"{action} to return HTTP {wanted}", repr(exc))
    check_response(status, body, wanted, action, wanted_body=wanted_body)
    return finished


def records(body, action):
    if not body:
        return
    for line in body.removesuffix(b"\n").split(b"\n"):
        try:
            record = json.loads(line.decode("utf-8"))
            if not isinstance(record["ts"], str) or not isinstance(record["line"], str):
                raise ValueError("ts and line must be strings")
            yield record
        except (ValueError, KeyError, TypeError, RecursionError) as exc:
            expect(False, f"{action} to return UTF-8 NDJSON with timestamp and line strings", repr(exc))


def matches_ts(actual, wanted):
    return actual == wanted or timestamp_key(actual) == timestamp_key(wanted)


def check_rows(actual, wanted, action):
    expect(len(actual) == len(wanted), f"{action} to return exactly {len(wanted)} rows",
           f"{len(actual)} rows")
    for index, (got, expected) in enumerate(zip(actual, wanted), 1):
        expect(matches_ts(got["ts"], expected["ts"]),
               f"{action} row {index} to preserve timestamp {expected['ts']!r}", repr(got["ts"])[:80])
        if got["line"] != expected["line"]:
            expect(False, f"{action} row {index} to preserve the raw line",
                   query_difference(expected, {"ts": expected["ts"], "line": got["line"]}))


def walk(bog, deadline, http_limit, max_rows):
    cursor = None
    seen = set()
    rows = []
    while True:
        action = f"GET /query page {len(seen) + 1}"
        status, headers, body = bog.query_response(
            START, END, limit=1000, page=1 if cursor is None else None, cursor=cursor,
            timeout=min(http_limit, remaining(deadline, action)), raw_headers=True)
        check_response(status, body, 200, action)
        rows.extend(records(body, action))
        expect(len(rows) <= max_rows, f"the snapshot to contain at most {max_rows} rows",
               f"at least {len(rows)} rows")
        next_cursors = [value for name, value in headers if name.lower() == "bog-next-cursor"]
        if not next_cursors:
            break
        expect(len(next_cursors) == 1 and next_cursors[0] and next_cursors[0] not in seen,
               f"{action} to advance with one nonempty Bog-Next-Cursor", "invalid or repeated cursor")
        cursor = next_cursors[0]
        seen.add(cursor)
    if cursor is not None:
        action = "DELETE /query to retire the snapshot"
        # Retirement is cleanup; the walk's acceptance concerns the GET responses.
        try:
            bog.request("DELETE", "/query?" + urlencode({"cursor": cursor}),
                        timeout=min(http_limit, remaining(deadline, action)))
        except JourneyFailed:
            pass
    return rows
