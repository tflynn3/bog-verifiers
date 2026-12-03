"""Deadline-bound public HTTP clients and benchmarks for the 8.3 journeys."""

import http.client
import json
import math
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, suppress
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode

from fixture import DAY, SECOND, stamp

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run


NS = 1_000_000_000
CHECKPOINT = "/checkpointz"
VL_COUNT = "/select/logsql/query?" + urlencode({"query": "* | stats count() as rows"})
VL_INGEST = "/insert/jsonline?_time_field=ts&_msg_field=line"


def bundled(name):
    path = Path(__file__).resolve().parents[2] / name
    if not os.access(path, os.X_OK):
        raise RuntimeError(f"missing bundled executable {path}")
    return path


def victoria(workdir):
    binary = shutil.which("victoria-logs-1.55.0")
    if binary is None:
        raise RuntimeError("missing VictoriaLogs v1.55.0")
    return Bog(binary, workdir, name="victoria")


def remaining(deadline, action):
    left = deadline - time.monotonic()
    expect(left > 0, action, "deadline expired")
    return left


class Client(http.client.HTTPConnection):
    def __init__(self, server, timeout):
        super().__init__("127.0.0.1", server.port, timeout=timeout)
        self.http_cap = timeout
        self.server = server
        self.active_socket = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def connect(self):
        super().connect()
        self.active_socket = self.sock

    def exchange(self, method, path, deadline, payload=None):
        action = f"{method} {path} to complete within {self.http_cap:g}s and before the phase deadline"
        headers = {} if payload is None else {
            "Content-Type": "application/x-ndjson", "Content-Length": str(len(payload))}
        self.timeout = min(self.http_cap, remaining(deadline, action))
        self.active_socket = self.sock
        if self.sock is not None:
            self.sock.settimeout(self.timeout)
        start = time.monotonic_ns()
        self.started = start
        request_by = min(deadline, start / NS + self.http_cap)
        with self.server.pending_lock:
            self.server.pending[self] = request_by
        try:
            self.request(method, path, body=payload, headers=headers)
            with self.getresponse() as response:
                status = response.status
                body = response.read()
                finished = time.monotonic_ns()
                if status == 204:
                    length = response.getheader("Content-Length", "0")
                    transfer = response.getheader("Transfer-Encoding")
                    expect(length == "0" and transfer is None, f"{method} {path} to return an empty 204",
                           f"Content-Length={length!r}, Transfer-Encoding={transfer!r}")
        except (OSError, http.client.HTTPException) as exc:
            expect(False, action, repr(exc))
        finally:
            with self.server.pending_lock:
                del self.server.pending[self]
        expect(finished <= int(deadline * NS) and finished - start <= self.http_cap * NS,
               action, f"{(finished - start) / NS:.3f}s elapsed")
        return status, body, finished, finished - start


def accepted(client, path, payload, deadline, status):
    code, body, ack, _ = client.exchange("POST", path, deadline, payload)
    expect(code == status and (status != 204 or not body), f"POST {path} to return " +
           ("an empty 204" if status == 204 else str(status)), f"HTTP {code}, body {body[:120]!r}")
    return ack


@contextmanager
def running(server, deadline, http, *, peer=False):
    server.pending = {}
    server.pending_lock = threading.Lock()
    stopping = threading.Event()

    def expire_requests():
        # HTTPConnection's socket timeout applies per read, including when a
        # peer trickles headers or a body. Shut the socket at the whole-request limit.
        while not stopping.wait(0.005):
            with server.pending_lock:
                now = time.monotonic()
                for client, request_by in server.pending.items():
                    sock = client.active_socket
                    if now >= request_by and sock is not None:
                        with suppress(OSError):
                            sock.shutdown(socket.SHUT_RDWR)

    watchdog = threading.Thread(target=expire_requests, daemon=True)
    watchdog.start()
    ready_by = min(deadline, time.monotonic() + 5)
    try:
        if peer:
            server.data_dir.mkdir(mode=0o700)
            with server.log_path.open("wb") as log:
                server.proc = subprocess.Popen(
                    [server.binary, f"-storageDataPath={server.data_dir}",
                     f"-httpListenAddr=127.0.0.1:{server.port}"],
                    stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
            observed = "no HTTP response"
            while time.monotonic() < ready_by:
                if server.proc.poll() is not None:
                    observed = f"exit {server.proc.returncode} ({server.log_tail()})"
                    break
                try:
                    with Client(server, http) as client:
                        status, _, _, _ = client.exchange("GET", VL_COUNT, ready_by)
                    if status == 200:
                        break
                    observed = f"HTTP {status}"
                except JourneyFailed as exc:
                    observed = str(exc).partition("; observed ")[2]
                time.sleep(min(0.02, max(0, ready_by - time.monotonic())))
            else:
                expect(False, "VictoriaLogs query to return 200 within 5s", observed)
            expect(server.proc.poll() is None, "VictoriaLogs query to return 200 within 5s", observed)
        else:
            server.extra_args.append("-ocsf=true")
            server.start(timeout=remaining(ready_by, "Bog to become healthy within 5s"),
                         request_timeout=http)
        yield
    finally:
        stopping.set()
        watchdog.join()
        try:
            server.stop(timeout=4)
        finally:
            server.kill(timeout=2)


def decode(data, action):
    try:
        return json.loads(data)
    except (ValueError, RecursionError) as exc:
        expect(False, f"{action} to return valid JSON", repr(exc))


def wait_count(client, path, count, deadline):
    action = f"GET {path} to report rows={count} by the deadline"
    observed = "no response"
    while time.monotonic() < deadline:
        status, body, _, _ = client.exchange("GET", path, deadline)
        if status == 200 and body.strip():
            data = decode(body, path)
            value = data.get("rows") if isinstance(data, dict) else None
            if (type(value) is int and value == count) or (path == VL_COUNT and value == str(count)):
                return
            observed = f"rows={value!r}"
        else:
            observed = f"HTTP {status}, body {body[:100]!r}"
        time.sleep(min(0.02, max(0, deadline - time.monotonic())))
    expect(False, action, observed)


def run_writers(writers, intake, deadline, send):
    """Publish a shared start instant when every writer is waiting."""
    start = []
    barrier = threading.Barrier(writers, action=lambda: start.append(time.monotonic_ns()))
    cancelled = threading.Event()

    def write(w):
        try:
            barrier.wait(timeout=remaining(deadline, "writers to reach the common start barrier"))
            return send(w, start[0], cancelled)
        except threading.BrokenBarrierError:
            expect(False, "writers to reach the common start barrier", "barrier expired")
        finally:
            if sys.exc_info()[0] is not None:
                cancelled.set()

    with ThreadPoolExecutor(max_workers=writers) as pool:
        jobs = [pool.submit(write, w) for w in range(writers)]
        try:
            final = max(job.result() for job in jobs)
            expect(final - start[0] <= intake * NS, f"all {writers} writers to finish intake within {intake}s",
                   f"{(final - start[0]) / NS:.3f}s")
            return start[0], final
        finally:
            cancelled.set()


def http_intake(server, batches, writers, deadline, *, http, intake, pace=0, peer=False, on_ack=None):
    path, status = (VL_INGEST, 200) if peer else ("/ingest", 204)

    def send(w, start, cancelled):
        end = min(deadline, start / NS + intake)
        next_start = 0
        ack = 0
        with Client(server, http) as client:
            for b in range(w, len(batches), writers):
                if cancelled.wait(max(0, next_start - time.monotonic())):
                    break
                ack = accepted(client, path, batches[b], end, status)
                next_start = client.started / NS + pace
                if on_ack is not None:
                    on_ack(b, ack)
        return ack

    return run_writers(writers, intake, deadline, send)


def instant(ts):
    if not isinstance(ts, str) or "T" not in ts:
        return None
    # Only zero digits may follow the six microsecond digits for these fixtures.
    if "." in ts:
        fraction = ts.split(".", 1)[1].rstrip("Z").split("+")[0].split("-")[0]
        if len(fraction) > 9 or any(digit != "0" for digit in fraction[6:]):
            return None
    try:
        value = datetime.fromisoformat(ts.removesuffix("Z") + ("+00:00" if ts.endswith("Z") else ""))
    except ValueError:
        return None
    if value.tzinfo is None:
        return None
    delta = value - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return delta.days * DAY + delta.seconds * SECOND + delta.microseconds


def search(client, fixture, i, surface, ack, deadline, *, retry):
    event = surface == "/events"
    ts, line = fixture.row(i, fixture.day(i))
    params = {"start": ts, "end": stamp(fixture.instant(i) + 1), "limit": 2}
    user = "u" + line.split(" for u", 1)[1].split(" ", 1)[0]
    if event:
        params.update({"class_uid": 3002, "user.name": user, "status_id": 1})
    path = surface + "?" + urlencode(params)
    while True:
        if retry and time.monotonic_ns() > ack + NS:
            return None, None
        code, body, arrived, duration = client.exchange("GET", path, deadline)
        if retry and (code == 503 or (code == 200 and not body.strip())):
            if time.monotonic_ns() + 10_000_000 > ack + NS:
                return None, None
            time.sleep(0.010)
            continue
        records = body.splitlines()
        action = f"{surface} for row {i} to return 200 with one exact timestamp and line"
        expect(code == 200 and len(records) == 1, action, f"HTTP {code}, {len(records)} records")
        got = decode(records[0], surface)
        expect(isinstance(got, dict) and instant(got.get("ts")) == fixture.instant(i) and got.get("line") == line,
               action, repr(got)[:175])
        if event:
            fields = got.get("event")
            who = fields.get("user") if isinstance(fields, dict) else None
            expect(isinstance(who, dict) and who.get("name") == user and fields.get("class_uid") == 3002
                   and fields.get("status_id") == 1, f"{surface} for row {i} to map authentication success for {user}",
                   repr(fields)[:175])
        return max(0, arrived - ack), duration


def p95(samples):
    return sorted(samples)[math.ceil(0.95 * len(samples)) - 1]


def require_fraction(timely, total, surface):
    expect(timely * 100 >= 99 * total, f"at least 99% of {surface} rows within 1s of their 204",
           f"{timely}/{total} timely")
