"""HTTP, deadline, and result checks shared by the 8.2 journeys."""

import http.client
import json
import math
import os
import re
import signal
import subprocess
import sys
import threading
import time
from contextlib import closing, contextmanager, suppress
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlencode

from fixture import BATCH, COUNT, EPOCH, raw_row, stamp

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run

ROOT = Path(__file__).resolve().parents[2]
NDJSON = {"Content-Type": "application/x-ndjson"}
HTTP = 2
RFC3339 = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)")


def bundled(name):
    path = ROOT / name
    if not os.access(path, os.X_OK):
        raise RuntimeError(f"missing bundled executable {path}")
    return path


def remaining(deadline, action):
    left = deadline - time.monotonic()
    expect(left > 0, action, "deadline expired")
    return left


def route(path, **params):
    return path + "?" + urlencode(params, safe=":")


def raw_query(start, end, *, contains=None, limit=10):
    params = dict(start=stamp(start), end=stamp(end), limit=limit)
    if contains is not None:
        params["contains"] = contains
    return route("/query", **params)


def request_query(start, end, request_id):
    return route("/query/requests", start=stamp(start), end=stamp(end),
                 service="api", request_id=request_id, limit=10)


def encode(rows):
    return b"".join(
        (json.dumps({"ts": stamp(ms), "line": line}, ensure_ascii=False, separators=(",", ":")) + "\n").encode()
        for ms, line in rows
    )


def decode(data, action):
    try:
        return json.loads(data.decode("utf-8"))
    except (ValueError, RecursionError):
        expect(False, f"{action} to return valid UTF-8 JSON", repr(data[:120]))


def check_rows(body, wanted, action, *, fields=("ts", "line")):
    records = body.splitlines()
    expect(len(records) == len(wanted), f"{action} to return {len(wanted)} rows", f"{len(records)} rows")
    rows = [decode(record, action) for record in records]
    for number, (row, (ms, line)) in enumerate(zip(rows, wanted), 1):
        ts = row.get(fields[0]) if isinstance(row, dict) else None
        raw = row.get(fields[1]) if isinstance(row, dict) else None
        match = RFC3339.fullmatch(ts) if isinstance(ts, str) else None
        instant = None
        if match:
            second, fraction, zone = match.groups()
            try:
                whole = datetime.fromisoformat(second + ("+00:00" if zone == "Z" else zone))
                instant = ((whole - EPOCH) // timedelta(seconds=1)) * 10**9 + int((fraction or "").ljust(9, "0"))
            except ValueError:
                pass
        expect(instant == ms * 10**6 and raw == line,
               f"{action} row {number} to be ({stamp(ms)}, {line!r})", repr((ts, raw))[:240])
    return rows


@contextmanager
def http_deadline(deadline, action):
    end = min(deadline, time.monotonic() + HTTP)

    def expire(*_):
        raise TimeoutError("request deadline expired")

    previous = signal.signal(signal.SIGALRM, expire)
    try:
        signal.setitimer(signal.ITIMER_REAL, remaining(end, action))
        yield
    except (OSError, http.client.HTTPException) as exc:
        expect(False, action, repr(exc))
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def connection(server):
    return http.client.HTTPConnection("127.0.0.1", server.port, timeout=HTTP)


def read(conn):
    with conn.getresponse() as response:
        body = response.read()
        finished = time.perf_counter_ns()
        return response.status, response.headers, body, finished


def require_status(reply, status, action):
    code, headers, body, _ = reply
    expect(code == status, f"{action} to return HTTP {status}", f"HTTP {code} {body[:120]!r}")
    return headers, body


def send(conn, deadline, method, path, data):
    action = f"{method} {path}"
    with http_deadline(deadline, f"{action} to complete within 2s"):
        started = time.perf_counter_ns()
        conn.request(method, path, body=data, headers=NDJSON if data is not None else {})
        reply = read(conn)
    return started, reply


def exchange(conn, deadline, method, path, *, data=None, status=200):
    _, reply = send(conn, deadline, method, path, data)
    return require_status(reply, status, f"{method} {path}")


def seed(conn, deadline, path="/ingest", status=204, *, generator=raw_row, count=COUNT):
    for first in range(0, count, BATCH):
        batch = encode(generator(i) for i in range(first, min(first + BATCH, count)))
        exchange(conn, deadline, "POST", path, data=batch, status=status)


def wait_count(conn, deadline, path, count, *, field="rows", ndjson=False):
    action = f"{path} to report {field}={count}"
    observed = "no response"
    while time.monotonic() < deadline:
        _, data = exchange(conn, deadline, "GET", path)
        document = decode(data, action)
        value = document.get(field) if isinstance(document, dict) else None
        if (type(value) is int and value == count) or (ndjson and value == str(count)):
            return
        observed = f"{field}={value!r}"
        time.sleep(min(0.05, max(0, deadline - time.monotonic())))
    expect(False, action, observed)


def stop(server, *, clean=False):
    if server.proc is None:
        return
    try:
        rc = server.stop(timeout=4)
        if clean:
            expect(rc == 0, "Bog to exit 0 after SIGTERM", f"exit {server.proc.returncode}")
    finally:
        server.kill(timeout=2)


def start_peer(server, deadline, argv, probe, label):
    server.data_dir.mkdir(mode=0o700)
    with server.log_path.open("wb") as log:
        server.proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
    observed = "no response"
    while time.monotonic() < deadline:
        if server.proc.poll() is not None:
            observed = f"exit {server.proc.returncode} ({server.log_tail()})"
            break
        try:
            with closing(connection(server)) as conn:
                exchange(conn, deadline, "GET", probe)
            return
        except JourneyFailed as exc:
            observed = str(exc).partition("; observed ")[2]
        time.sleep(min(0.05, max(0, deadline - time.monotonic())))
    expect(False, f"{label} {probe} to return HTTP 200 within 8s", observed)


def allocated_bytes(server, deadline):
    action = "du -s -B1 to complete within the journey deadline"
    try:
        size = subprocess.check_output(["du", "-s", "-B1", str(server.data_dir)],
                                       timeout=remaining(deadline, action))
    except subprocess.TimeoutExpired:
        expect(False, action, "command timed out")
    return int(size.split()[0])


def crash(server, deadline):
    killed = server.kill(timeout=min(2, remaining(deadline, "candidate to be reaped after SIGKILL")))
    expect(killed == -signal.SIGKILL, "candidate to exit from SIGKILL", f"exit {server.proc.returncode}")


@contextmanager
def running(server, deadline, *, fresh=True, start=None, clean=False):
    try:
        if start is None:
            server.start(timeout=min(8, remaining(deadline, "Bog to start within 8s")),
                         probe_path="/ready", request_timeout=HTTP, create_data_dir=fresh)
        else:
            start(server, min(deadline, time.monotonic() + 8))
        yield
    except BaseException:
        with suppress(JourneyFailed):
            stop(server)
        raise
    else:
        stop(server, clean=clean)


@contextmanager
def watch_memory(server, cap_mib):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required for the VmHWM check")
    done = threading.Event()
    violations = []
    observed = []

    def sample():
        proc = server.proc
        if proc is None:
            return
        try:
            fields = Path(f"/proc/{proc.pid}/status").read_text().splitlines()
        except (FileNotFoundError, ProcessLookupError):
            return
        for field in fields:
            if field.startswith("VmHWM:"):
                _, value, unit = field.split()
                if unit != "kB":
                    raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
                observed[:] = [int(value)]
                expect(observed[0] <= cap_mib * 1024, f"candidate VmHWM at most {cap_mib} MiB", f"{value} KiB")
                break

    def poll():
        while not done.is_set():
            try:
                sample()
            except Exception as exc:
                violations.append(exc)
                with suppress(ProcessLookupError):
                    server.proc.send_signal(signal.SIGKILL)
                return
            done.wait(0.02)

    watcher = threading.Thread(target=poll, daemon=True)
    watcher.start()
    try:
        yield sample
        expect(observed, "candidate to expose VmHWM in /proc/<pid>/status", "VmHWM unavailable")
    finally:
        done.set()
        watcher.join()
        if violations:
            raise violations[0]


class PairedQueries:
    """Dispatch GET on a warm socket while the POST still lacks its final byte."""

    def __init__(self, intake, reader, deadline, *, ingest="/ingest", status=204):
        self.intake = intake
        self.reader = reader
        self.deadline = deadline
        self.ingest = ingest
        self.status = status
        self.previous = 0

    def query(self, path, batch):
        left = self.previous + 0.020 - time.monotonic()
        if left > 0:
            time.sleep(left)
        intake_socket, reader_socket = self.intake.sock, self.reader.sock
        expect(intake_socket is not None and reader_socket is not None and intake_socket is not reader_socket,
               "separate warm POST and GET sockets", "a socket was closed or shared")
        with http_deadline(self.deadline, f"overlapping POST {self.ingest} and GET {path} to complete within 2s"):
            self.previous = time.monotonic()
            self.intake.putrequest("POST", self.ingest)
            self.intake.putheader("Content-Type", NDJSON["Content-Type"])
            self.intake.putheader("Content-Length", str(len(batch)))
            self.intake.endheaders(batch[:-1])
            started = time.perf_counter_ns()
            self.reader.request("GET", path)
            self.intake.send(batch[-1:])
            reply = read(self.reader)
            posted = read(self.intake)
        require_status(posted, self.status, f"POST {self.ingest}")
        headers, body = require_status(reply, 200, f"GET {path}")
        expect(self.intake.sock is intake_socket and self.reader.sock is reader_socket,
               "POST and GET sockets to remain persistent", "server closed a connection")
        return headers, body, reply[3] - started


def p95(samples):
    return sorted(samples)[math.ceil(0.95 * len(samples)) - 1]
