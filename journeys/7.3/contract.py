"""Bounded public HTTP exchanges and process cleanup for the 7.3 journeys."""

import http.client
import json
import math
import os
import signal
import sys
import threading
import time
from contextlib import ExitStack, contextmanager, nullcontext
from pathlib import Path
from urllib.parse import urlencode

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOURNEYS))
sys.path.append(str(JOURNEYS / "7.1"))
from common import check_original, check_rows, decode_rows, remaining
from lib import JourneyFailed, expect

BASELINE = JOURNEYS.parent / "bog-v7.2.0"
TOOLS = JOURNEYS.parent / "7.3-bin"
NDJSON = {"Content-Type": "application/x-ndjson"}


def baseline_binary():
    if not os.access(BASELINE, os.X_OK):
        raise RuntimeError(f"bundled executable is missing or not executable: {BASELINE}")
    return BASELINE


def url(path, **params):
    return path + "?" + urlencode(params)


def p95(samples):
    return sorted(samples)[math.ceil(0.95 * len(samples)) - 1]


def boot(bog, deadline, *, fresh=True):
    bog.start(timeout=min(8, remaining(deadline, "Bog startup before the journey deadline")),
              request_timeout=4, create_data_dir=fresh)


@contextmanager
def managed(server, hard_deadline):
    """Reserve up to five seconds for SIGTERM and two for forced reaping."""
    try:
        yield
    finally:
        failed = sys.exc_info()[0] is not None
        proc = server.proc
        if proc is not None:
            try:
                code = server.stop(timeout=max(0, min(5, hard_deadline - time.monotonic() - 2)))
                if not failed:
                    expect(code == 0, "SIGTERM shutdown to exit 0 within 5s", f"exit {proc.returncode}")
            except JourneyFailed:
                if not failed:
                    raise
            finally:
                if proc.poll() is None:
                    try:
                        server.kill(timeout=max(0, min(2, hard_deadline - time.monotonic())))
                    except JourneyFailed:
                        if not failed:
                            raise


@contextmanager
def wire_deadline(deadline, action):
    def expire(signum, frame):
        raise TimeoutError("request deadline expired")

    previous = signal.signal(signal.SIGALRM, expire)
    try:
        signal.setitimer(signal.ITIMER_REAL, remaining(deadline, action))
        yield
        remaining(deadline, action)
    except (OSError, http.client.HTTPException) as exc:
        expect(False, action, repr(exc))
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def connection(port):
    return http.client.HTTPConnection("127.0.0.1", port, timeout=4)


def exchange(conn, deadline, method, path, status=200, *, body=None, writers=None, reuse=False):
    endpoint = path.partition("?")[0]
    action = f"{method} {endpoint} to complete within 4s and before its deadline"
    headers = NDJSON if body is not None else {}
    # Waiting for overlap is outside the request clock. Hold the writer
    # condition through GET dispatch only and time the response through EOF.
    with ExitStack() as wire:
        with writers.dispatch(deadline) if writers else nullcontext():
            if reuse:
                expect(conn.sock is not None, f"{method} {endpoint} on a reused connection", "connection closed")
            wire.enter_context(wire_deadline(min(deadline, time.monotonic() + 4), action))
            start = time.perf_counter_ns()
            conn.request(method, path, body=body, headers=headers)
        with conn.getresponse() as response:
            data = response.read()
            elapsed = time.perf_counter_ns() - start
            fields = response.headers
            actual = response.status
    if status is not None:
        expect(actual == status, f"{method} {endpoint} to return HTTP {status}", f"HTTP {actual}, body {data[:140]!r}")
    return fields, data, elapsed


def post(conn, deadline, body, path="/ingest", status=204):
    exchange(conn, deadline, "POST", path, status, body=body)


def checkpoint_rows(conn, deadline):
    _, body, _ = exchange(conn, deadline, "GET", "/checkpointz")
    try:
        report = json.loads(body)
    except (ValueError, RecursionError) as exc:
        expect(False, "GET /checkpointz to return a JSON object", repr(exc))
    expect(isinstance(report, dict), "GET /checkpointz to return a JSON object", repr(report)[:120])
    return report.get("rows")


def wait_checkpoint(conn, deadline, count):
    stop = min(deadline, time.monotonic() + 15)
    seen = None
    while time.monotonic() < stop:
        seen = checkpoint_rows(conn, stop)
        if type(seen) is int and seen == count:
            return
        time.sleep(max(0, min(0.05, stop - time.monotonic())))
    expect(False, f"GET /checkpointz rows={count} within 15s", f"rows={seen!r}")


def check_checkpoint(conn, deadline, count):
    seen = checkpoint_rows(conn, deadline)
    expect(type(seen) is int and seen == count, f"GET /checkpointz still to report rows={count}", f"rows={seen!r}")


def raw_reply(data, wanted, action):
    if not wanted:
        expect(data == b"", f"{action} to return zero body bytes", repr(data[:160]))
    else:
        check_rows(decode_rows(data, action), wanted, action)


@contextmanager
def watch_peak(server, limit_kib):
    """Sample Linux high-water RSS through startup, ingest and search."""
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to sample VmHWM")
    done = threading.Event()
    violations = []

    def sample():
        if server.proc is None:
            return False
        try:
            status = Path(f"/proc/{server.proc.pid}/status").read_text()
        except FileNotFoundError:
            return False
        for line in status.splitlines():
            if line.startswith("VmHWM:"):
                _, amount, unit = line.split()
                if unit != "kB":
                    raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
                expect(int(amount) <= limit_kib, "RC VmHWM at most 96 MiB", f"{amount} KiB")
                return True
        return False

    def monitor():
        while not done.is_set():
            try:
                sample()
            except Exception as exc:
                violations.append(exc)
                try:
                    server.proc.kill()
                except ProcessLookupError:
                    pass
                return
            done.wait(0.02)

    watcher = threading.Thread(target=monitor, daemon=True)
    watcher.start()
    try:
        yield
        expect(sample(), "running RC with a measurable VmHWM", "no VmHWM sample")
    finally:
        done.set()
        watcher.join()
        if violations:
            raise violations[0]
