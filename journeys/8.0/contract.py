"""HTTP, deadline and process checks shared by the 8.0 journeys."""

import http.client
import json
import signal
import socket
import sys
import threading
import time
from concurrent.futures import Future, wait
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote, urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lib import expect
from fixture import DAY_END, DAY_START, exact_row, ndjson

BATCH = 500
WRITERS = 8
PEAK_KIB = 65_536
NDJSON = {"Content-Type": "application/x-ndjson"}


def remaining(deadline, action):
    left = deadline - time.monotonic()
    expect(left > 0, action, "deadline expired")
    return left


class Work:
    """One cumulative workload budget across server starts and stops."""

    def __init__(self, seconds):
        self.left = seconds
        self.seconds = seconds

    @contextmanager
    def phase(self):
        deadline = time.monotonic() + self.left
        yield deadline
        self.left = remaining(deadline, f"workload to finish within {self.seconds}s total")


@contextmanager
def request_alarm(deadline, action):
    # Worker requests are bounded by their caller's timed wait. On the main
    # thread also bound a response that keeps sending bytes without finishing.
    if threading.current_thread() is not threading.main_thread():
        yield
        return

    def expire(_signum, _frame):
        raise TimeoutError("request deadline expired")

    timeout = remaining(deadline, action)
    previous = signal.signal(signal.SIGALRM, expire)
    try:
        signal.setitimer(signal.ITIMER_REAL, timeout)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


class Client(http.client.HTTPConnection):
    def __init__(self, bog):
        super().__init__("127.0.0.1", bog.port)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def prepare(self, deadline, action):
        self.timeout = remaining(deadline, action)
        if self.sock is None:
            self.connect()
        self.sock.settimeout(self.timeout)

    def exchange(self, deadline, method, path, body=None, *, status=200):
        action = f"{method} {path} to return HTTP {status} within the workload deadline"
        try:
            with request_alarm(deadline, action):
                self.prepare(deadline, action)
                self.request(method, path, body, NDJSON if body is not None else {})
                with self.getresponse() as response:
                    received = time.monotonic()
                    data = response.read()
                    expect(response.status == status, action, f"HTTP {response.status}: {data[:120]!r}")
                    remaining(deadline, action)
                    return data, response.headers, received
        except (OSError, http.client.HTTPException) as exc:
            expect(False, action, repr(exc))

    def abort(self):
        sock = self.sock
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def launch(function, *args):
    """Run asynchronous HTTP traffic without delaying cleanup after a timeout."""
    result = Future()

    def worker():
        try:
            result.set_result(function(*args))
        except Exception as exc:
            result.set_exception(exc)

    threading.Thread(target=worker, daemon=True).start()
    return result


def finish(future, deadline, action):
    done, _ = wait([future], timeout=max(0, deadline - time.monotonic()))
    expect(bool(done), action, "deadline expired")
    return future.result()


def post(client, rows, deadline):
    return client.exchange(deadline, "POST", "/ingest", ndjson(rows), status=204)[2]


def ingest_range(bog, row_for, first, end, deadline, *, writers=WRITERS, on_ack=None):
    def writer(slot):
        total_bytes = 0
        with Client(bog) as client:
            for index in range(first + slot * BATCH, end, writers * BATCH):
                rows = [row_for(i) for i in range(index, min(index + BATCH, end))]
                ack = post(client, rows, deadline)
                total_bytes += sum(len(row["line"]) + 1 for row in rows)
                if on_ack is not None:
                    on_ack(index, ack)
        return total_bytes

    results = [launch(writer, slot) for slot in range(writers)]
    action = f"all POST /ingest batches for rows [{first}, {end}) to return 204"
    return sum(finish(result, deadline, action) for result in results)


def route(path="/query", *, start=DAY_START, end=DAY_END, **params):
    return path + "?" + urlencode({"start": start, "end": end, **params}, safe=":", quote_via=quote)


def decode(body, source):
    try:
        return json.loads(body)
    except (ValueError, RecursionError) as exc:
        expect(False, f"{source} to return valid JSON", f"{body[:100]!r} ({exc!r})")


def document(client, path, deadline):
    data, _, _ = client.exchange(deadline, "GET", path)
    value = decode(data, path)
    expect(isinstance(value, dict), f"GET {path} to return a JSON object", repr(value)[:140])
    return value


def checkpoint(client, deadline, field, target):
    while True:
        value = document(client, "/checkpointz", deadline)
        count = value.get(field)
        expect(type(count) is int, f"GET /checkpointz to report integer {field}", repr(count))
        if count == target:
            return value
        expect(count < target and time.monotonic() < deadline,
               f"GET /checkpointz {field}={target} before the deadline", f"{field}={count}")
        time.sleep(min(0.02, max(0, deadline - time.monotonic())))


def search(client, path, wanted, deadline, *, events=None):
    data, _, _ = client.exchange(deadline, "GET", path)
    source = path.partition("?")[0]
    records = data.splitlines()
    expect(len(records) == len(wanted), f"{path} to return exactly {len(wanted)} rows",
           f"{len(records)} rows")
    for pos, (record, row) in enumerate(zip(records, wanted)):
        got = decode(record, source)
        exact_row(got, row, source)
        if events is not None:
            expected = events[pos]
            actual = got.get("event")
            for field, value in expected.items():
                observed = actual
                for key in field.split("."):
                    observed = observed.get(key) if isinstance(observed, dict) else None
                expect(type(observed) is type(value) and observed == value,
                       f"{source} row {row['ts']} to have {field}={value!r}", repr(observed))


def walk(client, deadline):
    cursors = set()
    params = {"page": 1}
    while True:
        data, headers, _ = client.exchange(deadline, "GET", route(limit=1000, **params))
        rows = data.splitlines()
        expect(len(rows) <= 1000, "each /query page to contain at most 1000 rows", f"{len(rows)} rows")
        for row in rows:
            yield decode(row, "/query")
        cursor = headers.get("Bog-Next-Cursor")
        if cursor is None:
            return
        expect(cursor and cursor not in cursors, "Bog-Next-Cursor to advance until exhausted",
               "empty or repeated cursor")
        cursors.add(cursor)
        params = {"cursor": cursor}


def start(bog, *, fresh=True):
    bog.start(timeout=8, create_data_dir=fresh, probe_path="/ready")


def stop(bog):
    try:
        code = bog.stop(timeout=4)
        expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM",
               f"exit {bog.proc.returncode}")
    finally:
        bog.kill(timeout=2)


@contextmanager
def cleanup(bog):
    try:
        yield
    finally:
        bog.kill(timeout=2)


def peak(bog, *, required=True):
    try:
        status = Path(f"/proc/{bog.proc.pid}/status").read_text()
    except (FileNotFoundError, ProcessLookupError):
        status = ""
    for field in status.splitlines():
        if field.startswith("VmHWM:"):
            _, value, units = field.split()
            if units != "kB":
                raise RuntimeError(f"unexpected VmHWM unit {units!r}")
            kib = int(value)
            expect(kib <= PEAK_KIB, f"Bog VmHWM at most {PEAK_KIB} KiB", f"{kib} KiB")
            return kib
    expect(not required, "Bog to expose VmHWM in /proc/<pid>/status", "VmHWM unavailable")


@contextmanager
def watch_memory(bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required for the VmHWM check")
    done = threading.Event()
    errors = []

    def monitor():
        while not done.is_set():
            try:
                if bog.proc is not None:
                    peak(bog, required=False)
            except Exception as exc:
                errors.append(exc)
                try:
                    bog.proc.send_signal(signal.SIGKILL)
                except ProcessLookupError:
                    pass
                return
            done.wait(0.02)

    watcher = launch(monitor)
    try:
        yield
    finally:
        done.set()
        watcher.result()
        if errors:
            raise errors[0]
