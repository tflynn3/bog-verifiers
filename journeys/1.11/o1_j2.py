"""Run concurrent ordinary queries with 64 idle walks after checkpointing."""

import http.client
import json
import socket
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run
from capture import expect_full, expect_rows, fill_slots, response, serving, time_left


BASE = datetime(2026, 1, 2, tzinfo=timezone.utc)
ROW_COUNT = 36_864
BATCH_SIZE = 128
RECORD_BYTES = 512
REQUEST_SECONDS = 3
PEAK_LIMIT_KB = 262_144
NDJSON = {"Content-Type": "application/x-ndjson"}


def timestamp(index):
    return (BASE + timedelta(seconds=index)).strftime("%Y-%m-%dT%H:%M:%SZ")


def row(index):
    stamp = timestamp(index)
    host = 1 + index % 250
    kind = index % 3
    if kind == 0:
        line = f"app checkout completed id={index} path=/orders/{index}"
    elif kind == 1:
        line = f"access client=192.0.2.{host} method=GET path=/orders/{index} status=200"
    else:
        line = f"system sshd[{index}]: Failed password for user{host} from 198.51.100.{host} port 2200 ssh2"
    # The fields are ASCII and contain no JSON escapes.
    width = RECORD_BYTES - len(b'{"ts":"","line":""}\n') - len(stamp)
    return {"ts": stamp, "line": line.ljust(width, " ")}


def wait_checkpoint(bog, deadline):
    expected = "GET /checkpointz to return HTTP 200 with rows >= 32768 within 55s of readiness"
    observed = "no qualifying response after ingest"
    while (remaining := deadline - time.monotonic()) > 0:
        status, _, body = bog.request("GET", "/checkpointz", timeout=min(REQUEST_SECONDS, remaining))
        try:
            value = json.loads(body) if status == 200 else None
        except (ValueError, RecursionError):
            value = None
        rows = value.get("rows") if isinstance(value, dict) else None
        if status == 200 and type(rows) is int and rows >= 32_768 and time.monotonic() <= deadline:
            return
        observed = f"HTTP {status} with body {body[:120]!r}"
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    expect(False, expected, observed)


def check_peak(proc):
    try:
        with Path(f"/proc/{proc.pid}/status").open() as status:
            for line in status:
                if line.startswith("VmHWM:"):
                    amount, unit = line.split()[1:]
                    if unit != "kB":
                        raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
                    peak = int(amount)
                    expect(peak <= PEAK_LIMIT_KB, "Bog VmHWM <= 262144 kB", f"VmHWM {peak} kB")
                    return
    except FileNotFoundError:
        pass
    code = proc.poll()
    expect(code is None, "Bog to stay running while measuring VmHWM", f"exit {code}")
    raise RuntimeError(f"/proc/{proc.pid}/status has no VmHWM")


@contextmanager
def watch_peak(bog):
    done = threading.Event()
    failures = []

    def monitor():
        while not done.is_set():
            try:
                check_peak(bog.proc)
            except JourneyFailed as exc:
                failures.append(exc)
                try:
                    bog.kill(timeout=2)
                except JourneyFailed as kill_error:
                    failures[0] = JourneyFailed(f"{exc} ({kill_error})")
                return
            except Exception as exc:
                failures.append(exc)
                return
            done.wait(0.02)

    watcher = threading.Thread(target=monitor)
    watcher.start()
    try:
        yield
        check_peak(bog.proc)
    finally:
        done.set()
        watcher.join()
        if failures:
            raise failures[0]


def interrupt(sock):
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass  # The peer or HTTP client already closed the socket.


def parallel_queries(bog, paths, deadline, phase):
    expected = f"{phase} to complete all eight queries within 3s"
    round_deadline = min(deadline, time.monotonic() + REQUEST_SECONDS)
    gate = threading.Barrier(len(paths))

    def read(connection, path):
        try:
            gate.wait(timeout=time_left(round_deadline, REQUEST_SECONDS, expected))
            connection.request("GET", path)
            with connection.getresponse() as reply:
                return reply.status, dict(reply.getheaders()), reply.read()
        except (threading.BrokenBarrierError, OSError, http.client.HTTPException, OverflowError) as exc:
            expect(False, expected, repr(exc))

    # Bog.request uses a process-wide alarm. Use separate sockets and bound the
    # whole exchange here, including a peer that trickles data indefinitely.
    with ThreadPoolExecutor(max_workers=len(paths)) as pool, ExitStack() as connections:
        clients = []
        for _ in paths:
            timeout = time_left(round_deadline, REQUEST_SECONDS, expected)
            connection = connections.enter_context(closing(http.client.HTTPConnection("127.0.0.1", bog.port,
                                                                                       timeout=timeout)))
            try:
                connection.connect()
            except OSError as exc:
                expect(False, expected, repr(exc))
            connections.callback(interrupt, connection.sock)
            clients.append(connection)

        futures = [pool.submit(read, connection, path) for connection, path in zip(clients, paths)]
        _, pending = wait(futures, timeout=max(0, round_deadline - time.monotonic()))
        expect(not pending and time.monotonic() <= round_deadline, expected, "round deadline expired")
        return [future.result() for future in futures]


def journey(args, bog: Bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure Bog VmHWM")
    bog.extra_args.extend(("-query-concurrency", "8"))
    with serving(bog, work_seconds=104, request_seconds=REQUEST_SECONDS, total_seconds=110) as (deadline, ready):
        with watch_peak(bog):
            checkpoint_deadline = ready + 55
            for first in range(0, ROW_COUNT, BATCH_SIZE):
                body = b"".join((json.dumps(row(index), separators=(",", ":")) + "\n").encode("ascii")
                                for index in range(first, first + BATCH_SIZE))
                if len(body) != BATCH_SIZE * RECORD_BYTES:
                    raise RuntimeError(f"incorrect ingest fixture size for batch starting at row {first}")
                timeout = time_left(checkpoint_deadline, REQUEST_SECONDS,
                                    "ingest to finish in time for the checkpoint within 55s of readiness")
                response(bog.request("POST", "/ingest", body, NDJSON, timeout=timeout),
                         f"POST /ingest for rows {first} through {first + BATCH_SIZE - 1}", 204)
            wait_checkpoint(bog, checkpoint_deadline)

            def open_walk():
                timeout = time_left(deadline, REQUEST_SECONDS, "journey work to finish within 104s of launch")
                return bog.query_response(timestamp(0), timestamp(2), page=1, limit=1, timeout=timeout)

            fill_slots(open_walk, row(0))
            paths = []
            intervals = []
            for reader in range(8):
                first = BATCH_SIZE * reader
                end = first + BATCH_SIZE
                paths.append("/query?" + urlencode({"start": timestamp(first), "end": timestamp(end),
                                                   "limit": BATCH_SIZE}, safe=":"))
                intervals.append([row(index) for index in range(first, end)])

            for number in range(1, 9):
                phase = f"ordinary query round {number}"
                results = parallel_queries(bog, paths, deadline, phase)
                for reader, (result, rows) in enumerate(zip(results, intervals)):
                    expect_rows(result, f"{phase} reader {reader}", rows)

            expect_full(open_walk(), "walk opening after the concurrent ordinary queries")


if __name__ == "__main__":
    run(journey, cleanup=False)
