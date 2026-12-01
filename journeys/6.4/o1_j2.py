"""Learn from v6.3 checkpoint and WAL history plus new rows under a memory ceiling."""

import hashlib
import json
import os
import signal
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from patterns import (JOURNEYS, bounds, checked, exact_rows, exchange, ingest, matching_fields,
                      only_row, originals, query, records, row, serving, start, timestamp, timestamp_key,
                      wait_for, work_deadline)
from patterns_page import check_filtered_page, check_link
from lib import Bog, expect, run

BASELINE = JOURNEYS.parent / "bog-v6.3.0"
ROW_COUNT = 65536
PEAK_KIB = 192 * 1024
ROUTE = "/patterns/rows"
DISPATCH = {0: 2, 3: 10, 65538: 2, 65541: 10}


def fixture(i):
    h0, h1, h2, h3 = (hashlib.sha256(f"{i}/{n}".encode("ascii")).hexdigest() for n in range(4))
    if i % 3 == 0:
        line = f"dispatch job={h0} attempt={2 + 8 * (i % 2)} trace={h1} payload=/var/spool/{h2} checksum={h3}"
    elif i % 3 == 1:
        peer = f"10.1.{i // 256 % 256}.{i % 256}"
        line = f"{peer} GET /v1/artifacts/{h0}?trace={h1} status=206 etag={h2} agent=worker/{h3}"
    else:
        line = f"storage device=/dev/disk/by-id/{h0} sector={i} request={h1} checksum={h2} peer={h3}"
    return row(i, line)


def checkpoint_rows(bog, deadline):
    _, _, body = checked(bog, deadline, "GET", "/checkpointz")
    try:
        count = json.loads(body.decode("utf-8"))["rows"]
    except (ValueError, KeyError, TypeError, RecursionError) as exc:
        expect(False, "GET /checkpointz to report a JSON rows count", repr(exc))
    expect(type(count) is int and count >= 0, "GET /checkpointz to report a nonnegative integer rows count",
           repr(count)[:120])
    return count


def seed(args, bog):
    if not BASELINE.is_file() or not os.access(BASELINE, os.X_OK):
        raise FileNotFoundError(f"missing bundled executable: {BASELINE}")
    baseline = Bog(BASELINE, args.workdir)
    baseline.port = bog.port
    baseline.data_dir = bog.data_dir
    baseline.log_path = Path(args.workdir) / "v6.3.0.log"
    deadline = work_deadline(args)
    try:
        start(baseline, deadline)
        ingest_deadline = min(deadline, time.monotonic() + 30)
        for i in range(0, ROW_COUNT, 1000):
            ingest(baseline, ingest_deadline, (fixture(j) for j in range(i, min(i + 1000, ROW_COUNT))))

        checkpoint_deadline = min(deadline, time.monotonic() + 15)

        def sample():
            count = checkpoint_rows(baseline, checkpoint_deadline)
            return count >= 6, f"rows={count}"

        wait_for(checkpoint_deadline, "v6.3.0 /checkpointz to report rows>=6 within 15s", sample)
        code = baseline.kill(timeout=2)
        expect(code == -signal.SIGKILL, "v6.3.0 to be killed and reaped within 2s of SIGKILL",
               f"exit {baseline.proc.returncode}")
    finally:
        baseline.kill(timeout=2)


def check_peak(proc):
    try:
        stat = Path(f"/proc/{proc.pid}/status").read_text()
    except FileNotFoundError:
        return False
    for line in stat.splitlines():
        if line.startswith("VmHWM:"):
            _, amount, unit = line.split()
            if unit != "kB":
                raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
            expect(int(amount) <= PEAK_KIB, "candidate VmHWM at or below 192 MiB", f"{amount} KiB")
            return True
    return False


@contextmanager
def watch_peak(bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure candidate VmHWM")
    done = threading.Event()
    failures = []

    def sample():
        while not done.is_set():
            proc = bog.proc
            if proc is not None:
                try:
                    check_peak(proc)
                except Exception as exc:
                    failures.append(exc)
                    # Interrupt ongoing HTTP or final shutdown on a budget breach.
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass
                    return
            done.wait(0.02)

    thread = threading.Thread(target=sample)
    thread.start()
    try:
        yield
    finally:
        done.set()
        thread.join()
        if failures:
            raise failures[0]


def dispatch_fields(bog, deadline):
    windows = [(query(ROUTE, **bounds(first, end), limit=1000), originals(map(fixture, range(first, end))))
               for first, end in ((0, 6), (65538, 65542))]
    expected = {timestamp_key(timestamp(i)): attempt for i, attempt in DISPATCH.items()}
    found = []

    def sample():
        learned = {}
        for path, original in windows:
            status, _, body = exchange(bog, deadline, "GET", path)
            if status != 200:
                return False, f"GET {path} returned HTTP {status}, body {body[:120]!r}"
            rows = records(body, "GET " + path, learned=True)
            exact_rows(rows, original, "GET " + path)
            learned.update(rows)

        missing = expected.keys() - learned.keys()
        if missing:
            return False, f"{len(missing)} of 4 dispatch rows missing"
        patterns = {learned[key]["pattern"] for key in expected}
        if len(patterns) != 1:
            return False, f"dispatch rows span {len(patterns)} pattern IDs"
        fields = set.intersection(*(matching_fields(learned[key], "integer", attempt)
                                    for key, attempt in expected.items()))
        if not fields:
            return False, "no common integer field gives 2, 10, 2, 10"
        found.extend((patterns.pop(), min(fields, key=str)))
        return True, "matching dispatch rows and integer field"

    wait_for(deadline, "both pattern windows to return all four exact dispatch rows with a common pattern "
             "and integer field of values 2, 10, 2, 10 within 20s", sample)
    return found


def journey(args, bog: Bog):
    seed(args, bog)
    deadline = work_deadline(args)
    with watch_peak(bog), serving(args, bog, reuse=True):
        ingest(bog, deadline, map(fixture, range(ROW_COUNT, ROW_COUNT + 6)))
        count = checkpoint_rows(bog, deadline)
        expect(count <= ROW_COUNT, "candidate /checkpointz to report rows<=65536 after the new ingest",
               f"rows={count}")
        pattern, field = dispatch_fields(bog, min(deadline, time.monotonic() + 20))
        filters = {**bounds(65538, 65542), "pattern": pattern, "field": field, "op": "gte", "value": 10}
        wanted = fixture(65541)
        _, _, body = checked(bog, deadline, "GET", query(ROUTE, **filters, limit=1000))
        only_row(body, wanted, "GET /patterns/rows with gte=10", learned=True)
        check_link(bog, checked(bog, deadline, "GET", "/"))
        page = checked(bog, deadline, "GET", query("/patterns", **filters))
        check_filtered_page(bog, page, field, wanted["line"])
        expect(check_peak(bog.proc), "candidate to expose VmHWM in /proc/PID/status", "no VmHWM sample")


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
