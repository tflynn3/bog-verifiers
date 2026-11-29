"""Find rare markers in acknowledged WAL data before and after a crash."""

import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run
from checks import RARE, REQUEST_SECONDS, START, checkpoint, expect_query, ingest, serving, time_left, timestamp


END = "2025-01-01T00:00:12.288Z"
MISSING = "fault=UNSEEN/none"
MATCHES = (8192, 12000)
PEAK_LIMIT_KIB = 262144


def row(i):
    templates = (
        f"app WARN checkout req={i}",
        f"access 192.0.2.{1 + i % 254} GET /orders/{i} 502",
        f"kernel INFO dev=vd{i % 8} block={i} io_retry",
    )
    line = templates[i % 3]
    if i in MATCHES:
        line += f" {RARE}"
    j = 0
    while len(line) < 980:
        line += f" hop={j} peer=10.0.{(i + j) % 31}.{1 + (i + 7 * j) % 254} route=/svc/{(i + j) % 83}"
        j += 1
    return {"ts": timestamp(i), "line": line[:980]}


def check_peak(proc):
    path = Path(f"/proc/{proc.pid}/status")
    try:
        for line in path.read_text().splitlines():
            if line.startswith("VmHWM:"):
                amount, unit = line.split()[1:]
                if unit != "kB":
                    raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
                expect(int(amount) <= PEAK_LIMIT_KIB, f"Bog VmHWM <= {PEAK_LIMIT_KIB} KiB", f"{amount} KiB")
                return
    except FileNotFoundError:
        pass
    code = proc.poll()
    expect(code is None, "Bog to stay running while measuring VmHWM", f"exit {code}")
    raise RuntimeError(f"missing VmHWM in {path}")


@contextmanager
def watch_peak(proc):
    done = threading.Event()
    failures = []

    def monitor():
        try:
            while not done.is_set():
                check_peak(proc)
                done.wait(0.02)
        except Exception as exc:
            failures.append(exc)
            if isinstance(exc, JourneyFailed):
                proc.kill()  # Halt growth promptly. The serving context reaps the process.

    watcher = threading.Thread(target=monitor)
    watcher.start()
    try:
        yield
    finally:
        done.set()
        watcher.join()
        if failures:
            raise failures[0]
    check_peak(proc)


def search(bog, literal, rows, deadline, phase):
    expected = f"{phase} to finish before its deadline"
    timeout = min(REQUEST_SECONDS, time_left(deadline, expected))
    started = time.monotonic()
    result = bog.query_response(START, END, contains=literal, limit=10, timeout=timeout)
    elapsed = time.monotonic() - started
    expect_query(result, f"{phase} for {literal!r}", rows)
    time_left(deadline, expected)
    return elapsed


def journey(args, bog: Bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure Bog VmHWM")
    bog.extra_args.append("-query-work-budget=4194304")
    cases = {RARE: [row(i) for i in MATCHES], MISSING: []}
    with serving(args, bog, crash=True) as work_deadline, watch_peak(bog.proc):
        ingest(bog, row, 0, 12288, min(work_deadline, time.monotonic() + 30))
        checkpoint(bog, 0, work_deadline)

        timings = {literal: [] for literal in cases}
        query_deadline = min(work_deadline, time.monotonic() + 25)
        for number in range(1, 21):
            for literal, rows in cases.items():
                timings[literal].append(search(bog, literal, rows, query_deadline,
                                               f"query {number} of 20 in the 25s series"))
        for literal, samples in timings.items():
            nineteenth = sorted(samples)[18]
            expect(nineteenth <= 1, f"the 19th fastest of 20 queries for {literal!r} to take at most 1s",
                   f"{nineteenth:.6f}s")

    with serving(args, bog, restart=True) as work_deadline, watch_peak(bog.proc):
        checkpoint(bog, 0, work_deadline)
        for literal, rows in cases.items():
            search(bog, literal, rows, work_deadline, "query after crash and restart")


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
