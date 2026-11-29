"""Find rare matches and rule out missing literals under a reduced work budget."""

import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run
from checks import REQUEST_SECONDS, expect_query, ingest, serving, time_left, timestamp, wait_checkpoint


RARE = "fault=ECONNRESET/svc"
MISSING = "fault=EPROTO/missing"
MATCHES = (15000, 16000)
BATCH_SIZE = 512
PEAK_LIMIT_KIB = 262144


def row(i):
    templates = (
        f"app WARN checkout req={i} elapsed_ms={i % 503}",
        f"access 192.0.2.{1 + i % 254} GET /orders/{i % 997} 502",
        f"kernel INFO dev=vd{i % 8} block={i} io_retry",
    )
    line = templates[i % 3]
    if i in MATCHES:
        line += f" {RARE}"
    j = 0
    while len(line) < 980:
        line += (f" hop={j} peer=10.0.{(i + j) % 31}.{1 + (i + 7 * j) % 254}"
                 f" route=/svc/{(i + j) % 83} retries={(i + j) % 3}")
        j += 1
    return {"ts": timestamp(i * 200), "line": line[:980]}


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
                proc.kill()  # Stop growth promptly. The serving context reaps the process.

    watcher = threading.Thread(target=monitor)
    watcher.start()
    try:
        yield
        check_peak(proc)
    finally:
        done.set()
        watcher.join()
        if failures:
            raise failures[0]


def journey(args, bog: Bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure Bog VmHWM")
    bog.extra_args.append("-query-work-budget=4194304")
    with serving(args, bog) as work_deadline, watch_peak(bog.proc):
        ingest_deadline = min(work_deadline, time.monotonic() + 25)
        for batch in range(40):
            first = batch * BATCH_SIZE
            ingest(bog, (row(i) for i in range(first, first + BATCH_SIZE)), ingest_deadline,
                   f"POST /ingest batch {batch + 1} of 40 within the 25s ingest phase", record_bytes=1024)
        wait_checkpoint(bog, 16384, work_deadline)

        cases = {RARE: [row(i) for i in MATCHES], MISSING: []}
        timings = {literal: [] for literal in cases}
        series_expected = "all 40 ordinary queries to finish within 50s"
        query_deadline = min(work_deadline, time.monotonic() + 50)
        for number in range(1, 21):
            for literal, rows in cases.items():
                timeout = min(REQUEST_SECONDS, time_left(query_deadline, series_expected))
                started = time.monotonic()
                result = bog.query_response(timestamp(0), timestamp(3276800), contains=literal,
                                            limit=10, timeout=timeout)
                timings[literal].append(time.monotonic() - started)
                expect_query(result, f"ordinary query {number} for {literal!r}", rows)
                time_left(query_deadline, series_expected)

        for literal, samples in timings.items():
            nineteenth = sorted(samples)[18]
            expect(nineteenth <= 1, f"the 19th fastest of 20 queries for {literal!r} to take at most 1s",
                   f"{nineteenth:.6f}s")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
