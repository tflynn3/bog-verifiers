"""Scrape capacity gauges through disk exhaustion and recovery."""

import errno
import os
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import encode_rows, expect_allow, expect_rows, ingest, request, row, search, serving, time_left
from metrics import gauge, scrape

MEMORY_BUDGET = 268435456
RSS_LIMIT = 262144
ROWS = [
    row(1, "api[41] order=7 saved"),
    row(2, "api[41] order=8 saved"),
]


def tmpfs_root(deadline):
    root = Path(os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm").resolve()
    kind = subprocess.run(["stat", "-f", "-c", "%T", "--", str(root)], check=True,
                          capture_output=True, timeout=time_left(deadline, 3)).stdout.strip()
    stats = os.statvfs(root)
    if kind != b"tmpfs" or not 0 < stats.f_blocks * stats.f_frsize <= 128 * 1024**2:
        raise RuntimeError(f"ENOSPC fixture requires tmpfs of at most 128 MiB at {root}")
    return root


def fill_disk(filler, deadline):
    deadline = min(deadline, time.monotonic() + 20)
    chunk = bytes(1024**2)
    with filler.open("xb", buffering=0) as stream:
        while time.monotonic() < deadline:
            try:
                stream.write(chunk)
            except OSError as exc:
                if exc.errno != errno.ENOSPC:
                    raise
                if time.monotonic() <= deadline and os.statvfs(filler.parent).f_bavail == 0:
                    return
                break
    raise RuntimeError("filler did not reach ENOSPC with zero available blocks within 20s")


def check_rss(proc):
    status = Path(f"/proc/{proc.pid}/status")
    try:
        readings = status.read_text().splitlines()
    except FileNotFoundError:
        readings = []
    rss = next((line.split()[1:] for line in readings if line.startswith("VmRSS:")), [])
    expected = f"Bog /proc/{proc.pid}/status VmRSS to be at most {RSS_LIMIT} kB"
    expect(len(rss) == 2 and rss[1] == "kB" and rss[0].isdigit() and int(rss[0]) <= RSS_LIMIT,
           expected, " ".join(rss) or "missing VmRSS")


@contextmanager
def monitor_rss(bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure VmRSS")
    check_rss(bog.proc)
    done = threading.Event()
    failures = []

    def monitor():
        try:
            while not done.wait(0.02):
                check_rss(bog.proc)
        except Exception as failure:
            failures.append(failure)
            try:
                bog.kill(timeout=2)
            except Exception as cleanup:
                failures.append(cleanup)

    watcher = threading.Thread(target=monitor)
    watcher.start()
    try:
        yield
        check_rss(bog.proc)
    finally:
        done.set()
        watcher.join()
        if len(failures) == 2:
            expect(False, "Bog to stay within the VmRSS limit and be reaped after SIGKILL",
                   f"{failures[0]} (cleanup failed: {failures[1]!r})")
        if failures:
            raise failures[0]


def check_disk(metrics, phase, full):
    ready, disk_full = (0, 1) if full else (1, 0)
    gauge(metrics, "bog_write_ready", lambda value: value == ready, f"to be {ready}", phase)
    gauge(metrics, "bog_write_disk_full", lambda value: value == disk_full, f"to be {disk_full}", phase)
    gauge(metrics, "bog_filesystem_available_bytes", lambda value: value == 0 if full else value > 0,
          "to be zero" if full else "to be positive", phase)


def journey(args, bog: Bog):
    root = tmpfs_root(args.deadline - 7)
    with tempfile.TemporaryDirectory(prefix="bog-1.23-", dir=root) as work:
        bog.data_dir = Path(work) / "data"
        filler = Path(work) / "filler"
        with serving(args, bog, probe_path="/ready") as deadline, monitor_rss(bog):
            phase = "on an empty database"
            metrics = scrape(bog, deadline, phase=phase)
            check_disk(metrics, phase, False)
            gauge(metrics, "bog_memory_budget_bytes", lambda value: value == MEMORY_BUDGET,
                  f"to be {MEMORY_BUDGET}", phase)
            gauge(metrics, "bog_process_resident_memory_bytes", lambda value: 0 < value <= MEMORY_BUDGET,
                  f"to be positive and at most {MEMORY_BUDGET}", phase)
            check_rss(bog.proc)
            headers, _ = request(bog, deadline, "POST", "/metrics", 405)
            expect_allow(headers, "POST /metrics", {"GET"})

            first, second = (encode_rows([record]) for record in ROWS)
            ingest(bog, deadline, first, 61)
            try:
                fill_disk(filler, deadline)
                ingest(bog, deadline, second, 61, 503, error=b"disk full\n", phase="on full tmpfs")
                phase = "on full tmpfs"
                check_disk(scrape(bog, deadline, phase=phase), phase, True)
            finally:
                filler.unlink(missing_ok=True)

            ingest(bog, deadline, second, 61, phase="after freeing space")
            phase = "after freeing space"
            check_disk(scrape(bog, deadline, phase=phase), phase, False)
            path = search("query")
            _, body = request(bog, deadline, "GET", path, 200)
            expect_rows(path, body, ROWS)


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
