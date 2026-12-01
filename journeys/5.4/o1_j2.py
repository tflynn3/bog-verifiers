"""Reject an incomplete count and compare filtered counts after restart."""

import sys
import threading
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run
from timeline_view import (T, Page, SharedTimeline, count_fields, count_path, count_table,
                           decode, elements, page_of, row, timestamps)

PROJECTS = ("api", "web")
PER_BUCKET = 4500
BATCH = 500


def fixture(project, i):
    bucket, offset = divmod(i, PER_BUCKET)
    ts = T + timedelta(seconds=60 * bucket, milliseconds=13 * offset)
    ip = f"2001:db8::{i + 1:x}"
    if i % 3 == 0:
        method = "POST" if i % 2 else "GET"
        code = 503 if bucket == (1 if project == "api" else 3) else 200
        line = (f'{ip} - - [02/Jan/2026:{ts:%H:%M:%S} +0000] '
                f'"{method} /v{i % 4}/items/{i}?trace={project}-{i} HTTP/1.1" {code} {200 + i % 8192}')
    elif i % 3 == 1:
        line = (f"Jan 2 {ts:%H:%M:%S} edge sshd[{i + 1}]: Failed password for u{i} "
                f"from {ip} port {20000 + i} ssh2")
    else:
        line = f"job={i} worker={i % 31} elapsed_ms={i % 277} peer={ip} retrying"
    return row(ts, line)


def ingest(site, start, end):
    for project in PROJECTS:
        for first in range(start, end, BATCH):
            site.ingest(project, (fixture(project, i) for i in range(first, first + BATCH)))


def check_peak(proc):
    status = Path(f"/proc/{proc.pid}/status")
    try:
        for line in status.read_text().splitlines():
            if line.startswith("VmHWM:"):
                _, amount, unit = line.split()
                if unit != "kB":
                    raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
                expect(int(amount) <= 256 * 1024, "Bog VmHWM at or below 256 MiB", f"{amount} KiB")
                return
    except FileNotFoundError:
        pass
    code = proc.poll()
    expect(code is None, "Bog to stay running while measuring VmHWM", f"process exited with status {code}")
    raise RuntimeError(f"missing VmHWM in {status}")


@contextmanager
def watch_peak(bog):
    done = threading.Event()
    failures = []

    def sample():
        try:
            while not done.is_set():
                check_peak(bog.proc)
                done.wait(0.02)
        except Exception as failure:
            failures.append(failure)
            # Stop growth even when the main thread is blocked in HTTP.
            try:
                bog.kill(timeout=5)
            except JourneyFailed as cleanup:
                if isinstance(failure, JourneyFailed):
                    failures[0] = JourneyFailed(f"{failure} (cleanup: {cleanup})")

    watcher = threading.Thread(target=sample)
    watcher.start()
    try:
        yield
    finally:
        done.set()
        watcher.join()
        if failures:
            raise failures[0]
        check_peak(bog.proc)


def journey(args, bog: Bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure Bog VmHWM")

    site = SharedTimeline(bog, seconds=100, exchange=5, projects=PROJECTS)
    fields = count_fields(240, **{"http_response.code": "503"})
    filtered = count_path(fields)
    split = 3 * PER_BUCKET
    with site.serving("-query-work-budget", "1"), watch_peak(bog):
        ingest(site, 0, split)
        response = site.request("GET", filtered, status=503)
        page = Page(decode(response))
        for table in elements(page, "table"):
            headings = [cell.text.strip().casefold() for cell in elements(page, "th")
                        if table in cell.ancestors()]
            expect(not timestamps(table) and not {"api", "web", "count", "counts", "bucket"} & set(headings),
                   "the HTTP 503 response to omit the count table", repr(table.text[:200]))

    with site.serving(), watch_peak(bog):
        ingest(site, split, 4 * PER_BUCKET)
        count_table(page_of(site.request("GET", filtered)), 4,
                    {"api": [0, 1500, 0, 0], "web": [0, 0, 0, 1500]})
        by_code = count_path(count_fields(240, group="http_response.code"))
        count_table(page_of(site.request("GET", by_code)), 4,
                    {"200": [3000, 1500, 3000, 1500], "503": [0, 1500, 0, 1500]})


if __name__ == "__main__":
    run(journey, cleanup=False)
