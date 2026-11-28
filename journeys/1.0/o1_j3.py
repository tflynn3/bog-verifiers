"""Expose full-disk write refusal and recovery in the UI and HTTP API."""

import os
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import (AVAILABLE, HEALTH, MEMORY_BYTES, WRITE, StatusBrowser, byte_count, deadline,
                    match_rows, remaining, serving, status_fields, wait_status)

START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:00:04Z"
DISK_FULL = "Disk full. Free space to resume writes."


def tmpfs(args):
    root = Path(os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm").resolve()
    kind = subprocess.run(["stat", "-f", "-c", "%T", str(root)], check=True, capture_output=True,
                          text=True, timeout=remaining(deadline(args, 3), "tmpfs inspection to finish"))
    stats = os.statvfs(root)
    if kind.stdout.strip() != "tmpfs" or not 0 < stats.f_blocks * stats.f_frsize <= MEMORY_BYTES:
        raise RuntimeError(f"ENOSPC fixture requires a tmpfs of at most 256 MiB at {root}")
    return root


def fill(args, filler):
    until = deadline(args, 10)
    expected = "fallocate to consume all available tmpfs bytes within 10s"
    stats = os.statvfs(filler.parent)
    size = stats.f_bavail * stats.f_frsize
    if size <= 0:
        raise RuntimeError("ENOSPC fixture already has no available blocks")
    try:
        result = subprocess.run(["fallocate", "-l", str(size), str(filler)], capture_output=True,
                                timeout=remaining(until, expected))
    except subprocess.TimeoutExpired:
        expect(False, expected, "fallocate timed out")
    if result.returncode:
        raise RuntimeError(f"fallocate exited {result.returncode}: {result.stderr[:160]!r}")
    remaining(until, expected)


def row(second, line):
    return {"ts": f"2026-01-02T00:00:{second:02d}Z", "line": line}


def ingest(args, bog, record, wanted):
    expected = f"POST /ingest for {record['line']!r} to return HTTP {wanted}"
    status, _, body = bog.ingest_response([record], timeout=remaining(deadline(args, 3), expected))
    expect(status == wanted, expected, f"HTTP {status} with body {body[:80]!r}")
    return body


def query(args, bog, rows):
    expected = "GET /query for the four-second range to return HTTP 200"
    status, _, body = bog.query_response(START, END, timeout=remaining(deadline(args, 3), expected))
    expect(status == 200, expected, f"HTTP {status} with body {body[:80]!r}")
    seen = match_rows(body, 0, len(rows), lambda i: (rows[i]["ts"], rows[i]["line"]))
    expect(seen == len(rows), f"GET /query to return exactly {len(rows)} rows", f"{seen} rows")


def write_status(fields, wanted):
    expect(fields.get(WRITE) == wanted, f"{WRITE} to read {wanted!r}", repr(fields.get(WRITE)))


def full(fields):
    expect(byte_count(fields.get(AVAILABLE)) == 0, f"{AVAILABLE} to read 0", repr(fields.get(AVAILABLE)))
    expect(fields.get(HEALTH) == "Online", f"{HEALTH} to read 'Online'", repr(fields.get(HEALTH)))
    write_status(fields, DISK_FULL)


def ready(fields):
    expect((byte_count(fields.get(AVAILABLE)) or 0) > 0, f"{AVAILABLE} to be positive", repr(fields.get(AVAILABLE)))
    write_status(fields, "Ready")


def journey(args, bog: Bog):
    seed, refused, resumed = row(1, "seed"), row(2, "refused"), row(3, "resumed")
    with tempfile.TemporaryDirectory(prefix="bog-j10-", dir=tmpfs(args)) as work:
        bog.data_dir = Path(work) / "data"
        filler = Path(work) / "filler"
        with serving(args, bog):
            ingest(args, bog, seed, 204)
            with StatusBrowser(args, bog, deadline(args, 8)) as browser:
                write_status(status_fields(browser.load(deadline(args, 3))), "Ready")
                try:
                    fill(args, filler)
                    wait_status(browser, deadline(args, 8),
                                "Database status to show zero available bytes, Online, and the disk-full message within 8s",
                                full)
                    body = ingest(args, bog, refused, 503)
                    expect(body == b"disk full\n", "the refusal body to equal 'disk full\\n'", repr(body[:80]))
                    status, _, _ = bog.request("GET", "/healthz", timeout=remaining(
                        deadline(args, 3), "GET /healthz to complete within 3s while disk is full"))
                    expect(status == 200, "GET /healthz to return HTTP 200 while disk is full", f"HTTP {status}")
                    query(args, bog, [seed])
                finally:
                    filler.unlink(missing_ok=True)

                ingest(args, bog, resumed, 204)
                wait_status(browser, deadline(args, 8),
                            "Database status to show positive available bytes and Ready within 8s", ready)
                query(args, bog, [seed, resumed])


if __name__ == "__main__":
    run(journey, timeout=65, cleanup=False)
