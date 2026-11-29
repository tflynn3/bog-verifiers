"""Search acknowledged raw logs after a full-disk restart."""

import errno
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, query_difference, run

TIMEOUT = 110
TMPFS_CAPACITY = 256 * 1024**2
BASE_TIME = datetime(2026, 1, 2, tzinfo=timezone.utc)
SEARCH = urlencode({"start": "2026-01-02T00:00:00Z", "end": "2026-01-02T00:10:00Z", "limit": 1000},
                   safe=":")
EVENT_OFFSETS = {3002: 2, 4002: 1}


def time_left(deadline, limit):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, f"journey to finish within {TIMEOUT}s including cleanup", "deadline expired")
    return min(remaining, limit)


def tmpfs_root(deadline):
    root = Path(os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm").resolve()
    kind = subprocess.run(["stat", "-f", "-c", "%T", str(root)], check=True, capture_output=True,
                          timeout=time_left(deadline, 3))
    stats = os.statvfs(root)
    if (kind.stdout.strip() != b"tmpfs" or not 0 < stats.f_blocks * stats.f_frsize <= TMPFS_CAPACITY
            or not os.access(root, os.W_OK | os.X_OK)):
        raise RuntimeError(f"ENOSPC fixture requires a writable tmpfs of at most 256 MiB at {root}")
    return root


def fill_disk(filler, deadline):
    with filler.open("xb", buffering=0) as stream:
        stats = os.statvfs(filler.parent)
        size = stats.f_bavail * stats.f_frsize
        if size <= 0:
            raise RuntimeError("ENOSPC fixture had no available blocks before preallocation")
        subprocess.run(["fallocate", "-l", str(size), str(filler)], check=True, capture_output=True,
                       timeout=time_left(deadline, 10))
        if os.statvfs(filler.parent).f_bavail != 0:
            raise RuntimeError("ENOSPC fixture still has available blocks after preallocation")
        stream.seek(size)
        try:
            stream.write(b"x")
        except OSError as exc:
            if exc.errno == errno.ENOSPC:
                return
            raise
    raise RuntimeError("ENOSPC fixture accepted a write beyond the preallocated filler")


def row(i):
    ts = BASE_TIME + timedelta(seconds=i)
    clock = ts.strftime("%H:%M:%S")
    ip = f"192.0.2.{1 + i % 254}"
    kind = i % 3
    if kind == 0:
        line = f"api req={i} path=/orders/{i} retry={i % 5}"
    elif kind == 1:
        line = f'{ip} - - [02/Jan/2026:{clock} +0000] "GET /orders/{i} HTTP/1.1" 200 {i}'
    else:
        line = f"Jan 2 {clock} node sshd[{1000 + i}]: Failed password for user{i} from {ip} port 2222 ssh2"
    return {"ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"), "line": line}


def ndjson(rows):
    return b"".join(json.dumps(record, separators=(",", ":")).encode().ljust(255, b" ") + b"\n"
                    for record in rows)


def request(bog, deadline, method, path, status, phase, *, payload=None, error=None):
    headers = {"Content-Type": "application/x-ndjson"} if payload is not None else None
    actual, _, body = bog.request(method, path, body=payload, headers=headers, timeout=time_left(deadline, 3))
    expected = f"{method} {path} {phase} to return HTTP {status}"
    if error is not None:
        expected += f" with body {error!r}"
    expect(actual == status and (error is None or body == error), expected,
           f"HTTP {actual} with body {body[:100]!r}")
    return body


def match_rows(body, rows, search, *, events=False):
    try:
        records = [json.loads(line.decode("utf-8")) for line in body.splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{search} to return UTF-8 NDJSON records", repr(exc))
    expect(len(records) == len(rows), f"{search} to return exactly {len(rows)} rows", f"{len(records)} rows")
    for index, (wanted, actual) in enumerate(zip(rows, records), 1):
        if events and isinstance(actual, dict):
            actual = {key: actual.get(key) for key in wanted}
        if actual != wanted:
            expect(False, f"{search} row {index} to match the original timestamp and line",
                   query_difference(wanted, actual))


def event_path(class_uid):
    return f"/events?{SEARCH}&class_uid={class_uid}"


def stop(bog, deadline, sig, seconds, wanted):
    code = bog.stop(sig, timeout=time_left(deadline, seconds))
    observed = f"exit {code}" if code is not None else f"already exited with status {bog.proc.returncode}"
    expect(code == wanted, f"Bog to exit with status {wanted} and be reaped within {seconds}s of {sig.name}",
           observed)


def journey(args, bog: Bog):
    # Leave time to kill a surviving server and remove the tmpfs fixture on failure.
    active = args.deadline - 5
    rows = [row(i) for i in range(385)]
    seed = rows[:384]
    retry = ndjson(rows[384:])

    with tempfile.TemporaryDirectory(prefix="bog-j11-", dir=tmpfs_root(active)) as work:
        bog.data_dir = Path(work) / "data"
        filler = Path(work) / "filler"
        try:
            bog.start(timeout=time_left(active, 12), request_timeout=3)
            request(bog, active, "POST", "/ingest", 204, "for the seed batch", payload=ndjson(seed))
            saved = {}
            for class_uid, offset in EVENT_OFFSETS.items():
                body = request(bog, active, "GET", event_path(class_uid), 200, "before SIGKILL")
                match_rows(body, seed[offset::3], f"GET /events for class_uid={class_uid} before SIGKILL",
                           events=True)
                saved[class_uid] = body
            stop(bog, active, signal.SIGKILL, 2, -signal.SIGKILL)

            fill_disk(filler, active)
            bog.start(timeout=time_left(active, 12), request_timeout=3)
            phase = "after the full-disk restart"
            for class_uid in EVENT_OFFSETS:
                request(bog, active, "GET", event_path(class_uid), 503, phase,
                        error=b"event index unavailable\n")
            request(bog, active, "POST", "/ingest", 503, phase, payload=retry, error=b"disk full\n")
            body = request(bog, active, "GET", f"/query?{SEARCH}", 200, phase)
            match_rows(body, seed, f"GET /query {phase}")
            stop(bog, active, signal.SIGTERM, 4, 0)

            filler.unlink()
            bog.start(timeout=time_left(active, 12), request_timeout=3)
            phase = "after freeing disk space and restarting"
            for class_uid, original in saved.items():
                body = request(bog, active, "GET", event_path(class_uid), 200, phase)
                if body != original:
                    offset = next((i for i, (a, b) in enumerate(zip(body, original)) if a != b),
                                  min(len(body), len(original)))
                    expect(False, f"GET /events for class_uid={class_uid} {phase} to reproduce the saved body",
                           f"first difference at byte offset {offset} ({len(body)} bytes, saved {len(original)})")
            request(bog, active, "POST", "/ingest", 204, phase, payload=retry)
            body = request(bog, active, "GET", f"/query?{SEARCH}", 200, phase)
            match_rows(body, rows, f"GET /query {phase}")
            stop(bog, active, signal.SIGTERM, 4, 0)
        finally:
            bog.kill(timeout=2)


if __name__ == "__main__":
    run(journey, timeout=TIMEOUT, cleanup=False)
