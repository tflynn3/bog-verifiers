"""Show event index recovery on a full disk and restore readiness in place."""

import errno
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, free_port, query_difference, run

TIMEOUT = 90
SEED_COUNT = 1500
BASE_TIME = datetime(2026, 1, 2, tzinfo=timezone.utc)
RECOVERING = {"ready": False, "reason": "event_index_recovering"}
NOTICE = b"Event index recovering. Raw search is available."
NDJSON = {"Content-Type": "application/x-ndjson"}


def instant(i):
    return BASE_TIME + timedelta(seconds=i)


def timestamp(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def row(i):
    dt = instant(i)
    clock = dt.strftime("%H:%M:%S")
    ip = f"192.0.2.{1 + i % 200}"
    if i % 3 == 0:
        line = f"billing req={i} op=charge latency={i % 97}ms"
    elif i % 3 == 1:
        code = 200 if i % 2 == 0 else 404
        line = f'{ip} - - [02/Jan/2026:{clock} +0000] "GET /orders/{i} HTTP/1.1" {code} 123'
    else:
        line = f"Jan 2 {clock} host sshd[{1000 + i}]: Failed password for user{i % 11} from {ip} port 4242 ssh2"
    return {"ts": timestamp(dt), "line": line}


def ndjson(rows):
    return b"".join(json.dumps(record, separators=(",", ":")).encode().ljust(191, b" ") + b"\n"
                    for record in rows)


def time_left(deadline, cap):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, f"journey to finish within {TIMEOUT}s including cleanup", "deadline expired")
    return min(remaining, cap)


def tmpfs_root(deadline):
    root = Path(os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm").resolve()
    kind = subprocess.run(["stat", "-f", "-c", "%T", str(root)], check=True, capture_output=True,
                          timeout=time_left(deadline, 3)).stdout.strip()
    stats = os.statvfs(root)
    if (kind != b"tmpfs" or not 0 < stats.f_blocks * stats.f_frsize <= 256 * 1024**2
            or not os.access(root, os.W_OK | os.X_OK)):
        raise RuntimeError(f"ENOSPC fixture requires a writable tmpfs of at most 256 MiB at {root}")
    return root


def fill_disk(filler, deadline):
    with filler.open("xb", buffering=0) as stream:
        stats = os.statvfs(filler.parent)
        block_size = stats.f_frsize
        size = stats.f_bavail * block_size
        if size <= 2 * block_size:
            raise RuntimeError("ENOSPC fixture needs more than two free blocks before allocation")
        subprocess.run(["fallocate", "-l", str(size), str(filler)], check=True, capture_output=True,
                       timeout=time_left(deadline, 10))
        if os.statvfs(filler.parent).f_bavail != 0:
            raise RuntimeError("ENOSPC fixture still has available blocks after allocation")
        stream.seek(size)
        try:
            stream.write(b"x")
        except OSError as exc:
            if exc.errno == errno.ENOSPC:
                return size, block_size
            raise
    raise RuntimeError("ENOSPC fixture accepted a write beyond the filler")


def stop(bog, deadline):
    code = bog.stop(timeout=time_left(deadline, 4))
    observed = f"exit {code}" if code is not None else f"already exited with status {bog.proc.returncode}"
    expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM", observed)


def expect_status(status, body, wanted, phase):
    expect(status == wanted, f"{phase} to return HTTP {wanted}", f"HTTP {status} with body {body[:100]!r}")


def request(bog, deadline, method, path, wanted, phase, *, payload=None):
    status, _, body = bog.request(method, path, body=payload, headers=NDJSON if payload is not None else None,
                                  timeout=time_left(deadline, 2))
    expect_status(status, body, wanted, f"{method} {path.partition('?')[0]} {phase}")
    return body


def check_report(bog, deadline, path, wanted_status, fields, phase, *, within=None):
    expected = f"GET {path} {phase} to return HTTP {wanted_status} with {fields}"
    if within is not None:
        deadline = min(deadline, time.monotonic() + within)
        expected += f" within {within}s"
    observed = "no response"
    while (remaining := deadline - time.monotonic()) > 0:
        status, _, body = bog.request("GET", path, timeout=min(2, remaining))
        try:
            report = json.loads(body.decode("utf-8"))
        except (ValueError, RecursionError):
            report = None
        actual = {key: report.get(key) for key in fields} if isinstance(report, dict) else {}
        if (status == wanted_status
                and all(type(actual.get(key)) is type(value) and actual[key] == value for key, value in fields.items())
                and time.monotonic() <= deadline):
            return
        observed = f"HTTP {status} with body {body[:150]!r}"
        if within is None:
            break
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    expect(False, expected, observed)


def decode_rows(body, phase):
    try:
        return [json.loads(line.decode("utf-8")) for line in body.splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{phase} to return UTF-8 NDJSON records", repr(exc))


def match_rows(records, rows, phase, *, offset=0, events=False):
    expect(len(records) == len(rows), f"{phase} to return {len(rows)} rows", f"{len(records)} rows")
    for index, (actual, wanted) in enumerate(zip(records, rows), offset + 1):
        if isinstance(actual, dict):
            if events:
                actual = {key: actual.get(key) for key in wanted}
            ts = actual.get("ts")
            if (ts != wanted["ts"] and isinstance(ts, str)
                    and re.fullmatch(re.escape(wanted["ts"][:-1]) + r"(?:\.0{1,9})?(?:Z|\+00:00)", ts)):
                actual = dict(actual, ts=wanted["ts"])
        if actual != wanted:
            expect(False, f"{phase} row {index} to match the original timestamp and line",
                   query_difference(wanted, actual))


def walk_raw(bog, deadline, start, end, rows):
    phase = "GET /query during event index recovery"
    cursor = None
    offset = 0
    while True:
        status, headers, body = bog.query_response(start, end, limit=750, page=1 if cursor is None else None,
                                                   cursor=cursor, timeout=time_left(deadline, 2))
        expect_status(status, body, 200, phase)
        records = decode_rows(body, phase)
        expect(len(records) <= 750, f"{phase} to honor limit=750", f"{len(records)} rows on one page")
        next_offset = offset + len(records)
        match_rows(records, rows[offset:next_offset], phase, offset=offset)
        offset = next_offset
        cursor = next((value for name, value in headers.items() if name.lower() == "bog-next-cursor"), None)
        if offset == len(rows):
            expect(cursor is None, f"{phase} to omit Bog-Next-Cursor after {len(rows)} rows", "a cursor header")
            return
        expect(bool(cursor), f"{phase} to give a continuation cursor before all {len(rows)} rows",
               f"no usable cursor after {offset} rows")


def journey(args, bog: Bog):
    # Reserve time for the SIGKILL fallback and temporary directory cleanup.
    active = args.deadline - 3
    seed = [row(i) for i in range(SEED_COUNT)]
    tail = row(SEED_COUNT)
    seed_body, tail_body = ndjson(seed), ndjson([tail])
    if (len(seed_body), len(tail_body)) != (288000, 192):
        raise RuntimeError("ingest fixture byte counts differ from the release criteria")
    start, end = seed[0]["ts"], timestamp(instant(SEED_COUNT + 1))
    events = "/events?" + urlencode({"start": start, "end": end, "class_uid": 4002}, safe=":")
    tail_query = "/query?" + urlencode({"start": tail["ts"], "end": end}, safe=":")

    with tempfile.TemporaryDirectory(prefix="bog-j14-", dir=tmpfs_root(active)) as work:
        bog.data_dir = Path(work) / "data"
        filler = Path(work) / "filler"
        try:
            bog.start(timeout=time_left(active, 12), request_timeout=2)
            request(bog, active, "POST", "/ingest", 204, "for the seed batch", payload=seed_body)
            stop(bog, active)

            size, block_size = fill_disk(filler, active)
            bog.port = free_port()
            bog.start(timeout=time_left(active, 12), request_timeout=2)
            phase = "after the full-disk restart"
            check_report(bog, active, "/ready", 503, RECOVERING, phase)
            check_report(bog, active, "/statusz", 200, {
                "health": "online", "write_status": "disk_full", "event_search_status": "recovering",
            }, phase)
            page = request(bog, active, "GET", "/", 200, phase)
            expect(NOTICE in page, f"GET / {phase} to show {NOTICE.decode()!r}", "the message was absent")
            walk_raw(bog, active, start, end, seed)
            request(bog, active, "GET", events, 503, phase)
            request(bog, active, "POST", "/ingest", 503, phase, payload=tail_body)

            os.truncate(filler, size - 2 * block_size)
            phase = "after freeing two blocks"
            check_report(bog, active, "/statusz", 200, {
                "filesystem_available_bytes": 2 * block_size, "write_status": "not_ready",
                "event_search_status": "recovering",
            }, phase, within=5)
            check_report(bog, active, "/ready", 503, RECOVERING, phase)

            filler.unlink()
            phase = "after removing the filler"
            check_report(bog, active, "/ready", 200, {"ready": True, "reason": "ready"}, phase, within=10)
            check_report(bog, active, "/statusz", 200, {
                "write_status": "ready", "event_search_status": "ready",
            }, phase)
            body = request(bog, active, "GET", events, 200, phase)
            match_rows(decode_rows(body, "GET /events"), seed[1::3], "GET /events after recovery", events=True)
            request(bog, active, "POST", "/ingest", 204, phase, payload=tail_body)
            body = request(bog, active, "GET", tail_query, 200, "after resumed ingest")
            match_rows(decode_rows(body, "GET /query"), [tail], "GET /query after resumed ingest")
            stop(bog, active)
        finally:
            bog.kill(timeout=2)


if __name__ == "__main__":
    run(journey, timeout=TIMEOUT, cleanup=False)
