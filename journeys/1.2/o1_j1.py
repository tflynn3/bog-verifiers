"""Search raw logs on a full disk and resume event search and durable ingest in place."""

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
BASE_TIME = datetime(2026, 1, 2, tzinfo=timezone.utc)
SEARCH = urlencode({"start": "2026-01-02T00:00:00Z", "end": "2026-01-02T01:00:00Z", "limit": 1000},
                   safe=":")
EVENT_OFFSETS = {3002: 1, 4002: 0}


def time_left(deadline, cap):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, f"journey to finish within {TIMEOUT}s including cleanup", "deadline expired")
    return min(remaining, cap)


def filesystem(path, deadline):
    result = subprocess.run(["stat", "-f", "-c", "%T %a %S %b", str(path)], check=True, capture_output=True,
                            text=True, timeout=time_left(deadline, 3))
    kind, available, block_size, total = result.stdout.split()
    return kind, int(available), int(block_size), int(total)


def tmpfs_root(deadline):
    root = Path(os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm").resolve()
    kind, _, block_size, total = filesystem(root, deadline)
    # Keep the filler within the verifier's tmpfs fixture budget.
    if kind != "tmpfs" or not 0 < total * block_size <= 256 * 1024**2 or not os.access(root, os.W_OK | os.X_OK):
        raise RuntimeError(f"ENOSPC fixture requires a writable tmpfs of at most 256 MiB at {root}")
    return root


def fill_disk(filler, deadline):
    _, available, block_size, _ = filesystem(filler.parent, deadline)
    if available <= 1:
        raise RuntimeError(f"ENOSPC fixture had only {available} available blocks before preallocation")
    size = (available - 1) * block_size
    subprocess.run(["fallocate", "-l", str(size), str(filler)], check=True, capture_output=True,
                   timeout=time_left(deadline, 10))
    _, available, _, _ = filesystem(filler.parent, deadline)
    if available != 1:
        raise RuntimeError(f"ENOSPC fixture requires one available block, found {available} after preallocation")


def row(i):
    ts = BASE_TIME + timedelta(seconds=i)
    t = ts.strftime("%H:%M:%S")
    k, kind = divmod(i, 3)
    n, d, a, p = 1000 + k, k % 10, 100 + k % 100, 20000 + k
    if kind == 0:
        line = f'192.0.2.{a} - - [02/Jan/2026:{t} +0000] "GET /items/{d}?id={n} HTTP/1.1" 200 123'
    elif kind == 1:
        line = f"Jan 2 {t} host sshd[{n}]: Failed password for user{d} from 198.51.100.{a} port {p} ssh2"
    else:
        line = f"worker INFO job={n} queue=q{d} latency_ms={a}"
    return {"ts": ts.isoformat(timespec="seconds").replace("+00:00", "Z"), "line": line}


def ndjson(rows, *, escape_slash=False):
    lines = []
    for record in rows:
        encoded = json.dumps(record, separators=(",", ":"))
        if escape_slash:
            encoded = encoded.replace("/", r"\/", 1)
        lines.append(encoded + "\n")
    return "".join(lines).encode("utf-8")


def request(bog, deadline, method, path, status, phase, *, payload=None, error=None):
    headers = {"Content-Type": "application/x-ndjson"} if payload is not None else None
    actual, _, body = bog.request(method, path, body=payload, headers=headers, timeout=time_left(deadline, 2))
    expected = f"{method} {path.partition('?')[0]} {phase} to return HTTP {status}"
    if error is not None:
        expected += f" with body {error!r}"
    expect(actual == status and (error is None or body == error), expected, f"HTTP {actual} with body {body[:100]!r}")
    return body


def match_rows(body, rows, search, *, class_uid=None):
    try:
        records = [json.loads(line.decode("utf-8")) for line in body.splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{search} to return UTF-8 NDJSON records", repr(exc))
    expect(len(records) == len(rows), f"{search} to return exactly {len(rows)} rows", f"{len(records)} rows")
    for index, (wanted, record) in enumerate(zip(rows, records), 1):
        actual = {key: record.get(key) for key in wanted} if isinstance(record, dict) else record
        if actual != wanted:
            expect(False, f"{search} row {index} to match the original timestamp and line",
                   query_difference(wanted, actual))
        if class_uid is not None:
            event = record.get("event")
            actual_class = event.get("class_uid") if isinstance(event, dict) else None
            expect(actual_class == class_uid, f"{search} row {index} to have event.class_uid={class_uid}",
                   f"event.class_uid={repr(actual_class)[:80]}")


def event_path(class_uid):
    return f"/events?{SEARCH}&class_uid={class_uid}"


def wait_for_events(bog, deadline, event_rows):
    pending = dict.fromkeys(event_rows, "no response")
    while pending and time.monotonic() < deadline:
        for class_uid in tuple(pending):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            status, _, body = bog.request("GET", event_path(class_uid), timeout=min(2, remaining))
            if status == 200 and time.monotonic() <= deadline:
                match_rows(body, event_rows[class_uid], f"GET /events for class_uid={class_uid} after freeing space",
                           class_uid=class_uid)
                del pending[class_uid]
            else:
                pending[class_uid] = f"HTTP {status} with body {body[:60]!r}"
        if pending:
            time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    expect(not pending, "GET /events for both classes to recover within 15s of freeing space in the same process",
           ", ".join(f"class_uid={uid}: {result}" for uid, result in pending.items()))


def stop(bog, deadline, sig, seconds, wanted):
    code = bog.stop(sig, timeout=time_left(deadline, seconds))
    observed = f"exit {code}" if code is not None else f"already exited with status {bog.proc.returncode}"
    expect(code == wanted, f"Bog to exit with status {wanted} and be reaped within {seconds}s of {sig.name}",
           observed)


def journey(args, bog: Bog):
    # Reserve time for the two-second failure reap and tmpfs cleanup.
    active = args.deadline - 5
    rows = [row(i) for i in range(961)]
    seed = rows[:960]
    # JSON permits an escaped slash. Escape one per HTTP seed row to reach the
    # specified batch size while preserving the exact decoded timestamps and lines.
    seed_body, retry = ndjson(seed, escape_slash=True), ndjson(rows[960:])
    if (len(seed_body), len(retry)) != (110080, 126):
        raise RuntimeError("ingest fixture byte counts differ from the release criteria")
    event_rows = {uid: seed[offset::3] for uid, offset in EVENT_OFFSETS.items()}

    with tempfile.TemporaryDirectory(prefix="bog-j12-", dir=tmpfs_root(active)) as work:
        bog.data_dir = Path(work) / "data"
        filler = Path(work) / "filler"
        try:
            bog.start(timeout=time_left(active, 10), request_timeout=2)
            request(bog, active, "POST", "/ingest", 204, "for the seed batch", payload=seed_body)
            stop(bog, active, signal.SIGTERM, 4, 0)

            fill_disk(filler, active)
            bog.start(timeout=time_left(active, 10), request_timeout=2)
            for class_uid in EVENT_OFFSETS:
                request(bog, active, "GET", event_path(class_uid), 503,
                        f"for class_uid={class_uid} after the full-disk restart", error=b"event index unavailable\n")
            request(bog, active, "POST", "/ingest", 503, "while the disk is full", payload=retry, error=b"disk full\n")
            body = request(bog, active, "GET", f"/query?{SEARCH}", 200, "while the disk is full")
            match_rows(body, seed, "GET /query while the disk is full")

            filler.unlink()
            wait_for_events(bog, min(active, time.monotonic() + 15), event_rows)
            request(bog, active, "POST", "/ingest", 204, "after recovery", payload=retry)
            body = request(bog, active, "GET", event_path(4002), 200, "for class_uid=4002 after resumed ingest")
            match_rows(body, event_rows[4002] + rows[960:], "GET /events for class_uid=4002 after resumed ingest",
                       class_uid=4002)

            stop(bog, active, signal.SIGKILL, 2, -signal.SIGKILL)
            bog.start(timeout=time_left(active, 10), request_timeout=2)
            body = request(bog, active, "GET", f"/query?{SEARCH}", 200, "after restarting from SIGKILL")
            match_rows(body, rows, "GET /query after restarting from SIGKILL")
            stop(bog, active, signal.SIGTERM, 4, 0)
        finally:
            bog.kill(timeout=2)


if __name__ == "__main__":
    run(journey, timeout=TIMEOUT, cleanup=False)
