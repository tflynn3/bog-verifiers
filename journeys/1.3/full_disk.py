"""Full-disk fixture and public API checks shared by the 1.3 journeys."""

import json
import os
import re
import signal
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from lib import expect, free_port, query_difference

TIMEOUT = 110
CLEANUP = 5
START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"
NDJSON = {"Content-Type": "application/x-ndjson"}
UTC_TIMESTAMP = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(?:\.([0-9]{1,9}))?(?:Z|\+00:00)"
)


def time_left(deadline, cap, expected=f"journey work to finish within {TIMEOUT - CLEANUP}s"):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, expected, "deadline expired")
    return min(remaining, cap)


def filesystem(path, deadline):
    result = subprocess.run(["stat", "-f", "-c", "%T %a %S %b", str(path)], check=True,
                            capture_output=True, text=True, timeout=time_left(deadline, 8))
    kind, available, block_size, total = result.stdout.split()
    return kind, int(available), int(block_size), int(total)


@contextmanager
def tmpfs_bog(args, bog, deadline):
    root = Path(os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm").resolve()
    kind, _, block_size, total = filesystem(root, deadline)
    if kind != "tmpfs" or not 0 < total * block_size <= 256 * 1024**2 or not os.access(root, os.W_OK | os.X_OK):
        raise RuntimeError(f"ENOSPC fixture requires a writable tmpfs of at most 256 MiB at {root}")
    with tempfile.TemporaryDirectory(prefix="bog-j13-", dir=root) as work:
        bog.data_dir = Path(work) / "data"
        try:
            yield Path(work) / "filler"
        finally:
            bog.kill(timeout=max(0, min(CLEANUP, args.deadline - time.monotonic())))


def fill_disk(filler, active):
    deadline = min(active, time.monotonic() + 8)
    _, available, block_size, _ = filesystem(filler.parent, deadline)
    if available <= 0:
        raise RuntimeError("ENOSPC fixture had no available blocks before fallocate")
    subprocess.run(["fallocate", "-l", str(available * block_size), str(filler)], check=True,
                   capture_output=True, timeout=time_left(deadline, 8))
    _, available, _, _ = filesystem(filler.parent, deadline)
    if available != 0 or time.monotonic() > deadline:
        raise RuntimeError(f"ENOSPC fixture needs zero available blocks within 8s, found {available}")


def start(bog, deadline, request_timeout):
    if bog.proc is not None:
        bog.port = free_port()
    bog.start(timeout=time_left(deadline, 8), request_timeout=request_timeout)


def stop(bog, deadline, sig=signal.SIGTERM, seconds=4, wanted=0):
    code = bog.stop(sig, timeout=time_left(deadline, seconds))
    observed = f"exit {code}" if code is not None else f"already exited with status {bog.proc.returncode}"
    expect(code == wanted, f"Bog to exit with status {wanted} and be reaped within {seconds}s of {sig.name}",
           observed)


def encode_row(row):
    return json.dumps(row, separators=(",", ":")).encode("utf-8") + b"\n"


def ingest(bog, payload, timeout, phase, *, status=204, error=None):
    actual, _, body = bog.request("POST", "/ingest", body=payload, headers=NDJSON, timeout=timeout)
    expect_status(actual, body, status, f"POST /ingest {phase}", error=error)


def expect_status(actual, body, wanted, phase, *, error=None):
    expected = f"{phase} to return HTTP {wanted}"
    if error is not None:
        expected += f" with body {error!r}"
    expect(actual == wanted and (error is None or body == error), expected,
           f"HTTP {actual} with body {body[:100]!r}")


def decode_rows(body, phase):
    try:
        return [json.loads(line.decode("utf-8")) for line in body.splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{phase} to return UTF-8 NDJSON records", repr(exc))


def match_row(actual, wanted, phase, index):
    if isinstance(actual, dict) and actual != wanted:
        # UTC response timestamps can render the same instant with fewer fractional digits.
        ts = actual.get("ts")
        match = UTC_TIMESTAMP.fullmatch(ts) if isinstance(ts, str) else None
        whole, _, fraction = wanted["ts"][:-1].partition(".")
        if match and match[1] == whole and (match[2] or "").rstrip("0") == fraction.rstrip("0"):
            actual = dict(actual, ts=wanted["ts"])
    if actual != wanted:
        expect(False, f"{phase} row {index} to match the original timestamp and line",
               query_difference(wanted, actual))
