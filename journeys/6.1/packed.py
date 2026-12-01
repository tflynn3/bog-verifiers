"""Process, timing and wire checks shared by the 6.1 journeys."""

import json
import re
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from lib import JourneyFailed, expect


T = datetime(2026, 1, 2, tzinfo=timezone.utc)
NDJSON = {"Content-Type": "application/x-ndjson"}
RFC3339 = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)")


def timestamp(ms):
    value = (T + timedelta(milliseconds=ms)).isoformat(timespec="milliseconds")
    return value.removesuffix("+00:00").rstrip("0").rstrip(".") + "Z"


def timestamp_key(value):
    match = RFC3339.fullmatch(value)
    if match is None:
        return None
    second, fraction, zone = match.groups()
    try:
        return datetime.fromisoformat(second + ("+00:00" if zone == "Z" else zone)), (fraction or "").rstrip("0")
    except ValueError:
        return None


def same_timestamp(actual, expected):
    return actual == expected or timestamp_key(actual) == timestamp_key(expected)


def encode_rows(rows):
    return b"".join(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
                    for row in rows)


def records(body, action):
    if not body:
        return
    for line in body.removesuffix(b"\n").split(b"\n"):
        try:
            row = json.loads(line.decode("utf-8"))
            ts, raw = row["ts"], row["line"]
            if not isinstance(ts, str) or not isinstance(raw, str):
                raise ValueError("ts and line must be strings")
            yield ts, raw.encode("utf-8")
        except (ValueError, KeyError, TypeError, RecursionError) as exc:
            expect(False, f"{action} to return UTF-8 NDJSON with ts and line strings", repr(exc))


def remaining(deadline, expected):
    left = deadline - time.monotonic()
    expect(left > 0, expected, "deadline expired")
    return left


def check_status(response, wanted, action):
    status, _, body = response
    expect(status == wanted, f"{action} to return HTTP {wanted}", f"HTTP {status}, body {body[:160]!r}")


def request(bog, deadline, method, path, wanted, *, body=None, headers=None):
    action = f"{method} {path.partition('?')[0]}"
    expected = f"{action} to complete by the stage deadline"
    response = bog.request(method, path, body, headers, timeout=remaining(deadline, expected))
    acknowledged = time.monotonic()
    expect(acknowledged <= deadline, expected, "response arrived after the deadline")
    check_status(response, wanted, action)
    return acknowledged, response


def disk_bytes(path, deadline, expected):
    try:
        result = subprocess.run(["du", "-s", "-B1", str(path)], capture_output=True,
                                timeout=remaining(deadline, expected))
    except subprocess.TimeoutExpired:
        expect(False, expected, "du timed out")
    # Checkpoint publication can remove a file while du is traversing the tree.
    if result.returncode != 0:
        return None, f"du exit {result.returncode}, stderr {result.stderr[:160]!r}"
    size = int(result.stdout.split(maxsplit=1)[0])
    return size, f"du reported {size} bytes"


def wait_for(deadline, expected, sample):
    observed = "no sample"
    while time.monotonic() < deadline:
        good, observed = sample()
        if good and time.monotonic() <= deadline:
            return
        time.sleep(max(0, min(0.1, deadline - time.monotonic())))
    expect(False, expected, observed)


@contextmanager
def private_workspace(args, bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure Bog VmHWM")
    with tempfile.TemporaryDirectory(dir=args.workdir) as directory:
        root = Path(directory)
        bog.data_dir = root / "data"
        bog.log_path = root / "bog.log"
        try:
            yield root
        finally:
            bog.kill(timeout=5)


def check_peak(proc):
    status = Path(f"/proc/{proc.pid}/status")
    try:
        for line in status.read_text().splitlines():
            if line.startswith("VmHWM:"):
                _, amount, unit = line.split()
                if unit != "kB":
                    raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
                expect(int(amount) <= 384 * 1024, "Bog VmHWM at or below 384 MiB", f"{amount} KiB")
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


def shutdown(bog, deadline):
    check_peak(bog.proc)
    expected = "Bog to exit 0 and be reaped within 10s of SIGTERM"
    code = bog.stop(timeout=min(10, remaining(deadline, expected)))
    expect(code == 0, expected,
           f"exit {bog.proc.returncode}" if code is not None else f"already exited with {bog.proc.returncode}")
