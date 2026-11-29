"""Fixtures and public CLI and HTTP assertions for the 1.7 storage checks."""

import json
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from lib import expect

START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"


def time_left(deadline, seconds):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, "journey steps to finish within the time limit", "deadline expired")
    return min(remaining, seconds)


@contextmanager
def storage_fixture(bog, root):
    if sys.platform != "linux":
        raise RuntimeError("the storage checks require Linux")
    with tempfile.TemporaryDirectory(dir=root) as directory:
        parent = Path(directory).resolve()
        parent.chmod(0o700)
        bog.data_dir = parent / "data"
        bog.data_dir.mkdir(mode=0o700)
        bog.data_dir.chmod(0o700)
        checks = []
        try:
            yield checks
        finally:
            deadline = time.monotonic() + 5
            survivors = [p for p in [*checks, bog.proc] if p is not None and p.poll() is None]
            for process in survivors:
                process.kill()
            for process in survivors:
                process.wait(timeout=max(0, deadline - time.monotonic()))


def reject_json_constant(value):
    raise ValueError(f"invalid JSON constant {value}")


def json_object(data, source):
    expected = f"{source} to contain exactly one UTF-8 JSON object"
    try:
        value = json.loads(data.decode("utf-8"), parse_constant=reject_json_constant)
    except (ValueError, RecursionError) as exc:
        expect(False, expected, f"{str(exc)!r} in {data[:160]!r}")
    expect(isinstance(value, dict), expected, f"{type(value).__name__} in {data[:160]!r}")
    return value


def check_storage(bog, deadline, checks, *, failure=None, human=False):
    command = [bog.binary, "-data-dir", str(bog.data_dir), "-check-storage"]
    if not human:
        command.append("-storage-check-format=json")
    label = "-check-storage" if human else "-check-storage -storage-check-format=json"
    expected_code = 0 if failure is None else 1
    expected = f"{label} to exit {expected_code} and be reaped within 5s"
    finish = time.monotonic() + time_left(deadline, 5)
    process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    checks.append(process)
    try:
        out, err = process.communicate(timeout=max(0, finish - time.monotonic()))
        expect(time.monotonic() <= finish, expected, f"exit {process.returncode} reaped after the deadline")
    except subprocess.TimeoutExpired:
        expect(False, expected, "command did not exit and close its output streams by the deadline")
    finally:
        process.stdout.close()
        process.stderr.close()
    expect(process.returncode == expected_code, expected, f"exit {process.returncode}, stderr {err[:200]!r}")
    expect(not err, f"{label} stderr to be empty", f"stderr begins {err[:200]!r}")

    if human:
        lines = out.splitlines()
        expect(len(lines) == 1 and lines[0].startswith(b"storage check passed"),
               f"{label} stdout to be one line beginning 'storage check passed'", f"stdout {out[:160]!r}")
        return

    report = json_object(out, f"{label} stdout")
    fields = {"data_dir": str(bog.data_dir), "status": "passed"}
    if failure is not None:
        fields.update(failure, status="failed")
    for key, wanted in fields.items():
        expect(report.get(key) == wanted, f"{label} JSON {key}={wanted!r}",
               f"{key}={repr(report[key])[:160]}" if key in report else f"missing {key}")


def start(bog, deadline):
    bog.start(timeout=time_left(deadline, 8), request_timeout=2, create_data_dir=False)


def stop(bog, deadline):
    code = bog.stop(timeout=time_left(deadline, 5))
    observed = f"exit {code}" if code is not None else f"already exited with status {bog.proc.returncode}"
    expect(code == 0, "Bog to exit 0 and be reaped within 5s of SIGTERM", observed)


def ingest(bog, deadline, row):
    payload = json.dumps(row, separators=(",", ":")) + "\n"
    status, _, _ = bog.request("POST", "/ingest", payload, {"Content-Type": "application/x-ndjson"},
                               timeout=time_left(deadline, 2))
    expect(status == 204, "POST /ingest to return HTTP 204", f"HTTP {status}")


def query(bog, deadline, row=None):
    status, _, body = bog.query_response(START, END, timeout=time_left(deadline, 2))
    expect(status == 200, "GET /query to return HTTP 200", f"HTTP {status}")
    if row is None:
        expect(body == b"", "GET /query to return an empty body", f"body {body[:160]!r}")
        return

    lines = body.splitlines()
    expect(len(lines) == 1, "GET /query to return exactly one NDJSON record", f"{len(lines)} lines")
    record = json_object(lines[0], "GET /query's NDJSON record")
    expect(record == row, f"GET /query to return {row!r}", f"record {repr(record)[:160]}")
