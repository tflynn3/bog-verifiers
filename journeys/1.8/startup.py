"""Process and HTTP checks for the 1.8 startup diagnostics journeys."""

import json
import os
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager, suppress
from pathlib import Path

from lib import JourneyFailed, expect, free_port

START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"
JSON_FLAG = "-startup-error-format=json"
CLEANUP_RESERVE = 3


def time_left(deadline, cap):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, "journey work to finish with time reserved for cleanup", "deadline expired")
    return min(remaining, cap)


@contextmanager
def storage(bog, root):
    if sys.platform != "linux" or os.geteuid() == 0:
        raise RuntimeError("startup diagnostics require an unprivileged Linux service user")

    with tempfile.TemporaryDirectory(dir=Path(root).resolve()) as directory:
        parent = Path(directory)
        parent.chmod(0o700)
        bog.data_dir = parent / "data"
        bog.data_dir.mkdir(mode=0o700)
        bog.data_dir.chmod(0o700)
        try:
            yield parent
        finally:
            try:
                bog.kill(timeout=2)
            finally:
                with suppress(FileNotFoundError):
                    parent.chmod(0o700)
                    bog.data_dir.chmod(0o700)


def reject_constant(value):
    raise ValueError(f"invalid JSON constant {value}")


def json_object(data, source):
    expected = f"{source} to contain one UTF-8 JSON object"
    try:
        result = json.loads(data.decode("utf-8"), parse_constant=reject_constant)
    except (ValueError, RecursionError):
        expect(False, expected, repr(data[:180]))
    expect(isinstance(result, dict), expected, repr(data[:180]))
    return result


def expect_fields(report, source, fields):
    for key, wanted in fields.items():
        expect(report.get(key) == wanted, f"{source} {key}={wanted!r}",
               f"{key}={repr(report[key])[:180]}" if key in report else f"missing {key}")


def check_storage(bog, deadline):
    command = [bog.binary, "-data-dir", str(bog.data_dir), "-check-storage", "-storage-check-format=json"]
    finish = time.monotonic() + time_left(deadline, 5)
    expected = "-check-storage -storage-check-format=json to exit 0 within 5s"
    bog.proc = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        out, err = bog.proc.communicate(timeout=max(0, finish - time.monotonic()))
    except subprocess.TimeoutExpired:
        expect(False, expected, "command did not exit and close its output streams by the deadline")
    finally:
        bog.proc.stdout.close()
        bog.proc.stderr.close()
    timely = time.monotonic() <= finish
    expect(bog.proc.returncode == 0 and timely, expected,
           f"exit {bog.proc.returncode}, deadline met={timely}, stderr {err[:180]!r}")
    source = "-check-storage stdout JSON"
    expect_fields(json_object(out, source), source, {"data_dir": str(bog.data_dir), "status": "passed"})


def failed_start(bog, deadline, *, json_format=False):
    bog.port = free_port()
    command = [bog.binary, "-data-dir", str(bog.data_dir), "-addr", f"127.0.0.1:{bog.port}"]
    if json_format:
        command.append(JSON_FLAG)
    finish = time.monotonic() + time_left(deadline, 5)
    expected = "Bog to exit 1 within 5s without serving HTTP"

    # Anonymous files keep stdout and stderr separate on an exhausted data filesystem.
    with (os.fdopen(os.memfd_create("bog-startup-stdout"), "rb") as stdout,
          os.fdopen(os.memfd_create("bog-startup-stderr"), "rb") as stderr):
        bog.proc = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr)
        while (remaining := finish - time.monotonic()) > 0:
            try:
                status, _, _ = bog.request("GET", "/healthz", timeout=min(2, remaining), read_body=False)
            except JourneyFailed:
                pass
            else:
                expect(False, expected, f"GET /healthz returned HTTP {status}")

            code = bog.proc.poll()
            if code is not None:
                timely = time.monotonic() <= finish
                stdout.seek(0)
                stderr.seek(0)
                out, err = stdout.read(180), stderr.read()
                expect(code == 1 and timely, expected, f"exit {code}, deadline met={timely}, stderr {err[:180]!r}")
                expect(not out, "failed startup stdout to be empty", repr(out))
                return err
            time.sleep(min(0.01, max(0, finish - time.monotonic())))
        expect(False, expected, "startup deadline expired")


def expect_failed_json(bog, deadline, *, reason, operation, next_step):
    fields = {"data_dir": str(bog.data_dir), "status": "failed", "reason": reason,
              "operation": operation, "next_step": next_step}
    err = failed_start(bog, deadline, json_format=True)
    source = "failed startup stderr JSON"
    expect(err.endswith(b"\n") and err.count(b"\n") == 1,
           "failed startup stderr to be exactly one newline-terminated JSON line", repr(err[:180]))
    expect_fields(json_object(err, source), source, fields)


def start(bog, deadline):
    bog.port = free_port()
    bog.extra_args = [JSON_FLAG]
    bog.start(timeout=time_left(deadline, 10), request_timeout=2, create_data_dir=False)


def ingest(bog, deadline, row):
    payload = json.dumps(row, separators=(",", ":")) + "\n"
    status, _, _ = bog.request("POST", "/ingest", payload, {"Content-Type": "application/x-ndjson"},
                               timeout=time_left(deadline, 2))
    expect(status == 204, "POST /ingest to return HTTP 204", f"HTTP {status}")


def query(bog, deadline, row):
    status, _, body = bog.query_response(START, END, limit=10, timeout=time_left(deadline, 2))
    expect(status == 200, "GET /query to return HTTP 200", f"HTTP {status}")
    lines = body.split(b"\n")
    if lines[-1] == b"":
        lines.pop()
    expect(len(lines) == 1, "GET /query to return exactly one NDJSON row", f"{len(lines)} rows")
    actual = json_object(lines[0], "GET /query row")
    expect(actual == row, f"GET /query to return {row!r}", repr(actual)[:180])


def stop(bog, deadline):
    code = bog.stop(timeout=time_left(deadline, 4))
    observed = f"exit {code}" if code is not None else f"already exited with status {bog.proc.returncode}"
    expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM", observed)
