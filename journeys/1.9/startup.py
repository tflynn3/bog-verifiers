"""Shared fixtures and public CLI and HTTP checks for Bog 1.9."""

import json
import os
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from lib import JourneyFailed, expect

START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"


def time_left(deadline, cap):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, "journey steps to finish with time reserved for cleanup", "deadline expired")
    return min(remaining, cap)


@contextmanager
def storage(args, bog):
    if sys.platform != "linux" or os.geteuid() != 65532:
        raise RuntimeError("the storage permission journeys require Linux UID 65532")

    with tempfile.TemporaryDirectory(dir=Path(args.workdir).resolve()) as directory:
        parent = Path(directory)
        bog.log_path = parent / "bog.log"
        bog.data_dir = parent / "data"
        bog.data_dir.mkdir(mode=0o700)
        bog.data_dir.chmod(0o700)
        try:
            # Reserve two seconds for SIGKILL and reap, plus directory cleanup.
            yield args.deadline - 3
        finally:
            bog.kill(timeout=2)


def storage_mode(bog, filename, mode):
    path = bog.data_dir / filename
    try:
        current = path.lstat().st_mode
    except FileNotFoundError:
        expect(False, f"acknowledged storage to include {filename}", "file missing")
    expect(stat.S_ISREG(current), f"{filename} to be a regular file", "different file type")
    path.chmod(mode)


def start(bog, deadline):
    bog.start(timeout=time_left(deadline, 8), request_timeout=2, create_data_dir=False)


def stop(bog, deadline):
    code = bog.stop(timeout=time_left(deadline, 5))
    observed = f"exit {code}" if code is not None else f"already exited with status {bog.proc.returncode}"
    expect(code == 0, "Bog to exit 0 and be reaped after SIGTERM", observed)


def ingest(bog, deadline, row):
    status = bog.ingest([row], timeout=time_left(deadline, 2))
    expect(status == 204, "POST /ingest to return HTTP 204", f"HTTP {status}")


def unique_fields(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON field")
    return result


def expect_object(data, source, fields):
    expected = f"{source} to contain one UTF-8 JSON object"
    try:
        report = json.loads(data.decode("utf-8"), object_pairs_hook=unique_fields)
    except (ValueError, RecursionError):
        expect(False, expected, repr(data[:180]))
    expect(isinstance(report, dict), expected, repr(data[:180]))
    expect(report.keys() == fields.keys(), f"{source} to have fields {', '.join(fields)}",
           repr(list(report))[:180])
    for key, wanted in fields.items():
        expect(report[key] == wanted, f"{source} {key}={wanted!r}", f"{key}={repr(report[key])[:180]}")


def query(bog, deadline, rows):
    status, _, body = bog.query_response(START, END, limit=10, timeout=time_left(deadline, 2))
    expect(status == 200, "GET /query to return HTTP 200", f"HTTP {status}")
    lines = body.removesuffix(b"\n").split(b"\n") if body else []
    expect(len(lines) == len(rows), f"GET /query to return {len(rows)} rows", f"{len(lines)} rows")
    for number, (line, row) in enumerate(zip(lines, rows), 1):
        expect_object(line, f"GET /query row {number}", row)


def expect_refused(bog, timeout):
    expected = "GET /healthz to fail with connection refusal"
    try:
        status, _, _ = bog.request("GET", "/healthz", timeout=timeout, read_body=False)
    except JourneyFailed as exc:
        # Bog.request reports transport errors as JourneyFailed with the socket error as context.
        expect(isinstance(exc.__context__, ConnectionRefusedError), expected, repr(exc.__context__))
    else:
        expect(False, expected, f"HTTP {status}")


def run_diagnostic(bog, deadline, flags, *, startup=False):
    command = [bog.binary, "-data-dir", str(bog.data_dir), *flags]
    if startup:
        command.extend(("-addr", f"127.0.0.1:{bog.port}"))
    label = "denied startup" if startup else "storage preflight"
    expected = f"{label} to exit and be reaped within 5s"
    finish = time.monotonic() + time_left(deadline, 5)

    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        bog.proc = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr)
        if startup:
            while (remaining := finish - time.monotonic()) > 0:
                expect_refused(bog, min(2, remaining))
                if bog.proc.poll() is not None:
                    break
                time.sleep(min(0.01, max(0, finish - time.monotonic())))
        else:
            try:
                bog.proc.wait(timeout=max(0, finish - time.monotonic()))
            except subprocess.TimeoutExpired:
                expect(False, expected, "process still running at the deadline")
        expect(bog.proc.returncode is not None and time.monotonic() <= finish,
               expected, "startup deadline expired" if startup else "reaped after the deadline")
        if startup:
            expect_refused(bog, time_left(deadline, 2))
        stdout.seek(0)
        stderr.seek(0)
        return bog.proc.returncode, stdout.read(), stderr.read()


def check_storage(bog, deadline):
    code, out, err = run_diagnostic(bog, deadline, ["-check-storage", "-storage-check-format=json"])
    expect(code == 0, "storage preflight to exit 0", f"exit {code}, stderr {err[:180]!r}")
    expect(not err, "storage preflight stderr to be empty", repr(err[:180]))
    expect_object(out, "storage preflight stdout JSON", {"data_dir": str(bog.data_dir), "status": "passed"})


def failed_start(bog, deadline, *, operation=None, next_step=None):
    flags = ["-startup-error-format=json"] if operation else []
    code, out, err = run_diagnostic(bog, deadline, flags, startup=True)
    expect(code == 1, "denied startup to exit 1", f"exit {code}, stderr {err[:180]!r}")
    expect(not out, "denied startup stdout to be empty", repr(out[:180]))
    if operation:
        expect(err.endswith(b"\n") and err.count(b"\n") == 1,
               "startup stderr to be exactly one newline-terminated JSON line", repr(err[:180]))
        expect_object(err, "startup stderr JSON", {
            "data_dir": str(bog.data_dir),
            "status": "failed",
            "reason": "storage_file_access_denied",
            "operation": operation,
            "next_step": next_step,
        })
    return err
