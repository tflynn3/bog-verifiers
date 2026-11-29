"""Process and public API checks shared by the 1.5 startup journeys."""

import json
import os
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from lib import JourneyFailed, expect

TIMEOUT = 75
START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"


def time_left(deadline, cap):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, "journey work to finish with time reserved for cleanup", "deadline expired")
    return min(remaining, cap)


@contextmanager
def storage(bog, root):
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
                bog.kill(timeout=4)
            finally:
                parent.chmod(0o700)


def start(bog, deadline, *, error=()):
    startup_deadline = time.monotonic() + time_left(deadline, 10)
    expected = ("Bog to exit 1 without any HTTP response within 10s of launch" if error else
                "GET /healthz to return HTTP 200 within 10s of launch")
    # An anonymous file stays writable even when the configured tmpfs is full.
    with os.fdopen(os.memfd_create("bog-startup-stderr"), "w+b") as stderr:
        bog.proc = subprocess.Popen(
            [bog.binary, "-data-dir", str(bog.data_dir), "-addr", f"127.0.0.1:{bog.port}"],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=stderr,
        )
        observed = "no HTTP response or process exit"
        while (remaining := startup_deadline - time.monotonic()) > 0:
            try:
                status, _, _ = bog.request("GET", "/healthz", timeout=min(2, remaining), read_body=not error)
            except JourneyFailed as exc:
                observed = str(exc).partition("; observed ")[2]
            else:
                observed = f"GET /healthz returned HTTP {status}"
                expect(not error, expected, observed)
                if status == 200 and time.monotonic() <= startup_deadline:
                    return

            code = bog.proc.poll()
            if code is not None:
                stderr.seek(0)
                diagnostic = stderr.read().decode("utf-8", errors="replace")
                summary = " ".join(diagnostic.split())[:200]
                expect(bool(error) and code == 1 and time.monotonic() <= startup_deadline,
                       expected, f"exit {code} after {observed}, stderr {summary!r}")
                folded = diagnostic.casefold()
                missing = [phrase for phrase in error if phrase.casefold() not in folded]
                if str(bog.data_dir) not in diagnostic:
                    missing.insert(0, str(bog.data_dir))
                expect(not missing, f"startup stderr to include {', '.join(map(repr, missing))}",
                       f"stderr {summary!r}")
                return
            time.sleep(min(0.01, max(0, startup_deadline - time.monotonic())))
        expect(False, expected, f"deadline expired, last probe: {observed}")


def ingest(bog, row, deadline):
    payload = json.dumps(row, separators=(",", ":")) + "\n"
    status, _, _ = bog.request("POST", "/ingest", payload, {"Content-Type": "application/x-ndjson"},
                               timeout=time_left(deadline, 2))
    expect(status == 204, f"POST /ingest for {row['line']!r} to return HTTP 204", f"HTTP {status}")


def query(bog, rows, deadline):
    bog.expect_query(START, END, rows, limit=None, timeout=time_left(deadline, 2))


def stop(bog, deadline):
    code = bog.stop(timeout=time_left(deadline, 4))
    observed = f"exit {code}" if code is not None else f"already exited with status {bog.proc.returncode}"
    expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM", observed)
