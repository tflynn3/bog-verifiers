"""Process and public HTTP checks for the Bog 3.3 volume journeys."""

import json
import signal
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from lib import JourneyFailed, expect, free_port


START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"
TERM_SECONDS = 4
KILL_SECONDS = 2


def time_left(deadline, limit, expected):
    seconds = min(limit, deadline - time.monotonic())
    expect(seconds > 0, expected, "deadline expired")
    return seconds


def row(second, line):
    return {"ts": f"2026-01-02T00:00:{second:02d}Z", "line": line}


def private_directory(parent, name):
    path = Path(parent).resolve() / name
    path.mkdir(mode=0o700)
    return path


@contextmanager
def serving(args, bog, *, shutdown=signal.SIGTERM):
    deadline = args.deadline - TERM_SECONDS - KILL_SECONDS
    try:
        bog.start(timeout=time_left(deadline, 10, "GET /ready to return 200 within 10s"),
                  request_timeout=2, create_data_dir=False, probe_path="/ready")
        yield deadline
        seconds = KILL_SECONDS if shutdown == signal.SIGKILL else TERM_SECONDS
        wanted = -signal.SIGKILL if shutdown == signal.SIGKILL else 0
        expected = f"Bog to exit {wanted} and be reaped within {seconds}s of {shutdown.name}"
        code = bog.stop(shutdown, timeout=time_left(args.deadline - KILL_SECONDS, seconds, expected))
        expect(code == wanted, expected,
               f"already exited with status {bog.proc.returncode}" if code is None else f"exit {code}")
    finally:
        bog.kill(timeout=KILL_SECONDS)


def request(bog, deadline, method, path, wanted, *, body=None, headers=None, label=None):
    label = label or f"{method} {path}"
    status, fields, content = bog.request(
        method, path, body, headers, timeout=time_left(deadline, 2, f"{label} to complete within 2s"))
    expect(status == wanted, f"{label} to return HTTP {wanted}", f"HTTP {status}, body {content[:160]!r}")
    return {key.lower(): value for key, value in fields.items()}, content


def ingest(bog, deadline, *rows):
    body = "".join(json.dumps(record) + "\n" for record in rows)
    request(bog, deadline, "POST", "/ingest", 204, body=body,
            headers={"Content-Type": "application/x-ndjson"})


def expect_query(bog, deadline, rows):
    bog.expect_query(START, END, rows, limit=10,
                     timeout=time_left(deadline, 2, "GET /query to complete within 2s"))


def json_object(body, label):
    try:
        value = json.loads(body.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        expect(False, f"{label} to contain a UTF-8 JSON object", repr(exc))
    expect(isinstance(value, dict), f"{label} to contain a JSON object", repr(value)[:160])
    return value


def failed_start(args, bog, primary, flags, label):
    """Run a command that must exit before exposing even a health response."""
    expected = f"{label} to exit 1 within 5s without answering GET /healthz"
    deadline = time.monotonic() + time_left(args.deadline - KILL_SECONDS, 5, expected)
    bog.port = free_port()
    with tempfile.TemporaryFile(dir=args.workdir) as stderr:
        try:
            bog.proc = subprocess.Popen(
                [bog.binary, "-data-dir", str(primary), "-addr", f"127.0.0.1:{bog.port}", *flags],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=stderr)
            while (remaining := deadline - time.monotonic()) > 0:
                try:
                    status, _, _ = bog.request("GET", "/healthz", timeout=min(2, remaining), read_body=False)
                except JourneyFailed:
                    pass
                else:
                    expect(False, expected, f"GET /healthz returned HTTP {status}")
                code = bog.proc.poll()
                if code is not None and time.monotonic() <= deadline:
                    stderr.seek(0)
                    diagnostic = stderr.read().decode("utf-8", errors="replace")
                    expect(code == 1, expected, f"exit {code}, stderr {diagnostic[:160]!r}")
                    return diagnostic
                time.sleep(min(0.01, max(0, deadline - time.monotonic())))
            expect(False, expected, "did not exit within the startup deadline")
        finally:
            bog.kill(timeout=KILL_SECONDS)
