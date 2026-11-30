"""Shared-mode fixtures and HTTP checks for release 4.3."""

import base64
import json
import os
import signal
import subprocess
import time
from contextlib import contextmanager
from urllib.parse import urlencode

from lib import JourneyFailed, expect

PROJECTS = ("alpha", "beta")
QUERY = {"start": "2026-01-02T00:00:00Z", "end": "2026-01-02T00:01:00Z", "limit": 10}
RAW_QUERY = "query?" + urlencode(QUERY, safe=":")


def stamp(n):
    return f"2026-01-02T00:00:{n:02d}Z"


def configure(bog, options, *, alpha_only=False):
    bog.data_dir.mkdir(mode=0o700)
    bog.data_dir.chmod(0o700)
    config = bog.data_dir.with_name("projects.json").resolve()
    accounts = {"qa": {"password": "pw", "grants": {p: ["search"] for p in PROJECTS}}}
    if alpha_only:
        accounts["a"] = {"password": "pw", "grants": {"alpha": ["search"]}}
    fd = os.open(config, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump({"projects": PROJECTS, "accounts": accounts, "project_options": options}, stream)
    bog.extra_args = ["-project-config", str(config)]


def kill_group(proc):
    deadline = time.monotonic() + 2
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=max(0, deadline - time.monotonic()))
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"could not reap PID {proc.pid} within 2s of SIGKILL") from exc


@contextmanager
def serving(bog):
    try:
        bog.start(timeout=10, request_timeout=2, preexec_fn=os.setsid, create_data_dir=False)
        yield
        code = bog.stop(timeout=5)
        expect(code == 0, "Bog to exit 0 and be reaped within 5s of SIGTERM",
               f"already exited with status {bog.proc.returncode}" if code is None else f"exit {code}")
        bog.proc = None
    finally:
        if bog.proc is not None:
            kill_group(bog.proc)
            bog.proc = None


def project_request(bog, project, route, *, account="qa", timeout=2):
    token = base64.b64encode(f"{account}:pw".encode("ascii")).decode("ascii")
    return bog.request("GET", f"/projects/{project}/{route}", headers={"Authorization": f"Basic {token}"},
                       timeout=timeout)


def check_query(bog, project, route, wanted, timeout):
    path = f"/projects/{project}/{route.split('?')[0]}"
    expected = f"GET {path} to return HTTP 200 with {len(wanted)} matching rows in order"
    status, _, body = project_request(bog, project, route, timeout=timeout)
    expect(status == 200, expected, f"HTTP {status}, body {body[:120]!r}")
    try:
        rows = [json.loads(line) for line in body.decode("utf-8").split("\n") if line.strip()]
    except (ValueError, RecursionError):
        expect(False, expected, f"invalid NDJSON {body[:120]!r}")
    expect(len(rows) == len(wanted), expected, f"HTTP 200 with {len(rows)} rows, {repr(rows)[:160]}")
    for index, (actual, row) in enumerate(zip(rows, wanted), 1):
        expect(actual == row, f"{path} row {index} to be {row!r}", repr(actual)[:180])


def query_until(bog, wanted):
    deadline = time.monotonic() + 10
    # Check the assigned rows before the empty control, and verify both on the same pass.
    projects = sorted(wanted, key=lambda project: not wanted[project])
    failure = None
    while time.monotonic() < deadline:
        try:
            for project in projects:
                remaining = deadline - time.monotonic()
                expect(remaining > 0, f"{project} query to complete within the 10s poll", "deadline expired")
                check_query(bog, project, RAW_QUERY, wanted[project], min(2, remaining))
            if time.monotonic() <= deadline:
                return
            break
        except JourneyFailed as exc:
            failure = exc
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    if failure is not None:
        raise failure
    expect(False, "both project queries to match within 10s", "no timely matching responses")
