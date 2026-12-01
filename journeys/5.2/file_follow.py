"""Process lifecycle and public HTTP checks for the 5.2 file-follow journeys."""

import base64
import json
import os
import signal
import time
from contextlib import contextmanager

from lib import JourneyFailed, expect

A = "2026-01-02T03:04:01Z INFO api started"
QUERY = "/query?start=2026-01-02T03:04:00Z&end=2026-01-02T03:05:00Z&limit=10"
PASSWORDS = {"reader": "fixture-reader", "operator": "fixture-operator"}


def write_line(path, line, *, append=False):
    with path.open("ab" if append else "xb") as stream:
        stream.write((line + "\n").encode("ascii"))


def configure_shared(bog, path, projects, *, monitor=False):
    accounts = {"reader": {"password": PASSWORDS["reader"],
                           "grants": {project: ["search"] for project in projects}}}
    if monitor:
        accounts["operator"] = {"password": PASSWORDS["operator"], "monitor": True, "grants": {}}
    config = {"projects": projects, "project_options": {"api": {"follow_files": [str(path)]}},
              "accounts": accounts}
    config_path = path.parent / "projects.json"
    with os.fdopen(os.open(config_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600),
                   "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump(config, stream)
    bog.extra_args = ["-project-config", str(config_path)]


def budget(deadline, maximum):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, "the step to complete before its deadline", "deadline expired")
    return min(maximum, remaining)


@contextmanager
def serving(bog, deadline, *, graceful_cleanup=False):
    try:
        bog.start(timeout=budget(deadline, 10), request_timeout=1)
        yield
    except BaseException:
        if graceful_cleanup:
            try:
                bog.stop(timeout=8)
            except JourneyFailed:
                pass  # The finally block kills and reaps a child that did not exit.
        raise
    else:
        timeout = 8 if graceful_cleanup else min(8, max(0, deadline - time.monotonic()))
        code = bog.stop(timeout=timeout)
        expect(code is not None, "Bog to be running when sent SIGTERM",
               f"process already exited with status {bog.proc.returncode}")
        expect(code == 0, "Bog to exit 0 after SIGTERM", f"process exit {code}")
    finally:
        bog.kill(timeout=2)


@contextmanager
def paused(bog, deadline):
    child = bog.proc
    end = min(deadline, time.monotonic() + 2)
    expected = "Bog to report a SIGSTOP waitpid event within 2s"
    try:
        child.send_signal(signal.SIGSTOP)
        expect(child.returncode is None, expected, f"process exit {child.returncode}")
        while time.monotonic() < end:
            pid, state = os.waitpid(child.pid, os.WNOHANG | os.WUNTRACED)
            if pid:
                if os.WIFEXITED(state) or os.WIFSIGNALED(state):
                    child.returncode = os.waitstatus_to_exitcode(state)
                    expect(False, expected, f"process exit {child.returncode}")
                expect(os.WIFSTOPPED(state) and os.WSTOPSIG(state) == signal.SIGSTOP and time.monotonic() <= end,
                       expected, f"waitpid status {state}")
                break
            time.sleep(min(0.01, max(0, end - time.monotonic())))
        else:
            expect(False, expected, "no stop event before the deadline")
        yield
    finally:
        child.send_signal(signal.SIGCONT)


def poll(check, bog, deadline, *args, **kwargs):
    end = min(deadline, time.monotonic() + 12)
    while True:
        try:
            return check(bog, end, *args, **kwargs)
        except JourneyFailed:
            time.sleep(min(0.2, max(0, end - time.monotonic())))
            if time.monotonic() >= end:
                raise


def request(bog, deadline, method, path, status, *, account=None):
    headers = {}
    if account is not None:
        credentials = f"{account}:{PASSWORDS[account]}".encode("ascii")
        headers["Authorization"] = "Basic " + base64.b64encode(credentials).decode("ascii")
    actual, fields, body = bog.request(method, path, headers=headers, timeout=budget(deadline, 1))
    label = f"{method} {path}" + (f" as {account}" if account else "")
    expect(actual == status, f"{label} to return HTTP {status}", f"HTTP {actual} with body {body[:120]!r}")
    return fields, body


def query(bog, deadline, lines, *, project=None):
    path = QUERY if project is None else f"/projects/{project}{QUERY}"
    _, body = request(bog, deadline, "GET", path, 200, account="reader" if project else None)
    records = body.removesuffix(b"\n").split(b"\n") if body else []
    try:
        rows = [json.loads(record.decode("utf-8")) for record in records]
    except (ValueError, RecursionError) as exc:
        expect(False, f"GET {path} to return UTF-8 NDJSON", repr(exc))
    expect(len(rows) == len(lines), f"GET {path} to return {len(lines)} rows", f"{len(rows)} rows")
    for index, (row, line) in enumerate(zip(rows, lines), 1):
        ts = line.split(" ", 1)[0]
        expect(isinstance(row, dict) and row.get("ts") == ts and row.get("line") == line,
               f"GET {path} row {index} to have ts {ts!r} and line {line!r}", repr(row)[:180])


def missing_file(path):
    return {"path": str(path), "reason": "previous_file_missing", "committed_offset_bytes": 38}


def follow_errors(bog, deadline, wanted, *, account=None):
    _, body = request(bog, deadline, "GET", "/statusz", 200, account=account)
    try:
        status = json.loads(body.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        expect(False, "GET /statusz to return a UTF-8 JSON object", repr(exc))
    expect(isinstance(status, dict), "GET /statusz to return a JSON object", repr(status)[:160])
    entries = status.get("file_follow_errors")
    expect(isinstance(entries, list) and len(entries) == len(wanted),
           f"/statusz file_follow_errors to contain {len(wanted)} entries", repr(entries)[:160])
    for entry, fields in zip(entries, wanted):
        expect(isinstance(entry, dict), "/statusz file_follow_errors entry to be an object", repr(entry)[:160])
        for name, value in fields.items():
            actual = entry.get(name)
            expect(type(actual) is type(value) and actual == value,
                   f"/statusz file_follow_errors entry {name}={value!r}", repr(actual)[:160])
