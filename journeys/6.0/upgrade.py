"""Public CLI and HTTP steps shared by the 6.0 upgrade journeys."""

import base64
import json
import os
import signal
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlencode

from lib import JourneyFailed, expect, query_difference


START = "2025-01-01T00:00:00Z"
END = "2025-01-02T00:00:00Z"
JSON = "application/json"
NDJSON = "application/x-ndjson"
TERM_SECONDS = 4
KILL_SECONDS = 2
MAPPING = {"mappings": [{
    "class_uid": 3002,
    "pattern": r"^local (?P<u>[a-z]+)$",
    "fields": {"user.name": "${u}", "status_id": 1},
}]}


def remaining(deadline, label):
    left = deadline - time.monotonic()
    expect(left > 0, f"{label} before the deadline", "deadline expired")
    return left


def stage_deadline(deadline, seconds):
    return min(deadline, time.monotonic() + seconds)


def private_dir(path):
    path.mkdir(mode=0o700)
    path.chmod(0o700)
    return path


def private_file(path, body):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(body)
    return path


def account(name, grants, *, backup=False):
    settings = {"password": f"fixture-{name}", "grants": grants}
    if backup:
        settings["backup"] = True
    return settings


def configure(args, bog, projects, accounts):
    baseline = Path(__file__).resolve().parents[2] / "bog-v5.4.0"
    if not baseline.is_file() or not os.access(baseline, os.X_OK):
        raise FileNotFoundError(f"bundled executable is missing or not executable: {baseline}")
    root = Path(args.workdir)
    config = private_file(root / "projects.json", json.dumps({"projects": projects, "accounts": accounts}).encode())
    bog.binary = str(baseline)
    bog.data_dir = private_dir(bog.data_dir)
    bog.extra_args = ["-project-config", str(config)]
    return root, args.deadline - TERM_SECONDS - KILL_SECONDS


def start(bog, deadline, maximum=5):
    bog.start(timeout=min(maximum, remaining(deadline, "Bog to start")),
              request_timeout=2, create_data_dir=False)


def stop(bog, sig=signal.SIGTERM):
    expected_code = 0 if sig == signal.SIGTERM else -signal.SIGKILL
    started = time.monotonic()
    code = bog.stop(sig, timeout=TERM_SECONDS if sig == signal.SIGTERM else KILL_SECONDS)
    observed = f"exit {code}" if code is not None else f"already exited with status {bog.proc.returncode}"
    expect(code == expected_code, f"Bog to exit with status {expected_code} after {sig.name}", observed)
    return started


@contextmanager
def server_cleanup(bog):
    try:
        yield
        stop(bog)
    finally:
        bog.kill(timeout=KILL_SECONDS)


@contextmanager
def command(argv, directory):
    with tempfile.TemporaryFile(dir=directory) as stdout, tempfile.TemporaryFile(dir=directory) as stderr:
        proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr)
        try:
            yield proc, stdout, stderr
        finally:
            if proc.poll() is None:
                proc.kill()
                try:
                    proc.wait(timeout=KILL_SECONDS)
                except subprocess.TimeoutExpired:
                    expect(False, "Bog command to be reaped within 2s of SIGKILL", "process still running")


def output(stream):
    stream.seek(0)
    return stream.read()


def request(bog, deadline, name, method, path, status, *, body=None, content_type=None, maximum=2):
    token = base64.b64encode(f"{name}:fixture-{name}".encode("ascii")).decode("ascii")
    headers = {"Authorization": f"Basic {token}"}
    if content_type:
        headers["Content-Type"] = content_type
    label = f"{method} {path.partition('?')[0]} as {name}"
    timeout = min(maximum, remaining(deadline, label))
    try:
        code, fields, data = bog.request(method, path, body, headers, timeout=timeout, raw_headers=True)
    except JourneyFailed as exc:
        expect(False, f"{label} to complete within {timeout:g}s", str(exc).partition("; observed ")[2])
    remaining(deadline, label)
    expect(code == status, f"{label} to return HTTP {status}", f"HTTP {code}, body {data[:120]!r}")
    return fields, data


def project_path(project, route):
    return f"/projects/{project}/{route}"


def timed_path(project, route, **params):
    return project_path(project, route) + "?" + urlencode({"start": START, "end": END, **params}, safe=":")


def row(seconds, line, micros=0):
    fraction = f".{micros:06d}".rstrip("0") if micros else ""
    return {"ts": f"2025-01-01T00:00:{seconds:02d}{fraction}Z", "line": line}


def encode_row(record):
    return json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"


def ingest(bog, deadline, name, project, body):
    request(bog, deadline, name, "POST", project_path(project, "ingest"), 204,
            body=body, content_type=NDJSON)


def json_object(body, label):
    try:
        value = json.loads(body.decode("utf-8"))
    except (ValueError, RecursionError):
        expect(False, f"{label} to return a JSON object", repr(body[:120]))
    expect(isinstance(value, dict), f"{label} to return a JSON object", repr(value)[:120])
    return value


def receipt(value, label):
    rows, point = value.get("rows"), value.get("recovery_point")
    expect(type(rows) is int and isinstance(point, str) and bool(point),
           f"{label} to report integer rows and a recovery_point", repr(value)[:140])
    return rows, point


def backup(bog, deadline, seconds):
    _, body = request(bog, stage_deadline(deadline, seconds), "backup", "POST", "/backups", 201,
                      content_type=JSON, body=b'{"name":"base"}', maximum=seconds)
    return body


def prepare(args, root, bundle, deadline, seconds, while_running=None):
    scratch = private_dir(root / "rehearsal")
    argv = [args.bog, "prepare-upgrade", "-backup", str(bundle), "-work-dir", str(scratch)]
    finish = stage_deadline(deadline, seconds)
    label = f"bog prepare-upgrade to exit 0 within {seconds}s"
    with command(argv, root) as (proc, stdout, stderr):
        if while_running is not None:
            while_running(proc, finish)
        try:
            code = proc.wait(timeout=max(0, finish - time.monotonic()))
        except subprocess.TimeoutExpired:
            expect(False, label, "process still running at the deadline")
        expect(code == 0, label, f"exit {code}, stderr {output(stderr)[:180]!r}")
        expect(time.monotonic() <= finish, label, "process finished after the deadline")
        body = output(stdout)
    verified = json_object(body, "prepare-upgrade stdout")
    return private_file(root / "upgrade-receipt.json", body), verified


def apply_mapping(bog, deadline, name, project, seconds):
    finish = stage_deadline(deadline, seconds)
    route = project_path(project, "ocsf-mappings")
    request(bog, finish, name, "PUT", route, 202, body=json.dumps(MAPPING), content_type=JSON)
    path = route + "/status"
    while True:
        _, body = request(bog, finish, name, "GET", path, 200)
        state = json_object(body, f"GET {path}").get("state")
        if state == "ready":
            return
        pause = min(0.05, finish - time.monotonic())
        expect(state == "building" and pause > 0, f"GET {path} to report ready within {seconds}s",
               f"state {state!r}")
        time.sleep(pause)


def records(body, label):
    try:
        return [json.loads(line.decode("utf-8")) for line in body.splitlines()]
    except (ValueError, RecursionError):
        expect(False, f"{label} to return UTF-8 NDJSON", repr(body[:120]))


def check_row(actual, wanted, label):
    if actual != wanted:
        expect(False, f"{label} to preserve timestamp {wanted['ts']} and the exact raw line",
               query_difference(wanted, actual))


def walk(bog, deadline, name, project, limit, ledger, count):
    expected_rows = iter(ledger)
    params = {"page": 1, "limit": limit}
    seen = set()
    index = 0
    label = f"{project_path(project, 'query')} snapshot"
    while True:
        fields, body = request(bog, deadline, name, "GET", timed_path(project, "query", **params), 200)
        for actual in records(body, label):
            expect(index < count, f"{label} to contain {count} acknowledged rows",
                   f"an extra row at position {index + 1}")
            check_row(actual, next(expected_rows), f"{label} row {index + 1}")
            index += 1
        cursors = [value for key, value in fields if key.lower() == "bog-next-cursor"]
        if not cursors:
            break
        expect(len(cursors) == 1 and cursors[0] and cursors[0] not in seen,
               f"{label} to advance to a new Bog-Next-Cursor", "an empty, repeated, or ambiguous cursor")
        seen.add(cursors[0])
        params = {"cursor": cursors[0], "limit": limit}
    expect(index == count, f"{label} to contain {count} acknowledged rows", f"{index} rows")
    remaining(deadline, f"{label} to finish")


def check_events(bog, deadline, name, project, ledger):
    path = timed_path(project, "events", class_uid=3002, **{"user.name": "ana"})
    _, body = request(bog, deadline, name, "GET", path, 200)
    label = project_path(project, "events")
    actual = records(body, label)
    expect(len(actual) == len(ledger), f"{label} to return {len(ledger)} mapped rows", f"{len(actual)} rows")
    for i, (item, wanted) in enumerate(zip(actual, ledger), 1):
        row_label = f"{label} row {i}"
        expect(isinstance(item, dict), f"{row_label} to be an object", repr(item)[:120])
        check_row({key: item.get(key) for key in wanted}, wanted, row_label)
        event = item.get("event")
        user = event.get("user") if isinstance(event, dict) else None
        expect(isinstance(user, dict) and user.get("name") == "ana"
               and type(event.get("class_uid")) is int and event["class_uid"] == 3002
               and type(event.get("status_id")) is int and event["status_id"] == 1,
               f"{row_label} to project class_uid=3002, user.name=ana and status_id=1", repr(event)[:160])
