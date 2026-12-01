"""Fixtures and public HTTP checks for the Bog 5.3 journeys."""

import base64
import json
import os
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

from lib import JourneyFailed, expect

EPOCH = datetime(2026, 1, 1, tzinfo=timezone.utc)
CHECK_SECONDS = 110
TERM_SECONDS = 4
KILL_SECONDS = 2
TOTAL_SECONDS = CHECK_SECONDS + TERM_SECONDS + KILL_SECONDS
JSON_HEADERS = {"Content-Type": "application/json"}
NDJSON_HEADERS = {"Content-Type": "application/x-ndjson"}
LOGIN_PATTERN = r"^login (?P<u>[^ ]+)$"


def timestamp(offset):
    return (EPOCH + timedelta(seconds=offset)).isoformat(timespec="seconds").replace("+00:00", "Z")


def record(offset, line):
    return {"ts": timestamp(offset), "line": line}


def rules(pattern, status_id, **fields):
    return {"mappings": [{
        "class_uid": 3002,
        "pattern": pattern,
        "fields": {"user.name": "${u}", "status_id": status_id, **fields},
    }]}


def event_record(row, user, status_id, **fields):
    return {**row, "event": {
        "class_uid": 3002, "user": {"name": user}, "status_id": status_id, **fields,
    }}


def private_dir(path):
    path.mkdir(mode=0o700)
    path.chmod(0o700)
    return path


def private_json(path, value):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump(value, stream)
    return path


def account(name, grants, *, backup=False):
    return {"password": f"fixture-{name}", "grants": grants, **({"backup": True} if backup else {})}


def configure(bog, root, accounts, projects, startup=None):
    config = {"projects": projects, "accounts": accounts}
    if startup is not None:
        config["project_options"] = {project: {"ocsf_mappings": str(startup)} for project in projects}
    bog.data_dir = private_dir(root / "D")
    bog.extra_args = ["-project-config", str(private_json(root / "C", config))]


def check_deadline(args):
    return args.deadline - TERM_SECONDS - KILL_SECONDS


def remaining(deadline, expected):
    left = deadline - time.monotonic()
    expect(left > 0, expected, "deadline expired")
    return left


@contextmanager
def serving(bog, deadline, *, intermediate=False):
    try:
        bog.start(timeout=min(10, remaining(deadline, "Bog to start before the check deadline")),
                  create_data_dir=False)
        yield
        remaining(deadline, f"checks to finish within {CHECK_SECONDS}s elapsed")
        code = bog.stop(timeout=TERM_SECONDS)
        expect(code is not None, "Bog to be running when sent SIGTERM",
               f"process already exited with status {bog.proc.returncode}")
        if intermediate:
            remaining(deadline, f"the intermediate stop to finish within {CHECK_SECONDS}s elapsed")
    except BaseException as failure:
        if bog.proc is not None and bog.proc.poll() is None:
            try:
                bog.kill(timeout=KILL_SECONDS)
            except JourneyFailed as cleanup:
                if isinstance(failure, JourneyFailed):
                    raise JourneyFailed(f"{failure} (SIGKILL cleanup: {cleanup})") from None
                raise
        raise
    finally:
        # Keep a still-running child available for the runner's last cleanup attempt.
        if bog.proc is not None and bog.proc.poll() is not None:
            bog.proc = None


def http(bog, deadline, name, method, path, *, body=None, headers=None):
    token = base64.b64encode(f"{name}:fixture-{name}".encode("ascii")).decode("ascii")
    expected = f"{method} {path} as {name} to complete before its deadline"
    status, _, data = bog.request(
        method, path, body, {"Authorization": f"Basic {token}", **(headers or {})},
        timeout=remaining(deadline, expected),
    )
    completed = time.monotonic()
    expect(completed <= deadline, expected, f"HTTP {status} after the deadline")
    return status, data, completed


def request(bog, deadline, name, method, path, status, **kwargs):
    actual, data, completed = http(bog, deadline, name, method, path, **kwargs)
    expect(actual == status, f"{method} {path} as {name} to return HTTP {status}",
           f"HTTP {actual}, body {data[:160]!r}")
    return data, completed


def project_path(project, route):
    return f"/projects/{project}/{route}"


def timed_path(project, route, start, end, **params):
    query = urlencode({"start": timestamp(start), "end": timestamp(end), **params}, safe=":")
    return f"{project_path(project, route)}?{query}"


def ingest(bog, deadline, name, project, rows):
    body = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows)
    request(bog, deadline, name, "POST", project_path(project, "ingest"), 204,
            body=body, headers=NDJSON_HEADERS)


def apply(bog, deadline, name, project, mappings, status=202):
    _, completed = request(bog, deadline, name, "PUT", project_path(project, "ocsf-mappings"),
                           status, body=json.dumps(mappings), headers=JSON_HEADERS)
    return completed


def parse_json(body, label):
    try:
        value = json.loads(body.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        expect(False, f"{label} to return a JSON object", repr(exc))
    expect(isinstance(value, dict), f"{label} to return a JSON object", repr(value)[:160])
    return value


def mapping_status(bog, deadline, name, project):
    path = project_path(project, "ocsf-mappings/status")
    status, body, completed = http(bog, deadline, name, "GET", path)
    state = parse_json(body, f"GET {path}").get("state") if status == 200 else None
    return status, state, f"HTTP {status}, body {body[:160]!r}", completed


def poll_state(bog, deadline, name, project, expected_state, *, interval=0.05):
    path = project_path(project, "ocsf-mappings/status")
    observed = "no response before the deadline"
    while time.monotonic() < deadline:
        next_check = time.monotonic() + interval
        status, state, observed, completed = mapping_status(bog, deadline, name, project)
        if status == 200 and state == expected_state:
            return completed
        time.sleep(max(0, min(deadline, next_check) - time.monotonic()))
    expect(False, f"GET {path} to return HTTP 200 with state={expected_state} before its deadline", observed)


def check_rows(rows, wanted, label, *, exact_event=False):
    expect(isinstance(rows, list), f"{label} to return a list of rows", repr(rows)[:160])
    expect(len(rows) == len(wanted), f"{label} to return exactly {len(wanted)} rows", f"{len(rows)} rows")
    for i, (actual, expected) in enumerate(zip(rows, wanted), 1):
        row = f"{label} row {i}"
        expect(isinstance(actual, dict) and all(actual.get(key) == expected[key] for key in ("ts", "line")),
               f"{row} to preserve timestamp {expected['ts']} and line {expected['line']!r}", repr(actual)[:250])
        if "event" in expected:
            expect("event" in actual and event_matches(actual["event"], expected["event"], exact_event),
                   f"{row} to project {expected['event']!r}", repr(actual.get("event", "<missing>"))[:200])
        else:
            expect(actual.keys() == expected.keys(), f"{row} to contain only ts and line",
                   repr(list(actual))[:150])


def event_matches(actual, expected, exact):
    if isinstance(expected, dict):
        return (isinstance(actual, dict) and (not exact or actual.keys() == expected.keys())
                and all(event_matches(actual.get(key), value, exact) for key, value in expected.items()))
    return type(actual) is type(expected) and actual == expected


def check_search(bog, deadline, name, path, wanted):
    label = f"GET {path}"
    body, _ = request(bog, deadline, name, "GET", path, 200)
    try:
        rows = [json.loads(line) for line in body.decode("utf-8").splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{label} to return valid UTF-8 NDJSON", repr(exc))
    check_rows(rows, wanted, label)
