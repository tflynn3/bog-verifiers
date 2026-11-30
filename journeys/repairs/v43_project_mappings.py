"""Exercise the frozen Bog 4.3 per-project mappings journey."""

import json
import os
import sys
import time
from pathlib import Path
from urllib.parse import urlencode

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(JOURNEYS), str(JOURNEYS / "4.3")]
from common import PROJECTS, QUERY, RAW_QUERY, check_query, project_request, serving, stamp
from lib import JourneyFailed, expect, run

AUTH = {"Authorization": "Basic cWE6cHc="}  # qa:pw
STATUS = {"alpha": 1, "beta": 2}
EVENT_FILTER = {**QUERY, "class_uid": 3002, "user.name": "ana"}
PATTERN = r"^lab login user=(?P<u>[a-z]+) ip=(?P<ip>[^ ]+)$"
IPS = ("192.0.2.7", "192.0.2.8")
ROWS = [{"ts": stamp(n), "line": f"lab login user=ana ip={ip}"} for n, ip in enumerate(IPS, 1)]


def ingest(bog, project, row):
    path = f"/projects/{project}/ingest"
    status, _, body = bog.request("POST", path, json.dumps(row) + "\n",
                                  {**AUTH, "Content-Type": "application/x-ndjson"}, timeout=2)
    expect(status == 204, f"POST {path} to return HTTP 204", f"HTTP {status}, body {body[:100]!r}")


def check_events(bog, project, count, timeout, *, status_filter=None):
    params = dict(EVENT_FILTER)
    label = f"GET /projects/{project}/events"
    if status_filter is not None:
        params["status_id"] = status_filter
        label += f" with status_id={status_filter}"
    route = "events?" + urlencode(params, safe=":")
    status, _, body = project_request(bog, project, route, timeout=timeout)
    expect(status == 200, f"{label} to return HTTP 200", f"HTTP {status}, body {body[:120]!r}")
    try:
        records = [json.loads(line) for line in body.decode("utf-8").splitlines() if line.strip()]
    except (ValueError, RecursionError):
        expect(False, f"{label} to return valid UTF-8 NDJSON", repr(body[:120]))
    expect(len(records) == count, f"{label} to return {count} rows", f"{len(records)} rows")
    for n, (record, row, ip) in enumerate(zip(records, ROWS, IPS), 1):
        expected = f"{label} row {n}"
        expect(isinstance(record, dict) and all(record.get(key) == value for key, value in row.items()),
               f"{expected} to preserve {row!r}", repr(record)[:180])
        for path, wanted in (("class_uid", 3002), ("user.name", "ana"),
                             ("src_endpoint.ip", ip), ("status_id", STATUS[project])):
            actual = record.get("event")
            for key in path.split("."):
                actual = actual.get(key) if isinstance(actual, dict) else None
            expect(type(actual) is type(wanted) and actual == wanted,
                   f"{expected} event.{path} to be {wanted!r}", repr(actual)[:120])


def events_until(bog, count, *, filtered=False):
    deadline = time.monotonic() + 10
    expected = "both projects to return their expected event rows within 10s"
    failure = None
    while time.monotonic() < deadline:
        try:
            for project in PROJECTS:
                status = STATUS[project]
                cases = ((count, status), (0, 3 - status)) if filtered else ((count, None),)
                for wanted, status_filter in cases:
                    remaining = deadline - time.monotonic()
                    expect(remaining > 0, expected, "deadline expired")
                    check_events(bog, project, wanted, min(2, remaining), status_filter=status_filter)
            if time.monotonic() <= deadline:
                return
        except JourneyFailed as exc:
            failure = exc
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    if failure is not None:
        raise failure
    expect(False, expected, "no timely matching responses")


def journey(args, bog):
    work = Path(args.workdir).resolve()
    bog.data_dir.mkdir(mode=0o700)
    bog.data_dir.chmod(0o700)
    config_path = work / "projects.json"
    config = {"projects": PROJECTS, "accounts": {"qa": {"password": "pw", "grants": {
        project: ["send", "search"] for project in PROJECTS
    }}}}
    fd = os.open(config_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump(config, stream)
    bog.extra_args = ["-project-config", str(config_path)]
    with serving(bog):
        for project in PROJECTS:
            ingest(bog, project, ROWS[0])
        for project in PROJECTS:
            check_events(bog, project, 0, 2)

    options = {}
    for project in PROJECTS:
        mapping_path = work / f"{project}-mappings.json"
        rule = {"class_uid": 3002, "pattern": PATTERN, "fields": {
            "user.name": "${u}", "src_endpoint.ip": "${ip}", "status_id": STATUS[project],
        }}
        mapping_path.write_text(json.dumps({"mappings": [rule]}), encoding="utf-8")
        options[project] = {"ocsf_mappings": str(mapping_path)}
    config["project_options"] = options
    config_path.write_text(json.dumps(config), encoding="utf-8")

    with serving(bog):
        events_until(bog, 1)
        for project in PROJECTS:
            ingest(bog, project, ROWS[1])
        events_until(bog, 2, filtered=True)
        for project in PROJECTS:
            check_query(bog, project, RAW_QUERY, ROWS, 2)


if __name__ == "__main__":
    run(journey, timeout=85, cleanup=False)
