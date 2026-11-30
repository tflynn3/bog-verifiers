"""Verify that followed logs use their project's current OCSF mappings."""

import json
import sys
import time
from pathlib import Path
from urllib.parse import urlencode

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(JOURNEYS), str(JOURNEYS / "4.3")]
from common import PROJECTS, QUERY, RAW_QUERY, check_query, configure, project_request, serving, stamp
from lib import JourneyFailed, expect, run

EVENT_FILTER = {**QUERY, "class_uid": 3002, "user.name": "ana"}
ROWS = [{"ts": stamp(n), "line": f"{stamp(n)} lab login user=ana"} for n in (1, 2)]


def write_mapping(path, status_id):
    rule = {
        "class_uid": 3002,
        "pattern": r"^[^ ]+ lab login user=(?P<u>[a-z]+)$",
        "fields": {"user.name": "${u}", "status_id": status_id},
    }
    path.write_text(json.dumps({"mappings": [rule]}), encoding="utf-8")


def check_events(bog, project, rows, status_id, timeout, *, status_filter=None):
    params = dict(EVENT_FILTER)
    label = f"GET /projects/{project}/events"
    if status_filter is not None:
        params["status_id"] = status_filter
        label += f" with status_id={status_filter}"
    status, _, body = project_request(bog, project, "events?" + urlencode(params, safe=":"), timeout=timeout)
    expect(status == 200, f"{label} to return HTTP 200", f"HTTP {status}, body {body[:120]!r}")
    try:
        records = [json.loads(line) for line in body.decode("utf-8").split("\n") if line.strip()]
    except (ValueError, RecursionError):
        expect(False, f"{label} to return valid UTF-8 NDJSON", repr(body[:120]))
    expect(len(records) == len(rows), f"{label} to return {len(rows)} rows", f"{len(records)} rows")
    for index, (record, row) in enumerate(zip(records, rows), 1):
        expected = f"{label} row {index}"
        expect(isinstance(record, dict) and all(record.get(key) == value for key, value in row.items()),
               f"{expected} to preserve {row!r}", repr(record)[:180])
        event = record.get("event")
        expect(isinstance(event, dict), f"{expected} to contain an event object", repr(event)[:120])
        user = event.get("user")
        for field, actual, wanted in (
            ("class_uid", event.get("class_uid"), 3002),
            ("user.name", user.get("name") if isinstance(user, dict) else None, "ana"),
            ("status_id", event.get("status_id"), status_id),
        ):
            expect(type(actual) is type(wanted) and actual == wanted,
                   f"{expected} event.{field} to be {wanted!r}", repr(actual)[:120])


def check_until(bog, alpha_rows, status_id, *, check_old_status=False):
    deadline = time.monotonic() + 10
    expected = "both projects to return their expected raw and event rows within 10s"

    def request_timeout():
        remaining = deadline - time.monotonic()
        expect(remaining > 0, expected, "deadline expired")
        return min(2, remaining)

    while True:
        try:
            check_query(bog, "alpha", RAW_QUERY, alpha_rows, request_timeout())
            check_query(bog, "beta", RAW_QUERY, ROWS[:1], request_timeout())
            check_events(bog, "alpha", alpha_rows, status_id, request_timeout())
            if check_old_status:
                check_events(bog, "alpha", [], status_id, request_timeout(), status_filter=1)
            check_events(bog, "beta", [], status_id, request_timeout())
            expect(time.monotonic() <= deadline, expected, "deadline expired")
            return
        except JourneyFailed:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(0.1, remaining))


def journey(args, bog):
    work = Path(args.workdir).resolve()
    logs = {project: work / f"{project}.log" for project in PROJECTS}
    for path in logs.values():
        path.write_text(ROWS[0]["line"] + "\n", encoding="utf-8")
    mapping = work / "alpha-mappings.json"
    write_mapping(mapping, 1)
    options = {project: {"follow_files": [str(path)]} for project, path in logs.items()}
    options["alpha"]["ocsf_mappings"] = str(mapping)
    configure(bog, options)

    with serving(bog):
        check_until(bog, ROWS[:1], 1)

    write_mapping(mapping, 2)
    with serving(bog):
        with logs["alpha"].open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(ROWS[1]["line"] + "\n")
        check_until(bog, ROWS, 2, check_old_status=True)


if __name__ == "__main__":
    run(journey, timeout=80, cleanup=False)
