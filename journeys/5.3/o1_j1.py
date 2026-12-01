"""Preview a bounded sample under a search grant without installing its rules."""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from mappings import (JSON_HEADERS, TOTAL_SECONDS, account, check_deadline, check_rows,
                      check_search, configure, event_record, ingest, parse_json, project_path,
                      record, request, rules, serving, timed_path)


def journey(args, bog: Bog):
    deadline = check_deadline(args)
    configure(bog, Path(args.workdir).resolve(), {
        "writer": account("writer", {"a": ["send"], "b": ["send"]}),
        "analyst": account("analyst", {"a": ["search"]}),
    }, ["a", "b"])
    rows = [
        record(0, "login user=ana ip=192.0.2.7"),
        record(1, "login user=li ip=bad"),
        record(2, "worker queued"),
        record(3, "login user=jo ip=192.0.2.8"),
    ]
    candidate = rules(r"^login user=(?P<u>[^ ]+) ip=(?P<i>[^ ]+)$", 1,
                      **{"src_endpoint.ip": "${i}"})
    with serving(bog, deadline):
        ingest(bog, deadline, "writer", "a", rows)
        ingest(bog, deadline, "writer", "b", [record(0, "login user=other ip=192.0.2.9")])
        for name, project, status in (("analyst", "a", 200), ("writer", "a", 403), ("analyst", "b", 403)):
            path = timed_path(project, "ocsf-mappings/preview", 0, 4, limit=3)
            body, _ = request(bog, deadline, name, "POST", path, status,
                              body=json.dumps(candidate), headers=JSON_HEADERS)
            if status == 200:
                label = f"POST {path}"
                preview = parse_json(body, label)
                for field, value in (("examined", 3), ("mapped", 1), ("unmapped", 2)):
                    actual = preview.get(field)
                    expect(type(actual) is int and actual == value, f"{label} to report {field}={value}",
                           repr(actual)[:100])
                check_rows(preview.get("rows"), [
                    event_record(rows[0], "ana", 1, src_endpoint={"ip": "192.0.2.7"}),
                    dict(rows[1], event=None),
                    dict(rows[2], event=None),
                ], label, exact_event=True)

        check_search(bog, deadline, "analyst", timed_path("a", "events", 0, 4, class_uid=3002), [])
        request(bog, deadline, "analyst", "POST", project_path("a", "query"), 405)


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS)
