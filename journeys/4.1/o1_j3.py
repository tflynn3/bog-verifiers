"""Keep raw search available during partial OCSF recovery after a full-disk restart."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from common import (Page, bounded_disk, config, decode, exact_body, exact_rows, fill, html_state,
                    ingest, json_object, request, row, search_path, serving, status_html, status_json,
                    wait_ready)


def project_a_line(i):
    if i % 2:
        return f"worker INFO job={i} queue=q{i % 4}"
    return f'192.0.2.{i} - - [02/Jan/2026:00:00:{i:02d} +0000] "GET /items/{i} HTTP/1.1" 200 123'


def journey(args, bog: Bog):
    rows = {
        "a": [row(i, project_a_line(i)) for i in range(1, 25)],
        "b": [row(i, f"kernel: eth0 link up seq={i}") for i in range(1, 25)],
    }
    events_a, events_b = (search_path(project, "events", class_uid=4002) for project in rows)
    with bounded_disk(bog) as filler:
        config(bog, list(rows), {"ops": {project: ["send", "search"] for project in rows}})
        with serving(bog):
            for project, records in rows.items():
                ingest(bog, project, records, width=192)

        fill(filler)
        with serving(bog):
            try:
                for project, records in rows.items():
                    response = request(bog, "GET", search_path(project, "query"), "ops")
                    exact_rows(response[2], records, f"project {project} raw search after full-disk restart")
                response = request(bog, "GET", events_a, "ops", status=503)
                exact_body(response[2], b"event index unavailable\n", "project a event search while disk-full")
                response = request(bog, "GET", events_b, "ops")
                exact_body(response[2], b"", "project b event search while disk-full")

                status_json(json_object(request(bog, "GET", "/statusz", "ops")),
                            writes="disk_full", raw="ready", events="partial", free=False)
                text = status_html(Page(decode(request(bog, "GET", "/", "ops"))))
                html_state(text, "Raw search", "Ready")
                html_state(text, "OCSF search", "Available in some projects")
            finally:
                filler.unlink(missing_ok=True)

            wait_ready(bog, searches=True)
            response = request(bog, "GET", events_a, "ops")
            exact_rows(response[2], rows["a"][1::2], "project a recovered event search", class_uid=4002)
            response = request(bog, "GET", events_b, "ops")
            exact_body(response[2], b"", "project b event search after recovery")


if __name__ == "__main__":
    run(journey, timeout=100, cleanup=False)
