"""Expand earliest examples and verify that search grants scope discovery."""

from shared import changes, configure, ingest, row, serving
from findings import Finding, check_findings, check_examples
from lib import Bog, run


def http_line(s):
    return f'192.0.2.{s} - - [02/Jan/2026:00:00:00 +0000] "GET /checkout/{s} HTTP/1.1" 503 {s}'


def queue_line(s):
    return f'queue lease expired shard={s} note="retry & wait"'


def http_fields(s):
    return {
        "class_uid": "4002",
        "http_request.http_method": "GET",
        "http_request.url.path": f"/checkout/{s}",
        "http_response.code": "503",
        "src_endpoint.ip": f"192.0.2.{s}",
    }


def journey(args, bog: Bog):
    projects = {
        "edge": [row(s, http_line(s)) for s in range(60, 63)],
        "api": [row(s, http_line(s)) for s in range(65, 68)] + [row(s, queue_line(s)) for s in range(72, 77)],
        "hidden": [row(s, http_line(s)) for s in range(1, 6)] + [row(69, queue_line(69))],
    }
    configure(args, bog, list(projects), {
        "writer": {p: ["send"] for p in projects},
        "reader": {p: ["search"] for p in ("edge", "api")},
        "auditor": {p: ["search"] for p in projects},
    })
    http = Finding("/checkout/", "New", (0, 6), (("edge", 0, 3, 60), ("api", 0, 3, 65)),
                   alternative_labels=("HTTP", "Common Log Format"))
    queue = Finding("queue lease expired", "New", (0, 5), (("api", 0, 5, 72),))
    auditor_queue = Finding(queue.shape, "New", (0, 6), (("hidden", 0, 1, 69), ("api", 0, 5, 72)))
    with serving(args, bog):
        for project, rows in projects.items():
            ingest(args, bog, project, "writer", rows)

        reader = check_findings(changes(args, bog, "reader"), projects, (http, queue))
        raw_lines = {record["line"] for rows in projects.values() for record in rows}
        check_examples(reader[http.shape], {"edge": (http_line(60), http_fields(60)),
                                            "api": (http_line(65), http_fields(65))}, raw_lines, projects)
        check_examples(reader[queue.shape], {"api": (queue_line(72), None)}, raw_lines, projects)

        check_findings(changes(args, bog, "auditor"), projects, (auditor_queue,))
        changes(args, bog, "writer", status=403)
        changes(args, bog, None, status=401)


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
