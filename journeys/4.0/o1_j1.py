"""Grant project-scoped send access and recover exact acknowledged rows."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from common import (BOUNDS, challenge, config, ingest, no_logs, project, request, row, rows,
                    serving, with_params)


def journey(args, bog: Bog):
    config(bog, ["a", "b"], {
        "svc": {"a": ["send"]}, "ops": {"b": ["send"]},
        "reader": {"a": ["search"], "b": ["search"]},
    })
    original = {"a": row(1, "level=info request_id=r1 café"), "b": row(1, "kernel: eth0 link up")}
    denied = [row(1, "denied")]
    with serving(bog):
        ingest(bog, project("a", "ingest"), [original["a"]], "svc")
        ingest(bog, project("b", "ingest"), [original["b"]], "ops")
        ingest(bog, project("b", "ingest"), denied, "svc", status=403)
        ingest(bog, project("a", "ingest"), denied, "reader", status=403)
        challenge(ingest(bog, project("a", "ingest"), denied, status=401))
        challenge(ingest(bog, project("a", "ingest"), denied, "svc", status=401, secret="wrong"))
        for endpoint in ("query", "events", "tail", "export"):
            response = request(bog, "GET", project("a", endpoint), "svc", status=403)
            no_logs(response, original.values(), f"send-only access to /{endpoint} to disclose no log data")

    with serving(bog):
        for project_id, record in original.items():
            path = with_params(project(project_id, "query"), BOUNDS)
            rows(request(bog, "GET", path, "reader", status=200), [record])


if __name__ == "__main__":
    run(journey, timeout=70, cleanup=False)
