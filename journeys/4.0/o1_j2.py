"""Reject invalid shared startup and preserve the standalone route contract."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from common import (BOUNDS, challenge, config, ingest, project, rejected_launch, request, row, rows,
                    serving, with_params)


def journey(args, bog: Bog):
    grants = ["send", "search", "export"]
    config(bog, ["a"], {"ana": {"a": grants}})
    with serving(bog):
        challenge(request(bog, "GET", "/", status=401))
        routes = {
            "POST": ("/ingest", "/timeline/report", "/backups"),
            "GET": ("/query", "/events", "/tail", "/timeline", "/timeline/watch",
                    "/statusz", "/ready", "/checkpointz", "/metrics"),
        }
        for method, paths in routes.items():
            for path in paths:
                request(bog, method, path, "ana", status=404)
        path = project("a", "query")
        _, headers, _ = request(bog, "POST", path, "ana", status=405)
        allow = headers.get("allow", "")
        expect({"GET", "DELETE"} <= {method.strip() for method in allow.split(",")},
               "POST /projects/a/query to advertise GET and DELETE in Allow", f"Allow {allow!r}")
        request(bog, "DELETE", path, "ana", status=400)

    rejected_launch(bog, "0.0.0.0", "a non-loopback listener")
    config(bog, ["a"], {"ana": {"missing": grants}})
    rejected_launch(bog, "127.0.0.1", "a grant for an undeclared project")

    standalone = Bog(args.bog, args.workdir, name="standalone")
    record = row(1, "standalone")
    with serving(standalone):
        ingest(standalone, "/ingest", [record])
        rows(request(standalone, "GET", with_params("/query", BOUNDS), status=200), [record])
        request(standalone, "POST", "/query", status=405)
        request(standalone, "DELETE", "/query", status=400)


if __name__ == "__main__":
    run(journey, timeout=105, cleanup=False)
