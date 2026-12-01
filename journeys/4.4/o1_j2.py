"""A file follower retries refused lines from the same source position."""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from limits import (configure, ndjson, poll, project_limits, read_rows, request, require_rows,
                    response_headers, row, search, serving, wire_request)

QUERY = search("/projects/a/query")
QUERY_ACTION = "GET /projects/a/query as team"


def query(bog, deadline=None):
    return read_rows(request(bog, "GET", QUERY, "team", deadline=deadline), QUERY_ACTION)


def journey(args, bog: Bog):
    source = Path(args.workdir).resolve() / "worker.log"
    source.touch()
    wanted = [row(1, "2026-01-02T00:00:01Z worker job=alpha started"),
              row(2, "2026-01-02T00:00:02Z worker job=beta finished")]
    configure(bog, {"a": {"write_concurrency": 1, "follow_files": [str(source)]}},
              {"team": {"a": ["send", "search"]}}, monitors=("ops",))
    body = ndjson(row(3, "held"))
    with serving(bog):
        start = time.monotonic()
        step, held = start + 3, start + 10
        with wire_request(bog, "POST", "/projects/a/ingest", "team", step,
                          body_length=len(body)) as sock:
            response_headers(sock, 100, step)
            with source.open("ab") as stream:
                stream.write("".join(record["line"] + "\n" for record in wanted).encode("ascii"))
            status_deadline = min(held, time.monotonic() + 4)

            def follower_refused():
                response = request(bog, "GET", "/statusz", "ops", deadline=status_deadline)
                limits = project_limits(response, "a", "writes")
                in_flight, refused = limits.get("in_flight"), limits.get("refused")
                ready = type(in_flight) is int and in_flight == 1 and type(refused) is int and refused >= 1
                return ready, f"in_flight={in_flight!r}, refused={refused!r}"

            poll(status_deadline, "project a writes in_flight=1 and refused>=1 within 4s", follower_refused)
            require_rows(query(bog, held), [], QUERY_ACTION)

        retry_deadline = time.monotonic() + 8

        def file_lines_committed():
            actual = query(bog, retry_deadline)
            return actual == wanted, f"{len(actual)} rows: {repr(actual)[:200]}"

        poll(retry_deadline, "both original file rows to commit in order within 8s", file_lines_committed)

    with serving(bog):
        require_rows(query(bog), wanted, QUERY_ACTION)
        time.sleep(2)
        require_rows(query(bog), wanted, QUERY_ACTION)


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
