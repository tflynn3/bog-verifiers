"""Classify work-budget refusals and other GET failures in the histogram."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import encode_rows, expect_allow, ingest, request, row, search, serving
from metrics import histogram, poll_metrics

ROW = row(1, "worker[52] failed task=741 after 3 retries")


def journey(args, bog: Bog):
    bog.extra_args.append("-query-work-budget=1")
    with serving(args, bog) as deadline:
        ingest(bog, deadline, encode_rows([ROW]), 82)
        request(bog, deadline, "GET", search("query", contains="task=741"), 503,
                error=b"query work budget exhausted\n")
        request(bog, deadline, "GET", "/query", 400, error=b"missing start\n")
        headers, _ = request(bog, deadline, "POST", "/query", 405)
        expect_allow(headers, "POST /query", {"GET", "DELETE"})
        poll_metrics(bog, deadline, lambda metrics: histogram(metrics, [("query", "work_budget"), ("query", "other")]))


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
