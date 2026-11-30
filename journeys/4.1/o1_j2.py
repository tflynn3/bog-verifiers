"""Show disk-full refusal and resumed writes without losing acknowledged rows."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from common import (DISK_FULL, Page, bounded_disk, config, decode, exact_body, exact_rows, fill,
                    html_state, ingest, json_object, request, row, search_path, serving, status_html,
                    status_json, wait_ready)


def journey(args, bog: Bog):
    rows = [row(i, f"worker INFO job={i} queue=dispatch latency_ms={10 * i}") for i in range(1, 4)]
    query = search_path("a", "query")
    with bounded_disk(bog) as filler:
        config(bog, ["a"], {"ops": {"a": ["send", "search"]}})
        with serving(bog):
            ingest(bog, "a", rows[:1], width=128)
            status_json(json_object(request(bog, "GET", "/statusz", "ops")), writes="ready", free=True)

            try:
                fill(filler)
                refused = ingest(bog, "a", rows[1:2], width=128, status=503)
                exact_body(refused, b"disk full\n", "disk-full ingest")
                text = status_html(Page(decode(request(bog, "GET", "/", "ops"))))
                expect(DISK_FULL in text, f"Installation status to show {DISK_FULL!r}", repr(text[:200]))
                html_state(text, "Raw search", "Ready")
                html_state(text, "OCSF search", "Ready")
                status_json(json_object(request(bog, "GET", "/statusz", "ops")),
                            writes="disk_full", raw="ready", events="ready", free=False)
                exact_rows(request(bog, "GET", query, "ops")[2], rows[:1], "raw search while the disk is full")
            finally:
                filler.unlink(missing_ok=True)

            ingest(bog, "a", rows[2:], width=128)
            wait_ready(bog, searches=False)
            exact_rows(request(bog, "GET", query, "ops")[2], rows[::2], "raw search after writes resume")


if __name__ == "__main__":
    run(journey, timeout=80, cleanup=False)
