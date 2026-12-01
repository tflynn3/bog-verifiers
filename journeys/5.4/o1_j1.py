"""Compare exact shared HTTP Activity counts through the timeline form."""

import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from timeline_view import (COUNTS, T, TIMELINE, SharedTimeline, count_fields, count_path, count_table,
                           counts_form, page_of, row)


def journey(args, bog: Bog):
    site = SharedTimeline(bog, seconds=55, exchange=3)
    fixtures = {
        "api": [(-1, 503), (0, 200), (60, 503), (60, 503), (180, 503)],
        "web": [(59, 503), (60, 200)],
        "private": [(60, 418)],
    }
    with site.serving():
        for project, events in fixtures.items():
            rows = [row(T + timedelta(seconds=second),
                        f'192.0.2.9 - - [02/Jan/2026:00:00:00 +0000] "GET /v1/items HTTP/1.1" {code} 12')
                    for second, code in events]
            if project == "api":
                rows.append(row(T + timedelta(seconds=90), "cache refreshed"))
            site.ingest(project, rows)

        home = page_of(site.request("GET", "/"))
        timeline_path = site.follow(home, "/", "Incident timeline", TIMELINE)
        timeline = page_of(site.request("GET", timeline_path))
        form_path = site.follow(timeline, timeline_path, "Event counts", COUNTS)
        form = page_of(site.request("GET", form_path))
        fields = count_fields(180)
        path = counts_form(site, form, form_path, fields)
        count_table(page_of(site.request("GET", path)), 3, {"api": [1, 2, 0], "web": [1, 1, 0]})

        by_code = counts_form(site, form, form_path, {**fields, "group": "http_response.code"})
        count_table(page_of(site.request("GET", by_code)), 3, {"200": [1, 1, 0], "503": [1, 2, 0]})

        site.request("GET", count_path({**fields, "step": "0"}), status=400)
        site.request("GET", path, None, status=401)
        site.request("GET", path, "w", status=403)
        site.request("POST", path, status=405)
        site.request("PATCH", "/projects/api/query", status=405)


if __name__ == "__main__":
    run(journey, cleanup=False)
