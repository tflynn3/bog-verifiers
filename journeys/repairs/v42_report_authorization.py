"""Exercise the frozen Bog 4.2 shared report authorization journey."""

import html
import sys
from pathlib import Path

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(JOURNEYS), str(JOURNEYS / "4.2")]
from common import (PROJECTS, check_absent, disposition, grants, html_page, ingest,
                    report_form, request, search, serving, submit_report, timeline_rows)
from lib import expect, run


def no_attachment(response, case):
    kind, filename = disposition(response)
    expect(kind != "attachment", f"{case} without an attachment", repr((kind, filename)))


def journey(args, bog):
    rows = [(project, 1, f"{project} user=ana role=worker") for project in PROJECTS]
    fixtures = [line for _, _, line in rows]
    mixed = {"a": ("search", "export"), "b": ("search",), "c": ("export",)}
    path = search("user", "ana")
    with serving(args, bog, lead=grants("search", "export"), mixed=mixed):
        for project, second, line in rows:
            ingest(args, bog, project, [(second, line)], 62)

        lead_page = html_page(request(args, bog, "GET", path, "lead"))
        lead_entries = timeline_rows(lead_page, fixtures, rows)
        _, lead_choices = report_form(bog, path, lead_page, lead_entries)
        lead_indices = sorted(index for index, _ in lead_choices)
        expect(lead_indices == [0, 1, 2], "one lead selection control per project", repr(lead_indices))
        lead_tokens = dict(lead_choices)

        mixed_page = html_page(request(args, bog, "GET", path, "mixed"))
        mixed_entries = timeline_rows(mixed_page, fixtures, rows[:2])
        check_absent(mixed_page, "c", fixtures[2:])
        fields, mixed_choices = report_form(bog, path, mixed_page, mixed_entries)
        mixed_indices = [index for index, _ in mixed_choices]
        expect(mixed_indices == [0], "a selection control only for mixed's project a row", repr(mixed_indices))
        a_token = mixed_choices[0][1]

        for index in (1, 2):
            case = f"HTTP 403 for mixed's report with project {rows[index][0]}"
            response = submit_report(args, bog, "mixed", fields, a_token, lead_tokens[index], status=403)
            no_attachment(response, case)
            body = html.unescape(response[2].decode("utf-8", errors="replace"))
            expect(all(line not in body for line in fixtures), f"{case} without log text", repr(body[:160]))

        values = [value for name, value in fields if name == "value"]
        expect(values == ["ana"], "the report form to carry value=ana", repr(values))
        stale_fields = [(name, "nobody" if name == "value" else value) for name, value in fields]
        response = submit_report(args, bog, "mixed", stale_fields, a_token, status=409)
        no_attachment(response, "HTTP 409 for the stale selection")


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
