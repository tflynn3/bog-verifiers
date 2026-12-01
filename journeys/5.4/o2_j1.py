"""Follow a count to the newest original lines under current project grants."""

import re
import sys
from collections import Counter
from datetime import timedelta
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from timeline_view import (PROJECTS, T, SharedTimeline, cell_link, count_fields, count_path, count_table,
                           instant, page_of, rfc3339, row, timestamps, visible)

MAPPINGS = {"mappings": [{
    "class_uid": 3002,
    "pattern": "^auth user=(?P<u>[^ ]+) result=(?P<s>[12]) ",
    "fields": {"user.name": "${u}", "status_id": "${s}"},
}]}
PROJECT_NAME = re.compile(r"\b(api|web|private)\b")


def fixture(n, ms, project, result=2):
    raw = f"auth user=u{n} result={result} trace={n} note=<café & retry>" + "  "
    return project, row(T + timedelta(milliseconds=ms), raw)


def check_lines(page, wanted):
    # Find the innermost visible scope containing each raw line. Its surrounding
    # row or card must associate that line with one timestamp and one project.
    displays = {}
    scopes = Counter()
    for node in reversed(page.nodes):
        if node in scopes or not visible(node):
            continue
        lines = [line for line in node.text.splitlines() if "auth " in line]
        if len(lines) == 1:
            displays[node] = lines[0]
            scopes.update(node.ancestors())

    actual = []
    result_rows = set()
    for display in page.nodes:
        if display not in displays:
            continue
        raw = displays[display]
        result_row = next((node for node in display.ancestors() if node.tag == "tr"), None)
        if result_row is not None:
            result_rows.add(result_row)
        entry = (set(), set(), raw)
        for scope in display.ancestors():
            if scope.tag in {"main", "body", "html", "document"} or scopes[scope] > 1:
                break
            metadata = scope.text.replace(raw, "")
            projects = set(PROJECT_NAME.findall(metadata))
            times = {instant(value) for value in timestamps(scope)}
            entry = (projects, times, raw)
            if len(projects) == len(times) == 1:
                break
        actual.append(entry)

    tables = {next((node for node in result.ancestors() if node.tag == "table"), None)
              for result in result_rows}
    tables.discard(None)
    for node in page.nodes:
        if node.tag == "tr" and visible(node) and node not in result_rows:
            table = next((part for part in node.ancestors() if part.tag == "table"), None)
            if table in tables and any(getattr(cell, "tag", None) == "td" for cell in node.parts):
                expect(False, "every drill-down data row to contain an original line", repr(node.text[:160]))

    expect(len(actual) == len(wanted), f"exactly {len(wanted)} original lines",
           f"{len(actual)} lines")
    for i, ((projects, times, raw), (project, record)) in enumerate(zip(actual, wanted), 1):
        ts = instant(record["ts"])
        expect((projects, times, raw) == ({project}, {ts}, record["line"]),
               f"line {i} from {project} at {record['ts']} with raw text {record['line']!r}",
               f"projects {sorted(projects)!r}, timestamps {list(times)!r}, raw text {raw!r}")


def journey(args, bog: Bog):
    site = SharedTimeline(bog, seconds=55, exchange=3, mappings=MAPPINGS, web_reader=True)
    entries = [fixture(n, 60_000 + 100 * n, "api" if n < 102 else "web") for n in range(103)]
    entries.extend((fixture(103, 71_000, "web", 1), fixture(104, 120_000, "api"),
                    fixture(105, 72_000, "private")))
    with site.serving():
        for project in PROJECTS:
            site.ingest(project, (record for name, record in entries if name == project))

        status_path = count_path(count_fields(180, 3002, "status_id"))
        page = page_of(site.request("GET", status_path))
        cells = count_table(page, 3, {"1": [0, 1, 0], "2": [0, 103, 1]})
        lines = cell_link(site, page, status_path, cells["2"][1], 103)
        page = page_of(site.request("GET", lines))
        expect("Showing newest 100 of 103" in " ".join(page.root.text.split()),
               "the drill-down to say 'Showing newest 100 of 103'", repr(page.root.text[:250]))
        check_lines(page, entries[3:103])

        target = urlsplit(lines)
        params = parse_qsl(target.query, keep_blank_values=True)
        expect(sum(key == "end" for key, _ in params) == 1,
               "the drill-down link to have one editable end bound", repr(target.query))
        end = rfc3339(T + timedelta(milliseconds=60_300))
        narrowed = target.path + "?" + urlencode([(key, end if key == "end" else value) for key, value in params])
        check_lines(page_of(site.request("GET", narrowed)), entries[:3])
        check_lines(page_of(site.request("GET", lines, "s")), entries[102:103])

        project_path = count_path(count_fields(180, 3002))
        page = page_of(site.request("GET", project_path))
        cells = count_table(page, 3, {"api": [0, 102, 1], "web": [0, 2, 0]})
        api_lines = cell_link(site, page, project_path, cells["api"][1], 102)
        site.request("GET", api_lines, "s", status=403)
        site.request("GET", lines, None, status=401)


if __name__ == "__main__":
    run(journey, cleanup=False)
