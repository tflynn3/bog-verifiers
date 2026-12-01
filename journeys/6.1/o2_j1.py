"""Count OCSF events in quiet shared history and open the exact original rows."""

import base64
import sys
import time
from collections import Counter
from pathlib import Path
from urllib.parse import urlencode, urljoin, urlsplit

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOURNEYS))
sys.path.append(str(JOURNEYS / "5.4"))
from lib import Bog, expect, run
from packed import (NDJSON, disk_bytes, encode_rows, private_workspace, records, remaining, request,
                    same_timestamp, shutdown, timestamp, wait_for, watch_peak)
from timeline_view import count_path, count_table, elements, number, page_of, private_json, table_rows, timestamps, visible


PROJECTS = ("alpha", "beta", "hidden")
SEARCHABLE = PROJECTS[:2]
ROW_COUNT = 20_000
BATCH = 1000
OVERRIDES = {"alpha": {0, 10_000}, "beta": {9_999, 10_000}}
PASSWORD = "release-6.1-fixture"


def configuration(path):
    accounts = {
        "sender": {"password": PASSWORD, "grants": {project: ["send"] for project in PROJECTS}},
        "reader": {"password": PASSWORD, "grants": {project: ["search"] for project in SEARCHABLE}},
    }
    private_json(path, {"projects": PROJECTS, "accounts": accounts})


def authorization(account):
    encoded = base64.b64encode(f"{account}:{PASSWORD}".encode("ascii")).decode("ascii")
    return {"Authorization": f"Basic {encoded}"}


def fixture(project, j):
    if project == "alpha" and j == 10_001:
        j = 10_000
    ts = timestamp(6 * j)
    if j in OVERRIDES[project]:
        outcome, user = "Failed", "ana"
    else:
        outcome = "Failed" if j % 2 == 0 else "Accepted"
        user = f"ops{j % 512}"
    octet_b, octet_c = divmod(j, 256)
    sport = 20_000 + (7919 * j) % 40_000
    line = (f"Jan 2 {ts[11:19]} {project} sshd[{1000 + j}]: {outcome} password for {user} "
            f"from 10.1.{octet_b}.{octet_c} port {sport} ssh2")
    return {"ts": ts, "line": line}


def seed(bog, deadline):
    headers = {**authorization("sender"), **NDJSON}
    submitted = {}
    for project in SEARCHABLE:
        submitted[project] = 0
        for first in range(0, ROW_COUNT, BATCH):
            body = encode_rows(fixture(project, j) for j in range(first, first + BATCH))
            request(bog, deadline, "POST", f"/projects/{project}/ingest", 204, body=body, headers=headers)
            submitted[project] += len(body)
    acknowledged, _ = request(bog, deadline, "POST", "/projects/hidden/ingest", 204,
                              body=encode_rows([fixture("alpha", 0)]), headers=headers)
    return acknowledged, submitted


def await_packed(bog, acknowledged, submitted):
    deadline = acknowledged + 25
    expected = (f"within 25s of the final ingest HTTP 204, du at most 2 MiB and below both "
                f"submitted NDJSON sizes {submitted!r}")

    def sample():
        size, observed = disk_bytes(bog.data_dir, deadline, expected)
        return size is not None and size <= 2 * 1024 * 1024 and size < min(submitted.values()), observed

    wait_for(deadline, expected, sample)


def drill_down_path(bog, source, page, cell):
    links = [node.attrs["href"] for node in elements(page, "a")
             if cell in node.ancestors() and number(node) == "2" and node.attrs.get("href")]
    expect(len(links) == 1, "one drill-down link in alpha's second count cell", f"{len(links)} links")
    target = urlsplit(urljoin(bog.base + source, links[0]))
    expect(target.scheme == "http" and target.netloc == urlsplit(bog.base).netloc,
           "alpha's drill-down link to target the Bog listener", repr(links[0])[:160])
    return target.path + ("?" + target.query if target.query else "")


def check_drill_down(page, wanted):
    displays = []
    scopes = Counter()
    for node in reversed(page.nodes):
        if node not in scopes and visible(node) and "sshd[" in node.text:
            displays.append(node)
            scopes.update(node.ancestors())
    expect(len(displays) == 2, "exactly two displayed OpenSSH originals in alpha's drill-down",
           f"{len(displays)} line displays")

    result_rows = set()
    for display in displays:
        lines = [line for line in display.text.split("\n") if "sshd[" in line]
        expect(lines == [wanted["line"]], f"the exact alpha original {wanted['line']!r}", repr(lines)[:240])
        found = set()
        for scope in display.ancestors():
            if scopes[scope] > 1 or scope.tag in {"main", "body", "html", "document"}:
                break
            found = set(timestamps(scope))
            if found:
                break
        expect(found and all(same_timestamp(value.replace(" UTC", "Z").replace(" ", "T"), wanted["ts"])
                             for value in found),
               f"each original to show its timestamp {wanted['ts']}", repr(sorted(found)))
        result_row = next((scope for scope in display.ancestors() if scope.tag == "tr"), None)
        if result_row is not None:
            result_rows.add(result_row)

    tables = {next((node for node in row.ancestors() if node.tag == "table"), None) for row in result_rows}
    tables.discard(None)
    if tables:
        rows = [cells for table in tables for cells in table_rows(page, table)
                if any(cell.tag == "td" for cell in cells)]
        expect(len(rows) == 2, "exactly two result rows in alpha's drill-down", f"{len(rows)} data rows")


def searches(bog):
    deadline = time.monotonic() + 20
    headers = authorization("reader")

    def get(path):
        return request(bog, deadline, "GET", path, 200, headers=headers)[1]

    filters = {"class_uid": "3002", "status_id": "2"}
    fields = dict(start=timestamp(0), end=timestamp(120_000), step="60", group="project", **filters)
    count_table(page_of(get(count_path(fields))), 2, {"alpha": [5000, 5001], "beta": [5001, 5000]})

    filters["user.name"] = "ana"
    fields.update(filters)
    narrow = count_path(fields)
    page = page_of(get(narrow))
    cells = count_table(page, 2, {"alpha": [1, 2], "beta": [1, 1]})
    target = drill_down_path(bog, narrow, page, cells["alpha"][1])
    check_drill_down(page_of(get(target)), fixture("alpha", 10_000))

    count_table(page_of(get(count_path(dict(fields, group="status_id")))), 2, {"2": [2, 3]})
    event_path = "/projects/beta/events?" + urlencode(dict(start=timestamp(60_000), end=fields["end"], **filters))
    hits = list(records(get(event_path)[2], "GET /projects/beta/events"))
    wanted = fixture("beta", 10_000)
    expect(len(hits) == 1 and same_timestamp(hits[0][0], wanted["ts"]) and hits[0][1] == wanted["line"].encode(),
           f"only the exact beta event {wanted!r}", f"{len(hits)} events, first event {repr(hits[:1])[:240]}")
    remaining(deadline, "all shared counts and searches to finish within 20s")


def journey(args, bog: Bog):
    with private_workspace(args, bog) as root:
        config = root / "projects.json"
        configuration(config)
        bog.extra_args = ["-project-config", str(config), "-query-work-budget", "1000000"]
        bog.start(timeout=10)
        ingest_deadline = time.monotonic() + 25
        with watch_peak(bog):
            acknowledged, submitted = seed(bog, ingest_deadline)
            await_packed(bog, acknowledged, submitted)
            searches(bog)
        shutdown(bog, args.deadline - 6)


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
