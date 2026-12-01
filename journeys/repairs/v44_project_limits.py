"""Show per-project write saturation and recovery to monitor accounts."""

import re
import sys
import time
from pathlib import Path

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOURNEYS))
sys.path.extend((str(JOURNEYS / "4.4"), str(JOURNEYS / "3.1")))
from checks import Page, decode
from lib import JourneyFailed, expect, run
from limits import (configure, json_object, ndjson, poll, project_limits, remaining, request,
                    require_status, response_headers, row, send_body, serving, wire_request)

TABLE_TITLE = "Project limits"
HEADINGS = {"h1", "h2", "h3", "h4", "h5", "h6"}


def text(node):
    return " ".join(node.text.split())


def limits_table(response):
    nodes = [node for node in Page(decode(response)).nodes
             if not any(parent.hidden() for parent in node.ancestors())]
    labels = {node.attrs["id"]: text(node) for node in nodes if "id" in node.attrs}
    heading = ""
    tables = []
    for node in nodes:
        if node.tag in HEADINGS:
            heading = text(node)
        elif node.tag == "table":
            labelled_by = (node.attrs.get("aria-labelledby") or "").split()
            names = [heading, node.attrs.get("aria-label"), " ".join(labels.get(key, "") for key in labelled_by)]
            names.extend(text(part) for part in node.parts if getattr(part, "tag", None) == "caption")
            if TABLE_TITLE in names:
                tables.append(node)
            heading = ""
    return nodes, tables


def writes_table(response, wanted):
    nodes, tables = limits_table(response)
    expect(len(tables) == 1, "GET / as ops to show one Project limits table", f"{len(tables)} tables")
    rows = []
    for node in nodes:
        if node.tag == "tr" and tables[0] in node.ancestors():
            rows.append([text(cell) for cell in node.parts if getattr(cell, "tag", None) in {"td", "th"}
                         and not cell.hidden()])
    header = next((cells for cells in rows if "Writes" in cells), [])
    expect(header, "Project limits table to show a Writes column", repr(rows)[:160])
    column = header.index("Writes")
    project_column = header.index("Project") if "Project" in header else 0
    for project, value in wanted.items():
        cells = [cells[column] for cells in rows if len(cells) > max(column, project_column)
                 and cells[project_column] == project]
        # Commas and spacing can be supplied by separate visual elements.
        actual = [" ".join(re.sub(r"\s*/\s*", " / ", cell.replace(",", " ")).split()) for cell in cells]
        expect(actual == [value], f"Project limits table {project} Writes to show {value!r}", repr(cells)[:140])


def require_limits(response, project, resource, *, in_flight, refused):
    limits = project_limits(response, project, resource)
    wanted = {"limit": 1, "in_flight": in_flight, "at_limit": in_flight == 1, "refused": refused}
    actual = {key: limits.get(key) for key in wanted}
    expect(all(type(actual[key]) is type(value) and actual[key] == value for key, value in wanted.items()),
           f"/statusz project_limits.{project}.{resource} to show {wanted!r}", repr(actual)[:150])


def journey(args, bog):
    configure(bog, {p: {"write_concurrency": 1, "search_concurrency": 1} for p in ("a", "b")},
              {"team": {"a": ["send", "search"]}}, monitors=("ops",), extra_args=("-query-concurrency", "2"))
    path = "/projects/a/ingest"
    body = ndjson(row(1, "worker job=1 ready"))
    with serving(bog):
        started = time.monotonic()
        held = started + 14
        with wire_request(bog, "POST", path, "team", started + 3, body_length=len(body)) as sock:
            response_headers(sock, 100, started + 3)
            require_status(request(bog, "POST", path, "team", body=body, deadline=held), 429,
                           f"POST {path} as team while a is held")

            response = request(bog, "GET", "/statusz", "ops", deadline=held)
            require_status(response, 200, "GET /statusz as ops")
            cache = {token.strip().lower() for name, value in response[1].items()
                     if name.lower() == "cache-control" for token in value.split(",")}
            expect("no-store" in cache, "GET /statusz as ops to return Cache-Control: no-store", repr(cache))
            write_status = json_object(response[2], "GET /statusz").get("write_status")
            expect(write_status == "ready", "/statusz write_status='ready'", repr(write_status)[:120])
            require_limits(response, "a", "writes", in_flight=1, refused=1)
            for project, resource in (("a", "searches"), ("b", "writes"), ("b", "searches")):
                require_limits(response, project, resource, in_flight=0, refused=0)

            response = request(bog, "GET", "/", "ops", deadline=held)
            require_status(response, 200, "GET / as ops")
            writes_table(response, {"a": "1 / 1 At limit 1 refused", "b": "0 / 1 0 refused"})
            require_status(request(bog, "GET", "/statusz", "team", deadline=held), 403, "GET /statusz as team")
            response = bog.request("GET", "/statusz", timeout=min(3, remaining(held, "unauthenticated GET /statusz")))
            require_status(response, 401, "unauthenticated GET /statusz")
            response = request(bog, "GET", "/", "team", deadline=held)
            require_status(response, 200, "GET / as team")
            _, tables = limits_table(response)
            expect(not tables, "GET / as team to omit the Project limits table", f"{len(tables)} tables")

            step = min(held, time.monotonic() + 3)
            send_body(sock, body, step)
            response_headers(sock, 204, step)

        recovered = time.monotonic() + 5

        def released():
            status = request(bog, "GET", "/statusz", "ops", deadline=recovered)
            home = request(bog, "GET", "/", "ops", deadline=recovered)
            try:
                require_limits(status, "a", "writes", in_flight=0, refused=1)
                require_status(home, 200, "GET / as ops")
                writes_table(home, {"a": "0 / 1 1 refused"})
            except JourneyFailed as exc:
                return False, str(exc)
            return True, "both views show the released slot and retained refusal"

        poll(recovered, "ops status and Project limits table to show release within 5s", released)


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
