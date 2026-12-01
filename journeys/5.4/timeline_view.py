"""HTTP and rendered HTML checks for shared timeline counts."""

import base64
import json
import os
import re
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode, urljoin, urlsplit

from lib import JourneyFailed, expect

sys.path.append(str(Path(__file__).resolve().parents[1] / "3.1"))
from checks import Page, decode, header, owner

T = datetime(2026, 1, 2, tzinfo=timezone.utc)
TIMELINE = "/projects/timeline"
COUNTS = TIMELINE + "/counts"
LINES = COUNTS + "/lines"
PROJECTS = ("api", "web", "private")
STAMP = re.compile(r"\b\d{4}-\d\d-\d\d[T ]\d\d:\d\d(?::\d\d(?:\.\d+)?)?(?:Z| UTC|[+-]\d\d:\d\d)\b")
COUNT = re.compile(r"(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)")


def rfc3339(instant):
    return instant.isoformat().replace("+00:00", "Z")


def row(instant, line):
    return {"ts": rfc3339(instant), "line": line}


def instant(value):
    try:
        return datetime.fromisoformat(value.replace(" UTC", "+00:00").replace("Z", "+00:00"))
    except ValueError:
        return None


def count_fields(end, class_uid=4002, group="project", **filters):
    return dict(start=rfc3339(T), end=rfc3339(T + timedelta(seconds=end)),
                step="60", class_uid=str(class_uid), group=group, **filters)


def count_path(fields):
    return COUNTS + "?" + urlencode(fields)


def private_json(path, data):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump(data, stream)


class SharedTimeline:
    def __init__(self, bog, *, seconds, exchange, projects=PROJECTS, mappings=None, web_reader=False):
        self.bog = bog
        self.deadline = time.monotonic() + seconds
        self.exchange = exchange
        config = bog.data_dir.resolve().with_name("projects.json")
        accounts = {
            "w": {"password": "w", "grants": {project: ["send"] for project in projects}},
            "r": {"password": "r", "grants": {"api": ["search"], "web": ["search"]}},
        }
        if web_reader:
            accounts["s"] = {"password": "s", "grants": {"web": ["search"]}}
        document = {"projects": projects, "accounts": accounts}
        if mappings is not None:
            document["project_options"] = {}
            for project in projects:
                path = config.with_name(f"{project}-mappings.json")
                private_json(path, mappings)
                document["project_options"][project] = {"ocsf_mappings": str(path)}
        private_json(config, document)
        bog.data_dir.mkdir(mode=0o700)
        bog.data_dir.chmod(0o700)
        self.cli = ["-project-config", str(config)]

    def timeout(self, cap, action):
        left = self.deadline - time.monotonic()
        expect(left > 0, f"{action} before the request deadline", "request deadline expired")
        return min(cap, left)

    @contextmanager
    def serving(self, *flags):
        bog = self.bog
        bog.extra_args = [*self.cli, *flags]
        try:
            bog.start(timeout=self.timeout(10, "GET /healthz to return HTTP 200"),
                      request_timeout=self.exchange, create_data_dir=False)
            yield
        finally:
            pending = sys.exc_info()[1]
            if bog.proc is not None:
                try:
                    code = bog.stop(timeout=10)
                    expect(code == 0, "Bog to exit 0 and be reaped after SIGTERM",
                           f"exit {code}" if code is not None else f"already exited with {bog.proc.returncode}")
                except JourneyFailed as failure:
                    try:
                        bog.kill(timeout=5)
                    except JourneyFailed as cleanup:
                        failure = JourneyFailed(f"{failure} (cleanup: {cleanup})")
                    if pending is None:
                        raise failure
                    if isinstance(pending, JourneyFailed):
                        raise JourneyFailed(f"{pending} (shutdown: {failure})") from None
                finally:
                    if bog.proc.poll() is not None:
                        bog.proc = None

    def request(self, method, path, account="r", *, status=200, body=None):
        headers = {}
        if account is not None:
            credential = base64.b64encode(f"{account}:{account}".encode("ascii")).decode("ascii")
            headers["Authorization"] = "Basic " + credential
        if body is not None:
            headers["Content-Type"] = "application/x-ndjson"
        action = f"{method} {path} as {account or 'an unauthenticated client'}"
        response = self.bog.request(method, path, body, headers, timeout=self.timeout(self.exchange, action))
        expect(time.monotonic() <= self.deadline, f"{action} to finish before the request deadline",
               "response completed after the deadline")
        expect(response[0] == status, f"{action} to return HTTP {status}",
               f"HTTP {response[0]}, body {response[2][:150]!r}")
        return response

    def ingest(self, project, rows):
        body = "".join(json.dumps(item, ensure_ascii=False) + "\n" for item in rows)
        self.request("POST", f"/projects/{project}/ingest", "w", status=204, body=body)

    def target(self, source, href):
        url = urlsplit(urljoin(self.bog.base + source, href or ""))
        expect(url.scheme == "http" and url.netloc == urlsplit(self.bog.base).netloc,
               "a link or form targeting the Bog listener", repr(href))
        return url

    def follow(self, page, source, label, route):
        links = [node for node in elements(page, "a") if "href" in node.attrs
                 and any(" ".join(text.split()).casefold() == label.casefold()
                         for text in (node.text, node.attrs.get("aria-label") or ""))]
        expect(len(links) == 1, f"one visible {label} link", f"{len(links)} links")
        target = self.target(source, links[0].attrs["href"])
        expect(target.path == route, f"the {label} link to open {route}", repr(target.path))
        return target.path + ("?" + target.query if target.query else "")


def page_of(response):
    media = header(response, "Content-Type").partition(";")[0].strip().lower()
    expect(media == "text/html", "a text/html response", repr(media))
    return Page(decode(response))


def visible(node):
    return all(not part.hidden() and part.attrs.get("aria-hidden") != "true" for part in node.ancestors())


def elements(page, tag):
    return [node for node in page.nodes if node.tag == tag and visible(node)]


def counts_form(site, page, source, fields):
    forms = elements(page, "form")
    by_id = {form.attrs["id"]: form for form in forms if form.attrs.get("id")}
    names = {form: {} for form in forms}
    for control in page.nodes:
        name = control.attrs.get("name")
        if (name and control.tag in {"input", "select", "textarea"} and visible(control)
                and "disabled" not in control.attrs):
            form = owner(control, by_id)
            if form in names:
                names[form].setdefault(name, []).append(control)
    candidates = [form for form in forms if fields.keys() <= names[form].keys()]
    expect(len(candidates) == 1, "one visible form with start, end, step, class_uid and group controls",
           f"{len(candidates)} matching forms")
    form = candidates[0]
    target = site.target(source, form.attrs.get("action"))
    expect((form.attrs.get("method") or "get").lower() == "get" and target.path == COUNTS,
           f"the Event counts form to submit GET {COUNTS}",
           f"{form.attrs.get('method') or 'get'} {target.path}")
    for name, value in fields.items():
        controls = names[form][name]
        editable = [control for control in controls
                    if (control.attrs.get("type") or "").lower() != "hidden"
                    and "readonly" not in control.attrs]
        expect(editable, f"the count form to allow setting {name}", "no editable control")
        for control in editable:
            if control.tag == "select":
                options = [option.attrs.get("value", option.text.strip()) for option in elements(page, "option")
                           if control in option.ancestors() and "disabled" not in option.attrs]
                expect(value in options, f"the {name} selector to offer {value!r}", repr(options))
    return target.path + "?" + urlencode(fields)


def timestamps(node):
    return [value for text in [node.text, *time_attributes(node)] for value in STAMP.findall(text)]


def time_attributes(node):
    if node.tag == "time" and visible(node):
        yield node.attrs.get("datetime") or ""
    for part in node.parts:
        if hasattr(part, "tag"):
            yield from time_attributes(part)


def table_rows(page, table):
    return [[cell for cell in row_node.parts
             if getattr(cell, "tag", None) in {"td", "th"} and visible(cell)]
            for row_node in elements(page, "tr")
            if next((node for node in row_node.ancestors() if node.tag == "table"), None) is table]


def starts(cell):
    values = timestamps(cell)
    return instant(values[0]) if values else None


def number(cell):
    text = cell.text.strip()
    if COUNT.fullmatch(text):
        return text.replace(",", "").lstrip("0") or "0"
    return text


def count_table(page, buckets, wanted):
    tables = [table_rows(page, table) for table in elements(page, "table")]
    seen = []
    expected_starts = [T + timedelta(seconds=60 * i) for i in range(buckets)]
    for rows in tables:
        rows = [cells for cells in rows if cells]
        if len(rows) < 2 or len({len(cells) for cells in rows}) != 1:
            continue
        # Either the rows or columns may represent series.
        for grid in (rows, list(zip(*rows))):
            bucket_starts = [starts(cell) for cell in grid[0][1:]]
            if not any(bucket_starts):
                continue
            data = grid[1:]
            if data[0][0].text.strip().casefold() in {"end", "bucket end", "end (exclusive)"}:
                ends = [starts(cell) for cell in data[0][1:]]
                if ends != [start + timedelta(seconds=60) for start in expected_starts]:
                    seen.append(("bucket ends", ends))
                    continue
                data = data[1:]
            series = [cells[0].text.strip() for cells in data]
            values = [[number(cell) for cell in cells[1:]] for cells in data]
            seen.append((bucket_starts, list(zip(series, values))))
            if (bucket_starts == expected_starts and len(series) == len(wanted)
                    and set(series) == wanted.keys()
                    and all(values[i] == list(map(str, wanted[label])) for i, label in enumerate(series))):
                return {label: cells[1:] for label, cells in zip(series, data)}
    expect(False, f"bucket starts {[rfc3339(t) for t in expected_starts]!r} and exactly these series {wanted!r}",
           repr(seen)[:700] if seen else "no count table with recognizable bucket starts")


def cell_link(site, page, source, cell, count):
    links = [node for node in elements(page, "a") if cell in node.ancestors()
             and number(node) == str(count) and node.attrs.get("href")]
    expect(len(links) == 1, f"one drill-down link for the count {count}", f"{len(links)} links")
    target = site.target(source, links[0].attrs["href"])
    expect(target.path == LINES, f"the count link to open {LINES}", repr(target.path))
    return target.path + "?" + target.query
