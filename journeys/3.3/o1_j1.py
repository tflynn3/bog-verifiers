"""Search raw rows and OCSF events across two volumes before and after SIGKILL."""

import json
import signal
import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, free_port, run
from checks import END, START, ingest, json_object, private_directory, request, row, serving


X = row(2, "Jan 2 00:00:02 host-a sshd[42]: Accepted password for ana from 192.0.2.21 port 2222 ssh2")
Y = row(2, "login user=ana ip=192.0.2.22")
Z = row(1, "Jan 2 00:00:01 host-b sshd[43]: Failed password for ana from 192.0.2.23 port 2223 ssh2")
MAPPING = {"mappings": [{
    "class_uid": 3002,
    "pattern": "^login user=(?P<u>[^ ]+) ip=(?P<i>[^ ]+)$",
    "fields": {"user.name": "${u}", "src_endpoint.ip": "${i}", "status_id": 1},
}]}


class Forms(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids = set()

    def handle_starttag(self, tag, attrs):
        if tag == "form":
            self.ids.add(dict(attrs).get("id"))


def check_forms(bog, deadline):
    headers, body = request(bog, deadline, "GET", "/", 200)
    media_type = headers.get("content-type", "").partition(";")[0].strip().lower()
    expect(media_type == "text/html", "GET / to serve HTML", f"Content-Type {media_type!r}")
    forms = Forms()
    try:
        forms.feed(body.decode("utf-8"))
        forms.close()
    except (ValueError, AssertionError) as exc:
        expect(False, "GET / to contain valid UTF-8 HTML", repr(exc))
    missing = {"search-form", "event-search-form"} - forms.ids
    expect(not missing, "GET / HTML to contain search-form and event-search-form",
           f"missing forms {sorted(missing)!r}")


def search(bog, deadline, phase):
    bounds = {"start": START, "end": END}
    params = {**bounds, "contains": "ana", "limit": 1, "page": 1}
    for page, original in enumerate((Z, X, Y), 1):
        label = f"GET /query page {page} {phase}"
        headers, body = request(bog, deadline, "GET", "/query?" + urlencode(params), 200, label=label)
        lines = body.splitlines()
        expect(len(lines) == 1, f"{label} to return exactly one row", f"{len(lines)} response lines")
        record = json_object(lines[0], label)
        expect(record == original, f"{label} to return {original!r}", repr(record)[:180])
        if page < 3:
            cursor = headers.get("bog-next-cursor")
            expect(cursor, f"{label} to supply Bog-Next-Cursor", repr(cursor))
            params.pop("page", None)
            params["cursor"] = cursor
        else:
            expect("bog-next-cursor" not in headers, f"{label} to omit Bog-Next-Cursor",
                   f"Bog-Next-Cursor {headers.get('bog-next-cursor')!r}")

    label = f"GET /events class_uid=3002 user.name=ana status_id=1 {phase}"
    params = {**bounds, "class_uid": 3002, "user.name": "ana", "status_id": 1}
    _, body = request(bog, deadline, "GET", "/events?" + urlencode(params), 200, label=label)
    lines = body.splitlines()
    expect(len(lines) == 2, f"{label} to return exactly two events", f"{len(lines)} response lines")
    for number, (line, original, address) in enumerate(zip(lines, (X, Y), ("192.0.2.21", "192.0.2.22")), 1):
        record = json_object(line, f"{label} row {number}")
        wanted_fields = {
            **original,
            "event.class_uid": 3002,
            "event.user.name": "ana",
            "event.status_id": 1,
            "event.src_endpoint.ip": address,
        }
        for path, wanted in wanted_fields.items():
            actual = field(record, path)
            expect(type(actual) is type(wanted) and actual == wanted,
                   f"{label} row {number} {path} to equal {wanted!r}", repr(actual)[:180])


def field(record, path):
    for key in path.split("."):
        record = record.get(key) if isinstance(record, dict) else None
    return record


def journey(args, bog: Bog):
    bog.data_dir = private_directory(args.workdir, "A")
    extra = private_directory(args.workdir, "B")
    mapping_path = Path(args.workdir) / "M.json"
    mapping_path.write_text(json.dumps(MAPPING), encoding="utf-8")
    bog.extra_args = ["-ocsf-mappings", str(mapping_path)]

    with serving(args, bog) as deadline:
        ingest(bog, deadline, X)

    bog.extra_args += ["-additional-data-dir", str(extra)]
    bog.port = free_port()
    with serving(args, bog, shutdown=signal.SIGKILL) as deadline:
        ingest(bog, deadline, Y, Z)
        check_forms(bog, deadline)
        search(bog, deadline, "before SIGKILL")

    bog.port = free_port()
    with serving(args, bog) as deadline:
        search(bog, deadline, "after restart")


if __name__ == "__main__":
    run(journey, timeout=100, cleanup=False)
